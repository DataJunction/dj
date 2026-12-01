import logging
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from heapq import heappop, heappush
from typing import TYPE_CHECKING, Literal

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload, selectinload

from datajunction_server.database import Node, NodeRevision
from datajunction_server.internal.deployment.utils import (
    extract_dimension_refs_from_filters,
    extract_node_graph,
    extract_upstream_candidates,
)
from datajunction_server.internal.impact import ReusableQuery
from datajunction_server.models.deployment import (
    ColumnSpec,
    CubeSpec,
    DimensionSpec,
    LinkableNodeSpec,
    MetricSpec,
    NodeSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.models.node import NodeType
from datajunction_server.models.semantic_fingerprint import (
    LATEST_SEMANTIC_FINGERPRINT_VERSION,
    UNKNOWN_SEMANTIC_FINGERPRINT,
    SemanticFingerprint,
    SemanticFingerprintComparison,
    SemanticFingerprintValue,
)
from datajunction_server.semantic_fingerprints.engine import (
    compose_node_fingerprint,
    local_node_fingerprint,
)
from datajunction_server.semantic_fingerprints.merkle import (
    cycle_component_fingerprint,
    strongly_connected_components,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.exceptions import DJParseException
from datajunction_server.utils import SEPARATOR

FingerprintMap = dict[str, SemanticFingerprintValue]
ParentOptions = tuple[str, ...]
ParentReferences = tuple[ParentOptions, ...]
ParentCandidates = tuple[frozenset[str], ParentReferences]
ParentCandidateCache = dict[int, ParentCandidates]
ParentResolver = Callable[[NodeSpec], ParentReferences]
logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from datajunction_server.semantic_fingerprints.v2 import ComponentResult


@dataclass(frozen=True)
class DeploymentFingerprintBuildResult:
    """Fingerprints and optional per-node semantic comparisons for a deployment."""

    current: FingerprintMap
    proposed: FingerprintMap
    comparisons: dict[str, SemanticFingerprintComparison] = field(default_factory=dict)


def _exact_parent_references(names: Iterable[str]) -> ParentReferences:
    return tuple((name,) for name in sorted(set(names)))


def _dimension_parent_options(reference: str) -> ParentOptions:
    parts = reference.split(SEPARATOR)
    return tuple(SEPARATOR.join(parts[:end]) for end in range(len(parts) - 1, 1, -1))


def _dimension_parent_references(references: Iterable[str]) -> ParentReferences:
    resolved = []
    for reference in sorted(set(references)):
        options = _dimension_parent_options(reference)
        if options:
            resolved.append(options)
    return tuple(resolved)


def _linkable_parent_candidates(spec: NodeSpec) -> ParentReferences:
    linkable = spec
    if not isinstance(linkable, LinkableNodeSpec):  # pragma: no cover
        raise TypeError(f"Expected linkable spec, got {type(spec).__name__}")
    return _exact_parent_references(
        link.rendered_dimension_node for link in linkable.dimension_links
    )


def _metric_parent_candidates(spec: NodeSpec) -> ParentReferences:
    metric = spec
    if not isinstance(metric, MetricSpec):  # pragma: no cover
        raise TypeError(f"Expected metric spec, got {type(spec).__name__}")
    return _dimension_parent_references(metric.rendered_required_dimensions)


def _cube_parent_candidates(spec: NodeSpec) -> ParentReferences:
    cube = spec
    if not isinstance(cube, CubeSpec):  # pragma: no cover
        raise TypeError(f"Expected cube spec, got {type(spec).__name__}")
    filter_references = {
        f"{node_name}{SEPARATOR}{column_name}"
        for node_name, column_name in extract_dimension_refs_from_filters(
            cube.rendered_filters,
        )
    }
    return _dimension_parent_references(
        [*cube.rendered_dimensions, *filter_references],
    )


SEMANTIC_PARENT_RESOLVERS: dict[type[NodeSpec], ParentResolver] = {
    SourceSpec: _linkable_parent_candidates,
    TransformSpec: _linkable_parent_candidates,
    DimensionSpec: _linkable_parent_candidates,
    MetricSpec: _metric_parent_candidates,
    CubeSpec: _cube_parent_candidates,
}


def _candidate_parts(
    spec: NodeSpec,
    cache: ParentCandidateCache,
) -> ParentCandidates:
    key = id(spec)
    if key not in cache:
        resolver = SEMANTIC_PARENT_RESOLVERS.get(type(spec))
        if resolver is None:
            raise TypeError(
                f"No semantic parent resolver for {type(spec).__name__}",
            )
        query = (
            spec.rendered_metrics
            if isinstance(spec, CubeSpec)
            else extract_node_graph([spec]).get(spec.rendered_name, [])
        )
        cache[key] = (frozenset(query), resolver(spec))
    return cache[key]


def _seed_parent_cache_entry(
    spec: NodeSpec,
    parent_cache: ParentCandidateCache,
    query_ast: ast.Query,
) -> None:
    """Seed a spec's parent-candidate cache entry from an already-parsed AST."""
    key = id(spec)
    if key in parent_cache:
        return
    spec._query_ast = query_ast
    candidates = extract_upstream_candidates(
        query_ast,
        is_metric=isinstance(spec, MetricSpec),
    )
    resolver = SEMANTIC_PARENT_RESOLVERS[type(spec)]
    parent_cache[key] = (frozenset(candidates), resolver(spec))


def _seed_parent_cache_from_pre_parsed(
    specs: dict[str, NodeSpec],
    parent_cache: ParentCandidateCache,
    pre_parsed_queries: dict[str, ReusableQuery] | None,
) -> None:
    """Reuse ASTs already parsed elsewhere (e.g. impact propagation)."""
    if not pre_parsed_queries:
        return
    for name, reusable in pre_parsed_queries.items():
        spec = specs.get(name)
        if not isinstance(spec, (TransformSpec, DimensionSpec, MetricSpec)):
            continue
        if spec.rendered_query != reusable.text:
            continue
        tree = reusable.parsed
        if isinstance(spec, MetricSpec):
            tree = NodeRevision.alias_metric_tree(tree, spec.rendered_name)
        _seed_parent_cache_entry(spec, parent_cache, tree)


def _reuse_unchanged_query_asts(
    proposed: dict[str, NodeSpec],
    existing_specs: dict[str, NodeSpec],
    parent_cache: ParentCandidateCache,
) -> None:
    """Reuse the current graph's AST for a proposed spec with unchanged query text."""
    for name, proposed_spec in proposed.items():
        if not isinstance(proposed_spec, (TransformSpec, DimensionSpec, MetricSpec)):
            continue
        existing_spec = existing_specs.get(name)
        if (
            existing_spec is None
            or proposed_spec is existing_spec
            or type(existing_spec) is not type(proposed_spec)
            or existing_spec._query_ast is None
            or proposed_spec.rendered_query != existing_spec.rendered_query
        ):
            continue
        _seed_parent_cache_entry(proposed_spec, parent_cache, existing_spec._query_ast)


def _parent_candidates(
    spec: NodeSpec,
    cache: ParentCandidateCache | None = None,
) -> set[str]:
    query, extra = _candidate_parts(spec, cache if cache is not None else {})
    return set(query) | {
        candidate for parent_options in extra for candidate in parent_options
    }


def _v2_context_candidates(spec: NodeSpec) -> set[str]:
    from datajunction_server.semantic_fingerprints.v2_dependencies import (
        _metric_context_references,
    )

    return {
        candidate
        for options in _dimension_parent_references(_metric_context_references(spec))
        for candidate in options
    }


def _is_derived_metric(spec: NodeSpec) -> bool:
    return (
        isinstance(spec, MetricSpec)
        and spec.query_ast is not None
        and spec.query_ast.select.from_ is None
    )


def _direct_query_parents(
    spec: NodeSpec,
    specs: dict[str, NodeSpec],
    candidates: Iterable[str],
) -> set[str]:
    candidate_names = set(candidates)
    if _is_derived_metric(spec):
        return {
            name
            for name in candidate_names
            if name in specs and specs[name].node_type == NodeType.METRIC
        }
    return candidate_names & specs.keys()


def _resolve_parent_references(
    references: ParentReferences,
    specs: dict[str, NodeSpec],
) -> tuple[set[str], set[str]]:
    resolved: set[str] = set()
    unresolved: set[str] = set()
    for options in references:
        parent = next((candidate for candidate in options if candidate in specs), None)
        if parent is not None:
            resolved.add(parent)
        else:
            unresolved.update(options)
    return resolved, unresolved


def _resolved_parent_names(
    spec: NodeSpec,
    specs: dict[str, NodeSpec],
    cache: ParentCandidateCache,
) -> tuple[list[str], list[str]]:
    query, extra = _candidate_parts(spec, cache)
    query_candidates = set(query)
    query_parents = _direct_query_parents(spec, specs, query_candidates)
    unresolved_query = (
        set() if _is_derived_metric(spec) else query_candidates - specs.keys()
    )
    extra_parents, unresolved_extra = _resolve_parent_references(
        extra,
        specs,
    )
    resolved = query_parents | extra_parents
    unresolved = unresolved_query | unresolved_extra
    return sorted(resolved), sorted(unresolved)


def _spec_with_normalized_required_dimensions(
    spec: NodeSpec,
    specs: dict[str, NodeSpec],
    cache: ParentCandidateCache,
) -> NodeSpec:
    if not isinstance(spec, MetricSpec) or not spec.required_dimensions:
        return spec

    query_candidates, _ = _candidate_parts(spec, cache)
    direct_parents = _direct_query_parents(spec, specs, query_candidates)

    required_dimensions = []
    for dimension in spec.rendered_required_dimensions:
        direct_parent = next(
            (
                parent
                for parent in sorted(
                    direct_parents,
                    key=lambda name: (-len(name), name),
                )
                if dimension.startswith(f"{parent}{SEPARATOR}")
            ),
            None,
        )
        if direct_parent is not None:
            dimension = dimension[len(direct_parent) + 1 :]
        required_dimensions.append(dimension)
    return spec.model_copy(update={"required_dimensions": required_dimensions})


async def _load_external_specs(
    session: AsyncSession,
    initial_frontier: Iterable[str],
    known_names: set[str],
    ignored_parse_errors: set[str],
    parent_cache: ParentCandidateCache,
    *,
    include_v2_context: bool = False,
) -> dict[str, NodeSpec]:
    """Transitively load names unresolved within the deployment's own specs."""
    started = time.perf_counter()
    db_elapsed = conversion_elapsed = parent_elapsed = 0.0
    rounds = 0
    known_names = set(known_names)
    external_specs: dict[str, NodeSpec] = {}
    frontier = sorted(set(initial_frontier) - known_names)

    while frontier:
        rounds += 1
        known_names.update(frontier)
        step_started = time.perf_counter()
        nodes = await Node.get_by_names(
            session,
            frontier,
            options=[
                joinedload(Node.current).options(
                    *NodeRevision.export_load_options(),
                ),
                selectinload(Node.tags),
                selectinload(Node.owners),
            ],
        )
        db_elapsed += time.perf_counter() - step_started
        step_started = time.perf_counter()
        pending = [await node.to_spec(session) for node in nodes]
        conversion_elapsed += time.perf_counter() - step_started
        external_specs.update({spec.rendered_name: spec for spec in pending})
        step_started = time.perf_counter()
        candidates: set[str] = set()
        for spec in pending:
            try:
                candidates.update(_parent_candidates(spec, parent_cache))
                if include_v2_context:
                    candidates.update(_v2_context_candidates(spec))
            except (DJParseException, TypeError, ValueError) as exc:
                if spec.rendered_name not in ignored_parse_errors:
                    logger.warning(
                        "Semantic parent extraction failed for %s: %s",
                        spec.rendered_name,
                        exc,
                    )
        frontier = sorted(candidates - known_names)
        parent_elapsed += time.perf_counter() - step_started

    if rounds:
        logger.info(
            "External fingerprint specs: %d nodes in %d rounds; "
            "db=%0.fms, conversion=%0.fms, parents=%0.fms, total=%0.fms",
            len(external_specs),
            rounds,
            db_elapsed * 1000,
            conversion_elapsed * 1000,
            parent_elapsed * 1000,
            (time.perf_counter() - started) * 1000,
        )

    return external_specs


def _resolved_proposed_specs(
    existing_specs: dict[str, NodeSpec],
    proposed_specs: Iterable[NodeSpec],
    deleted_names: set[str],
    unchanged_names: Iterable[str] = (),
    proposed_inferred_columns: Mapping[str, Iterable[ColumnSpec]] | None = None,
    version: int = LATEST_SEMANTIC_FINGERPRINT_VERSION,
) -> dict[str, NodeSpec]:
    """Resolve reusable schemas and validated query outputs for proposed specs."""
    unchanged_names = set(unchanged_names)
    proposed_inferred_columns = proposed_inferred_columns or {}
    specs = {
        name: spec for name, spec in existing_specs.items() if name not in deleted_names
    }
    for proposed in proposed_specs:
        name = proposed.rendered_name
        existing = existing_specs.get(name)
        if name in unchanged_names and existing is not None:
            specs[name] = existing
            continue
        if (
            isinstance(proposed, SourceSpec)
            and not proposed.columns
            and isinstance(existing, SourceSpec)
            and version != 2
        ):
            proposed = proposed.model_copy(
                deep=True,
                update={"columns": existing.columns},
            )
        specs[name] = proposed
    if version == 2:
        for name, inferred_columns in proposed_inferred_columns.items():
            if name in unchanged_names:
                continue
            spec = specs.get(name)
            if isinstance(spec, (TransformSpec, DimensionSpec, MetricSpec)):
                specs[name] = spec.model_copy(
                    deep=True,
                    update={
                        "columns": _merge_inferred_columns(spec, inferred_columns),
                    },
                )
    return specs


def _merge_inferred_columns(
    spec: NodeSpec,
    inferred_columns: Iterable[ColumnSpec],
) -> list[ColumnSpec]:
    """Use validated names and types while retaining proposed semantic annotations."""
    authored_columns = {
        column.name: column for column in getattr(spec, "columns", None) or []
    }
    merged = []
    for inferred in inferred_columns:
        authored = authored_columns.get(inferred.name)
        if authored is None:
            merged.append(inferred)
            continue
        updates = {
            field: getattr(authored, field)
            for field in ("attributes", "partition", "unit")
            if field in authored.model_fields_set
        }
        merged.append(inferred.model_copy(update=updates) if updates else inferred)
    return merged


def _compare_v2_components(
    before: "ComponentResult | None",
    after: "ComponentResult | None",
) -> SemanticFingerprintComparison:
    from datajunction_server.semantic_fingerprints.v2 import compare_components

    if before is None or after is None:
        reason_set = set()
        if before is None:
            reason_set.add("missing_current_fingerprint")
        if after is None:
            reason_set.add("missing_proposed_fingerprint")
        return SemanticFingerprintComparison(
            status="indeterminate",
            precision="unknown",
            reasons=sorted(reason_set),
        )

    before_fp = before.fingerprint
    after_fp = after.fingerprint
    if (
        isinstance(before_fp, SemanticFingerprint)
        and isinstance(after_fp, SemanticFingerprint)
        and before_fp.version != after_fp.version
    ):
        return SemanticFingerprintComparison(
            status="indeterminate",
            precision="unknown",
            reasons=sorted(
                set(before.reasons)
                | set(after.reasons)
                | {"fingerprint_version_mismatch"},
            ),
        )

    status = compare_components(before, after)
    reasons = sorted(set(before.reasons) | set(after.reasons))
    if status == "indeterminate":
        return SemanticFingerprintComparison(
            status=status,
            precision="unknown",
            reasons=reasons or ["unknown_component_fingerprint"],
        )
    precision: Literal["precise", "conservative"] = (
        "conservative"
        if "conservative" in (before.precision, after.precision)
        else "precise"
    )
    return SemanticFingerprintComparison(
        status=status,
        precision=precision,
        reasons=reasons,
    )


def _ancestor_closure(
    target_names: Iterable[str],
    specs: dict[str, NodeSpec],
    parent_cache: ParentCandidateCache,
) -> tuple[set[str], set[str]]:
    """Transitive ancestors of `target_names`, plus unresolved parent names."""
    closure: set[str] = set()
    unresolved_names: set[str] = set()
    frontier = [name for name in target_names if name in specs]
    while frontier:
        name = frontier.pop()
        if name in closure:
            continue
        closure.add(name)
        try:
            parents, unresolved = _resolved_parent_names(
                specs[name],
                specs,
                parent_cache,
            )
        except (DJParseException, TypeError, ValueError):
            parents, unresolved = [], []
        unresolved_names.update(unresolved)
        frontier.extend(parent for parent in parents if parent not in closure)
    return closure, unresolved_names


def _compute_merkle_fingerprints(
    specs: dict[str, NodeSpec],
    ignored_parse_errors: set[str],
    parent_cache: ParentCandidateCache | None = None,
    *,
    version: int = LATEST_SEMANTIC_FINGERPRINT_VERSION,
    only_names: set[str] | None = None,
    shared_fingerprints: dict[int, SemanticFingerprintValue] | None = None,
) -> FingerprintMap:
    """`shared_fingerprints` is a cache keyed by id(spec), shared across snapshots."""
    started = time.perf_counter()
    parent_cache = parent_cache if parent_cache is not None else {}
    shared_fingerprints = shared_fingerprints if shared_fingerprints is not None else {}
    names_to_process = sorted(specs) if only_names is None else sorted(only_names)
    graph: dict[str, list[str]] = {}
    failed_names: set[str] = set()
    fingerprint_specs: dict[str, NodeSpec] = {}
    cached_results: dict[str, SemanticFingerprintValue] = {}
    for name in names_to_process:
        spec = specs[name]
        if id(spec) in shared_fingerprints:
            # Cache hit: treat as parent-less singleton.
            graph[name] = []
            cached_results[name] = shared_fingerprints[id(spec)]
            continue
        try:
            graph[name], unresolved = _resolved_parent_names(
                spec,
                specs,
                parent_cache,
            )
            if unresolved:
                failed_names.add(name)
                if name not in ignored_parse_errors:
                    logger.warning(
                        "Fingerprint unavailable for %s; unresolved parents: %s",
                        name,
                        ", ".join(unresolved),
                    )
        except (DJParseException, TypeError, ValueError) as exc:
            graph[name] = []
            failed_names.add(name)
            if name not in ignored_parse_errors:
                logger.warning("Fingerprint unavailable for %s: %s", name, exc)
        try:
            fingerprint_specs[name] = _spec_with_normalized_required_dimensions(
                spec,
                specs,
                parent_cache,
            )
        except (DJParseException, TypeError, ValueError) as exc:
            failed_names.add(name)
            if name not in ignored_parse_errors:
                logger.warning("Fingerprint unavailable for %s: %s", name, exc)

    graph_elapsed = time.perf_counter() - started
    components = strongly_connected_components(graph)
    component_by_name = {
        name: component_index
        for component_index, members in enumerate(components)
        for name in members
    }
    component_results: dict[int, FingerprintMap] = {}
    component_parents: dict[int, set[int]] = {
        component_index: {
            component_by_name[parent]
            for member in members
            for parent in graph[member]
            if component_by_name[parent] != component_index
        }
        for component_index, members in enumerate(components)
    }
    component_children: dict[int, set[int]] = {
        component_index: set() for component_index in range(len(components))
    }
    for child, parents in component_parents.items():
        for parent_component in parents:
            component_children[parent_component].add(child)

    remaining_parents = {
        component_index: len(parents)
        for component_index, parents in component_parents.items()
    }
    ready: list[int] = []
    for component_index, remaining in remaining_parents.items():
        if remaining == 0:
            heappush(ready, component_index)

    scc_elapsed = time.perf_counter() - started - graph_elapsed
    processed = 0
    while ready:
        component_index = heappop(ready)
        processed += 1
        members = components[component_index]
        unavailable: FingerprintMap = {
            name: UNKNOWN_SEMANTIC_FINGERPRINT for name in members
        }
        if len(members) == 1 and members[0] in cached_results:
            component_results[component_index] = {
                members[0]: cached_results[members[0]],
            }
        elif any(name in failed_names for name in members):
            component_results[component_index] = unavailable
        else:
            external_edges: list[tuple[str, str, SemanticFingerprint]] = []
            for member in members:
                for parent_name in graph[member]:
                    parent_component = component_by_name[parent_name]
                    if parent_component == component_index:
                        continue
                    parent_fingerprint = component_results[parent_component][
                        parent_name
                    ]
                    if parent_fingerprint == UNKNOWN_SEMANTIC_FINGERPRINT:
                        break
                    external_edges.append(
                        (member, parent_name, parent_fingerprint),
                    )
                else:
                    continue
                break
            else:
                is_cycle = len(members) > 1 or members[0] in graph[members[0]]
                try:
                    if not is_cycle:
                        value = compose_node_fingerprint(
                            fingerprint_specs[members[0]],
                            version,
                            parent_fingerprints=[edge[2] for edge in external_edges],
                        )
                        component_results[component_index] = {members[0]: value}
                        shared_fingerprints[id(specs[members[0]])] = value
                    else:
                        local_fingerprints = {
                            name: local_node_fingerprint(
                                fingerprint_specs[name],
                                version,
                            )
                            for name in members
                        }
                        internal_edges = [
                            (member, parent)
                            for member in members
                            for parent in graph[member]
                            if component_by_name[parent] == component_index
                        ]
                        component_fingerprint = cycle_component_fingerprint(
                            members,
                            local_fingerprints,
                            internal_edges,
                            external_edges,
                        )
                        component_results[component_index] = {
                            name: compose_node_fingerprint(
                                fingerprint_specs[name],
                                version,
                                parent_fingerprints=[component_fingerprint],
                            )
                            for name in members
                        }
                except (DJParseException, TypeError, ValueError) as exc:
                    component_results[component_index] = unavailable
                    if not all(name in ignored_parse_errors for name in members):
                        logger.warning(
                            "Fingerprint unavailable for component %s: %s",
                            members,
                            exc,
                        )
            if component_index not in component_results:
                component_results[component_index] = unavailable

        for child in component_children[component_index]:
            remaining_parents[child] -= 1
            if remaining_parents[child] == 0:
                heappush(ready, child)

    if processed != len(components):  # pragma: no cover
        raise RuntimeError("SCC condensation graph contains a cycle")

    logger.info(
        "Semantic fingerprint graph: %d nodes, %d cached, %d components; "
        "parents=%0.fms, components=%0.fms, hashing=%0.fms",
        len(names_to_process),
        len(cached_results),
        len(components),
        graph_elapsed * 1000,
        scc_elapsed * 1000,
        (time.perf_counter() - started - graph_elapsed - scc_elapsed) * 1000,
    )
    return {
        name: component_results[component_by_name[name]][name]
        for name in names_to_process
    }


class SemanticFingerprintGraph:
    """Semantic fingerprints evaluated within one graph snapshot."""

    def __init__(
        self,
        specs: dict[str, NodeSpec],
        *,
        ignored_parse_errors: set[str] | None = None,
        parent_cache: ParentCandidateCache | None = None,
        version: int = LATEST_SEMANTIC_FINGERPRINT_VERSION,
        shared_fingerprints: dict[int, SemanticFingerprintValue] | None = None,
    ):
        self._specs = dict(specs)
        self._ignored_parse_errors = set(ignored_parse_errors or ())
        self._parent_cache = parent_cache if parent_cache is not None else {}
        self._version = version
        self._fingerprints: FingerprintMap | None = None
        # Cache keyed by id(spec), shared across sibling snapshots.
        self._shared_fingerprints = (
            shared_fingerprints if shared_fingerprints is not None else {}
        )

    def fingerprint(self, name: str) -> SemanticFingerprintValue:
        """Return one node's fingerprint in this graph snapshot."""
        return self._evaluate({name})[name]

    def fingerprints(
        self,
        names: Iterable[str] | None = None,
    ) -> FingerprintMap:
        """Return fingerprints for selected nodes in this graph snapshot."""
        target_names = list(self._specs if names is None else names)
        if not target_names:
            return {}
        fingerprints = self._evaluate(None if names is None else target_names)
        return {
            name: fingerprints[name] for name in target_names if name in fingerprints
        }

    def _evaluate(self, target_names: Iterable[str] | None) -> FingerprintMap:
        # Only the unscoped (whole-graph) result is cached.
        if target_names is None:
            if self._fingerprints is None:
                self._fingerprints = _compute_merkle_fingerprints(
                    self._specs,
                    self._ignored_parse_errors,
                    self._parent_cache,
                    version=self._version,
                    shared_fingerprints=self._shared_fingerprints,
                )
            return self._fingerprints
        if self._fingerprints is not None:
            return self._fingerprints
        only_names, _ = _ancestor_closure(target_names, self._specs, self._parent_cache)
        return _compute_merkle_fingerprints(
            self._specs,
            self._ignored_parse_errors,
            self._parent_cache,
            version=self._version,
            only_names=only_names,
            shared_fingerprints=self._shared_fingerprints,
        )


async def build_deployment_fingerprints(
    session: AsyncSession,
    existing_specs: dict[str, NodeSpec],
    proposed_specs: Iterable[NodeSpec],
    deleted_specs: Iterable[NodeSpec],
    *,
    additional_target_names: Iterable[str] = (),
    only_proposed_names: Iterable[str] | None = None,
    version: int = LATEST_SEMANTIC_FINGERPRINT_VERSION,
    pre_parsed_queries: dict[str, ReusableQuery] | None = None,
    proposed_inferred_columns: Mapping[str, Iterable[ColumnSpec]] | None = None,
    current_target_columns: Mapping[str, Iterable[ColumnSpec]] | None = None,
    comparison_target_names: Iterable[str] = (),
    unknown_proposed_columns: Iterable[str] = (),
) -> DeploymentFingerprintBuildResult:
    """Build deployment fingerprints and optional v2 comparisons."""
    comparison_target_names = set(comparison_target_names)
    if comparison_target_names and version != 2:
        raise ValueError("Component comparisons require semantic fingerprint version 2")
    started = time.perf_counter()
    timings: dict[str, float] = {}
    proposed_specs = list(proposed_specs)
    additional_target_names = set(additional_target_names)
    additional_target_names.update(comparison_target_names)
    proposed_inferred_columns = {
        name: tuple(columns)
        for name, columns in (proposed_inferred_columns or {}).items()
    }
    current_target_columns = {
        name: tuple(columns) for name, columns in (current_target_columns or {}).items()
    }
    unknown_proposed_columns = set(unknown_proposed_columns)
    deleted_names = {spec.rendered_name for spec in deleted_specs}
    submitted_names = {spec.rendered_name for spec in proposed_specs}
    proposed_target_names = (
        submitted_names if only_proposed_names is None else set(only_proposed_names)
    ) | additional_target_names
    # Names safe to reuse (no fresh proposed hash).
    unchanged_names = submitted_names - proposed_target_names
    proposed = _resolved_proposed_specs(
        existing_specs,
        proposed_specs,
        deleted_names,
        unchanged_names,
        proposed_inferred_columns,
        version,
    )
    timings["setup"] = time.perf_counter() - started
    target_specs: dict[str, NodeSpec] = {}
    target_names_to_load = (
        additional_target_names - existing_specs.keys() - submitted_names
    )
    if target_names_to_load:
        step_started = time.perf_counter()
        target_nodes = await Node.get_by_names(
            session,
            sorted(target_names_to_load),
            options=[
                joinedload(Node.current).options(
                    *NodeRevision.export_load_options(),
                ),
                selectinload(Node.tags),
                selectinload(Node.owners),
            ],
        )
        timings["target_db"] = time.perf_counter() - step_started
        step_started = time.perf_counter()
        target_specs = {
            spec.rendered_name: spec
            for spec in [await node.to_spec(session) for node in target_nodes]
        }
        timings["target_to_spec"] = time.perf_counter() - step_started

    current_target_specs = target_specs
    proposed_target_specs = target_specs
    if version == 2 and target_specs:
        current_target_specs = {
            name: (
                spec.model_copy(
                    deep=True,
                    update={"columns": current_target_columns[name]},
                )
                if name in current_target_columns
                and isinstance(
                    spec,
                    (SourceSpec, TransformSpec, DimensionSpec, MetricSpec),
                )
                else spec
            )
            for name, spec in target_specs.items()
        }
        proposed_target_specs = {}
        for name, spec in target_specs.items():
            if name in proposed_inferred_columns and isinstance(
                spec,
                (TransformSpec, DimensionSpec, MetricSpec),
            ):
                spec = spec.model_copy(
                    deep=True,
                    update={
                        "columns": _merge_inferred_columns(
                            spec,
                            proposed_inferred_columns[name],
                        ),
                    },
                )
            proposed_target_specs[name] = spec

    step_started = time.perf_counter()
    parent_cache: ParentCandidateCache = {}
    # Reuse ASTs propagate_impact already parsed.
    current_seed_specs = {**existing_specs, **current_target_specs}
    _seed_parent_cache_from_pre_parsed(
        current_seed_specs,
        parent_cache,
        pre_parsed_queries,
    )
    # Seed each side's closure separately, before loading externals.
    _current_closure_names, current_unresolved = _ancestor_closure(
        deleted_names | additional_target_names | unchanged_names,
        current_seed_specs,
        parent_cache,
    )
    _reuse_unchanged_query_asts(proposed, existing_specs, parent_cache)
    proposed_graph_specs = {**proposed_target_specs, **proposed}
    _proposed_closure_names, proposed_unresolved = _ancestor_closure(
        proposed_target_names,
        proposed_graph_specs,
        parent_cache,
    )
    timings["ancestor_closure"] = time.perf_counter() - step_started
    step_started = time.perf_counter()
    unresolved = current_unresolved | proposed_unresolved
    if version == 2:
        for specs, closure_names in (
            (current_seed_specs, _current_closure_names),
            (proposed_graph_specs, _proposed_closure_names),
        ):
            for name in closure_names:
                candidate_spec = specs.get(name)
                if candidate_spec is None:
                    continue
                try:
                    unresolved.update(_v2_context_candidates(candidate_spec))
                except (DJParseException, TypeError, ValueError) as exc:
                    if name not in deleted_names:
                        logger.warning(
                            "Semantic context extraction failed for %s: %s",
                            name,
                            exc,
                        )
    external = await _load_external_specs(
        session,
        unresolved,
        current_seed_specs.keys() | proposed_target_specs.keys() | proposed.keys(),
        ignored_parse_errors=deleted_names,
        parent_cache=parent_cache,
        include_v2_context=version == 2,
    )
    timings["external_load"] = time.perf_counter() - step_started
    step_started = time.perf_counter()
    current_external = {**external, **current_target_specs}
    proposed_fingerprint_specs = {
        name: spec
        for name, spec in proposed_graph_specs.items()
        if name not in unknown_proposed_columns
    }
    proposed_external = {
        **external,
        **{
            name: spec
            for name, spec in proposed_target_specs.items()
            if name not in unknown_proposed_columns
        },
    }
    if version == 2:
        from datajunction_server.semantic_fingerprints.v2 import (
            SemanticGraphSnapshot,
        )
        from datajunction_server.semantic_fingerprints.v2_configured import (
            compute_configured_v2_fingerprints,
        )

        proposed_source_columns = {
            name: tuple(
                _merge_inferred_columns(proposed_fingerprint_specs[name], columns),
            )
            for name, columns in proposed_inferred_columns.items()
            if columns and isinstance(proposed_fingerprint_specs.get(name), SourceSpec)
        }
        current_targets = deleted_names | additional_target_names | unchanged_names
        current_v2 = (
            await compute_configured_v2_fingerprints(
                SemanticGraphSnapshot({**current_external, **existing_specs}),
                targets=current_targets,
            )
            if current_targets
            else None
        )
        proposed_v2 = await compute_configured_v2_fingerprints(
            SemanticGraphSnapshot(
                {**external, **proposed_fingerprint_specs},
                resolved_columns=proposed_source_columns,
            ),
            targets=proposed_target_names - unknown_proposed_columns,
        )
        current_hashes = (
            {name: node.full.fingerprint for name, node in current_v2.nodes.items()}
            if current_v2
            else {}
        )
        proposed_hashes = {
            name: node.full.fingerprint for name, node in proposed_v2.nodes.items()
        }
        comparisons = {}
        for name in sorted(comparison_target_names):
            current_node = current_v2.nodes.get(name) if current_v2 else None
            proposed_node = proposed_v2.nodes.get(name)
            if name in unknown_proposed_columns:
                comparisons[name] = SemanticFingerprintComparison(
                    status="indeterminate",
                    precision="unknown",
                    reasons=["proposed_schema_unavailable"],
                )
            else:
                comparisons[name] = _compare_v2_components(
                    current_node.full if current_node else None,
                    proposed_node.full if proposed_node else None,
                )
        return DeploymentFingerprintBuildResult(
            current=current_hashes,
            proposed=proposed_hashes,
            comparisons=comparisons,
        )
    shared_fingerprints: dict[int, SemanticFingerprintValue] = {}
    current_graph = SemanticFingerprintGraph(
        {**current_external, **existing_specs},
        ignored_parse_errors=deleted_names,
        parent_cache=parent_cache,
        version=version,
        shared_fingerprints=shared_fingerprints,
    )
    proposed_graph = SemanticFingerprintGraph(
        {**proposed_external, **proposed},
        parent_cache=parent_cache,
        version=version,
        shared_fingerprints=shared_fingerprints,
    )
    timings["snapshot_setup"] = time.perf_counter() - step_started
    step_started = time.perf_counter()
    # unchanged_names gives no-op nodes a current fingerprint to fall back on.
    current = current_graph.fingerprints(
        deleted_names | additional_target_names | unchanged_names,
    )
    timings["current_hashes"] = time.perf_counter() - step_started
    # The shared cache is keyed only by spec identity. A target can keep the
    # same spec object but have a new hash when its proposed ancestors change,
    # so evict its current hash before evaluating the proposed graph.
    for spec in target_specs.values():
        shared_fingerprints.pop(id(spec), None)
    step_started = time.perf_counter()
    proposed_hashes = proposed_graph.fingerprints(proposed_target_names)
    timings["proposed_hashes"] = time.perf_counter() - step_started
    logger.info(
        "Deployment fingerprints: %d targets (%d loaded), %d external ancestors; "
        "total=%.0fms, %s",
        len(additional_target_names),
        len(target_specs),
        len(external),
        (time.perf_counter() - started) * 1000,
        ", ".join(
            f"{name}={elapsed * 1000:.0f}ms" for name, elapsed in timings.items()
        ),
    )
    return DeploymentFingerprintBuildResult(
        current=current,
        proposed=proposed_hashes,
        comparisons={},
    )
