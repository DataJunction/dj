"""Configured dimension route context for metric and cube fingerprints."""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from hashlib import sha256
from types import MappingProxyType
from typing import cast

from datajunction_server.construction.build_v3.filter_requirements import (
    RequirementEntry,
    apply_requirements,
)
from datajunction_server.construction.build_v3.filters import extract_subscript_role
from datajunction_server.errors import DJException
from datajunction_server.models.deployment import (
    CubeSpec,
    DimensionJoinLinkSpec,
    DimensionReferenceLinkSpec,
    DimensionSpec,
    LinkableNodeSpec,
    MetricSpec,
    NodeSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.naming import amenable_name
from datajunction_server.semantic_fingerprints.normalization import (
    canonical_json,
    normalize_cube_columns,
    normalize_fixed_grain,
    normalize_sequence,
    normalize_value,
)
from datajunction_server.semantic_fingerprints.v2 import (
    ComponentDefinition,
    ComponentKey,
    NodeComponents,
    SemanticGraphSnapshot,
    UnorderedPayload,
    V2FingerprintGraph,
    _evaluate_definitions,
    compute_v2_fingerprints,
)
from datajunction_server.semantic_fingerprints.v2_dependencies import (
    _canonical_dimension_join_on,
    _canonicalize_expression_ast,
    _column_reference_key,
    _dimension_link_contract,
    _effective_filter_requirements,
    _exact_numeric_literals,
    _has_lossy_sql_tokens,
    _join_columns,
    _JoinColumnCache,
    _opaque_query_tokens,
    _required_dimensions_contract,
    _resolve_node_name,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.antlr4 import cached_parse as parse
from datajunction_server.sql.parsing.backends.exceptions import DJParseException

_PARSE_ERRORS = (DJParseException, TypeError, ValueError, AttributeError, KeyError)

_ContextLink = tuple[
    str,
    str,
    DimensionJoinLinkSpec | DimensionReferenceLinkSpec,
    str,
]
_ContextLinkIndex = Mapping[str, tuple[_ContextLink, ...]]
_AncestryCache = dict[str, frozenset[str] | None]
_FilterColumnCache = dict[str, tuple[frozenset[str], bool, ast.Query | None]]
_ReferenceEvidence = tuple[object, tuple[ComponentKey, ...]]
_ReferenceResolver = Callable[[str], _ReferenceEvidence | None]
_RouteState = tuple[str, int]


def _contract(spec: MetricSpec | CubeSpec) -> dict[str, object]:
    if isinstance(spec, MetricSpec):
        return {
            "required_dimensions": _required_dimensions_contract(spec),
            "reaggregate": normalize_value(spec.rendered_reaggregate),
            "fixed_grain": normalize_fixed_grain(spec.rendered_fixed_grain),
        }
    return {
        "metrics": normalize_sequence(spec.rendered_metrics, preserve_order=False),
        "dimensions": normalize_sequence(
            spec.rendered_dimensions,
            preserve_order=False,
        ),
        "filters": normalize_sequence(spec.rendered_filters, preserve_order=False),
        "columns": normalize_cube_columns(spec.matched_rendered_columns),
    }


def _derived_formula_contract(
    metric: MetricSpec,
    specs: Mapping[str, NodeSpec],
    own_contract: object,
    own_dependencies: Iterable[ComponentKey],
    *,
    inputs: Mapping[str, ComponentKey],
) -> tuple[object, tuple[ComponentKey, ...]]:
    raw_query = metric.rendered_query or ""
    try:
        query = metric.query_ast
        if (
            query is None
            or not isinstance(query.select, ast.Select)
            or query.ctes
            # Only a bare formula is represented below. Preserve the full query
            # through the conservative fallback if it has other semantic clauses.
            or any(
                getattr(query.select, name)
                for name in (
                    "from_",
                    "quantifier",
                    "where",
                    "group_by",
                    "having",
                    "lateral_views",
                    "set_op",
                    "limit",
                    "offset",
                )
            )
            or (
                query.select.organization is not None
                and (query.select.organization.order or query.select.organization.sort)
            )
            or len(query.select.projection) != 1
            or _has_lossy_sql_tokens(raw_query)
        ):
            raise ValueError("unsupported_derived_metric_expression")
        projection = query.select.projection[0]
        expression = (
            projection.child if isinstance(projection, ast.Alias) else projection
        )
        bound_columns = {}
        dependencies = set(own_dependencies)
        for column in expression.find_all(ast.Column):
            name = _resolved_node(column.identifier(quotes=False), specs)
            if not name or not isinstance(specs.get(name), MetricSpec) or column.role:
                raise ValueError("unresolved_derived_metric_input")
            component = inputs[name]
            dependencies.add(component)
            bound_columns[_column_reference_key(column)] = (component, "value")
        ast_value = _canonicalize_expression_ast(
            expression,
            bound_columns,
            require_bound=True,
        )

        def replace_metric_names(value: object) -> object:
            if isinstance(value, list):
                return [replace_metric_names(item) for item in value]
            if not isinstance(value, dict):
                return value
            if value.get("type") == "Column":
                name = value["fields"]["name"]["fields"]
                name["name"] = "$metric"
                name["namespace"] = None
            return {key: replace_metric_names(item) for key, item in value.items()}

        return {
            "ast": replace_metric_names(ast_value),
            "numeric_literals": _exact_numeric_literals(
                expression,
                query,
                raw_query,
            ),
            "metric_contract": own_contract,
        }, tuple(
            sorted(dependencies, key=lambda item: (item.kind, item.field, item.token)),
        )
    except _PARSE_ERRORS:
        return {
            "raw_query": _opaque_query_tokens(raw_query),
            "inputs": dict(inputs),
            "metric_contract": own_contract,
        }, tuple(
            sorted(
                {*own_dependencies, *inputs.values()},
                key=lambda item: (item.kind, item.field, item.token),
            ),
        )


def _resolve_filter_column(
    column: ast.Column,
    specs: Mapping[str, NodeSpec],
    known_references: Iterable[str],
) -> tuple[str, str, str] | None:
    identifier = column.identifier(quotes=False)
    reference = identifier + (f"[{column.role}]" if column.role else "")
    resolved = _dimension_ref(reference, specs)
    if resolved is not None:
        return resolved
    if "." not in identifier:
        matches = {
            item
            for candidate in known_references
            if (item := _dimension_ref(candidate, specs)) is not None
            and item[1].casefold() == column.name.name.casefold()
            and item[2] == (column.role or "")
        }
        if len(matches) == 1:
            return next(iter(matches))
    return None


def _semantic_filters(
    filters: Iterable[str],
    specs: Mapping[str, NodeSpec],
    known_references: Iterable[str] = (),
    filter_column_cache: _FilterColumnCache | None = None,
    *,
    resolve_reference: _ReferenceResolver,
) -> _ReferenceEvidence:
    values: list[object] = []
    dependencies: set[ComponentKey] = set()
    for text in filters:
        sql = f"SELECT 1 WHERE ({text})"
        try:
            if _has_lossy_sql_tokens(sql):
                values.append(text)
                continue
            cached = (filter_column_cache or {}).get(text)
            if cached is not None and not cached[1]:
                values.append(text)
                continue
            query = (
                cached[2]
                if cached is not None and cached[2] is not None
                else parse(sql)
            )
            expression = query.select.where
            if expression is None:
                raise ValueError("filter_expression_missing")
            bound_columns: dict[str, tuple[object, str]] = {}
            filter_dependencies: set[ComponentKey] = set()
            for column in query.find_all(ast.Column):
                reference = _resolve_filter_column(column, specs, known_references)
                if reference is None:
                    raise ValueError("unresolved_filter_column")
                node, field, role = reference
                semantic = resolve_reference(
                    f"{node}.{field}" + (f"[{role}]" if role else ""),
                )
                if semantic is None:
                    raise ValueError("unresolved_filter_binding")
                value, refs = semantic
                filter_dependencies.update(refs)
                bound_columns[_column_reference_key(column)] = (value, field)
            values.append(
                {
                    "ast": _canonicalize_expression_ast(
                        expression,
                        bound_columns,
                        require_bound=True,
                    ),
                    "numeric_literals": _exact_numeric_literals(
                        expression,
                        query,
                        sql,
                    ),
                },
            )
            dependencies.update(filter_dependencies)
        except _PARSE_ERRORS:
            values.append(text)
    return UnorderedPayload(tuple(values)), tuple(dependencies)


def _semantic_link_contract(
    source: str,
    target: str,
    link: DimensionJoinLinkSpec | DimensionReferenceLinkSpec,
) -> object | None:
    contract = normalize_value(_dimension_link_contract(link))
    if isinstance(link, DimensionJoinLinkSpec) and link.rendered_join_on:
        try:
            contract["join_on"] = _canonical_dimension_join_on(
                link.rendered_join_on,
                source,
                target,
            )
        except _PARSE_ERRORS:
            return normalize_value(_dimension_link_contract(link))
        contract.pop("dimension_node", None)
    else:
        contract.pop("dimension_node", None)
    return contract


def _semantic_contract(
    spec: MetricSpec | CubeSpec,
    specs: Mapping[str, NodeSpec],
    resolve_reference: _ReferenceResolver,
    metric_inputs: Mapping[str, ComponentKey] | None = None,
) -> tuple[dict[str, object], tuple[ComponentKey, ...]] | None:
    dependencies: set[ComponentKey] = set()
    if isinstance(spec, MetricSpec):
        required_dimensions = []
        for reference in _required_dimensions_contract(spec):
            semantic = resolve_reference(reference)
            if semantic is None:
                return None
            value, refs = semantic
            required_dimensions.append(value)
            dependencies.update(refs)
        fixed_grain = None
        normalized_fixed_grain = normalize_fixed_grain(spec.rendered_fixed_grain)
        if normalized_fixed_grain is not None:
            fixed_grain = []
            for reference in normalized_fixed_grain:
                semantic = resolve_reference(reference)
                if semantic is None:
                    return None
                value, refs = semantic
                fixed_grain.append(value)
                dependencies.update(refs)
        reaggregate = normalize_value(spec.rendered_reaggregate)
        if reaggregate is not None:
            for rule in reaggregate["rules"]:
                dimension = resolve_reference(rule["dimension"])
                if dimension is None:
                    return None
                rule["dimension"], refs = dimension
                dependencies.update(refs)
        return {
            "required_dimensions": UnorderedPayload(tuple(required_dimensions)),
            "fixed_grain": (
                None if fixed_grain is None else UnorderedPayload(tuple(fixed_grain))
            ),
            "reaggregate": reaggregate,
        }, tuple(dependencies)

    columns: list[dict[str, object]] = []
    for column in spec.matched_rendered_columns:
        if not column.partition:
            continue
        metric = _resolved_node(column.name, specs)
        component = (metric_inputs or {}).get(metric or "")
        column_reference = (
            (component, (component,)) if component else resolve_reference(column.name)
        )
        if column_reference is None:
            return None
        reference_value, reference_dependencies = column_reference
        dependencies.update(reference_dependencies)
        columns.append(
            {
                "reference": reference_value,
                "partition": normalize_value(column.partition),
            },
        )
    dimensions = []
    for reference in spec.rendered_dimensions:
        semantic = resolve_reference(reference)
        if semantic is None:
            return None
        value, refs = semantic
        dimensions.append(value)
        dependencies.update(refs)
    return {
        "columns": UnorderedPayload(tuple(columns)),
        "dimensions": UnorderedPayload(tuple(dimensions)),
    }, tuple(dependencies)


def _resolved_node(reference: str, specs: Mapping[str, NodeSpec]) -> str | None:
    reference = reference.split("[", 1)[0]
    if reference in specs:
        return reference
    parts = reference.split(".")
    for end in range(len(parts) - 1, 0, -1):
        candidate = ".".join(parts[:end])
        if candidate in specs:
            return candidate
    # Snapshot shorthand, not planner namespace inference: use the intrinsic
    # resolver's unique-suffix rule and never choose among ambiguous short names.
    return _resolve_node_name(parts[0], specs)


def _dimension_ref(
    reference: str,
    specs: Mapping[str, NodeSpec],
) -> tuple[str, str, str] | None:
    reference, _, role = reference.partition("[")
    parts = reference.split(".")
    if len(parts) < 2:
        return None
    node_name = _resolved_node(".".join(parts[:-1]), specs)
    return (node_name, parts[-1], role.removesuffix("]")) if node_name else None


def _filter_columns(
    filters: Iterable[str],
    cache: _FilterColumnCache,
) -> tuple[set[str], bool]:
    references: set[str] = set()
    for text in filters:
        parsed = cache.get(text)
        if parsed is None:
            try:
                query = parse(f"SELECT 1 WHERE ({text})")
                if any(item is not query.select for item in query.find_all(ast.Select)):
                    raise ValueError("unsupported_filter_subquery")
                role_references: dict[int, str] = {}
                role_markers: set[int] = set()
                for subscript in query.find_all(ast.Subscript):
                    index_columns = list(subscript.index.find_all(ast.Column))
                    if any(column.namespace for column in index_columns):
                        continue
                    if isinstance(subscript.expr, ast.Column) and (
                        role := extract_subscript_role(subscript)
                    ):
                        role_references[id(subscript.expr)] = (
                            f"{subscript.expr.identifier(quotes=False)}[{role}]"
                        )
                        role_markers.update(id(column) for column in index_columns)
                parsed = (
                    frozenset(
                        role_references.get(
                            id(column),
                            column.identifier(quotes=False)
                            + (f"[{column.role}]" if column.role else ""),
                        )
                        for column in query.find_all(ast.Column)
                        if id(column) not in role_markers
                    ),
                    True,
                    query,
                )
            except _PARSE_ERRORS:
                parsed = (frozenset(), False, None)
            cache[text] = parsed
        references.update(parsed[0])
        if not parsed[1]:
            return references, False
    return references, True


def _ancestors(
    parent: str,
    specs: Mapping[str, NodeSpec],
    cache: _AncestryCache,
) -> set[str] | None:
    """Find row-provider ancestry from analyzable SQL.

    Unlike the opaque walk in v2_dependencies, this requires a source or a
    transform/dimension with actual table inputs. The opaque walk also retains
    metric inputs and SQL captured when AST analysis is unsupported. Keep those
    fallback semantics separate from the evidence required for configured joins.
    """
    active: set[str] = set()

    def visit(name: str) -> frozenset[str] | None:
        if name in cache:
            return cache[name]
        if name in active:
            return None
        spec = specs.get(name)
        if isinstance(spec, SourceSpec):
            cache[name] = frozenset({name})
            return cache[name]
        if not isinstance(spec, (TransformSpec, DimensionSpec)):
            cache[name] = None
            return None
        try:
            query = spec.query_ast
            tables = list(query.find_all(ast.Table)) if query is not None else []
        except _PARSE_ERRORS:
            cache[name] = None
            return None
        if query is None:
            cache[name] = None
            return None
        cte_names = {cte.alias_or_name.identifier() for cte in query.ctes}
        tables = [table for table in tables if table.name.identifier() not in cte_names]
        if not tables:
            cache[name] = None
            return None
        active.add(name)
        result: set[str] = {name}
        for table in tables:
            upstream = _resolved_node(table.identifier(quotes=False), specs)
            ancestors = visit(upstream) if upstream else None
            if ancestors is None:
                active.remove(name)
                cache[name] = None
                return None
            result.update(ancestors)
        active.remove(name)
        cache[name] = frozenset(result)
        return cache[name]

    result = visit(parent)
    return set(result) if result is not None else None


def _metric_parent(metric: MetricSpec, specs: Mapping[str, NodeSpec]) -> str | None:
    try:
        query = metric.query_ast
        tables = list(query.find_all(ast.Table)) if query is not None else []
    except _PARSE_ERRORS:
        return None
    if len(tables) != 1:
        return None
    parent = _resolved_node(tables[0].identifier(quotes=False), specs)
    return parent if parent and not isinstance(specs[parent], MetricSpec) else None


def _derived_inputs(
    metric: MetricSpec,
    specs: Mapping[str, NodeSpec],
) -> tuple[MetricSpec, ...] | None:
    try:
        query = metric.query_ast
        if (
            query is None
            or query.ctes
            or query.select.from_ is not None
            or any(query.find_all(ast.Table))
            or any(query.find_all(ast.Wildcard))
        ):
            return None
        inputs = {}
        for column in query.find_all(ast.Column):
            name = _resolved_node(column.identifier(quotes=False), specs)
            spec = specs.get(name) if name else None
            if not isinstance(spec, MetricSpec) or column.role:
                return None
            inputs[spec.rendered_name] = spec
        return tuple(inputs[name] for name in sorted(inputs))
    except _PARSE_ERRORS:
        return None


def _context_link_index(specs: Mapping[str, NodeSpec]) -> _ContextLinkIndex:
    outgoing: defaultdict[str, list[_ContextLink]] = defaultdict(list)
    for source, spec in specs.items():
        if not isinstance(spec, LinkableNodeSpec):
            continue
        for link in spec.dimension_links:
            if not isinstance(
                link,
                (DimensionJoinLinkSpec, DimensionReferenceLinkSpec),
            ):
                continue
            target = link.rendered_dimension_node
            edge = (
                source,
                target,
                link,
                canonical_json(normalize_value(_dimension_link_contract(link))),
            )
            outgoing[source].append(edge)
    return {source: tuple(items) for source, items in outgoing.items()}


@dataclass(frozen=True)
class _ContextRoute:
    destination: _RouteState
    incoming: Mapping[_RouteState, tuple[tuple[_RouteState, _ContextLink], ...]]


def _context_route(
    roots: set[str],
    target: str,
    requested_role: str | None,
    specs: Mapping[str, NodeSpec],
    link_index: _ContextLinkIndex,
) -> _ContextRoute | None:
    # None accepts any role; "" permits unroled links only; a nonempty value
    # requires that exact sequence. States retain role progress for self-links.
    roles = tuple(requested_role.split("->")) if requested_role else ()
    destination = (target, len(roles))
    if target in roots and not requested_role:
        return _ContextRoute(destination, {destination: ()})
    reachable = {(root, 0) for root in roots}
    queue = deque(sorted(reachable))
    incoming: dict[_RouteState, list[tuple[_RouteState, _ContextLink]]] = defaultdict(
        list,
    )
    while queue:
        source, consumed = queue.popleft()
        for edge in link_index.get(source, ()):
            _, next_node, link, _ = edge
            link_roles = (
                tuple(link.role.split("->"))
                if link.role and requested_role is not None
                else ()
            )
            end = consumed + len(link_roles)
            if roles[consumed:end] != link_roles:
                continue
            if next_node not in specs:
                # Unseen links could reach the target: incomplete evidence is
                # unknown even when another complete route exists.
                return None
            state = (next_node, end)
            incoming[state].append(((source, consumed), edge))
            if state not in reachable:
                reachable.add(state)
                queue.append(state)
    if destination not in reachable:
        return None
    relevant: dict[_RouteState, tuple[tuple[_RouteState, _ContextLink], ...]] = {}
    queue = deque([destination])
    while queue:
        state = queue.popleft()
        if state in relevant:
            continue
        relevant[state] = tuple(incoming.get(state, ()))
        queue.extend(previous for previous, _ in relevant[state])
    return _ContextRoute(destination, relevant)


def _context_links(
    roots: set[str],
    targets: set[tuple[str, str | None]],
    specs: Mapping[str, NodeSpec],
    link_index: _ContextLinkIndex,
) -> tuple[list[tuple[str, str, object]], bool]:
    """Expose the selected edges for inspection without erasing route states."""
    relevant = {}
    for target, role in targets:
        route = _context_route(roots, target, role, specs, link_index)
        if route is None:
            return [], False
        for steps in route.incoming.values():
            for _, (source, next_node, link, link_key) in steps:
                relevant[source, link_key] = (source, next_node, link)
    return [relevant[key] for key in sorted(relevant)], True


def _configured_definition(
    key: ComponentKey,
    payload: object,
    dependencies: Iterable[tuple[str, ComponentKey]] = (),
    *,
    reason: str = "candidate_dimension_paths_over_approximated",
    unavailable: bool = False,
) -> ComponentDefinition:
    return ComponentDefinition(
        key=key,
        payload=payload,
        dependencies=tuple(sorted(set(dependencies))),
        precision="unknown" if unavailable else "conservative",
        reasons=(reason,),
        unavailable=unavailable,
        semantic_field="",
    )


def _demand_key(name: str, kind: str, context: object) -> ComponentKey:
    # Names identify addresses within a snapshot; they never enter the digest.
    return ComponentKey(
        name,
        kind,
        sha256(canonical_json(context).encode()).hexdigest(),
    )


@dataclass
class _ConfiguredBindings:
    """Declare route-bound fields using the same component graph as formulas.

    A field depends on its output and its route. Each route step depends on its
    predecessor, keeping shared lookup outputs attached to the foreign keys
    that supply them. The common evaluator handles missing evidence and cycles.
    """

    specs: Mapping[str, NodeSpec]
    definitions: dict[str, ComponentDefinition] = field(default_factory=dict)
    ancestry: _AncestryCache = field(default_factory=dict)
    join_columns: _JoinColumnCache = field(default_factory=dict)
    filter_columns: _FilterColumnCache = field(default_factory=dict)
    routes: dict[tuple[str, str, str | None], ComponentKey] = field(
        default_factory=dict,
    )
    link_index: _ContextLinkIndex = field(init=False)

    def __post_init__(self) -> None:
        self.link_index = _context_link_index(self.specs)

    def add(self, definition: ComponentDefinition) -> None:
        self.definitions[definition.key.token] = definition

    def route(self, parent: str, target: str, role: str | None) -> ComponentKey:
        cache_key = (parent, target, role)
        if cache_key in self.routes:
            return self.routes[cache_key]
        key = _demand_key(target, "demand_route", cache_key)
        self.routes[cache_key] = key
        roots = _ancestors(parent, self.specs, self.ancestry) or set()
        route = (
            _context_route(roots, target, role, self.specs, self.link_index)
            if roots
            else None
        )
        if route is None or (target in (roots or ()) and target != parent and not role):
            self.add(
                _configured_definition(
                    key,
                    {},
                    unavailable=True,
                    reason="planner_dimension_binding_unavailable"
                    if roots and target in roots
                    else "unresolved_dimension_context",
                ),
            )
            return key
        state_keys = {
            state: _demand_key(state[0], "demand_route_state", (cache_key, state))
            for state in route.incoming
        }
        for state, steps in route.incoming.items():
            node, consumed = state
            rows = ComponentKey(node, "rows")
            dependencies = [("rows", rows)]
            links = []
            incomplete = False
            for previous, (source, destination, link, link_key) in steps:
                edge_key = _demand_key(
                    destination,
                    "demand_link",
                    (cache_key, previous, state, link_key),
                )
                columns, parsed = _join_columns(
                    source,
                    destination,
                    link,
                    self.join_columns,
                )
                contract = (
                    _semantic_link_contract(source, destination, link)
                    if parsed
                    else None
                )
                if contract is None:
                    incomplete = True
                    continue
                predecessor = state_keys[previous]
                edge_dependencies = [("predecessor", predecessor)]
                join_keys = []
                for index, endpoint in enumerate((source, destination)):
                    endpoint_rows = ComponentKey(endpoint, "rows")
                    edge_dependencies.append((f"rows:{index}", endpoint_rows))
                    for column_node, column in sorted(columns):
                        if column_node == endpoint:
                            output = ComponentKey(endpoint, "output", column)
                            edge_dependencies.append((f"join:{index}:{column}", output))
                            join_keys.append({"endpoint": index, "output": output})
                self.add(
                    _configured_definition(
                        edge_key,
                        {
                            "predecessor": predecessor,
                            "link": contract,
                            "join_keys": UnorderedPayload(tuple(join_keys)),
                        },
                        edge_dependencies,
                    ),
                )
                links.append(edge_key)
                dependencies.append(("link", edge_key))
            self.add(
                _configured_definition(
                    state_keys[state],
                    {
                        "root": node in roots and consumed == 0,
                        "primary_key": sorted(
                            getattr(self.specs[node], "primary_key", None) or [],
                        ),
                        "incoming": UnorderedPayload(tuple(links)),
                    },
                    dependencies,
                    unavailable=incomplete,
                ),
            )
        self.add(
            _configured_definition(
                key,
                {"route": state_keys[route.destination]},
                [("route", state_keys[route.destination])],
            ),
        )
        return key

    def reference(
        self,
        parents: tuple[str, ...],
        reference: str,
        *,
        any_role: bool = False,
    ) -> _ReferenceEvidence | None:
        outputs = set()
        for parent in parents:
            qualified = (
                reference
                if "." in reference.partition("[")[0]
                else f"{parent}.{reference}"
            )
            resolved = _dimension_ref(qualified, self.specs)
            if resolved is None:
                return None
            target, column, role = resolved
            route = self.route(parent, target, None if any_role else role)
            output = ComponentKey(target, "output", column)
            key = _demand_key(
                target,
                "demand_output",
                (parent, column, None if any_role else role),
            )
            self.add(
                _configured_definition(
                    key,
                    {
                        "route": route,
                        "output": output,
                        "role": None if any_role else role,
                    },
                    [("route", route), ("output", output)],
                ),
            )
            outputs.add(key)
        if not outputs:
            return None
        return UnorderedPayload(tuple(sorted(outputs))), tuple(sorted(outputs))

    def context(
        self,
        metric: MetricSpec,
        parent: str,
        refs: set[str],
        filters: tuple[str, ...],
        key: ComponentKey,
    ) -> None:
        dependencies: list[tuple[str, ComponentKey]] = []
        values = []
        unavailable = False
        references = [(reference, False) for reference in refs]
        try:
            for column in metric.query_ast.find_all(ast.Column):
                reference = column.identifier(quotes=False)
                resolved = _dimension_ref(reference, self.specs)
                if resolved and isinstance(self.specs[resolved[0]], DimensionSpec):
                    references.append((reference, True))
        except _PARSE_ERRORS:
            unavailable = True
        for reference, any_role in references:
            semantic = self.reference((parent,), reference, any_role=any_role)
            if semantic is None:
                unavailable = True
                continue
            value, inputs = semantic
            values.append(value)
            dependencies.extend(("reference", item) for item in inputs)
        filter_payload, filter_inputs = _semantic_filters(
            filters,
            self.specs,
            refs,
            self.filter_columns,
            resolve_reference=lambda reference: self.reference((parent,), reference),
        )
        dependencies.extend(("filter", item) for item in filter_inputs)
        roots = _ancestors(parent, self.specs, self.ancestry)
        root_grains = []
        if roots is None:
            unavailable = True
        for root in roots or ():
            if isinstance(self.specs[root], (TransformSpec, DimensionSpec)):
                rows = ComponentKey(root, "rows")
                root_grains.append(
                    {
                        "rows": rows,
                        "primary_key": sorted(self.specs[root].primary_key or []),
                    },
                )
                dependencies.append(("root", rows))
        self.add(
            _configured_definition(
                key,
                {
                    "references": UnorderedPayload(tuple(values)),
                    "filters": filter_payload,
                    "root_grains": UnorderedPayload(tuple(root_grains)),
                },
                dependencies,
                unavailable=unavailable,
            ),
        )


async def compute_configured_v2_fingerprints(
    snapshot: SemanticGraphSnapshot,
    targets: Iterable[str] | None = None,
) -> V2FingerprintGraph:
    """Fingerprint configured metric dependencies and matching join roles."""
    specs = snapshot._specs
    selected = set(targets) if targets is not None else set(specs)
    # Intrinsic formulas never depend on readers. Configured contracts are
    # applied below through each consumer's demand context.
    formula_specs = {}
    for name, spec in specs.items():
        formula_specs[name] = (
            spec.model_copy(
                update={
                    "required_dimensions": [],
                    "fixed_grain": None,
                    "reaggregate": None,
                    "required_filters": [],
                    "recommended_filters": [],
                },
                deep=False,
            )
            if isinstance(spec, MetricSpec)
            else spec
        )
    formula_graph = await compute_v2_fingerprints(
        snapshot._with_internal_specs(formula_specs),
    )
    unsupported_metrics = {
        name
        for name, spec in specs.items()
        if isinstance(spec, MetricSpec)
        and formula_graph.nodes[name].precision != "precise"
    }
    bindings = _ConfiguredBindings(specs)
    metric_parents: dict[str, str | None] = {}
    derived_inputs: dict[str, tuple[MetricSpec, ...] | None] = {}
    parent_sets: dict[str, tuple[str, ...] | None] = {}
    requirements_cache: dict[str, tuple[str, ...] | None] = {}
    demands: dict[
        tuple[str, tuple[str, ...], tuple[str, ...]],
        tuple[ComponentKey, ComponentKey] | None,
    ] = {}

    def parents_for(
        metric: MetricSpec,
        active: frozenset[str] = frozenset(),
    ) -> tuple[str, ...] | None:
        name = metric.rendered_name
        if name in active:
            return None
        if name in parent_sets:
            return parent_sets[name]
        result: tuple[str, ...]
        parent = metric_parents.setdefault(name, _metric_parent(metric, specs))
        if parent is not None:
            result = (parent,)
        else:
            children = derived_inputs.setdefault(name, _derived_inputs(metric, specs))
            if children is None:
                parent_sets[name] = None
                return None
            parents: set[str] = set()
            for child in children:
                child_parents = parents_for(child, active | {name})
                if child_parents is None:
                    parent_sets[name] = None
                    return None
                parents.update(child_parents)
            result = tuple(sorted(parents))
        parent_sets[name] = result
        return result

    def resolve_filters(
        metrics: list[MetricSpec],
        filters: tuple[str, ...],
    ) -> tuple[str, ...] | None:
        pending = deque(metrics)
        visited: set[str] = set()
        entries: list[RequirementEntry] = []
        while pending:
            metric = pending.popleft()
            name = metric.rendered_name
            if name in visited:
                continue
            visited.add(name)
            if parents_for(metric) is None:
                return None
            entries.extend(
                RequirementEntry(
                    attributes=requirement.dimension,
                    default=requirement.default,
                    required=False,
                    metrics=frozenset({name}),
                )
                for requirement in _effective_filter_requirements(metric)
            )
            if metric_parents[name] is None:
                pending.extend(derived_inputs[name] or ())
        cache_key = canonical_json([sorted(visited), filters])
        if cache_key not in requirements_cache:
            try:
                applied, _ = apply_requirements(entries, list(filters))
                requirements_cache[cache_key] = tuple(applied)
            except (DJException, TypeError, ValueError):
                requirements_cache[cache_key] = None
        return requirements_cache[cache_key]

    def add_demand(
        metric: MetricSpec,
        dimensions: tuple[str, ...],
        filters: tuple[str, ...],
    ) -> tuple[ComponentKey, ComponentKey] | None:
        name = metric.rendered_name
        if name not in formula_graph.nodes:
            return None
        cache_key = (name, dimensions, filters)
        if cache_key in demands:
            return demands[cache_key]
        demands[cache_key] = None
        # resolve_filters validates and discovers every input before demands
        # are declared, including nested metrics and their row providers.
        parents = cast(tuple[str, ...], parent_sets[name])

        def resolve_reference(reference: str) -> _ReferenceEvidence | None:
            return bindings.reference(parents, reference)

        semantic_contract = _semantic_contract(metric, specs, resolve_reference)
        if semantic_contract is None:
            return None
        contract, contract_inputs = semantic_contract
        refs = set(dimensions) | set(metric.rendered_required_dimensions)
        refs.update(metric.rendered_fixed_grain or ())
        if metric.rendered_reaggregate:
            refs.update(rule.dimension for rule in metric.rendered_reaggregate.rules)
        filter_refs, parsed = _filter_columns(filters, bindings.filter_columns)
        if not parsed:
            return None
        refs.update(filter_refs)
        rows_key = _demand_key(name, "demand_rows", [dimensions, filters])
        value_key = _demand_key(name, "demand_value", [dimensions, filters])
        parent = metric_parents[name]
        if parent is not None:
            context_key = _demand_key(name, "demand_context", [dimensions, filters])
            qualified_refs = {
                reference
                if "." in reference.partition("[")[0]
                else f"{parent}.{reference}"
                for reference in refs
            }
            bindings.context(metric, parent, qualified_refs, filters, context_key)
            row_inputs = [
                ("context", context_key),
                *(("contract-reference", key) for key in contract_inputs),
            ]
            if name in unsupported_metrics:
                formula_inputs = [
                    ("formula-calculation", ComponentKey(name, "calculation")),
                ]
                reason = "unsupported_metric_formula_fallback"
            else:
                formula_inputs = [
                    ("metric-output", ComponentKey(name, "output", output))
                    for output in formula_graph.nodes[name].outputs
                ]
                reason = "candidate_dimension_paths_over_approximated"
            row_inputs.extend(
                formula_inputs
                if name in unsupported_metrics
                else [("formula-rows", ComponentKey(name, "rows"))],
            )
            bindings.add(
                _configured_definition(rows_key, contract, row_inputs, reason=reason),
            )
            value_inputs = [
                *formula_inputs,
                ("rows", rows_key),
                *(("contract-reference", key) for key in contract_inputs),
            ]
            bindings.add(
                _configured_definition(
                    value_key,
                    contract,
                    value_inputs,
                    reason=reason,
                ),
            )
        else:
            children = derived_inputs[name] or ()
            child_values = {}
            child_rows = []
            for child in children:
                demand = add_demand(child, tuple(sorted(refs)), filters)
                if demand is None:
                    return None
                child_rows.append(("input-rows", demand[0]))
                child_values[child.rendered_name] = demand[1]
            formula, formula_dependencies = _derived_formula_contract(
                metric,
                specs,
                contract,
                contract_inputs,
                inputs=child_values,
            )
            dependencies = [
                *child_rows,
                *(("formula-input", key) for key in formula_dependencies),
            ]
            bindings.add(
                _configured_definition(
                    rows_key,
                    formula,
                    dependencies,
                    reason="derived_metric_dependencies_conservative",
                ),
            )
            bindings.add(
                _configured_definition(
                    value_key,
                    contract,
                    [
                        ("rows", rows_key),
                        *(("contract-reference", key) for key in contract_inputs),
                    ],
                    reason="derived_metric_dependencies_conservative",
                ),
            )
        demands[cache_key] = rows_key, value_key
        return rows_key, value_key

    consumer_keys: dict[
        str,
        tuple[ComponentKey, ComponentKey, dict[str, ComponentKey]],
    ] = {}
    for name, spec in specs.items():
        if name not in selected or not isinstance(spec, (MetricSpec, CubeSpec)):
            continue
        metrics = (
            [spec]
            if isinstance(spec, MetricSpec)
            else [specs.get(metric) for metric in spec.rendered_metrics]
        )
        requested = [metric for metric in metrics if isinstance(metric, MetricSpec)]
        filters = () if isinstance(spec, MetricSpec) else tuple(spec.rendered_filters)
        dimensions = (
            () if isinstance(spec, MetricSpec) else tuple(spec.rendered_dimensions)
        )
        effective_filters = resolve_filters(requested, filters)
        unavailable = len(requested) != len(metrics) or effective_filters is None
        row_inputs = []
        value_inputs = []
        metric_inputs = {}
        parents: set[str] = set()
        for metric in requested:
            parents.update(parents_for(metric) or ())
            demand = (
                add_demand(metric, dimensions, effective_filters)
                if effective_filters is not None
                else None
            )
            if demand is None:
                unavailable = True
                continue
            row_inputs.append(("metric:rows", demand[0]))
            value_inputs.append(("metric:value", demand[1]))
            metric_inputs[metric.rendered_name] = demand[1]
        semantic_contract = _semantic_contract(
            spec,
            specs,
            lambda reference: bindings.reference(tuple(sorted(parents)), reference),
            metric_inputs,
        )
        contract: dict[str, object]
        contract_inputs: tuple[ComponentKey, ...]
        if semantic_contract is None:
            unavailable = True
            contract, contract_inputs = {}, ()
        else:
            contract, contract_inputs = semantic_contract
        row_key = ComponentKey(name, "configured_rows")
        full_key = ComponentKey(name, "configured_full")
        if isinstance(spec, CubeSpec):
            row_inputs.extend(value_inputs)
        reason = (
            "cube_blending_rows_conservative"
            if isinstance(spec, CubeSpec)
            else "configured_demand_unavailable"
            if unavailable
            else "candidate_dimension_paths_over_approximated"
        )
        bindings.add(
            _configured_definition(
                row_key,
                {},
                row_inputs,
                reason=reason,
                unavailable=unavailable or not requested,
            ),
        )
        bindings.add(
            _configured_definition(
                full_key,
                contract,
                [
                    ("rows", row_key),
                    *value_inputs,
                    *(("contract-reference", key) for key in contract_inputs),
                ],
                reason="configured_demand_unavailable" if unavailable else reason,
                unavailable=unavailable or not requested,
            ),
        )
        consumer_keys[name] = row_key, full_key, metric_inputs

    results = _evaluate_definitions(bindings.definitions, formula_graph.components)
    components = dict(formula_graph.components)
    dependencies = dict(formula_graph.bindings)
    for definition in bindings.definitions.values():
        components[definition.key] = results[definition.key.token]
        dependencies[definition.key] = definition.dependencies
    nodes = {
        name: node for name, node in formula_graph.nodes.items() if name in selected
    }
    for name, (rows_key, full_key, outputs) in consumer_keys.items():
        full = components[full_key]
        nodes[name] = NodeComponents(
            outputs=MappingProxyType(
                {
                    amenable_name(metric): components[key]
                    for metric, key in outputs.items()
                },
            ),
            rows=components[rows_key],
            full=full,
            precision=full.precision,
            reasons=full.reasons,
        )
    return V2FingerprintGraph(
        nodes=MappingProxyType(nodes),
        components=MappingProxyType(components),
        bindings=MappingProxyType(
            {key: tuple(sorted(value)) for key, value in dependencies.items()},
        ),
    )
