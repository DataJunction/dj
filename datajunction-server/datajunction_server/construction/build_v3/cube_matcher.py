"""
Cube matching logic for SQL generation (V3).

This module provides functions to find cubes that can satisfy a metrics query,
enabling direct querying from materialized cube tables instead of computing
from scratch.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence

from sqlalchemy import and_, select
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased, joinedload, load_only, noload, selectinload

from datajunction_server.construction.build_v3.decomposition import (
    _reaggregate_dimension_requested,
    is_derived_metric,
    missing_reaggregate_dimensions,
)
from datajunction_server.construction.build_v3.dimension_refs import (
    split_dimension_ref,
)
from datajunction_server.construction.build_v3.dimensions import parse_dimension_ref
from datajunction_server.construction.build_v3.fanout import (
    cube_fanout_risks,
    fanout_blockers,
)
from datajunction_server.construction.build_v3.filters import (
    bounds_from_filters,
    parse_and_resolve_filters,
)
from datajunction_server.construction.build_v3.metrics import (
    generate_metrics_sql,
)
from datajunction_server.construction.build_v3.preagg_freshness import (
    cube_covers_query_range,
)
from datajunction_server.construction.build_v3.types import (
    BuildContext,
    ColumnMetadata,
    DecomposedMetricInfo,
    GeneratedMeasuresSQL,
    GeneratedSQL,
    GrainGroupSQL,
    ResolvedExecutionContext,
)
from datajunction_server.construction.build_v3.utils import (
    extract_filter_dimension_refs,
)
from datajunction_server.database.catalog import Catalog
from datajunction_server.database.column import Column
from datajunction_server.database.engine import Engine
from datajunction_server.database.node import Node, NodeRelationship, NodeRevision
from datajunction_server.database.partition import Partition
from datajunction_server.errors import DJInvalidInputException, DJWarning, ErrorCode
from datajunction_server.instrumentation.provider import timed
from datajunction_server.models.decompose import Aggregability
from datajunction_server.models.dialect import Dialect
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.reaggregate import (
    ReaggregationFunction,
    dimension_reaggregate_rules,
)
from datajunction_server.naming import SEPARATOR, amenable_name
from datajunction_server.sql.decompose import MetricComponentExtractor
from datajunction_server.sql.parsing import ast
from datajunction_server.utils import get_settings

logger = logging.getLogger(__name__)


# Sentinel returned by _required_filter_dimensions when a filter cannot be
# parsed: coverage can't be proven, so cube matching must fail SAFE (reject the
# cube and fall back) rather than fail open and emit invalid SQL.
_FILTER_COVERAGE_UNKNOWN = object()
ReaggregateRequirement = tuple[str, str, ReaggregationFunction]


def _cube_dimension_covers_reaggregate_dimension(
    protected_dimension: str,
    cube_dimension: str,
) -> bool:
    """
    Return whether a cube dimension materializes a protected dimension.

    Nothing here is specific to reaggregate — `fixed_grain` reuses it for its
    partition dimension. Worth renaming to `_cube_dimension_covers` once both
    features have landed.
    """
    if _reaggregate_dimension_requested(protected_dimension, [cube_dimension]):
        return True

    protected_base, protected_role = split_dimension_ref(protected_dimension)
    cube_base, cube_role = split_dimension_ref(cube_dimension)
    if protected_role != cube_role:
        return False

    # Deployment validation allows a metric to author the protected dimension as
    # a bare parent column (the same form required_dimensions accepts). Cubes
    # expose dimensions as fully-qualified element names, so compare the short
    # column name for that narrow compatibility case.
    if "." not in protected_base:
        return protected_base == cube_base.rsplit(".", 1)[-1]
    return False


def _missing_reaggregate_requirements(
    requirements: list[ReaggregateRequirement],
    cube_dims: set[str],
) -> list[ReaggregateRequirement]:
    """
    Reaggregate requirements not covered by a cube's materialized dimensions.
    """
    return [
        requirement
        for requirement in requirements
        if not any(
            _cube_dimension_covers_reaggregate_dimension(
                requirement[1],
                cube_dim,
            )
            for cube_dim in cube_dims
        )
    ]


async def _metric_graph_has_reaggregate(
    session: AsyncSession,
    metrics: list[str],
) -> bool:
    """
    Cheaply test whether requested metrics or metric ancestors use reaggregate.
    """
    seen: set[str] = set()
    pending = set(metrics)
    ParentNode = aliased(Node)

    while pending:
        batch = sorted(pending - seen)
        if not batch:
            break
        seen.update(batch)
        result = await session.execute(
            select(
                Node.name,
                NodeRevision.reaggregate,
                ParentNode.name.label("parent_name"),
            )
            .select_from(Node)
            .join(
                NodeRevision,
                and_(
                    Node.id == NodeRevision.node_id,
                    Node.current_version == NodeRevision.version,
                ),
            )
            .outerjoin(NodeRelationship, NodeRelationship.child_id == NodeRevision.id)
            .outerjoin(
                ParentNode,
                and_(
                    NodeRelationship.parent_id == ParentNode.id,
                    ParentNode.type == NodeType.METRIC,
                ),
            )
            .where(Node.name.in_(batch))
            .where(Node.type == NodeType.METRIC),
        )
        for _, reaggregate, parent_name in result.all():
            if reaggregate:
                return True
            if parent_name and parent_name not in seen:
                pending.add(parent_name)

    return False


async def _reaggregate_requirements_for_metrics_if_needed(
    session: AsyncSession,
    metrics: list[str],
    dimensions: list[str],
) -> list[ReaggregateRequirement]:
    """
    Run full metric decomposition only when reaggregate is possible.
    """
    if not await _metric_graph_has_reaggregate(session, metrics):
        return []
    return await _reaggregate_requirements_for_metrics(session, metrics, dimensions)


# (metric name, dimension the cube must retain)
FixedGrainRequirement = tuple[str, str]


def _fixed_grain_requirements_for_cube_metrics(
    cube: NodeRevision,
    metrics: list[str],
) -> list[FixedGrainRequirement]:
    """
    Partition dimensions the requested metrics need this cube to carry.
    """
    metric_names = set(metrics)
    requirements: list[FixedGrainRequirement] = [
        (metric_revision.name, dimension)
        for metric_revision in cube.metric_node_revisions()
        if metric_revision
        and metric_revision.name in metric_names
        and metric_revision.fixed_grain
        for dimension in metric_revision.fixed_grain
    ]
    return list(dict.fromkeys(requirements))


def missing_fixed_grain_requirements(
    cube: NodeRevision,
    metrics: list[str],
) -> list[FixedGrainRequirement]:
    """
    Partition dimensions a cube does not materialize.

    A global grain (`[]`) requires nothing, so it is always covered.
    """
    cube_dims = set(cube.cube_dimensions())
    return [
        requirement
        for requirement in _fixed_grain_requirements_for_cube_metrics(cube, metrics)
        if not any(
            _cube_dimension_covers_reaggregate_dimension(requirement[1], cube_dim)
            for cube_dim in cube_dims
        )
    ]


def _reaggregate_requirements_for_cube_metrics(
    cube: NodeRevision,
    metrics: list[str],
    requested_dimensions: list[str],
) -> list[ReaggregateRequirement]:
    """
    Reaggregation requirements that are absent from the output grain.
    """
    requirements: list[ReaggregateRequirement] = []
    metric_names = set(metrics)
    for metric_revision in cube.metric_node_revisions():
        if (
            not metric_revision
            or metric_revision.name not in metric_names
            or not metric_revision.reaggregate
        ):
            continue
        for rule in dimension_reaggregate_rules(metric_revision.reaggregate):
            if not _reaggregate_dimension_requested(
                rule.dimension,
                requested_dimensions,
            ):
                requirements.append(
                    (
                        metric_revision.name,
                        rule.dimension,
                        rule.fn,
                    ),
                )
    return requirements


async def _reaggregate_requirements_for_metrics(
    session: AsyncSession,
    metrics: list[str],
    requested_dimensions: list[str],
) -> list[ReaggregateRequirement]:
    """
    Reaggregation requirements from full metric decomposition.

    Direct cube metadata only sees the metrics declared on the cube. Decomposition
    also catches derived metrics whose base components carry reaggregate rules.
    """
    requirements: list[ReaggregateRequirement] = []
    for metric_name in metrics:
        extractor = await MetricComponentExtractor.from_node_name(
            metric_name,
            session,
        )
        components, _ = await extractor.extract(session)
        for component in components:
            reaggregate = component.rule.reaggregate
            if (
                reaggregate
                and not _reaggregate_dimension_requested(
                    reaggregate.dimension,
                    requested_dimensions,
                )
                and (
                    metric_name,
                    reaggregate.dimension,
                    reaggregate.fn,
                )
                not in requirements
            ):
                requirements.append(
                    (
                        metric_name,
                        reaggregate.dimension,
                        reaggregate.fn,
                    ),
                )
    return requirements


def _reaggregate_requirements_for_decomposed_metrics(
    decomposed_metrics: dict[str, DecomposedMetricInfo],
    metrics: list[str],
    requested_dimensions: list[str],
) -> list[ReaggregateRequirement]:
    """
    Reaggregation requirements from already-decomposed planner context.
    """
    requirements: list[ReaggregateRequirement] = []
    metric_names = set(metrics)
    for metric_name, decomposed in decomposed_metrics.items():
        if metric_name not in metric_names:
            continue
        for component in decomposed.components:
            reaggregate = component.rule.reaggregate
            if reaggregate and not _reaggregate_dimension_requested(
                reaggregate.dimension,
                requested_dimensions,
            ):
                requirement = (
                    metric_name,
                    reaggregate.dimension,
                    reaggregate.fn,
                )
                if requirement not in requirements:
                    requirements.append(requirement)
    return requirements


def _reaggregate_dimensions_for_cube_metrics(
    cube: NodeRevision,
    metrics: list[str],
    requested_dimensions: list[str],
) -> list[str]:
    """
    Protected dimensions a cube must materialize for semi-additive rollups.
    """
    required: list[str] = []
    for _, dimension, _ in _reaggregate_requirements_for_cube_metrics(
        cube,
        metrics,
        requested_dimensions,
    ):
        if dimension not in required:
            required.append(dimension)
    return required


def _format_reaggregate_requirements(
    requirements: list[ReaggregateRequirement],
) -> list[str]:
    """Human-readable semi-additive requirements for error messages."""
    return [
        f"{metric} -> {dimension} ({function.value})"
        for metric, dimension, function in requirements
    ]


def validate_cube_covers_reaggregate_dimensions(
    cube: NodeRevision,
    metrics: list[str],
    dimensions: list[str],
    *,
    decomposed_metrics: dict[str, DecomposedMetricInfo] | None = None,
    additional_requirements: list[ReaggregateRequirement] | None = None,
    usage: str = "Cube",
    http_status_code: int = 422,
) -> None:
    """
    Fail loud when a materialized cube cannot safely serve semi-additive metrics.

    V1 materialized cube usage is only safe for semi-additive metrics when the
    cube itself retains the protected dimension. Otherwise querying the cube can
    silently merge across that dimension with the wrong Druid aggregator.
    """
    requirements = _reaggregate_requirements_for_cube_metrics(
        cube,
        metrics,
        dimensions,
    )
    if decomposed_metrics is not None:
        for requirement in _reaggregate_requirements_for_decomposed_metrics(
            decomposed_metrics,
            metrics,
            dimensions,
        ):
            if requirement not in requirements:
                requirements.append(requirement)
    for requirement in additional_requirements or []:
        if requirement not in requirements:
            requirements.append(requirement)

    cube_dims = set(cube.cube_dimensions())
    missing_requirements = _missing_reaggregate_requirements(requirements, cube_dims)
    if not missing_requirements:
        return

    raise DJInvalidInputException(
        f"{usage} `{cube.name}` cannot safely use materialized semi-additive "
        "metric(s) because it does not materialize protected dimension(s) "
        f"{_format_reaggregate_requirements(missing_requirements)}. "
        "Add the protected dimension to the cube, or run the query with "
        "use_materialized=false.",
        http_status_code=http_status_code,
    )


def validate_cube_reaggregate_materialization(
    cube: NodeRevision,
    decomposed_metrics: dict[str, DecomposedMetricInfo] | None = None,
) -> None:
    """
    Guard Druid cube materialization from baking in semi-additive misaggregation.

    V1 does not materialize collapsed semi-additive metrics unless the cube grain
    includes the protected dimension. This avoids generating a Druid metricsSpec
    that sums first/last/min/max collapse inputs across the protected dimension.
    """
    validate_cube_covers_reaggregate_dimensions(
        cube,
        cube.cube_node_metrics,
        cube.cube_node_dimensions,
        decomposed_metrics=decomposed_metrics,
        usage="Cube",
        http_status_code=400,
    )


async def _required_filter_dimensions(
    session: AsyncSession,
    filters: list[str] | None,
) -> list[str] | object:
    """
    The role-qualified dimension refs a cube must cover for a set of filters.

    Uses the shared ``extract_filter_dimension_refs`` normalization (so this
    can't drift from the builder's filter→dimension handling) and then drops
    refs that point at METRIC nodes: those are HAVING predicates applied on the
    aggregated result, not columns that must exist in the cube's table.

    Returns the list of required dimension refs, or ``_FILTER_COVERAGE_UNKNOWN``
    if any filter cannot be parsed (caller must then reject the cube).
    """
    if not filters:
        return []
    try:
        refs = extract_filter_dimension_refs(filters)
    except Exception:  # noqa: BLE001
        # A filter we can't parse can't be proven covered — fail safe.
        logger.warning("[BuildV3] Unparseable filter; skipping cube match")
        return _FILTER_COVERAGE_UNKNOWN

    if not refs:
        return []

    # A filter ref whose FULL name is a metric node (e.g. "v3.total_revenue" in
    # "v3.total_revenue > 100") is a HAVING predicate, not a dimension the cube
    # must materialize — mirrors classify_filters' metric/dimension split.
    # Only name/type are needed to spot metric refs; skip the default heavy
    # NodeRevision eager-load tree.
    metric_nodes = await Node.get_by_names(
        session,
        refs,
        options=[load_only(Node.name, Node.type)],
    )
    metric_ref_names = {
        node.name for node in metric_nodes if node.type == NodeType.METRIC
    }
    return [ref for ref in refs if ref not in metric_ref_names]


@timed("dj.cube_matching.ms")
async def find_matching_cube(
    session: AsyncSession,
    metrics: list[str],
    dimensions: list[str],
    require_availability: bool = True,
    filters: list[str] | None = None,
) -> NodeRevision | None:
    """
    Find a cube that covers all requested metrics and dimensions.

    A cube matches if:
    1. It contains all requested metrics (by node name)
    2. It covers every REQUIRED dimension — the union of requested ``dimensions``
       and the dimension refs used in ``filters`` (a filter on a dimension the
       cube's materialized table lacks would produce invalid SQL, so such cubes
       are rejected and the query falls back to the metric's own engine).
       Coverage is role-sensitive (``date_id[order]`` is not satisfied by
       ``date_id[ship]``). Metric-threshold filters (HAVING) are NOT required.
    3. Cube has availability state (materialized) - configurable with require_availability
    4. With ``cube_range_gating`` on (and availability required), the cube's
       availability range covers each date bound the filters state on its
       temporal partition. Otherwise the query falls back.
    5. With require_availability, the query includes a dimension at or past each
       fan-out link of the cube that inflates a requested metric (see
       construction/build_v3/fanout.py). Otherwise the cube rows repeat across a
       join the query does not ask for, and the query goes to the warehouse.

    With ``cube_serve_previous_version`` on, when no current revision matches,
    the newest previous revision of a candidate cube can match instead (see
    ``_find_previous_cube_revision``).

    Args:
        session: Database session
        metrics: List of metric node names
        dimensions: List of dimension references (e.g., "default.date_dim.date_id")
        require_availability: If True, only consider cubes with availability defined
        filters: Optional filter predicates. Any DIMENSION referenced here must
            also be covered by the cube, even when it is not a requested
            ``dimension``. Metric (HAVING) filters impose no coverage requirement.

    Returns:
        Matching cube NodeRevision if found, None otherwise
    """
    if not metrics:
        return None

    required_filter_dims = await _required_filter_dimensions(session, filters)
    if required_filter_dims is _FILTER_COVERAGE_UNKNOWN:
        # Couldn't prove filter coverage — fail safe, don't match any cube.
        return None
    # The full role-sensitive coverage requirement: requested dims ∪ filter dims.
    required_dims = set(dimensions) | set(required_filter_dims)  # type: ignore[arg-type]
    # The bounds the filters state, for the availability range gate.
    settings = get_settings()
    serve_previous = require_availability and settings.cube_serve_previous_version
    gate_range = bool(require_availability and filters and settings.cube_range_gating)
    read_bounds = bool(filters and (gate_range or serve_previous))
    lower_bounds = (
        bounds_from_filters(filters or [], upper=False) if read_bounds else {}
    )
    upper_bounds = bounds_from_filters(filters or [], upper=True) if read_bounds else {}

    # Build query for cubes
    statement = (
        select(Node)
        .where(Node.type == NodeType.CUBE)
        .where(Node.deactivated_at.is_(None))
        .join(
            NodeRevision,
            and_(
                Node.id == NodeRevision.node_id,
                Node.current_version == NodeRevision.version,
            ),
        )
        .options(
            noload(Node.created_by),  # Prevent User N+1 queries
            noload(Node.tags),  # Prevent Tag selectin chain
            joinedload(Node.current).options(
                noload(NodeRevision.created_by),  # Prevent User N+1 queries
                # NOTE: don't noload Catalog.engines — find_matching_cube is
                # also called from resolve_dialect_and_engine_for_metrics which
                # later reads catalog.engines on the same Catalog instance.
                # noload would poison the session identity map and break
                # downstream engine resolution.
                # NOTE: don't noload Column.attributes — Columns are identity-
                # mapped by id and downstream code reads col.has_primary_key_
                # attribute(); noload here would poison those reads.
                selectinload(NodeRevision.cube_elements).options(
                    selectinload(Column.node_revision).options(
                        noload(NodeRevision.created_by),  # Prevent User N+1 queries
                    ),
                ),
                joinedload(NodeRevision.availability),
                selectinload(NodeRevision.materializations),
                selectinload(NodeRevision.columns).options(
                    selectinload(Column.partition).selectinload(Partition.column),
                ),
            ),
        )
    )

    # Filter: cube must contain all requested metrics
    # Cube elements use amenable name format (e.g., "default_DOT_metric" instead of "default.metric")
    for metric_name in metrics:
        amenable_metric_name = amenable_name(metric_name)
        statement = statement.filter(
            NodeRevision.cube_elements.any(Column.name == amenable_metric_name),
        )

    result = await session.execute(statement)
    candidate_cubes = result.unique().scalars().all()
    reaggregate_requirements = (
        await _reaggregate_requirements_for_metrics_if_needed(
            session,
            metrics,
            dimensions,
        )
        if candidate_cubes
        else []
    )

    # Find the best matching cube (smallest grain that covers all dimensions)
    best_match: NodeRevision | None = None
    best_grain_size = float("inf")

    for cube_node in candidate_cubes:
        cube_rev = cube_node.current
        if not cube_rev:
            continue  # pragma: no cover
        if not _cube_revision_serves(
            cube_rev,
            metrics,
            dimensions,
            required_dims,
            reaggregate_requirements,
            require_availability=require_availability,
            gate_range=gate_range,
            lower_bounds=lower_bounds,
            upper_bounds=upper_bounds,
        ):
            continue

        # Found a match - prefer smallest grain (less roll-up work)
        cube_dims = set(cube_rev.cube_dimensions())
        if len(cube_dims) < best_grain_size:
            # Only a routed query reads the cube's rows; a lookup that does not
            # require availability only reads the cube's partition columns.
            if require_availability:
                blockers = fanout_blockers(
                    await cube_fanout_risks(session, cube_rev),
                    metrics,
                    required_dims,
                )
                if blockers:
                    logger.info(
                        "[BuildV3] Cube %s skipped: the query does not include a "
                        "dimension at or past fan-out link(s) %s",
                        cube_rev.name,
                        [blocker.link for blocker in blockers],
                    )
                    continue
            best_match = cube_rev
            best_grain_size = len(cube_dims)
            logger.debug(
                f"[BuildV3] Found matching cube {cube_rev.name} "
                f"(grain_size={len(cube_dims)})",
            )

    if best_match is None and serve_previous and candidate_cubes:
        best_match = await _find_previous_cube_revision(
            session,
            candidate_cubes,
            metrics,
            dimensions,
            required_dims,
            reaggregate_requirements,
            lower_bounds=lower_bounds,
            upper_bounds=upper_bounds,
        )

    if best_match:
        logger.info(
            f"[BuildV3] Using cube {best_match.name} for "
            f"metrics={metrics}, dims={dimensions}",
        )

    return best_match


def _cube_revision_serves(
    cube_rev: NodeRevision,
    metrics: list[str],
    dimensions: list[str],
    required_dims: set[str],
    reaggregate_requirements: list,
    *,
    require_availability: bool,
    gate_range: bool,
    lower_bounds: Mapping[str, int],
    upper_bounds: Mapping[str, int],
) -> bool:
    """
    Whether one cube revision can serve the query: rules 3 and 2 of
    ``find_matching_cube`` (availability, dimension coverage, reaggregate and
    fixed-grain requirements), then rule 4 (the range gate) when ``gate_range``.
    """
    # Check availability if required
    if require_availability and not cube_rev.availability:
        logger.debug(
            f"[BuildV3] Cube {cube_rev.name} skipped: no availability",
        )
        return False

    # Coverage: the cube must cover every REQUIRED dimension — requested
    # grouping dims AND dimensions referenced in filters. A single
    # role-sensitive subset check keeps grouping and filter coverage
    # consistent (a filter on a dim the cube lacks would otherwise emit
    # Druid SQL referencing a missing column).
    cube_dims = set(cube_rev.cube_dimensions())

    missing_required_dims = required_dims - cube_dims
    cube_reaggregate_requirements = _reaggregate_requirements_for_cube_metrics(
        cube_rev,
        metrics,
        dimensions,
    )
    for requirement in reaggregate_requirements:
        if requirement not in cube_reaggregate_requirements:
            cube_reaggregate_requirements.append(requirement)
    missing_reaggregate_requirements = _missing_reaggregate_requirements(
        cube_reaggregate_requirements,
        cube_dims,
    )
    if missing_required_dims:
        logger.debug(
            f"[BuildV3] Cube {cube_rev.name} dims {cube_dims} "
            f"don't cover required {required_dims}",
        )
        return False
    if missing_reaggregate_requirements:
        logger.debug(
            f"[BuildV3] Cube {cube_rev.name} dims {cube_dims} "
            f"don't cover reaggregate requirements "
            f"{_format_reaggregate_requirements(missing_reaggregate_requirements)}",
        )
        return False
    missing_grain = missing_fixed_grain_requirements(cube_rev, metrics)
    if missing_grain:
        logger.debug(
            f"[BuildV3] Cube {cube_rev.name} dims {cube_dims} "
            f"don't cover fixed_grain partition(s) {missing_grain}",
        )
        return False
    # Last, so a cube skipped for another reason logs no range warning.
    return not gate_range or cube_covers_query_range(
        cube_rev,
        lower_bounds,
        upper_bounds,
    )


async def _find_previous_cube_revision(
    session: AsyncSession,
    candidate_cubes: Sequence[Node],
    metrics: list[str],
    dimensions: list[str],
    required_dims: set[str],
    reaggregate_requirements: list,
    *,
    lower_bounds: Mapping[str, int],
    upper_bounds: Mapping[str, int],
) -> NodeRevision | None:
    """
    The newest previous revision of a candidate cube that can serve the query,
    or None (IMP-1, ``cube_serve_previous_version``).

    After a version bump, the new revision has no data until its workflow runs,
    and then only the days that run loaded. The previous revision's table still
    holds what it held. A previous revision serves only when:

    - it passes the same checks as a current revision, and its availability
      range covers the query's range (the range gate always applies here);
    - each requested metric has the same query as the current metric. The
      metric components, and so the table columns, are named from that query.

    Of the cubes that pass, the newest revision of each is a candidate, and the
    smallest grain wins. The caller marks the result stale (see
    ``build_sql_from_cube_impl``).
    """
    current_queries = dict(
        (
            await session.execute(
                select(Node.name, NodeRevision.query)
                .join(
                    NodeRevision,
                    and_(
                        Node.id == NodeRevision.node_id,
                        Node.current_version == NodeRevision.version,
                    ),
                )
                .where(Node.name.in_(metrics)),
            )
        ).all(),
    )
    statement = (
        select(NodeRevision)
        .join(Node, Node.id == NodeRevision.node_id)
        .where(NodeRevision.node_id.in_([cube.id for cube in candidate_cubes]))
        .where(NodeRevision.version != Node.current_version)
        .where(NodeRevision.availability.has())
        .order_by(NodeRevision.id.desc())
        .options(
            noload(NodeRevision.created_by),
            selectinload(NodeRevision.cube_elements).options(
                selectinload(Column.node_revision).options(
                    noload(NodeRevision.created_by),
                ),
            ),
            joinedload(NodeRevision.availability),
            selectinload(NodeRevision.materializations),
            selectinload(NodeRevision.columns).options(
                selectinload(Column.partition).selectinload(Partition.column),
            ),
        )
    )
    revisions = (await session.execute(statement)).unique().scalars().all()

    best_match: NodeRevision | None = None
    best_grain_size = float("inf")
    tried: set[int] = set()
    for cube_rev in revisions:
        if cube_rev.node_id in tried:
            continue
        elements = {
            element.name: element.node_revision for element in cube_rev.cube_elements
        }
        changed = [
            metric
            for metric in metrics
            if (element := elements.get(amenable_name(metric))) is None
            or element.query != current_queries.get(metric)
        ]
        if changed:
            logger.debug(
                "[BuildV3] Cube %s %s skipped: metrics %s changed since",
                cube_rev.name,
                cube_rev.version,
                changed,
            )
            continue
        if not _cube_revision_serves(
            cube_rev,
            metrics,
            dimensions,
            required_dims,
            reaggregate_requirements,
            require_availability=True,
            gate_range=True,
            lower_bounds=lower_bounds,
            upper_bounds=upper_bounds,
        ):
            continue
        tried.add(cube_rev.node_id)
        cube_dims = set(cube_rev.cube_dimensions())
        if len(cube_dims) < best_grain_size:
            if fanout_blockers(
                await cube_fanout_risks(session, cube_rev),
                metrics,
                required_dims,
            ):
                logger.info(
                    "[BuildV3] Cube %s %s skipped: the query does not include a "
                    "dimension at or past a fan-out link",
                    cube_rev.name,
                    cube_rev.version,
                )
                continue
            best_match = cube_rev
            best_grain_size = len(cube_dims)
    if best_match:
        logger.info(
            "[BuildV3] No current cube revision can serve metrics=%s, dims=%s. "
            "Serving the previous revision %s %s.",
            metrics,
            dimensions,
            best_match.name,
            best_match.version,
        )
    return best_match


def stale_cube_warning(cube: NodeRevision) -> DJWarning | None:
    """
    A warning when ``cube`` is not the current revision of its cube, else None.

    Reads only what is loaded, so it never lazy-loads in async code.
    ``NodeRevision.node`` is a selectin relationship, so every revision that
    ``_find_previous_cube_revision`` returns has it.
    """
    if "node" in sa_inspect(cube).unloaded or cube.node.current_version == cube.version:
        return None
    node = cube.node
    return DJWarning(
        code=ErrorCode.STALE_CUBE_VERSION,
        message=(
            f"Served from cube {cube.name} version {cube.version}, not the "
            f"current version {node.current_version}, because the current "
            "version has no data for this query yet. The data can be out of date."
        ),
        debug={
            "cube": cube.name,
            "served_from_version": cube.version,
            "current_version": node.current_version,
        },
    )


async def validate_pinned_cube_covers_filters(
    session: AsyncSession,
    cube: NodeRevision,
    dimensions: list[str],
    filters: list[str] | None,
    metrics: list[str] | None = None,
) -> None:
    """
    Ensure an explicitly pinned cube covers every filtered dimension.

    Cube matching (find_matching_cube) already rejects cubes that don't cover a
    filtered dimension and falls back. But when the caller pins a specific cube
    (``cube=`` param), that discovery is skipped — so a filter on a dimension the
    pinned cube's table lacks would silently produce invalid Druid SQL.

    Here we fail LOUD instead of falling back: the caller asked for THIS cube, so
    a clear error is more useful than quietly running on a different engine.

    Raises:
        DJInvalidInputException: if a filter references a dimension the pinned
            cube does not materialize (or a filter can't be parsed), or if the
            query skips a dimension past a fan-out link of the cube (see
            construction/build_v3/fanout.py).
    """
    required = await _required_filter_dimensions(session, filters)
    if required is _FILTER_COVERAGE_UNKNOWN:
        raise DJInvalidInputException(
            f"Cannot verify that pinned cube `{cube.name}` covers the requested "
            "filters because a filter could not be parsed.",
            http_status_code=422,
        )
    required_dims = set(dimensions) | set(required)  # type: ignore[arg-type]
    cube_dims = set(cube.cube_dimensions())
    missing = required_dims - cube_dims
    if missing:
        raise DJInvalidInputException(
            f"Pinned cube `{cube.name}` does not cover dimension(s) "
            f"{sorted(missing)} referenced by the query. Remove the filter/"
            "dimension, or pick a cube that materializes it.",
            http_status_code=422,
        )

    metric_names = metrics or [
        metric_revision.name
        for metric_revision in cube.metric_node_revisions()
        if metric_revision
    ]
    blockers = fanout_blockers(
        await cube_fanout_risks(session, cube),
        metric_names,
        required_dims,
    )
    if blockers:
        covering = sorted(set().union(*(blocker.dimensions for blocker in blockers)))
        raise DJInvalidInputException(
            f"Pinned cube `{cube.name}` would return inflated values for this "
            f"query: its rows repeat across fan-out link(s) "
            f"{sorted(blocker.link for blocker in blockers)}. Include one of "
            f"{covering} in the query, or do not pin the cube.",
            http_status_code=422,
        )
    validate_cube_covers_reaggregate_dimensions(
        cube,
        metric_names,
        dimensions,
        additional_requirements=await _reaggregate_requirements_for_metrics_if_needed(
            session,
            metric_names,
            dimensions,
        ),
        usage="Pinned cube",
    )


def preferred_live_engine(engines: list[Engine]) -> Engine | None:
    """Choose the default live-query engine consistently across API callers."""
    return next(
        (engine for engine in engines if engine.dialect == Dialect.TRINO),
        engines[0] if engines else None,
    )


async def resolve_dialect_and_engine_for_metrics(
    session: AsyncSession,
    metrics: list[str],
    dimensions: list[str],
    use_materialized: bool = True,
    engine_name: str | None = None,
    engine_version: str | None = None,
    dialect_override: Dialect | None = None,
    matched_cube: NodeRevision | None = None,
    filters: list[str] | None = None,
) -> ResolvedExecutionContext:
    """
    Resolve dialect and engine for a metrics query in a single lookup.

    This function consolidates the logic for determining which dialect to use
    for SQL generation and which engine to execute the query on. It avoids
    duplicate cube lookups by finding the cube once and deriving both dialect
    and engine from it.

    Resolution priority:
    1. If use_materialized=True, dialect_override is not set (or is DRUID), and a
       matching cube with availability exists:
       - Use the cube's availability catalog's engine matching dialect_override (or
         the first engine if none match)
    2. Otherwise, fall back to the first metric's catalog, or for a metricless
       query the first dimension node's catalog, filtered by dialect_override.

    Args:
        session: Database session
        metrics: List of metric node names
        dimensions: List of dimension references
        use_materialized: Whether to check for cube availability
        engine_name: Optional explicit engine name override
        engine_version: Optional explicit engine version override
        dialect_override: Optional dialect to force, overrides auto-resolution for
            both SQL generation and engine selection
        matched_cube: When provided, resolve the dialect from THIS cube's
            availability instead of discovering one via find_matching_cube — so a
            pinned query's dialect matches the cube it actually builds from.
        filters: Optional filter predicates, threaded into cube discovery so a
            cube is only chosen when it also covers every filter-referenced
            dimension (see find_matching_cube). A filter on an uncovered
            dimension therefore resolves to the metric's own engine instead of
            an unusable Druid cube.

    Returns:
        ResolvedExecutionContext with dialect, engine, catalog_name, and optional cube
    """
    from datajunction_server.api.helpers import resolve_engine

    cube: NodeRevision | None = None

    # Try to find a matching cube with availability, unless the caller is explicitly
    # requesting a non-Druid dialect (in which case we skip cube matching and run
    # the query on the metric's own catalog engine)
    use_cube = use_materialized and (
        dialect_override is None or dialect_override == Dialect.DRUID
    )
    if use_cube:
        # When a cube is pinned, resolve the dialect from that specific cube's
        # availability rather than discovering an arbitrary superset cube — this
        # keeps the resolved dialect consistent with the cube the build actually
        # renders from. Otherwise, discover a materialized cube as before.
        cube = (
            matched_cube
            if matched_cube is not None
            else await find_matching_cube(
                session,
                metrics,
                dimensions,
                require_availability=True,
                filters=filters,
            )
        )

        if cube and cube.availability:
            avail_catalog_name = cube.availability.catalog
            avail_catalog = await Catalog.get_by_name(session, avail_catalog_name)
            if avail_catalog and avail_catalog.engines:  # pragma: no branch
                # Prefer an engine matching dialect_override; when no override,
                # prefer Druid (cubes are materialized for Druid).
                engines = avail_catalog.engines
                if dialect_override:
                    matching = [e for e in engines if e.dialect == dialect_override]
                    engine = matching[0] if matching else engines[0]
                else:
                    druid_engines = [e for e in engines if e.dialect == Dialect.DRUID]
                    engine = druid_engines[0] if druid_engines else engines[0]
                dialect = dialect_override or Dialect(engine.dialect)
                logger.info(
                    "[BuildV3] Resolved dialect=%s engine=%s from cube %s "
                    "availability catalog=%s",
                    dialect,
                    engine.name,
                    cube.name,
                    avail_catalog_name,
                )
                return ResolvedExecutionContext(
                    dialect=dialect,
                    engine=engine,
                    catalog_name=avail_catalog_name,
                    cube=cube,
                )

    if not metrics and not dimensions:
        raise DJInvalidInputException(
            "At least one metric or dimension is required.",
            http_status_code=422,
        )

    # Fall back to the first requested metric or dimension's catalog.
    anchor_name = (
        metrics[0] if metrics else parse_dimension_ref(dimensions[0]).node_name
    )
    node = await Node.get_by_name(
        session,
        anchor_name,
        raise_if_not_exists=True,
        options=[
            joinedload(Node.current).options(
                noload(NodeRevision.created_by),  # Prevent User N+1 queries
                joinedload(NodeRevision.catalog),
            ),
            noload(Node.created_by),  # Prevent User N+1 queries
        ],
    )
    if not node:  # pragma: no cover
        raise ValueError(f"Query node not found: {anchor_name}")

    catalog_name = node.current.catalog.name if node.current.catalog else None
    if not catalog_name:  # pragma: no cover
        raise ValueError(f"Query node {anchor_name} has no catalog")

    # Resolve engine: when no dialect is explicitly requested, prefer Trino.
    # Fall back to the catalog's first engine if no Trino engine exists.
    if not dialect_override and not engine_name:
        preferred = preferred_live_engine(node.current.catalog.engines)
        preferred_dialect: Dialect | None = preferred.dialect if preferred else None
    else:
        preferred_dialect = dialect_override

    engine = await resolve_engine(
        session=session,
        node=node,
        engine_name=engine_name,
        engine_version=engine_version,
        dialect=preferred_dialect,
    )

    dialect = dialect_override or (
        Dialect(engine.dialect) if engine.dialect else Dialect.TRINO
    )
    logger.info(
        "[BuildV3] Resolved dialect=%s engine=%s from query node %s catalog=%s",
        dialect,
        engine.name,
        anchor_name,
        catalog_name,
    )

    return ResolvedExecutionContext(
        dialect=dialect,
        engine=engine,
        catalog_name=catalog_name,
        cube=None,
    )


def build_sql_from_cube_impl(
    ctx: BuildContext,
    cube: NodeRevision,
    decomposed_metrics: dict[str, DecomposedMetricInfo],
) -> GeneratedSQL:
    """
    Internal: Build SQL from cube with pre-computed context and decomposed metrics.

    This is the core implementation used by both:
    - build_sql_from_cube() for direct calls
    - build_metrics_sql() when a matching cube is found

    Args:
        ctx: BuildContext with nodes loaded and dimensions updated
        cube: The cube NodeRevision to query from
        decomposed_metrics: Pre-computed decomposed metrics

    Returns:
        GeneratedSQL with the query and column metadata.
    """
    validate_cube_covers_reaggregate_dimensions(
        cube,
        ctx.metrics,
        ctx.dimensions,
        decomposed_metrics=ctx.decomposed_metrics,
    )

    # Build synthetic GrainGroupSQL for cube table
    # This applies all filters in the cube CTE's WHERE clause
    synthetic_grain_group = build_synthetic_grain_group(
        ctx,
        decomposed_metrics,
        cube,
    )

    # Create GeneratedMeasuresSQL and call generate_metrics_sql
    measures_result = GeneratedMeasuresSQL(
        grain_groups=[synthetic_grain_group],
        dialect=ctx.dialect,
        requested_dimensions=ctx.dimensions,
        ctx=ctx,
        decomposed_metrics=decomposed_metrics,
    )

    # Note: Filters are applied in both the cube CTE (above) and the final SELECT
    # (below in generate_metrics_sql). While redundant, this is harmless and
    # provides defense-in-depth. The cube CTE filter is critical for correctness
    # when filtering on dimensions not in the GROUP BY.
    result = generate_metrics_sql(
        ctx,
        measures_result,
        decomposed_metrics,
    )

    # Set cube_name so /data/ endpoint knows to use Druid engine
    # cube is a NodeRevision, use its name directly
    result.cube_name = cube.name
    ctx.add_warning(stale_cube_warning(cube))
    if result.dialect == Dialect.DRUID:
        result.druid_cluster = cube.druid_cluster

    return result


async def build_sql_from_cube(
    session: AsyncSession,
    cube: NodeRevision,
    metrics: list[str],
    dimensions: list[str],
    filters: list[str] | None,
    dialect: Dialect,
) -> GeneratedSQL:
    """
    Build final metrics SQL by querying directly from a cube's availability table.

    This is the public API for direct calls (e.g., from tests).
    For the internal path from build_metrics_sql(), use build_sql_from_cube_impl().

    Args:
        session: Database session
        cube: The cube NodeRevision to query from
        metrics: List of metric node names (full paths like "default.total_revenue")
        dimensions: List of dimension references (full paths like "default.date_dim.date_id")
        filters: Optional filter expressions
        dialect: SQL dialect for output

    Returns:
        GeneratedSQL with the query and column metadata.
    """
    if not metrics:
        raise DJInvalidInputException("At least one metric is required")

    # Import here to avoid circular dependency
    from datajunction_server.construction.build_v3.builder import setup_build_context

    # Setup context (loads nodes, decomposes metrics, adds dimensions from expressions)
    ctx = await setup_build_context(
        session=session,
        metrics=metrics,
        dimensions=dimensions,
        filters=filters,
        dialect=dialect,
        use_materialized=False,
    )

    # Use shared implementation
    return build_sql_from_cube_impl(ctx, cube, ctx.decomposed_metrics)


def _build_mat_col_lookup(cube: NodeRevision) -> dict[str, str]:
    """
    Build a mapping from semantic column reference -> physical column name by
    reading the cube's materialization config columns.

    Example entry in config["columns"]:
      {
        "name": "common_DOT_dimensions_DOT_time_DOT_date_DOT_dateint",  # physical Druid col
        "column": "dateint",                                               # short col name
        "semantic_entity": "common.dimensions.time.date.dateint",
        "semantic_type": "dimension",
        ...
      }

    Planner configs key ``column`` by the full semantic reference, including a
    role suffix when present. Fused configs key ``column`` by a short column
    name and carry the full reference in ``semantic_entity``.

    Full references are always keys. A short name is a key only when every
    column with that short name has the same physical column. Two dimensions
    (or a dimension and a count-distinct grain column) can share a short name,
    and a shared key would send one of them to the other's column.

    Returns {} when no materialization config is available (e.g. in tests that
    set availability directly without going through the materialization pipeline),
    in which case callers fall back to the short column name unchanged.
    """
    lookup: dict[str, str] = {}
    short_names: dict[str, set[str]] = {}
    for mat in cube.materializations or []:
        for combiner in (mat.config or {}).get("combiners") or []:
            for col_data in (combiner or {}).get("columns") or []:
                physical_name = col_data.get("name")
                if not physical_name:
                    continue
                semantic_entity = col_data.get("semantic_entity")
                column = col_data.get("column")
                if semantic_entity:
                    lookup[semantic_entity] = physical_name
                    if column and column != semantic_entity:
                        short_names.setdefault(column, set()).add(physical_name)
                elif column:
                    lookup[column] = physical_name
    for short_name, physical_names in short_names.items():
        if len(physical_names) == 1 and short_name not in lookup:
            lookup[short_name] = next(iter(physical_names))
    return lookup


def _materialized_dimension_column(
    lookup: dict[str, str],
    dimension_ref: str,
    default: str,
) -> str:
    """Resolve a materialized dimension by role first, then legacy short name."""
    parsed = parse_dimension_ref(dimension_ref)
    return lookup.get(
        dimension_ref,
        lookup.get(parsed.column_name, default),
    )


def build_synthetic_grain_group(
    ctx: BuildContext,
    decomposed_metrics: dict[str, DecomposedMetricInfo],
    cube: NodeRevision,
) -> GrainGroupSQL:
    """
    Build a synthetic GrainGroupSQL that reads from the cube's materialized Druid table.

    Physical column names are resolved from the cube's materialization config,
    by the full semantic reference (including any role) first, then by an
    unambiguous short name (see ``_build_mat_col_lookup``). When neither
    exists, the dimension's registry alias is the fallback: the materialization
    named the column with the same registry rule.
    """
    all_components = []
    component_aliases: dict[str, str] = {}

    avail = cube.availability
    if not avail:  # pragma: no cover
        raise ValueError(f"Cube {cube.name} has no availability")
    # Druid tables are referenced by the table name only (schema/catalog are not part of the ref).
    # For other engines (e.g. Iceberg/Spark) we use the full catalog.schema.table path.
    if ctx.dialect == Dialect.DRUID:
        table_name = avail.table
    else:
        table_name = ".".join(
            p for p in [avail.catalog, avail.schema_, avail.table] if p
        )

    # Semantic reference (or legacy short name) -> physical column name.
    # Empty when no materialization config is present (tests / direct calls).
    mat_col_lookup = _build_mat_col_lookup(cube)

    for metric_name, decomposed in decomposed_metrics.items():
        # Only process BASE metrics for component alias mapping
        # Derived metrics don't define cube columns - they reference base metric columns
        metric_node = ctx.nodes.get(metric_name)
        if metric_node and is_derived_metric(ctx, metric_node):
            continue

        # A fused config keys a component column by "<parent>.<column>". A
        # count-distinct grain column (component name = column name) can share
        # its short name with a dimension, so look it up under its parent first.
        parent_names = ctx.parent_map.get(metric_name, [])
        for comp in decomposed.components:
            if comp.name not in component_aliases:  # pragma: no branch
                cube_col_name = next(
                    (
                        mat_col_lookup[key]
                        for parent_name in parent_names
                        if (key := f"{parent_name}{SEPARATOR}{comp.name}")
                        in mat_col_lookup
                    ),
                    mat_col_lookup.get(comp.name, comp.name),
                )
                component_aliases[comp.name] = cube_col_name
                all_components.append(comp)

    # Build column metadata for the synthetic grain group
    grain_group_columns: list[ColumnMetadata] = []

    # Build mapping from dimension ref to physical column name for filter resolution.
    # ctx.dimensions includes both requested dimensions AND filter-only dimensions
    # (filter-only dimensions were added by add_dimensions_from_filters() in setup_build_context)
    dimension_aliases: dict[str, str] = {}

    output_dimensions = ctx.output_dimensions
    internal_reaggregate_dimensions = missing_reaggregate_dimensions(
        decomposed_metrics.values(),
        output_dimensions,
    )

    # Add all dimensions (requested + filter-only + internal semi-additive
    # protected dimensions). We need all dimensions
    # in the cube SELECT for proper filter resolution.
    # dim_short_names holds the alias (short name) used everywhere outside the CTE.
    # dim_physical_names holds the actual column name in the Druid table (may differ).
    dim_short_names = []
    dim_physical_names = []
    dimension_to_alias: dict[str, str] = {}
    dimension_refs = list(ctx.dimensions)
    for dim_ref in internal_reaggregate_dimensions:
        if dim_ref not in dimension_refs:
            dimension_refs.append(dim_ref)
    # Output dimensions first: they name the cube columns.
    dimension_refs.sort(key=lambda ref: ref not in output_dimensions)
    # Physical column -> index of its entry in grain_group_columns.
    selected_columns: dict[str, int] = {}
    for dim_ref in dimension_refs:
        # The outer query reads each dimension by its registry alias, so the
        # cube CTE must expose that alias. The registry keeps only the last hop
        # of a multi-hop role, and it qualifies a short name that two
        # dimensions share. Output dimensions register first, so the other
        # dimensions do not change their aliases.
        short_name = ctx.alias_registry.register(dim_ref)
        physical_name = _materialized_dimension_column(
            mat_col_lookup,
            dim_ref,
            short_name,
        )
        dimension_aliases[dim_ref] = physical_name
        # Two refs can name one cube column through different nodes (a filter
        # on the metric's parent and a required dimension). Select it once,
        # named after the output dimension.
        if dim_ref not in output_dimensions and physical_name in selected_columns:
            dimension_to_alias[dim_ref] = grain_group_columns[
                selected_columns[physical_name]
            ].name
            continue
        dimension_to_alias[dim_ref] = short_name
        selected_columns.setdefault(physical_name, len(grain_group_columns))
        dim_short_names.append(short_name)
        dim_physical_names.append(physical_name)
        grain_group_columns.append(
            ColumnMetadata(
                name=short_name,
                semantic_name=dim_ref,
                type="string",  # Will be refined by generate_metrics_sql
                semantic_type="dimension",
            ),
        )

    # Add component columns (always use the short/hash name as both physical and alias)
    for comp in all_components:
        cube_col_name = component_aliases[comp.name]
        grain_group_columns.append(
            ColumnMetadata(
                name=cube_col_name,
                semantic_name=comp.name,
                type="double",
                semantic_type="metric_component",
            ),
        )

    # Build the synthetic query: SELECT dims, components FROM cube_table WHERE filters
    projection: list[ast.Column] = []

    # Add all dimension columns. When the physical name differs from the short alias,
    # emit "physical_name AS short_name" so the rest of the query can use the short name.
    for short_name, physical_name in zip(dim_short_names, dim_physical_names):
        col = ast.Column(name=ast.Name(physical_name))
        if physical_name != short_name:
            col = col.set_alias(ast.Name(short_name))  # type: ignore[assignment]
        projection.append(col)

    # Add component columns (using cube column names)
    for comp in all_components:
        cube_col_name = component_aliases[comp.name]
        projection.append(ast.Column(name=ast.Name(cube_col_name)))

    # Apply DIMENSION filters as WHERE clause on the cube table
    # Metric filters are handled separately in HAVING clause (in generate_metrics_sql)
    where_clause = None
    if ctx.dimension_filters:
        where_clause = parse_and_resolve_filters(
            ctx.dimension_filters,
            dimension_aliases,
            cte_alias=None,  # No CTE alias - selecting directly from cube table
            nodes=ctx.nodes,
        )

    # Build SELECT ... FROM cube_table WHERE filters
    synthetic_query = ast.Query(
        select=ast.Select(
            projection=projection,  # type: ignore
            from_=ast.From(
                relations=[ast.Relation(primary=ast.Table(ast.Name(table_name)))],
            ),
            where=where_clause,
        ),
        ctes=[],
    )

    # Identify all base metrics (not derived) for the grain group. This includes
    # both directly requested base metrics and base metrics that derived metrics
    # depend on.
    #
    # Note: Derived metrics should not be in grain_group.metrics so they get processed
    # by the derived metrics loop in generate_metrics_sql, which handles PARTITION BY
    # injection for window functions
    base_metrics = []
    for metric_name in decomposed_metrics:
        metric_node = ctx.nodes.get(metric_name)
        if metric_node and not is_derived_metric(ctx, metric_node):
            base_metrics.append(metric_name)

    reaggregate_dimension_aliases: dict[str, str] = {}
    internal_reaggregate_dimension_set = set(internal_reaggregate_dimensions)
    for comp in all_components:
        if (
            comp.rule.reaggregate
            and comp.rule.reaggregate.dimension in internal_reaggregate_dimension_set
        ):
            reaggregate_dimension_aliases[comp.name] = dimension_to_alias[
                comp.rule.reaggregate.dimension
            ]

    # Create the synthetic GrainGroupSQL
    # Note: We use a placeholder parent_name since the cube combines multiple parents
    return GrainGroupSQL(
        query=synthetic_query,
        columns=grain_group_columns,
        grain=dim_short_names,
        aggregability=Aggregability.FULL,  # Cube components are pre-aggregated
        metrics=base_metrics,  # Only base metrics, not derived
        parent_name=cube.name,  # Use cube name as parent
        component_aliases=component_aliases,
        reaggregate_dimension_aliases=reaggregate_dimension_aliases,
        is_merged=False,
        components=all_components,
        dialect=ctx.dialect,
    )
