from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import TYPE_CHECKING

from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.construction.build_v3.alias_registry import AliasRegistry
from datajunction_server.database.dimensionlink import DimensionLink
from datajunction_server.database.node import Node
from datajunction_server.errors import DJInvalidInputException, DJWarning
from datajunction_server.models.decompose import Aggregability, MetricComponent
from datajunction_server.models.dialect import Dialect
from datajunction_server.models.materialization import MaterializationTarget
from datajunction_server.models.node_type import NodeType
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.ast import to_sql
from datajunction_server.sql.parsing.backends.antlr4 import parse

if TYPE_CHECKING:
    from datajunction_server.database.engine import Engine
    from datajunction_server.database.node import NodeRevision
    from datajunction_server.database.partition import Partition
    from datajunction_server.database.preaggregation import PreAggregation
    from datajunction_server.models.sql import ScanEstimate

logger = logging.getLogger(__name__)


class DimensionUse(Enum):
    """Why a build needs a dimension; input uses alone never define output grain."""

    REQUESTED = "requested"
    REQUIRED = "required"
    EXPRESSION = "expression"
    WINDOW = "window"
    FILTER = "filter"
    AGGREGATE_INPUT = "aggregate_input"

    @property
    def requires_output(self) -> bool:
        return self not in {DimensionUse.FILTER, DimensionUse.AGGREGATE_INPUT}


def snapshot_node_versions(nodes: Mapping[str, Node]) -> dict[str, str]:
    """Read planned versions without triggering ORM loads.

    The loaded ``current`` relationship is joined through ``current_version``,
    which remains usable when the revision's own version column was deferred.
    """
    versions = {}
    for name, node in nodes.items():
        revision = node.__dict__.get("current")
        version = node.__dict__.get("current_version")
        if not revision or not isinstance(version, str) or not version:
            return {}
        if "version" in revision.__dict__:
            revision_version = revision.__dict__["version"]
            if revision_version != version:
                return {}
        versions[name] = version
    return versions


@dataclass
class BuildContext:
    """
    Context threaded through the SQL generation pipeline.

    Holds the build inputs (metrics, dimensions, filters, dialect) plus the
    state accumulated during a build: loaded nodes, join paths, caches, and
    warnings. One instance per top-level build.
    """

    session: AsyncSession
    metrics: list[str]
    dimensions: list[str]
    filters: list[str] = field(default_factory=list)
    dialect: Dialect = Dialect.SPARK
    # The measures may run in Spark while their metric combiner runs in Druid.
    combiner_dialect: Dialect | None = None
    # Set only when this build is producing a measures table for materialization.
    # None for query-time builds, which never serialize.
    materialization_target: MaterializationTarget | None = None
    alias_registry: AliasRegistry = field(default_factory=AliasRegistry)

    # Filter classification (populated early in setup)
    # Dimension filters are applied in WHERE clauses (before aggregation)
    # Metric filters are applied in HAVING clauses (after aggregation)
    dimension_filters: list[str] = field(default_factory=list)
    metric_filters: list[str] = field(default_factory=list)

    # Whether to use materialized tables when available (default: True)
    # Set to False when building SQL for materialization to avoid circular references
    use_materialized: bool = True

    # Temporal filter settings for incremental materialization
    # Dict mapping column refs to partition objects from cube (e.g., {"v3.date.date_id": partition_obj})
    # When provided, temporal filters are pushed down to parent nodes via dimension links
    temporal_partition_columns: dict[str, Partition] = field(default_factory=dict)
    lookback_window: str | None = None

    # Loaded data (populated by load_nodes)
    nodes: dict[str, Node] = field(default_factory=dict)

    # Preloaded join paths: (source_revision_id, dim_name, role) -> list[DimensionLink]
    # Populated by load_nodes() using a single recursive CTE query
    join_paths: dict[tuple[int, str, str], list[DimensionLink]] = field(
        default_factory=dict,
    )

    # Parent map: child_node_name -> list of parent_node_names
    # Populated by find_upstream_node_names(), used to find metric parents without
    # needing to eager-load the parents relationship
    parent_map: dict[str, list[str]] = field(default_factory=dict)

    # Reference (denormalized) dimensions: column.dimension_id -> dimension node
    # name. Populated by load_nodes() so resolve_dimensions can serve a column
    # tagged with a dimension node from the local column, without depending on the
    # Column.dimension relationship (which doesn't reliably eager-load here).
    reference_dimension_names: dict[int, str] = field(default_factory=dict)

    # Table alias counter for generating unique aliases
    _table_alias_counter: int = field(default=0)

    # Parent revision IDs from load_nodes, used by load_available_preaggs
    _parent_revision_ids: set[int] = field(default_factory=set)

    # AST cache: node_name -> parsed query AST (avoids re-parsing same query)
    _parsed_query_cache: dict[str, ast.Query] = field(default_factory=dict)

    # Tightest bound per dimension ref, keyed by (node revision, is-upper-bound).
    # Derived from the filters once per build rather than per candidate pre-agg.
    _filter_bound_cache: dict[tuple[int, bool], dict[str, int]] = field(
        default_factory=dict,
    )

    # One instant for the whole build, so every staleness judgement in a request
    # is made against the same "now".
    build_timestamp: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc),
    )

    # Pre-aggregation cache: maps node_revision_id to list of available PreAggregation records
    # Populated by load_available_preaggs() when use_materialized=True
    available_preaggs: dict[int, list[PreAggregation]] = field(default_factory=dict)

    # Populated by setup_build_context() after decomposition
    metric_groups: list[MetricGroup] = field(default_factory=list)
    decomposed_metrics: dict[str, DecomposedMetricInfo] = field(default_factory=dict)

    # One classification shared by loaders, filters and expression analysis.
    # ``dimensions`` remains the ordered resolution worklist, temporarily
    # extended by grain groups for their private calculation dimensions.
    dimension_uses: dict[str, set[DimensionUse]] = field(default_factory=dict)

    # Skip-join dimension mappings: original_ref -> local_column_name
    # When a dimension uses skip-join optimization (e.g., requesting the join key itself),
    # we map the dimension reference to the actual local column name for filter resolution
    # Example: "dimensions.time.date.dateint" -> "utc_date"
    skip_join_column_mapping: dict[str, str] = field(default_factory=dict)

    # Filters to inject into specific upstream CTEs to support v2's filter_only
    # behavior for dim refs whose only link lives on an upstream of the fact.
    # Keyed by node name; multiple filters per node are ANDed at injection time.
    upstream_pushdown_filters: dict[str, list[ast.Expression]] = field(
        default_factory=dict,
    )

    # Filter strings that have been fully handled via upstream pushdown — these
    # are removed from `dimension_filters` so the outer WHERE doesn't try to
    # re-apply them (the dim ref is unreachable from the fact).
    pushdown_consumed_filters: set[str] = field(default_factory=set)

    # Per-fact version of the above, keyed by parent node name: filters
    # pushed upstream of that fact only. Other facts still apply them.
    pushdown_consumed_by_fact: dict[str, set[str]] = field(default_factory=dict)

    # Filter strings that were successfully injected into a measures-layer
    # CTE's WHERE clause.  The metrics-layer outer WHERE checks this set
    # and skips re-applying these predicates on top of the aggregation
    # CTEs — the CTE already narrows its rows correctly.
    cte_consumed_filters: set[str] = field(default_factory=set)

    # Dim refs handled via upstream pushdown — caller skips emitting a
    # ResolvedDimension for these and skips the unreachable-dim error.
    pushdown_resolved_dims: set[str] = field(default_factory=set)

    # Build warnings (e.g. fan-out risk): the single sink, read once per endpoint.
    warnings: list[DJWarning] = field(default_factory=list)

    def __post_init__(self) -> None:
        for dimension in self.dimensions:
            self.dimension_uses.setdefault(dimension, set()).add(DimensionUse.REQUESTED)

    def require_dimension(self, dimension: str, use: DimensionUse) -> None:
        """Accumulate requirements; output needs win regardless of discovery order."""
        self.dimension_uses.setdefault(dimension, set()).add(use)
        if dimension not in self.dimensions:
            self.dimensions.append(dimension)

    @property
    def input_dimensions(self) -> set[str]:
        """Refs needed only as inputs, excluded from output projection and grain."""
        return {
            dimension
            for dimension, uses in self.dimension_uses.items()
            if uses and not any(use.requires_output for use in uses)
        }

    @property
    def output_dimensions(self) -> list[str]:
        """The current resolution worklist with join-only inputs removed."""
        inputs = self.input_dimensions
        return [dimension for dimension in self.dimensions if dimension not in inputs]

    def add_warning(self, warning: DJWarning | None) -> None:
        """
        Record a build warning, de-duplicated by (code, message). No-ops on None.

        One risk can be detected once per grain group, so callers append
        unconditionally and leave the de-duplication here. Logging happens here too,
        after the de-duplication, so a risk seen by several grain groups produces one
        log line rather than one per group.
        """
        if warning is None:
            return
        key = (warning.code, warning.message)
        if any((w.code, w.message) == key for w in self.warnings):
            return
        self.warnings.append(warning)
        logger.warning(
            "[BuildV3] build warning: %s",
            warning.message,
            extra={
                "error_code": warning.code.name if warning.code is not None else None,
                # Nested rather than splatted: a debug key colliding with a LogRecord
                # attribute would raise at log time.
                "warning_debug": warning.debug,
            },
        )

    def next_table_alias(self, base_name: str) -> str:
        """Generate a unique table alias."""
        self._table_alias_counter += 1
        # Use short alias like t1, t2, etc.
        return f"t{self._table_alias_counter}"

    def get_parsed_query(self, node: Node | str) -> ast.Query:
        """
        Get the parsed query AST for a node or a bound metric instance name.

        Instance names can identify differently filtered uses of the same node.

        Important: Returns a reference to the cached AST. If you need to modify
        it, make a copy first to avoid corrupting the cache.
        """
        name = node if isinstance(node, str) else node.name
        if name in self._parsed_query_cache:
            return self._parsed_query_cache[name]
        if isinstance(node, str):
            node = self.nodes[node]

        if not node.current or not node.current.query:  # pragma: no cover
            raise DJInvalidInputException(f"Node {node.name} has no query")

        query_ast = parse(node.current.query)
        self._parsed_query_cache[name] = query_ast
        return query_ast

    def for_filters(self, filters: tuple[str, ...]) -> BuildContext:
        """Use loaded catalog data with fresh state for an independent row scope."""
        from copy import deepcopy

        from datajunction_server.construction.build_v3.metrics import classify_filters
        from datajunction_server.construction.build_v3.utils import (
            add_dimensions_from_filters,
        )

        scoped = BuildContext(
            session=self.session,
            metrics=self.metrics,
            dimensions=self.output_dimensions,
            filters=list(filters),
            dialect=self.dialect,
            combiner_dialect=self.combiner_dialect,
            materialization_target=self.materialization_target,
            use_materialized=self.use_materialized,
            temporal_partition_columns=self.temporal_partition_columns,
            lookback_window=self.lookback_window,
            nodes=self.nodes,
            join_paths=self.join_paths,
            parent_map=self.parent_map,
            reference_dimension_names=self.reference_dimension_names,
            available_preaggs=self.available_preaggs,
            decomposed_metrics=self.decomposed_metrics,
            metric_groups=self.metric_groups,
            # Upstream filter pushdown can mutate cached self-join and UNION ASTs.
            _parsed_query_cache=deepcopy(self._parsed_query_cache),
            build_timestamp=self.build_timestamp,
            upstream_pushdown_filters=deepcopy(self.upstream_pushdown_filters),
            pushdown_consumed_filters=set(self.pushdown_consumed_filters),
            warnings=self.warnings,
        )
        scoped.dimension_uses = {
            dimension: uses - {DimensionUse.FILTER}
            for dimension, uses in self.dimension_uses.items()
            if uses - {DimensionUse.FILTER}
        }
        scoped.dimensions = [
            dimension
            for dimension in self.dimensions
            if dimension in scoped.dimension_uses
        ]
        add_dimensions_from_filters(scoped)
        scoped.dimension_filters, scoped.metric_filters = classify_filters(
            scoped.filters,
            scoped,
        )
        scoped.dimension_filters = [
            predicate
            for predicate in scoped.dimension_filters
            if predicate not in scoped.pushdown_consumed_filters
        ]
        return scoped

    def get_parent_node(self, metric_node: Node) -> Node:
        """Get the parent node of a metric (the node it's defined on)."""
        # Use cached parent_map
        parent_names = self.parent_map.get(metric_node.name, [])
        if not parent_names:  # pragma: no cover
            raise DJInvalidInputException(
                f"Metric {metric_node.name} has no parent node",
            )

        # Metrics typically have one parent (the node they SELECT FROM)
        parent_name = parent_names[0]
        parent = self.nodes.get(parent_name)
        if not parent:  # pragma: no cover
            raise DJInvalidInputException(f"Parent node not found: {parent_name}")
        return parent

    def get_metric_node(self, metric_name: str) -> Node:
        """Get a metric node by name, raising if not found or not a metric."""
        node = self.nodes.get(metric_name)
        if not node:  # pragma: no cover
            raise DJInvalidInputException(f"Metric not found: {metric_name}")
        if node.type != NodeType.METRIC:  # pragma: no cover
            raise DJInvalidInputException(f"Not a metric node: {metric_name}")
        return node


@dataclass
class PushdownFilters:
    """User-supplied dimension filters to push into upstream CTEs.

    Built by ``build_select_ast`` during outer-query filter resolution, then
    passed to ``collect_node_ctes`` so each CTE can independently decide which
    filters apply to it.

    Attributes:
        filters: Raw filter strings (e.g. ``["v3.date.date_id[order] >= 20240101"]``).
        column_aliases: Map from dimension ref to bare column name.  Identity
            for most dimensions (``category`` → ``category``), but differs when
            a FK rename is involved (``date_id`` → ``order_date``).
        outer_only_refs: Dimension refs that resolve only to a joined
            dimension's bare attribute name and so must not be pushed into an
            upstream transform/source CTE under that name (the same-named
            column there is the raw FK value, not the attribute).  Such a
            filter still pushes into the dimension's *own* CTE and lands in the
            outer WHERE.  See ``outer_only_filter_refs``.
        shared_read_nodes: Names of nodes whose CTE is joined more than once
            (e.g. one dimension linked under several roles).  Filters are not
            pushed into these CTEs, since each join needs its own predicate.
    """

    filters: list[str]
    column_aliases: dict[str, str]
    outer_only_refs: set[str] = field(default_factory=set)
    shared_read_nodes: set[str] = field(default_factory=set)


@dataclass
class ColumnMetadata:
    """
    Metadata about a column in the generated SQL.

    This is V3's simplified column metadata focused on what's actually useful:
    - Identifying the output column name
    - Linking back to the semantic entity (node.column for dims, node for metrics)
    - Distinguishing column types via semantic_type
    """

    name: str  # SQL alias in output (clean name)
    semantic_name: (
        str  # Full semantic path (e.g., 'v3.customer.name' or 'v3.total_revenue')
    )
    type: str  # SQL type (string, number, etc.)
    semantic_type: str  # "dimension", "metric", "metric_component", or "metric_input"


@dataclass
class ResolvedExecutionContext:
    """
    Resolved dialect and engine for executing a metrics query.

    This is returned by resolve_dialect_and_engine_for_metrics() to provide
    all execution context in a single lookup, avoiding duplicate cube matching.
    """

    dialect: Dialect
    engine: Engine  # Forward reference to avoid circular import
    catalog_name: str
    cube: NodeRevision | None = None  # The matched cube, if any


@dataclass
class GrainGroupSQL:
    """
    SQL for a single grain group within measures SQL.

    Each grain group represents metrics that can be computed at the same aggregation level.
    Different aggregability levels produce different grain groups:
    - FULL: aggregates to requested dimensions
    - LIMITED: aggregates to requested dimensions + level columns
    - NONE: stays at native grain (primary key)

    Merged grain groups (is_merged=True) contain components from multiple aggregability
    levels and output raw values. Aggregations are applied in the final SELECT.

    The query is stored as an AST object. Use the `sql` property to render to string.
    """

    query: ast.Query  # AST object - only convert to string at API boundary
    columns: list[ColumnMetadata]
    grain: list[
        str
    ]  # Column names in GROUP BY (beyond requested dims for LIMITED/NONE)
    aggregability: Aggregability
    metrics: list[str]  # Metric names covered by this grain group
    parent_name: str  # Name of the parent node (fact/transform) for this grain group
    # Scan scope and underlying metric instances used to match window inputs.
    filters: tuple[str, ...] | None = None
    source_group_indices: tuple[int, ...] = ()
    # Semantic dimension ref -> position in the query's GROUP BY. Built alongside
    # the grain; positions remain distinct when two dimensions use the same SQL.
    dimension_group_by_positions: dict[str, int] = field(default_factory=dict)
    # Mapping from component name (hashed) to actual SQL alias in the output
    # Used by metrics SQL to correctly reference component columns
    component_aliases: dict[str, str] = field(default_factory=dict)
    # Full source reference (node.column, including role) -> emitted output alias.
    input_column_aliases: dict[str, str] = field(default_factory=dict)
    # Raw input name -> private output name when GROUP_OTHERS buckets an input
    # still needed by a non-decomposable metric such as MAX_BY.
    raw_metric_input_aliases: dict[str, str] = field(default_factory=dict)

    # Active semi-additive components that need collapse in the metrics layer.
    # Maps component.name -> protected dimension column alias emitted by this CTE.
    reaggregate_dimension_aliases: dict[str, str] = field(default_factory=dict)

    # Column alias for every declared partition dimension. For metrics.py to
    # reference when building the broadcast window.
    fixed_grain_partition_aliases: dict[str, str] = field(default_factory=dict)

    # Merge tracking: when True, aggregations happen in final SELECT, not in CTE
    is_merged: bool = False

    # For merged groups: original aggregability per component (component.name -> Aggregability)
    # Used by generate_metrics_sql() to apply correct aggregation in final SELECT
    component_aggregabilities: dict[str, Aggregability] = field(default_factory=dict)

    # Metric components included in this grain group (for materialization planning)
    # Each component has: name, expression, aggregation (phase 1), merge (phase 2), rule
    components: list[MetricComponent] = field(default_factory=list)

    # Dialect for rendering SQL (used for dialect-specific function names)
    dialect: Dialect = Dialect.SPARK

    # Window grain group tracking: True if this grain group was created for window metrics
    # at a coarser grain (e.g., weekly for WoW metrics when user requested daily)
    is_window_grain_group: bool = False

    # For window grain groups: the window metrics this grain group serves
    # (e.g., ["v3.wow_revenue", "v3.wow_orders"])
    window_metrics_served: list[str] = field(default_factory=list)

    # For window grain groups: the ORDER BY dimension ref (e.g., "v3.date.week")
    window_order_by_dim: str | None = None

    # Pre-aggregation: True when collect_and_build_ctes() added a wrapper CTE that
    # applies COUNT(DISTINCT grain_key) per requested dimension combination.
    # When True, _build_metric_aggregation() should emit SUM(pre_agg_col) instead of
    # COUNT(DISTINCT raw_grain_col), since the wrapper CTE already did the DISTINCT work.
    is_pre_aggregated: bool = False

    # Scan estimation: source tables accessed during SQL generation
    # Populated by collect_node_ctes during CTE building
    scanned_sources: list[str] = field(default_factory=list)

    # Scan estimate calculated from scanned_sources by looking up availability states
    # Populated by calculate_scan_estimate in sql.py endpoint
    scan_estimate: ScanEstimate | None = None

    @property
    def sql(self) -> str:
        """Render the query AST to SQL string for the target dialect."""
        return to_sql(self.query, self.dialect)


@dataclass
class GeneratedMeasuresSQL:
    """
    Output of measures SQL generation.

    Contains multiple grain groups, each at a different aggregation level.
    These can be:
    - Materialized separately for efficient queries
    - Combined by metrics SQL into a single executable query

    Also includes the build context and decomposed metrics to avoid
    redundant database queries when generating metrics SQL.
    """

    grain_groups: list[GrainGroupSQL]
    dialect: Dialect
    requested_dimensions: list[str]  # Original dimension refs for context

    # Internal: passed to build_metrics_sql to avoid redundant work
    # These are not serialized in API responses
    ctx: BuildContext
    decomposed_metrics: dict[str, DecomposedMetricInfo] = field(default_factory=dict)

    # Window metrics that require grain-level grain groups
    # Maps metric_name -> set of ORDER BY column refs (e.g., {"v3.date.week"})
    # These are LAG/LEAD window function metrics that need aggregation at a different grain
    window_metric_grains: dict[str, set[str]] = field(default_factory=dict)

    @property
    def warnings(self) -> list[DJWarning]:
        """Derived from the ctx sink, so no intermediate shape has to copy them."""
        return self.ctx.warnings


@dataclass
class GeneratedSQL:
    """
    Output of metrics SQL generation (single combined SQL).

    This is the final, executable SQL that combines all grain groups
    and applies final metric expressions.

    The query is stored as an AST object. Use the `sql` property to render to string.
    """

    query: ast.Query  # AST object - only convert to string at API boundary
    columns: list[ColumnMetadata]
    dialect: Dialect

    # If a cube was used to generate this SQL, contains the cube name
    # This is used by the /data/ endpoint to select the correct engine (e.g., Druid)
    cube_name: str | None = None
    druid_cluster: str | None = None

    # Scan estimate aggregated from all grain groups
    scan_estimate: ScanEstimate | None = None

    # Copied in rather than derived like GeneratedMeasuresSQL.warnings: this type
    # holds no ctx to read the sink from. Set in builder.build_metrics_sql.
    warnings: list[DJWarning] = field(default_factory=list)

    # The aggregation stage read by windows, retained for lookback densification.
    # Its allocated SQL alias is not a contract between compiler passes.
    window_base_metrics_cte: ast.Query | None = field(
        default=None,
        repr=False,
        compare=False,
    )

    @property
    def sql(self) -> str:
        """Render the query AST to SQL string for the target dialect."""
        return to_sql(self.query, self.dialect)


@dataclass
class JoinPath:
    """
    Represents a path from a fact/transform to a dimension via dimension links.
    """

    links: list[DimensionLink]  # Ordered list of links to traverse
    target_dimension: Node  # The final dimension node
    role: str | None = (
        None  # Role qualifier if specified (e.g., "from", "to", "customer->home")
    )

    @property
    def target_node_name(self) -> str:
        return self.target_dimension.name


@dataclass
class ResolvedDimension:
    """
    A dimension that has been resolved to its join path.
    """

    original_ref: str  # Original reference (e.g., "v3.customer.name[order]")
    node_name: str  # Dimension node name (e.g., "v3.customer")
    column_name: str  # Column name (e.g., "name")
    role: str | None  # Role if specified (e.g., "order")
    join_path: JoinPath | None  # Join path from fact to this dimension (None if local)
    is_local: bool  # True if dimension is on the fact table itself
    # The full original join path before any full-skip optimization.  Used by
    # the projection layer to find intermediate joined dims whose columns are
    # FK-aligned with the requested column — those columns can be COALESCEd
    # in so the projected value survives OUTER joins that null-fill the FK
    # side.  ``None`` when no skipping occurred (the regular ``join_path`` is
    # authoritative).
    pre_skip_join_path: JoinPath | None = None


@dataclass
class DimensionRef:
    """Parsed dimension reference."""

    node_name: str
    column_name: str
    role: str | None = None


@dataclass
class ColumnRef:
    """Reference to a column in a CTE."""

    cte_alias: str
    column_name: str


@dataclass
class MetricExprInfo:
    """
    Information about a metric expression for the final SELECT.

    Contains the AST expression, short name for aliasing, and which CTE
    the metric comes from.
    """

    expr_ast: ast.Expression
    short_name: str
    cte_alias: str


@dataclass
class BaseMetricsResult:
    """
    Result of processing base metrics from grain groups.

    Contains all the mappings needed for derived metric resolution
    and final query building.
    """

    all_metrics: set[str]  # All metric names in grain groups
    metric_exprs: dict[str, MetricExprInfo]  # metric_name -> expression info
    component_refs: dict[str, ColumnRef]  # component_name -> column reference


@dataclass
class DecomposedMetricInfo:
    """
    Information about a decomposed metric.

    Contains the metric's components (for measures SQL), combiner expression
    (for metrics SQL), and aggregability info.
    """

    metric_node: Node
    components: list[MetricComponent]  # The decomposed components
    aggregability: Aggregability  # Overall aggregability (FULL, LIMITED, NONE)
    combiner: (
        str  # Expression combining merged components into final value (deprecated)
    )
    derived_ast: ast.Query  # The full derived query AST

    @property
    def combiner_ast(self) -> ast.Expression:
        """
        Get the combiner expression as an AST node.

        This is the first projection element from the derived query AST,
        which contains the metric expression with component references.
        """
        from copy import deepcopy

        # Return a copy to avoid mutating the original AST
        return deepcopy(self.derived_ast.select.projection[0])  # type: ignore

    @property
    def is_fully_decomposable(self) -> bool:
        """True if all components have FULL aggregability."""
        return all(c.rule.type == Aggregability.FULL for c in self.components)

    def is_derived_for_parents(
        self,
        parent_names: list[str],
        nodes: dict[str, Node],
    ) -> bool:
        """
        Check if this metric references other metrics (not just a simple aggregation).

        Args:
            parent_names: List of parent node names from the parent_map
            nodes: Dict of loaded nodes

        Returns:
            True if any parent is a metric
        """
        for parent_name in parent_names:
            parent_node = nodes.get(parent_name)
            if parent_node and parent_node.type == NodeType.METRIC:
                return True
        return False


@dataclass
class MetricGroup:
    """
    A group of metrics that share the same parent node.

    All metrics in a group can be computed in the same SELECT statement.
    Contains decomposed metric info with components and aggregability.
    """

    parent_node: Node
    decomposed_metrics: list[DecomposedMetricInfo]  # Decomposed metrics with components
    filters: tuple[str, ...] | None = None
    metric_aliases: dict[str, str] = field(default_factory=dict)

    @property
    def overall_aggregability(self) -> Aggregability:
        """
        Get the worst-case aggregability across all metrics in this group.
        """
        if not self.decomposed_metrics:  # pragma: no cover
            return Aggregability.NONE

        if any(m.aggregability == Aggregability.NONE for m in self.decomposed_metrics):
            return Aggregability.NONE
        if any(
            m.aggregability == Aggregability.LIMITED for m in self.decomposed_metrics
        ):
            return Aggregability.LIMITED
        return Aggregability.FULL


@dataclass
class GrainGroup:
    """
    A group of metric components that share the same effective grain.

    Components in the same grain group can be computed in a single SELECT
    with the same GROUP BY clause.

    Grain groups are determined by aggregability:
    - FULL: requested dimensions only
    - LIMITED: requested dimensions + level columns (e.g., customer_id for COUNT DISTINCT)
    - NONE: native grain (primary key of parent node)

    Grain groups from the same parent can be merged into a single CTE at the
    finest grain. When merged, is_merged=True and original component aggregabilities
    are preserved in component_aggregabilities for proper aggregation in final SELECT.

    Non-decomposable metrics (like MAX_BY) have empty components but need a grain
    group at native grain to pass through raw rows for aggregation in metrics SQL.
    """

    parent_node: Node
    aggregability: Aggregability
    grain_columns: list[str]  # Columns to GROUP BY (beyond requested dimensions)
    components: list[tuple[Node, MetricComponent]]  # (metric_node, component) pairs

    # Merge tracking: when True, aggregations happen in final SELECT, not in CTE
    is_merged: bool = False

    # For merged groups: tracks original aggregability per component
    # Maps component.name -> original Aggregability
    component_aggregabilities: dict[str, Aggregability] = field(default_factory=dict)

    # Maps grain column expression string -> SQL alias to use in generated SQL.
    # For LIMITED grain groups this is component.name, ensuring consistent naming
    # between decompose.py component identifiers and measures.py SQL aliases.
    grain_col_aliases: dict[str, str] = field(default_factory=dict)

    # Active semi-additive components that require an internal protected dimension
    # in this grain group. Maps component.name -> protected dimension ref.
    reaggregate_component_dimensions: dict[str, str] = field(default_factory=dict)

    # Non-decomposable metrics that couldn't be broken into components
    # These need their raw metric expression applied in the final SELECT
    non_decomposable_metrics: list[DecomposedMetricInfo] = field(default_factory=list)

    @property
    def grain_key(self) -> tuple[str, Aggregability, tuple[str, ...]]:
        """
        Key for grouping: (parent_name, aggregability, sorted grain columns).
        """
        return (
            self.parent_node.name,
            self.aggregability,
            tuple(sorted(self.grain_columns)),
        )
