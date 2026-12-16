"""
Handles metric decomposition and grain analysis

TODO: Add validation to reject derived metrics that aggregate other metrics
(e.g., AVG(other_metric) without OVER clause). Derived metrics should only do
arithmetic or window functions on base metrics, not introduce new aggregation
layers. This check should happen during metric creation/update validation.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from typing import TYPE_CHECKING, cast

from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.construction.build_v3.dimension_refs import (
    split_dimension_ref,
)
from datajunction_server.construction.build_v3.types import (
    BuildContext,
    DecomposedMetricInfo,
    GrainGroup,
    MetricGroup,
)
from datajunction_server.database.node import Node
from datajunction_server.errors import DJInvalidInputException
from datajunction_server.models.decompose import Aggregability, MetricComponent
from datajunction_server.models.dialect import Dialect
from datajunction_server.models.materialization import MaterializationTarget
from datajunction_server.models.node_type import NodeType
from datajunction_server.sql.decompose import (
    MetricComponentExtractor,
    MetricExtractionCache,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.antlr4 import cached_parse, parse
from datajunction_server.utils import SEPARATOR


if TYPE_CHECKING:
    from datajunction_server.construction.build_v3.filter_requirements import (
        MetricFilterScope,
    )


async def decompose_and_group_metrics(
    ctx: BuildContext,
) -> tuple[list[MetricGroup], dict[str, DecomposedMetricInfo]]:
    """
    Decompose metrics and group them by parent node (fact/transform).

    For base metrics: groups by direct parent
    For derived metrics: decomposes into base metrics and groups by their parents

    This enables cross-fact derived metrics by producing separate grain groups
    for each underlying fact.

    Returns:
        Tuple of:
        - List of MetricGroup, one per unique parent node, with decomposed metrics.
        - Dict of metric_name -> DecomposedMetricInfo for reuse by callers.
    """
    # Load once for the whole dependency graph, including unselected parents.
    metric_nodes = {name: ctx.get_metric_node(name) for name in ctx.metrics} | {
        name: node for name, node in ctx.nodes.items() if node.type == NodeType.METRIC
    }
    extraction_cache: MetricExtractionCache = {}
    all_decomposed = {
        name: await decompose_metric(
            ctx.session,
            node,
            nodes_cache=ctx.nodes,
            parent_map=ctx.parent_map,
            dialect=ctx.combiner_dialect or ctx.dialect,
            extraction_cache=extraction_cache,
        )
        for name, node in metric_nodes.items()
    }
    parent_groups: dict[str, MetricGroup] = {}
    grouped: set[str] = set()
    for name in ctx.metrics:
        for base in get_base_metrics_for_derived(ctx, ctx.get_metric_node(name)):
            if base.name in grouped:
                continue
            grouped.add(base.name)
            parent = ctx.get_parent_node(base)
            group = parent_groups.setdefault(
                parent.name,
                MetricGroup(parent_node=parent, decomposed_metrics=[]),
            )
            group.decomposed_metrics.append(all_decomposed[base.name])
    return sorted(
        parent_groups.values(),
        key=lambda group: group.parent_node.name,
    ), all_decomposed


def bind_metric_scopes(
    ctx: BuildContext,
    decomposed: dict[str, DecomposedMetricInfo],
    scopes: dict[str, MetricFilterScope],
) -> tuple[list[MetricGroup], dict[str, DecomposedMetricInfo]]:
    """Bind metric dependencies by row scope and group compatible fact scans.

    Public roots keep their names. A dependency evaluated under a different
    default gets a private instance name; its components remain unchanged so
    normal decomposition, pre-aggregation matching, and merging still apply.
    """
    binder = _MetricScopeBinder(ctx, decomposed, scopes)
    for scope in scopes.values():
        binder.bind(scope)
    return list(binder.groups.values()), binder.bound


class _MetricScopeBinder:
    """Keep recursive binding state separate from the original dependency graph."""

    def __init__(
        self,
        ctx: BuildContext,
        decomposed: dict[str, DecomposedMetricInfo],
        scopes: dict[str, MetricFilterScope],
    ) -> None:
        self.ctx = ctx
        self.decomposed = decomposed
        self.instances = {scope: name for name, scope in scopes.items()}
        self.original_parents = dict(ctx.parent_map)
        self.original_queries = {
            name: ctx.get_parsed_query(info.metric_node)
            for name, info in decomposed.items()
        }
        self.bound: dict[str, DecomposedMetricInfo] = {}
        self.groups: dict[tuple[str, tuple[str, ...]], MetricGroup] = {}

    def bind(self, scope: MetricFilterScope) -> str:
        """Bind one dependency tree, reusing instances with the same row scope."""
        from copy import deepcopy

        from datajunction_server.construction.build_v3.cte import get_column_full_name

        ctx = self.ctx
        if scope not in self.instances:
            name = scope.metric
            if name in self.instances.values():
                index = len(self.instances)
                name = f"{scope.metric}__scope_{index}"
                while name in ctx.nodes or name in self.instances.values():
                    index += 1
                    name = f"{scope.metric}__scope_{index}"
            self.instances[scope] = name
        name = self.instances[scope]
        if name in self.bound:
            return name
        self.bound[name] = self.decomposed[scope.metric]
        dependencies = {child.metric: self.bind(child) for child in scope.children}
        ctx.nodes[name] = ctx.nodes[scope.metric]
        ctx.parent_map[name] = [
            dependencies.get(parent, parent)
            for parent in self.original_parents[scope.metric]
        ]
        query = deepcopy(self.original_queries[scope.metric])
        for col in list(query.find_all(ast.Column)):
            ref = get_column_full_name(col)
            if ref in dependencies:
                col.swap(ast.Column(name=ast.Name(dependencies[ref])))
        ctx._parsed_query_cache[name] = query
        if not scope.children:
            parent = ctx.get_parent_node(ctx.nodes[scope.metric])
            group = self.groups.setdefault(
                (parent.name, scope.filters),
                MetricGroup(parent, [], filters=scope.filters),
            )
            group.decomposed_metrics.append(self.decomposed[scope.metric])
            group.metric_aliases[scope.metric] = name
        return name


async def decompose_metric(
    session: AsyncSession,
    metric_node: Node,
    *,
    nodes_cache: dict[str, Node] | None = None,
    parent_map: dict[str, list[str]] | None = None,
    dialect: Dialect = Dialect.SPARK,
    extraction_cache: MetricExtractionCache | None = None,
) -> DecomposedMetricInfo:
    """
    Decompose a metric into its constituent components.

    Uses MetricComponentExtractor to break down aggregations like:
    - SUM(x) -> [sum_x component]
    - AVG(x) -> [sum_x component, count_x component]
    - COUNT(DISTINCT x) -> [distinct_x component with LIMITED aggregability]

    Args:
        session: Database session
        metric_node: The metric node to decompose
        nodes_cache: Optional dict of node_name -> Node. If provided along with
            parent_map, avoids database queries by using cached data.
        parent_map: Optional dict of child_name -> list of parent_names.
            Required if nodes_cache is provided.
        dialect: Dialect the combiner is rendered for. This may differ from
            the measures SQL dialect when Spark writes a Druid cube.
            Defaults to Spark for direct callers.
        extraction_cache: Extraction results shared across this build's metric
            roots and recursive dependencies. Never retained between builds.

    Returns:
        DecomposedMetricInfo with components, combiner expression, and aggregability
    """
    if not metric_node.current:  # pragma: no cover
        raise DJInvalidInputException(
            f"Metric {metric_node.name} has no current revision",
        )

    # Use the MetricComponentExtractor with optional cache
    extractor = MetricComponentExtractor(metric_node.current.id, dialect=dialect)
    components, derived_ast = await extractor.extract(
        session,
        nodes_cache=nodes_cache,
        parent_map=parent_map,
        metric_node=metric_node,
        extraction_cache=extraction_cache,
    )

    # Extract combiner expression from the derived query AST
    # The first projection element is the metric expression with component references
    combiner = (
        str(derived_ast.select.projection[0]) if derived_ast.select.projection else ""
    )

    # Determine overall aggregability (worst case among components)
    if not components:  # pragma: no cover
        # No decomposable aggregations found - treat as NONE
        aggregability = Aggregability.NONE
    elif any(c.rule.type == Aggregability.NONE for c in components):  # pragma: no cover
        aggregability = Aggregability.NONE
    elif any(c.rule.type == Aggregability.LIMITED for c in components):
        aggregability = Aggregability.LIMITED
    else:
        aggregability = Aggregability.FULL

    return DecomposedMetricInfo(
        metric_node=metric_node,
        components=components,
        aggregability=aggregability,
        combiner=combiner,
        derived_ast=derived_ast,
    )


def build_component_expression(
    component: MetricComponent,
    materialization_target: MaterializationTarget | None = None,
) -> ast.Expression:
    """
    Build the accumulate expression AST for a metric component.

    For simple aggregations like SUM, this is: SUM(expression)
    For templates like "SUM(POWER({}, 2))", expands to: SUM(POWER(expression, 2))

    Note: Templates may be pre-expanded (e.g., "SUM(POWER(match_score, 2))")
    by the decomposition phase, so we detect this by checking for parentheses
    without template placeholders.

    When ``materialization_target`` is one the component declares a ``serialize``
    conversion for, the accumulated expression is wrapped in it. That happens
    only while writing a measures table: a query-time build passes no target, so
    the unwrapped expression stands.
    """
    if not component.aggregation:  # pragma: no cover
        # No aggregation - just return the expression as a column
        return ast.Column(name=ast.Name(component.expression))

    accumulated: ast.Expression

    # Check if it's an unexpanded template with {}
    if "{" in component.aggregation:  # pragma: no cover
        # Template like "SUM(POWER({}, 2))" - expand it
        expanded = component.aggregation.replace("{}", component.expression)
        # Parse as expression
        expr_ast = parse(f"SELECT {expanded}").select.projection[0]
        if isinstance(expr_ast, ast.Alias):
            expr_ast = expr_ast.child
        expr_ast.clear_parent()
        accumulated = cast(ast.Expression, expr_ast)

    # Check if it's a pre-expanded template (contains parentheses, like "SUM(POWER(x, 2))")
    # vs a simple function name (like "SUM")
    elif "(" in component.aggregation:
        # Pre-expanded template - parse it directly as a complete expression
        expr_ast = parse(f"SELECT {component.aggregation}").select.projection[0]
        if isinstance(expr_ast, ast.Alias):
            expr_ast = expr_ast.child  # pragma: no cover
        expr_ast.clear_parent()
        accumulated = cast(ast.Expression, expr_ast)
    else:
        # Simple function name like "SUM" - build SUM(expression)
        arg_expr = parse(f"SELECT {component.expression}").select.projection[0]
        accumulated = ast.Function(
            name=ast.Name(component.aggregation),
            args=[cast(ast.Expression, arg_expr)],
        )

    # All accumulate shapes must receive the target conversion.
    return apply_component_serialize(accumulated, component, materialization_target)


def apply_component_serialize(
    expr: ast.Expression,
    component: MetricComponent,
    materialization_target: MaterializationTarget | None,
) -> ast.Expression:
    """
    Wrap an accumulated or merged expression in the component's conversion.

    Returns the expression untouched unless the component declares a conversion
    and names this target -- so every existing component, and every query-time
    build, is unaffected.
    """
    if not component.serializes_for(materialization_target):
        return expr
    serialize = component.serialize
    if serialize is None:  # pragma: no cover - guaranteed by serializes_for
        return expr
    wrapped = cached_parse(
        f"SELECT {serialize.replace('{}', str(expr))}",
    ).select.projection[0]
    wrapped.clear_parent()
    return cast(ast.Expression, wrapped)


def build_merge_call(
    merge: str,
    merge_args: list[str],
    arg: ast.Expression,
) -> ast.Function:
    """
    Build a component's Phase 2 merge call, including any fixed tuning arguments.

    Components without `merge_args` -- every non-sketch aggregation -- produce
    the same single-argument call as before.
    """
    extra: list[ast.Expression] = []
    for literal in merge_args:
        # Family tuning literals recur across components and requests. The
        # cached parser returns a deep copy, so parent links remain independent.
        parsed = cached_parse(f"SELECT {literal}").select.projection[0]
        parsed.clear_parent()
        extra.append(cast(ast.Expression, parsed))
    return ast.Function(name=ast.Name(merge), args=[arg, *extra])


def get_base_metrics_for_derived(ctx: BuildContext, metric_node: Node) -> list[Node]:
    """
    For a derived metric, get all the base metrics it depends on.

    Returns list of base metric nodes (metrics that SELECT FROM a fact/transform
    or a dimension source, not other metrics).
    """
    base_metrics = []
    visited = set()

    def collect_bases(node: Node):
        if node.name in visited:  # pragma: no cover
            return
        visited.add(node.name)

        # Recurse through metric parents. A node with any metric parent is itself
        # derived; a node with no metric parent is a base metric -- regardless of
        # whether its data source is a fact/transform or a dimension node (a base
        # metric can be defined directly on a dimension node). Classifying by
        # "has a metric parent" avoids mistaking a dimension-sourced base metric
        # for a bare required-dimension reference, which would drop its grain group.
        has_metric_parent = False
        for parent_name in ctx.parent_map.get(node.name, []):
            parent = ctx.nodes.get(parent_name)
            if not parent:  # pragma: no cover
                continue
            if parent.type == NodeType.METRIC:
                has_metric_parent = True
                collect_bases(parent)
        if not has_metric_parent:
            base_metrics.append(node)

    collect_bases(metric_node)
    return base_metrics


def is_derived_metric(ctx: BuildContext, metric_node: Node) -> bool:
    """Check if a metric is derived (references other metrics) vs base (references fact/transform)."""
    parent_names = ctx.parent_map.get(metric_node.name, [])
    if not parent_names:  # pragma: no cover
        return False

    # Check if ANY parent is a metric (not just the first one)
    # This handles cases where a dimension (for required dimensions in window functions)
    # appears before the metric parent in the parent list
    for parent_name in parent_names:
        parent = ctx.nodes.get(parent_name)
        if parent is not None and parent.type == NodeType.METRIC:
            return True
    return False


def get_native_grain(node: Node) -> list[str]:
    """
    Get the native grain (primary key columns) of a node.

    For transforms/dimensions, this is their primary key columns.
    If no PK is defined, returns all columns (every column together forms
    the unique identity of a row).
    """
    if not node.current:  # pragma: no cover
        return []

    pk_columns = []
    for col in node.current.columns:
        # Check if this column is part of the primary key
        if col.has_primary_key_attribute():
            pk_columns.append(col.name)

    # If no PK is defined, use all columns as the grain
    # This ensures we don't accidentally aggregate non-decomposable metrics
    if not pk_columns:
        pk_columns = [col.name for col in node.current.columns]  # pragma: no cover

    return pk_columns


def _dimension_ref_column(ref: str) -> str:
    """Return the column part of a fully qualified or local dimension ref."""
    base, _ = split_dimension_ref(ref)
    return base.rsplit(SEPARATOR, 1)[-1]


def _reaggregate_dimension_requested(
    protected_dimension: str,
    requested_dimensions: list[str],
) -> bool:
    """
    Whether the protected dimension is already in the requested output grain.

    Role-qualified dimensions only count when the role matches exactly. Coarser
    dimensions on the same node do not count.
    """
    protected_base, protected_role = split_dimension_ref(protected_dimension)
    protected_col = _dimension_ref_column(protected_dimension)
    for requested in requested_dimensions:
        requested_base, requested_role = split_dimension_ref(requested)
        if requested == protected_dimension:
            return True
        if requested_base == protected_base and requested_role == protected_role:
            return True
        if (
            protected_role is None
            and requested_role is None
            and requested == protected_col
        ):
            return True
    return False


def missing_fixed_grain_dimensions(
    decomposed_metrics: Iterable[DecomposedMetricInfo],
    requested_dimensions: list[str],
) -> list[str]:
    """
    Partition dimensions needed as private grain but absent from output grain.
    """
    missing: list[str] = []
    for decomposed in decomposed_metrics:
        for component in decomposed.components:
            for dimension in component.rule.fixed_grain or []:
                if dimension not in requested_dimensions and dimension not in missing:
                    missing.append(dimension)
    return missing


def missing_reaggregate_dimensions(
    decomposed_metrics: Iterable[DecomposedMetricInfo],
    requested_dimensions: list[str],
) -> list[str]:
    """
    Protected dimensions needed as internal grain but absent from output grain.
    """
    missing: list[str] = []
    for decomposed in decomposed_metrics:
        for component in decomposed.components:
            if not component.rule.reaggregate:
                continue
            dimension = component.rule.reaggregate.dimension
            if (
                not _reaggregate_dimension_requested(
                    dimension,
                    requested_dimensions,
                )
                and dimension not in missing
            ):
                missing.append(dimension)
    return missing


def analyze_grain_groups(
    metric_group: MetricGroup,
    requested_dimensions: list[str],
) -> list[GrainGroup]:
    """
    Analyze a MetricGroup and split it into GrainGroups based on aggregability.

    Each GrainGroup contains components that can be computed at the same grain.

    Rules:
    - FULL aggregability: grain = requested dimensions
    - LIMITED aggregability: grain = requested dimensions + level columns
    - NONE aggregability: grain = native grain (PK of parent)

    Non-decomposable metrics (like MAX_BY) have no components but still need
    a grain group at native grain to pass through raw rows.

    Args:
        metric_group: MetricGroup with decomposed metrics
        requested_dimensions: Dimension refs requested by the user

    Returns:
        List of GrainGroups, one per unique grain
    """
    parent_node = metric_group.parent_node

    # Group components by their effective grain
    # Key: (aggregability, tuple of additional grain columns, tuple of internal dimensions)
    grain_buckets: dict[
        tuple[Aggregability, tuple[str, ...], tuple[str, ...]],
        list[tuple[Node, MetricComponent]],
    ] = {}
    reaggregate_component_dimensions: dict[
        tuple[Aggregability, tuple[str, ...], tuple[str, ...]],
        dict[str, str],
    ] = {}

    # Track non-decomposable metrics (those with no components)
    non_decomposable: list[DecomposedMetricInfo] = []

    for decomposed in metric_group.decomposed_metrics:
        if not decomposed.components:
            # Non-decomposable metric (like MAX_BY) - track it separately
            non_decomposable.append(decomposed)
            continue

        # Process decomposable components
        for component in decomposed.components:
            agg_type = component.rule.type

            # Explicitly type the key to satisfy mypy
            key: tuple[Aggregability, tuple[str, ...], tuple[str, ...]]
            reaggregate_dimension = (
                component.rule.reaggregate.dimension
                if (
                    component.rule.reaggregate
                    and not _reaggregate_dimension_requested(
                        component.rule.reaggregate.dimension,
                        requested_dimensions,
                    )
                )
                else None
            )
            internal_dimensions = (
                (reaggregate_dimension,) if reaggregate_dimension else ()
            )
            if agg_type == Aggregability.FULL:
                # FULL: no additional grain columns needed, unless a semi-additive
                # component must keep its protected dimension as internal grain.
                key = (Aggregability.FULL, (), internal_dimensions)
            elif agg_type == Aggregability.LIMITED:
                # LIMITED: add level columns to grain
                level_cols = tuple(sorted(component.rule.level or []))
                key = (Aggregability.LIMITED, level_cols, internal_dimensions)
            else:  # NONE
                # NONE: use native grain (PK columns)
                native_grain = get_native_grain(parent_node)
                key = (
                    Aggregability.NONE,
                    tuple(sorted(native_grain)),
                    internal_dimensions,
                )  # pragma: no cover

            if key not in grain_buckets:
                grain_buckets[key] = []
            grain_buckets[key].append((decomposed.metric_node, component))
            if reaggregate_dimension:
                reaggregate_component_dimensions.setdefault(key, {})[component.name] = (
                    reaggregate_dimension
                )

    # Convert buckets to GrainGroup objects
    grain_groups = []
    for bucket_key, components in grain_buckets.items():
        agg_type, grain_cols, _internal_dimensions = bucket_key
        # Map each grain expression to its SQL alias.
        # LIMITED: alias comes from component.grain_alias (_make_component decides:
        #   plain column maps to the bare name, complex expr maps to component.name).
        # NONE: grain columns are plain PK identifiers; alias = the column name itself.
        grain_col_aliases: dict[str, str] = {}
        if agg_type == Aggregability.LIMITED:
            for _, component in components:
                if component.grain_alias is not None:
                    for expr_str in component.rule.level or []:
                        grain_col_aliases[expr_str] = component.grain_alias
        elif agg_type == Aggregability.NONE:
            for col in grain_cols:
                grain_col_aliases[col] = col
        grain_groups.append(
            GrainGroup(
                parent_node=parent_node,
                aggregability=agg_type,
                grain_columns=list(grain_cols),
                components=components,
                grain_col_aliases=grain_col_aliases,
                reaggregate_component_dimensions=reaggregate_component_dimensions.get(
                    bucket_key,
                    {},
                ),
            ),
        )

    # Handle non-decomposable metrics - create a NONE grain group at native grain
    if non_decomposable:
        native_grain = get_native_grain(parent_node)
        none_key = (Aggregability.NONE, tuple(sorted(native_grain)))

        # Check if we already have a NONE grain group at this grain
        existing_none = next(
            (g for g in grain_groups if g.grain_key[1:] == none_key),
            None,
        )

        if existing_none:
            # Add non-decomposable metrics to existing NONE group
            existing_none.non_decomposable_metrics.extend(
                non_decomposable,
            )  # pragma: no cover
        else:
            # Create new NONE grain group for non-decomposable metrics
            grain_groups.append(
                GrainGroup(
                    parent_node=parent_node,
                    aggregability=Aggregability.NONE,
                    grain_columns=list(native_grain),
                    components=[],  # No components
                    non_decomposable_metrics=non_decomposable,
                ),
            )

    # Sort groups: FULL first, then LIMITED, then NONE (for consistent output)
    agg_order = {Aggregability.FULL: 0, Aggregability.LIMITED: 1, Aggregability.NONE: 2}
    grain_groups.sort(
        key=lambda g: (agg_order.get(g.aggregability, 3), g.grain_columns),
    )

    return grain_groups


def merge_grain_groups(grain_groups: list[GrainGroup]) -> list[GrainGroup]:
    """
    Merge compatible grain groups from the same parent into single CTEs.

    Grain groups can be merged if they share the same parent node. The merged
    group uses the finest grain (union of all grain columns) and outputs raw
    columns instead of pre-aggregated values. Aggregations are then applied
    in the final SELECT.

    This optimization reduces duplicate CTEs and JOINs when multiple metrics
    with different aggregabilities come from the same parent.

    Args:
        grain_groups: List of grain groups to potentially merge

    Returns:
        List of grain groups with compatible groups merged
    """
    # Group by parent node name first, then by the internal grain needed for
    # semi-additive collapse. LIMITED/NONE groups must not be merged into a
    # semi-additive FULL group, because their extra grain columns would make the
    # protected-dimension bucket contain multiple rows and corrupt MAX_BY/MIN_BY.
    by_parent: dict[str, list[GrainGroup]] = defaultdict(list)
    for gg in grain_groups:
        by_parent[gg.parent_node.name].append(gg)

    merged_groups: list[GrainGroup] = []

    for parent_name, parent_groups in by_parent.items():
        if len(parent_groups) == 1:
            # Only one group for this parent - no merge needed
            merged_groups.append(parent_groups[0])
        elif any(group.reaggregate_component_dimensions for group in parent_groups):
            # Keep semi-additive groups isolated. Merging a protected-dimension
            # group with another grain can add rows inside the protected bucket,
            # which makes MAX_BY/MIN_BY pick one lower-grain row instead of the
            # already-aggregated value at that protected grain.
            merged_groups.extend(parent_groups)
        else:
            # Multiple groups for same parent - merge them
            merged = _merge_parent_grain_groups(parent_groups)
            merged_groups.append(merged)

    # Sort for deterministic output
    agg_order = {Aggregability.FULL: 0, Aggregability.LIMITED: 1, Aggregability.NONE: 2}
    merged_groups.sort(
        key=lambda g: (
            g.parent_node.name,
            agg_order.get(g.aggregability, 3),
            g.grain_columns,
        ),
    )

    return merged_groups


def _merge_parent_grain_groups(groups: list[GrainGroup]) -> GrainGroup:
    """
    Merge multiple grain groups from the same parent into one.

    The merged group:
    - Uses the finest grain (union of all grain columns)
    - Has aggregability = worst case (NONE > LIMITED > FULL)
    - Contains all components from all groups
    - Has is_merged=True to signal that aggregations happen in final SELECT
    - Tracks original component aggregabilities for proper final aggregation
    """
    if not groups:  # pragma: no cover
        raise ValueError("Cannot merge empty list of grain groups")

    parent_node = groups[0].parent_node

    # Collect all components and track their original aggregabilities
    all_components: list[tuple[Node, MetricComponent]] = []
    component_aggregabilities: dict[str, Aggregability] = {}
    reaggregate_component_dimensions: dict[str, str] = {}

    for gg in groups:
        for metric_node, component in gg.components:
            all_components.append((metric_node, component))
            # Track original aggregability for each component
            component_aggregabilities[component.name] = gg.aggregability
        reaggregate_component_dimensions.update(
            gg.reaggregate_component_dimensions,
        )

    # Carry over non-decomposable metrics from every contributing group.
    # Without this, merging a NONE group into a FULL/LIMITED neighbor
    # silently drops the non-decomposable metric expressions and the
    # response loses those metrics entirely.
    all_non_decomposable: list[DecomposedMetricInfo] = []
    for gg in groups:
        all_non_decomposable.extend(gg.non_decomposable_metrics)

    # Compute finest grain (union of all grain columns)
    finest_grain_set: set[str] = set()
    merged_grain_col_aliases: dict[str, str] = {}
    for gg in groups:
        finest_grain_set.update(gg.grain_columns)
        merged_grain_col_aliases.update(gg.grain_col_aliases)
    finest_grain = sorted(finest_grain_set)

    # Determine worst-case aggregability
    # NONE > LIMITED > FULL (NONE is worst, forces finest grain)
    agg_order = {Aggregability.FULL: 0, Aggregability.LIMITED: 1, Aggregability.NONE: 2}
    worst_agg = max(
        groups,
        key=lambda g: agg_order.get(g.aggregability, 0),
    ).aggregability

    return GrainGroup(
        parent_node=parent_node,
        aggregability=worst_agg,
        grain_columns=finest_grain,
        components=all_components,
        is_merged=True,
        component_aggregabilities=component_aggregabilities,
        grain_col_aliases=merged_grain_col_aliases,
        reaggregate_component_dimensions=reaggregate_component_dimensions,
        non_decomposable_metrics=all_non_decomposable,
    )
