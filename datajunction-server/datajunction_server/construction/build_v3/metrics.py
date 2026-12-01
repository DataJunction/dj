"""
Metrics SQL Generation

This module handles generating the final metrics SQL query,
combining grain groups and applying combiner expressions.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from copy import deepcopy
from dataclasses import dataclass
from typing import Any, cast

from datajunction_server.construction.build_v3.alias_registry import AliasRegistry
from datajunction_server.construction.build_v3.cte import (
    build_alias_to_dimension_node,
    extract_dim_info_from_grain_groups,
    get_column_full_name,
    has_window_function,
    inject_partition_by_into_windows,
    references_filter_only_dimension,
    replace_component_refs_in_ast,
    replace_dimension_refs_in_ast,
)
from datajunction_server.construction.build_v3.cte_identity import (
    CTENameRegistry,
    collect_shared_ctes,
)
from datajunction_server.construction.build_v3.decomposition import build_merge_call
from datajunction_server.construction.build_v3.filters import (
    combine_filters,
    get_filter_column_references,
    parse_and_resolve_filters,
    parse_filter,
)
from datajunction_server.construction.build_v3.projection import (
    bind_metric_inputs,
)
from datajunction_server.construction.build_v3.types import (
    BaseMetricsResult,
    BuildContext,
    ColumnMetadata,
    ColumnRef,
    DecomposedMetricInfo,
    GeneratedMeasuresSQL,
    GeneratedSQL,
    GrainGroupSQL,
    MetricExprInfo,
)
from datajunction_server.construction.build_v3.utils import (
    build_join_from_clause,
    get_short_name,
    make_column_ref,
)
from datajunction_server.errors import DJInvalidInputException
from datajunction_server.models.decompose import Aggregability, MetricComponent
from datajunction_server.models.dialect import Dialect
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.reaggregate import ReaggregationFunction
from datajunction_server.sql.decompose import (
    parenthesize_if_needed,
    wrap_divisions_in_nullif,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.antlr4 import parse

logger = logging.getLogger(__name__)


def _build_reaggregate_collapse_expression(
    collapse_function: ReaggregationFunction,
    dialect: Dialect,
    value_ref: ast.Expression,
    protected_dim_ref: ast.Expression,
) -> ast.Function:
    """
    Build the final aggregation for a semi-additive metric collapse.
    """
    if collapse_function == ReaggregationFunction.LAST_VALUE:
        function_name = "LATEST_BY" if dialect == Dialect.DRUID else "MAX_BY"
        return ast.Function(
            ast.Name(function_name),
            args=[value_ref, protected_dim_ref],
        )
    if collapse_function == ReaggregationFunction.FIRST_VALUE:
        function_name = "EARLIEST_BY" if dialect == Dialect.DRUID else "MIN_BY"
        return ast.Function(
            ast.Name(function_name),
            args=[value_ref, protected_dim_ref],
        )
    if collapse_function == ReaggregationFunction.MIN:
        return ast.Function(ast.Name("MIN"), args=[value_ref])
    if collapse_function == ReaggregationFunction.MAX:
        return ast.Function(ast.Name("MAX"), args=[value_ref])

    raise DJInvalidInputException(
        f"Unsupported semi-additive collapse function: {collapse_function}",
    )


def _references_component(expr: ast.Node, component_name: str) -> bool:
    """
    Return whether an expression references a decomposed metric component.
    """
    for col in expr.find_all(ast.Column):
        if col.name and col.name.name == component_name:
            return True
    return False


def _replace_reaggregate_merge_expression(
    combiner_ast: ast.Expression,
    component_name: str,
    merge_function: str,
    collapse_expr: ast.Expression,
) -> ast.Expression:
    """
    Replace the component's merge aggregate in a combiner with a collapse expr.

    Semi-additive metrics still need the full decomposed combiner expression.
    For example, ``SUM(balance) / 100`` should become
    ``MAX_BY(balance_sum, date_id) / 100``, not just ``MAX_BY(...)``.
    """
    expr_ast = (
        cast(ast.Expression, combiner_ast.child)
        if isinstance(combiner_ast, ast.Alias)
        else combiner_ast
    )
    target_function = merge_function.upper()

    for func in list(expr_ast.find_all(ast.Function)):
        if func.name.name.upper() == target_function and _references_component(
            func,
            component_name,
        ):
            if func is expr_ast:
                return collapse_expr
            if func.parent:
                func.parent.replace(from_=func, to=collapse_expr)
                return expr_ast

    raise DJInvalidInputException(
        "Unsupported semi-additive metric shape: could not find the component "
        "merge expression in the metric combiner.",
    )


def _source_dimension_alias(
    source_dimension_aliases: dict[str, str],
    dimension_ref: str,
) -> str | None:
    """
    Return the source CTE's column alias for a dimension ref.

    Semantic refs, including their roles, must match exactly.
    """
    return source_dimension_aliases.get(dimension_ref)


def _metric_refs_from_query(ctx: BuildContext, metric_name: str) -> set[str]:
    """
    Return metric refs used by a metric's query expression.
    """
    metric_node = ctx.nodes.get(metric_name)
    if not metric_node:
        return set()  # pragma: no cover

    if not metric_node.current or not metric_node.current.query:
        return set()  # pragma: no cover

    query = ctx.get_parsed_query(metric_name)
    refs: set[str] = set()
    for col in query.select.projection[0].find_all(ast.Column):
        full_name = get_column_full_name(col)
        if not full_name and hasattr(col, "identifier"):
            full_name = col.identifier()
        node = ctx.nodes.get(full_name) if full_name else None
        if node and node.type == NodeType.METRIC:
            refs.add(full_name)
    return refs


def _metric_parent_refs(ctx: BuildContext, metric_name: str) -> list[str]:
    """
    Return metric parents for a metric, using the parsed query as a fallback.
    """
    refs: list[str] = []
    seen: set[str] = set()
    for parent_name in ctx.parent_map.get(metric_name, []):
        parent_node = ctx.nodes.get(parent_name)
        if parent_node and parent_node.type == NodeType.METRIC:
            refs.append(parent_name)
            seen.add(parent_name)

    for parent_name in sorted(_metric_refs_from_query(ctx, metric_name)):
        if parent_name not in seen:
            refs.append(parent_name)
            seen.add(parent_name)

    return refs


def classify_filters(
    filters: list[str],
    ctx: BuildContext,
) -> tuple[list[str], list[str]]:
    """
    Classify filters into dimension filters (WHERE) and metric filters (HAVING).

    A filter is classified as a metric filter if it references any metric node.
    Otherwise, it's a dimension filter.

    Args:
        filters: List of filter strings
        ctx: Build context with nodes loaded

    Returns:
        Tuple of (dimension_filters, metric_filters)

    Example::

        dimension_filters, metric_filters = classify_filters(
            [
                "v3.product.category = 'Electronics'",  # dimension filter
                "v3.total_revenue > 10000",              # metric filter
            ],
            ctx,
        )
        # dimension_filters = ["v3.product.category = 'Electronics'"]
        # metric_filters = ["v3.total_revenue > 10000"]
    """
    dimension_filters = []
    metric_filters = []

    for filter_str in filters:
        # Extract all column references from this filter
        refs = get_filter_column_references(filter_str)

        # Check if any reference is a metric
        is_metric_filter = False
        for ref in refs:
            node = ctx.nodes.get(ref)
            if node and node.type == NodeType.METRIC:
                is_metric_filter = True
                break

        if is_metric_filter:
            metric_filters.append(filter_str)
        else:
            dimension_filters.append(filter_str)

    return dimension_filters, metric_filters


def build_base_metric_expression(
    decomposed: DecomposedMetricInfo,
    cte_alias: str,
    gg: GrainGroupSQL,
) -> tuple[ast.Expression, dict[str, tuple[str, str]]]:
    """
    Build an expression AST for a base metric from a grain group.

    Always applies re-aggregation in the final SELECT using the component's
    merge function (e.g., SUM for sums/counts, MIN for min, hll_union for HLL).

    This is correct whether the CTE is at the exact requested grain or finer:
    - If CTE is at requested grain: re-aggregation is a no-op (SUM of one = that one)
    - If CTE is at finer grain: re-aggregation does actual work

    Cross-fact inputs must collapse extra grain before joining; this final
    aggregation cannot repair an additive value already multiplied by a join.

    Args:
        decomposed: Decomposed metric info with components and combiner
        cte_alias: Alias of the grain group CTE
        gg: The grain group SQL containing component metadata

    Returns:
        Tuple of (expression AST, component column mappings)
        The component mappings are {component_name: (cte_alias, column_name)}
    """
    comp_mappings: dict[str, tuple[str, str]] = {}

    # Build component -> column mappings
    # For merged: use component_aggregabilities to determine column source
    # For non-merged: use decomposed.aggregability
    for comp in decomposed.components:
        if gg.is_merged:
            orig_agg = gg.component_aggregabilities.get(comp.name, Aggregability.FULL)
        else:
            orig_agg = decomposed.aggregability

        if orig_agg == Aggregability.LIMITED:
            # LIMITED: use component alias if available (cube case), else grain column
            # For cubes, the component is pre-aggregated and we need to use its column name
            actual_col = gg.component_aliases.get(comp.name)
            if actual_col:
                comp_mappings[comp.name] = (cte_alias, actual_col)
            else:  # pragma: no cover
                # Not from cube - use grain column for COUNT DISTINCT
                grain_col = comp.rule.level[0] if comp.rule.level else comp.expression
                comp_mappings[comp.name] = (cte_alias, grain_col)
        else:
            # FULL/NONE: use pre-aggregated column
            actual_col = gg.component_aliases.get(comp.name, comp.name)
            comp_mappings[comp.name] = (cte_alias, actual_col)  # type: ignore

    # Build the aggregation expression
    expr_ast = _build_metric_aggregation(decomposed, cte_alias, gg, comp_mappings)
    return expr_ast, comp_mappings


def _build_metric_aggregation(
    decomposed: DecomposedMetricInfo,
    cte_alias: str,
    gg: GrainGroupSQL,
    comp_mappings: dict[str, tuple[str, str]],
) -> ast.Expression:
    """
    Build aggregation expression for a metric.

    Always uses combiner_ast from decomposition to ensure correct handling of
    complex combiners like HLL (which needs hll_sketch_estimate wrapped around
    hll_union_agg), not just the bare merge function.

    Exact DISTINCT operators use raw membership unless a wrapper has already
    evaluated them at the output grain; wrapped values use MAX passthrough.

    This works whether the CTE is at exact grain or finer grain:
    - Exact grain: re-aggregation is a no-op (SUM of one value = that value)
    - Finer grain: re-aggregation does actual combining

    Args:
        decomposed: Decomposed metric info
        cte_alias: CTE alias for column references
        gg: Grain group SQL with aggregability info
        comp_mappings: Pre-computed component -> (alias, column) mappings
    """

    # Determine aggregability for each component
    def get_comp_aggregability(comp_name: str) -> Aggregability:
        if gg.is_merged:
            return gg.component_aggregabilities.get(comp_name, Aggregability.FULL)
        return decomposed.aggregability

    # Semi-additive components have a dedicated collapse. Exact DISTINCT
    # normally uses the combiner below, with a fallback for legacy helpers.
    if len(decomposed.components) == 1:
        comp = decomposed.components[0]
        orig_agg = get_comp_aggregability(comp.name)

        if comp.rule.reaggregate and comp.name in gg.reaggregate_dimension_aliases:
            _, col_name = comp_mappings[comp.name]
            value_ref = make_column_ref(col_name, cte_alias)
            protected_dim_ref = make_column_ref(
                gg.reaggregate_dimension_aliases[comp.name],
                cte_alias,
            )
            if not comp.merge:  # pragma: no cover
                raise DJInvalidInputException(
                    "Unsupported semi-additive metric shape: missing merge function.",
                )
            collapse_expr = _build_reaggregate_collapse_expression(
                comp.rule.reaggregate.fn,
                gg.dialect,
                value_ref,
                protected_dim_ref,
            )
            combiner_ast = parse(f"SELECT {decomposed.combiner}").select.projection[0]
            return _replace_reaggregate_merge_expression(
                cast(ast.Expression, combiner_ast),
                comp.name,
                comp.merge,
                collapse_expr,
            )

        if orig_agg == Aggregability.LIMITED and not any(
            func.quantifier == ast.SetQuantifier.Distinct
            for func in decomposed.combiner_ast.find_all(ast.Function)
        ):
            # Legacy direct callers may supply only the component's operator.
            _, col_name = comp_mappings[comp.name]
            return ast.Function(
                ast.Name(
                    "MAX" if gg.is_pre_aggregated else comp.aggregation or "COUNT",
                ),
                args=[make_column_ref(col_name, cte_alias)],
                quantifier=None if gg.is_pre_aggregated else ast.SetQuantifier.Distinct,
            )

    # For all other cases (single-component like HLL, or multi-component),
    # use combiner_ast to get the full expression structure.
    # This ensures complex combiners like hll_sketch_estimate(hll_union_agg(...))
    # are handled correctly, not just the bare merge function.
    expr_ast = deepcopy(decomposed.combiner_ast)
    if gg.is_pre_aggregated:
        # Exact DISTINCT was evaluated before the join, at the output grain.
        # Preserve the rest of the formula, including decomposed AVG operands.
        limited_names = {
            comp.name
            for comp in decomposed.components
            if get_comp_aggregability(comp.name) == Aggregability.LIMITED
        }
        for func in list(expr_ast.find_all(ast.Function)):
            if func.quantifier != ast.SetQuantifier.Distinct:
                continue
            if any(_references_component(func, name) for name in limited_names):
                passthrough = ast.Function(
                    ast.Name("MAX"),
                    args=deepcopy(func.args),
                )
                if func is expr_ast:
                    expr_ast = passthrough
                else:
                    cast(ast.Node, func.parent).replace(from_=func, to=passthrough)
    replace_component_refs_in_ast(expr_ast, comp_mappings)
    return expr_ast


def validate_fixed_grain_query_shape(
    decomposed: DecomposedMetricInfo,
    grain_group_count: int = 1,
) -> None:
    """
    Refuse a query whose shape cannot express the declared partition.

    The window itself is already in the combiner, put there during decomposition,
    and a partition dimension the query did not ask for is added to the grain by
    the same mechanism that serves `required_dimensions`. What is left is the one
    shape that still cannot work.
    """
    # Read off the component rules, not the node revision: decomposition
    # attaches the declaration to the one broadcastable component, so consumers
    # see it without reaching back into the graph. A derived metric's components
    # are the union across its parents, so the declaring one need not be first.
    fixed_grain = next(
        (
            comp.rule.fixed_grain
            for comp in decomposed.components
            if comp.rule.fixed_grain
        ),
        None,
    )
    if not fixed_grain:
        return

    metric_name = decomposed.metric_node.name
    # Across grain groups the enclosing SELECT groups positionally over a COALESCE
    # of the shared dimensions, so a partition naming one group's column is
    # ungrouped there and the engine rejects it.
    if grain_group_count > 1:
        raise DJInvalidInputException(
            f"Metric `{metric_name}` declares a non-empty `fixed_grain` and "
            "cannot be combined with metrics from another fact table in one "
            "query: the joined result groups over a `COALESCE` of the shared "
            "dimensions, so a partition naming one side's column is not grouped "
            "and the engine rejects it. Query it on its own, or use a global "
            "grain (`fixed_grain: []`), which partitions by nothing.",
        )


def _decomposed_metrics_for_group(
    gg: GrainGroupSQL,
    decomposed_metrics: dict[str, DecomposedMetricInfo] | None,
) -> dict[str, DecomposedMetricInfo]:
    """Use this group's base owners, including implicit parents of derived metrics.

    Bare DISTINCT component names can coincide across unrelated facts. Expanded
    derived combiners can also contain components from more than one fact.
    """
    metrics = decomposed_metrics or {}
    return {name: metrics[name] for name in gg.metrics if name in metrics}


def _distinct_component_operator(
    component: MetricComponent,
    decomposed_metrics: dict[str, DecomposedMetricInfo] | None,
) -> str:
    """
    Recover an exact DISTINCT operator from its authoritative combiner.

    The extractor deliberately leaves aggregation/merge unset for DISTINCT.
    One wrapper column cannot hold both COUNT(DISTINCT x) and SUM(DISTINCT x).
    The supplied metrics must belong to the current grain group.
    """
    operators = {
        func.name.name.upper()
        for metric in (decomposed_metrics or {}).values()
        if any(comp.name == component.name for comp in metric.components)
        for func in metric.combiner_ast.find_all(ast.Function)
        if func.quantifier == ast.SetQuantifier.Distinct
        and _references_component(func, component.name)
    }
    if len(operators) > 1:
        raise DJInvalidInputException(
            f"Conflicting DISTINCT operators for component `{component.name}`: "
            f"{sorted(operators)} cannot share a pre-aggregated output. "
            "Query these metrics separately.",
        )
    # Preserve the direct-helper contract for callers without decomposition.
    return next(iter(operators), component.aggregation or "COUNT")


def _build_pre_agg_wrapper_cte(
    alias: str,
    gg: GrainGroupSQL,
    dimension_aliases: list[str] | None = None,
    decomposed_metrics: dict[str, DecomposedMetricInfo] | None = None,
) -> tuple[ast.Query, str]:
    """
    Collapse a safely aggregatable grain group before joining other facts.

    Exact membership is aggregated once at the requested output grain. FULL
    components retain their merge operators and arguments, so sums, counts,
    AVG operands and sketch states are combined according to decomposition.
    """
    wrapper_alias = f"{alias}_agg"
    decomposed_metrics = _decomposed_metrics_for_group(gg, decomposed_metrics)
    limited_grain_keys = {
        gg.component_aliases.get(comp.name) or comp.rule.level[0]
        for comp in gg.components
        if comp.rule.type == Aggregability.LIMITED and comp.rule.level
    }
    dim_col_names = (
        dimension_aliases
        if dimension_aliases is not None
        else [col for col in gg.grain if col not in limited_grain_keys]
    )
    original_components = {
        comp.name: comp
        for metric in decomposed_metrics.values()
        for comp in metric.components
    }
    projection: list[Any] = [make_column_ref(name) for name in dim_col_names]
    # Reserve later component names too: a private alias must not steal an
    # output from another component or shadow a selected distinct key.
    dimension_names = {name.lower() for name in dim_col_names}
    reserved_names = dimension_names | {comp.name.lower() for comp in gg.components}
    output_aliases: dict[str, str] = {}
    seen: set[str] = set()
    for component in gg.components:
        if component.name in seen:
            continue
        seen.add(component.name)
        comp = original_components.get(component.name, component)
        aggregability = gg.component_aggregabilities.get(
            component.name,
            comp.rule.type,
        )
        column = gg.component_aliases.get(comp.name)
        if aggregability == Aggregability.LIMITED:
            column = column or (comp.rule.level[0] if comp.rule.level else None)
            if column is None:
                raise DJInvalidInputException(
                    f"Missing DISTINCT input for component `{comp.name}`.",
                )
            expression = ast.Function(
                ast.Name(_distinct_component_operator(comp, decomposed_metrics)),
                args=[make_column_ref(column)],
                quantifier=ast.SetQuantifier.Distinct,
            )
        else:
            if aggregability != Aggregability.FULL or not comp.merge:
                raise DJInvalidInputException(
                    f"Cannot pre-aggregate component `{comp.name}`: "
                    "a fully aggregatable component with a merge function is required.",
                )
            expression = build_merge_call(
                comp.merge,
                comp.merge_args,
                make_column_ref(column or comp.name),
            )
        output_name = comp.name
        if output_name.lower() in dimension_names:
            suffix = 0
            output_name = f"{comp.name}_agg"
            while output_name.lower() in reserved_names:
                suffix += 1
                output_name = f"{comp.name}_agg_{suffix}"
            reserved_names.add(output_name.lower())
        output_aliases[comp.name] = output_name
        projection.append(ast.Alias(child=expression, alias=ast.Name(output_name)))

    wrapper_query = ast.Query(
        select=ast.Select(
            projection=projection,
            from_=ast.From(
                relations=[ast.Relation(primary=ast.Table(name=ast.Name(alias)))],
            ),
            group_by=[make_column_ref(name) for name in dim_col_names],
        ),
    )
    wrapper_query.to_cte(ast.Name(wrapper_alias), None)
    gg.component_aliases.update(output_aliases)
    return wrapper_query, wrapper_alias


def collect_and_build_ctes(
    grain_groups: list[GrainGroupSQL],
    skip_pre_agg: bool = False,
    dimension_aliases: list[str] | None = None,
    decomposed_metrics: dict[str, DecomposedMetricInfo] | None = None,
) -> tuple[list[ast.Query], list[str]]:
    """
    Collect shared CTEs and convert grain groups to CTEs.

    Share same-name definitions only when their bodies match after resolving
    dependencies in their original WITH scopes. Conflicting variants and their
    readers receive distinct names before the group scopes are combined.

    Before joining facts, collapse extra grain to the requested dimensions.
    Merged FULL and LIMITED components keep their own merge/DISTINCT operators.

    Window callers may require private keys later. When skip_pre_agg=True,
    reject joins where a finer-grained input can duplicate another input's
    sensitive components, without dropping keys needed by the window stage.

    Returns (all_cte_asts, cte_aliases).
    """
    group_components = [
        {
            comp.name: comp
            for metric in _decomposed_metrics_for_group(gg, decomposed_metrics).values()
            for comp in metric.components
        }
        for gg in grain_groups
    ]
    # Raw DISTINCT and MIN/MAX ignore duplicated inputs. Other merges (SUM,
    # AVG operands, sketch states, or non-decomposable metrics) may change.
    duplication_sensitive_groups = {
        index
        for index, (gg, original_components) in enumerate(
            zip(grain_groups, group_components),
        )
        if gg.aggregability == Aggregability.NONE
        or any(
            gg.component_aggregabilities.get(comp.name, comp.rule.type)
            == Aggregability.FULL
            and (original_components.get(comp.name, comp).merge or "").upper()
            not in {"MIN", "MAX"}
            for comp in gg.components
        )
    }
    queries = [gg.query for gg in grain_groups]
    names = CTENameRegistry(
        queries,
        dialect=grain_groups[0].dialect if grain_groups else Dialect.SPARK,
    )
    all_cte_asts, main_queries = collect_shared_ctes(queries, names)
    cte_aliases: list[str] = []

    # Track index per parent for naming: {parent}_{index}
    parent_index_counter: dict[str, int] = {}

    for group_index, (gg, gg_main) in enumerate(zip(grain_groups, main_queries)):
        # Get short parent name (last part after separator)
        parent_short = get_short_name(gg.parent_name)
        # Get next index for this parent
        idx = parent_index_counter.get(parent_short, 0)
        parent_index_counter[parent_short] = idx + 1
        alias = names.allocate(f"{parent_short}_{idx}", with_wrapper=True)

        # Convert to CTE with the grain group alias
        gg_main.to_cte(ast.Name(alias), None)
        all_cte_asts.append(gg_main)

        # Join inputs must have one row per output dimension combination.
        # An explicitly selected distinct key stays a dimension; filter-only
        # dimensions and private distinct keys must collapse before the join.
        limited_grain_keys = {
            gg.component_aliases.get(comp.name) or comp.rule.level[0]
            for comp in gg.components
            if comp.rule.type == Aggregability.LIMITED and comp.rule.level
        }
        has_extra_grain = (
            bool(set(gg.grain) - set(dimension_aliases))
            if dimension_aliases is not None
            else bool(limited_grain_keys)
            and any(col not in limited_grain_keys for col in gg.grain)
        )
        can_collapse = (
            gg.aggregability != Aggregability.NONE
            and not gg.reaggregate_dimension_aliases
            and all(
                comp.rule.type in (Aggregability.FULL, Aggregability.LIMITED)
                and comp.rule.fixed_grain is None
                for comp in gg.components
            )
        )
        needs_pre_agg = (
            len(grain_groups) > 1
            and bool(gg.components)
            and can_collapse
            and has_extra_grain
        )
        # Retained extra grain can cause fanout even if this input cannot use
        # a wrapper (for example, a mixed global fixed-grain/DISTINCT input).
        # Semi-additive joins retain their existing dedicated validation below.
        if (
            skip_pre_agg
            and len(grain_groups) > 1
            and has_extra_grain
            and not gg.reaggregate_dimension_aliases
        ):
            # This input's extra grain can repeat OTHER inputs, not itself.
            # Its own SUM is safe if every other input is unique at join grain.
            if duplication_sensitive_groups - {group_index}:
                raise DJInvalidInputException(
                    "SQL window metrics with cross-fact fanout at a finer grain "
                    "are not supported: an input must collapse private keys before "
                    "the join, but the window stage can still require those keys. "
                    "Query the window metric separately.",
                )
            needs_pre_agg = False
        if needs_pre_agg:
            wrapper_cte, wrapper_alias = _build_pre_agg_wrapper_cte(
                alias,
                gg,
                dimension_aliases,
                decomposed_metrics,
            )
            all_cte_asts.append(wrapper_cte)
            gg.is_pre_aggregated = True
            cte_aliases.append(wrapper_alias)
        else:
            cte_aliases.append(alias)

    return all_cte_asts, cte_aliases


def _validate_base_group_join_safety(
    grain_groups: list[GrainGroupSQL],
) -> None:
    """
    Fail closed for final joins that can duplicate non-idempotent aggregates.

    Native-grain groups retain raw rows and cannot be joined to independent
    aggregates before they are reduced. Semi-additive groups retain the protected
    dimension as private grain, so a
    final join by only the requested output dimensions can fan out other CTEs.
    Groups containing only LIMITED components that were pre-aggregated to one
    row per output dimension use MAX passthrough and are safe. A mixed wrapper
    can still contain additive merges that this join would multiply.
    Reaggregate groups are idempotent under duplicate protected-dimension rows
    for their collapse.
    Other separate groups must be rejected unless they were merged into the
    protected grain earlier.
    """
    if len({group.filters for group in grain_groups}) > 1 and any(
        group.aggregability == Aggregability.NONE
        or (
            group.aggregability == Aggregability.LIMITED and not group.is_pre_aggregated
        )
        for group in grain_groups
    ):
        raise DJInvalidInputException(
            "Metrics that retain raw grain cannot be joined across independent "
            "filter scopes without risking duplicated aggregates. Query these metrics separately.",
        )
    if len(grain_groups) <= 1 or not any(
        gg.reaggregate_dimension_aliases for gg in grain_groups
    ):
        return

    unsafe_groups = [
        gg.parent_name
        for gg in grain_groups
        if not gg.reaggregate_dimension_aliases
        and not (
            gg.aggregability == Aggregability.LIMITED
            and gg.is_pre_aggregated
            and all(
                gg.component_aggregabilities.get(comp.name, comp.rule.type)
                == Aggregability.LIMITED
                for comp in gg.components
            )
        )
    ]
    if not unsafe_groups:
        return

    raise DJInvalidInputException(
        "Semi-additive live SQL with multiple base grain groups is not "
        "supported when another group can be fanned out before final "
        f"aggregation. Unsafe parents: {sorted(set(unsafe_groups))}.",
    )


def get_dimension_types(
    grain_groups: list[GrainGroupSQL],
) -> dict[str, str]:
    """
    Extract dimension types from grain group columns.

    Returns mapping of semantic_name -> type.
    """
    dim_types: dict[str, str] = {}
    for gg in grain_groups:
        for col in gg.columns:
            if col.semantic_type == "dimension" and col.semantic_name not in dim_types:
                dim_types[col.semantic_name] = col.type
    return dim_types


def parse_dimension_refs(
    ctx: BuildContext,
    dimensions: list[str],
) -> list[tuple[str, str]]:
    """
    Parse dimension references and register aliases.

    Returns list of (original_dim_ref, col_alias) tuples.
    """
    dim_info: list[tuple[str, str]] = []
    for dim in dimensions:
        # Generate a consistent alias for this dimension
        # Using register() ensures we get a proper alias (with role suffix if applicable)
        col_name = ctx.alias_registry.register(dim)
        dim_info.append((dim, col_name))
    return dim_info


def build_dimension_alias_map(
    dim_info: list[tuple[str, str]],
) -> dict[str, str]:
    """
    Build mapping from dimension refs to column aliases.

    Maps both the full reference (with role) and the base reference (without role)
    to the alias. For example:
    - "v3.date.month[order]" -> "month_order"
    - "v3.date.month" -> "month_order" (if not already mapped)
    """
    dimension_aliases: dict[str, str] = {}
    for original_dim_ref, col_alias in dim_info:
        dimension_aliases[original_dim_ref] = col_alias
        # Also map the base dimension (without role) if different
        if "[" in original_dim_ref:
            base_ref = original_dim_ref.split("[")[0]
            # Only add base ref if not already mapped (first role wins)
            if base_ref not in dimension_aliases:  # pragma: no branch
                dimension_aliases[base_ref] = col_alias
    return dimension_aliases


def qualify_dimension_refs(
    dimension_aliases: dict[str, str],
    cte_alias: str,
) -> dict[str, tuple[str, str]]:
    """
    Convert dimension aliases to CTE-qualified refs.

    Args:
        dimension_aliases: Mapping from dimension refs to column aliases
        cte_alias: The CTE alias to qualify with

    Returns:
        Mapping from dimension refs to (cte_alias, column_name) tuples
    """
    return {
        dim_ref: (cte_alias, col_alias)
        for dim_ref, col_alias in dimension_aliases.items()
    }


def build_dimension_projection(
    dim_info: list[tuple[str, str]],
    cte_aliases: list[str],
    dim_types: dict[str, str],
) -> tuple[list[Any], list[ColumnMetadata]]:
    """
    Build COALESCE projection for dimensions across grain groups.

    Returns (projection, columns_metadata) where projection contains
    COALESCE(gg0.dim, gg1.dim, ...) AS dim expressions.
    """
    projection: list[Any] = []
    columns_metadata: list[ColumnMetadata] = []

    for original_dim_ref, dim_col in dim_info:
        # Build column reference(s) for this dimension
        col_refs: list[ast.Expression] = [
            make_column_ref(dim_col, alias) for alias in cte_aliases
        ]

        # Only use COALESCE when there are multiple CTEs (Trino requires >= 2 args)
        if len(col_refs) == 1:
            col_expr = col_refs[0]
        else:
            col_expr = ast.Function(ast.Name("COALESCE"), args=col_refs)

        aliased_col = col_expr.set_alias(ast.Name(dim_col))
        aliased_col.set_as(True)  # Include "AS" in output
        projection.append(aliased_col)

        # Get actual type from grain groups, fall back to string if not found
        col_type = dim_types.get(original_dim_ref, "string")

        columns_metadata.append(
            ColumnMetadata(
                name=dim_col,
                semantic_name=original_dim_ref,  # Preserve original dimension reference
                type=col_type,
                semantic_type="dimension",
            ),
        )

    return projection, columns_metadata


def process_base_metrics(
    grain_groups: list[GrainGroupSQL],
    cte_aliases: list[str],
    decomposed_metrics: dict[str, DecomposedMetricInfo],
    dimension_aliases: dict[str, str],
) -> BaseMetricsResult:
    """
    Process base metrics from grain groups to build expression mappings.

    For each metric in each grain group:
    - Non-decomposable metrics (like MAX_BY): use original expression with CTE refs
    - Decomposable metrics: build aggregation expression from components

    Args:
        grain_groups: List of grain group SQLs
        cte_aliases: CTE aliases corresponding to each grain group
        decomposed_metrics: Decomposed metric info by metric name
        dimension_aliases: Dimension ref -> column alias mapping

    Returns:
        BaseMetricsResult with all_metrics, metric_exprs, and component_refs
    """
    component_refs: dict[str, ColumnRef] = {}
    metric_exprs: dict[str, MetricExprInfo] = {}
    precollapsed_reaggregate_metrics: set[str] = set()

    # Collect all metrics in grain groups
    all_metrics: set[str] = set()
    for gg in grain_groups:
        all_metrics.update(gg.metrics)

    # Process base metrics from each grain group
    for i, gg in enumerate(grain_groups):
        alias = cte_aliases[i]
        for metric_name in gg.metrics:
            decomposed = decomposed_metrics.get(metric_name)
            short_name = get_short_name(metric_name)

            if not decomposed:  # pragma: no cover
                # No decomposition info at all - skip this metric
                continue

            if not decomposed.components:
                # Non-decomposable metric (like MAX_BY) - use original expression
                # with column references rewritten to point to grain group CTE
                expr_ast = bind_metric_inputs(decomposed.combiner_ast, gg, alias)

                metric_exprs[metric_name] = MetricExprInfo(
                    expr_ast=expr_ast,
                    short_name=short_name,
                    cte_alias=alias,
                )
                continue

            # Build expression using unified function (handles merged + non-merged)
            expr_ast, comp_mappings = build_base_metric_expression(
                decomposed,
                alias,
                gg,
            )
            if any(
                comp.rule.reaggregate and comp.name in gg.reaggregate_dimension_aliases
                for comp in decomposed.components
            ):
                precollapsed_reaggregate_metrics.add(metric_name)
            # Convert component mappings to ColumnRef objects
            for comp_name, (cte_alias, col_name) in comp_mappings.items():
                component_refs[comp_name] = ColumnRef(
                    cte_alias=cte_alias,
                    column_name=col_name,
                )

            # Qualify dimension refs with this grain group's CTE alias.
            qualified_dim_refs = qualify_dimension_refs(
                {**dimension_aliases, **gg.fixed_grain_partition_aliases},
                alias,
            )
            replace_dimension_refs_in_ast(expr_ast, qualified_dim_refs)
            metric_exprs[metric_name] = MetricExprInfo(
                expr_ast=expr_ast,
                short_name=short_name,
                cte_alias=alias,
            )

    return BaseMetricsResult(
        all_metrics=all_metrics,
        metric_exprs=metric_exprs,
        component_refs=component_refs,
        precollapsed_reaggregate_metrics=precollapsed_reaggregate_metrics,
    )


def resolve_metric_expressions(
    ctx: BuildContext,
    metric_names: Iterable[str],
    available_exprs: dict[str, MetricExprInfo],
) -> dict[str, ast.Expression]:
    """Resolve formulas against the values available at one SQL stage.

    Planned expressions are authoritative leaves, including for the requested
    metrics themselves. Missing derived metrics expand through their original
    definitions; missing base metrics are errors, since rebuilding them from
    source columns would discard the planner's aggregation and grain choices.
    Returned trees are independent of the supplied expressions and each other.
    """
    expressions = {name: info.expr_ast for name, info in available_exprs.items()}
    resolving: set[str] = set()

    def resolve(name: str) -> ast.Expression:
        if name in expressions:
            return deepcopy(expressions[name])
        if name in resolving or not _metric_parent_refs(ctx, name):
            raise DJInvalidInputException(
                f"Cannot resolve metric '{name}' at this SQL stage",
            )
        resolving.add(name)
        query = ctx.get_parsed_query(name)
        expr = cast(ast.Expression, deepcopy(query.select.projection[0]))
        if isinstance(expr, ast.Alias):
            expr = cast(ast.Expression, expr.child)
        for col in list(expr.find_all(ast.Column)):
            full_name = get_column_full_name(col)
            node = ctx.nodes.get(full_name)
            if node and node.type == NodeType.METRIC:
                replacement = parenthesize_if_needed(resolve(full_name), col)
                if col is expr:
                    expr = replacement
                else:
                    col.swap(replacement)
        resolving.remove(name)
        expressions[name] = expr
        return deepcopy(expr)

    return {name: resolve(name) for name in metric_names}


def build_base_metrics_cte(
    dim_info: list[tuple[str, str]],
    cte_aliases: list[str],
    metric_exprs: dict[str, ast.Expression],
) -> ast.Query:
    """
    Build an intermediate CTE that pre-computes all base metrics.

    This CTE is used when there are window function metrics that need to
    reference base metric values as columns.

    The CTE structure:
        SELECT dim1, dim2, ..., metric1 AS metric1, metric2 AS metric2, ...
        FROM gg0 FULL OUTER JOIN gg1 ON ...
        GROUP BY dim1, dim2, ...

    Args:
        dim_info: List of (original_dim_ref, col_alias) tuples
        cte_aliases: CTE aliases for grain groups
        metric_exprs: Base and derived expressions to compute in this stage

    Returns:
        AST Query for the base_metrics CTE
    """
    base_metrics_projection: list[Any] = []

    # Add dimension columns (COALESCE only when multiple CTEs for Trino compatibility)
    for _, dim_col in dim_info:
        col_refs: list[ast.Expression] = [
            make_column_ref(dim_col, alias) for alias in cte_aliases
        ]
        # Only use COALESCE when there are multiple CTEs (Trino requires >= 2 args)
        if len(col_refs) == 1:
            col_expr = col_refs[0]
        else:
            col_expr = ast.Function(ast.Name("COALESCE"), args=col_refs)
        aliased = col_expr.set_alias(ast.Name(dim_col))
        aliased.set_as(True)
        base_metrics_projection.append(aliased)

    for name, expr in metric_exprs.items():
        aliased_expr = deepcopy(expr).set_alias(ast.Name(get_short_name(name)))
        aliased_expr.set_as(True)
        base_metrics_projection.append(aliased_expr)

    # Build FROM clause with FULL OUTER JOINs
    dim_cols = [dim_col for _, dim_col in dim_info]
    table_refs = {name: ast.Table(ast.Name(name)) for name in cte_aliases}
    base_metrics_from = build_join_from_clause(cte_aliases, table_refs, dim_cols)

    # Build GROUP BY on dimensions
    # Use positional references (1, 2, 3, ...) when there are multiple CTEs joined
    # This is necessary for FULL OUTER JOIN where one-sided refs may be NULL
    group_by: list[ast.Expression] = []
    if len(cte_aliases) > 1:
        # Use positional references for cross-fact JOINs
        for pos in range(1, len(dim_info) + 1):
            group_by.append(ast.Number(pos))
    else:
        # Single CTE - can use qualified column refs
        for _, dim_col in dim_info:
            group_by.append(make_column_ref(dim_col, cte_aliases[0]))

    return ast.Query(
        select=ast.Select(
            projection=base_metrics_projection,
            from_=base_metrics_from,
            group_by=group_by if group_by else [],
        ),
    )


def rebuild_projection_for_window_metrics(
    dim_info: list[tuple[str, str]],
    dim_types: dict[str, str],
    window_metrics_cte_alias: str,
) -> tuple[list[Any], list[ColumnMetadata]]:
    """
    Rebuild dimension projection to reference base_metrics CTE directly.

    When using a base_metrics CTE for window functions, the final SELECT
    should reference columns from that CTE instead of COALESCE across
    grain group CTEs.

    Args:
        dim_info: List of (original_dim_ref, col_alias) tuples
        dim_types: Dimension types from grain groups
        window_metrics_cte_alias: Alias of the base_metrics CTE

    Returns:
        Tuple of (projection, columns_metadata)
    """
    projection: list[Any] = []
    columns_metadata: list[ColumnMetadata] = []

    for original_dim_ref, dim_col in dim_info:
        col_ref = make_column_ref(dim_col, window_metrics_cte_alias)
        aliased = col_ref.set_alias(ast.Name(dim_col))
        aliased.set_as(True)
        projection.append(aliased)

        col_type = dim_types.get(original_dim_ref, "string")
        columns_metadata.append(
            ColumnMetadata(
                name=dim_col,
                semantic_name=original_dim_ref,
                type=col_type,
                semantic_type="dimension",
            ),
        )

    return projection, columns_metadata


# def build_from_clause(
#     dim_col_aliases: list[str],
#     cte_aliases: list[str],
#     window_metrics_cte_alias: Optional[str],
#     grain_groups: list[GrainGroupSQL],
# ) -> tuple[ast.From, list[ast.Expression]]:
#     """
#     Build FROM clause and GROUP BY for the final SELECT.

#     For window function metrics, references base_metrics CTE directly without GROUP BY.
#     For standard metrics, builds FULL OUTER JOINs between grain group CTEs with GROUP BY.

#     Args:
#         dim_col_aliases: List of dimension column aliases for joins
#         cte_aliases: List of grain group CTE aliases
#         window_metrics_cte_alias: Alias of base_metrics CTE (None if no window metrics)
#         grain_groups: Grain groups (for validation error message)

#     Returns:
#         Tuple of (from_clause, group_by)

#     Raises:
#         DJInvalidInputException: If cross-fact metrics have no shared dimensions
#     """
#     # Validate: cross-fact metrics require at least one shared dimension to join on
#     # Without shared dimensions, the join would be a CROSS JOIN which produces
#     # semantically meaningless results (dividing unrelated populations)
#     if (
#         len(cte_aliases) > 1 and not dim_col_aliases
#     ):  # pragma: no cover  # TODO: add coverage
#         parent_names = [gg.parent_name for gg in grain_groups]
#         raise DJInvalidInputException(
#             f"Cross-fact metrics from different parent nodes ({', '.join(parent_names)}) "
#             f"require at least one shared dimension to join on. ",
#         )

#     # For window function metrics, the final SELECT references the base_metrics CTE
#     # (which has pre-computed base metrics) without GROUP BY
#     if window_metrics_cte_alias:
#         from_clause = ast.From(
#             relations=[
#                 ast.Relation(
#                     primary=ast.Table(ast.Name(window_metrics_cte_alias)),
#                 ),
#             ],
#         )
#         # No GROUP BY for window function queries - they need all rows
#         return from_clause, []

#     # Build FROM clause with FULL OUTER JOINs between grain group CTEs
#     table_refs = {name: ast.Table(ast.Name(name)) for name in cte_aliases}
#     from_clause = build_join_from_clause(cte_aliases, table_refs, dim_col_aliases)

#     # Add GROUP BY on requested dimensions
#     # Metrics SQL re-aggregates components to produce final metric values:
#     # - If CTE is at requested grain: re-aggregation is a no-op (SUM of one = that one)
#     # - If CTE is at finer grain: re-aggregation does actual work
#     group_by: list[ast.Expression] = []
#     if dim_col_aliases:  # pragma: no branch
#         group_by.extend(
#             [make_column_ref(dim_col, cte_aliases[0]) for dim_col in dim_col_aliases],
#         )

#     return from_clause, group_by


def build_metric_projection(
    ctx: BuildContext,
    metric_expr_asts: dict[str, MetricExprInfo],
) -> tuple[list[Any], list[ColumnMetadata]]:
    """
    Build metric projection items in requested order.

    Args:
        ctx: Build context with metrics list and nodes
        metric_expr_asts: Dict of metric name -> MetricExprInfo

    Returns:
        Tuple of (projection_items, columns_metadata) for metrics
    """
    projection_items: list[Any] = []
    columns_metadata: list[ColumnMetadata] = []

    for metric_name in ctx.metrics:
        if metric_name not in metric_expr_asts:  # pragma: no cover
            continue

        info = metric_expr_asts[metric_name]
        aliased_expr = deepcopy(info.expr_ast).set_alias(ast.Name(info.short_name))  # type: ignore
        aliased_expr.set_as(True)
        projection_items.append(aliased_expr)

        # Get metric output type (metrics have exactly one output column)
        metric_node = ctx.nodes[metric_name]
        metric_type = str(metric_node.current.columns[0].type)
        columns_metadata.append(
            ColumnMetadata(
                name=info.short_name,
                semantic_name=metric_name,
                type=metric_type,
                semantic_type="metric",
            ),
        )

    return projection_items, columns_metadata


def process_derived_metrics(
    ctx: BuildContext,
    decomposed_metrics: dict[str, DecomposedMetricInfo],
    available_exprs: dict[str, MetricExprInfo],
    dimension_refs: dict[str, tuple[str, str]],
    partition_columns: list[str],
    window_cte_alias: str | None,
    alias_to_dimension_node: dict[str, str] | None = None,
) -> dict[str, MetricExprInfo]:
    """Build requested formulas using one resolver for every SQL stage."""
    metric_names = [name for name in ctx.metrics if name not in available_exprs]
    for metric_name in metric_names:
        # Check if this derived metric references any NONE-aggregability parent metrics.
        # NONE-aggregability metrics (e.g. MAX_BY) cannot be safely combined into
        # derived metrics — their raw-grain expressions reference columns that are
        # not in scope at the derived metric's aggregation level.
        parent_names = ctx.parent_map.get(metric_name, [])
        none_parents = [
            p
            for p in parent_names
            if ctx.nodes.get(p)
            and ctx.nodes.get(p).type == NodeType.METRIC  # type: ignore
            and decomposed_metrics.get(p)
            and decomposed_metrics[p].aggregability == Aggregability.NONE
        ]
        if none_parents:
            raise DJInvalidInputException(
                f"Cannot compute derived metric '{metric_name}' because it references "
                f"non-decomposable metric(s) with Aggregability.NONE: "
                f"{none_parents}. "
                f"Non-decomposable metrics (e.g. MAX_BY) cannot be combined into "
                f"derived metrics — their expressions require raw-grain access that "
                f"is not available at the derived metric's aggregation level.",
            )

    expressions = resolve_metric_expressions(ctx, metric_names, available_exprs)
    for expr in expressions.values():
        # SQL-stage transformations are separate from dependency resolution.
        wrap_divisions_in_nullif(expr)
        replace_dimension_refs_in_ast(expr, dimension_refs)
        inject_partition_by_into_windows(
            expr,
            partition_columns,
            alias_to_dimension_node,
            partition_cte_alias=window_cte_alias,
        )
    cte_alias = window_cte_alias or next(
        (info.cte_alias for info in available_exprs.values()),
        "",
    )
    return {
        name: MetricExprInfo(
            expr_ast=expr,
            short_name=get_short_name(name),
            cte_alias=cte_alias,
        )
        for name, expr in expressions.items()
    }


# def strip_role_suffix(ref: str) -> str:
#     """
#     Strip role suffix like [order], [filter] from a dimension reference.

#     For example:
#         "v3.date.week[order]" -> "v3.date.week"
#         "v3.date.month" -> "v3.date.month"

#     Role suffixes are DJ-specific syntax, not part of actual column names.
#     """
#     if "[" in ref:  # pragma: no cover
#         return ref.split("[")[0]
#     return ref


@dataclass
class GrainLevelInfo:
    """Information about a grain level for window function processing."""

    dimension_node: str  # The dimension node (e.g., "common.dimensions.time.date")
    order_by_alias: str  # The ORDER BY column alias (e.g., "week_code")
    order_by_ref: (
        str  # Full dimension ref (e.g., "common.dimensions.time.date.week_code")
    )
    cte_alias: str  # The CTE alias (e.g., "weekly_metrics")
    group_by_dims: list[str]  # Dimensions to GROUP BY at this grain
    join_dims: list[str]  # Dimensions to JOIN on back to base_metrics
    window_metrics: set[str]  # Window metrics that use this grain


def build_window_agg_cte_from_grain_group(
    window_grain_group: GrainGroupSQL,
    base_grain_group: GrainGroupSQL,
    source_cte_alias: str,
    ctx: BuildContext,
    decomposed_metrics: dict[str, DecomposedMetricInfo],
) -> ast.Query:
    """
    Build an aggregation CTE that computes base metrics from a grain group.

    This reaggregates from a base grain group (e.g., daily) to the coarser
    window metric grain (e.g., weekly). Handles both:
    - Base metrics: applies combiner expression with component references
    - Derived metrics: expands metric references to underlying component expressions

    Args:
        window_grain_group: A grain group marked as is_window_grain_group=True
        base_grain_group: The base grain group (source of component columns)
        source_cte_alias: Alias of the base grain group CTE to SELECT from
        ctx: Build context
        decomposed_metrics: Decomposed metric info

    Returns:
        AST Query that aggregates components into metrics
    """
    projection: list[Any] = []
    group_by: list[ast.Expression] = []

    # Collect dimension columns from the grain group (these are GROUP BY columns)
    dim_columns: list[str] = []
    for col in window_grain_group.columns:
        if col.semantic_type == "dimension":
            dim_columns.append(col.name)
            col_ref = make_column_ref(col.name, source_cte_alias)
            aliased = col_ref.set_alias(ast.Name(col.name))
            aliased.set_as(True)
            projection.append(aliased)
            group_by.append(make_column_ref(col.name, source_cte_alias))

    # Find the base metrics that the window metrics reference
    base_metrics_needed: set[str] = set()
    for window_metric_name in window_grain_group.window_metrics_served:
        base_metrics_needed.update(_metric_parent_refs(ctx, window_metric_name))

    def is_derived_metric(metric_name: str) -> bool:
        """Check if a metric is derived (has metric parents, no direct components)."""
        decomposed = decomposed_metrics.get(metric_name)
        if not decomposed or not isinstance(decomposed, DecomposedMetricInfo):
            return False  # pragma: no cover
        # Derived metrics have parent metrics but no direct components in grain groups
        parent_metrics = _metric_parent_refs(ctx, metric_name)
        has_metric_parents = bool(parent_metrics)
        return has_metric_parents and not decomposed.components

    def get_metric_aggregation_expr(
        metric_name: str,
        visited: set[str],
    ) -> ast.Expression | None:
        """
        Build aggregation expression for a metric that can be computed from
        component columns in the source CTE.

        For base metrics: returns combiner expression with component refs replaced
        For derived metrics: recursively expands metric references
        """
        if metric_name in visited:
            return None  # pragma: no cover
        visited.add(metric_name)

        decomposed = decomposed_metrics.get(metric_name)
        if not decomposed:
            return None  # pragma: no cover

        combiner_ast = deepcopy(decomposed.combiner_ast)
        if isinstance(combiner_ast, ast.Alias):
            combiner_ast = combiner_ast.child  # pragma: no cover

        if is_derived_metric(metric_name):  # pragma: no cover
            # Derived metric: need to expand metric references
            # Find column nodes that reference other metrics
            for col_node in list(combiner_ast.find_all(ast.Column)):
                col_name = (
                    col_node.identifier() if hasattr(col_node, "identifier") else ""
                )
                # Check if this column references a metric
                short_col_name = col_name.split(".")[-1] if col_name else ""

                # Try to find matching metric
                parent_metric_name = None
                for parent_name in _metric_parent_refs(ctx, metric_name):
                    parent_short = get_short_name(parent_name)
                    if parent_short == short_col_name or col_name.endswith(parent_name):
                        parent_metric_name = parent_name
                        break

                if parent_metric_name:
                    # Replace with parent metric's aggregation expression
                    parent_expr = get_metric_aggregation_expr(
                        parent_metric_name,
                        visited.copy(),
                    )
                    if parent_expr:
                        # Swap the column node with the parent's expression
                        col_node.swap(parenthesize_if_needed(parent_expr, col_node))
        else:
            combiner_ast, _ = build_base_metric_expression(
                decomposed,
                source_cte_alias,
                base_grain_group,
            )

        return combiner_ast

    # Build aggregation expressions for each base metric
    for base_metric_name in sorted(base_metrics_needed):
        decomposed = decomposed_metrics.get(base_metric_name)
        if not decomposed:
            continue  # pragma: no cover

        # Get aggregation expression (handles both base and derived metrics)
        combiner_ast = get_metric_aggregation_expr(base_metric_name, set())
        if combiner_ast is None:
            continue  # pragma: no cover

        short_name = get_short_name(base_metric_name)
        metric_alias = ast.Alias(child=combiner_ast, alias=ast.Name(short_name))
        metric_alias.set_as(True)
        projection.append(metric_alias)

    # Build FROM clause
    from_clause = ast.From(
        relations=[
            ast.Relation(primary=ast.Table(ast.Name(source_cte_alias))),
        ],
    )

    return ast.Query(
        select=ast.Select(
            projection=projection,
            from_=from_clause,
            group_by=group_by if group_by else [],
        ),
    )


def build_window_agg_cte_from_base_metrics(
    window_grain_group: GrainGroupSQL,
    base_metrics_cte_alias: str,
    ctx: BuildContext,
    source_dimension_aliases: dict[str, str],
    precollapsed_reaggregate_metrics: set[str],
    decomposed_metrics: dict[str, DecomposedMetricInfo],
) -> ast.Query:
    """
    Build an aggregation CTE from the base_metrics CTE for cross-fact window metrics.

    For cross-fact window metrics (metrics that reference base metrics from multiple
    parent facts), we need to reaggregate from base_metrics (which already has the
    FULL OUTER JOIN done) rather than from individual grain group CTEs.

    The key difference from build_window_agg_cte_from_grain_group:
    - Source is base_metrics CTE, not a specific grain group CTE
    - Metrics are referenced by their column names (e.g., total_thumb_ups),
      not by component aliases
    - Dimension columns come from base_metrics directly

    Args:
        window_grain_group: Window grain group with metadata (dimensions, metrics served)
        base_metrics_cte_alias: Alias of the base_metrics CTE (typically "base_metrics")
        ctx: Build context
        source_dimension_aliases: Semantic dimension refs mapped to the column
            aliases actually projected by the base_metrics CTE
        precollapsed_reaggregate_metrics: Semi-additive metrics whose protected
            dimension was removed by an earlier collapse
        decomposed_metrics: Decomposed metric info

    Returns:
        AST Query that reaggregates from base_metrics to the window grain
    """
    projection: list[Any] = []
    group_by: list[ast.Expression] = []

    # Collect dimension columns from the grain group (these are GROUP BY columns)
    # Use base_metrics as the source
    for col in window_grain_group.columns:
        if col.semantic_type == "dimension":  # pragma: no branch
            col_ref = make_column_ref(col.name, base_metrics_cte_alias)
            aliased = col_ref.set_alias(ast.Name(col.name))
            aliased.set_as(True)
            projection.append(aliased)
            group_by.append(make_column_ref(col.name, base_metrics_cte_alias))

    # Find the base metrics that the window metrics reference
    base_metrics_needed: set[str] = set()
    for window_metric_name in window_grain_group.window_metrics_served:
        base_metrics_needed.update(_metric_parent_refs(ctx, window_metric_name))

    window_dimension_aliases = {
        col.name
        for col in window_grain_group.columns
        if col.semantic_type == "dimension"
    }

    def build_base_metric_reaggregation_expr(
        metric_name: str,
        decomposed: DecomposedMetricInfo,
    ) -> ast.Expression:
        """
        Build a reaggregation expression for a base metric from base_metrics.
        """
        short_name = get_short_name(metric_name)
        metric_ref = make_column_ref(short_name, base_metrics_cte_alias)

        if len(decomposed.components) == 1:
            comp = decomposed.components[0]
            if comp.rule.reaggregate:
                protected_dim_alias = _source_dimension_alias(
                    source_dimension_aliases,
                    comp.rule.reaggregate.dimension,
                )
                if (
                    protected_dim_alias
                    and protected_dim_alias not in window_dimension_aliases
                ):
                    return _build_reaggregate_collapse_expression(
                        comp.rule.reaggregate.fn,
                        ctx.dialect,
                        metric_ref,
                        make_column_ref(protected_dim_alias, base_metrics_cte_alias),
                    )
                if (
                    protected_dim_alias is None
                    and metric_name not in precollapsed_reaggregate_metrics
                ):
                    raise DJInvalidInputException(
                        "Unsupported semi-additive metric shape: protected "
                        f"dimension '{comp.rule.reaggregate.dimension}' is not "
                        "projected by the base metrics CTE.",
                    )

        if decomposed.aggregability == Aggregability.LIMITED:
            raise DJInvalidInputException(
                "Unsupported distinct metric reaggregation: metric "
                f"'{metric_name}' cannot be collapsed from the base metrics CTE "
                "because it no longer retains the distinct grain key required "
                "for correct reaggregation.",
            )

        if decomposed.aggregability == Aggregability.NONE:  # pragma: no cover
            # NONE: non-additive (like AVG), need to recompute.
            # For AVG, we need the raw sum and count, but those are in components.
            # For now, just use the column directly (window function will handle it).
            return metric_ref

        # base_metrics exposes metric columns, not raw component/grain columns.
        # Reaggregate leaf metrics from those projected metric values.
        return ast.Function(ast.Name("SUM"), args=[metric_ref])

    def build_metric_reaggregation_expr(
        metric_name: str,
        visited: set[str],
    ) -> ast.Expression | None:
        """
        Build a reaggregation expression for base or derived metrics.
        """
        if metric_name in visited:
            return None  # pragma: no cover
        visited.add(metric_name)

        parent_refs = _metric_parent_refs(ctx, metric_name)
        if not parent_refs:
            decomposed = decomposed_metrics.get(metric_name)
            if not decomposed:
                return None  # pragma: no cover
            return build_base_metric_reaggregation_expr(metric_name, decomposed)

        metric_node = ctx.nodes.get(metric_name)
        if not metric_node:
            return None  # pragma: no cover
        if not metric_node.current or not metric_node.current.query:
            return None  # pragma: no cover
        original_query = ctx.get_parsed_query(metric_name)
        expr_ast = deepcopy(original_query.select.projection[0])
        if isinstance(expr_ast, ast.Alias):
            expr_ast = expr_ast.child  # pragma: no cover

        for col_node in list(expr_ast.find_all(ast.Column)):
            parent_name = get_column_full_name(col_node)
            if not parent_name and hasattr(col_node, "identifier"):
                parent_name = col_node.identifier()
            if not parent_name or parent_name not in parent_refs:
                continue

            parent_expr = build_metric_reaggregation_expr(
                parent_name,
                visited.copy(),
            )
            if parent_expr is not None:
                col_node.swap(parenthesize_if_needed(parent_expr, col_node))

        wrap_divisions_in_nullif(cast(ast.Expression, expr_ast))
        return expr_ast  # type: ignore

    # Build reaggregation expressions for each parent metric.
    for base_metric_name in sorted(base_metrics_needed):
        agg_expr = build_metric_reaggregation_expr(base_metric_name, set())
        if agg_expr is None:
            continue  # pragma: no cover

        short_name = get_short_name(base_metric_name)
        metric_alias = ast.Alias(child=agg_expr, alias=ast.Name(short_name))
        metric_alias.set_as(True)
        projection.append(metric_alias)

    # Build FROM clause - just base_metrics
    from_clause = ast.From(
        relations=[
            ast.Relation(primary=ast.Table(ast.Name(base_metrics_cte_alias))),
        ],
    )

    return ast.Query(
        select=ast.Select(
            projection=projection,
            from_=from_clause,
            group_by=group_by if group_by else [],
        ),
    )


def build_window_cte_from_grain_group(
    window_grain_group: GrainGroupSQL,
    source_cte_alias: str,
    ctx: BuildContext,
    decomposed_metrics: dict[str, DecomposedMetricInfo],
    alias_to_dimension_node: dict[str, str],
) -> ast.Query:
    """
    Build a CTE that applies window functions from a window grain group.

    The source CTE should have aggregated metrics (from build_window_agg_cte_from_grain_group).
    This function creates a CTE that:
    1. SELECTs all dimension columns from the source
    2. Applies window function expressions for each window metric
    3. No GROUP BY (data is already at correct grain)

    Args:
        window_grain_group: A grain group marked as is_window_grain_group=True
        source_cte_alias: Alias of the aggregation CTE to SELECT from
        ctx: Build context
        decomposed_metrics: Decomposed metric info
        alias_to_dimension_node: Mapping for PARTITION BY logic

    Returns:
        AST Query that applies window functions
    """
    projection: list[Any] = []

    # Collect dimension columns from the grain group
    # The source CTE (agg CTE) has the same dimension columns
    dim_columns: list[str] = []
    for col in window_grain_group.columns:
        if col.semantic_type == "dimension":
            dim_columns.append(col.name)
            col_ref = make_column_ref(col.name, source_cte_alias)
            aliased = col_ref.set_alias(ast.Name(col.name))
            aliased.set_as(True)
            projection.append(aliased)

    # Note: We don't pass through base metric columns here since the window
    # expressions will reference them directly. The agg CTE has the aggregated
    # metrics (order_count, total_revenue) which window functions will use.

    # Build partition columns for PARTITION BY injection
    # Exclude the ORDER BY dimension from PARTITION BY
    order_by_dim = window_grain_group.window_order_by_dim
    order_by_alias = None
    if order_by_dim:  # pragma: no branch
        # Extract just the column alias from the full dimension ref
        order_by_alias = get_short_name(order_by_dim.split("[")[0])  # Strip role suffix

    # Get the dimension node for the ORDER BY alias (used for filtering)
    order_by_dim_node = (
        alias_to_dimension_node.get(order_by_alias) if order_by_alias else None
    )
    partition_cols = [
        dim
        for dim in dim_columns
        if dim != order_by_alias
        and alias_to_dimension_node.get(dim) != order_by_dim_node
    ]

    # Apply window function expressions for each window metric
    for window_metric_name in window_grain_group.window_metrics_served:
        decomposed = decomposed_metrics.get(window_metric_name)
        if not decomposed:
            continue  # pragma: no cover

        metric_node = ctx.nodes.get(window_metric_name)
        if not metric_node:
            continue  # pragma: no cover

        # Get the original window expression from the metric definition
        original_query = ctx.get_parsed_query(window_metric_name)
        expr_ast = deepcopy(original_query.select.projection[0])
        if isinstance(expr_ast, ast.Alias):
            expr_ast = expr_ast.child  # pragma: no cover

        # Replace metric references with column refs to the source CTE
        for col_node in expr_ast.find_all(ast.Column):
            col_full_name = (
                col_node.identifier() if hasattr(col_node, "identifier") else ""
            )
            if (
                col_full_name in ctx.nodes
                and ctx.nodes[col_full_name].type == NodeType.METRIC
            ):
                short_name = get_short_name(col_full_name)
                col_node.name = ast.Name(short_name)
                col_node._table = ast.Table(ast.Name(source_cte_alias))

        replace_dimension_refs_in_ast(
            expr_ast,
            {
                col.semantic_name: (source_cte_alias, col.name)
                for col in window_grain_group.columns
                if col.semantic_type == "dimension" and col.semantic_name
            },
        )

        # Inject PARTITION BY
        # Qualify with source CTE alias to avoid ambiguity
        inject_partition_by_into_windows(
            expr_ast,
            partition_cols,
            alias_to_dimension_node,
            partition_cte_alias=source_cte_alias,
        )

        short_name = get_short_name(window_metric_name)
        aliased = expr_ast.set_alias(ast.Name(short_name))  # type: ignore
        aliased.set_as(True)
        projection.append(aliased)

    # Build FROM clause
    from_clause = ast.From(
        relations=[
            ast.Relation(primary=ast.Table(ast.Name(source_cte_alias))),
        ],
    )

    return ast.Query(
        select=ast.Select(
            projection=projection,
            from_=from_clause,
        ),
    )


def build_from_clause_with_grain_joins(
    dim_col_aliases: list[str],
    cte_aliases: list[str],
    window_metrics_cte_alias: str | None,
    grain_groups: list[GrainGroupSQL],
    grain_levels: dict[str, GrainLevelInfo],
) -> tuple[ast.From, list[ast.Expression]]:
    """
    Build FROM clause with JOINs for grain-level window CTEs.

    When window metrics operate at different grains than the requested dimensions,
    we need to JOIN the grain-level window CTEs back to the base_metrics CTE.

    For example, if requesting daily grain with WoW metrics:
    - base_metrics is at daily grain
    - weekly_metrics has the WoW calculations at weekly grain
    - Final SELECT joins them: base_metrics LEFT JOIN weekly_metrics ON (join_dims)

    Args:
        dim_col_aliases: List of dimension column aliases
        cte_aliases: List of grain group CTE aliases
        window_metrics_cte_alias: Alias of base_metrics CTE (or None)
        grain_groups: Grain groups (for validation)
        grain_levels: Grain level info for window metrics

    Returns:
        Tuple of (from_clause, group_by)
    """
    # Validate: cross-fact metrics require shared dimensions
    if (
        len(cte_aliases) > 1
        and not dim_col_aliases
        and len({gg.parent_name for gg in grain_groups}) > 1
    ):
        parent_names = [gg.parent_name for gg in grain_groups]
        raise DJInvalidInputException(
            f"Cross-fact metrics from different parent nodes ({', '.join(parent_names)}) "
            f"require at least one shared dimension to join on. ",
        )

    # If no window metrics, use the standard FROM clause with grain group CTEs
    if not window_metrics_cte_alias:
        # Build FROM clause with FULL OUTER JOINs between grain group CTEs
        table_refs = {name: ast.Table(ast.Name(name)) for name in cte_aliases}
        from_clause = build_join_from_clause(cte_aliases, table_refs, dim_col_aliases)

        # Add GROUP BY on requested dimensions.
        # When there are multiple CTEs joined with FULL OUTER JOIN, the SELECT uses
        # COALESCE(gg0.dim, gg1.dim, ...) — so the GROUP BY must also use COALESCE
        # (or positional references) rather than a one-sided column ref, otherwise
        # engines like BigQuery/Trino reject the query.
        group_by: list[ast.Expression] = []
        if dim_col_aliases:  # pragma: no branch
            if len(cte_aliases) > 1:
                # Use positional references to match the COALESCE expressions in SELECT
                for pos in range(1, len(dim_col_aliases) + 1):
                    group_by.append(ast.Number(pos))
            else:
                group_by.extend(
                    [
                        make_column_ref(dim_col, cte_aliases[0])
                        for dim_col in dim_col_aliases
                    ],
                )
        return from_clause, group_by

    # Build FROM clause starting with base_metrics
    base_table = ast.Table(ast.Name(window_metrics_cte_alias))
    relations: list[ast.Relation] = [ast.Relation(primary=base_table)]

    # Add LEFT JOINs for each grain-level window CTE
    for dim_node, grain_info in grain_levels.items():
        window_cte_table = ast.Table(ast.Name(grain_info.cte_alias))

        # Build JOIN condition on the join dimensions
        join_conditions: list[ast.Expression] = []
        for dim_alias in grain_info.join_dims:
            left_col = make_column_ref(dim_alias, window_metrics_cte_alias)
            right_col = make_column_ref(dim_alias, grain_info.cte_alias)
            condition = ast.BinaryOp(
                left=left_col,
                right=right_col,
                op=ast.BinaryOpKind.Eq,
            )
            join_conditions.append(condition)

        # Combine conditions with AND
        if join_conditions:  # pragma: no branch
            join_condition = join_conditions[0]
            for cond in join_conditions[1:]:
                join_condition = ast.BinaryOp(
                    left=join_condition,
                    right=cond,
                    op=ast.BinaryOpKind.And,
                )

            # Add the JOIN
            join = ast.Join(
                join_type="LEFT OUTER",
                right=window_cte_table,
                criteria=ast.JoinCriteria(on=join_condition),
            )
            relations[0].extensions.append(join)

    from_clause = ast.From(relations=relations)

    # No GROUP BY for window function queries - the data is already at the right grain
    return from_clause, []


def generate_metrics_sql(
    ctx: BuildContext,
    measures_result: GeneratedMeasuresSQL,
    decomposed_metrics: dict[str, DecomposedMetricInfo],
    output_dimension_filters: list[str] | None = None,
) -> GeneratedSQL:
    """
    Generate the final metrics SQL query.

    The takes grain groups (pre-aggregated data at specific grains) and
    combines them with metric combiner expressions to produce final SQL.

    Combines measure ASTs with decomposed metric expressions.
    Returns a GeneratedSQL with the query as an AST.
    """
    grain_groups = measures_result.grain_groups
    dimensions = measures_result.requested_dimensions

    # Split grain groups into base (user-requested grain) vs window (coarser grains)
    # Window grain groups were created by build_window_metric_grain_groups() in measures phase
    base_grain_groups = [gg for gg in grain_groups if not gg.is_window_grain_group]
    window_grain_groups = [gg for gg in grain_groups if gg.is_window_grain_group]

    # Pre-detect whether there will be a base_metrics CTE (any window function metrics).
    # Windows may need private grain in the later base_metrics stage. Reject
    # unsafe cross-fact fanout if collapsing that grain would remove those keys.
    all_base_metrics_precheck: set[str] = {
        m for gg in base_grain_groups for m in gg.metrics
    }
    # Keep fixed-grain validation ahead of any join planning errors.
    # Count base groups only: a window group may be a second view of one fact.
    for metric_name in sorted(all_base_metrics_precheck & decomposed_metrics.keys()):
        validate_fixed_grain_query_shape(
            decomposed_metrics[metric_name],
            len(base_grain_groups),
        )
    window_metrics = {
        name
        for name, metric in decomposed_metrics.items()
        if name not in all_base_metrics_precheck
        and has_window_function(metric.combiner_ast)
    }
    window_metrics.update(measures_result.window_metric_grains)
    for group in window_grain_groups:
        window_metrics.update(group.window_metrics_served)
    # Inspect the original definition: decomposition also inserts OVER for
    # fixed-grain broadcasts, including broadcasts inside derived arithmetic.
    # Those consume wrapped inputs and do not need private DISTINCT keys later.
    sql_window_metrics = {
        name
        for name in window_metrics
        if name not in decomposed_metrics
        or has_window_function(
            parse(decomposed_metrics[name].metric_node.current.query),
        )
    }
    output_dimensions = [d for d in dimensions if d not in ctx.filter_dimensions]
    dim_info = parse_dimension_refs(ctx, output_dimensions)
    all_cte_asts, cte_aliases = collect_and_build_ctes(
        base_grain_groups,
        skip_pre_agg=bool(sql_window_metrics),
        dimension_aliases=[alias for _, alias in dim_info],
        decomposed_metrics=decomposed_metrics,
    )
    _validate_base_group_join_safety(base_grain_groups)

    # Build dimension info and projection
    # Filter out filter-only dimensions (they're needed for WHERE but not output)
    dim_types = get_dimension_types(grain_groups)
    dimension_aliases = build_dimension_alias_map(dim_info)
    # Build mapping from alias to dimension node for window function PARTITION BY logic
    # Use ALL dimensions from grain groups (not just user-requested dim_info) to ensure
    # we correctly group columns like (date_id, week, month) under the same dimension node.
    # This is critical for period-over-period metrics where e.g., WoW ordering by week
    # needs to exclude other columns from v3.date (like month, date_id) from PARTITION BY.
    all_grain_group_dim_info = extract_dim_info_from_grain_groups(grain_groups)
    alias_to_dimension_node = build_alias_to_dimension_node(all_grain_group_dim_info)
    projection, columns_metadata = build_dimension_projection(
        dim_info,
        cte_aliases,
        dim_types,
    )

    # Process base metrics from base grain groups only
    # Window grain groups are handled separately after the base_metrics CTE
    base_metrics_result = process_base_metrics(
        base_grain_groups,
        cte_aliases,
        decomposed_metrics,
        dimension_aliases,
    )

    # Use cleaner names for the result fields
    all_grain_group_metrics = base_metrics_result.all_metrics
    metric_expr_asts = base_metrics_result.metric_exprs

    # Process derived metrics (not base metrics in any grain group)
    # Get unique dimension aliases for PARTITION BY injection
    # Use unique values to avoid duplicates when multiple refs map to same alias
    all_dim_aliases = list(dict.fromkeys(dimension_aliases.values()))

    # Track window metrics and their CTEs
    window_metrics_cte_alias: str | None = None
    base_metrics_query: ast.Query | None = None
    grain_window_ctes: dict[str, str] = {}  # metric_name -> window CTE alias
    grain_levels: dict[str, GrainLevelInfo] = {}  # For FROM clause building

    # If there are ANY window metrics, build the base_metrics CTE
    # (either for joining with window grain groups, or for same-grain window functions)
    if window_metrics:
        window_metrics_cte_alias = CTENameRegistry.for_combined_ctes(
            all_cte_asts,
            measures_result.dialect,
        ).allocate("base_metrics")

        # Walk the dependency graph once. Windows stay above the aggregation
        # boundary; their non-window ancestors are computed in base_metrics.
        visited: set[str] = set()
        all_derived_for_base_metrics: set[str] = set()

        def collect_derived_dependencies(name: str) -> None:
            if name in visited or name in all_grain_group_metrics:
                return
            visited.add(name)
            if name not in window_metrics:
                all_derived_for_base_metrics.add(name)
            for parent in _metric_parent_refs(ctx, name):
                collect_derived_dependencies(parent)

        for name in ctx.metrics:
            collect_derived_dependencies(name)

        all_derived_exprs = resolve_metric_expressions(
            ctx,
            sorted(all_derived_for_base_metrics),
            metric_expr_asts,
        )
        for expr in all_derived_exprs.values():
            wrap_divisions_in_nullif(expr)
        base_expressions = {
            name: info.expr_ast for name, info in sorted(metric_expr_asts.items())
        } | all_derived_exprs

        # Build and add the base_metrics CTE
        base_metrics_query = build_base_metrics_cte(
            dim_info,
            cte_aliases,
            base_expressions,
        )
        base_metrics_query.to_cte(ast.Name(window_metrics_cte_alias), None)
        all_cte_asts.append(base_metrics_query)

        # Crossing the stage boundary turns every computed value into a ref.
        metric_expr_asts = {
            name: MetricExprInfo(
                expr_ast=make_column_ref(
                    get_short_name(name),
                    window_metrics_cte_alias,
                ),
                short_name=get_short_name(name),
                cte_alias=window_metrics_cte_alias,
            )
            for name in base_expressions
        }

        # Rebuild projection for window metrics path
        projection, columns_metadata = rebuild_projection_for_window_metrics(
            dim_info,
            dim_types,
            window_metrics_cte_alias,
        )

        # Process each window grain group from measures phase
        # Window grain groups define the coarser grain for LAG/LEAD metrics (e.g., weekly for WoW)
        # We REAGGREGATE from the base grain group CTE, not from source tables
        # This is more efficient and enables pre-agg matching at the base grain
        window_cte_names = AliasRegistry()
        window_names = CTENameRegistry(all_cte_asts, dialect=measures_result.dialect)
        window_cte_owners: dict[str, str] = {}
        for idx, wgg in enumerate(window_grain_groups):
            # Get the ORDER BY dimension for naming (e.g., "week" from "v3.date.week")
            order_by_dim = wgg.window_order_by_dim or ""
            order_by_col = (
                order_by_dim.rsplit(".", 1)[-1].split("[")[0]
                if order_by_dim
                else f"window_{idx}"
            )
            parent_short_name = get_short_name(wgg.parent_name)

            # Use the is_cross_fact_window flag set during measures phase
            # Cross-fact window groups need base_metrics CTE as source
            is_cross_fact = wgg.is_cross_fact_window

            # Find the base grain group CTE alias for this window grain group
            # For single-fact: use the matching base grain group CTE
            # For cross-fact: use base_metrics CTE
            base_grain_group: GrainGroupSQL | None = None
            if is_cross_fact:
                # Cross-fact: use base_metrics CTE (already has FULL OUTER JOIN)
                source_cte_alias = window_metrics_cte_alias  # pragma: no cover
            else:
                # Single-fact: find the matching base grain group CTE
                source_cte_alias = None
                for i, gg in enumerate(base_grain_groups):
                    if (
                        i in wgg.source_group_indices
                        if wgg.source_group_indices
                        else gg.parent_name == wgg.parent_name
                    ):  # pragma: no branch
                        source_cte_alias = cte_aliases[i]
                        base_grain_group = gg
                        break
                if not source_cte_alias:  # pragma: no cover
                    # Fallback to base_metrics if parent not found
                    source_cte_alias = window_metrics_cte_alias
                    is_cross_fact = True  # Treat as cross-fact for building

            # Step 1: Build aggregation CTE that reaggregates to the coarser window grain
            # The first group on a column keeps the plain name; any other
            # group (another role, or none) gets its own.
            window_cte_key = f"{parent_short_name}_{order_by_col}"
            if (
                window_cte_owners.setdefault(window_cte_key, order_by_dim)
                != order_by_dim
            ):
                order_by_role = order_by_dim.partition("[")[2].rstrip("]")
                window_cte_key += f"[{order_by_role or 'no_role'}]"
            window_cte_alias = window_names.allocate(
                window_cte_names.register(window_cte_key),
                with_wrapper=True,
            )
            agg_cte_alias = f"{window_cte_alias}_agg"
            # source_cte_alias is guaranteed to be set by the branches above
            assert source_cte_alias is not None
            if is_cross_fact:
                # Cross-fact: use base_metrics as source, reference metric columns
                agg_cte = build_window_agg_cte_from_base_metrics(  # pragma: no cover
                    wgg,
                    source_cte_alias,  # base_metrics CTE
                    ctx,
                    dict(dim_info),
                    base_metrics_result.precollapsed_reaggregate_metrics,
                    decomposed_metrics,
                )
            else:
                # Single-fact: use base grain group as source, reference components
                assert base_grain_group is not None  # Guaranteed by loop above
                agg_cte = build_window_agg_cte_from_grain_group(
                    wgg,
                    base_grain_group,
                    source_cte_alias,  # Base grain group CTE
                    ctx,
                    decomposed_metrics,
                )
            agg_cte.to_cte(ast.Name(agg_cte_alias), None)
            all_cte_asts.append(agg_cte)

            # Step 2: Build window CTE that applies LAG/LEAD functions
            # This reads from the agg CTE (which has aggregated metrics at coarser grain)
            window_cte = build_window_cte_from_grain_group(
                wgg,
                agg_cte_alias,  # Source is the agg CTE
                ctx,
                decomposed_metrics,
                alias_to_dimension_node,
            )
            window_cte.to_cte(ast.Name(window_cte_alias), None)
            all_cte_asts.append(window_cte)

            # Track which window metrics come from this CTE
            for metric_name in wgg.window_metrics_served:
                grain_window_ctes[metric_name] = window_cte_alias

            # Extract dimension column names from the window grain group for joining
            wgg_dim_aliases = [
                col.name for col in wgg.columns if col.semantic_type == "dimension"
            ]

            # Create GrainLevelInfo for FROM clause building
            grain_levels[f"window_{idx}"] = GrainLevelInfo(
                dimension_node=order_by_dim,
                order_by_alias=order_by_col,
                order_by_ref=order_by_dim,
                cte_alias=window_cte_alias,
                group_by_dims=wgg_dim_aliases,
                join_dims=wgg_dim_aliases,  # Join on all dimensions in the grain group
                window_metrics=set(wgg.window_metrics_served),
            )

    # Coarser windows are already computed at their own grain. They are
    # ordinary leaves for formulas built at the requested grain.
    for metric_name, cte_alias in grain_window_ctes.items():
        short_name = get_short_name(metric_name)
        metric_expr_asts[metric_name] = MetricExprInfo(
            expr_ast=make_column_ref(short_name, cte_alias),
            short_name=short_name,
            cte_alias=cte_alias,
        )

    metric_expr_asts.update(
        process_derived_metrics(
            ctx,
            decomposed_metrics,
            metric_expr_asts,
            qualify_dimension_refs(
                dimension_aliases,
                window_metrics_cte_alias or cte_aliases[0],
            ),
            all_dim_aliases,
            window_metrics_cte_alias,
            alias_to_dimension_node,
        ),
    )

    # Keep the dimension expressions before appending metric projections. Final
    # predicates must see the same dimension values as the result, including
    # values supplied only by a later side of a FULL OUTER JOIN.
    output_dimension_exprs = {
        col.alias.name: col.child
        for col in projection
        if isinstance(col, ast.Alias) and col.alias is not None
    }

    # Build metric projection in requested order
    metric_projection, metric_columns = build_metric_projection(ctx, metric_expr_asts)
    projection.extend(metric_projection)
    columns_metadata.extend(metric_columns)

    # Build FROM clause and GROUP BY
    dim_col_aliases = [col_alias for _, col_alias in dim_info]
    from_clause, group_by = build_from_clause_with_grain_joins(
        dim_col_aliases,
        cte_aliases,
        window_metrics_cte_alias,
        base_grain_groups,  # Only base grain groups, window handled via grain_levels
        grain_levels,
    )

    # Use pre-classified filters from BuildContext
    # Filters were classified early in setup_build_context() to ensure grain groups
    # only use dimension filters (not metric filters)
    dimension_filters_raw = (
        ctx.dimension_filters
        if output_dimension_filters is None
        else output_dimension_filters
    )
    metric_filters_raw = ctx.metric_filters

    # Build WHERE clause from dimension filters
    # Skip filters that reference filter-only dimensions (not available in final SELECT)
    where_clause: ast.Expression | None = None
    if dimension_filters_raw:
        # Use base_metrics CTE for window function queries, otherwise first grain group CTE
        filter_cte = (
            window_metrics_cte_alias if window_metrics_cte_alias else cte_aliases[0]
        )

        # Filter out filters that reference filter-only dimensions
        # Those filters are already applied in the grain group CTEs
        applicable_dimension_filters = [
            f
            for f in dimension_filters_raw
            if not references_filter_only_dimension(
                parse_filter(f),
                ctx.filter_dimensions,
            )
        ]

        if applicable_dimension_filters:
            where_clause = parse_and_resolve_filters(
                applicable_dimension_filters,
                dimension_aliases,
                cte_alias=filter_cte,
                nodes=ctx.nodes,
            )
            # base_metrics already exposes coalesced dimensions to the window stage.
            if where_clause is not None and not window_metrics_cte_alias:
                for col in list(where_clause.find_all(ast.Column)):
                    if col.name.name in output_dimension_exprs:
                        replacement = deepcopy(output_dimension_exprs[col.name.name])
                        if col is where_clause:
                            where_clause = replacement
                        else:
                            where_clause.replace(
                                from_=col,
                                to=replacement,
                                copy=False,
                            )

    # Metric predicates run after their values are computed: HAVING in the
    # aggregation stage, or WHERE over output columns after the window stage.
    # Note: typo'd column refs in metric filters are caught upstream by
    # ``add_dimensions_from_filters`` + ``resolve_dimensions`` — by the time
    # we reach this block, every Column is either a known metric (replaced
    # below) or a known dimension (passes through to engine-side resolution).
    metric_filter: ast.Expression | None = None
    filtered_cte_alias = (
        CTENameRegistry.for_combined_ctes(
            all_cte_asts,
            measures_result.dialect,
        ).allocate("__metric_filtered")
        if window_metrics_cte_alias and metric_filters_raw
        else "__metric_filtered"
    )
    if metric_filters_raw:
        parsed_metric_filters = []
        for f in metric_filters_raw:
            filter_ast = parse_filter(f)

            # Bind to expressions within an aggregation SELECT, or to the
            # projected values when filtering across a SELECT boundary.
            for col in filter_ast.find_all(ast.Column):
                full_name = get_column_full_name(col)
                if full_name and full_name in metric_expr_asts:  # pragma: no branch
                    info = metric_expr_asts[full_name]
                    metric_expr = (
                        make_column_ref(info.short_name, filtered_cte_alias)
                        if window_metrics_cte_alias
                        else deepcopy(info.expr_ast)
                    )
                    filter_ast.replace(
                        from_=col,
                        to=parenthesize_if_needed(metric_expr, col),
                        copy=False,
                    )

            parsed_metric_filters.append(filter_ast)

        if parsed_metric_filters:  # pragma: no branch
            metric_filter = combine_filters(parsed_metric_filters)

    # Build the final SELECT
    select_ast = ast.Select(
        projection=projection,
        from_=from_clause,
        where=where_clause,
        group_by=group_by,
        having=metric_filter if not window_metrics_cte_alias else None,
    )

    if window_metrics_cte_alias and metric_filter is not None:
        # This stage reads aggregated values and computes windows. Filter
        # its output columns in the next SELECT, never the window's input rows.
        filtered_cte = ast.Query(select=select_ast)
        filtered_cte.to_cte(ast.Name(filtered_cte_alias), None)
        all_cte_asts.append(filtered_cte)
        select_ast = ast.Select(
            projection=[
                make_column_ref(column.name, filtered_cte_alias)
                for column in columns_metadata
            ],
            from_=ast.From(
                relations=[
                    ast.Relation(primary=ast.Table(ast.Name(filtered_cte_alias))),
                ],
            ),
            where=metric_filter,
        )

    # Build the final Query with all CTEs
    final_query = ast.Query(select=select_ast, ctes=all_cte_asts)

    # Aggregate scan estimates from all grain groups
    scan_estimate = None
    grain_groups_with_scans = [
        gg for gg in measures_result.grain_groups if gg.scan_estimate is not None
    ]
    if grain_groups_with_scans:
        from datajunction_server.models.sql import ScanEstimate, SourceScanInfo

        # Aggregate by source name to avoid double-counting if same source appears in multiple grain groups
        sources_by_name: dict[str, SourceScanInfo] = {}
        for gg in grain_groups_with_scans:
            if gg.scan_estimate:  # pragma: no branch
                for source in gg.scan_estimate.sources:
                    if source.source_name not in sources_by_name:
                        sources_by_name[source.source_name] = source

        # Sum total_bytes, skipping sources with None (no size data)
        total_bytes = sum(
            s.total_bytes for s in sources_by_name.values() if s.total_bytes is not None
        )
        # Set to None if no sources have size data
        total_bytes_result = total_bytes if total_bytes > 0 else None

        scan_estimate = ScanEstimate(
            total_bytes=total_bytes_result,
            sources=list(sources_by_name.values()),
        )

    return GeneratedSQL(
        query=final_query,
        columns=columns_metadata,
        dialect=measures_result.dialect,
        scan_estimate=scan_estimate,
        window_base_metrics_cte=base_metrics_query,
    )
