"""Combine metric branches whose default filters select different input rows."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.construction.build_v3.filter_requirements import (
    CheckedFilters,
    MetricFilterScope,
)
from datajunction_server.construction.build_v3.types import (
    BuildContext,
    GeneratedMeasuresSQL,
    GeneratedSQL,
    GrainGroupSQL,
)
from datajunction_server.models.decompose import Aggregability
from datajunction_server.models.dialect import Dialect

if TYPE_CHECKING:
    from datajunction_server.construction.build_v3.group_others import GroupOthers


async def build_scoped_metrics_sql(
    session: AsyncSession,
    metrics: list[str],
    dimensions: list[str],
    checked: CheckedFilters,
    orderby: list[str] | None,
    limit: int | None,
    dialect: Dialect | None,
    use_materialized: bool,
    query_parameters: dict[str, Any] | None,
    lookback_window: str | None,
    group_others: GroupOthers | None,
) -> GeneratedSQL:
    """Build each distinct scope once, then combine its completed metric values.

    A derived metric's own default is passed to its children. A child's default
    stays in that child's subtree, including when the same metric is requested
    both directly and beneath a differently filtered derived metric.
    """
    from datajunction_server.construction.build_v3.builder import (
        _build_metrics_sql,
        apply_orderby_limit,
        setup_build_context,
        substitute_query_params,
    )
    from datajunction_server.construction.build_v3.metrics import generate_metrics_sql

    # A shared cube cannot represent different input row sets with one WHERE.
    # Individual branches can still use matching pre-aggregations.
    dialect = dialect or Dialect.TRINO
    ctx = await setup_build_context(
        session,
        metrics,
        dimensions,
        checked.filters,
        dialect,
        use_materialized,
    )
    output_dimensions = [d for d in ctx.dimensions if d not in ctx.filter_dimensions]
    metric_filters = set(ctx.metric_filters)
    cache: dict[MetricFilterScope, GeneratedSQL] = {}

    def combine(
        context: BuildContext,
        results: dict[str, GeneratedSQL],
    ) -> GeneratedSQL:
        groups = [
            GrainGroupSQL(
                query=result.query,
                columns=result.columns,
                grain=[],
                aggregability=Aggregability.FULL,
                metrics=[name],
                parent_name=name,
                metric_result_columns={
                    name: next(
                        column.name
                        for column in result.columns
                        if column.semantic_name == name
                    ),
                },
                dialect=dialect,
                scan_estimate=result.scan_estimate,
            )
            for name, result in results.items()
        ]
        measures = GeneratedMeasuresSQL(
            groups,
            dialect,
            context.dimensions,
            context,
        )
        # Row filters already ran inside each branch. Reapplying them here
        # would drop the sibling rows the separate scopes are meant to retain.
        context.dimension_filters = []
        decomposed = {
            name: info
            for name, info in context.decomposed_metrics.items()
            if name in {*context.metrics, *results}
        }
        result = generate_metrics_sql(context, measures, decomposed)
        for branch in results.values():
            for warning in branch.warnings:
                context.add_warning(warning)
        result.warnings = context.warnings
        return result

    async def build(scope: MetricFilterScope) -> GeneratedSQL:
        if scope in cache:
            return cache[scope]

        def leaf_filters(item: MetricFilterScope) -> set[tuple[str, ...]]:
            return (
                set().union(*(leaf_filters(child) for child in item.children))
                if item.children
                else {item.filters}
            )

        filters = leaf_filters(scope)
        if len(filters) == 1:
            result = await _build_metrics_sql(
                session=session,
                metrics=[scope.metric],
                dimensions=output_dimensions,
                filters=[f for f in next(iter(filters)) if f not in metric_filters],
                dialect=dialect,
                use_materialized=use_materialized,
                lookback_window=lookback_window,
                group_others=group_others,
            )
        else:
            children = {child.metric: await build(child) for child in scope.children}
            context = await setup_build_context(
                session,
                [scope.metric],
                output_dimensions,
                [f for f in scope.filters if f not in metric_filters],
                dialect,
                use_materialized,
            )
            result = combine(context, children)
        cache[scope] = result
        return result

    results = {
        name: await build(scope) for name, scope in checked.metric_scopes.items()
    }
    result = (
        next(iter(results.values()))
        if len(results) == 1 and not ctx.metric_filters
        else combine(ctx, results)
    )
    result = apply_orderby_limit(result, orderby, limit)
    substitute_query_params(result.query, query_parameters or {})
    return result
