"""Keep private window input and output ranges inside their metric branch."""

from copy import deepcopy
from typing import TYPE_CHECKING, Any

from datajunction_server.construction.build_v3.cte import (
    get_column_full_name,
    has_window_function,
)
from datajunction_server.construction.build_v3.cte_identity import (
    CTENameRegistry,
    collect_shared_ctes,
)
from datajunction_server.construction.build_v3.filter_requirements import (
    MetricFilterScope,
    REQUIREMENT_WARNING_CODES,
)
from datajunction_server.construction.build_v3.filters import (
    combine_filters,
    parse_filter,
)
from datajunction_server.construction.build_v3.metrics import resolve_metric_expressions
from datajunction_server.construction.build_v3.ranked_groups import null_safe_match
from datajunction_server.construction.build_v3.types import (
    BuildContext,
    ColumnMetadata,
    GeneratedSQL,
    MetricExprInfo,
)
from datajunction_server.construction.build_v3.utils import (
    extract_filter_dimension_refs,
    get_short_name,
    make_column_ref,
)
from datajunction_server.construction.build_v3.window_lookback import (
    _read_lookback_role_aware,
)
from datajunction_server.models.sql import ScanEstimate
from datajunction_server.models.node_type import NodeType
from datajunction_server.errors import DJInvalidInputException
from datajunction_server.sql.decompose import (
    parenthesize_if_needed,
    wrap_divisions_in_nullif,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.antlr4 import parse

if TYPE_CHECKING:
    from datajunction_server.construction.build_v3.group_others import GroupOthers


def _leaf_filters(scope: MetricFilterScope) -> set[str]:
    if not scope.children:
        return set(scope.filters)
    return set.intersection(*(_leaf_filters(child) for child in scope.children))


def _has_private_window_range(ctx: BuildContext, scope: MetricFilterScope) -> bool:
    definition = parse(ctx.nodes[scope.metric].current.query)
    private_refs = extract_filter_dimension_refs(
        list(_leaf_filters(scope) - set(ctx.filters)),
    )
    for func in definition.find_all(ast.Function):
        read = _read_lookback_role_aware(func)
        if read is not None:
            window, role = read
            order_ref = str(window.order_column) + (f"[{role}]" if role else "")
            if order_ref in private_refs:
                return True
    return any(_has_private_window_range(ctx, child) for child in scope.children)


async def build_scoped_window_query(
    ctx: BuildContext,
    scopes: dict[str, MetricFilterScope],
    group_others: "GroupOthers | None" = None,
    query_parameters: dict[str, Any] | None = None,
) -> GeneratedSQL | None:
    """Finish private rolling calculations before combining their output values.

    A shared lookback plan cannot consume a branch's time default: its scan
    expansion and final output restriction would also change unrelated metrics.
    Build each root independently, or each parent of a non-window formula, so
    the existing window planner owns the complete range inside that subquery.
    Formulas above those windows then combine completed values at output grain.
    """
    if not any(_has_private_window_range(ctx, scope) for scope in scopes.values()):
        return None
    targets = list(scopes.values())
    formula = None
    if len(targets) == 1:
        root = targets[0]
        definition = parse(ctx.nodes[root.metric].current.query)
        if has_window_function(definition) or not root.children:
            return None
        formula = root.metric
        targets = list(root.children)

    def find_scope(name: str, scope: MetricFilterScope) -> MetricFilterScope | None:
        if scope.metric == name:
            return scope
        for child in scope.children:
            if found := find_scope(name, child):
                return found
        return None

    # Predicates may reference an ancestor that is not itself projected. Keep
    # that value available at the final stage rather than filtering window inputs.
    predicate_metrics = {
        get_column_full_name(column)
        for predicate in ctx.metric_filters
        for column in parse_filter(predicate).find_all(ast.Column)
        if get_column_full_name(column) in ctx.nodes
        and ctx.nodes[get_column_full_name(column)].type == NodeType.METRIC
    }
    for metric in sorted(predicate_metrics - set(ctx.metrics)):
        if metric not in {scope.metric for scope in targets}:
            target = next(
                (
                    found
                    for root in scopes.values()
                    if (found := find_scope(metric, root)) is not None
                ),
                MetricFilterScope(metric, tuple(ctx.filters)),
            )
            targets.append(target)

    from datajunction_server.construction.build_v3.builder import build_metrics_sql

    results = [
        await build_metrics_sql(
            session=ctx.session,
            metrics=[scope.metric],
            dimensions=ctx.output_dimensions,
            filters=[f for f in scope.filters if f not in ctx.metric_filters],
            dialect=ctx.dialect,
            use_materialized=ctx.use_materialized,
            lookback_window=ctx.lookback_window,
            group_others=group_others,
            query_parameters=query_parameters,
        )
        for scope in targets
    ]
    names = CTENameRegistry([result.query for result in results], dialect=ctx.dialect)
    ctes, queries = collect_shared_ctes([result.query for result in results], names)
    aliases = [names.allocate(f"scope_{index}") for index in range(len(results))]
    for query, alias in zip(queries, aliases):
        query.to_cte(ast.Name(alias), None)
        ctes.append(query)

    dimension_columns = [
        c for c in results[0].columns if c.semantic_type == "dimension"
    ]
    source_columns = [
        {column.semantic_name: column for column in result.columns}
        for result in results
    ]

    def dimension_value(ref: str, count: int) -> ast.Expression:
        columns: list[ast.Expression] = [
            make_column_ref(source_columns[index][ref].name, aliases[index])
            for index in range(count)
        ]
        return (
            columns[0]
            if count == 1
            else ast.Function(ast.Name("COALESCE"), args=columns)
        )

    joins = [
        ast.Join(
            join_type="FULL OUTER",
            right=ast.Table(ast.Name(alias)),
            criteria=ast.JoinCriteria(
                on=ast.BinaryOp.And(
                    *(
                        null_safe_match(
                            dimension_value(column.semantic_name, index),
                            make_column_ref(
                                source_columns[index][column.semantic_name].name,
                                alias,
                            ),
                        )
                        for column in dimension_columns
                    ),
                )
                if dimension_columns
                else ast.Boolean(True),
            ),
        )
        for index, alias in enumerate(aliases[1:], start=1)
    ]
    available = {
        scope.metric: MetricExprInfo(
            make_column_ref(columns[scope.metric].name, alias),
            get_short_name(scope.metric),
            alias,
        )
        for scope, columns, alias in zip(targets, source_columns, aliases)
    }
    formula_ctx = BuildContext(
        session=ctx.session,
        metrics=ctx.metrics,
        dimensions=ctx.output_dimensions,
        nodes=ctx.nodes,
        parent_map={formula: [scope.metric for scope in targets]} if formula else {},
    )
    expressions = resolve_metric_expressions(
        formula_ctx,
        list(dict.fromkeys([*ctx.metrics, *sorted(predicate_metrics)])),
        available,
    )
    dimension_refs = {
        column.semantic_name: dimension_value(column.semantic_name, len(results))
        for column in dimension_columns
    }
    projection: list[ast.Aliasable | ast.Expression | ast.Column] = [
        deepcopy(dimension_refs[column.semantic_name])
        .set_alias(ast.Name(column.name))
        .set_as(True)
        for column in dimension_columns
    ]
    columns = list(dimension_columns)
    for metric in ctx.metrics:
        expression = expressions[metric]
        # This stage reads completed metrics, including completed windows.
        for column in list(expression.find_all(ast.Column)):
            ref = get_column_full_name(column)
            if ref in dimension_refs:
                column.swap(deepcopy(dimension_refs[ref]))
        wrap_divisions_in_nullif(expression)
        projection.append(
            deepcopy(expression)
            .set_alias(ast.Name(get_short_name(metric)))
            .set_as(True),
        )
        columns.append(
            ColumnMetadata(
                name=get_short_name(metric),
                semantic_name=metric,
                type=str(ctx.nodes[metric].current.columns[0].type),
                semantic_type="metric",
            ),
        )

    predicates = []
    for predicate in ctx.metric_filters:
        expression = parse_filter(predicate)
        for column in list(expression.find_all(ast.Column)):
            ref = get_column_full_name(column)
            if ref in expressions:
                replacement = parenthesize_if_needed(deepcopy(expressions[ref]), column)
            elif ref in dimension_refs:
                replacement = deepcopy(dimension_refs[ref])
            else:
                raise DJInvalidInputException(
                    "Metric predicates on scoped windows must reference output dimensions",
                )
            if column is expression:
                expression = replacement
            else:
                column.swap(replacement)
        predicates.append(expression)

    sources = {
        source.source_name: source
        for result in results
        if result.scan_estimate
        for source in result.scan_estimate.sources
    }
    return GeneratedSQL(
        query=ast.Query(
            select=ast.Select(
                projection=projection,
                from_=ast.From(
                    relations=[
                        ast.Relation(
                            primary=ast.Table(ast.Name(aliases[0])),
                            extensions=joins,
                        ),
                    ],
                ),
                where=combine_filters(predicates) if predicates else None,
            ),
            ctes=ctes,
        ),
        columns=columns,
        dialect=ctx.dialect,
        warnings=[
            warning
            for result in results
            for warning in result.warnings
            if warning.code not in REQUIREMENT_WARNING_CODES
        ],
        scan_estimate=ScanEstimate(
            sources=list(sources.values()),
            total_bytes=sum(source.total_bytes or 0 for source in sources.values())
            or None,
        )
        if sources
        else None,
    )
