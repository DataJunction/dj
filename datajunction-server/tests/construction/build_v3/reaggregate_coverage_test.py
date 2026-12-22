"""Focused coverage tests for build-v3 reaggregation helpers."""

from types import SimpleNamespace
from typing import cast

import pytest

from datajunction_server.construction.build_v3.cube_matcher import (
    _cube_dimension_covers_reaggregate_dimension,
    _metric_graph_has_reaggregate,
    _reaggregate_dimensions_for_cube_metrics,
    _reaggregate_requirements_for_cube_metrics,
    _reaggregate_requirements_for_metrics,
    _reaggregate_requirements_for_decomposed_metrics,
    _reaggregate_requirements_for_metrics_if_needed,
    build_synthetic_grain_group,
)
from datajunction_server.construction.build_v3 import (
    cube_matcher as cube_matcher_module,
)
from datajunction_server.construction.build_v3 import builder as builder_module
from datajunction_server.construction.build_v3 import metrics as metrics_module
from datajunction_server.construction.build_v3.builder import setup_build_context
from datajunction_server.construction.build_v3.cte_identity import CTENameRegistry
from datajunction_server.construction.build_v3.measures import (
    _build_group_by,
    build_grain_group_sql,
    build_select_ast,
    build_window_metric_grain_groups,
)
from datajunction_server.construction.build_v3.metrics import (
    _build_reaggregate_collapse_expression,
    _references_component,
    _replace_reaggregate_merge_expression,
    _metric_parent_refs,
    build_window_aggregation,
    generate_metrics_sql,
)
from datajunction_server.construction.build_v3.types import (
    BuildContext,
    ColumnMetadata,
    DecomposedMetricInfo,
    GeneratedMeasuresSQL,
    GrainGroup,
    GrainGroupSQL,
    JoinPath,
    ResolvedDimension,
)
from datajunction_server.database.dimensionlink import DimensionLink
from datajunction_server.database.node import Node
from datajunction_server.errors import DJInvalidInputException
from datajunction_server.models.decompose import (
    Aggregability,
    AggregationRule,
    MetricComponent,
)
from datajunction_server.models.dialect import Dialect
from datajunction_server.models.node import NodeType
from datajunction_server.models.reaggregate import (
    DimensionReaggregateRule,
    ReaggregationFunction,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.antlr4 import parse
from datajunction_server.sql.parsing.types import BigIntType, DoubleType, StringType


def _metric_node(name: str, query: str = "SELECT SUM(value) FROM test.parent"):
    return SimpleNamespace(
        name=name,
        type=NodeType.METRIC,
        current=SimpleNamespace(
            query=query,
            columns=[SimpleNamespace(type=DoubleType())],
        ),
    )


def _source_node(name: str = "test.parent"):
    return SimpleNamespace(
        name=name,
        type=NodeType.SOURCE,
        current=SimpleNamespace(
            catalog=SimpleNamespace(name="default"),
            schema_="analytics",
            table="parent",
            columns=[
                SimpleNamespace(name="id", type=BigIntType()),
                SimpleNamespace(name="value", type=DoubleType()),
                SimpleNamespace(name="region", type=StringType()),
                SimpleNamespace(name="date_id", type=BigIntType()),
            ],
        ),
    )


def _semi_additive_component(
    name: str = "balance_sum",
    dimension: str = "v3.date.date_id",
    fn: ReaggregationFunction = ReaggregationFunction.LAST_VALUE,
) -> MetricComponent:
    return MetricComponent(
        name=name,
        expression="value",
        aggregation="SUM",
        rule=AggregationRule(
            type=Aggregability.FULL,
            reaggregate=DimensionReaggregateRule(
                dimension=dimension,
                fn=fn,
            ),
        ),
    )


def _decomposed_metric(
    metric_name: str,
    component: MetricComponent | None = None,
    query: str = "SELECT SUM(value) FROM test.parent",
) -> DecomposedMetricInfo:
    return DecomposedMetricInfo(
        metric_node=_metric_node(metric_name, query),
        components=[component or _semi_additive_component()],
        aggregability=Aggregability.FULL,
        combiner=query,
        derived_ast=parse(query),
    )


def test_reaggregate_collapse_expression_handles_min_max_and_rejects_unsupported():
    """MIN/MAX collapse ignore the protected dimension; unsupported functions fail."""
    value_ref = ast.Column(name=ast.Name("balance"))
    protected_ref = ast.Column(name=ast.Name("date_id"))

    assert (
        str(
            _build_reaggregate_collapse_expression(
                ReaggregationFunction.MIN,
                Dialect.SPARK,
                value_ref,
                protected_ref,
            ),
        )
        == "MIN(balance)"
    )
    assert (
        str(
            _build_reaggregate_collapse_expression(
                ReaggregationFunction.MAX,
                Dialect.SPARK,
                value_ref,
                protected_ref,
            ),
        )
        == "MAX(balance)"
    )

    with pytest.raises(DJInvalidInputException, match="Unsupported semi-additive"):
        _build_reaggregate_collapse_expression(
            ReaggregationFunction.SUM,
            Dialect.SPARK,
            value_ref,
            protected_ref,
        )


def test_references_component_checks_all_columns_and_handles_no_match():
    """Component reference detection handles misses before matches."""
    expression = parse(
        "SELECT SUM(other_value) + SUM(balance_sum) FROM base",
    ).select.projection[0]

    assert _references_component(expression, "balance_sum")
    assert not _references_component(expression, "missing_component")


def test_replace_reaggregate_merge_expression_skips_nonmatching_functions():
    """Combiner replacement skips unrelated functions before replacing the match."""
    combiner = parse(
        "SELECT SUM(other_value) + SUM(balance_sum) FROM base",
    ).select.projection[0]
    collapse_expr = ast.Function(
        ast.Name("MAX"),
        args=[ast.Column(name=ast.Name("balance_sum"))],
    )

    rendered = str(
        _replace_reaggregate_merge_expression(
            combiner,
            "balance_sum",
            "SUM",
            collapse_expr,
        ),
    )

    assert "SUM(other_value)" in rendered
    assert "MAX(balance_sum)" in rendered


def test_replace_reaggregate_merge_expression_rejects_missing_component():
    """Combiner replacement fails if the expected merge function is absent."""
    combiner = parse("SELECT AVG(balance_sum) FROM base").select.projection[0]

    with pytest.raises(DJInvalidInputException, match="could not find"):
        _replace_reaggregate_merge_expression(
            combiner,
            "balance_sum",
            "SUM",
            ast.Function(
                ast.Name("MAX"),
                args=[ast.Column(name=ast.Name("balance_sum"))],
            ),
        )


def test_replace_reaggregate_merge_expression_skips_parentless_nested_match():
    """A matching child without a parent is skipped before the final error."""

    class ParentlessExpression(ast.Expression):
        def __str__(self):
            return "parentless"

        @property
        def children(self):
            yield ast.Function(
                ast.Name("SUM"),
                args=[ast.Column(name=ast.Name("balance_sum"))],
            )

    with pytest.raises(DJInvalidInputException, match="could not find"):
        _replace_reaggregate_merge_expression(
            ParentlessExpression(),
            "balance_sum",
            "SUM",
            ast.Function(
                ast.Name("MAX"),
                args=[ast.Column(name=ast.Name("balance_sum"))],
            ),
        )


def test_metric_parent_refs_adds_metric_refs_discovered_from_query():
    """Parsed-query metric references supplement the cached parent map."""
    balance = _metric_node("balance")
    extra = _metric_node("extra_metric")
    derived = _metric_node(
        "derived",
        "SELECT balance + extra_metric + raw_col FROM test.parent",
    )
    ctx = BuildContext(session=SimpleNamespace(), metrics=[], dimensions=[])
    ctx.nodes = {
        "balance": balance,
        "extra_metric": extra,
        "derived": derived,
    }
    ctx.parent_map = {"derived": ["raw_source", "missing", "balance"]}
    ctx.nodes["raw_source"] = _source_node()

    assert _metric_parent_refs(ctx, "derived") == ["balance", "extra_metric"]


def test_window_aggregation_collapses_semi_additive_components_before_formula():
    balance = _decomposed_metric(
        "balance",
        _semi_additive_component(),
        query="SELECT SUM(balance_sum)",
    )
    balance.components[0].merge = "SUM"
    balance.combiner = "SUM(balance_sum)"
    derived = _metric_node("derived", "SELECT balance * 2")
    window = _metric_node("window_metric", "SELECT LAG(derived) OVER (ORDER BY week)")
    ctx = BuildContext(
        session=SimpleNamespace(),
        metrics=["window_metric"],
        dimensions=["category"],
    )
    ctx.nodes = {
        "balance": balance.metric_node,
        "derived": derived,
        "window_metric": window,
    }
    ctx.parent_map = {"window_metric": ["derived"], "derived": ["balance"]}
    category = ColumnMetadata("category", "category", "string", "dimension")
    source = GrainGroupSQL(
        query=parse("SELECT category, balance_sum, date_id FROM fact"),
        columns=[category],
        grain=["category", "date_id"],
        aggregability=Aggregability.FULL,
        metrics=["balance"],
        parent_name="fact",
        reaggregate_dimension_aliases={"balance_sum": "date_id"},
    )
    target = GrainGroupSQL(
        query=parse("SELECT category FROM fact"),
        columns=[category],
        grain=["category"],
        aggregability=Aggregability.FULL,
        metrics=["window_metric"],
        parent_name="fact",
        window_metrics_served=["window_metric"],
    )
    ctes, query = build_window_aggregation(
        target,
        [(source, "daily")],
        ctx,
        {"balance": balance},
        CTENameRegistry([], dialect=Dialect.SPARK),
        "weekly",
    )
    assert ctes == []
    assert "MAX_BY(daily.balance_sum, daily.date_id) * 2" in str(query)


@pytest.mark.parametrize("component_count", [1, 2])
def test_window_aggregation_preserves_cross_scan_distinct_restriction(component_count):
    visitor_count = _decomposed_metric(
        "visitor_count",
        MetricComponent(
            name="visitors",
            expression="customer_id",
            aggregation="COUNT",
            rule=AggregationRule(type=Aggregability.LIMITED, level=["customer_id"]),
        ),
    )
    if component_count == 2:
        visitor_count.components.append(
            MetricComponent(
                name="total",
                expression="amount",
                aggregation="SUM",
                rule=AggregationRule(type=Aggregability.FULL),
            ),
        )
    visitor_count.aggregability = Aggregability.LIMITED
    total = _decomposed_metric(
        "total",
        MetricComponent(
            name="total",
            expression="amount",
            aggregation="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    )
    ctx = BuildContext(
        session=SimpleNamespace(),
        metrics=["window_metric"],
        dimensions=["category"],
    )
    ctx.nodes = {
        "visitor_count": visitor_count.metric_node,
        "total": total.metric_node,
        "window_metric": _metric_node(
            "window_metric",
            "SELECT LAG(visitor_count + total) OVER (ORDER BY week)",
        ),
    }
    ctx.parent_map = {"window_metric": ["visitor_count", "total"]}
    category = ColumnMetadata("category", "category", "string", "dimension")
    groups = [
        GrainGroupSQL(
            query=parse("SELECT category FROM fact"),
            columns=[category],
            grain=["category"],
            aggregability=Aggregability.FULL,
            metrics=[name],
            parent_name=name,
        )
        for name in ("visitor_count", "total")
    ]
    target = GrainGroupSQL(
        query=parse("SELECT category FROM fact"),
        columns=[category],
        grain=["category"],
        aggregability=Aggregability.FULL,
        metrics=[],
        parent_name="fact",
        window_metrics_served=["window_metric"],
    )
    with pytest.raises(
        DJInvalidInputException,
        match="Unsupported distinct metric reaggregation",
    ):
        build_window_aggregation(
            target,
            [(groups[0], "a"), (groups[1], "b")],
            ctx,
            {"visitor_count": visitor_count, "total": total},
            CTENameRegistry([], dialect=Dialect.SPARK),
            "weekly",
        )


def test_generate_metrics_sql_rejects_multiple_base_grain_groups_with_reaggregate():
    """Live SQL does not allow protected-dimension fanout across base groups."""
    ctx = BuildContext(session=SimpleNamespace(), metrics=["balance"], dimensions=[])
    grain_groups = [
        GrainGroupSQL(
            query=parse("SELECT category, balance_sum FROM fact_a"),
            columns=[],
            grain=["category"],
            aggregability=Aggregability.FULL,
            metrics=["balance"],
            parent_name="fact_a",
            reaggregate_dimension_aliases={"balance_sum": "date_id"},
        ),
        GrainGroupSQL(
            query=parse("SELECT category, orders FROM fact_b"),
            columns=[],
            grain=["category"],
            aggregability=Aggregability.FULL,
            metrics=["orders"],
            parent_name="fact_b",
        ),
    ]
    measures_result = GeneratedMeasuresSQL(
        grain_groups=grain_groups,
        dialect=Dialect.SPARK,
        requested_dimensions=[],
        ctx=ctx,
    )

    with pytest.raises(DJInvalidInputException, match="multiple base grain groups"):
        generate_metrics_sql(ctx, measures_result, {})


def test_cube_reaggregate_requirements_skip_satisfied_dimensions_and_dedupe():
    """Cube requirement helpers skip requested protected dims and de-duplicate."""
    metric_revision = SimpleNamespace(
        name="balance",
        reaggregate={
            "rules": [
                {
                    "dimension": "v3.date.date_id[order]",
                    "fn": "last_value",
                },
            ],
        },
    )
    cube = SimpleNamespace(metric_node_revisions=lambda: [metric_revision])

    assert (
        _reaggregate_requirements_for_cube_metrics(
            cube,
            ["balance"],
            ["v3.date.date_id[order]"],
        )
        == []
    )

    duplicate_cube = SimpleNamespace(
        metric_node_revisions=lambda: [metric_revision, metric_revision],
    )
    assert _reaggregate_dimensions_for_cube_metrics(
        duplicate_cube,
        ["balance"],
        ["v3.product.category"],
    ) == ["v3.date.date_id[order]"]


def test_cube_dimension_coverage_accepts_bare_protected_parent_column():
    """Cube coverage accepts bare parent-column protected dimensions."""
    assert _cube_dimension_covers_reaggregate_dimension(
        "order_date",
        "v3.order_details.order_date",
    )
    assert not _cube_dimension_covers_reaggregate_dimension(
        "order_date",
        "v3.order_details.ship_date",
    )
    assert not _cube_dimension_covers_reaggregate_dimension(
        "order_date",
        "v3.order_details.order_date[ship]",
    )
    assert not _cube_dimension_covers_reaggregate_dimension(
        "v3.date.date_id",
        "v3.order_details.order_date",
    )


@pytest.mark.asyncio
async def test_metric_graph_has_reaggregate_skips_empty_metric_list():
    """An empty metric list does not touch the database."""

    class Session:
        async def execute(self, _stmt):
            raise AssertionError("empty metric graph should not query")

    assert not await _metric_graph_has_reaggregate(Session(), [])


@pytest.mark.asyncio
async def test_cube_reaggregate_requirements_skip_full_extract_without_reaggregate(
    monkeypatch,
):
    """No reaggregate in the metric graph skips full component extraction."""

    async def fail_full_extract(*_args, **_kwargs):
        raise AssertionError("full metric extraction should not run")

    class Result:
        def all(self):
            return [("v3.total_revenue", None, None)]

    class Session:
        async def execute(self, _stmt):
            return Result()

    monkeypatch.setattr(
        cube_matcher_module,
        "_reaggregate_requirements_for_metrics",
        fail_full_extract,
    )

    assert (
        await _reaggregate_requirements_for_metrics_if_needed(
            Session(),
            ["v3.total_revenue"],
            ["v3.product.category"],
        )
        == []
    )


@pytest.mark.asyncio
async def test_cube_reaggregate_requirements_checks_derived_metric_ancestors(
    monkeypatch,
):
    """Derived metrics still use full extraction when an ancestor has reaggregate."""
    expected = [("v3.balance_index", "v3.date.date_id", ReaggregationFunction.MAX)]

    async def full_extract(*_args, **_kwargs):
        return expected

    class Result:
        def __init__(self, rows):
            self.rows = rows

        def all(self):
            return self.rows

    class Session:
        def __init__(self):
            self.calls = 0

        async def execute(self, _stmt):
            self.calls += 1
            if self.calls == 1:
                return Result([("v3.balance_index", None, "v3.daily_balance")])
            return Result([("v3.daily_balance", {"rules": []}, None)])

    monkeypatch.setattr(
        cube_matcher_module,
        "_reaggregate_requirements_for_metrics",
        full_extract,
    )

    assert (
        await _reaggregate_requirements_for_metrics_if_needed(
            Session(),
            ["v3.balance_index"],
            ["v3.product.category"],
        )
        == expected
    )


@pytest.mark.asyncio
async def test_reaggregate_requirements_skip_components_without_reaggregate(
    monkeypatch,
):
    """Full extraction ignores ordinary components before collecting reaggregate."""

    class Extractor:
        async def extract(self, _session):
            return [
                MetricComponent(
                    name="ordinary_sum",
                    expression="value",
                    aggregation="SUM",
                    rule=AggregationRule(type=Aggregability.FULL),
                ),
                _semi_additive_component(
                    "balance_sum",
                    "v3.date.date_id",
                    ReaggregationFunction.MAX,
                ),
            ], None

    class FakeMetricComponentExtractor:
        @classmethod
        async def from_node_name(cls, _metric_name, _session):
            return Extractor()

    monkeypatch.setattr(
        cube_matcher_module,
        "MetricComponentExtractor",
        FakeMetricComponentExtractor,
    )

    assert await _reaggregate_requirements_for_metrics(
        SimpleNamespace(),
        ["balance"],
        ["v3.product.category"],
    ) == [("balance", "v3.date.date_id", ReaggregationFunction.MAX)]


def test_decomposed_reaggregate_requirements_dedupe_duplicate_components():
    """Duplicate component rules produce one cube materialization requirement."""
    rule = DimensionReaggregateRule(
        dimension="v3.date.date_id",
        fn=ReaggregationFunction.LAST_VALUE,
    )
    components = [
        MetricComponent(
            name=f"balance_sum_{idx}",
            expression="value",
            aggregation="SUM",
            rule=AggregationRule(type=Aggregability.FULL, reaggregate=rule),
        )
        for idx in range(2)
    ]
    decomposed = _decomposed_metric("balance", components[0])
    decomposed.components = components

    assert _reaggregate_requirements_for_decomposed_metrics(
        {"balance": decomposed},
        ["balance"],
        [],
    ) == [("balance", "v3.date.date_id", ReaggregationFunction.LAST_VALUE)]


def test_build_synthetic_grain_group_skips_duplicate_internal_dimension():
    """Filter-only protected dims can already be present in ctx.dimensions."""
    ctx = BuildContext(
        session=SimpleNamespace(),
        metrics=["balance"],
        dimensions=[],
        dialect=Dialect.DRUID,
    )
    from datajunction_server.construction.build_v3.types import DimensionUse

    ctx.require_dimension("v3.date.date_id", DimensionUse.FILTER)
    ctx.nodes = {"balance": _metric_node("balance")}
    ctx.parent_map = {"balance": ["test.parent"]}
    cube = SimpleNamespace(
        name="daily_balance_cube",
        availability=SimpleNamespace(table="daily_balance_cube"),
        materializations=[],
    )

    grain_group = build_synthetic_grain_group(
        ctx,
        {"balance": _decomposed_metric("balance")},
        cube,
    )

    assert grain_group.grain == ["date_id"]
    assert [
        col.name for col in grain_group.columns if col.semantic_type == "dimension"
    ] == [
        "date_id",
    ]


def test_build_select_ast_skips_non_output_dimensions():
    """Resolved dimensions outside output refs are join/group-only."""
    ctx = BuildContext(session=SimpleNamespace(), metrics=[], dimensions=[])
    parent = _source_node()
    resolved_dimensions = [
        ResolvedDimension(
            original_ref="test.parent.region",
            node_name="test.parent",
            column_name="region",
            role=None,
            join_path=None,
            is_local=True,
        ),
        ResolvedDimension(
            original_ref="test.parent.date_id",
            node_name="test.parent",
            column_name="date_id",
            role=None,
            join_path=None,
            is_local=True,
        ),
    ]

    result = build_select_ast(
        ctx,
        metric_expressions=[],
        resolved_dimensions=resolved_dimensions,
        parent_node=parent,
        output_dimension_refs={"test.parent.region"},
    )

    rendered = str(result.query)
    assert "t1.region" in rendered
    assert "t1.date_id AS date_id" not in rendered
    assert result.dimension_positions == {
        "test.parent.region": 0,
        "test.parent.date_id": 1,
    }


@pytest.mark.parametrize(
    "reference",
    ["test.missing.value", "test.parent.value[missing]"],
)
def test_build_select_ast_rejects_unresolved_input_namespace(reference):
    """A named source or role must never fall back to the parent's same-named column."""
    ctx = BuildContext(session=SimpleNamespace(), metrics=[], dimensions=[])
    expression = parse(f"SELECT {reference}").select.projection[0]
    with pytest.raises(DJInvalidInputException, match="Unresolved metric input"):
        build_select_ast(
            ctx,
            metric_expressions=[],
            resolved_dimensions=[],
            parent_node=_source_node(),
            raw_inputs=[expression],
            skip_aggregation=True,
        )


@pytest.mark.parametrize("already_projected", [False, True])
def test_build_select_ast_preserves_input_when_grain_alias_is_occupied(
    already_projected,
):
    """A grain must read its own source when another dimension owns its name."""
    ctx = BuildContext(session=SimpleNamespace(), metrics=[], dimensions=[])
    dimensions = [
        ResolvedDimension(
            original_ref="test.dimension.value",
            node_name="test.parent",
            column_name="id",
            role=None,
            join_path=None,
            is_local=True,
        ),
    ]
    if already_projected:
        dimensions.append(
            ResolvedDimension(
                original_ref="test.dimension.measure",
                node_name="test.parent",
                column_name="value",
                role=None,
                join_path=None,
                is_local=True,
            ),
        )

    result = build_select_ast(
        ctx,
        metric_expressions=[],
        resolved_dimensions=dimensions,
        parent_node=_source_node(),
        grain_columns=["value"],
    )

    input_alias = "measure" if already_projected else "parent_value"
    assert result.grain_aliases == [input_alias]
    assert result.projection.input_aliases["test.parent.value"] == input_alias
    assert [column.name for column in result.projection.metadata] == [
        "value",
        input_alias,
    ]
    assert [column.type for column in result.projection.metadata] == [
        "bigint",
        "double",
    ]
    assert [str(column) for column in result.projection.expressions] == [
        "t1.id value",
        f"t1.value {input_alias}",
    ]
    assert [str(column) for column in result.query.select.group_by] == [
        "t1.id",
        "t1.value",
    ]


def test_build_select_ast_rejects_metric_without_metadata():
    """A component with no schema metadata must fail instead of inventing a type."""
    ctx = BuildContext(session=SimpleNamespace(), metrics=[], dimensions=[])
    expression = parse("SELECT SUM(value)").select.projection[0]
    with pytest.raises(
        DJInvalidInputException,
        match="Missing metadata for metric component: total",
    ):
        build_select_ast(
            ctx,
            metric_expressions=[("total", expression)],
            resolved_dimensions=[],
            parent_node=_source_node(),
        )


@pytest.mark.parametrize("projected", [False, True])
def test_process_base_metrics_requires_binding_for_root_input(projected):
    """A root input uses its emitted alias or reports the missing source binding."""
    query = "SELECT value FROM test.parent"
    group = GrainGroupSQL(
        query=parse("SELECT value AS metric_input FROM test.parent"),
        columns=[
            ColumnMetadata(
                "metric_input",
                "test.parent.value",
                "double",
                "metric_input",
            ),
        ],
        input_column_aliases={"test.parent.value": "metric_input"} if projected else {},
        grain=[],
        aggregability=Aggregability.NONE,
        metrics=["test.metric"],
        parent_name="test.parent",
    )
    metric = DecomposedMetricInfo(
        metric_node=_metric_node("test.metric", query),
        components=[],
        aggregability=Aggregability.NONE,
        combiner="value",
        derived_ast=parse(query),
    )
    if not projected:
        with pytest.raises(
            DJInvalidInputException,
            match="Metric input test.parent.value was not projected by test.parent",
        ) as exc_info:
            metrics_module.process_base_metrics(
                [group],
                ["measures"],
                {"test.metric": metric},
                {},
            )
        assert isinstance(exc_info.value.__cause__, KeyError)
        return

    result = metrics_module.process_base_metrics(
        [group],
        ["measures"],
        {"test.metric": metric},
        {},
    )
    assert str(result.metric_exprs["test.metric"].expr_ast) == "measures.metric_input"
    assert str(metric.combiner_ast) == "value"


def test_non_decomposable_inputs_keep_dimension_roles():
    """Binding a role consumes the whole reference, including during metric rewriting."""
    from datajunction_server.construction.build_v3.projection import column_inputs

    ctx = BuildContext(session=SimpleNamespace(), metrics=[], dimensions=[])
    query = parse("SELECT MAX_BY(test.dimension.key[from], test.dimension.key[to])")
    expression = query.select.projection[0]
    dimensions = [
        ResolvedDimension(
            original_ref=f"test.dimension.key[{role}]",
            node_name="test.parent",
            column_name=column,
            role=role,
            join_path=None,
            is_local=True,
        )
        for role, column in [("from", "value"), ("to", "id")]
    ]
    result = build_select_ast(
        ctx,
        metric_expressions=[],
        resolved_dimensions=dimensions,
        parent_node=_source_node(),
        raw_inputs=list(column_inputs(expression)),
        skip_aggregation=True,
    )
    assert [str(column) for column in result.projection.expressions] == [
        "t1.value key_from",
        "t1.id key_to",
    ]
    group = GrainGroupSQL(
        query=result.query,
        columns=result.projection.metadata,
        input_column_aliases=result.projection.input_aliases,
        grain=[],
        aggregability=Aggregability.NONE,
        metrics=["test.metric"],
        parent_name="test.parent",
    )
    metric = DecomposedMetricInfo(
        metric_node=_metric_node("test.metric"),
        components=[],
        aggregability=Aggregability.NONE,
        combiner=str(expression),
        derived_ast=query,
    )
    metrics = metrics_module.process_base_metrics(
        [group],
        ["measures"],
        {"test.metric": metric},
        {},
    )
    assert (
        str(metrics.metric_exprs["test.metric"].expr_ast)
        == "MAX_BY(measures.key_from, measures.key_to)"
    )


@pytest.mark.parametrize("grain_source", ["t1", "t2"])
def test_group_by_distinguishes_same_named_inputs_from_different_sources(grain_source):
    """Only a grain expression from the dimension's actual source is redundant."""
    dimension_node = cast(Node, _source_node("test.dimension"))
    dimension = ResolvedDimension(
        original_ref="test.dimension.value",
        node_name="test.dimension",
        column_name="value",
        role=None,
        join_path=JoinPath(links=[], target_dimension=dimension_node),
        is_local=False,
    )
    expression = parse(f"SELECT {grain_source}.value").select.projection[0]

    group_by, positions = _build_group_by(
        [dimension],
        {("test.dimension", ""): "t2"},
        "t1",
        [expression, expression],
        set(),
    )

    assert positions == {"test.dimension.value": 0}
    assert [str(column) for column in group_by] == (
        ["t2.value", "t1.value"] if grain_source == "t1" else ["t2.value"]
    )


def test_group_by_positions_include_coalesced_sibling_dimension():
    """The position is recorded while the full-skip COALESCE is built."""
    sibling_node = cast(Node, _source_node("test.customer"))
    sibling_link = cast(
        DimensionLink,
        SimpleNamespace(
            foreign_keys_reversed={
                "test.customer.customer_id": "test.parent.customer_id",
            },
            dimension=sibling_node,
            role=None,
            default_value=None,
            default_values=None,
        ),
    )
    path = JoinPath(links=[sibling_link], target_dimension=sibling_node)
    dimensions = [
        ResolvedDimension(
            original_ref="test.customer.customer_id",
            node_name="test.customer",
            column_name="customer_id",
            role=None,
            join_path=None,
            is_local=True,
            pre_skip_join_path=path,
        ),
        ResolvedDimension(
            original_ref="test.customer.name",
            node_name="test.customer",
            column_name="name",
            role=None,
            join_path=path,
            is_local=False,
        ),
    ]

    group_by, positions = _build_group_by(
        dimensions,
        {("test.customer", ""): "t2"},
        "t1",
        [],
        set(),
        parent_node_name="test.parent",
    )

    assert positions == {
        "test.customer.customer_id": 0,
        "test.customer.name": 1,
    }
    assert str(group_by[0]) == "COALESCE(t1.customer_id, t2.customer_id)"
    assert str(group_by[1]) == "t2.name"


def test_build_grain_group_sql_handles_internal_alias_already_in_grain():
    """The internal reaggregate alias can match a requested dimension alias."""
    ctx = BuildContext(
        session=SimpleNamespace(),
        metrics=["balance"],
        dimensions=["test.parent.date_id"],
        use_materialized=False,
    )
    parent = _source_node()
    metric = _metric_node("balance")
    component = _semi_additive_component(dimension="test.parent.date_id")
    resolved_dimension = ResolvedDimension(
        original_ref="test.parent.date_id",
        node_name="test.parent",
        column_name="date_id",
        role=None,
        join_path=None,
        is_local=True,
    )
    grain_group = GrainGroup(
        parent_node=parent,
        aggregability=Aggregability.FULL,
        grain_columns=[],
        components=[(metric, component)],
        reaggregate_component_dimensions={component.name: "test.parent.date_id"},
    )

    result = build_grain_group_sql(
        ctx,
        grain_group,
        [resolved_dimension],
        {"balance": 1},
        output_dimension_refs={"test.parent.date_id"},
    )

    assert result.grain == ["date_id"]


def test_build_window_metric_grain_groups_skips_missing_base_components():
    """Window grain planning skips parent groups with no decomposed components."""
    ctx = BuildContext(session=SimpleNamespace(), metrics=["window"], dimensions=[])
    ctx.parent_map = {"window": ["missing_base"]}
    existing_group = GrainGroupSQL(
        query=parse("SELECT missing_base FROM test_parent_0"),
        columns=[],
        grain=[],
        aggregability=Aggregability.FULL,
        metrics=["missing_base"],
        parent_name="test.parent",
    )

    assert (
        build_window_metric_grain_groups(
            ctx,
            {"window": {"v3.date.week"}},
            [existing_group],
            {},
        )
        == []
    )


def test_build_window_metric_grain_groups_skips_when_parent_node_missing():
    """Window grain planning skips groups whose source parent is not loaded."""
    ctx = BuildContext(session=SimpleNamespace(), metrics=["window"], dimensions=[])
    ctx.nodes = {"missing_base": _metric_node("missing_base")}
    ctx.parent_map = {"window": ["missing_base"]}
    existing_group = GrainGroupSQL(
        query=parse("SELECT missing_base FROM missing_parent_0"),
        columns=[],
        grain=[],
        aggregability=Aggregability.FULL,
        metrics=["missing_base"],
        parent_name="missing.parent",
    )

    assert (
        build_window_metric_grain_groups(
            ctx,
            {"window": {"v3.date.week"}},
            [existing_group],
            {
                "window": _decomposed_metric("window"),
                "missing_base": _decomposed_metric("missing_base"),
            },
        )
        == []
    )


@pytest.mark.asyncio
async def test_setup_build_context_skips_duplicate_internal_reaggregate_dimension(
    monkeypatch,
):
    """setup_build_context does not duplicate internal reaggregate dimensions."""
    load_calls = []

    async def fake_load_nodes(ctx):
        load_calls.append(list(ctx.dimensions))
        ctx.nodes = {"balance": _metric_node("balance")}

    async def fake_decompose_and_group_metrics(ctx):
        return [], {"balance": _decomposed_metric("balance")}

    monkeypatch.setattr(builder_module, "load_nodes", fake_load_nodes)
    monkeypatch.setattr(
        builder_module,
        "decompose_and_group_metrics",
        fake_decompose_and_group_metrics,
    )
    monkeypatch.setattr(
        builder_module,
        "add_dimensions_from_metric_expressions",
        lambda _ctx, _decomposed_metrics: None,
    )
    monkeypatch.setattr(
        builder_module,
        "missing_reaggregate_dimensions",
        lambda _decomposed_metrics, _requested_dimensions: ["v3.date.date_id"],
    )

    ctx = await setup_build_context(
        session=SimpleNamespace(),
        metrics=["balance"],
        dimensions=["v3.date.date_id"],
    )

    assert ctx.dimensions == ["v3.date.date_id"]
    assert load_calls == [["v3.date.date_id"], ["v3.date.date_id"]]


@pytest.mark.parametrize("grouped", [True, False])
def test_window_aggregation_joins_three_scopes_with_missing_and_null_keys(grouped):
    """Each scan owns its components; later joins use all preceding cohort keys."""
    import duckdb
    import sqlglot

    ctx = BuildContext(
        session=SimpleNamespace(),
        metrics=["window_metric"],
        dimensions=["category"],
    )
    columns = (
        [ColumnMetadata("category", "category", "string", "dimension")]
        if grouped
        else []
    )
    decomposed = {}
    sources = []
    for name in ("a", "b", "c"):
        component = MetricComponent(
            name="shared_sum",
            expression="amount",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        )
        info = _decomposed_metric(name, component)
        info.combiner = "SUM(shared_sum)"
        info.derived_ast = parse("SELECT SUM(shared_sum)")
        decomposed[name] = info
        ctx.nodes[name] = info.metric_node
        sources.append(
            (
                GrainGroupSQL(
                    query=parse("SELECT category, shared_sum FROM fact"),
                    columns=columns,
                    grain=["category"],
                    aggregability=Aggregability.FULL,
                    metrics=[name],
                    parent_name="fact",
                ),
                name,
            ),
        )
    # COALESCE exposes cohorts present in just one input, including a NULL key.
    ctx.nodes["formula"] = _metric_node(
        "formula",
        "SELECT left_formula + right_formula",
    )
    ctx.nodes["left_formula"] = _metric_node(
        "left_formula",
        "SELECT COALESCE(a, 0) + COALESCE(b, 0)",
    )
    ctx.nodes["right_formula"] = _metric_node(
        "right_formula",
        "SELECT COALESCE(a, 0) + COALESCE(c, 0)",
    )
    ctx.nodes["window_metric"] = _metric_node(
        "window_metric",
        "SELECT LAG(formula) OVER (ORDER BY category)",
    )
    ctx.parent_map = {
        "window_metric": ["formula"],
        "formula": ["left_formula", "right_formula"],
        "left_formula": ["a", "b"],
        "right_formula": ["a", "c"],
    }
    sources.append(
        (
            GrainGroupSQL(
                query=parse("SELECT unrelated FROM fact"),
                columns=[],
                grain=[],
                aggregability=Aggregability.FULL,
                metrics=["unrelated"],
                parent_name="other",
            ),
            "unused",
        ),
    )
    target = GrainGroupSQL(
        query=parse("SELECT category FROM fact"),
        columns=columns,
        grain=["category"],
        aggregability=Aggregability.FULL,
        metrics=[],
        parent_name="fact",
        window_metrics_served=["window_metric"],
    )
    ctes, query = build_window_aggregation(
        target,
        sources,
        ctx,
        decomposed,
        CTENameRegistry([], dialect=Dialect.SPARK),
        "coarse",
    )
    query.ctes = ctes
    sql = sqlglot.transpile(str(query), read="spark", write="duckdb")[0]
    with duckdb.connect() as conn:
        conn.execute("CREATE TABLE a(category VARCHAR, shared_sum DOUBLE)")
        conn.execute("INSERT INTO a VALUES ('first', 1), (NULL, 2)")
        conn.execute("CREATE TABLE b(category VARCHAR, shared_sum DOUBLE)")
        conn.execute("INSERT INTO b VALUES ('later', 3), (NULL, 4)")
        conn.execute("CREATE TABLE c(category VARCHAR, shared_sum DOUBLE)")
        conn.execute("INSERT INTO c VALUES ('later', 5), (NULL, 6)")
        result = conn.execute(sql).fetchall()
    if grouped:
        assert dict(result) == {"first": 2, "later": 8, None: 14}
    else:
        assert result == [(24,)]


@pytest.fixture
def window_inputs():
    """A valid single-scan plan that invalid-plan tests can vary independently."""
    component = MetricComponent(
        name="amount_sum",
        expression="amount",
        aggregation="SUM",
        merge="SUM",
        rule=AggregationRule(type=Aggregability.FULL),
    )
    total = _decomposed_metric("total", component, query="SELECT SUM(amount_sum)")
    total.combiner = "SUM(amount_sum)"
    window = _metric_node("window_metric", "SELECT LAG(total) OVER (ORDER BY category)")
    ctx = BuildContext(
        session=SimpleNamespace(),
        metrics=["window_metric"],
        dimensions=["category"],
        nodes={"total": total.metric_node, "window_metric": window},
        parent_map={"window_metric": ["total"]},
    )
    columns = [ColumnMetadata("category", "category", "string", "dimension")]
    source = GrainGroupSQL(
        query=parse("SELECT category, amount_sum FROM fact"),
        columns=columns,
        grain=["category"],
        aggregability=Aggregability.FULL,
        metrics=["total"],
        parent_name="fact",
        components=[component],
    )
    target = GrainGroupSQL(
        query=parse("SELECT category FROM fact"),
        columns=columns,
        grain=["category"],
        aggregability=Aggregability.FULL,
        metrics=[],
        parent_name="fact",
        is_window_grain_group=True,
        window_metrics_served=["window_metric"],
    )
    return ctx, source, target, {"total": total}


def test_window_aggregation_rejects_metric_in_multiple_inputs(window_inputs):
    """An ambiguous binding must fail instead of choosing one scan's value."""
    ctx, source, target, decomposed = window_inputs
    with pytest.raises(
        DJInvalidInputException,
        match="Metric 'total' spans multiple window input groups",
    ):
        build_window_aggregation(
            target,
            [(source, "a"), (source, "b")],
            ctx,
            decomposed,
            CTENameRegistry([], dialect=Dialect.SPARK),
            "coarse",
        )


@pytest.mark.parametrize("unrelated_input", [True, False])
def test_window_aggregation_rejects_missing_component_inputs(
    window_inputs,
    unrelated_input,
):
    """An empty plan and a plan containing only unrelated scans both fail."""
    ctx, source, target, decomposed = window_inputs
    source.metrics = ["unrelated"]
    sources = [(source, "a")] if unrelated_input else []
    with pytest.raises(DJInvalidInputException, match="No component inputs available"):
        build_window_aggregation(
            target,
            sources,
            ctx,
            decomposed,
            CTENameRegistry([], dialect=Dialect.SPARK),
            "coarse",
        )


def test_window_aggregation_preserves_native_grain_restriction(window_inputs):
    """Raw metrics cannot use the merge step for independent scan groups."""
    ctx, source, target, decomposed = window_inputs
    decomposed["total"].aggregability = Aggregability.NONE
    with pytest.raises(
        DJInvalidInputException,
        match="Unsupported native-grain metric reaggregation",
    ):
        build_window_aggregation(
            target,
            [(source, "a"), (source, "b")],
            ctx,
            decomposed,
            CTENameRegistry([], dialect=Dialect.SPARK),
            "coarse",
        )


@pytest.mark.parametrize("indices", [(), (7,)])
def test_generate_metrics_sql_rejects_unbound_window_scans(window_inputs, indices):
    """Missing and invalid source indices cannot fall back to another scan."""
    ctx, source, target, decomposed = window_inputs
    target.source_group_indices = indices
    window = ctx.nodes["window_metric"]
    decomposed["window_metric"] = DecomposedMetricInfo(
        metric_node=window,
        components=[],
        aggregability=Aggregability.FULL,
        combiner=window.current.query,
        derived_ast=parse(window.current.query),
    )
    measures = GeneratedMeasuresSQL(
        grain_groups=[source, target],
        dialect=Dialect.SPARK,
        requested_dimensions=["category"],
        ctx=ctx,
    )
    with pytest.raises(
        DJInvalidInputException,
        match="Window grain group has no source scans",
    ):
        generate_metrics_sql(ctx, measures, decomposed)
