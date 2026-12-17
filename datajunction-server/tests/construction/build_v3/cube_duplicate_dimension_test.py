"""A filter and a required dimension on one cube column select it once."""

from types import SimpleNamespace
from typing import cast

from datajunction_server.construction.build_v3.cube_matcher import (
    build_synthetic_grain_group,
)
from datajunction_server.construction.build_v3.types import (
    BuildContext,
    DecomposedMetricInfo,
    DimensionUse,
)
from datajunction_server.database.node import Node
from datajunction_server.models.decompose import (
    Aggregability,
    AggregationRule,
    MetricComponent,
)
from datajunction_server.models.dialect import Dialect
from datajunction_server.models.node import NodeType
from datajunction_server.sql.parsing.backends.antlr4 import parse
from datajunction_server.sql.parsing.types import DoubleType
from tests.construction.build_v3 import assert_sql_equal

QUERY = "SELECT SUM(views) FROM test.fact"


def _metric_node() -> Node:
    return cast(
        Node,
        SimpleNamespace(
            name="views",
            type=NodeType.METRIC,
            current=SimpleNamespace(
                query=QUERY,
                columns=[SimpleNamespace(type=DoubleType())],
            ),
        ),
    )


def _cube():
    """A cube whose rollup column is stored as geo_rollup_code."""
    return SimpleNamespace(
        name="test.cube",
        availability=SimpleNamespace(table="cube_table"),
        materializations=[
            SimpleNamespace(
                config={
                    "combiners": [
                        {
                            "columns": [
                                {"column": "rollup_code", "name": "geo_rollup_code"},
                            ],
                        },
                    ],
                },
            ),
        ],
    )


def _context(dimensions: list[str], filter_dimensions: set[str]) -> BuildContext:
    ctx = BuildContext(
        session=SimpleNamespace(),
        metrics=["views"],
        dimensions=[],
        dialect=Dialect.DRUID,
    )
    for dimension in dimensions:
        use = (
            DimensionUse.FILTER
            if dimension in filter_dimensions
            else DimensionUse.REQUESTED
        )
        ctx.require_dimension(dimension, use)
    ctx.nodes = {"views": _metric_node()}
    ctx.parent_map = {"views": ["test.fact"]}
    return ctx


def _decomposed() -> DecomposedMetricInfo:
    return DecomposedMetricInfo(
        metric_node=_metric_node(),
        components=[
            MetricComponent(
                name="views_sum",
                expression="views",
                aggregation="SUM",
                rule=AggregationRule(type=Aggregability.FULL),
            ),
        ],
        aggregability=Aggregability.FULL,
        combiner=QUERY,
        derived_ast=parse(QUERY),
    )


def test_filter_dimension_on_same_cube_column_is_selected_once():
    """
    The metric's required dimension and a filter can name one column through
    different nodes; the cube table still selects that column once.
    """
    ctx = _context(
        dimensions=["test.geo.rollup_code", "test.fact.rollup_code"],
        filter_dimensions={"test.fact.rollup_code"},
    )

    grain_group = build_synthetic_grain_group(ctx, {"views": _decomposed()}, _cube())

    assert_sql_equal(
        str(grain_group.query),
        """
        SELECT geo_rollup_code AS rollup_code, views_sum
        FROM cube_table
        """,
    )
    assert grain_group.grain == ["rollup_code"]
    assert [
        (col.name, col.semantic_name)
        for col in grain_group.columns
        if col.semantic_type == "dimension"
    ] == [("rollup_code", "test.geo.rollup_code")]


def test_filter_on_same_cube_column_still_filters_on_it():
    """The dropped duplicate still resolves when the filter is applied."""
    ctx = _context(
        dimensions=["test.geo.rollup_code", "test.fact.rollup_code"],
        filter_dimensions={"test.fact.rollup_code"},
    )
    ctx.dimension_filters = ["test.fact.rollup_code = 'country'"]

    grain_group = build_synthetic_grain_group(ctx, {"views": _decomposed()}, _cube())

    assert_sql_equal(
        str(grain_group.query),
        """
        SELECT geo_rollup_code AS rollup_code, views_sum
        FROM cube_table
        WHERE geo_rollup_code = 'country'
        """,
    )


def test_output_dimension_names_the_column_when_the_filter_comes_first():
    """The column is reported as the output dimension, whatever the order."""
    ctx = _context(
        dimensions=["test.fact.rollup_code", "test.geo.rollup_code"],
        filter_dimensions={"test.fact.rollup_code"},
    )

    grain_group = build_synthetic_grain_group(ctx, {"views": _decomposed()}, _cube())

    assert grain_group.grain == ["rollup_code"]
    assert [
        (col.name, col.semantic_name)
        for col in grain_group.columns
        if col.semantic_type == "dimension"
    ] == [("rollup_code", "test.geo.rollup_code")]


DISTINCT_QUERY = "SELECT COUNT(DISTINCT customer_id) FROM test.orders"


def test_distinct_grain_column_and_dimension_with_one_short_name():
    """
    A fused cube holds the dimension test.owner.customer_id and the grain
    column of COUNT(DISTINCT customer_id) on test.orders. Both have the short
    name customer_id. The dimension must read the owner column, and the
    distinct count must read the grain column.
    """
    metric_node = cast(
        Node,
        SimpleNamespace(
            name="buyers",
            type=NodeType.METRIC,
            current=SimpleNamespace(
                query=DISTINCT_QUERY,
                columns=[SimpleNamespace(type=DoubleType())],
            ),
        ),
    )
    ctx = BuildContext(
        session=SimpleNamespace(),
        metrics=["buyers"],
        dimensions=["test.owner.customer_id"],
        dialect=Dialect.DRUID,
    )
    ctx.nodes = {"buyers": metric_node}
    ctx.parent_map = {"buyers": ["test.orders"]}
    decomposed = DecomposedMetricInfo(
        metric_node=metric_node,
        components=[
            MetricComponent(
                name="customer_id",
                expression="customer_id",
                aggregation=None,
                rule=AggregationRule(
                    type=Aggregability.LIMITED,
                    level=["customer_id"],
                ),
            ),
        ],
        aggregability=Aggregability.LIMITED,
        combiner=DISTINCT_QUERY,
        derived_ast=parse(DISTINCT_QUERY),
    )
    cube = SimpleNamespace(
        name="test.cube",
        availability=SimpleNamespace(table="cube_table"),
        materializations=[
            SimpleNamespace(
                config={
                    "combiners": [
                        {
                            "columns": [
                                {
                                    "name": "customer_id",
                                    "column": "customer_id",
                                    "semantic_entity": "test.owner.customer_id",
                                    "semantic_type": "dimension",
                                },
                                {
                                    "name": "orders_customer_id",
                                    "column": "customer_id",
                                    "semantic_entity": "test.orders.customer_id",
                                    "semantic_type": "dimension",
                                },
                            ],
                        },
                    ],
                },
            ),
        ],
    )

    grain_group = build_synthetic_grain_group(ctx, {"buyers": decomposed}, cube)

    assert_sql_equal(
        str(grain_group.query),
        """
        SELECT customer_id, orders_customer_id
        FROM cube_table
        """,
    )
    assert grain_group.component_aliases == {"customer_id": "orders_customer_id"}
