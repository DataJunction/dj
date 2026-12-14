"""A filter and a required dimension on one cube column select it once."""

from types import SimpleNamespace

from datajunction_server.construction.build_v3.cube_matcher import (
    build_synthetic_grain_group,
)
from datajunction_server.construction.build_v3.types import (
    BuildContext,
    DecomposedMetricInfo,
)
from datajunction_server.models.decompose import (
    Aggregability,
    AggregationRule,
    MetricComponent,
)
from datajunction_server.models.dialect import Dialect
from datajunction_server.models.node import NodeType
from datajunction_server.sql.parsing.backends.antlr4 import parse
from datajunction_server.sql.parsing.types import DoubleType

QUERY = "SELECT SUM(views) FROM test.fact"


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
        dimensions=dimensions,
        dialect=Dialect.DRUID,
    )
    ctx.filter_dimensions = filter_dimensions
    ctx.nodes = {
        "views": SimpleNamespace(
            name="views",
            type=NodeType.METRIC,
            current=SimpleNamespace(
                query=QUERY,
                columns=[SimpleNamespace(type=DoubleType())],
            ),
        ),
    }
    ctx.parent_map = {"views": ["test.fact"]}
    return ctx


def _decomposed() -> DecomposedMetricInfo:
    return DecomposedMetricInfo(
        metric_node=SimpleNamespace(
            name="views",
            type=NodeType.METRIC,
            current=SimpleNamespace(
                query=QUERY,
                columns=[SimpleNamespace(type=DoubleType())],
            ),
        ),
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

    assert (
        str(grain_group.query)
        == "SELECT  geo_rollup_code rollup_code,\n\tviews_sum \n FROM cube_table\n"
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

    assert str(grain_group.query) == (
        "SELECT  geo_rollup_code rollup_code,\n\tviews_sum \n"
        " FROM cube_table \n WHERE  geo_rollup_code = 'country'\n"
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
