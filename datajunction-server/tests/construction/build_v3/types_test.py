"""
Tests for types.py in build_v3.
"""

from unittest.mock import MagicMock
from itertools import permutations
from types import SimpleNamespace
from typing import cast

import duckdb
import pytest
import sqlglot

from datajunction_server.construction.build_v3.dimensions import (
    _register_pushdown_into_upstream,
)

from datajunction_server.construction.build_v3.types import (
    BuildContext,
    DimensionUse,
    DecomposedMetricInfo,
    GrainGroup,
    MetricGroup,
    snapshot_node_versions,
)
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.models.decompose import Aggregability
from datajunction_server.models.node_type import NodeType


@pytest.mark.parametrize(
    "uses",
    list(
        permutations(
            [DimensionUse.FILTER, DimensionUse.AGGREGATE_INPUT, DimensionUse.WINDOW],
        ),
    )
    + list(
        permutations(
            [DimensionUse.FILTER, DimensionUse.AGGREGATE_INPUT, DimensionUse.REQUIRED],
        ),
    ),
)
def test_output_requirements_win_independently_of_discovery_order(uses):
    ctx = BuildContext(session=None, metrics=[], dimensions=[])
    dimension = "test.date.day[order]"
    for use in uses:
        ctx.require_dimension(dimension, use)
    assert ctx.output_dimensions == [dimension]
    assert ctx.input_dimensions == set()
    assert ctx.dimension_uses[dimension] == set(uses)


def test_input_requirements_stay_hidden_and_preserve_distinct_roles():
    ctx = BuildContext(session=None, metrics=[], dimensions=["test.date.day[order]"])
    ctx.require_dimension("test.date.day[order]", DimensionUse.FILTER)
    ctx.require_dimension("test.date.day[registration]", DimensionUse.FILTER)
    ctx.require_dimension("test.date.day[registration]", DimensionUse.AGGREGATE_INPUT)
    assert ctx.output_dimensions == ["test.date.day[order]"]
    assert ctx.input_dimensions == {"test.date.day[registration]"}


def test_filter_scope_preserves_output_and_aggregate_input_requirements():
    ctx = BuildContext(session=None, metrics=[], dimensions=["test.fact.requested"])
    ctx.require_dimension("test.fact.requested", DimensionUse.FILTER)
    ctx.require_dimension("test.fact.required", DimensionUse.REQUIRED)
    ctx.require_dimension("test.fact.old_filter", DimensionUse.FILTER)
    ctx.require_dimension("test.fact.value", DimensionUse.AGGREGATE_INPUT)
    ctx.require_dimension("test.fact.value", DimensionUse.FILTER)

    scoped = ctx.for_filters(("test.fact.new_filter = 1",))

    assert scoped.output_dimensions == ["test.fact.requested", "test.fact.required"]
    assert scoped.input_dimensions == {"test.fact.value", "test.fact.new_filter"}
    assert "test.fact.old_filter" not in scoped.dimensions
    assert scoped.dimension_uses["test.fact.required"] == {DimensionUse.REQUIRED}
    assert scoped.dimension_uses["test.fact.value"] == {DimensionUse.AGGREGATE_INPUT}
    assert ctx.dimension_uses["test.fact.value"] == {
        DimensionUse.AGGREGATE_INPUT,
        DimensionUse.FILTER,
    }
    assert "test.fact.new_filter" not in ctx.dimensions


@pytest.mark.parametrize("warm_cache", [False, True])
@pytest.mark.parametrize("first_country", ["US", "CA"])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT amount FROM test.source AS a "
        "UNION ALL SELECT amount FROM test.source AS b",
        "SELECT a.amount + b.amount AS amount FROM test.source AS a "
        "JOIN test.source AS b ON a.country = b.country",
    ],
    ids=["union", "self_join"],
)
def test_upstream_filter_pushdown_does_not_change_sibling_scans(
    query,
    first_country,
    warm_cache,
):
    source = cast(Node, SimpleNamespace(name="test.source", type=NodeType.SOURCE))
    fact = cast(
        Node,
        SimpleNamespace(
            name="test.fact",
            type=NodeType.TRANSFORM,
            current=SimpleNamespace(query=query),
        ),
    )
    ctx = BuildContext(
        session=None,
        metrics=[],
        dimensions=[],
        nodes={source.name: source, fact.name: fact},
        parent_map={fact.name: [source.name]},
    )
    if warm_cache:
        ctx.get_parsed_query(fact)

    def filtered_query(country):
        scoped = ctx.for_filters((f"test.geo.country = '{country}'",))
        assert _register_pushdown_into_upstream(
            scoped,
            fact,
            "test.geo.country",
            [(source, "country")],
        )
        return scoped.get_parsed_query(fact)

    first = filtered_query(first_country)
    sibling = ctx.for_filters(()).get_parsed_query(fact)
    other_country = "CA" if first_country == "US" else "US"
    other = filtered_query(other_country)

    with duckdb.connect() as conn:
        conn.execute("CREATE SCHEMA test")
        conn.execute("CREATE TABLE test.source(amount INT, country VARCHAR)")
        conn.execute("INSERT INTO test.source VALUES (10, 'US'), (20, 'CA')")

        def total(query_ast):
            sql = sqlglot.transpile(str(query_ast), read="spark", write="duckdb")[0]
            return conn.execute(f"SELECT SUM(amount) FROM ({sql})").fetchone()[0]

        expected = {"US": 20, "CA": 40}
        assert total(first) == expected[first_country]
        assert total(sibling) == 60
        assert total(other) == expected[other_country]
        assert total(ctx.get_parsed_query(fact)) == 60


def _versioned_node() -> tuple[Node, NodeRevision]:
    node = Node(
        name="ns.fact",
        type=NodeType.TRANSFORM,
        created_by_id=1,
        current_version="v1.0",
    )
    revision = NodeRevision(
        name="ns.fact",
        type=NodeType.TRANSFORM,
        created_by_id=1,
        version="v1.0",
        node_id=1,
    )
    node.current = revision
    return node, revision


def test_snapshot_node_versions_reads_loaded_revisions():
    node, _ = _versioned_node()

    assert snapshot_node_versions({node.name: node}) == {"ns.fact": "v1.0"}


def test_snapshot_node_versions_returns_unknown_for_unloaded_attributes():
    node, revision = _versioned_node()
    node.__dict__.pop("current")
    assert snapshot_node_versions({node.name: node}) == {}

    node.current = revision
    revision.__dict__.pop("version")
    assert snapshot_node_versions({node.name: node}) == {"ns.fact": "v1.0"}

    revision.__dict__["version"] = "v2.0"
    assert snapshot_node_versions({node.name: node}) == {}

    node.__dict__.pop("current_version")
    revision.__dict__.pop("version")
    assert snapshot_node_versions({node.name: node}) == {}


class TestDecomposedMetricInfo:
    """Tests for DecomposedMetricInfo."""

    def test_is_fully_decomposable_all_full(self):
        """Test is_fully_decomposable when all components are FULL."""
        # Create mock components with FULL aggregability
        component1 = MagicMock()
        component1.rule = MagicMock()
        component1.rule.type = Aggregability.FULL

        component2 = MagicMock()
        component2.rule = MagicMock()
        component2.rule.type = Aggregability.FULL

        # Create DecomposedMetricInfo
        metric_node = MagicMock()
        derived_ast = MagicMock()
        derived_ast.select.projection = [MagicMock()]

        info = DecomposedMetricInfo(
            metric_node=metric_node,
            components=[component1, component2],
            aggregability=Aggregability.FULL,
            combiner="SUM(x) + SUM(y)",
            derived_ast=derived_ast,
        )

        assert info.is_fully_decomposable is True

    def test_is_fully_decomposable_with_limited(self):
        """Test is_fully_decomposable when one component is LIMITED."""
        # Create mock components with mixed aggregability
        component1 = MagicMock()
        component1.rule = MagicMock()
        component1.rule.type = Aggregability.FULL

        component2 = MagicMock()
        component2.rule = MagicMock()
        component2.rule.type = Aggregability.LIMITED

        metric_node = MagicMock()
        derived_ast = MagicMock()
        derived_ast.select.projection = [MagicMock()]

        info = DecomposedMetricInfo(
            metric_node=metric_node,
            components=[component1, component2],
            aggregability=Aggregability.LIMITED,
            combiner="SUM(x) / NULLIF(COUNT(DISTINCT y), 0)",
            derived_ast=derived_ast,
        )

        assert info.is_fully_decomposable is False

    def test_is_fully_decomposable_with_none(self):
        """Test is_fully_decomposable when one component is NONE."""
        component1 = MagicMock()
        component1.rule = MagicMock()
        component1.rule.type = Aggregability.NONE

        metric_node = MagicMock()
        derived_ast = MagicMock()
        derived_ast.select.projection = [MagicMock()]

        info = DecomposedMetricInfo(
            metric_node=metric_node,
            components=[component1],
            aggregability=Aggregability.NONE,
            combiner="RANK()",
            derived_ast=derived_ast,
        )

        assert info.is_fully_decomposable is False


class TestMetricGroup:
    """Tests for MetricGroup."""

    def test_overall_aggregability_all_full(self):
        """Test overall_aggregability when all metrics are FULL."""
        decomposed1 = MagicMock()
        decomposed1.aggregability = Aggregability.FULL

        decomposed2 = MagicMock()
        decomposed2.aggregability = Aggregability.FULL

        parent_node = MagicMock()
        group = MetricGroup(
            parent_node=parent_node,
            decomposed_metrics=[decomposed1, decomposed2],
        )

        assert group.overall_aggregability == Aggregability.FULL

    def test_overall_aggregability_with_limited(self):
        """Test overall_aggregability when one metric is LIMITED."""
        decomposed1 = MagicMock()
        decomposed1.aggregability = Aggregability.FULL

        decomposed2 = MagicMock()
        decomposed2.aggregability = Aggregability.LIMITED

        parent_node = MagicMock()
        group = MetricGroup(
            parent_node=parent_node,
            decomposed_metrics=[decomposed1, decomposed2],
        )

        assert group.overall_aggregability == Aggregability.LIMITED

    def test_overall_aggregability_with_none(self):
        """Test overall_aggregability when one metric is NONE."""
        decomposed1 = MagicMock()
        decomposed1.aggregability = Aggregability.FULL

        decomposed2 = MagicMock()
        decomposed2.aggregability = Aggregability.NONE

        parent_node = MagicMock()
        group = MetricGroup(
            parent_node=parent_node,
            decomposed_metrics=[decomposed1, decomposed2],
        )

        # NONE is the worst, so it should return NONE
        assert group.overall_aggregability == Aggregability.NONE


class TestGrainGroup:
    """Tests for GrainGroup."""

    def test_grain_key(self):
        """Test grain_key property returns correct tuple."""
        parent_node = MagicMock()
        parent_node.name = "v3.order_details"

        component = MagicMock()
        metric_node = MagicMock()

        group = GrainGroup(
            parent_node=parent_node,
            aggregability=Aggregability.LIMITED,
            grain_columns=["customer_id", "product_id"],  # Unsorted on purpose
            components=[(metric_node, component)],
        )

        key = group.grain_key
        assert key == (
            "v3.order_details",
            Aggregability.LIMITED,
            ("customer_id", "product_id"),  # Should be sorted
        )

    def test_grain_key_with_full_aggregability(self):
        """Test grain_key with FULL aggregability (empty grain)."""
        parent_node = MagicMock()
        parent_node.name = "v3.page_views"

        component = MagicMock()
        metric_node = MagicMock()

        group = GrainGroup(
            parent_node=parent_node,
            aggregability=Aggregability.FULL,
            grain_columns=[],  # FULL means no extra grain columns
            components=[(metric_node, component)],
        )

        key = group.grain_key
        assert key == ("v3.page_views", Aggregability.FULL, ())

    def test_grain_key_sorting(self):
        """Test that grain_key sorts grain_columns."""
        parent_node = MagicMock()
        parent_node.name = "v3.facts"

        component = MagicMock()
        metric_node = MagicMock()

        group = GrainGroup(
            parent_node=parent_node,
            aggregability=Aggregability.LIMITED,
            grain_columns=["z_col", "a_col", "m_col"],
            components=[(metric_node, component)],
        )

        key = group.grain_key
        # Grain columns should be sorted alphabetically
        assert key[2] == ("a_col", "m_col", "z_col")
