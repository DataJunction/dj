"""Implicit dimension references preserve provider identity in SQL."""

import asyncio

import datajunction_server.database  # noqa: F401
from datajunction_server.models.deployment import (
    ColumnSpec,
    CubeSpec,
    DimensionJoinLinkSpec,
    DimensionSpec,
    MetricSpec,
    SourceSpec,
)
from datajunction_server.semantic_fingerprints.v2 import (
    SemanticGraphSnapshot,
    compare_components,
)
from datajunction_server.semantic_fingerprints.v2_configured import (
    compute_configured_v2_fingerprints,
)


def _specs(metric_query: str):
    fact = SourceSpec(
        name="ns.fact",
        catalog="warehouse",
        schema_="payroll",
        table="fact",
        columns=[
            ColumnSpec(name="left_id", type="bigint"),
            ColumnSpec(name="right_id", type="bigint"),
        ],
        dimension_links=[
            DimensionJoinLinkSpec(
                dimension_node="ns.left_dim",
                join_on="ns.fact.left_id = ns.left_dim.id",
            ),
            DimensionJoinLinkSpec(
                dimension_node="ns.right_dim",
                join_on="ns.fact.right_id = ns.right_dim.id",
            ),
        ],
    )
    left_source = SourceSpec(
        name="ns.left_source",
        catalog="warehouse",
        schema_="payroll",
        table="left_rates",
        columns=[
            ColumnSpec(name="id", type="bigint"),
            ColumnSpec(name="rate", type="double"),
        ],
        primary_key=["id"],
    )
    right_source = SourceSpec(
        name="ns.right_source",
        catalog="warehouse",
        schema_="payroll",
        table="right_rates",
        columns=[
            ColumnSpec(name="id", type="bigint"),
            ColumnSpec(name="rate", type="double"),
        ],
        primary_key=["id"],
    )
    left = DimensionSpec(
        name="ns.left_dim",
        query="SELECT id, rate FROM ns.left_source",
        columns=left_source.columns,
        primary_key=["id"],
    )
    right = DimensionSpec(
        name="ns.right_dim",
        query="SELECT id, rate FROM ns.right_source",
        columns=right_source.columns,
        primary_key=["id"],
    )
    metric = MetricSpec(name="ns.delta", query=metric_query)
    cube = CubeSpec(name="ns.delta_cube", metrics=["ns.delta"])
    nodes = (fact, left_source, right_source, left, right, metric, cube)
    return {node.rendered_name: node for node in nodes}


def _evaluate(specs):
    return asyncio.run(
        compute_configured_v2_fingerprints(
            SemanticGraphSnapshot(specs),
        ),
    )


def test_implicit_dimension_operands_keep_provider_identity():
    forward = _evaluate(
        _specs("SELECT SUM(ns.left_dim.rate - ns.right_dim.rate) FROM ns.fact"),
    )
    reverse = _evaluate(
        _specs("SELECT SUM(ns.right_dim.rate - ns.left_dim.rate) FROM ns.fact"),
    )

    for name in ("ns.delta", "ns.delta_cube"):
        assert (
            compare_components(forward.nodes[name].full, reverse.nodes[name].full)
            == "changed"
        )


def test_implicit_dimension_bindings_keep_relation_alias_normalization():
    qualified = _evaluate(
        _specs("SELECT SUM(ns.left_dim.rate - ns.right_dim.rate) FROM ns.fact"),
    )
    aliased = _evaluate(
        _specs(
            "SELECT SUM((ns.left_dim.rate - ns.right_dim.rate)) FROM ns.fact f",
        ),
    )

    for name in ("ns.delta", "ns.delta_cube"):
        assert (
            compare_components(qualified.nodes[name].full, aliased.nodes[name].full)
            == "unchanged"
        )
