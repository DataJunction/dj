"""Configured uses retain their route and operand bindings through normalization."""

import pytest

from datajunction_server.models.deployment import (
    ColumnSpec,
    DimensionJoinLinkSpec,
    MetricSpec,
)
from datajunction_server.models.filter_requirements import FilterRequirement
from tests.internal.deployment.configured_fingerprint_specs import (
    configured_graph_specs,
)
from tests.internal.deployment.fingerprints_v2_configured_test import compare, evaluate


def _two_routes(*, indirect=False, distinct_values=False):
    nodes = configured_graph_specs()
    if distinct_values:
        nodes["ns.region"].query = "SELECT id, UPPER(name) AS name FROM ns.lookup"
    nodes["ns.fact"].dimension_links = []
    for dimension, key in (("country", "country_id"), ("region", "region_id")):
        target = f"ns.{dimension}"
        if indirect:
            bridge = f"{target}_bridge"
            nodes[bridge] = nodes["ns.country"].model_copy(
                update={
                    "name": bridge,
                    "dimension_links": [
                        DimensionJoinLinkSpec(
                            dimension_node=target,
                            join_on=f"{bridge}.id = {target}.id",
                        ),
                    ],
                },
                deep=True,
            )
            target = bridge
        nodes["ns.fact"].dimension_links.append(
            DimensionJoinLinkSpec(
                dimension_node=target,
                join_on=f"ns.fact.{key} = {target}.id",
            ),
        )
    nodes["ns.by_country"].dimensions = ["ns.country.name", "ns.region.name"]
    return nodes


@pytest.mark.parametrize("indirect", [False, True])
def test_fixed_grain_distinguishes_equal_outputs_on_different_routes(indirect):
    nodes = _two_routes(indirect=indirect)
    nodes["ns.total"].required_dimensions = nodes["ns.by_country"].dimensions
    nodes["ns.total"].fixed_grain = ["ns.country.name"]
    before = evaluate(nodes)
    nodes["ns.total"].fixed_grain = ["ns.region.name"]
    after = evaluate(nodes)
    for name in ("ns.total", "ns.by_country"):
        assert compare(before, after, name) == "changed"


@pytest.mark.parametrize("indirect", [False, True])
def test_filters_keep_equal_outputs_bound_to_their_routes(indirect):
    nodes = _two_routes(indirect=indirect)
    nodes["ns.by_country"].filters = [
        "ns.country.name = 'US' AND ns.region.name = 'CA'",
    ]
    before = evaluate(nodes)
    nodes["ns.by_country"].filters = [
        "ns.region.name = 'US' AND ns.country.name = 'CA'",
    ]
    assert compare(before, evaluate(nodes), "ns.by_country") == "changed"


@pytest.mark.parametrize("indirect", [False, True])
def test_swapping_join_routes_keeps_their_selected_outputs_attached(indirect):
    nodes = _two_routes(indirect=indirect, distinct_values=True)
    before = evaluate(nodes)
    for link in nodes["ns.fact"].dimension_links:
        link.join_on = (
            link.join_on.replace("country_id", "temporary_id")
            .replace("region_id", "country_id")
            .replace("temporary_id", "region_id")
        )
    assert compare(before, evaluate(nodes), "ns.by_country") == "changed"


def _derived_routes(*, nested=False):
    nodes = configured_graph_specs()
    nodes["ns.other_fact"] = nodes["ns.fact"].model_copy(
        update={
            "name": "ns.other_fact",
            "dimension_links": [
                DimensionJoinLinkSpec(
                    dimension_node="ns.country",
                    join_on="ns.other_fact.region_id = ns.country.id",
                ),
            ],
        },
    )
    nodes["ns.other"] = MetricSpec(
        name="ns.other",
        query="SELECT SUM(amount) FROM ns.other_fact",
    )
    left, right = "ns.total", "ns.other"
    if nested:
        for name, source in (("ns.left_value", left), ("ns.right_value", right)):
            nodes[name] = MetricSpec(name=name, query=f"SELECT {source} * 2")
        left, right = "ns.left_value", "ns.right_value"
    nodes["ns.delta"] = MetricSpec(
        name="ns.delta",
        query=f"SELECT {left} - {right}",
    )
    nodes["ns.by_country"].metrics = ["ns.delta"]
    return nodes, left, right


@pytest.mark.parametrize("nested", [False, True])
def test_derived_operand_order_uses_the_cube_configured_inputs(nested):
    nodes, left, right = _derived_routes(nested=nested)
    before = evaluate(nodes)
    nodes["ns.delta"].query = f"SELECT {right} - {left}"
    assert compare(before, evaluate(nodes), "ns.by_country") == "changed"


@pytest.mark.parametrize(
    "query",
    [
        "SELECT ns.total WHERE FALSE",
        "SELECT ns.total GROUP BY ns.total",
        "SELECT ns.total HAVING FALSE",
        "SELECT DISTINCT ns.total",
        "SELECT ns.total UNION ALL SELECT ns.total * 2",
        "SELECT ns.total LIMIT 0",
        "SELECT ns.total OFFSET 1",
        "SELECT ns.total ORDER BY ns.total",
    ],
)
def test_derived_query_clauses_are_not_discarded(query):
    nodes = configured_graph_specs()
    nodes["ns.derived"] = MetricSpec(
        name="ns.derived",
        query="SELECT ns.total WHERE TRUE",
    )
    nodes["ns.by_country"].metrics = ["ns.derived"]
    before = evaluate(nodes)
    nodes["ns.derived"].query = query
    after = evaluate(nodes)

    for name in ("ns.derived", "ns.by_country"):
        assert compare(before, after, name) == "changed"

    # The fallback must retain configured inputs as well as the full query.
    nodes["ns.total"].query = "SELECT SUM(amount) * 2 FROM ns.fact"
    changed_input = evaluate(nodes)
    for name in ("ns.derived", "ns.by_country"):
        assert compare(after, changed_input, name) == "changed"


@pytest.mark.parametrize("nested", [False, True])
def test_configured_bindings_ignore_renames_order_and_unused_outputs(nested):
    nodes, _, _ = _derived_routes(nested=nested)
    nodes["ns.total"].required_filters = [
        FilterRequirement(
            dimension=["ns.country.name"],
            default="ns.country.name = 'US'",
        ),
    ]
    before = evaluate(nodes)
    renamed = {}
    for node in reversed(list(nodes.values())):
        definition = node.model_dump_json()
        for old, new in (
            ("ns.total", "ns.zz_total"),
            ("ns.other", "ns.aa_other"),
            ("ns.country", "ns.renamed_country"),
        ):
            definition = definition.replace(old, new)
        item = type(node).model_validate_json(definition)
        renamed[item.rendered_name] = item
    renamed["ns.renamed_country"].query = "SELECT id, name, 1 AS unused FROM ns.lookup"
    renamed["ns.renamed_country"].columns.append(
        ColumnSpec(name="unused", type="bigint"),
    )
    assert compare(before, evaluate(renamed), "ns.by_country") == "unchanged"


@pytest.mark.parametrize(
    "failure",
    ["missing_dimension", "missing_route", "cyclic_route", "missing_type"],
)
def test_incomplete_binding_evidence_propagates_through_derived_inputs(failure):
    nodes, _, _ = _derived_routes(nested=True)
    nodes["ns.total"].required_dimensions = ["ns.country.name"]
    if failure == "missing_dimension":
        nodes["ns.total"].required_dimensions = ["ns.missing.name"]
    elif failure == "missing_route":
        nodes["ns.fact"].dimension_links = []
    elif failure == "cyclic_route":
        for source, target in (("country", "region"), ("region", "country")):
            nodes[f"ns.{source}"].dimension_links = [
                DimensionJoinLinkSpec(
                    dimension_node=f"ns.{target}",
                    join_on=f"ns.{source}.id = ns.{target}.id",
                ),
            ]
    else:
        nodes["ns.lookup"].columns[1].type = None
    graph = evaluate(nodes)
    for name in ("ns.total", "ns.left_value", "ns.delta", "ns.by_country"):
        assert graph.nodes[name].full.digest is None
        assert compare(graph, graph, name) == "indeterminate"
