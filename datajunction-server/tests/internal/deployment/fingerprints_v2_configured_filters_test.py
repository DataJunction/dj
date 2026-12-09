"""Filter dependencies retain join roles and reject untracked table reads."""

import pytest

from datajunction_server.models.deployment import ColumnSpec, DimensionJoinLinkSpec
from datajunction_server.models.filter_requirements import FilterRequirement
from datajunction_server.semantic_fingerprints import v2_configured
from tests.internal.deployment.fingerprints_v2_configured_test import (
    compare,
    evaluate,
    specs,
)


@pytest.mark.parametrize("has_role_named_column", [False, True])
@pytest.mark.parametrize("consumer", ["cube", "metric"])
def test_role_filter_tracks_selected_join(has_role_named_column, consumer):
    nodes = specs()
    fact = nodes["ns.fact"]
    if has_role_named_column:
        fact.columns.append(ColumnSpec(name="home", type="string"))
    home_link = DimensionJoinLinkSpec(
        dimension_node="ns.country",
        join_on="ns.fact.country_id = ns.country.id",
        role="home",
    )
    fact.dimension_links.append(home_link)
    predicate = "ns.country.name[home] = 'US'"
    name = "ns.by_country" if consumer == "cube" else "ns.total"
    if consumer == "cube":
        nodes[name].filters = [predicate]
    else:
        nodes[name].required_filters = [
            FilterRequirement(dimension=["ns.country.name[home]"], default=predicate),
        ]
    before = evaluate(nodes)
    assert before.nodes[name].full.digest is not None

    if has_role_named_column:
        fact.columns[-1].type = "bigint"
        assert compare(before, evaluate(nodes), name) == "unchanged"

    home_link.join_on = "ns.fact.region_id = ns.country.id"
    after = evaluate(nodes)
    assert after.nodes[name].full.digest is not None
    assert compare(before, after, name) == "changed"


@pytest.mark.parametrize(
    "predicate,expected",
    [
        (
            "ns.country.name[home] = ns.country.name "
            "AND ns.country.name[customer->home] = 'US' AND home = 'CA'",
            {
                "ns.country.name[home]",
                "ns.country.name[customer->home]",
                "ns.country.name",
                "home",
            },
        ),
        ("ns.fact.amount[1] > 0", {"ns.fact.amount"}),
        ("(ns.fact.amount + 1)[1] > 0", {"ns.fact.amount"}),
        (
            "ns.fact.values[ns.fact.debug] > 0",
            {"ns.fact.values", "ns.fact.debug"},
        ),
    ],
)
def test_filter_references_preserve_roles_and_cache_parsing(
    monkeypatch,
    predicate,
    expected,
):
    original_parse = v2_configured.parse
    calls = []

    def parse_once(sql):
        calls.append(sql)
        return original_parse(sql)

    monkeypatch.setattr(v2_configured, "parse", parse_once)
    cache = {}
    for _ in range(2):
        assert v2_configured._filter_columns([predicate], cache) == (expected, True)
    assert len(calls) == 1


def test_dynamic_array_index_retains_its_column_dependency():
    nodes = specs()
    nodes["ns.fact"].columns.append(ColumnSpec(name="values", type="array<bigint>"))
    nodes["ns.by_country"].filters = ["ns.fact.values[ns.fact.debug] > 0"]
    before = evaluate(nodes)
    assert before.nodes["ns.by_country"].full.digest is not None
    nodes["ns.fact"].columns[1].type = "int"
    assert compare(before, evaluate(nodes), "ns.by_country") == "changed"


@pytest.mark.parametrize(
    "predicate",
    [
        "EXISTS (SELECT 1 FROM ns.allowed)",
        "ns.country.id IN (SELECT ns.allowed.id FROM ns.allowed)",
        "ns.country.id = (SELECT MAX(ns.allowed.id) FROM ns.allowed)",
    ],
)
def test_subquery_filter_is_indeterminate(predicate):
    nodes = specs()
    nodes["ns.allowed"] = nodes["ns.country"].model_copy(update={"name": "ns.allowed"})
    nodes["ns.by_country"].filters = [predicate]
    before = evaluate(nodes)
    nodes["ns.allowed"].query += " WHERE id > 0"
    after = evaluate(nodes)

    assert before.nodes["ns.by_country"].full.digest is None
    assert after.nodes["ns.by_country"].full.digest is None
    assert compare(before, after, "ns.by_country") == "indeterminate"
    assert compare(before, after, "ns.total") == "unchanged"
