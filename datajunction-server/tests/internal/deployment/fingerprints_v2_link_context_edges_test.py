"""Cover SQL link parsing and implicit dimension routes."""

from types import SimpleNamespace

import pytest

from datajunction_server.models.deployment import (
    ColumnSpec,
    DimensionJoinLinkSpec,
    DimensionReferenceLinkSpec,
    DimensionSpec,
    MetricSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.semantic_fingerprints import v2_dependencies
from datajunction_server.semantic_fingerprints.v2 import (
    ComponentKey,
    SemanticGraphSnapshot,
)
from datajunction_server.semantic_fingerprints.v2_dependencies import (
    _implicit_dimension_link_context,
    _join_column_type,
    _join_columns,
    _opaque_dimension_output_dependencies,
    build_component_definitions,
)
from datajunction_server.sql.parsing.backends.antlr4 import SqlBaseParser


def _source(name, columns, *, links=()):
    return SourceSpec(
        name=name,
        catalog="warehouse",
        schema_="sales",
        table=name.rsplit(".", 1)[-1],
        columns=[ColumnSpec(name=column, type=kind) for column, kind in columns],
        dimension_links=list(links),
    )


def _dimension(name, columns, *, links=()):
    return DimensionSpec(
        name=name,
        query="SELECT 1",
        columns=[ColumnSpec(name=column, type=kind) for column, kind in columns],
        dimension_links=list(links),
    )


def _query(sql):
    return TransformSpec(name="ns.probe", query=sql).query_ast


def test_invalid_nested_column_type_is_unavailable():
    assert _join_column_type("not_a_datajunction_type") is None


def test_opaque_dimension_outputs_ignore_unmatched_references():
    region = _dimension("ns.region", [("name", "string")])

    assert _opaque_dimension_output_dependencies(
        ["ns.source.id", "ns.region.name.city"],
        {"ns.region": region},
    ) == [
        (
            "opaque_dimension_output:ns.region:name",
            ComponentKey("ns.region", "output", "name"),
        ),
    ]


def test_join_columns_bind_reference_links_and_cache_parsed_joins():
    reference = DimensionReferenceLinkSpec(
        node_column="region_id",
        dimension="ns.region.id",
    )
    assert _join_columns("ns.fact", "ns.region", reference, {}) == (
        {("ns.fact", "region_id"), ("ns.region", "id")},
        True,
    )

    link = DimensionJoinLinkSpec(
        dimension_node="ns.region",
        join_on="ns.fact.region_id = ns.region.id",
    )
    cache = {}
    expected = ({("ns.fact", "region_id"), ("ns.region", "id")}, True)
    assert _join_columns("ns.fact", "ns.region", link, cache) == expected
    assert _join_columns("ns.fact", "ns.region", link, cache) == expected


def test_join_columns_reject_lossy_parser_tokens(monkeypatch):
    token = SimpleNamespace(type=SqlBaseParser.FILTER)
    tree = SimpleNamespace(
        parser=SimpleNamespace(
            getTokenStream=lambda: SimpleNamespace(tokens=[token]),
        ),
    )
    monkeypatch.setattr(v2_dependencies, "cached_definition_tree", lambda *_: tree)
    link = DimensionJoinLinkSpec(
        dimension_node="ns.region",
        join_on="ns.fact.id = ns.region.id",
    )

    assert _join_columns("ns.fact", "ns.region", link, {}) == (set(), False)


@pytest.mark.parametrize(
    ("join_on", "join_type", "parsed"),
    [
        (None, "left", False),
        (None, "cross", True),
        ("(", "left", False),
        ("EXISTS (SELECT 1 FROM ns.other)", "left", False),
        ("ns.other.id = ns.region.id", "left", False),
        ("1 = 1", "left", False),
    ],
)
def test_join_columns_fail_closed_for_unusable_join_clauses(
    join_on,
    join_type,
    parsed,
):
    link = DimensionJoinLinkSpec(
        dimension_node="ns.region",
        join_on=join_on,
        join_type=join_type,
    )

    assert _join_columns("ns.fact", "ns.region", link, {}) == (set(), parsed)


def _route_specs(*, missing_link=False):
    target = _dimension("ns.region", [("id", "bigint"), ("name", "string")])
    bridge = _dimension(
        "ns.bridge",
        [("id", "bigint"), ("region_id", "bigint")],
        links=[
            DimensionJoinLinkSpec(
                dimension_node="ns.region",
                join_on="ns.bridge.region_id = ns.region.id",
            ),
        ],
    )
    fact_links = [
        DimensionJoinLinkSpec(
            dimension_node="ns.absent" if missing_link else "ns.bridge",
            join_on="ns.fact.bridge_id = ns.bridge.id",
        ),
    ]
    if not missing_link:
        fact_links.append(
            DimensionJoinLinkSpec(
                dimension_node="ns.region",
                join_on="ns.fact.region_id = ns.region.id",
            ),
        )
    fact = _source(
        "ns.fact",
        [
            ("bridge_id", "bigint"),
            ("region_id", "bigint"),
            ("amount", "double"),
        ],
        links=fact_links,
    )
    return {"ns.fact": fact, "ns.bridge": bridge, "ns.region": target}


def test_implicit_dimension_routes_follow_link_chains_and_narrow_join_keys():
    specs = _route_specs()
    specs["ns.input"] = TransformSpec(
        name="ns.input",
        query="SELECT bridge_id FROM ns.fact",
    )
    contracts, dependencies, unresolved = _implicit_dimension_link_context(
        _query("SELECT 1 FROM ns.input"),
        specs,
        references=("plain", "ns.region.name"),
        relation_references=("ns.input",),
        relation_cache={"ns.input": (frozenset({"ns.fact"}), False)},
        ancestry_cache={"ns.fact": frozenset({"ns.fact"})},
        narrow_dependencies=True,
    )

    assert not unresolved
    assert {(item["source"], item["target"]) for item in contracts} == {
        ("ns.bridge", "ns.region"),
        ("ns.fact", "ns.bridge"),
        ("ns.fact", "ns.region"),
    }
    assert {
        (label, key.node, key.field)
        for label, key in dependencies
        if label.startswith("implicit_join_key:")
    } == {
        ("implicit_join_key:ns.fact.bridge_id", "ns.fact", "bridge_id"),
        ("implicit_join_key:ns.fact.region_id", "ns.fact", "region_id"),
        ("implicit_join_key:ns.bridge.id", "ns.bridge", "id"),
        ("implicit_join_key:ns.bridge.region_id", "ns.bridge", "region_id"),
        ("implicit_join_key:ns.region.id", "ns.region", "id"),
    }


def test_implicit_dimension_context_handles_absent_targets_and_no_references():
    specs = _route_specs(missing_link=True)
    query = _query("SELECT 1 FROM ns.fact")

    assert _implicit_dimension_link_context(None, specs) == ([], [], False)
    assert _implicit_dimension_link_context(
        query,
        specs,
        references=("plain",),
    ) == ([], [], False)

    contracts, dependencies, unresolved = _implicit_dimension_link_context(
        query,
        specs,
        references=("ns.region.name",),
        relation_references=("ns.fact",),
    )
    assert unresolved
    assert contracts[0]["unresolved_target"] == "ns.region"
    assert dependencies[0] == (
        "implicit_dimension:ns.region",
        ComponentKey("ns.region", "calculation"),
    )


@pytest.mark.parametrize(
    ("relation_cache", "relation_references"),
    [
        ({"ns.input": (frozenset(), True)}, ("ns.input",)),
        ({"ns.input": (frozenset({"ns.missing"}), False)}, ("ns.input",)),
        ({}, ("ns.missing",)),
        ({}, ("ns.ghost",)),
        ({}, ()),
    ],
)
def test_implicit_dimension_ancestry_fails_closed(
    relation_cache,
    relation_references,
    monkeypatch,
):
    specs = _route_specs()
    specs["ns.input"] = TransformSpec(name="ns.input", query="SELECT 1")
    resolve = v2_dependencies._resolve_node_name
    monkeypatch.setattr(
        v2_dependencies,
        "_resolve_node_name",
        lambda reference, current_specs: (
            "ns.ghost" if reference == "ns.ghost" else resolve(reference, current_specs)
        ),
    )
    _, _, unresolved = _implicit_dimension_link_context(
        _query("SELECT 1 FROM ns.fact"),
        specs,
        references=("ns.region.name",),
        relation_references=relation_references,
        relation_cache=relation_cache,
    )

    assert unresolved


def test_implicit_dimension_ancestry_detects_cycles():
    specs = _route_specs()
    specs["ns.first"] = TransformSpec(name="ns.first", query="SELECT 1")
    specs["ns.second"] = TransformSpec(name="ns.second", query="SELECT 1")

    _, _, unresolved = _implicit_dimension_link_context(
        _query("SELECT 1 FROM ns.fact"),
        specs,
        references=("ns.region.name",),
        relation_references=("ns.first",),
        relation_cache={
            "ns.first": (frozenset({"ns.second"}), False),
            "ns.second": (frozenset({"ns.first"}), False),
        },
    )

    assert unresolved


def test_component_build_reuses_link_graph_and_refreshes_it_per_snapshot(monkeypatch):
    specs = _route_specs()
    specs["ns.grouped"] = TransformSpec(
        name="ns.grouped",
        query="SELECT ns.region.name, SUM(amount) FROM ns.fact GROUP BY ns.region.name",
    )
    specs["ns.metric"] = MetricSpec(
        name="ns.metric",
        query="SELECT SUM(amount) FROM ns.fact WHERE ns.region.name = 'north'",
    )
    build_graph = v2_dependencies._dimension_link_graph
    graphs = []
    monkeypatch.setattr(
        v2_dependencies,
        "_dimension_link_graph",
        lambda current: graphs.append(build_graph(current)) or graphs[-1],
    )
    before = build_component_definitions(SemanticGraphSnapshot(specs))[0]
    assert len(graphs) == 1

    changed = dict(specs)
    fact = changed["ns.fact"]
    links = list(fact.dimension_links)
    links[1] = links[1].model_copy(
        update={"join_on": "ns.fact.bridge_id = ns.region.id"},
    )
    changed["ns.fact"] = fact.model_copy(
        update={"dimension_links": links},
    )
    after = build_component_definitions(SemanticGraphSnapshot(changed))[0]
    key = ComponentKey("ns.grouped", "opaque").token

    assert len(graphs) == 2
    assert before[key].payload != after[key].payload
