"""Unsupported configured inputs keep fingerprints unknown."""

import asyncio

import pytest

from datajunction_server.models.deployment import (
    ColumnSpec,
    CubeSpec,
    DimensionJoinLinkSpec,
    Granularity,
    MetricSpec,
    NodeSpec,
    PartitionSpec,
    PartitionType,
    TransformSpec,
)
from datajunction_server.models.reaggregate import ReaggregateSpec
from datajunction_server.semantic_fingerprints import v2_configured as configured
from datajunction_server.semantic_fingerprints.v2 import (
    ComponentDefinition,
    ComponentKey,
    SemanticGraphSnapshot,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.exceptions import DJParseException
from tests.internal.deployment.fingerprints_v2_configured_test import evaluate, specs


def _parse_error(_):
    raise DJParseException("invalid SQL")


def test_resolution_and_contract_fallback(monkeypatch):
    nodes = specs()
    nodes["ns.total"].required_dimensions = ["ns.country.name"]
    assert configured._resolved_node("ns.fact.amount", nodes) == "ns.fact"
    assert configured._resolved_node("fact", nodes) == "ns.fact"
    assert configured._resolved_node("missing.column", nodes) is None
    assert configured._dimension_ref("amount", nodes) is None

    monkeypatch.setattr(
        MetricSpec,
        "canonical_required_dimensions",
        property(_parse_error),
    )
    assert configured._contract(nodes["ns.total"])["required_dimensions"] == [
        "ns.country.name",
    ]


def test_cube_contract_and_partition_references():
    partition = {"type": PartitionType.TEMPORAL, "granularity": Granularity.DAY}
    nodes = specs()
    cube = CubeSpec(
        name="ns.partitioned",
        metrics=["ns.total"],
        dimensions=["ns.country.name", "ns.missing.id"],
        columns=[
            ColumnSpec(name="ns.country.name"),
            *(
                ColumnSpec(name=name, partition=PartitionSpec(**partition))
                for name in ("ns.total", "ns.missing.id")
            ),
        ],
    )
    assert configured._contract(cube)["metrics"] == ["ns.total"]
    assert (
        configured._semantic_contract(
            cube,
            nodes,
            lambda reference: configured._ConfiguredBindings(nodes).reference(
                ("ns.fact",),
                reference,
            ),
        )
        is None
    )


def test_unresolved_fixed_grain_and_reaggregate_contracts():
    nodes = specs()
    nodes["ns.total"].fixed_grain = ["ns.missing.id"]
    assert (
        configured._semantic_contract(
            nodes["ns.total"],
            nodes,
            lambda reference: configured._ConfiguredBindings(nodes).reference(
                ("ns.fact",),
                reference,
            ),
        )
        is None
    )
    nodes["ns.total"].fixed_grain = None
    nodes["ns.total"].reaggregate = ReaggregateSpec.model_validate(
        {"rules": [{"dimension": "ns.missing.id", "fn": "last_value"}]},
    )
    assert (
        configured._semantic_contract(
            nodes["ns.total"],
            nodes,
            lambda reference: configured._ConfiguredBindings(nodes).reference(
                ("ns.fact",),
                reference,
            ),
        )
        is None
    )


@pytest.mark.parametrize(
    "query",
    ["SELECT ns.total + 1 FROM ns.fact", "SELECT ns.missing + 1"],
)
def test_derived_formula_rejects_unsupported_shapes_and_inputs(query):
    formula, dependencies = configured._derived_formula_contract(
        MetricSpec(name="ns.derived", query=query),
        specs(),
        {},
        (),
        inputs={},
    )
    assert "raw_query" in formula
    assert not dependencies


def test_derived_formula_canonicalizes_lists_and_preserves_parse_fallback(monkeypatch):
    nodes = specs()
    nodes.update(
        {
            name: MetricSpec(name=name, query=query)
            for name, query in (
                ("ns.base", "SELECT SUM(amount) FROM ns.fact"),
                ("ns.count", "SELECT COUNT(*) FROM ns.fact"),
            )
        },
    )
    metric = MetricSpec(name="ns.derived", query="SELECT COALESCE(ns.base, ns.count)")
    inputs = {
        name: ComponentKey(name, "demand_value", "context")
        for name in ("ns.base", "ns.count")
    }
    formula, dependencies = configured._derived_formula_contract(
        metric,
        nodes,
        {},
        (),
        inputs=inputs,
    )
    assert "ast" in formula
    expected = set(inputs.values())
    assert set(dependencies) == expected

    monkeypatch.setattr(MetricSpec, "query_ast", property(_parse_error))
    fallback, dependencies = configured._derived_formula_contract(
        metric,
        nodes,
        {},
        (ComponentKey("ns.base", "full"),),
        inputs={},
    )
    assert "raw_query" in fallback
    assert dependencies == (ComponentKey("ns.base", "full"),)


@pytest.mark.parametrize(
    "fallback",
    ["unbound", "unbound_route", "cached", "lossy", "missing_where"],
)
def test_semantic_filter_fallbacks_keep_the_original_text(monkeypatch, fallback):
    nodes = specs()
    text = "ns.country.name > 1"
    cache = None
    known_references = ("ns.country.name",)
    if fallback == "unbound":
        text = "ns.missing.id > 1"
        known_references = ()
    elif fallback == "cached":
        cache = {text: (frozenset(), False, None)}
    elif fallback == "lossy":
        monkeypatch.setattr(configured, "_has_lossy_sql_tokens", lambda _: True)
    elif fallback == "missing_where":
        query = nodes["ns.total"].query_ast
        monkeypatch.setattr(configured, "parse", lambda _: query)

    payload, dependencies = configured._semantic_filters(
        [text],
        nodes,
        known_references,
        cache,
        resolve_reference=lambda reference: (
            None
            if fallback == "unbound_route"
            else configured._ConfiguredBindings(
                nodes,
            ).reference(("ns.fact",), reference)
        ),
    )
    assert payload.values == (text,)
    assert not dependencies


@pytest.mark.parametrize(
    "nodes",
    [
        specs(),
        {
            "ns.a": TransformSpec(name="ns.a", query="SELECT * FROM ns.b"),
            "ns.b": TransformSpec(name="ns.b", query="SELECT * FROM ns.a"),
        },
        {"ns.a": TransformSpec(name="ns.a", query="SELECT * FROM ns.missing")},
        {
            "ns.a": TransformSpec(
                name="ns.a",
                query="WITH x AS (SELECT 1) SELECT * FROM x",
            ),
        },
        {"ns.a": TransformSpec(name="ns.a", query="")},
    ],
)
def test_ancestry_rejects_cycles_missing_parents_and_unusable_queries(nodes):
    name = "ns.total" if "ns.total" in nodes else "ns.a"
    assert configured._ancestors(name, nodes, {}) is None


def test_ancestry_caches_sources_and_parse_failures(monkeypatch):
    nodes = specs()
    nodes["ns.bad"] = TransformSpec(name="ns.bad", query="SELECT 1")
    cache = {}
    assert configured._ancestors("ns.fact", nodes, cache) == {"ns.fact"}
    monkeypatch.setattr(NodeSpec, "query_ast", property(_parse_error))
    assert configured._ancestors("ns.bad", nodes, cache) is None
    assert cache["ns.bad"] is None


@pytest.mark.parametrize(
    "query",
    [
        "SELECT ns.total / 2 FROM ns.fact",
        "WITH x AS (SELECT 1) SELECT ns.total / 2",
        "SELECT ns.total + (SELECT MAX(amount) FROM ns.fact)",
        "SELECT *",
        "SELECT ns.fact.amount + ns.total",
    ],
)
def test_derived_inputs_reject_queries_that_are_not_metric_formulas(query):
    metric = MetricSpec(name="ns.derived", query=query)
    assert configured._derived_inputs(metric, specs()) is None


def test_context_links_ignore_invalid_links_and_report_missing_targets():
    nodes = specs()
    nodes["ns.fact"].dimension_links = [object()]
    assert configured._context_link_index(nodes) == {}

    nodes = specs()
    index = configured._context_link_index(nodes)
    assert configured._context_links(
        {"ns.fact"},
        {("ns.fact", "")},
        nodes,
        index,
    ) == ([], True)
    nodes["ns.fact"].dimension_links = [
        DimensionJoinLinkSpec(
            dimension_node="ns.missing",
            join_on="ns.fact.country_id = ns.missing.id",
        ),
    ]
    routes, complete = configured._context_links(
        {"ns.fact"},
        {("ns.missing", "")},
        nodes,
        configured._context_link_index(nodes),
    )
    assert not routes and not complete


@pytest.mark.parametrize(
    "requested_role,missing_role,complete",
    [
        ("", "", False),
        ("", "other", True),
        (None, "other", False),
        ("home", "other", True),
        ("home", "home", False),
    ],
)
def test_dangling_link_with_compatible_role_makes_context_incomplete(
    requested_role,
    missing_role,
    complete,
):
    nodes = specs()
    nodes["ns.fact"].dimension_links[0].role = requested_role or None
    nodes["ns.fact"].dimension_links.append(
        DimensionJoinLinkSpec(
            dimension_node="ns.missing",
            join_on="ns.fact.region_id = ns.missing.id",
            role=missing_role or None,
        ),
    )

    routes, actual_complete = configured._context_links(
        {"ns.fact"},
        {("ns.country", requested_role)},
        nodes,
        configured._context_link_index(nodes),
    )

    assert actual_complete is complete
    assert bool(routes) is complete


@pytest.mark.parametrize(
    "requested_role,complete",
    [("", False), (None, True), ("home", True)],
)
def test_no_role_request_does_not_traverse_role_bearing_link(requested_role, complete):
    nodes = specs()
    nodes["ns.fact"].dimension_links[0].role = "home"

    routes, actual_complete = configured._context_links(
        {"ns.fact"},
        {("ns.country", requested_role)},
        nodes,
        configured._context_link_index(nodes),
    )

    assert actual_complete is complete
    assert bool(routes) is complete


def test_ambiguous_short_dimension_name_is_unknown():
    nodes = specs()
    nodes["other.country"] = nodes["ns.country"].model_copy(
        update={"name": "other.country"},
    )
    nodes["ns.total"].required_dimensions = ["country.name"]

    assert configured._resolved_node("country", nodes) is None
    assert configured._dimension_ref("country.name", nodes) is None
    assert configured._resolved_node("ns.country.name", nodes) == "ns.country"
    assert evaluate(nodes).nodes["ns.total"].full.digest is None


def test_bare_required_dimension_with_dotted_role_keeps_parent_qualification():
    nodes = specs()
    nodes["ns.country"].dimension_links = [
        DimensionJoinLinkSpec(
            dimension_node="ns.country",
            join_on="ns.country.id = ns.country.id",
            role="home.role",
        ),
    ]
    nodes["ns.total"].query = "SELECT COUNT(*) FROM ns.country"
    nodes["ns.total"].required_dimensions = ["name[home.role]"]

    assert evaluate(nodes).nodes["ns.total"].full.digest


def test_demand_context_returns_unknown_for_unresolved_or_unparseable_inputs(
    monkeypatch,
):
    nodes = specs()
    graph = evaluate(nodes)

    def demand(refs=(), parent="ns.fact", filters=()):
        bindings = configured._ConfiguredBindings(nodes)
        key = ComponentKey("ns.total", "demand_context", "case")
        bindings.context(nodes["ns.total"], parent, set(refs), filters, key)
        return configured._evaluate_definitions(bindings.definitions, graph.components)[
            key.token
        ]

    assert demand(parent="ns.missing").digest is None
    assert demand({"ns.missing.field"}).digest is None
    with monkeypatch.context() as patcher:
        patcher.setattr(configured, "_semantic_link_contract", lambda *_: None)
        assert demand({"ns.country.name"}).digest is None

    query = nodes["ns.total"].query_ast
    original_find_all = ast.Query.find_all

    def fail_columns(item, node_type):
        if item is query and node_type is ast.Column:
            raise DJParseException("invalid reference")
        return original_find_all(item, node_type)

    with monkeypatch.context() as patcher:
        patcher.setattr(ast.Query, "find_all", fail_columns)
        assert demand().digest is None
    monkeypatch.setattr(configured, "_join_columns", lambda *_: (set(), False))
    assert demand({"ns.country.name"}).digest is None


def test_component_extension_returns_unknown_for_missing_payload_dependency():
    key = ComponentKey("ns.total", "demand_context", "missing")
    definition = ComponentDefinition(key, ComponentKey("ns.missing", "output", "value"))
    result = configured._evaluate_definitions({key.token: definition}, {})[key.token]
    assert result.digest is None
    assert result.reasons == ("unresolved_payload_dependency",)


def test_configured_graph_preserves_known_reaggregate_and_marks_missing_metric():
    nodes = specs()
    nodes["ns.missing_cube"] = CubeSpec(name="ns.missing_cube", metrics=["ns.missing"])
    nodes["ns.total"].reaggregate = ReaggregateSpec.model_validate(
        {"rules": [{"dimension": "ns.country.id", "fn": "last_value"}]},
    )
    graph = asyncio.run(
        configured.compute_configured_v2_fingerprints(
            SemanticGraphSnapshot(nodes),
            targets={"ns.missing_cube", "ns.total"},
        ),
    )
    assert graph.nodes["ns.missing_cube"].full.digest is None
    assert graph.nodes["ns.total"].full.digest


def test_invalid_derived_formula_is_unknown():
    nodes = specs()
    nodes["ns.base"] = MetricSpec(
        name="ns.base",
        query="SELECT SUM(amount) FROM ns.fact",
    )
    nodes["ns.derived"] = MetricSpec(name="ns.derived", query="SELECT ns.base / 2")
    nodes["ns.derived_cube"] = CubeSpec(name="ns.derived_cube", metrics=["ns.derived"])
    nodes["ns.derived"].query = "SELECT ("
    assert evaluate(nodes).nodes["ns.derived_cube"].full.digest is None


def test_formula_graph_missing_rendered_name_stays_unknown():
    nodes = specs()
    nodes["ns.total"].name = "ns.renamed"
    result = evaluate(nodes).nodes["ns.total"]
    assert result.full.digest is None
    assert result.outputs == {}


@pytest.mark.parametrize("invalid", ["ns.reader", "ns.total"])
def test_invalid_sql_in_reader_or_metric_stays_unknown(invalid):
    nodes = specs()
    nodes["ns.reader"] = TransformSpec(
        name="ns.reader",
        query="SELECT ns.total FROM ns.total",
    )
    nodes[invalid].query = "SELECT ("
    assert evaluate(nodes).nodes["ns.reader"].full.digest is None
