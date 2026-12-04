"""Failure and fallback paths for configured fingerprint construction."""

import asyncio
from dataclasses import replace

import pytest

from datajunction_server.models.deployment import (
    CubeSpec,
    DimensionJoinLinkSpec,
    MetricSpec,
    NodeSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.models.reaggregate import ReaggregateSpec
from datajunction_server.semantic_fingerprints import v2_configured
from datajunction_server.semantic_fingerprints.v2 import (
    ComponentKey,
    ComponentResult,
    SemanticGraphSnapshot,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.exceptions import DJParseException
from tests.internal.deployment.fingerprints_v2_configured_test import (
    evaluate,
    specs,
)


def _raise_parse_error(_):
    raise DJParseException("invalid SQL")


def test_contract_falls_back_when_required_dimensions_cannot_be_canonicalized(
    monkeypatch,
):
    nodes = specs()
    fallback = nodes["ns.total"].rendered_required_dimensions
    monkeypatch.setattr(
        MetricSpec,
        "canonical_required_dimensions",
        property(_raise_parse_error),
    )

    contract = v2_configured._contract(nodes["ns.total"])

    assert contract["required_dimensions"] == v2_configured.normalize_sequence(
        fallback,
        preserve_order=False,
    )


def test_reference_resolution_accepts_node_prefix_and_unique_short_name():
    nodes = specs()

    assert v2_configured._resolved_node("ns.fact.amount", nodes) == "ns.fact"
    assert v2_configured._resolved_node("fact", nodes) == "ns.fact"
    assert v2_configured._resolved_node("missing.column", nodes) is None
    assert v2_configured._dimension_ref("amount", nodes) is None


@pytest.mark.parametrize(
    "nodes,parent",
    [
        (lambda: specs(), "ns.total"),
        (
            lambda: {
                "ns.a": TransformSpec(name="ns.a", query="SELECT * FROM ns.b"),
                "ns.b": TransformSpec(name="ns.b", query="SELECT * FROM ns.a"),
            },
            "ns.a",
        ),
        (
            lambda: {
                "ns.a": TransformSpec(name="ns.a", query="SELECT * FROM ns.missing"),
            },
            "ns.a",
        ),
        (
            lambda: {"ns.a": TransformSpec(name="ns.a", query="SELECT 1")},
            "ns.a",
        ),
        (
            lambda: {
                "ns.a": TransformSpec(
                    name="ns.a",
                    query="WITH x AS (SELECT 1) SELECT * FROM x",
                ),
            },
            "ns.a",
        ),
    ],
)
def test_ancestor_walk_returns_none_for_unusable_graphs(nodes, parent):
    result = v2_configured._ancestors(parent, nodes(), {})

    assert result is None


def test_ancestor_walk_caches_sources_and_rejects_query_parse_errors(monkeypatch):
    nodes = {
        "ns.fact": SourceSpec(
            name="ns.fact",
            catalog="warehouse",
            schema_="sales",
            table="fact",
            columns=[],
        ),
        "ns.bad": TransformSpec(name="ns.bad", query="SELECT 1"),
    }
    assert v2_configured._ancestors("ns.fact", nodes, {}) == {"ns.fact"}
    monkeypatch.setattr(NodeSpec, "query_ast", property(_raise_parse_error))
    cache = {}

    assert v2_configured._ancestors("ns.bad", nodes, cache) is None
    assert cache["ns.bad"] is None


def test_ancestor_walk_handles_missing_query_ast():
    nodes = {"ns.empty": TransformSpec(name="ns.empty", query="")}

    assert v2_configured._ancestors("ns.empty", nodes, {}) is None


def test_metric_parent_and_derived_input_rejection_paths(monkeypatch):
    nodes = specs()
    assert v2_configured._metric_parent(nodes["ns.total"], nodes) == "ns.fact"
    assert (
        v2_configured._metric_parent(
            MetricSpec(
                name="ns.joined",
                query="SELECT SUM(amount) FROM ns.fact JOIN ns.lookup ON 1 = 1",
            ),
            nodes,
        )
        is None
    )
    assert v2_configured._derived_inputs(
        MetricSpec(name="ns.derived", query="SELECT ns.total / 2"),
        nodes,
    ) == (nodes["ns.total"],)
    for query in (
        "SELECT ns.total / 2 FROM ns.fact",
        "WITH x AS (SELECT 1) SELECT ns.total / 2",
        "SELECT ns.total + (SELECT MAX(amount) FROM ns.fact)",
        "SELECT *",
        "SELECT ns.fact.amount + ns.total",
    ):
        assert (
            v2_configured._derived_inputs(
                MetricSpec(name="ns.derived", query=query),
                nodes,
            )
            is None
        )
    assert (
        v2_configured._derived_inputs(
            MetricSpec(name="ns.constant", query="SELECT 1"),
            nodes,
        )
        == ()
    )
    monkeypatch.setattr(NodeSpec, "query_ast", property(_raise_parse_error))
    assert v2_configured._metric_parent(nodes["ns.total"], nodes) is None
    assert v2_configured._derived_inputs(nodes["ns.total"], nodes) is None


def test_context_link_index_and_route_rejection():
    nodes = specs()
    fact = nodes["ns.fact"]
    object.__setattr__(fact, "dimension_links", [object()])
    link_index = v2_configured._context_link_index(nodes)
    assert link_index == {}

    nodes = specs()
    link_index = v2_configured._context_link_index(nodes)
    assert v2_configured._context_links(
        {"ns.fact"},
        {("ns.fact", "")},
        nodes,
        link_index,
    ) == ([], True)

    nodes["ns.fact"].dimension_links = [
        DimensionJoinLinkSpec(
            dimension_node="ns.missing",
            join_on="ns.fact.country_id = ns.missing.id",
        ),
    ]
    link_index = v2_configured._context_link_index(nodes)
    routes, complete = v2_configured._context_links(
        {"ns.fact"},
        {("ns.missing", "")},
        nodes,
        link_index,
    )
    assert not routes
    assert not complete


def test_demand_context_handles_unsupported_ancestry_and_metric_reference():
    nodes = specs()
    graph = evaluate(nodes)
    common = (
        nodes["ns.total"],
        (),
        (),
        nodes,
        graph.components,
        "test",
        {},
        v2_configured._context_link_index(nodes),
        {},
        {},
    )
    result, deps = v2_configured._demand_context(common[0], "ns.missing", *common[1:])
    assert result.digest is None
    assert not deps

    metric_output = next(iter(graph.nodes["ns.total"].outputs))
    result, _ = v2_configured._demand_context(
        common[0],
        "ns.fact",
        {f"ns.total.{metric_output}"},
        (),
        nodes,
        graph.components,
        "metric-reference",
        {},
        common[7],
        {},
        {},
    )
    assert result.digest


def test_demand_context_marks_query_and_join_parse_failures_unknown(monkeypatch):
    nodes = specs()
    graph = evaluate(nodes)
    metric_query = nodes["ns.total"].query_ast
    original_find_all = ast.Query.find_all

    def fail_columns(query, node_type):
        if query is metric_query and node_type is ast.Column:
            raise DJParseException("bad reference")
        return original_find_all(query, node_type)

    monkeypatch.setattr(ast.Query, "find_all", fail_columns)
    result, _ = v2_configured._demand_context(
        nodes["ns.total"],
        "ns.fact",
        set(),
        (),
        nodes,
        graph.components,
        "query-error",
        {},
        v2_configured._context_link_index(nodes),
        {},
        {},
    )
    assert result.digest is None

    monkeypatch.undo()
    monkeypatch.setattr(v2_configured, "_join_columns", lambda *args: (set(), False))
    result, _ = v2_configured._demand_context(
        nodes["ns.total"],
        "ns.fact",
        {"ns.country.name"},
        (),
        nodes,
        graph.components,
        "join-error",
        {},
        v2_configured._context_link_index(nodes),
        {},
        {},
    )
    assert result.digest is None


def test_combine_reports_missing_and_unknown_dependencies():
    key = ComponentKey("ns.test", "rows")
    provider = ComponentKey("ns.source", "rows")
    missing = v2_configured._combine(key, {}, [("rows", provider)], {})
    assert missing.digest is None
    assert "unresolved_component_dependency" in missing.reasons

    unknown = ComponentResult("unknown", "unknown", ("source_unknown",))
    result = v2_configured._combine(
        key,
        {},
        [("rows", provider)],
        {provider: unknown},
    )
    assert result.digest is None
    assert "source_unknown" in result.reasons


def test_configured_graph_marks_missing_cube_metric_and_reaggregate_demand():
    nodes = specs()
    nodes["ns.missing_cube"] = CubeSpec(
        name="ns.missing_cube",
        metrics=["ns.missing"],
    )
    nodes["ns.total"].reaggregate = ReaggregateSpec.model_validate(
        {"rules": [{"dimension": "ns.country.id", "fn": "last_value"}]},
    )

    graph = asyncio.run(
        v2_configured.compute_configured_v2_fingerprints(
            SemanticGraphSnapshot(nodes),
            targets={"ns.missing_cube", "ns.total"},
        ),
    )

    assert graph.nodes["ns.missing_cube"].full.digest is None
    assert graph.nodes["ns.total"].full.digest


def test_discovery_follows_derived_metric_inputs():
    nodes = specs()
    nodes["ns.base"] = MetricSpec(
        name="ns.base",
        query="SELECT SUM(amount) FROM ns.fact",
    )
    nodes["ns.derived"] = MetricSpec(
        name="ns.derived",
        query="SELECT ns.base / 2",
    )
    nodes["ns.reader"] = TransformSpec(
        name="ns.reader",
        query="SELECT ns.derived FROM ns.derived",
    )

    graph = evaluate(nodes)

    assert graph.nodes["ns.reader"].full.digest


def test_derived_formula_failure_marks_configured_consumer_unknown(monkeypatch):
    nodes = specs()
    nodes["ns.derived"] = MetricSpec(
        name="ns.derived",
        query="SELECT ns.total / 2",
    )
    nodes["ns.derived_cube"] = CubeSpec(
        name="ns.derived_cube",
        metrics=["ns.derived"],
    )
    monkeypatch.setattr(
        v2_configured,
        "_opaque_query_tokens",
        _raise_parse_error,
    )

    graph = evaluate(nodes)

    assert graph.nodes["ns.derived_cube"].full.digest is None


def test_consumer_retains_known_rows_when_formula_node_is_absent(monkeypatch):
    nodes = specs()
    original_compute = v2_configured.compute_v2_fingerprints

    class MissingFormulaNodes(dict):
        def get(self, key, default=None):
            if key == "ns.total":
                return default
            return super().get(key, default)

    async def compute_with_missing_formula(snapshot):
        graph = await original_compute(snapshot)
        return replace(
            graph,
            nodes=MissingFormulaNodes(graph.nodes),
        )

    monkeypatch.setattr(
        v2_configured,
        "compute_v2_fingerprints",
        compute_with_missing_formula,
    )

    graph = evaluate(nodes)

    assert graph.nodes["ns.total"].full.digest
    assert graph.nodes["ns.total"].outputs == {}


@pytest.mark.parametrize("failing_name", ["ns.reader", "ns.total"])
def test_discovery_ignores_one_transient_query_parse_failure(monkeypatch, failing_name):
    nodes = specs()
    nodes["ns.reader"] = TransformSpec(
        name="ns.reader",
        query="SELECT ns.total FROM ns.total",
    )
    original = NodeSpec.query_ast.fget
    failures = 1

    def fail_once(spec):
        nonlocal failures
        if spec.rendered_name == failing_name and failures:
            failures -= 1
            raise DJParseException("temporary parse failure")
        return original(spec)

    monkeypatch.setattr(NodeSpec, "query_ast", property(fail_once))

    graph = evaluate(nodes)

    assert graph.nodes["ns.reader"].full.digest
