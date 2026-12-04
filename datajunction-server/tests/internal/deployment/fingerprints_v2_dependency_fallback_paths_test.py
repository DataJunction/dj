"""Fallback dependency paths stay conservative when SQL cannot be bound."""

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
from datajunction_server.models.dimensionlink import JoinType
from datajunction_server.models.filter_requirements import FilterRequirement
from datajunction_server.semantic_fingerprints import v2_dependencies as deps
from datajunction_server.semantic_fingerprints.v2 import SemanticGraphSnapshot
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.antlr4 import parse


def _source(name="ns.fact", *, columns=None, links=None):
    return SourceSpec(
        name=name,
        catalog="warehouse",
        schema_="sales",
        table=name.rsplit(".", 1)[-1],
        columns=columns or [ColumnSpec(name="id", type="bigint")],
        dimension_links=links or [],
    )


def _joined_source(*, first_schema=None, second_schema=None):
    return deps._BoundSource(
        "ns.left",
        {
            column.name: column
            for column in (first_schema or [ColumnSpec(name="id", type="bigint")])
        },
        frozenset({"l", "r"}),
        True,
        {},
        {},
        (
            deps._BoundInput(
                "ns.left",
                {
                    column.name: column
                    for column in (
                        first_schema or [ColumnSpec(name="id", type="bigint")]
                    )
                },
                frozenset({"l"}),
                True,
            ),
            deps._BoundInput(
                "ns.right",
                {
                    column.name: column
                    for column in (
                        second_schema or [ColumnSpec(name="id", type="bigint")]
                    )
                },
                frozenset({"r"}),
                True,
            ),
        ),
    )


def test_opaque_dimension_dependencies_choose_the_longest_matching_node():
    short = DimensionSpec(name="ns.geo", query="SELECT id FROM ns.fact")
    long = DimensionSpec(name="ns.geo.country", query="SELECT id FROM ns.fact")

    assert deps._opaque_dimension_output_dependencies(
        ["ns.geo.country.name", "unresolved.field"],
        {"ns.geo": short, "ns.geo.country": long},
    ) == [
        (
            "opaque_dimension_output:ns.geo.country:name",
            deps.ComponentKey("ns.geo.country", "output", "name"),
        ),
    ]


def test_join_columns_handle_reference_cross_cached_and_unresolved_links(monkeypatch):
    cache = {}
    reference = DimensionReferenceLinkSpec(
        node_column="country_id",
        dimension="ns.country.id",
    )
    assert deps._join_columns("ns.fact", "ns.country", reference, cache) == (
        {("ns.fact", "country_id"), ("ns.country", "id")},
        True,
    )

    cross = DimensionJoinLinkSpec(
        dimension_node="ns.country",
        join_type=JoinType.CROSS,
    )
    inner = cross.model_copy(update={"join_type": JoinType.LEFT, "join_on": None})
    assert deps._join_columns("ns.fact", "ns.country", cross, cache) == (set(), True)
    assert deps._join_columns("ns.fact", "ns.country", inner, cache) == (set(), False)

    valid = DimensionJoinLinkSpec(
        dimension_node="ns.country",
        join_on="ns.fact.id = ns.country.id",
    )
    assert deps._join_columns("ns.fact", "ns.country", valid, cache) == (
        {("ns.fact", "id"), ("ns.country", "id")},
        True,
    )
    assert deps._join_columns("ns.fact", "ns.country", valid, cache) == (
        {("ns.fact", "id"), ("ns.country", "id")},
        True,
    )

    bad = valid.model_copy(update={"join_on": "not valid !!!"})
    assert deps._join_columns("ns.fact", "ns.country", bad, cache) == (set(), False)
    nested = valid.model_copy(
        update={"join_on": "ns.fact.id = (SELECT id FROM ns.country)"},
    )
    assert deps._join_columns("ns.fact", "ns.country", nested, cache) == (set(), False)
    other = valid.model_copy(update={"join_on": "ns.fact.id = ns.other.id"})
    assert deps._join_columns("ns.fact", "ns.country", other, cache) == (set(), False)
    no_columns = valid.model_copy(update={"join_on": "1 = 1"})
    assert deps._join_columns("ns.fact", "ns.country", no_columns, cache) == (
        set(),
        False,
    )

    tree = SimpleNamespace(
        parser=SimpleNamespace(
            getTokenStream=lambda: SimpleNamespace(
                tokens=[SimpleNamespace(type=deps.SqlBaseParser.TABLESAMPLE)],
            ),
        ),
    )
    monkeypatch.setattr(deps, "cached_definition_tree", lambda *args: tree)
    lossy = valid.model_copy(update={"join_on": "ns.fact.id = ns.country.id"})
    assert deps._join_columns("ns.fact", "ns.country", lossy, {}) == (set(), False)


def test_implicit_context_tracks_reachable_and_missing_dimension_paths():
    country = DimensionSpec(name="ns.country", query="SELECT id FROM ns.lookup")
    fact = _source(
        links=[
            DimensionJoinLinkSpec(
                dimension_node="ns.country",
                join_on="ns.fact.id = ns.country.id",
            ),
            DimensionJoinLinkSpec(
                dimension_node="ns.external",
                join_on="ns.fact.id = id",
            ),
        ],
    )
    nodes = {
        "ns.fact": fact,
        "ns.country": country,
        "ns.isolated": DimensionSpec(
            name="ns.isolated",
            query="SELECT id FROM ns.external_lookup",
        ),
    }
    query = parse("SELECT ns.country.name FROM ns.fact")

    assert deps._implicit_dimension_link_context(None, nodes) == ([], [], False)
    contracts, bindings, missing = deps._implicit_dimension_link_context(
        query,
        nodes,
        references=["bare"],
        relation_references=["ns.fact"],
        narrow_dependencies=True,
    )
    assert contracts and not missing
    assert any("implicit_link_rows" in label for label, _ in bindings)
    assert any("implicit_join_key" in label for label, _ in bindings)

    contracts, bindings, missing = deps._implicit_dimension_link_context(
        query,
        nodes,
        references=["ns.country.name"],
        relation_references=["ns.fact"],
    )
    assert contracts and any("implicit_link_source" in label for label, _ in bindings)
    assert not missing

    contracts, bindings, missing = deps._implicit_dimension_link_context(
        parse("SELECT ns.isolated.name FROM ns.fact"),
        nodes,
        references=["ns.isolated.name"],
        relation_references=["ns.fact"],
    )
    assert missing and contracts and bindings

    unresolved = {"ns.country": country}
    contracts, bindings, missing = deps._implicit_dimension_link_context(
        query,
        unresolved,
        references=["ns.country.name"],
        relation_references=["ns.missing"],
    )
    assert missing and not contracts and not bindings


def test_implicit_context_stops_on_cycles_or_incomplete_ancestry(monkeypatch):
    country = DimensionSpec(name="ns.country", query="SELECT id FROM ns.lookup")
    fact = _source()
    transform = TransformSpec(name="ns.transform", query="SELECT id FROM ns.fact")
    query = parse("SELECT ns.country.name FROM ns.fact")
    specs = {"ns.fact": fact, "ns.country": country, "ns.transform": transform}

    contracts, bindings, unresolved = deps._implicit_dimension_link_context(
        query,
        specs,
        references=["ns.country.name"],
        relation_references=["ns.transform"],
        relation_cache={"ns.transform": (frozenset(), True)},
    )
    assert unresolved and not contracts and not bindings

    original_resolve = deps._resolve_node_name
    monkeypatch.setattr(
        deps,
        "_resolve_node_name",
        lambda reference, specs: (
            "ns.missing"
            if reference == "ns.missing"
            else original_resolve(reference, specs)
        ),
    )
    contracts, bindings, unresolved = deps._implicit_dimension_link_context(
        query,
        {"ns.country": country},
        references=["ns.country.name"],
        relation_references=["ns.missing"],
    )
    assert unresolved and not contracts and not bindings

    cycle_fact = _source(
        links=[
            DimensionJoinLinkSpec(
                dimension_node="ns.country",
                join_on="ns.fact.id = ns.country.id",
            ),
        ],
    )
    cycle_country = country.model_copy(
        update={
            "dimension_links": [
                DimensionJoinLinkSpec(
                    dimension_node="ns.fact",
                    join_on="ns.country.id = ns.fact.id",
                ),
            ],
        },
    )
    contracts, bindings, unresolved = deps._implicit_dimension_link_context(
        query,
        {"ns.fact": cycle_fact, "ns.country": cycle_country},
        references=["ns.country.name"],
        relation_references=["ns.fact"],
    )
    assert not unresolved and contracts and bindings

    cycle_specs = {
        **specs,
        "ns.a": TransformSpec(name="ns.a", query="SELECT id FROM ns.b"),
        "ns.b": TransformSpec(name="ns.b", query="SELECT id FROM ns.a"),
    }
    contracts, bindings, unresolved = deps._implicit_dimension_link_context(
        query,
        cycle_specs,
        references=["ns.country.name"],
        relation_references=["ns.a"],
    )
    assert unresolved and not contracts and not bindings


def test_metric_context_references_include_filter_columns_and_skip_bad_defaults(
    monkeypatch,
):
    assert deps._metric_context_references(_source()) == ()
    metric = MetricSpec(
        name="ns.metric",
        query="SELECT SUM(id) FROM ns.fact",
        required_dimensions=["ns.country.name"],
        required_filters=[
            FilterRequirement(dimension=["ns.country.name"], default=None),
            FilterRequirement(
                dimension=["ns.country.id"],
                default="ns.country.id > 0 AND local = 1",
            ),
        ],
    )
    assert deps._metric_context_references(metric) == (
        "ns.country.id",
        "ns.country.name",
    )

    monkeypatch.setattr(
        deps,
        "_effective_filter_requirements",
        lambda _: [FilterRequirement(dimension=["ns.country.id"], default=None)],
    )
    assert deps._metric_context_references(metric) == (
        "ns.country.id",
        "ns.country.name",
    )

    monkeypatch.undo()
    monkeypatch.setattr(deps, "parse", lambda *_: (_ for _ in ()).throw(ValueError()))
    assert deps._metric_context_references(metric) == (
        "ns.country.id",
        "ns.country.name",
    )


def test_join_predicate_binding_rejects_unsupported_and_ambiguous_columns():
    source = _joined_source()
    assert deps._simple_inner_join_predicate(
        parse("SELECT 1 WHERE (l.id = r.id)").select.where,
        source,
    )
    assert deps._simple_inner_join_predicate(
        parse("SELECT 1 WHERE (l.id = r.id AND l.id = r.id)").select.where,
        source,
    )
    assert not deps._simple_inner_join_predicate(
        parse("SELECT 1 WHERE (l.id > r.id)").select.where,
        source,
    )
    assert not deps._simple_inner_join_predicate(
        parse("SELECT 1 WHERE (id = r.id)").select.where,
        source,
    )
    quoted = parse('SELECT l."id"').select.projection[0]
    with pytest.raises(deps._Unsupported, match="unsupported_join_reference"):
        deps._bound_join_column(quoted, source)
    unknown = parse("SELECT x.id").select.projection[0]
    with pytest.raises(deps._Unsupported, match="unresolved_or_ambiguous_column"):
        deps._bound_join_column(unknown, source)


def test_resolve_join_column_reports_missing_or_invalid_schema():
    source = _joined_source()
    quoted = parse('SELECT l."id"').select.projection[0]
    with pytest.raises(deps._Unsupported, match="unsupported_join_reference"):
        deps._resolve_join_column(quoted, source)
    missing_alias = parse("SELECT x.id").select.projection[0]
    with pytest.raises(deps._Unsupported, match="unresolved_or_ambiguous_column"):
        deps._resolve_join_column(missing_alias, source)
    missing_field = parse("SELECT l.unknown").select.projection[0]
    with pytest.raises(deps._Unsupported, match="resolved_column_schema_missing"):
        deps._resolve_join_column(missing_field, source)
    no_struct = _joined_source(
        first_schema=[ColumnSpec(name="payload", type=None)],
    )
    nested = parse("SELECT l.payload.name").select.projection[0]
    with pytest.raises(deps._Unsupported, match="resolved_column_schema_missing"):
        deps._resolve_join_column(nested, no_struct)
    bad_struct = _joined_source(
        first_schema=[ColumnSpec(name="payload", type="struct<known:bigint>")],
    )
    absent_nested = parse("SELECT l.payload.missing").select.projection[0]
    with pytest.raises(deps._Unsupported, match="resolved_column_schema_missing"):
        deps._resolve_join_column(absent_nested, bad_struct)


def test_bind_expression_joined_columns_require_source_types_and_bind_ast(monkeypatch):
    source = _joined_source(first_schema=[ColumnSpec(name="amount", type=None)])
    expression = parse("SELECT l.amount").select.projection[0]
    with pytest.raises(deps._Unsupported, match="source_column_type_unavailable"):
        deps._bind_expression(expression, source)

    source = _joined_source()
    expression = parse("SELECT l.id + r.id").select.projection[0]
    monkeypatch.setattr(deps, "_serialized_column_parts", lambda _: ["unknown", "id"])
    with pytest.raises(deps._Unsupported, match="unresolved_or_ambiguous_column"):
        deps._bind_expression(expression, source)


def test_opaque_definitions_cache_success_and_keep_parse_failures_unknown(monkeypatch):
    source = _source()
    project = TransformSpec(
        name="ns.project",
        query="SELECT unknown_udf(id) AS value FROM ns.fact",
        columns=[ColumnSpec(name="value", type="bigint")],
    )
    snapshot = SemanticGraphSnapshot({"ns.fact": source, "ns.project": project})
    relation_cache = {}
    definitions = deps._opaque_definitions(
        "ns.project",
        project,
        ("value",),
        snapshot._specs,
        "forced_test_fallback",
        snapshot,
        relation_cache=relation_cache,
    )
    assert "ns.project" in relation_cache
    assert definitions

    assert deps._opaque_definitions(
        "ns.project",
        project,
        ("value",),
        snapshot._specs,
        "forced_test_fallback",
        snapshot,
    )

    invalid = TransformSpec(
        name="ns.invalid",
        query=(
            "SELECT l.id FROM ns.left l JOIN ns.right r ON l.id = r.id WHERE SUM(l.amount) > 0"
        ),
    )
    invalid_snapshot = SemanticGraphSnapshot({"ns.invalid": invalid})
    definitions = deps._opaque_definitions(
        "ns.invalid",
        invalid,
        (),
        invalid_snapshot._specs,
        "query_parse_failure",
        invalid_snapshot,
        relation_cache={},
    )
    opaque = next(item for item in definitions if item.key.kind == "opaque")
    assert opaque.unavailable


def test_query_definition_fallbacks_reject_aggregate_join_filters_and_projections():
    left = _source(
        "ns.foo",
        columns=[
            ColumnSpec(name="id", type="bigint"),
            ColumnSpec(name="amount", type="double"),
        ],
    )
    right = _source("ns.bar", columns=[ColumnSpec(name="id", type="bigint")])
    specs = {"ns.foo": left, "ns.bar": right}

    for query, reason in (
        (
            "SELECT SUM(l.amount) AS total FROM ns.foo l JOIN ns.bar r ON l.id = r.id",
            "unsupported_join_aggregate",
        ),
        (
            (
                "SELECT unknown_udf(f.amount) AS value, SUM(f.amount) AS total FROM ns.foo f"
            ),
            "unsupported_function",
        ),
    ):
        node = TransformSpec(name="ns.result", query=query)
        result = SemanticGraphSnapshot({**specs, "ns.result": node})
        definitions, _, reasons = deps.build_component_definitions(result)
        assert reason in reasons["ns.result"]
        assert definitions


def test_join_source_rejects_unsupported_shapes_and_predicates(monkeypatch):
    specs = {
        "ns.foo": _source("ns.foo", columns=[ColumnSpec(name="id", type="bigint")]),
        "ns.bar": _source("ns.bar", columns=[ColumnSpec(name="id", type="bigint")]),
    }
    snapshot = SemanticGraphSnapshot(specs)

    for query in (
        "WITH c AS (SELECT id FROM ns.foo) SELECT c.id FROM c JOIN ns.bar r ON c.id = r.id",
        "SELECT 1",
    ):
        with pytest.raises(deps._Unsupported):
            deps._bind_join_source(parse(query), specs, snapshot, {}, {})

    missing_source = parse(
        "SELECT l.id FROM ns.missing l JOIN ns.bar r ON l.id = r.id",
    )
    with pytest.raises(deps._Unsupported, match="unresolved_source"):
        deps._bind_join_source(missing_source, specs, snapshot, {}, {})

    unsupported_predicate = parse(
        "SELECT l.id FROM ns.foo l JOIN ns.bar r ON l.id > r.id",
    )
    with pytest.raises(deps._Unsupported, match="unsupported_join_predicate"):
        deps._bind_join_source(unsupported_predicate, specs, snapshot, {}, {})

    query = parse("SELECT l.id FROM ns.foo l JOIN ns.bar r ON l.id = r.id")
    monkeypatch.setattr(
        deps,
        "_bind_expression",
        lambda *_args, **_kwargs: ({"aggregate": True}, [], True),
    )
    with pytest.raises(deps._Unsupported, match="unsupported_join_predicate"):
        deps._bind_join_source(query, specs, snapshot, {}, {})


def test_joined_aggregate_where_is_rejected(monkeypatch):
    specs = {
        "ns.foo": _source("ns.foo", columns=[ColumnSpec(name="id", type="bigint")]),
        "ns.bar": _source("ns.bar", columns=[ColumnSpec(name="id", type="bigint")]),
    }
    node = TransformSpec(
        name="ns.result",
        query=("SELECT l.id FROM ns.foo l JOIN ns.bar r ON l.id = r.id WHERE l.id > 0"),
        columns=[ColumnSpec(name="id", type="bigint")],
    )
    snapshot = SemanticGraphSnapshot({**specs, "ns.result": node})
    bind_expression = deps._bind_expression

    def bind_where_as_aggregate(expression, source, **kwargs):
        if (
            isinstance(expression, ast.BinaryOp)
            and expression.op == ast.BinaryOpKind.Gt
        ):
            return {"aggregate": True}, [], True
        return bind_expression(expression, source, **kwargs)

    monkeypatch.setattr(deps, "_bind_expression", bind_where_as_aggregate)
    with pytest.raises(deps._Unsupported, match="unsupported_join_aggregate"):
        deps._query_definitions(
            "ns.result",
            node,
            snapshot,
            snapshot._specs,
            ("id",),
            {},
            {},
            {},
            {},
        )
