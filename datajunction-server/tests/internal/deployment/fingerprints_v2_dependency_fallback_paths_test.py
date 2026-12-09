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
    schemas = (
        first_schema or [ColumnSpec(name="id", type="bigint")],
        second_schema or [ColumnSpec(name="id", type="bigint")],
    )
    inputs = tuple(
        deps._BoundInput(
            name,
            {column.name: column for column in schema},
            frozenset({alias}),
            True,
        )
        for name, alias, schema in zip(("ns.left", "ns.right"), ("l", "r"), schemas)
    )
    return deps._BoundSource(
        "ns.left",
        {column.name: column for column in schemas[0]},
        frozenset({"l", "r"}),
        True,
        {},
        inputs=inputs,
    )


def _implicit_context(
    specs,
    *,
    source="ns.fact",
    selected="ns.country.name",
    references=None,
    **kwargs,
):
    references = references or [selected]
    return deps._implicit_dimension_link_context(
        parse(f"SELECT {selected} FROM {source}"),
        specs,
        references=references,
        relation_references=[source],
        **kwargs,
    )


def _join_specs():
    return {
        "ns.foo": _source(
            "ns.foo",
            columns=[
                ColumnSpec(name="id", type="bigint"),
                ColumnSpec(name="amount", type="double"),
            ],
        ),
        "ns.bar": _source("ns.bar", columns=[ColumnSpec(name="id", type="bigint")]),
    }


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

    for predicate in (
        "not valid !!!",
        "ns.fact.id = (SELECT id FROM ns.country)",
        "ns.fact.id = ns.other.id",
        "1 = 1",
    ):
        invalid = valid.model_copy(update={"join_on": predicate})
        assert deps._join_columns("ns.fact", "ns.country", invalid, cache) == (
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
    assert deps._implicit_dimension_link_context(None, nodes) == ([], [], False)
    contracts, bindings, missing = _implicit_context(
        nodes,
        references=["bare"],
        narrow_dependencies=True,
    )
    assert contracts and not missing
    assert any("implicit_link_rows" in label for label, _ in bindings)
    assert any("implicit_join_key" in label for label, _ in bindings)

    contracts, bindings, missing = _implicit_context(nodes)
    assert contracts and any("implicit_link_source" in label for label, _ in bindings)
    assert not missing

    contracts, bindings, missing = _implicit_context(
        nodes,
        selected="ns.isolated.name",
    )
    assert missing and contracts and bindings

    unresolved = {"ns.country": country}
    contracts, bindings, missing = _implicit_context(unresolved, source="ns.missing")
    assert missing and not contracts and not bindings


def test_implicit_context_stops_on_cycles_or_incomplete_ancestry():
    country = DimensionSpec(name="ns.country", query="SELECT id FROM ns.lookup")
    fact = _source()
    transform = TransformSpec(name="ns.transform", query="SELECT id FROM ns.fact")
    specs = {"ns.fact": fact, "ns.country": country, "ns.transform": transform}

    contracts, bindings, unresolved = _implicit_context(
        specs,
        source="ns.transform",
        relation_cache={"ns.transform": (frozenset(), True)},
    )
    assert unresolved and not contracts and not bindings

    missing = TransformSpec(name="ns.missing_reader", query="SELECT id FROM ns.absent")
    contracts, bindings, unresolved = _implicit_context(
        {"ns.country": country, "ns.missing_reader": missing},
        source="ns.missing_reader",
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
    contracts, bindings, unresolved = _implicit_context(
        {"ns.fact": cycle_fact, "ns.country": cycle_country},
    )
    assert not unresolved and contracts and bindings

    cycle_specs = {
        **specs,
        "ns.a": TransformSpec(name="ns.a", query="SELECT id FROM ns.b"),
        "ns.b": TransformSpec(name="ns.b", query="SELECT id FROM ns.a"),
    }
    contracts, bindings, unresolved = _implicit_context(cycle_specs, source="ns.a")
    assert unresolved and not contracts and not bindings


def test_metric_context_references_include_filter_columns_and_skip_bad_defaults():
    assert deps._metric_context_references(_source()) == ()
    metric = MetricSpec(
        name="ns.metric",
        query="SELECT SUM(id) FROM ns.fact",
        required_dimensions=["ns.country.name"],
        required_filters=[
            FilterRequirement(
                dimension=["ns.country.id"],
                default="ns.country.id > 0 AND local = 1",
            ),
        ],
    )
    expected = ("ns.country.id", "ns.country.name")
    assert deps._metric_context_references(metric) == expected
    metric.required_filters = [
        metric.required_filters[0].model_copy(update={"default": "bad ("}),
    ]
    assert deps._metric_context_references(metric) == expected


def test_join_predicate_binding_resolves_qualified_columns_and_rejects_ambiguity():
    source = _joined_source()
    for predicate in ("l.id = r.id", "l.id = r.id AND l.id = r.id", "l.id > r.id"):
        _, dependencies, aggregate = deps._bind_expression(
            parse(f"SELECT 1 WHERE ({predicate})").select.where,
            source,
        )
        assert {key.node for _, key in dependencies} == {"ns.left", "ns.right"}
        assert not aggregate
    with pytest.raises(deps._Unsupported, match="unresolved_or_ambiguous_column"):
        deps._bind_expression(parse("SELECT 1 WHERE id = r.id").select.where, source)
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


def test_bind_expression_joined_columns_require_source_types_and_resolved_providers():
    source = _joined_source(first_schema=[ColumnSpec(name="amount", type=None)])
    expression = parse("SELECT l.amount").select.projection[0]
    with pytest.raises(deps._Unsupported, match="source_column_type_unavailable"):
        deps._bind_expression(expression, source)

    source = _joined_source()
    expression = parse("SELECT l.id + unknown.id").select.projection[0]
    with pytest.raises(deps._Unsupported, match="unresolved_or_ambiguous_column"):
        deps._bind_expression(expression, source)


@pytest.mark.parametrize("relation_cache", [None, {}])
def test_opaque_definitions_cache_relation_resolution(relation_cache):
    source = _source()
    project = TransformSpec(
        name="ns.project",
        query="SELECT unknown_udf(id) AS value FROM ns.fact",
        columns=[ColumnSpec(name="value", type="bigint")],
    )
    snapshot = SemanticGraphSnapshot({"ns.fact": source, "ns.project": project})
    deps._opaque_definitions(
        "ns.project",
        project,
        ("value",),
        snapshot._specs,
        "forced_test_fallback",
        snapshot,
        relation_cache=relation_cache,
    )
    if relation_cache is not None:
        assert "ns.project" in relation_cache


def test_query_definition_fallbacks_reject_aggregate_join_filters_and_projections():
    specs = _join_specs()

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


def test_join_source_rejects_unsupported_shapes_and_predicates():
    specs = _join_specs()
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
        "SELECT l.id FROM ns.foo l JOIN ns.bar r ON SUM(l.id) > r.id",
    )
    with pytest.raises(deps._Unsupported, match="unsupported_join_predicate"):
        deps._bind_join_source(unsupported_predicate, specs, snapshot, {}, {})


def test_joined_aggregate_where_is_rejected():
    specs = _join_specs()
    node = TransformSpec(
        name="ns.result",
        query="SELECT l.id FROM ns.foo l JOIN ns.bar r ON l.id = r.id WHERE SUM(l.id) > 0",
        columns=[ColumnSpec(name="id", type="bigint")],
    )
    snapshot = SemanticGraphSnapshot({**specs, "ns.result": node})
    with pytest.raises(deps._Unsupported, match="unsupported_(join|where)_aggregate"):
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


def test_numeric_literal_fallback_and_invalid_dimension_join(monkeypatch):
    text = "SELECT 7 AS value FROM ns.fact GROUP BY value"
    assert len(deps._numeric_literals(parse(text), text)) == 1

    monkeypatch.setattr(deps, "parse", lambda _: SimpleNamespace(select=None))
    with pytest.raises(deps._Unsupported, match="unsupported_dimension_join"):
        deps._canonical_dimension_join_on("l.id = r.id", "ns.left", "ns.right")


def test_join_binding_tracks_semantic_columns():
    columns = {"id": ColumnSpec(name="id", type="bigint")}
    left = deps._BoundInput(
        "ns.left",
        columns,
        frozenset({"l"}),
        False,
        semantic_columns={"id": "value"},
    )
    right = deps._BoundInput(
        "ns.right",
        columns,
        frozenset({"r"}),
        True,
    )
    source = deps._BoundSource(
        "ns.left",
        columns,
        frozenset({"l", "r"}),
        False,
        {},
        inputs=(left, right),
    )
    _, dependencies, _ = deps._bind_expression(
        parse("SELECT l.id").select.projection[0],
        source,
    )
    assert (
        "column:relation:0:value",
        deps.ComponentKey("ns.left", "output", "id"),
    ) in dependencies


def test_relation_index_uses_value_equality_and_rejects_ambiguous_bindings():
    schema = {"id": ColumnSpec(name="id", type="bigint")}
    provider = deps._BoundInput("ns.left", schema, frozenset({"l"}), True)
    equal_provider = deps._BoundInput(
        "ns.left",
        dict(schema),
        frozenset({"l"}),
        True,
    )
    source = deps._BoundSource(
        "ns.left",
        schema,
        frozenset({"l"}),
        True,
        {},
        inputs=(provider,),
    )
    assert deps._relation_index(source, equal_provider) == 0

    duplicate = deps._BoundInput("ns.left", dict(schema), frozenset({"l"}), True)
    ambiguous = deps._BoundSource(
        "ns.left",
        schema,
        frozenset({"l"}),
        True,
        {},
        inputs=(provider, duplicate),
    )
    with pytest.raises(deps._Unsupported, match="ambiguous_relation_binding"):
        deps._relation_index(ambiguous, equal_provider)


def test_implicit_dimension_references_reject_quoted_and_case_conflicting_names():
    fact = _source(
        columns=[ColumnSpec(name="id", type="bigint")],
    )
    region = DimensionSpec(
        name="ns.region",
        query="SELECT name FROM ns.lookup",
        columns=[ColumnSpec(name="name", type="string")],
    )
    for query, reason in (
        (
            "SELECT COUNT(*) AS total FROM ns.fact WHERE ns.region.\"name\" = 'x'",
            "unsupported_implicit_dimension_identifier",
        ),
        (
            "SELECT COUNT(*) AS total FROM ns.fact WHERE "
            "ns.region.name = 'x' AND ns.region.NAME = 'y'",
            "ambiguous_implicit_dimension_reference",
        ),
    ):
        metric = MetricSpec(name="ns.total", query=query)
        snapshot = SemanticGraphSnapshot(
            {"ns.fact": fact, "ns.region": region, "ns.total": metric},
        )
        with pytest.raises(deps._Unsupported, match=reason):
            deps._query_definitions(
                "ns.total",
                metric,
                snapshot,
                snapshot._specs,
                ("total",),
                {},
                {},
                {},
                {},
            )


def test_cte_binding_rejects_non_select_query_shapes():
    snapshot = SemanticGraphSnapshot({})
    with pytest.raises(deps._Unsupported, match="unsupported_query_shape"):
        deps._bind_source(
            parse("VALUES (1)"),
            {},
            snapshot,
            {},
            {},
        )
