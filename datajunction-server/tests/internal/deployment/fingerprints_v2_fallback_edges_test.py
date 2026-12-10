"""Exercise conservative SQL bindings at less common query boundaries."""

import pytest

from datajunction_server.models.deployment import (
    ColumnSpec,
    DimensionSpec,
    MetricSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.models.filter_requirements import FilterRequirement
from datajunction_server.semantic_fingerprints.v2 import (
    ComponentKey,
    SemanticGraphSnapshot,
)
from datajunction_server.semantic_fingerprints.v2_dependencies import (
    _fallback_parent_names,
    _metric_context_references,
    _opaque_sql_references,
    build_component_definitions,
)


def _source():
    return SourceSpec(
        name="ns.source",
        catalog="warehouse",
        schema_="sales",
        table="events",
        columns=[
            ColumnSpec(name="amount", type="double"),
            ColumnSpec(name="items", type="array<string>"),
            ColumnSpec(name="profile", type="struct<country:string>"),
        ],
    )


def _references(query, specs):
    spec = TransformSpec(name="ns.probe", query=query)
    return _opaque_sql_references(spec, specs)


def test_cte_scope_keeps_an_unqualified_external_table():
    source = _source()
    relations, dimensions, unresolved = _references(
        "WITH base AS (SELECT profile FROM source) "
        "SELECT unknown_udf(b.profile.country) FROM base b",
        {"ns.source": source},
    )

    assert relations == {"source"}
    assert dimensions == set()
    assert not unresolved


@pytest.mark.parametrize(
    ("query", "expected_unresolved"),
    [
        ("SELECT unknown_udf(t.x.field) FROM (VALUES (1)) AS t(x)", False),
        ("SELECT unknown_udf(t.x.field) FROM VALUES (1) AS t(x)", False),
        (
            "SELECT unknown_udf(u.value.field) FROM UNNEST(ARRAY[ROW(1)]) AS u(value)",
            False,
        ),
        ("SELECT unknown_udf(value.field) FROM UNNEST(ARRAY[ROW(1)])", True),
    ],
)
def test_inline_and_function_relations_bind_their_alias(query, expected_unresolved):
    relations, dimensions, unresolved = _references(query, {})

    assert relations == set()
    assert dimensions == set()
    assert unresolved is expected_unresolved


@pytest.mark.parametrize(
    ("query", "expected_unresolved"),
    [
        (
            "SELECT unknown_udf(u.profile.country) FROM (SELECT * FROM ns.source) AS u",
            False,
        ),
        (
            "SELECT unknown_udf(profile.country) FROM "
            "(SELECT amount FROM ns.source) AS u",
            True,
        ),
        (
            "SELECT unknown_udf(profile.country) FROM "
            "(SELECT profile AS other FROM ns.source) AS u",
            True,
        ),
        (
            "SELECT unknown_udf(profile.country) FROM "
            "(SELECT COALESCE(profile, profile) FROM ns.source) AS u",
            True,
        ),
        (
            "SELECT unknown_udf(u.profile.country) FROM "
            "(SELECT profile FROM ns.source)",
            True,
        ),
    ],
)
def test_derived_relation_paths_fail_closed(query, expected_unresolved):
    source = _source()
    relations, dimensions, unresolved = _references(
        query,
        {"ns.source": source},
    )

    assert relations == {"ns.source"}
    assert dimensions == set()
    assert unresolved is expected_unresolved


def test_dimension_paths_need_a_declared_attribute():
    source = _source()
    country = DimensionSpec(
        name="ns.country",
        query="SELECT amount AS name FROM ns.source",
        columns=[ColumnSpec(name="name", type="string")],
    )
    other_country = country.model_copy(update={"name": "other.country"})
    specs = {
        "ns.source": source,
        "ns.country": country,
        "other.country": other_country,
    }

    assert _references(
        "SELECT unknown_udf(ns.country.name) FROM ns.source",
        specs,
    ) == ({"ns.source"}, {"ns.country.name"}, False)
    assert _references(
        "SELECT unknown_udf(ns.country.missing) FROM ns.source",
        specs,
    ) == ({"ns.source"}, set(), True)
    assert _references(
        "SELECT unknown_udf(country.name) FROM ns.source",
        specs,
    ) == ({"ns.source"}, set(), True)


@pytest.mark.parametrize(
    ("default", "expected_unresolved"),
    [
        ("ns.country.name = 'US'", False),
        ("name = 'US'", False),
        ("ns.country.name > (", True),
    ],
)
def test_metric_filter_defaults_keep_their_dimension_parent(
    default,
    expected_unresolved,
):
    source = _source()
    country = DimensionSpec(
        name="ns.country",
        query="SELECT amount AS name FROM ns.source",
        columns=[ColumnSpec(name="name", type="string")],
    )
    metric = MetricSpec(
        name="ns.metric",
        query="SELECT SUM(amount) FROM ns.source",
        recommended_filters=[
            FilterRequirement(dimension=["ns.country.name"], default=default),
        ],
    )
    specs = {"ns.source": source, "ns.country": country, "ns.metric": metric}
    parents, unresolved = _fallback_parent_names(
        metric,
        specs,
        metric.query_ast,
    )

    assert "ns.country" in parents
    assert unresolved is expected_unresolved
    assert "ns.country.name" in _metric_context_references(metric)


def test_duplicate_input_aliases_are_indeterminate():
    source = _source()
    other = source.model_copy(update={"name": "ns.other", "table": "other"})
    query = (
        "SELECT unknown_udf(s.profile.country) FROM ns.source s JOIN ns.other s ON true"
    )

    assert _references(query, {"ns.source": source, "ns.other": other})[2]


@pytest.mark.parametrize(
    ("query", "expected_unresolved"),
    [
        ("SELECT amount FROM `` GROUP BY amount", True),
        ("SELECT s.amount FROM (ns.source) AS s", False),
    ],
)
def test_quoted_empty_and_aliased_relation_paths(query, expected_unresolved):
    assert _references(query, {"ns.source": _source()})[2] is expected_unresolved


def test_lambda_outer_column_does_not_bind_to_the_lambda_variable():
    query = "SELECT unknown_udf(transform(items, x -> profile.country)) FROM ns.source"

    assert not _references(query, {"ns.source": _source()})[2]


def test_unqualified_metric_dimension_without_from_is_unknown():
    metric = MetricSpec(
        name="ns.metric",
        query="SELECT 1",
        required_dimensions=["country"],
    )
    parents, unresolved = _fallback_parent_names(
        metric,
        {"ns.metric": metric},
        metric.query_ast,
    )

    assert parents == set()
    assert unresolved


def test_unknown_projection_mixed_with_aggregate_uses_fallback():
    source = _source()
    mixed = TransformSpec(
        name="ns.mixed",
        query=(
            "SELECT unknown_udf(amount) AS custom, SUM(amount) AS total FROM ns.source"
        ),
    )
    definitions, _, _ = build_component_definitions(
        SemanticGraphSnapshot({"ns.source": source, "ns.mixed": mixed}),
    )
    full = definitions[ComponentKey("ns.mixed", "full").token]

    assert full.precision == "conservative"
    assert full.reasons == ("unsupported_function",)
