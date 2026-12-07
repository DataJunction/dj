"""Boundary cases for SQL dependency extraction."""

from types import SimpleNamespace

import pytest

from datajunction_server.internal.deployment import utils as deployment_utils
from datajunction_server.models.deployment import (
    ColumnSpec,
    DimensionSpec,
    MetricSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.semantic_fingerprints import v2_dependencies as deps
from datajunction_server.sql.parsing.backends.exceptions import DJParseException


def _source(name="ns.source", columns=("amount", "profile")):
    return SourceSpec(
        name=name,
        catalog="warehouse",
        schema_="sales",
        table=name.rsplit(".", 1)[-1],
        columns=[
            ColumnSpec(
                name=column,
                type="struct<country:string>" if column == "profile" else "double",
            )
            for column in columns
        ],
    )


def _references(query, *sources):
    project = TransformSpec(name="ns.project", query=query)
    specs = {node.rendered_name: node for node in (*sources, project)}
    return deps._opaque_sql_references(project, specs)


def _table_context(spec):
    return next(
        node
        for node in deps._opaque_sql_nodes(spec) or ()
        if isinstance(node, deps.SqlBaseParser.TableNameContext)
    )


@pytest.mark.parametrize(
    ("query", "query_ast", "reason"),
    [
        (None, None, "query_missing"),
        ("SELECT (", "parse_error", "query_parse_failure"),
    ],
)
def test_query_parsers_keep_missing_or_invalid_sql_unknown(query, query_ast, reason):
    class QuerySpec:
        rendered_query = query

        @property
        def query_ast(self):
            if query_ast == "parse_error":
                raise DJParseException("bad SQL")
            return query_ast

    spec = QuerySpec()
    for parser in (deps._parse_query, deps._parse_opaque_query):
        with pytest.raises(deps._Unsupported, match=reason):
            parser(spec)
    assert deps._opaque_sql_references(spec, {}) == (set(), set(), True)


def test_opaque_parser_rejects_wrong_shape_and_parse_errors(monkeypatch):
    spec = SimpleNamespace(rendered_query="SELECT 1", query_ast=object())
    with pytest.raises(deps._Unsupported, match="unsupported_query_shape"):
        deps._parse_opaque_query(spec)
    assert deps._join_column_type("not a type") is None

    monkeypatch.setattr(
        deps,
        "cached_definition_tree",
        lambda *_: (_ for _ in ()).throw(deps.SqlParsingError("bad SQL")),
    )
    assert (
        deps._opaque_sql_nodes(TransformSpec(name="ns.bad", query="SELECT 1")) is None
    )


def test_cte_scope_and_empty_identifier():
    spec = TransformSpec(
        name="ns.project",
        query="WITH source_rows AS (SELECT amount FROM ns.source) SELECT amount FROM source_rows",
    )
    nodes = deps._opaque_sql_nodes(spec)
    table = next(
        node
        for node in nodes or ()
        if isinstance(node, deps.SqlBaseParser.TableNameContext)
        and node.getText() == "source_rows"
    )
    assert deps._cte_reference_status(table, "absent") == "absent"
    assert deps._cte_reference_status(table, "source_rows") == "visible"
    assert deps._visible_cte_names(table) == {"source_rows"}
    assert deps._opaque_relation_references(spec, nodes) == ({"ns.source"}, False)
    assert deps._opaque_relation_references(spec, []) == (set(), False)

    invalid_identifier = TransformSpec(
        name="ns.bad_table",
        query='SELECT amount FROM ""',
    )
    assert deps._opaque_relation_references(invalid_identifier) == (set(), True)


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("SELECT s.amount FROM ns.source AS s", ({"ns.source"}, set(), False)),
        ("SELECT s.profile.country FROM ns.source AS s", ({"ns.source"}, set(), False)),
        (
            "SELECT p.profile.country FROM (SELECT amount, profile FROM ns.source) AS p",
            ({"ns.source"}, set(), False),
        ),
        (
            "SELECT p.profile.country FROM (SELECT s.* FROM ns.source AS s) AS p",
            ({"ns.source"}, set(), False),
        ),
        (
            "SELECT amount FROM (SELECT amount FROM ns.source)",
            ({"ns.source"}, set(), False),
        ),
        ("SELECT r.amount FROM (ns.source) AS r", ({"ns.source"}, set(), False)),
        ("SELECT t.col FROM VALUES (1) AS t(col)", (set(), set(), False)),
        ("SELECT r.x FROM RANGE(10) AS r(x)", (set(), set(), False)),
        (
            "SELECT COUNT(*) FROM ns.source LATERAL VIEW EXPLODE(items) item_rows AS item",
            ({"ns.source"}, set(), False),
        ),
    ],
)
def test_opaque_sql_binds_relations_and_columns(query, expected):
    source = _source(columns=("amount", "profile", "items"))
    assert _references(query, source) == expected


def test_opaque_sql_marks_alias_and_dimension_ambiguity_unresolved():
    left, right = _source("ns.left"), _source("ns.right")
    assert _references(
        "SELECT x.amount FROM ns.left AS x JOIN ns.right AS x ON ns.left.amount = ns.right.amount",
        left,
        right,
    ) == ({"ns.left", "ns.right"}, set(), True)

    dimensions = [
        DimensionSpec(
            name=name,
            query="SELECT amount AS country FROM ns.source",
            columns=[ColumnSpec(name="country", type="string")],
        )
        for name in ("ns.location", "other.location")
    ]
    source = _source(columns=("amount",))
    project = TransformSpec(
        name="ns.project",
        query="SELECT COUNT(*) FILTER (WHERE location.country = 'US') FROM ns.source",
    )
    specs = {node.rendered_name: node for node in (*dimensions, source, project)}
    assert deps._opaque_sql_references(project, specs) == ({"ns.source"}, set(), True)


def test_opaque_sql_handles_ctes_lambdas_and_unknown_dereferences():
    source = _source(columns=("payload", "items", "profile"))
    assert _references(
        "WITH country AS (SELECT profile FROM ns.source) SELECT COUNT(*) FILTER (WHERE country.profile = 'US') FROM country",
        source,
    ) == ({"ns.source"}, set(), False)
    assert _references(
        "WITH country AS (SELECT payload FROM ns.source) "
        "SELECT get_json_object(payload, '$.x').country, country.payload.country FROM ns.source",
        source,
    ) == ({"ns.source"}, set(), False)
    assert _references(
        "SELECT transform(items, item -> profile.country) FROM ns.source",
        source,
    ) == ({"ns.source"}, set(), False)
    assert _references(
        "SELECT stray.country FROM (SELECT amount FROM ns.source) AS p",
        source,
    ) == ({"ns.source"}, set(), True)


def test_opaque_sql_tolerates_incomplete_contexts_and_missing_schemas(monkeypatch):
    source = _source(columns=("amount",))
    project = TransformSpec(name="ns.project", query="SELECT amount FROM ns.source")
    with monkeypatch.context() as patch:
        table = _table_context(project)
        patch.setattr(table, "parentCtx", None)
        assert deps._opaque_sql_references(project, {source.rendered_name: source}) == (
            {"ns.source"},
            set(),
            False,
        )

    external = TransformSpec(
        name="ns.external",
        query="SELECT external.table.value FROM external.table",
    )
    with monkeypatch.context() as patch:
        patch.setattr(
            deps,
            "_resolve_node_name",
            lambda reference, _specs: (
                "missing.node" if reference == "external.table" else None
            ),
        )
        assert deps._opaque_sql_references(external, {}) == (
            {"external.table"},
            set(),
            False,
        )
    unknown = TransformSpec(
        name="ns.unknown",
        query="SELECT external.value FROM external.table",
    )
    assert deps._opaque_sql_references(unknown, {}) == ({"external.table"}, set(), True)
    assert deps._opaque_relation_references(SimpleNamespace(rendered_query=None)) == (
        set(),
        True,
    )


def test_fallback_parent_resolution_is_conservative(monkeypatch):
    source, other = (
        _source(columns=("profile",)),
        _source("ns.other", columns=("amount",)),
    )
    project = TransformSpec(
        name="ns.project",
        query="SELECT profile.country FROM ns.source JOIN ns.other ON ns.source.amount = ns.other.amount",
    )
    specs = {node.rendered_name: node for node in (source, other, project)}
    assert deps._bound_struct_references(project.query_ast, specs, schemas=None) == {
        "profile",
    }
    assert deps._fallback_parent_names(project, specs, project.query_ast) == (
        {"ns.source", "ns.other"},
        False,
    )
    assert deps._fallback_parent_names(
        project,
        {},
        project.query_ast,
        opaque_relations={"unresolved.table"},
        opaque_references_unresolved=True,
    ) == (set(), True)

    monkeypatch.setattr(
        deployment_utils,
        "extract_upstream_candidates",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(ValueError("invalid query")),
    )
    assert deps._fallback_parent_names(project, specs, project.query_ast) == (
        set(),
        True,
    )
    metric = MetricSpec(
        name="ns.metric",
        query="SELECT 1",
        required_dimensions=["amount"],
    )
    assert deps._fallback_parent_names(metric, {}, metric.query_ast) == (set(), True)
