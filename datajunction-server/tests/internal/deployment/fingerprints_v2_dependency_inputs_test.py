"""Boundary cases for SQL dependency extraction."""

from types import SimpleNamespace

import pytest

from datajunction_server.models.deployment import (
    ColumnSpec,
    DimensionSpec,
    MetricSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.models.filter_requirements import FilterRequirement
from datajunction_server.semantic_fingerprints import v2_dependencies as dependencies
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


@pytest.mark.parametrize(
    ("query", "reason"),
    [(None, "query_missing"), ("SELECT (", "query_parse_failure")],
)
def test_query_parsers_keep_unusable_sql_unknown(query, reason):
    class QuerySpec:
        rendered_query = query

        @property
        def query_ast(self):
            if query is None:
                return None
            raise DJParseException("bad SQL")

    spec = QuerySpec()
    for parser in (dependencies._parse_query, dependencies._parse_opaque_query):
        with pytest.raises(dependencies._Unsupported, match=reason):
            parser(spec)

    assert dependencies._opaque_sql_references(spec, {}) == (set(), set(), True)


def test_opaque_parser_rejects_comment_only_and_non_query_shapes():
    class CommentOnly:
        rendered_query = "-- comment only"
        query_ast = None

    with pytest.raises(dependencies._Unsupported, match="query_parse_failure"):
        dependencies._parse_opaque_query(CommentOnly())

    class WrongShape:
        rendered_query = "SELECT 1"
        query_ast = object()

    with pytest.raises(dependencies._Unsupported, match="unsupported_query_shape"):
        dependencies._parse_opaque_query(WrongShape())
    assert dependencies._join_column_type("not a type") is None


def test_opaque_parser_rejects_a_tree_without_default_channel_tokens(monkeypatch):
    tree = SimpleNamespace(
        parser=SimpleNamespace(
            getTokenStream=lambda: SimpleNamespace(tokens=[]),
        ),
    )
    monkeypatch.setattr(dependencies, "cached_definition_tree", lambda *_: tree)

    with pytest.raises(dependencies._Unsupported, match="query_parse_failure"):
        dependencies._parse_opaque_query(
            SimpleNamespace(rendered_query="-- comment", query_ast=None),
        )


def test_metric_filter_and_dimension_contracts_drop_empty_defaults():
    metric = MetricSpec(
        name="ns.total",
        query="SELECT SUM(amount) FROM ns.source",
        required_filters=[
            FilterRequirement(dimension=["ns.country.name"], default=None),
            FilterRequirement(
                dimension=["ns.country.name"],
                default="ns.country.name = 'US'",
            ),
            FilterRequirement(
                dimension=["ns.country.name"],
                default="ns.country.name = 'US'",
            ),
        ],
        recommended_filters=[
            FilterRequirement(
                dimension=["ns.region.name"],
                default="ns.region.name = 'NA'",
            ),
        ],
        required_dimensions=["ns.source.amount"],
    )

    requirements = dependencies._effective_filter_requirements(metric)
    assert len(requirements) == 2
    assert dependencies._required_dimensions_contract(metric) == ["amount"]


def test_required_dimension_contract_keeps_authored_value_when_query_is_invalid():
    metric = MetricSpec(
        name="ns.total",
        query="SELECT (",
        required_dimensions=["ns.source.amount"],
    )

    assert dependencies._required_dimensions_contract(metric) == ["ns.source.amount"]


def test_plain_trim_query_is_supported():
    project = TransformSpec(
        name="ns.project",
        query="SELECT TRIM(amount) FROM ns.source",
    )

    assert dependencies._parse_query(project) is project.query_ast


def test_opaque_relation_references_distinguish_absent_cte_from_visible_cte():
    query = TransformSpec(
        name="ns.project",
        query=(
            "WITH source_rows AS (SELECT amount FROM ns.source) SELECT amount FROM source_rows"
        ),
    )
    nodes = dependencies._opaque_sql_nodes(query)
    table = next(
        node
        for node in nodes or ()
        if isinstance(node, dependencies.SqlBaseParser.TableNameContext)
        and node.getText() == "source_rows"
    )

    assert dependencies._cte_reference_status(table, "absent") == "absent"
    assert dependencies._cte_reference_status(table, "source_rows") == "visible"
    assert dependencies._visible_cte_names(table) == {"source_rows"}
    assert dependencies._opaque_relation_references(query, nodes) == (
        {"ns.source"},
        False,
    )
    assert dependencies._opaque_relation_references(query, []) == (set(), False)
    assert not dependencies._opaque_relation_references(query)[1]


@pytest.mark.parametrize(
    "multipart_identifier",
    [
        lambda: None,
        lambda: SimpleNamespace(parts=[]),
        lambda: SimpleNamespace(parts=[SimpleNamespace(getText=lambda: "")]),
    ],
)
def test_malformed_table_context_is_unresolved(monkeypatch, multipart_identifier):
    project = TransformSpec(name="ns.project", query="SELECT amount FROM ns.source")
    nodes = dependencies._opaque_sql_nodes(project)
    table = next(
        node
        for node in nodes or ()
        if isinstance(node, dependencies.SqlBaseParser.TableNameContext)
    )
    monkeypatch.setattr(table, "multipartIdentifier", lambda: multipart_identifier())

    assert dependencies._opaque_relation_references(project, [table]) == (set(), True)


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("SELECT s.amount FROM ns.source AS s", ({"ns.source"}, set(), False)),
        (
            "SELECT s.profile.country FROM ns.source AS s",
            ({"ns.source"}, set(), False),
        ),
        (
            (
                "SELECT p.profile.country FROM (SELECT amount, profile FROM ns.source) AS p"
            ),
            ({"ns.source"}, set(), False),
        ),
        (
            ("SELECT p.profile.country FROM (SELECT s.* FROM ns.source AS s) AS p"),
            ({"ns.source"}, set(), False),
        ),
        ("SELECT t.col FROM VALUES (1) AS t(col)", (set(), set(), False)),
        ("SELECT r.x FROM RANGE(10) AS r(x)", (set(), set(), False)),
        (
            (
                "SELECT COUNT(*) FROM ns.source LATERAL VIEW EXPLODE(items) item_rows AS item"
            ),
            ({"ns.source"}, set(), False),
        ),
    ],
)
def test_opaque_relation_and_column_bindings(query, expected):
    source = _source(columns=("amount", "profile", "items"))
    project = TransformSpec(name="ns.project", query=query)

    assert (
        dependencies._opaque_sql_references(
            project,
            {source.rendered_name: source, project.rendered_name: project},
        )
        == expected
    )


def test_opaque_relation_bindings_handle_unaliased_derived_queries():
    source = _source(columns=("amount",))
    project = TransformSpec(
        name="ns.project",
        query="SELECT amount FROM (SELECT amount FROM ns.source)",
    )

    assert dependencies._opaque_sql_references(
        project,
        {source.rendered_name: source, project.rendered_name: project},
    ) == ({"ns.source"}, set(), False)


def test_opaque_relation_bindings_handle_parenthesized_relations():
    source = _source(columns=("amount",))
    project = TransformSpec(
        name="ns.project",
        query="SELECT r.amount FROM (ns.source) AS r",
    )

    assert dependencies._opaque_sql_references(
        project,
        {source.rendered_name: source, project.rendered_name: project},
    ) == ({"ns.source"}, set(), False)


def test_opaque_relation_bindings_flag_duplicate_aliases():
    left = _source("ns.left", columns=("amount",))
    right = _source("ns.right", columns=("amount",))
    project = TransformSpec(
        name="ns.project",
        query=(
            "SELECT x.amount FROM ns.left AS x JOIN ns.right AS x ON ns.left.amount = ns.right.amount"
        ),
    )

    assert dependencies._opaque_sql_references(
        project,
        {node.rendered_name: node for node in (left, right, project)},
    ) == ({"ns.left", "ns.right"}, set(), True)


def test_opaque_sql_references_handle_incomplete_parse_contexts(monkeypatch):
    source = _source(columns=("amount",))
    project = TransformSpec(name="ns.project", query="SELECT amount FROM ns.source")

    with monkeypatch.context() as patch:
        nodes = dependencies._opaque_sql_nodes(project)
        table = next(
            node
            for node in nodes or ()
            if isinstance(node, dependencies.SqlBaseParser.TableNameContext)
        )
        patch.setattr(table, "parentCtx", None)
        assert dependencies._opaque_sql_references(
            project,
            {source.rendered_name: source},
        ) == ({"ns.source"}, set(), False)

    with monkeypatch.context() as patch:
        nodes = dependencies._opaque_sql_nodes(project)
        table = next(
            node
            for node in nodes or ()
            if isinstance(node, dependencies.SqlBaseParser.TableNameContext)
        )
        patch.setattr(table, "multipartIdentifier", lambda: None)
        assert dependencies._opaque_sql_references(
            project,
            {source.rendered_name: source},
        ) == (set(), set(), True)

    with monkeypatch.context() as patch:
        nodes = dependencies._opaque_sql_nodes(project)
        table = next(
            node
            for node in nodes or ()
            if isinstance(node, dependencies.SqlBaseParser.TableNameContext)
        )
        patch.setattr(
            table,
            "multipartIdentifier",
            lambda: SimpleNamespace(parts=[]),
        )
        assert dependencies._opaque_sql_references(
            project,
            {source.rendered_name: source},
        ) == (set(), set(), True)


def test_opaque_sql_references_tolerate_a_provider_missing_from_specs(monkeypatch):
    project = TransformSpec(
        name="ns.project",
        query="SELECT external.table.value FROM external.table",
    )
    monkeypatch.setattr(
        dependencies,
        "_resolve_node_name",
        lambda reference, specs: (
            "missing.node" if reference == "external.table" else None
        ),
    )

    assert dependencies._opaque_sql_references(project, {}) == (
        {"external.table"},
        set(),
        False,
    )


def test_opaque_relation_output_names_tolerate_a_missing_select_sequence(monkeypatch):
    source = _source(columns=("profile",))
    project = TransformSpec(
        name="ns.project",
        query=("SELECT p.profile.country FROM (SELECT profile FROM ns.source) AS p"),
    )
    nodes = dependencies._opaque_sql_nodes(project)
    inner_select = next(
        node
        for node in nodes or ()
        if isinstance(node, dependencies.SqlBaseParser.SelectClauseContext)
        and node.getText().startswith("SELECTprofile")
    )
    monkeypatch.setattr(inner_select, "namedExpressionSeq", lambda: None)

    assert dependencies._opaque_sql_references(
        project,
        {source.rendered_name: source, project.rendered_name: project},
    ) == ({"ns.source"}, set(), False)


def test_opaque_sql_references_use_captured_schema_and_mark_missing_provider():
    project = TransformSpec(
        name="ns.project",
        query="SELECT external.value FROM external.table",
    )

    references = dependencies._opaque_sql_references(project, {})
    assert references[0] == {"external.table"}
    assert references[2]
    assert dependencies._fallback_parent_names(
        project,
        {},
        project.query_ast,
        opaque_relations={"unresolved.table"},
        opaque_references_unresolved=True,
    ) == (set(), True)


def test_opaque_dimension_references_flag_duplicate_dimension_aliases():
    source = _source(columns=("amount",))
    first = DimensionSpec(
        name="ns.location",
        query="SELECT amount AS country FROM ns.source",
        columns=[ColumnSpec(name="country", type="string")],
    )
    second = DimensionSpec(
        name="other.location",
        query="SELECT amount AS country FROM ns.source",
        columns=[ColumnSpec(name="country", type="string")],
    )
    project = TransformSpec(
        name="ns.project",
        query="SELECT COUNT(*) FILTER (WHERE location.country = 'US') FROM ns.source",
    )

    relations, dimensions, unresolved = dependencies._opaque_sql_references(
        project,
        {item.rendered_name: item for item in (source, first, second, project)},
    )

    assert relations == {"ns.source"}
    assert dimensions == set()
    assert unresolved


def test_opaque_dimension_reference_from_visible_cte_is_not_a_dimension():
    source = _source(columns=("amount", "profile"))
    project = TransformSpec(
        name="ns.project",
        query=(
            "WITH country AS (SELECT profile FROM ns.source) "
            "SELECT COUNT(*) FILTER (WHERE country.profile = 'US') FROM country"
        ),
    )
    references = dependencies._opaque_sql_references(
        project,
        {source.rendered_name: source, project.rendered_name: project},
    )

    assert references == ({"ns.source"}, set(), False)


def test_opaque_dereference_ignores_non_column_roots_and_visible_ctes():
    source = _source(columns=("payload",))
    project = TransformSpec(
        name="ns.project",
        query=(
            "WITH country AS (SELECT payload FROM ns.source) "
            "SELECT get_json_object(payload, '$.x').country, "
            "country.payload.country FROM ns.source"
        ),
    )

    assert dependencies._opaque_sql_references(
        project,
        {source.rendered_name: source, project.rendered_name: project},
    ) == ({"ns.source"}, set(), False)


def test_opaque_dereference_does_not_bind_outer_columns_as_lambda_variables():
    source = _source(columns=("items", "profile"))
    project = TransformSpec(
        name="ns.project",
        query=("SELECT transform(items, item -> profile.country) FROM ns.source"),
    )

    assert dependencies._opaque_sql_references(
        project,
        {source.rendered_name: source, project.rendered_name: project},
    ) == ({"ns.source"}, set(), False)


def test_opaque_dereference_does_not_assume_an_unselected_derived_output():
    source = _source(columns=("amount",))
    project = TransformSpec(
        name="ns.project",
        query=("SELECT stray.country FROM (SELECT amount FROM ns.source) AS p"),
    )

    assert dependencies._opaque_sql_references(
        project,
        {source.rendered_name: source, project.rendered_name: project},
    ) == ({"ns.source"}, set(), True)


def test_fallback_binds_struct_columns_using_resolved_input_schemas():
    source = _source(columns=("profile",))
    other = _source("ns.other", columns=("amount",))
    project = TransformSpec(
        name="ns.project",
        query=(
            "SELECT profile.country FROM ns.source JOIN ns.other ON ns.source.amount = ns.other.amount"
        ),
    )
    specs = {node.rendered_name: node for node in (source, other, project)}

    assert dependencies._bound_struct_references(
        project.query_ast,
        specs,
        schemas=None,
    ) == {"profile"}
    assert dependencies._fallback_parent_names(project, specs, project.query_ast) == (
        {"ns.source", "ns.other"},
        False,
    )


def test_fallback_parse_failures_are_unresolved(monkeypatch):
    import datajunction_server.internal.deployment.utils as deployment_utils

    source = _source()
    project = TransformSpec(name="ns.project", query="SELECT amount FROM ns.source")

    def fail_query(_query, *, is_metric=False):
        raise ValueError("invalid query")

    monkeypatch.setattr(deployment_utils, "extract_upstream_candidates", fail_query)

    assert dependencies._fallback_parent_names(
        project,
        {source.rendered_name: source},
        project.query_ast,
    ) == (set(), True)


def test_metric_without_from_marks_unqualified_required_dimension_unresolved():
    metric = MetricSpec(
        name="ns.metric",
        query="SELECT 1",
        required_dimensions=["amount"],
    )

    assert dependencies._fallback_parent_names(
        metric,
        {},
        metric.query_ast,
    ) == (set(), True)


def test_opaque_sql_helpers_handle_missing_nodes_and_cte_scope():
    class Missing:
        rendered_query = None

    assert dependencies._opaque_sql_references(Missing(), {}) == (set(), set(), True)
    assert dependencies._opaque_relation_references(Missing()) == (set(), True)
