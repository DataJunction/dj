"""Malformed SQL inputs keep v2 fingerprints conservative."""

from unittest.mock import Mock

import pytest

from datajunction_server.models.deployment import ColumnSpec, CubeSpec
from datajunction_server.semantic_fingerprints import v2_dependencies
from datajunction_server.semantic_fingerprints.v2 import (
    SemanticGraphSnapshot,
)
from datajunction_server.sql.parsing.backends.exceptions import DJParseException
from tests.internal.deployment.fingerprints_v2_test import evaluate, project, source


@pytest.mark.parametrize("helper", ["_parse_query", "_parse_opaque_query"])
def test_parse_query_rejects_non_query_ast(helper):
    class Spec:
        rendered_query = "SELECT 1"
        query_ast = object()

    with pytest.raises(v2_dependencies._Unsupported, match="unsupported_query_shape"):
        getattr(v2_dependencies, helper)(Spec())


@pytest.mark.parametrize("query", [None, "SELECT ("])
def test_missing_or_malformed_opaque_sql_has_unresolved_references(query):
    class Spec:
        rendered_query = query

    assert v2_dependencies._opaque_sql_nodes(Spec()) is None
    assert v2_dependencies._opaque_relation_references(Spec()) == (set(), True)
    assert v2_dependencies._opaque_sql_references(Spec(), {}) == (set(), set(), True)


def test_numeric_literal_count_mismatch_is_unsupported(monkeypatch):
    query = project("SELECT amount + 1 AS value FROM ns.source").query_ast
    no_number_tree = v2_dependencies.cached_definition_tree(
        "SELECT amount FROM ns.source",
        "singleStatement",
    )
    monkeypatch.setattr(
        v2_dependencies,
        "cached_definition_tree",
        lambda *_: no_number_tree,
    )

    with pytest.raises(
        v2_dependencies._Unsupported,
        match="unsupported_numeric_literal",
    ):
        v2_dependencies._numeric_literals(
            query,
            "SELECT amount + 1 AS value FROM ns.source",
        )


def test_uncached_source_schema_rejects_duplicate_columns():
    duplicate = [
        ColumnSpec(name="amount", type="double"),
        ColumnSpec(name="AMOUNT", type="bigint"),
    ]
    spec = source().model_copy(update={"columns": duplicate})
    snapshot = SemanticGraphSnapshot({"ns.source": spec})

    with pytest.raises(
        v2_dependencies._Unsupported,
        match="duplicate_source_column_schema",
    ):
        v2_dependencies._query_schema(
            "ns.source",
            snapshot._specs["ns.source"],
            snapshot,
            snapshot._specs,
            {},
        )


@pytest.mark.parametrize(
    ("query", "output_names"),
    [
        ("SELECT amount FROM ns.source", ()),
        ("SELECT amount, debug FROM ns.source", ("same", "same")),
    ],
)
def test_query_definition_rejects_inconsistent_output_names(query, output_names):
    source_spec = source()
    transform = project(query)
    snapshot = SemanticGraphSnapshot(
        {"ns.source": source_spec, "ns.project": transform},
    )

    with pytest.raises(v2_dependencies._Unsupported, match="duplicate_output_name"):
        v2_dependencies._query_definitions(
            "ns.project",
            snapshot._specs["ns.project"],
            snapshot,
            snapshot._specs,
            output_names,
            {"ns.source": tuple(source_spec.columns or ())},
            relation_cache={},
            ancestry_cache={},
            join_column_cache={},
        )


def test_cube_dependency_context_is_unknown(monkeypatch):
    cube = CubeSpec(
        name="ns.cube",
        metrics=["ns.total"],
        columns=[ColumnSpec(name="total", type="bigint")],
    )
    monkeypatch.setattr(
        v2_dependencies,
        "_query_schema",
        lambda *args: tuple(cube.columns or ()),
    )

    result = evaluate(cube)

    assert result.nodes["ns.cube"].precision == "unknown"
    assert "cube_dependency_context_unsupported" in result.nodes["ns.cube"].reasons


@pytest.mark.parametrize(
    ("helper", "error_type", "reason"),
    [
        ("_query_schema", DJParseException, "query_parse_failure"),
        ("_query_schema", TypeError, "query_parse_failure"),
        ("_query_schema", ValueError, "query_parse_failure"),
        ("_query_definitions", DJParseException, "query_parse_failure"),
        ("_query_definitions", TypeError, "unsupported_query_shape"),
        ("_query_definitions", ValueError, "unsupported_query_shape"),
    ],
)
def test_extraction_errors_produce_unknown_fingerprints(
    monkeypatch,
    helper,
    error_type,
    reason,
):
    monkeypatch.setattr(
        v2_dependencies,
        helper,
        Mock(side_effect=error_type("injected extraction failure")),
    )

    result = evaluate(project())

    assert result.nodes["ns.project"].precision == "unknown"
    assert reason in result.nodes["ns.project"].reasons
