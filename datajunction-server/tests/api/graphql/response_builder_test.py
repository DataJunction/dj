"""
Tests for the response builder: SQL-SQL planner-supported queries answered without the
graphql-core executor must match the executor's output exactly.
"""

import json
import random
from typing import Any
from unittest import mock

import pytest
from httpx import AsyncClient

from datajunction_server.api.graphql import main as graphql_main
from datajunction_server.api.graphql import sql_planner as sql_planner_module
from datajunction_server.api.graphql.response_builder import Compiled, NullViolation

from .sql_planner_test import INDEXER_QUERY, sql_planner, seeded, settings_override  # noqa: F401

builder = graphql_main.response_builder

# Selectable fields: (scalars, {object field: spec}), mirroring the SQL planner's declarations.
Spec = tuple[list[str], dict[str, Any]]
USER: Spec = (["id", "username", "email", "name"], {})
TAG: Spec = (["name", "tagType", "description", "displayName", "tagMetadata"], {})
GIT: Spec = (["repo", "branch", "parentNamespace"], {})
REVISION: Spec = (
    [
        "id",
        "type",
        "name",
        "displayName",
        "version",
        "status",
        "mode",
        "description",
        "updatedAt",
        "customMetadata",
        "schema_",
        "table",
        "primaryKey",
    ],
    {
        "catalog": (["name"], {}),
        "columns": (["name", "displayName", "description", "type"], {}),
        "dimensionLinks": (
            ["role", "joinType", "joinCardinality", "joinSql"],
            {"dimension": (["name"], {})},
        ),
    },
)
NODE = (
    ["id", "name", "type", "currentVersion", "createdAt", "deactivatedAt"],
    {
        "createdBy": USER,
        "owners": USER,
        "tags": TAG,
        "gitInfo": GIT,
        "current": REVISION,
    },
)
PAGE_INFO = ["hasNextPage", "hasPrevPage", "startCursor", "endCursor"]


def with_builder(enabled: bool):
    """The SQL planner on with the response builder on or off."""
    return settings_override(
        graphql_sql_planner=True,
        graphql_response_builder=enabled,
    )


def selection(spec, rng: random.Random, depth: int = 0) -> str:
    """A random non-empty selection over ``spec``, with aliases and __typename."""
    scalars, objects = spec
    parts = [f for f in scalars if rng.random() < 0.4]
    parts += [
        f"{name} {{ {selection(sub, rng, depth + 1)} }}"
        for name, sub in objects.items()
        if rng.random() < 0.5
    ]
    if not parts:
        parts.append(rng.choice(scalars))
    if rng.random() < 0.3:
        parts.append("__typename")
    parts = [
        f"a{i}: {p}"
        if rng.random() < 0.25 and "{" not in p and p != "__typename"
        else p
        for i, p in enumerate(parts)
    ]
    rng.shuffle(parts)
    return " ".join(parts)


def random_query(seed: int) -> str:
    rng = random.Random(seed)
    info = " ".join(f for f in PAGE_INFO if rng.random() < 0.5) or "hasNextPage"
    return f"""
    query Q($limit: Int, $after: String) {{
      {"page: " if seed % 3 == 0 else ""}findNodesPaginated(limit: $limit, after: $after) {{
        {"__typename" if seed % 2 else ""}
        pageInfo {{ {info} {"__typename" if seed % 4 == 0 else ""} }}
        edges {{ {"__typename" if seed % 5 == 0 else ""} node {{ {selection(NODE, rng)} }} }}
      }}
    }}
    """


async def post(client: AsyncClient, query: str, variables: dict | None = None):
    response = await client.post(
        "/graphql",
        json={"query": query, "variables": variables or {}},
    )
    return response


def canonical(response) -> str:
    """Parsed body re-dumped without sorting keys, so key order is compared."""
    return json.dumps(json.loads(response.text))


async def both(client: AsyncClient, query: str, variables: dict | None = None):
    """Run on the executor and the response builder; return (executor, built, served)."""
    with with_builder(False):
        expected = await post(client, query, variables)
    before = builder.served
    with with_builder(True):
        actual = await post(client, query, variables)
    return expected, actual, builder.served - before


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", range(40))
async def test_response_builder_matches_executor_on_random_selections(
    seeded: AsyncClient,  # noqa: F811
    seed: int,
) -> None:
    """Random selections give the same JSON, key order included."""
    query = random_query(seed)
    expected, actual, served = await both(seeded, query, {"limit": 9})
    assert expected.status_code == actual.status_code == 200
    assert "errors" not in expected.json(), query
    assert served == 1, query
    assert canonical(actual) == canonical(expected)
    assert actual.headers["content-type"] == expected.headers["content-type"]


@pytest.mark.asyncio
async def test_response_builder_matches_executor_on_indexer_pages(
    seeded: AsyncClient,  # noqa: F811
) -> None:
    """A multi-page walk with cursors matches page by page."""
    after = None
    pages = 0
    while True:
        expected, actual, served = await both(
            seeded,
            INDEXER_QUERY,
            {"limit": 11, "after": after},
        )
        assert served == 1
        assert canonical(actual) == canonical(expected)
        page = actual.json()["data"]["findNodesPaginated"]["pageInfo"]
        pages += 1
        if not page["hasNextPage"]:
            break
        after = page["endCursor"]
    assert pages > 3


@pytest.mark.asyncio
async def test_response_builder_arguments_and_fragments(seeded: AsyncClient) -> None:  # noqa: F811
    """Literal and variable arguments, enums, and simple fragments are served."""
    query = """
    query Q($names: [String!], $types: [NodeType!]) {
      findNodesPaginated(limit: 50, names: $names, nodeTypes: $types, namespace: "default") {
        edges { node { ...Basic ... on Node { current { name } } } }
      }
    }
    fragment Basic on Node { name type createdBy { username } }
    """
    for variables in (
        {"types": ["DIMENSION"]},
        {"names": ["default.hard_hat"], "types": None},
        {},
    ):
        expected, actual, served = await both(seeded, query, variables)
        assert served == 1
        assert canonical(actual) == canonical(expected)
        assert json.loads(actual.text)["data"]["findNodesPaginated"]["edges"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query",
    [
        # Directives anywhere.
        "{ findNodesPaginated(limit: 3) { edges { node { name @include(if: true) } } } }",
        "query Q($s: Boolean!) { findNodesPaginated(limit: 3) { edges { node { name } } @skip(if: $s) } }",
        # Arguments the SQL planner does not support, and nested arguments.
        '{ findNodesPaginated(limit: 3, fragment: "repair") { edges { node { name } } } }',
        "{ findNodesPaginated(limit: 3, ascending: true) { edges { node { name } } } }",
        '{ findNodesPaginated(limit: 3) { edges { node { current { columns(attributes: ["primary_key"]) { name } } } } } }',
        # Fields the SQL planner does not declare, and totalCount.
        "{ findNodesPaginated(limit: 3) { edges { node { name current { query } } } } }",
        "{ findNodesPaginated(limit: 3) { totalCount edges { node { name } } } }",
        # Another root field, several root fields, and a repeated response key.
        "{ listTagTypes }",
        "{ findNodesPaginated(limit: 2) { edges { node { name } } } listTagTypes }",
        "{ findNodesPaginated(limit: 3) { edges { node { name name } } } }",
        # A fragment whose type condition is not the static type, and one on the root.
        "{ ...R } fragment R on Query { findNodesPaginated(limit: 3) { edges { node { name } } } }",
        "{ findNodesPaginated(limit: 3) { edges { node { ... on NodeRevision { name } name } } } }",
        # A mutation-less non-query and a named operation that is not selected.
        "query A { listTagTypes } query B { findNodesPaginated(limit: 3) { edges { node { name } } } }",
    ],
)
async def test_response_builder_declines(seeded: AsyncClient, query: str) -> None:  # noqa: F811
    """Anything unsupported is answered by the executor, unchanged."""
    expected, actual, served = await both(seeded, query)
    assert served == 0
    assert actual.status_code == expected.status_code
    assert canonical(actual) == canonical(expected)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query,variables",
    [
        ("{ findNodesPaginated(limit: 3) { edges { node { nope } } } }", None),
        ("{ findNodesPaginated(limit: 3 { edges }", None),
        (
            "query Q($limit: Int!) { findNodesPaginated(limit: $limit) { edges { node { name } } } }",
            {},
        ),
        (
            "query Q($limit: Int) { findNodesPaginated(limit: $limit) { edges { node { name } } } }",
            {"limit": "ten"},
        ),
        ("query { findNodesPaginated(limit: 3) { edges { node { name } } } }", None),
    ],
)
async def test_response_builder_errors_match_executor(
    seeded: AsyncClient,  # noqa: F811
    query: str,
    variables: dict | None,
) -> None:
    """Invalid documents and variables return the executor's error output."""
    expected, actual, _ = await both(seeded, query, variables)
    assert actual.status_code == expected.status_code
    assert canonical(actual) == canonical(expected)


@pytest.mark.asyncio
async def test_response_builder_kill_switches(seeded: AsyncClient) -> None:  # noqa: F811
    """Either setting off sends the request to the executor."""
    before = builder.served
    with with_builder(False):
        await post(seeded, INDEXER_QUERY, {"limit": 3})
    with settings_override(
        graphql_sql_planner=False,
        graphql_response_builder=True,
    ):
        await post(seeded, INDEXER_QUERY, {"limit": 3})
    assert builder.served == before
    with with_builder(True):
        await post(seeded, INDEXER_QUERY, {"limit": 3})
    assert builder.served == before + 1


@pytest.mark.asyncio
async def test_response_builder_exception_falls_back(
    seeded: AsyncClient,  # noqa: F811
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An exception in the response builder is logged and the executor answers."""
    with with_builder(False):
        expected = await post(seeded, INDEXER_QUERY, {"limit": 5})
    compiled = builder.compiled(INDEXER_QUERY, None)
    assert isinstance(compiled, Compiled)
    before = builder.served
    with (
        with_builder(True),
        mock.patch.object(
            compiled,
            "build",
            side_effect=RuntimeError("boom"),
        ),
    ):
        actual = await post(seeded, INDEXER_QUERY, {"limit": 5})
    assert builder.served == before
    assert "graphql response builder failed" in caplog.text
    assert canonical(actual) == canonical(expected)


@pytest.mark.asyncio
async def test_response_builder_null_violation_falls_back(seeded: AsyncClient) -> None:  # noqa: F811
    """A null in a non-null field is left to the executor's null propagation."""
    real_hydrate = sql_planner_module._hydrate

    def hydrate_with_null_creator(level, row):
        planned = real_hydrate(level, row)
        if getattr(planned, "name", None) == "default.hard_hat":
            planned.created_by = None
        return planned

    query = '{ findNodesPaginated(limit: 100, names: ["default.hard_hat"]) { edges { node { name createdBy { username } } } } }'
    with mock.patch.object(sql_planner_module, "_hydrate", hydrate_with_null_creator):
        expected, actual, served = await both(seeded, query)
    assert "errors" in expected.json()
    assert served == 0
    assert canonical(actual) == canonical(expected)


def test_null_violation_is_an_exception() -> None:
    """The generated builders raise this for a null in a non-null position."""
    with pytest.raises(NullViolation):
        from datajunction_server.api.graphql.response_builder import _null

        _null()


@pytest.mark.asyncio
async def test_response_builder_operation_name_and_cache(seeded: AsyncClient) -> None:  # noqa: F811
    """The named operation is served, and the compile cache is bounded."""
    query = """
    query A { listTagTypes }
    query B { findNodesPaginated(limit: 3) { edges { node { name } } } }
    """
    before = builder.served
    with with_builder(True):
        actual = await seeded.post(
            "/graphql",
            json={"query": query, "operationName": "B"},
        )
        missing = await seeded.post(
            "/graphql",
            json={"query": query, "operationName": "C"},
        )
    with with_builder(False):
        expected = await seeded.post(
            "/graphql",
            json={"query": query, "operationName": "B"},
        )
        expected_missing = await seeded.post(
            "/graphql",
            json={"query": query, "operationName": "C"},
        )
    assert builder.served == before + 1
    assert canonical(actual) == canonical(expected)
    assert (missing.status_code, missing.text) == (
        expected_missing.status_code,
        expected_missing.text,
    )
    with mock.patch("datajunction_server.api.graphql.response_builder._CACHE_LIMIT", 1):
        builder.compiled("{ listTagTypes }", None)
        builder.compiled("{ listDialects { name } }", None)
        assert len(builder.cache) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("cursor", ["not-a-cursor", "eyJjcmVhdGVkX2F0IjogMX0="])
async def test_response_builder_bad_cursor_matches_executor(
    seeded: AsyncClient,  # noqa: F811
    cursor: str,
) -> None:
    """A cursor the SQL planner cannot use ends the same way on both paths."""
    expected, actual, served = await both(seeded, INDEXER_QUERY, {"after": cursor})
    assert served == 0
    assert canonical(actual) == canonical(expected)


@pytest.mark.asyncio
async def test_response_builder_logs_slow_requests(
    seeded: AsyncClient,  # noqa: F811
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A slow response-builder request is logged like a slow resolver."""
    with with_builder(True), mock.patch.object(builder, "slow_ms", 0.0):
        await post(seeded, INDEXER_QUERY, {"limit": 2})
    assert "slow_resolver path=['findNodesPaginated']" in caplog.text
