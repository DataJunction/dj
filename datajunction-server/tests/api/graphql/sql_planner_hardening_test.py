"""
Edge-case parity (ORM path vs SQL planner), ordering contracts, hostile names,
and guards against schema drift for the SQL planner.
"""

import json
from typing import Any
from datetime import UTC, datetime
from unittest import mock

import pytest
import pytest_asyncio
import sqlalchemy as sa
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

from datajunction_server.api.graphql import main as graphql_main
from datajunction_server.api.graphql import sql_planner as sql_planner_module
from datajunction_server.api.graphql.sql_planner import (
    AVAILABILITY,
    CATALOG,
    COLUMN,
    DIMENSION_LINK,
    DIMENSION_NODE,
    NODE,
    REVISION,
    TAG,
    USER,
    FieldType,
)
from datajunction_server.database.base import Base
from datajunction_server.database.dimensionlink import DimensionLink
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.models.node import NodeCursor

from .sql_planner_test import (  # noqa: F401
    INDEXER_QUERY,
    graphql,
    seeded,
    settings_override,
    sql_planner,
)

# Selectable fields: (scalars, {object field: spec}), mirroring the SQL planner's
# declarations. FULL_QUERY selects every one so each is compared.
Spec = tuple[list[str], dict[str, Any]]
USER_SPEC: Spec = (["id", "username", "email", "name"], {})
TAG_SPEC: Spec = (["name", "tagType", "description", "displayName", "tagMetadata"], {})
GIT_SPEC: Spec = (["repo", "branch", "parentNamespace"], {})
REVISION_SPEC: Spec = (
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
NODE_SPEC = (
    ["id", "name", "type", "currentVersion", "createdAt", "deactivatedAt"],
    {
        "createdBy": USER_SPEC,
        "owners": USER_SPEC,
        "tags": TAG_SPEC,
        "gitInfo": GIT_SPEC,
        "current": REVISION_SPEC,
    },
)


async def post(client: AsyncClient, query: str, variables: dict | None = None):
    return await client.post(
        "/graphql",
        json={"query": query, "variables": variables or {}},
    )


def full_selection(spec) -> str:
    """Every declared field, so each one is compared."""
    scalars, objects = spec
    nested = [f"{name} {{ {full_selection(sub)} }}" for name, sub in objects.items()]
    return " ".join(scalars + nested)


FULL_QUERY = f"""
query Q($limit: Int, $after: String) {{
  findNodesPaginated(limit: $limit, after: $after) {{
    pageInfo {{ hasNextPage hasPrevPage startCursor endCursor }}
    edges {{ node {{ {full_selection(NODE_SPEC)} }} }}
  }}
}}
"""


def unordered_sets(response) -> str:
    """
    The parsed body with owners and tags sorted: the ORM path has no ordering for
    them, and its own order varies between runs on small tables.
    """

    def normalize(value):
        if isinstance(value, dict):
            return {
                key: sorted(map(normalize, item), key=json.dumps)
                if key in ("owners", "tags") and isinstance(item, list)
                else normalize(item)
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [normalize(item) for item in value]
        return value

    return json.dumps(normalize(json.loads(response.text)))


async def both_paths(client: AsyncClient, query: str, variables: dict | None = None):
    """Run on the ORM path and the SQL planner; both must agree. Returns the ORM response."""
    with sql_planner(False):
        orm = await post(client, query, variables)
    with sql_planner(True):
        planned = await post(client, query, variables)
    assert unordered_sets(planned) == unordered_sets(orm)
    return orm


async def walk(client: AsyncClient, limit: int, query: str = FULL_QUERY):
    """Every page of a crawl, checking both paths agree on each."""
    after, pages, names = None, 0, []
    while True:
        orm = await both_paths(client, query, {"limit": limit, "after": after})
        page = orm.json()["data"]["findNodesPaginated"]
        names += [e["node"]["name"] for e in page["edges"]]
        pages += 1
        if not page["pageInfo"]["hasNextPage"]:
            return pages, names
        after = page["pageInfo"]["endCursor"]
        assert pages < 500


@pytest_asyncio.fixture
async def nasty(seeded: AsyncClient, session: AsyncSession):  # noqa: F811
    """Roads data bent into awkward shapes."""

    async def run(sql: str, **params):
        await session.execute(sa.text(sql), params)

    rows = (
        await session.execute(
            sa.text(
                "select n.name, nr.id from node n join noderevision nr "
                "on nr.node_id = n.id and nr.version = n.current_version "
                "where n.deactivated_at is null order by n.id",
            ),
        )
    ).all()
    revision = {name: rid for name, rid in rows}
    names = [name for name, _ in rows]
    assert len(names) > 20
    marks = {
        "reordered": "default.repair_orders",
        "tag_node": "default.contractor",
        "owner_node": "default.dispatcher",
        "no_current": names[-1],
        "unicode": names[3],
        "big_json": names[4],
        "timestamps": names[5:8],
        "ties": names[8:11],
        "long_columns": names[11],
        "no_columns": names[12],
        "attributes": names[13],
    }

    # Columns whose ``order`` is the reverse of their ids.
    await run(
        'update "column" set "order" = 1000 - "order" where node_revision_id = :r',
        r=revision[marks["reordered"]],
    )
    # Owners and tags attached in the opposite order to their ids.
    ids = []
    for username in ("owner.a", "owner.b", "owner.c"):
        await run(
            "insert into users (username, oauth_provider, is_admin, kind) "
            "values (:u, 'BASIC', false, 'USER')",
            u=username,
        )
        ids.append(
            (
                await session.execute(
                    sa.text("select id from users where username = :u"),
                    {"u": username},
                )
            ).scalar_one(),
        )
    node_id = (
        await session.execute(
            sa.text("select id from node where name = :n"),
            {"n": marks["owner_node"]},
        )
    ).scalar_one()
    for user_id in reversed(ids):
        await run(
            "insert into node_owners (node_id, user_id) values (:n, :u)",
            n=node_id,
            u=user_id,
        )
    # Unicode, emoji, quotes and control characters.
    await run(
        "update noderevision set display_name = :d, description = :t, "
        "custom_metadata = cast(:m as jsonb) where id = :r",
        d="Ünïcödé 日本語 🎉",
        t='line1\nline2\t"quoted" \\ back </script>   \U0001f600',
        m=json.dumps({"ключ": "значение", "🎉": ["日本", None, True, 1.5e-7]}),
        r=revision[marks["unicode"]],
    )
    # Large, deeply nested JSON with integers beyond 64 bits.
    nested: dict = {"leaf": 1}
    for depth in range(40):
        nested = {f"level{depth}": nested, "list": list(range(depth))}
    await run(
        "update noderevision set custom_metadata = cast(:m as jsonb) where id = :r",
        m=json.dumps(
            {
                "nested": nested,
                "wide": {f"key{i}": [i, str(i), None, i / 7] for i in range(2000)},
                "huge_int": 123456789012345678901234567890,
                "float": 1e22,
                "negative_zero": -0.0,
            },
        ),
        r=revision[marks["big_json"]],
    )
    # Timestamps with and without microseconds.
    for name, stamp in zip(
        marks["timestamps"],
        [
            "2026-01-01 00:00:00+00",
            "2026-01-01 00:00:00.000001+00",
            "2026-01-01 05:30:59.999999+05:30",
        ],
        strict=True,
    ):
        await run(
            "update noderevision set updated_at = cast(:s as timestamptz) where id = :r",
            s=stamp,
            r=revision[name],
        )
    # Equal created_at, so only the id breaks the tie when paging.
    for name in marks["ties"]:
        await run(
            "update node set created_at = cast(:s as timestamptz) where name = :n",
            s="2020-02-02 02:02:02.222222+00",
            n=name,
        )
    # A very long column list.
    await run(
        'insert into "column" (name, type, "order", node_revision_id) '
        "select 'long_' || g, 'string', 5000 + g, :r from generate_series(1, 3000) g",
        r=revision[marks["long_columns"]],
    )
    # No columns at all.
    await run(
        'delete from "column" where node_revision_id = :r',
        r=revision[marks["no_columns"]],
    )
    # Attributes on columns, none of them the primary key.
    await run(
        "delete from columnattribute where column_id in "
        '(select id from "column" where node_revision_id = :r)',
        r=revision[marks["attributes"]],
    )
    await run(
        "insert into attributetype (namespace, name, description) "
        "values ('system', 'tagged', 'a non primary key attribute')",
    )
    await run(
        "insert into columnattribute (attribute_type_id, column_id) "
        "select (select id from attributetype where name = 'tagged'), c.id "
        'from "column" c where c.node_revision_id = :r',
        r=revision[marks["attributes"]],
    )
    # No current revision.
    await run(
        "update node set current_version = 'v999' where name = :n",
        n=marks["no_current"],
    )
    await session.commit()
    session.expunge_all()
    return seeded, marks


@pytest.mark.asyncio
async def test_edge_cases_agree_on_both_paths(nasty) -> None:
    """Awkward data gives the same JSON on the ORM path and SQL planner."""
    client, marks = nasty
    orm = await both_paths(client, FULL_QUERY, {"limit": 500})
    nodes = {
        e["node"]["name"]: e["node"]
        for e in orm.json()["data"]["findNodesPaginated"]["edges"]
    }
    assert marks["no_current"] not in nodes  # skipped, as on the ORM path
    assert nodes[marks["unicode"]]["current"]["displayName"] == "Ünïcödé 日本語 🎉"
    big = nodes[marks["big_json"]]["current"]["customMetadata"]
    assert big["huge_int"] == 123456789012345678901234567890
    assert len(nodes[marks["long_columns"]]["current"]["columns"]) >= 3000
    assert nodes[marks["no_columns"]]["current"]["columns"] == []
    assert nodes[marks["no_columns"]]["current"]["primaryKey"] == []
    assert nodes[marks["attributes"]]["current"]["primaryKey"] == []
    assert nodes["default.contractor"]["owners"] == []
    assert nodes["default.contractor"]["current"]["catalog"] is None
    microseconds = {nodes[name]["current"]["updatedAt"] for name in marks["timestamps"]}
    assert len(microseconds) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [1, 7, 500])
async def test_paging_agrees_on_both_paths(nasty, limit: int) -> None:
    """Every page, at small and large limits, including rows tied on created_at."""
    client, marks = nasty
    query = INDEXER_QUERY
    pages, names = await walk(client, limit, query)
    assert len(names) == len(set(names))
    assert marks["no_current"] not in names
    assert pages >= (1 if limit == 500 else 3)
    for name in marks["ties"]:
        assert name in names


@pytest.mark.asyncio
async def test_ordering_contracts(nasty, session: AsyncSession) -> None:
    """
    Columns follow ``order`` (ids break ties) and dimension links follow id, as
    the ORM relationships declare. Owners and tags have no ORM ordering, so the
    SQL planner declares none either; they are compared as sets.
    """
    client, marks = nasty
    for name, expected_owner_count in (("default.dispatcher", 3),):
        query = (
            '{ findNodesPaginated(limit: 500, names: ["%s"]) { edges { node { '
            "owners { username } tags { name } current { columns { name } "
            "dimensionLinks { dimension { name } } } } } } }" % name
        )
        orm = await both_paths(client, query)
        node = orm.json()["data"]["findNodesPaginated"]["edges"][0]["node"]
        assert len(node["owners"]) >= expected_owner_count
    query = (
        '{ findNodesPaginated(limit: 500, names: ["default.repair_orders"]) { edges '
        "{ node { current { columns { name } dimensionLinks { dimension { name } } } } } } }"
    )
    orm = await both_paths(client, query)
    current = orm.json()["data"]["findNodesPaginated"]["edges"][0]["node"]["current"]
    expected = (
        (
            await session.execute(
                sa.text(
                    'select c.name from "column" c join noderevision nr on nr.id = c.node_revision_id '
                    "join node n on n.id = nr.node_id and n.current_version = nr.version "
                    "where n.name = 'default.repair_orders' "
                    'order by c."order", c.id',
                ),
            )
        )
        .scalars()
        .all()
    )
    assert [c["name"] for c in current["columns"]] == expected  # reversed ids
    assert current["dimensionLinks"]

    tags_query = (
        '{ findNodesPaginated(limit: 500, names: ["default.contractor"]) { edges '
        "{ node { tags { name } } } } }"
    )
    await client.post("/nodes/default.contractor/tags/?tag_names=beta&tag_names=alpha")
    orm = await both_paths(client, tags_query)
    tags = orm.json()["data"]["findNodesPaginated"]["edges"][0]["node"]["tags"]
    assert {t["name"] for t in tags} == {"alpha", "beta"}


# --- generated code safety ---------------------------------------------------------

HOSTILE_ALIASES = [
    "_",
    "__",
    "__proto__",
    "__typename_alias",
    "constructor",
    "class",
    "lambda",
    "None",
    "True",
    "import",
    "o",
    "v0",
    "r0",
    "x0",
    "_null",
    "_root",
    "_b1",
    "_s1",
    "_e2",
    "A" * 5000,
    "aaa_bbb_ccc_123",
    "name",  # shadows the real field name
    "Name",
]


@pytest.mark.asyncio
async def test_hostile_but_valid_names_are_only_ever_literals(
    seeded: AsyncClient,  # noqa: F811
) -> None:
    """Aliases and operation names that look like code stay data."""
    fields = " ".join(
        f"{alias}: {target}"
        for alias, target in zip(
            HOSTILE_ALIASES,
            ["name", "type", "currentVersion", "id"] * 8,
            strict=False,
        )
    )
    query = (
        "query __Evil_Op($limit: Int) { "
        "__root: findNodesPaginated(limit: $limit) { "
        f"__typename edges {{ node {{ {fields} __typename }} }} }} }}"
    )
    orm = await both_paths(seeded, query, {"limit": 3})
    node = orm.json()["data"]["__root"]["edges"][0]["node"]
    assert set(HOSTILE_ALIASES) <= set(node)
    assert node[HOSTILE_ALIASES[0]].startswith("v3.") or "." in node[HOSTILE_ALIASES[0]]


# --- schema drift ------------------------------------------------------------------

GRAPHQL_TYPES = {
    "Node": NODE,
    "NodeRevision": REVISION,
    "User": USER,
    "TagBase": TAG,
    "Catalog": CATALOG,
    "Column": COLUMN,
    "DimensionLink": DIMENSION_LINK,
    "NodeName": DIMENSION_NODE,
    "AvailabilityState": AVAILABILITY,
}

# GraphQL fields the SQL planner knowingly does not serve (the ORM path does). A new
# field must be added here or declared, so the decision is explicit.
DECLINED = {
    "Node": {"revisions", "edited_by"},
    "NodeRevision": {
        "query",
        "parents",
        "materializations",
        "required_dimensions",
        "required_dimension_refs",
        "recommended_filters",
        "effective_required_filters",
        "effective_recommended_filters",
        "fixed_grain",
        "reaggregate",
        "metric_metadata",
        "is_derived_metric",
        "is_measure",
        "extracted_measures",
        "cube_filters",
    },
    "User": {"oauth_provider", "is_admin"},
    "TagBase": set(),
    "Catalog": {"engines"},
    "Column": {"attributes", "dimension", "partition"},
    "DimensionLink": {"foreign_keys", "default_value", "default_values"},
    "NodeName": set(),
    "AvailabilityState": set(),
}


def test_every_declared_column_exists_on_its_model() -> None:
    """A renamed or dropped column fails here, not at request time."""

    def check(ftype: FieldType, seen: set) -> None:
        if id(ftype) in seen:
            return
        seen.add(id(ftype))
        for name, expr in ftype.scalars.items():
            if name == "_matches":  # a row count over the association table
                assert expr.table.c.matches is expr
                continue
            assert isinstance(expr, InstrumentedAttribute), name
            column = expr.property.columns[0]
            assert column.table.c[column.key] is column
            assert column.table.name in Base.metadata.tables
        for to_one in ftype.to_one.values():
            check(to_one.type, seen)
        for to_many in ftype.to_many.values():
            check(to_many.type, seen)

    seen: set = set()
    for ftype in GRAPHQL_TYPES.values():
        check(ftype, seen)
    assert len(seen) == len(GRAPHQL_TYPES) + 1  # the internal attribute type


def test_every_graphql_field_is_declared_or_explicitly_declined() -> None:
    """Adding a field to one of these types forces a decision here."""
    schema = graphql_main.schema._schema
    for type_name, ftype in GRAPHQL_TYPES.items():
        declared = (
            set(ftype.scalars)
            | set(ftype.to_one)
            | set(ftype.to_many)
            | set(ftype.derived)
            | set(ftype.loaded)
        )
        fields = {
            f.extensions["strawberry-definition"].python_name
            for f in schema.type_map[type_name].fields.values()
        }
        undecided = fields - declared - DECLINED[type_name]
        assert not undecided, f"{type_name}: decide for {sorted(undecided)}"
        stale = DECLINED[type_name] - fields
        assert not stale, f"{type_name}: no longer exist {sorted(stale)}"
        assert not (DECLINED[type_name] & declared), type_name


def test_planner_declines_every_declined_field() -> None:
    """The declined list is not just documentation: the SQL planner really declines them."""
    from strawberry.types.nodes import SelectedField

    def info_for(path: list[str]):
        leaf = SelectedField(name=path[-1], directives={}, arguments={}, selections=[])
        node = leaf
        for name in reversed(path[:-1]):
            node = SelectedField(
                name=name,
                directives={},
                arguments={},
                selections=[node],
            )
        edges = SelectedField(
            name="edges",
            directives={},
            arguments={},
            selections=[
                SelectedField(
                    name="node",
                    directives={},
                    arguments={},
                    selections=[node],
                ),
            ],
        )
        return mock.Mock(
            selected_fields=[
                SelectedField(
                    name="findNodesPaginated",
                    directives={},
                    arguments={},
                    selections=[edges],
                ),
            ],
        )

    from strawberry.utils.str_converters import to_camel_case

    paths = {
        "Node": ["{}"],
        "NodeRevision": ["current", "{}"],
    }
    for type_name, prefix in paths.items():
        for name in DECLINED[type_name]:
            path = [p if p != "{}" else to_camel_case(name) for p in prefix]
            with pytest.raises(sql_planner_module.Decline):
                sql_planner_module.plan_page(info_for(path))


@pytest.mark.asyncio
async def test_cursor_for_another_sort_and_empty_pages(
    seeded: AsyncClient,  # noqa: F811
) -> None:
    """A cursor from another sort order, and a page with no rows, match the ORM path."""
    other_sort = NodeCursor(
        created_at=datetime(2030, 1, 1, tzinfo=UTC),  # type: ignore[arg-type]
        id=1,
        sort_by="name",
        sort_value="v:a",
    ).encode()
    with sql_planner(False):
        expected = await post(seeded, INDEXER_QUERY, {"after": other_sort})
    with sql_planner(True):
        actual = await post(seeded, INDEXER_QUERY, {"after": other_sort})
    assert "errors" in expected.json()
    assert actual.json() == expected.json()

    query = '{ findNodesPaginated(limit: 5, names: ["no.such.node"]) { edges { node { name } } } }'
    orm = await both_paths(seeded, query)
    assert orm.json()["data"]["findNodesPaginated"]["edges"] == []


@pytest.mark.asyncio
async def test_planner_columns_without_name(seeded: AsyncClient) -> None:  # noqa: F811
    """Selecting column fields but not ``name`` still works; the resolver reads it."""
    for fields in ("type", "description", "displayName type"):
        query = (
            "{ findNodesPaginated(limit: 50) { edges { node { "
            f"current {{ columns {{ {fields} }} }} }} }} }} }}"
        )
        body = (await both_paths(seeded, query)).json()
        assert "errors" not in body, body
        assert body["data"]["findNodesPaginated"]["edges"]


@pytest.mark.asyncio
async def test_planner_dimension_links_skip_deactivated_dimensions(
    seeded: AsyncClient,  # noqa: F811
    session: AsyncSession,
) -> None:
    """Links to deactivated dimensions are dropped whichever link fields are selected."""
    dimension = sa.orm.aliased(Node)
    linked = (
        await session.execute(
            sa.select(dimension.id)
            .select_from(DimensionLink)
            .join(NodeRevision, DimensionLink.node_revision_id == NodeRevision.id)
            .join(
                Node,
                sa.and_(
                    NodeRevision.node_id == Node.id,
                    NodeRevision.version == Node.current_version,
                ),
            )
            .join(dimension, DimensionLink.dimension_id == dimension.id)
            .where(Node.deactivated_at.is_(None), dimension.deactivated_at.is_(None))
            .limit(1),
        )
    ).scalar_one()
    await session.execute(
        sa.update(Node)
        .where(Node.id == linked)
        .values(deactivated_at=datetime.now(UTC)),
    )
    await session.commit()
    session.expunge_all()

    unfiltered = (
        "{ findNodesPaginated(limit: 500) { edges { node { current { id } } } } }"
    )
    assert (await both_paths(seeded, unfiltered)).json()["data"]
    for fields in ("role", "joinType joinCardinality", "role dimension { name }"):
        query = (
            "{ findNodesPaginated(limit: 500) { edges { node { "
            f"current {{ dimensionLinks {{ {fields} }} }} }} }} }} }}"
        )
        body = (await both_paths(seeded, query)).json()
        assert "errors" not in body, body
        shown = sum(
            len(e["node"]["current"]["dimensionLinks"])
            for e in body["data"]["findNodesPaginated"]["edges"]
        )
        total = (
            await session.execute(
                sa.select(sa.func.count(DimensionLink.id)).join(
                    NodeRevision,
                    DimensionLink.node_revision_id == NodeRevision.id,
                ),
            )
        ).scalar_one()
        assert shown < total  # the deactivated dimension's links were dropped
