"""
Property-based tests for the SQL planner.

Queries are generated from the GraphQL schema itself, not from the planner's
declarations, so they also reach fields and shapes the planner must decline.
Collected only when ``DJ_PBT_PROFILE`` is set (the nightly workflow sets it), so
the regular test shards skip it. ``HYPOTHESIS_PROFILE=deep`` runs a long local
search, for example ``DJ_PBT_PROFILE=dev HYPOTHESIS_PROFILE=deep pytest
tests/property/sql_planner_property_test.py -n 4``.
"""

import json
import os
from unittest import mock
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest
import pytest_asyncio
import sqlalchemy as sa
from graphql import (
    GraphQLEnumType,
    GraphQLList,
    GraphQLNonNull,
    GraphQLObjectType,
)
from graphql.pyutils import Undefined
from httpx import AsyncClient
from hypothesis import event, given, settings
from hypothesis import strategies as st
from sqlalchemy.ext.asyncio import AsyncSession
from strawberry.types.nodes import SelectedField

from datajunction_server.api.graphql import main as graphql_main
from datajunction_server.api.graphql.sql_planner import Decline, plan_page
from datajunction_server.instrumentation import provider as provider_module
from datajunction_server.instrumentation.provider import MetricsProvider

from tests.api.graphql.sql_planner_cubes_test import create_cube
from tests.api.graphql.sql_planner_hardening_test import post, unordered_sets
from tests.api.graphql.sql_planner_test import (
    captured_statements,
    data_statements,
    sql_planner,
)
from tests.property.budget import examples

SCHEMA = graphql_main.schema._schema
MAX_DEPTH = 5

# One property takes about a tenth of a second per example, so the nightly
# budget (ten times this) stays well under a minute per property.
PROFILE = settings(
    max_examples=1000
    if os.environ.get("HYPOTHESIS_PROFILE") == "deep"
    else examples(10),
)


# -- query generation, from the schema ---------------------------------------------


def unwrap(gtype):
    while isinstance(gtype, (GraphQLNonNull, GraphQLList)):
        gtype = gtype.of_type
    return gtype


def is_list(gtype) -> bool:
    if isinstance(gtype, GraphQLNonNull):
        gtype = gtype.of_type
    return isinstance(gtype, GraphQLList)


def needs_no_arguments(fdef) -> bool:
    """Every argument is optional, so the field is valid without any."""
    return all(
        not isinstance(arg.type, GraphQLNonNull) or arg.default_value is not Undefined
        for arg in fdef.args.values()
    )


# A valid value for each kind of optional argument the schema has.
ARGUMENT_VALUES = {
    "String": '"x"',
    "Boolean": "true",
    "Int": "1",
    "[String]": '["primary_key"]',
    "[String!]": '["primary_key"]',
}


def optional_arguments(fdef) -> list[str]:
    """``name: value`` for the optional arguments this generator knows a value for."""
    return [
        f"{name}: {ARGUMENT_VALUES[str(arg.type)]}"
        for name, arg in sorted(fdef.args.items())
        if str(arg.type) in ARGUMENT_VALUES
    ]


def leaves_and_objects(type_name: str):
    """Fields usable without arguments: scalars/enums, and object-typed fields."""
    gtype = SCHEMA.type_map[type_name]
    leaves, objects = [], []
    for name, fdef in sorted(gtype.fields.items()):
        if not needs_no_arguments(fdef):
            continue
        target = unwrap(fdef.type)
        args = optional_arguments(fdef)
        if isinstance(target, GraphQLObjectType):
            objects.append((name, target.name, is_list(fdef.type), args))
        elif not hasattr(target, "types") and not hasattr(target, "fields"):
            leaves.append((name, args))
    return leaves, objects


def planner_declines(path: list[str]) -> bool:
    """Whether the planner declines a page selecting only the field at ``path`` of a node."""
    field = None
    for name in reversed(path):
        field = SelectedField(
            name=name,
            directives={},
            arguments={},
            selections=[] if field is None else [field],
        )
    node = SelectedField(name="node", directives={}, arguments={}, selections=[field])
    edges = SelectedField(name="edges", directives={}, arguments={}, selections=[node])
    root = SelectedField(
        name="findNodesPaginated",
        directives={},
        arguments={},
        selections=[edges],
    )
    try:
        plan_page(mock.Mock(selected_fields=[root]))
    except Decline:
        return True
    return False


def served_fields() -> set[tuple[str, str]]:
    """
    (type, field) pairs the planner accepts, found by trying each one; the
    generator leans on these so most queries get past the planner's declines.
    Anything else is still generated, so declining is exercised too.
    """
    paths: dict[str, list[str]] = {"Node": []}
    queue = ["Node"]
    while queue:
        type_name = queue.pop(0)
        for name, target, _, _ in leaves_and_objects(type_name)[1]:
            if target not in paths:
                paths[target] = [*paths[type_name], name]
                queue.append(target)
    served = set()
    for type_name, prefix in paths.items():
        leaves, objects = leaves_and_objects(type_name)
        for name, _ in leaves:
            if not planner_declines([*prefix, name]):
                served.add((type_name, name))
        for name, target, _, _ in objects:
            if any(
                not planner_declines([*prefix, name, leaf])
                for leaf, _ in leaves_and_objects(target)[0]
            ):
                served.add((type_name, name))
    return served


SERVED = served_fields()


def has_leaves(type_name: str) -> bool:
    return bool(leaves_and_objects(type_name)[0])


@dataclass
class Sel:
    """A selected field; ``many`` is true for list-typed fields."""

    name: str
    many: bool = False
    children: "list[Sel] | None" = None
    arguments: str = ""

    def render(self) -> str:
        head = f"{self.name}({self.arguments})" if self.arguments else self.name
        if self.children is None:
            return head
        return f"{head} {{ {' '.join(c.render() for c in self.children)} }}"


@st.composite
def selection(draw, type_name: str, depth: int) -> list[Sel]:
    """A random non-empty selection set over ``type_name``."""
    leaves, objects = leaves_and_objects(type_name)
    objects = [o for o in objects if depth < MAX_DEPTH and has_leaves(o[1])]
    every = [("leaf", n) for n in leaves] + [("obj", o) for o in objects]
    likely = [p for p in every if (type_name, p[1][0]) in SERVED]
    # Mostly fields the planner serves, so queries get past its declines; every
    # field stays possible, so the declines are exercised too.
    field = st.sampled_from(every)
    if likely:
        field = st.one_of(st.sampled_from(likely), st.sampled_from(likely), field)
    picks = draw(
        st.lists(
            field,
            min_size=1,
            max_size=8 if depth < 3 else 4,
            unique_by=lambda p: p[1][0],
        ),
    )
    out = []
    for kind, item in picks:
        name, arguments = item[0], item[-1]
        # Usually leave arguments out; sometimes send them, so the planner must decline.
        given_args = ", ".join(arguments) if arguments and draw(st.booleans()) else ""
        if kind == "leaf":
            out.append(Sel(name, arguments=given_args))
        else:
            child_type, many = item[1], item[2]
            out.append(
                Sel(name, many, draw(selection(child_type, depth + 1)), given_args),
            )
    return out


NODE_TYPES = sorted(SCHEMA.type_map["NodeType"].values)
assert isinstance(SCHEMA.type_map["NodeType"], GraphQLEnumType)


@dataclass
class Case:
    node: list[Sel]
    page_info: list[str]
    limit: int
    name_picks: list[int] | None
    node_types: list[str] | None
    namespace: str | None
    cursor_page: int | None
    tags: list[str] | None = None
    plain_list: bool = False  # ``findNodes`` instead of ``findNodesPaginated``

    def query(self) -> str:
        node = " ".join(s.render() for s in self.node)
        if self.plain_list:
            return (
                "query Q($limit: Int, $names: [String!], $types: [NodeType!], "
                "$ns: String, $tags: [String!]) { findNodes(limit: $limit, "
                "names: $names, nodeTypes: $types, namespace: $ns, tags: $tags) "
                f"{{ {node} }} }}"
            )
        page = f"pageInfo {{ {' '.join(self.page_info)} }}" if self.page_info else ""
        return (
            "query Q($limit: Int, $after: String, $names: [String!], "
            "$types: [NodeType!], $ns: String, $tags: [String!]) "
            "{ findNodesPaginated(limit: $limit, after: $after, names: $names, "
            "nodeTypes: $types, namespace: $ns, tags: $tags) { "
            f"{page} edges {{ node {{ {node} }} }} }} }}"
        )

    def variables(self, names: list[str], after: str | None) -> dict:
        return {
            "limit": self.limit,
            "after": after,
            "names": None
            if self.name_picks is None
            else [names[i % len(names)] for i in self.name_picks] + ["no.such.node"],
            "types": self.node_types,
            "ns": self.namespace,
            "tags": self.tags,
        }


cases = st.builds(
    Case,
    node=selection("Node", 1),
    page_info=st.lists(
        st.sampled_from(["hasNextPage", "hasPrevPage", "startCursor", "endCursor"]),
        unique=True,
        max_size=4,
    ),
    limit=st.integers(1, 60),
    name_picks=st.none() | st.lists(st.integers(0, 10_000), min_size=1, max_size=8),
    node_types=st.none()
    | st.lists(st.sampled_from(NODE_TYPES), min_size=1, max_size=3, unique=True),
    namespace=st.none() | st.sampled_from(["default", "other"]),
    cursor_page=st.none() | st.integers(1, 3),
    tags=st.none()
    | st.lists(st.sampled_from(["alpha", "beta", "none"]), min_size=1, max_size=3),
    plain_list=st.booleans(),
)


# -- data ---------------------------------------------------------------------------


class Recorder(MetricsProvider):
    def __init__(self):
        self.counters: list[tuple[str, dict]] = []

    def counter(self, name, value=1, tags=None):
        self.counters.append((name, tags or {}))

    def gauge(self, name, value, tags=None):  # pragma: no cover
        pass

    def timer(self, name, value_ms, tags=None):
        pass

    def planner_results(self) -> list[str]:
        return [t["result"] for n, t in self.counters if n == "dj.graphql.sql_planner"]


@dataclass
class World:
    client: AsyncClient
    names: list[str]
    recorder: Recorder


@pytest_asyncio.fixture(scope="module")
async def world(module__client_with_roads: AsyncClient, module__session: AsyncSession):
    """Roads plus the data shapes that have broken, or could break, the planner."""
    client, session = module__client_with_roads, module__session

    async def run(sql: str, **params):
        await session.execute(sa.text(sql), params)

    for name in ("alpha", "beta"):
        response = await client.post(
            "/tags/",
            json={
                "name": name,
                "display_name": name.title(),
                "description": f"{name} tag",
                "tag_type": "report",
                "tag_metadata": {"k": name},
            },
        )
        assert response.status_code < 300, response.text
    await client.post(
        "/nodes/default.repair_orders/tags/?tag_names=alpha&tag_names=beta",
    )
    await client.post("/nodes/default.hard_hat/tags/?tag_names=beta")
    assert (await client.delete("/nodes/default.municipality_dim")).status_code < 300
    await create_cube(client, "default.cube_small", 1, 1)
    await create_cube(client, "default.cube_wide", 4, 6)
    await create_cube(client, "default.cube_empty", 2, 2)
    await create_cube(client, "default.cube_gone", 2, 2)
    assert (await client.delete("/nodes/default.cube_gone")).status_code < 300

    current = (
        "(select nr.id from noderevision nr join node n on n.id = nr.node_id "
        "and n.current_version = nr.version where n.name = :n)"
    )
    # A second owner, a node nobody owns, and a revision with no catalog.
    await run(
        "insert into users (username, oauth_provider, is_admin, kind) "
        "values ('second.owner', 'BASIC', false, 'USER')",
    )
    await run(
        "insert into node_owners (node_id, user_id) select n.id, u.id from node n, "
        "users u where n.name = 'default.hard_hat' and u.username = 'second.owner'",
    )
    await run(
        "delete from node_owners where node_id = "
        "(select id from node where name = 'default.contractor')",
    )
    await run(
        f"update noderevision set catalog_id = null where id = {current}",
        n="default.contractor",
    )
    await run(
        "update nodenamespace set github_repo_path = 'org/repo', git_branch = 'main', "
        "default_branch = 'main' where namespace = 'default'",
    )
    # Columns that tie on ``order``.
    await run(
        f'update "column" set "order" = 1 where node_revision_id = {current}',
        n="default.repair_order_details",
    )
    # Columns with attributes, none of them a primary key.
    await run(
        "insert into attributetype (namespace, name, description) "
        "values ('system', 'tagged', 'a non primary key attribute')",
    )
    await run(
        "insert into columnattribute (attribute_type_id, column_id) "
        "select (select id from attributetype where name = 'tagged'), c.id "
        f'from "column" c where c.node_revision_id = {current}',
        n="default.dispatcher",
    )
    # A cube that has lost its elements.
    await run(
        f"delete from cube where cube_id = {current}",
        n="default.cube_empty",
    )
    await run(
        f'delete from "column" where node_revision_id = {current}',
        n="default.cube_empty",
    )
    # Availability on some current revisions (a cube, a wide cube, a metric, a source),
    # required filters on a metric and, ignored by the resolver, on a source.
    for name in (
        "default.cube_small",
        "default.cube_wide",
        "default.num_repair_orders",
        "default.repair_orders",
    ):
        await run(
            'insert into availabilitystate (catalog, schema_, "table", '
            "valid_through_ts, url, categorical_partitions, temporal_partitions, "
            "min_temporal_partition, max_temporal_partition, partitions, updated_at) "
            "values ('prod', null, :t, 1700000000000, null, '[]', '[\"dateint\"]', "
            "'[\"20240101\"]', null, '[]', now())",
            t=name.split(".")[-1],
        )
        await run(
            "insert into nodeavailabilitystate (availability_id, node_id) "
            f"select (select max(id) from availabilitystate), {current}",
            n=name,
        )
    await run(
        f'update noderevision set required_filters = \'[{{"dimension": '
        f'["default", "hard_hat", "state"], "default": "CA"}}]\' '
        f"where id = {current}",
        n="default.num_repair_orders",
    )
    await run(
        f'update noderevision set required_filters = \'[{{"dimension": '
        f'["default", "hard_hat", "state"]}}]\' where id = {current}',
        n="default.repair_orders",
    )
    # A current revision linked to a dimension that is then deactivated.
    linked = (
        await session.execute(
            sa.text(
                "select d.id from dimensionlink l "
                "join noderevision nr on nr.id = l.node_revision_id "
                "join node n on n.id = nr.node_id and n.current_version = nr.version "
                "join node d on d.id = l.dimension_id "
                "where n.deactivated_at is null and d.deactivated_at is null "
                "order by d.id limit 1",
            ),
        )
    ).scalar_one()
    await run(
        "update node set deactivated_at = :t where id = :i",
        t=datetime.now(UTC),
        i=linked,
    )
    await session.commit()
    session.expunge_all()

    names = [
        row[0]
        for row in (
            await session.execute(
                sa.text(
                    "select name from node where deactivated_at is null order by id",
                ),
            )
        ).all()
    ]
    recorder, previous = Recorder(), provider_module.get_metrics_provider()
    provider_module.set_metrics_provider(recorder)
    yield World(client, names, recorder)
    provider_module.set_metrics_provider(previous)


# -- helpers -------------------------------------------------------------------------


async def cursor_for(world: World, case: Case) -> str | None:
    """An ``after`` cursor taken from an earlier page of the same filters."""
    after = None
    for _ in range(0 if case.plain_list else case.cursor_page or 0):
        probe = Case(
            [Sel("name")],
            ["hasNextPage", "endCursor"],
            case.limit,
            case.name_picks,
            case.node_types,
            case.namespace,
            None,
            case.tags,
        )
        with sql_planner(False):
            page = await post(
                world.client,
                probe.query(),
                probe.variables(world.names, after),
            )
        info = page.json()["data"]["findNodesPaginated"]["pageInfo"]
        if not info["hasNextPage"]:
            break
        after = info["endCursor"]
    return after


async def both(world: World, case: Case):
    after = await cursor_for(world, case)
    variables = case.variables(world.names, after)
    with sql_planner(False):
        orm = await post(world.client, case.query(), variables)
    world.recorder.counters.clear()
    with sql_planner(True):
        planned = await post(world.client, case.query(), variables)
    results = world.recorder.planner_results()
    event(f"planner {results[0] if results else 'off'}")
    event(f"orm {'errors' if 'errors' in orm.json() else 'ok'}")
    return orm, planned, results


# -- properties ----------------------------------------------------------------------


@pytest.mark.asyncio
@PROFILE
@given(case=cases)
async def test_planner_matches_orm_path(world: World, case: Case) -> None:
    """Any valid selection gives the ORM path's response, whether served or declined."""
    orm, planned, _ = await both(world, case)
    assert unordered_sets(planned) == unordered_sets(orm), case.query()


@pytest.mark.asyncio
@PROFILE
@given(case=cases)
async def test_planner_adds_no_errors(world: World, case: Case) -> None:
    """If the ORM path answers without errors, so does the planner."""
    orm, planned, _ = await both(world, case)
    if "errors" not in orm.json():
        assert "errors" not in planned.json(), (case.query(), planned.json()["errors"])


# The keyed statements a field needs. Fields that read the same rows share one.
STATEMENTS = {
    "columns": {"columns"},
    "primaryKey": {"columns"},
    "gitInfo": {"git"},
    # Read from the main row (a JSON column), not a keyed statement.
    "requiredFilters": set(),
}
# Cube names load two more statements, only when the page holds a cube.
CUBE_FIELDS = {"cubeMetrics", "cubeDimensions"}


def statement_keys(sel: Sel) -> set[str]:
    return STATEMENTS.get(sel.name, {sel.name} if sel.many else set())


def expected_statements(sels: list[Sel], rows: list[dict]) -> tuple[int, int]:
    """The fewest and most keyed statements for the fields selected, at each level with rows."""
    if not rows:
        return 0, 0
    keys: set[str] = set()
    low = high = 0
    for sel in sels:
        if sel.name in CUBE_FIELDS:
            high += 0 if "cube" in keys else 2
            keys.add("cube")
        else:
            keys |= statement_keys(sel)
        if sel.children is None:
            continue
        children = []
        for row in rows:
            value = row.get(sel.name)
            if isinstance(value, list):
                children += value
            elif value is not None:
                children.append(value)
        child_low, child_high = expected_statements(sel.children, children)
        low += child_low
        high += child_high
    counted = len(keys - {"cube"})
    return low + counted, high + counted


@pytest.mark.asyncio
@PROFILE
@given(case=cases)
async def test_planner_statement_count(world: World, case: Case) -> None:
    """A served query issues one statement plus one per to-many field (shared ones count once)."""
    after = await cursor_for(world, case)
    with sql_planner(True), captured_statements() as statements:
        world.recorder.counters.clear()
        response = await post(
            world.client,
            case.query(),
            case.variables(world.names, after),
        )
    if world.recorder.planner_results() != ["served"]:
        return
    data = response.json()["data"]
    rows = (
        data["findNodes"]
        if case.plain_list
        else [edge["node"] for edge in data["findNodesPaginated"]["edges"]]
    )
    low, high = expected_statements(case.node, rows)
    assert 1 + low <= len(data_statements(statements)) <= 1 + high, case.query()


@pytest.mark.asyncio
@PROFILE
@given(
    limit=st.integers(1, 40),
    node_types=st.none()
    | st.lists(st.sampled_from(NODE_TYPES), min_size=1, max_size=3, unique=True),
    fields=st.lists(
        st.sampled_from(["id", "name", "type", "createdAt", "current { id }"]),
        min_size=1,
        max_size=3,
        unique=True,
    ),
)
async def test_pagination_visits_every_node_once(
    world: World,
    limit: int,
    node_types: list[str] | None,
    fields: list[str],
) -> None:
    """Pages, with cursors passed between the two paths, add up to the unpaged result."""
    query = (
        "query Q($limit: Int, $after: String, $types: [NodeType!]) { "
        "findNodesPaginated(limit: $limit, after: $after, nodeTypes: $types) { "
        f"pageInfo {{ hasNextPage endCursor }} edges {{ node {{ name {' '.join(fields)} }} }} }} }}"
    )

    async def page(use_planner: bool, limit: int, after):
        with sql_planner(use_planner):
            response = await post(
                world.client,
                query,
                {"limit": limit, "after": after, "types": node_types},
            )
        return response.json()["data"]["findNodesPaginated"]

    unpaged = await page(False, 500, None)
    assert not unpaged["pageInfo"]["hasNextPage"]
    expected = [e["node"] for e in unpaged["edges"]]
    seen, after, turn = [], None, 0
    while True:
        result = await page(turn % 2 == 0, limit, after)
        seen += [e["node"] for e in result["edges"]]
        turn += 1
        if not result["pageInfo"]["hasNextPage"]:
            break
        after = result["pageInfo"]["endCursor"]
        assert turn < 1000
    assert len({json.dumps(n, sort_keys=True) for n in seen}) == len(seen)
    assert json.dumps(seen) == json.dumps(expected)
