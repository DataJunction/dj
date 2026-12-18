"""
Tests for the selection-set SQL planner behind ``findNodesPaginated``.
"""

from contextlib import contextmanager
from datetime import UTC, datetime
from unittest import mock

import pytest
import pytest_asyncio
import sqlalchemy as sa
from httpx import AsyncClient
from sqlalchemy import event
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.api.graphql.sql_planner import plan_page
from datajunction_server.api.graphql.queries import nodes as nodes_queries
from datajunction_server.database.namespace import NodeNamespace
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.database.nodeowner import NodeOwner
from datajunction_server.database.user import OAuthProvider, User
from datajunction_server.models.node import NodeCursor
from datajunction_server.models.node_type import NodeType
from datajunction_server.utils import get_settings

INDEXER_QUERY = """
query Nodes($limit: Int, $after: String) {
  findNodesPaginated(limit: $limit, after: $after) {
    pageInfo { hasNextPage endCursor }
    edges {
      node {
        name type currentVersion createdAt deactivatedAt
        createdBy { username }
        owners { username }
        tags { name }
        gitInfo { repo branch parentNamespace }
        current {
          customMetadata displayName description status mode updatedAt
          schema_ table
          catalog { name }
          primaryKey
          columns { name type }
          dimensionLinks { dimension { name } }
        }
      }
    }
  }
}
"""

# Every to-many field in INDEXER_QUERY: owners, tags, columns, dimensionLinks.
# primaryKey rides along with columns; gitInfo uses the namespace loader.
TO_MANY_FIELDS = 4


@contextmanager
def settings_override(**values):
    """Set settings for the duration of a request, then restore them."""
    settings = get_settings()
    previous = {key: getattr(settings, key) for key in values}
    for key, value in values.items():
        setattr(settings, key, value)
    try:
        yield
    finally:
        for key, value in previous.items():
            setattr(settings, key, value)


def sql_planner(enabled: bool):
    """Switch the SQL planner on or off."""
    return settings_override(graphql_sql_planner=enabled)


@contextmanager
def captured_statements():
    """Collect every SQL statement issued while the block runs."""
    statements: list[str] = []

    def capture(_conn, _cursor, statement, *_args):
        statements.append(statement)

    event.listen(Engine, "before_cursor_execute", capture)
    try:
        yield statements
    finally:
        event.remove(Engine, "before_cursor_execute", capture)


AUTH_STATEMENTS = (
    "SELECT users.id, users.username, users.password",
    "SELECT group_members",
    "SELECT role_assignments",
)


def data_statements(statements: list[str]) -> list[str]:
    """Drop the per-request authentication lookups."""
    return [s for s in statements if not s.startswith(AUTH_STATEMENTS)]


async def graphql(client: AsyncClient, query: str, variables: dict | None = None):
    response = await client.post(
        "/graphql",
        json={"query": query, "variables": variables or {}},
    )
    assert response.status_code == 200
    return response.json()


async def both_paths(client, query, variables=None):
    """Run a query on the ORM path and on the SQL planner path."""
    with sql_planner(False):
        orm = await graphql(client, query, variables)
    with sql_planner(True):
        planned = await graphql(client, query, variables)
    return orm, planned


@pytest_asyncio.fixture
async def seeded(client_with_roads: AsyncClient, session: AsyncSession):
    """Roads plus tags, a second owner, an ownerless node, git info and a deactivated node."""
    client = client_with_roads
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

    response = await client.delete("/nodes/default.municipality_dim")
    assert response.status_code < 300, response.text

    second = User(username="second.owner", oauth_provider=OAuthProvider.BASIC)
    session.add(second)
    await session.flush()
    hard_hat = (
        await session.execute(sa.select(Node).where(Node.name == "default.hard_hat"))
    ).scalar_one()
    session.add(NodeOwner(node_id=hard_hat.id, user_id=second.id))
    # A node nobody owns.
    ownerless = (
        await session.execute(sa.select(Node).where(Node.name == "default.contractor"))
    ).scalar_one()
    await session.execute(sa.delete(NodeOwner).where(NodeOwner.node_id == ownerless.id))
    await session.execute(  # a revision with no catalog
        sa.update(NodeRevision)
        .where(NodeRevision.name == "default.contractor")
        .values(catalog_id=None),
    )
    namespace = (
        await session.execute(
            sa.select(NodeNamespace).where(NodeNamespace.namespace == "default"),
        )
    ).scalar_one()
    namespace.github_repo_path = "org/repo"
    namespace.git_branch = "main"
    namespace.default_branch = "main"
    await session.commit()
    session.expunge_all()  # the app may share this session; start from an empty identity map
    return client


@pytest.mark.asyncio
async def test_planner_matches_orm_path(seeded: AsyncClient) -> None:
    """Same JSON from both paths, across owners, tags, git info, keys and links."""
    orm, planned = await both_paths(seeded, INDEXER_QUERY, {"limit": 500})
    assert "errors" not in planned
    nodes = [e["node"] for e in planned["data"]["findNodesPaginated"]["edges"]]
    names = {n["name"] for n in nodes}
    assert "default.municipality_dim" not in names  # deactivated nodes are excluded
    by_name = {n["name"]: n for n in nodes}
    assert [o["username"] for o in by_name["default.hard_hat"]["owners"]] and len(
        by_name["default.hard_hat"]["owners"],
    ) == 2
    assert by_name["default.contractor"]["owners"] == []
    assert [t["name"] for t in by_name["default.repair_orders"]["tags"]] == [
        "alpha",
        "beta",
    ]
    assert by_name["default.hard_hat"]["gitInfo"]["repo"] == "org/repo"
    assert any(n["current"]["primaryKey"] for n in nodes)
    assert any(n["current"]["dimensionLinks"] for n in nodes)
    assert any(n["current"]["catalog"] is None for n in nodes)
    assert any(n["current"]["catalog"] is not None for n in nodes)
    assert planned == orm


def branch_metric(name: str, namespace: str, user: User) -> NodeRevision:
    """A metric named ``name`` in ``namespace``."""
    return NodeRevision(
        node=Node(
            name=name,
            type=NodeType.METRIC,
            current_version="v1",
            namespace=namespace,
            created_by_id=user.id,
        ),
        name=name,
        display_name=name,
        type=NodeType.METRIC,
        version="v1",
        created_by_id=user.id,
    )


BRANCH_NODES = {
    "shared.main.direct": "shared.main",
    "shared.main.sub.nested": "shared.main.sub",
    "shared.feat_x.direct": "shared.feat_x",
    "shared.feat_x.sub.nested": "shared.feat_x.sub",
    "flat_on_main.flat": "flat_on_main",
    "flat_on_feature.flat": "flat_on_feature",
    "plain.plain": "plain",
}


@pytest_asyncio.fixture
async def branch_tree(seeded: AsyncClient, session: AsyncSession) -> AsyncClient:
    """Branch namespaces under a repo root, nested and flat ones, a plain one."""
    owner = (
        await session.execute(sa.select(User).where(User.username == "dj"))
    ).scalar_one()
    session.add(
        NodeNamespace(
            namespace="shared",
            github_repo_path="corp/shared",
            default_branch="main",
        ),
    )
    await session.flush()
    session.add_all(
        [
            NodeNamespace(
                namespace="shared.main",
                github_repo_path="corp/shared",
                git_branch="main",
                parent_namespace="shared",
            ),
            NodeNamespace(
                namespace="shared.feat_x",
                github_repo_path="corp/shared",
                git_branch="feat-x",
                parent_namespace="shared",
            ),
            NodeNamespace(namespace="shared.main.sub"),
            NodeNamespace(namespace="shared.feat_x.sub"),
            NodeNamespace(
                namespace="flat_on_main",
                github_repo_path="corp/flat",
                git_branch="main",
                default_branch="main",
            ),
            NodeNamespace(
                namespace="flat_on_feature",
                github_repo_path="corp/flat",
                git_branch="feature",
                default_branch="main",
            ),
            NodeNamespace(namespace="plain"),
        ],
    )
    await session.commit()
    session.add_all(
        [branch_metric(name, ns, owner) for name, ns in BRANCH_NODES.items()],
    )
    await session.commit()
    session.expunge_all()
    return seeded


@pytest.mark.asyncio
async def test_default_branch_only_is_served_by_the_planner(
    branch_tree: AsyncClient,
) -> None:
    """``defaultBranchOnly`` returns the same page on the planner and ORM paths."""
    query = """
    query Q($names: [String!], $only: Boolean!) {
      findNodesPaginated(limit: 50, names: $names, defaultBranchOnly: $only) {
        edges { node { name } }
        totalCount
      }
    }
    """
    variables = {"names": list(BRANCH_NODES), "only": True}
    orm, planned = await both_paths(branch_tree, query, variables)
    kept = [
        "flat_on_main.flat",
        "plain.plain",
        "shared.main.direct",
        "shared.main.sub.nested",
    ]
    for result in (orm, planned):
        page = result["data"]["findNodesPaginated"]
        assert sorted(edge["node"]["name"] for edge in page["edges"]) == kept
        assert page["totalCount"] == 4
    assert planned == orm

    with (
        sql_planner(True),
        mock.patch.object(nodes_queries, "find_nodes_by", side_effect=AssertionError),
    ):
        again = await graphql(branch_tree, query, variables)
    assert again == planned


@pytest.mark.asyncio
async def test_default_branch_only_off_keeps_every_node_on_the_planner(
    branch_tree: AsyncClient,
) -> None:
    """Without the flag, branch nodes are returned on both paths."""
    query = """
    query Q($names: [String!]) {
      findNodes(limit: 50, names: $names) { name }
    }
    """
    orm, planned = await both_paths(branch_tree, query, {"names": list(BRANCH_NODES)})
    assert sorted(n["name"] for n in planned["data"]["findNodes"]) == sorted(
        BRANCH_NODES,
    )
    assert planned == orm


@pytest.mark.asyncio
async def test_default_branch_only_on_find_nodes_matches_the_orm_path(
    branch_tree: AsyncClient,
) -> None:
    """The unpaginated query filters the same way on both paths."""
    query = """
    query Q($names: [String!]) {
      findNodes(limit: 50, names: $names, defaultBranchOnly: true) { name }
    }
    """
    orm, planned = await both_paths(branch_tree, query, {"names": list(BRANCH_NODES)})
    assert sorted(n["name"] for n in planned["data"]["findNodes"]) == [
        "flat_on_main.flat",
        "plain.plain",
        "shared.main.direct",
        "shared.main.sub.nested",
    ]
    assert planned == orm


@pytest.mark.asyncio
async def test_planner_matches_orm_path_for_more_fields(seeded: AsyncClient) -> None:
    """Parity for the remaining declared scalars and the supported filters."""
    query = """
    query Q($names: [String!], $types: [NodeType!], $ns: String) {
      findNodesPaginated(limit: 50, names: $names, nodeTypes: $types, namespace: $ns) {
        edges { node {
          id name type
          createdBy { id username email name }
          owners { id username email name }
          tags { name tagType description displayName tagMetadata }
          current {
            id name type version displayName
            columns { name displayName description type }
            dimensionLinks { role joinType joinCardinality joinSql dimension { name } }
          }
        } }
      }
    }
    """
    variables = {"names": None, "types": ["DIMENSION", "SOURCE"], "ns": "default"}
    orm, planned = await both_paths(seeded, query, variables)
    assert planned["data"]["findNodesPaginated"]["edges"]
    assert planned == orm

    variables = {
        "names": ["default.hard_hat", "default.repair_orders"],
        "types": None,
        "ns": None,
    }
    orm, planned = await both_paths(seeded, query, variables)
    assert len(planned["data"]["findNodesPaginated"]["edges"]) == 2
    assert planned == orm


@pytest.mark.asyncio
async def test_planner_merges_fragments(seeded: AsyncClient) -> None:  # noqa: F811
    """Named and inline fragments select the same fields as writing them out."""
    query = """
    fragment Rev on NodeRevision { displayName columns { name } }
    { findNodesPaginated(limit: 50) { edges { node {
      name
      ... on Node { type current { ...Rev } }
      ...More
    } } } }
    fragment More on Node { current { columns { type } } }
    """
    orm, planned = await both_paths(seeded, query)
    assert planned["data"]["findNodesPaginated"]["edges"]
    assert planned == orm


@pytest.mark.asyncio
async def test_planner_statement_count(seeded: AsyncClient) -> None:
    """One main statement plus one keyed statement per to-many field."""
    with sql_planner(True), captured_statements() as statements:
        data = await graphql(seeded, INDEXER_QUERY, {"limit": 100})
    assert data["data"]["findNodesPaginated"]["edges"]

    issued = data_statements(statements)
    keyed = [s for s in issued if "= ANY" in s]
    assert len(keyed) == TO_MANY_FIELDS
    main = [s for s in issued if s.startswith("SELECT node.id AS _key")]
    assert len(main) == 1
    namespace_lookups = [s for s in issued if "FROM nodenamespace" in s]
    assert len(issued) == 1 + TO_MANY_FIELDS + len(namespace_lookups), issued
    # Nothing loads whole ORM entities or the heavy query columns.
    assert not [s for s in issued if "query_ast" in s or "noderevision.query" in s]


@pytest.mark.asyncio
async def test_planner_statement_count_follows_selection(
    seeded: AsyncClient,
) -> None:
    """Dropping to-many fields from the selection drops their statements."""
    query = """
    { findNodesPaginated(limit: 20) { edges { node {
        name createdBy { username } current { displayName catalog { name } }
    } } } }
    """
    with sql_planner(True), captured_statements() as statements:
        data = await graphql(seeded, query)
    assert data["data"]["findNodesPaginated"]["edges"]
    assert len(data_statements(statements)) == 1


@pytest.mark.asyncio
async def test_planner_main_sql_snapshot() -> None:
    """The main statement is a pure function of the selection set."""
    from strawberry.types.nodes import SelectedField

    def field(name, *selections):
        return SelectedField(
            name=name,
            directives={},
            arguments={},
            selections=list(selections),
            alias=None,
        )

    node = field(
        "node",
        field("name"),
        field("type"),
        field("currentVersion"),
        field("createdBy", field("username")),
        field("owners", field("username")),
        field(
            "current",
            field("displayName"),
            field("catalog", field("name")),
            field("columns", field("name")),
            field("primaryKey"),
        ),
    )
    info = mock.Mock()
    info.selected_fields = [field("findNodesPaginated", field("edges", node))]
    plan = plan_page(info)
    cursor = NodeCursor(
        created_at=datetime(2024, 1, 1, tzinfo=UTC),  # type: ignore[arg-type]
        id=7,
    )
    sql = str(
        plan.main_statement(limit=101, cursor=cursor).compile(
            dialect=postgresql.dialect(),
        ),
    )
    assert sql == (
        "SELECT node.id AS _key, node.name AS name, node.type AS type, "
        "node.current_version AS current_version, node.id AS id, "
        "node.created_at AS created_at, users.id AS created_by__key, "
        "users.username AS created_by__username, noderevision.id AS current__key, "
        "noderevision.display_name AS current__display_name, "
        "catalog.id AS current__catalog__key, catalog.name AS current__catalog__name \n"
        "FROM node LEFT OUTER JOIN users ON users.id = node.created_by_id "
        "JOIN noderevision ON noderevision.node_id = node.id "
        "AND noderevision.version = node.current_version "
        "LEFT OUTER JOIN catalog ON catalog.id = noderevision.catalog_id \n"
        "WHERE node.deactivated_at IS NULL "
        "AND (node.created_at, node.id) <= (%(param_1)s, %(param_2)s) "
        "ORDER BY node.created_at DESC, node.id DESC \n"
        " LIMIT %(param_3)s"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query,variables",
    [
        # A selection the SQL planner has no declaration for.
        (
            "{ findNodesPaginated(limit: 5) { edges { node { name current { query } } } } }",
            None,
        ),
        (
            "{ findNodesPaginated(limit: 5) { edges { node { name revisions { version } } } } }",
            None,
        ),
        # A nested argument it cannot honour.
        (
            "{ findNodesPaginated(limit: 5) { edges { node { name current { "
            'columns(attributes: ["primary_key"]) { name } } } } } }',
            None,
        ),
        # Arguments it does not support.
        (
            '{ findNodesPaginated(limit: 5, fragment: "repair") { edges { node { name } } } }',
            None,
        ),
        (
            "{ findNodesPaginated(limit: 5, ascending: true) { edges { node { name } } } }",
            None,
        ),
        (
            "{ findNodesPaginated(limit: 5, orderBy: NAME) { edges { node { name } } } }",
            None,
        ),
        (
            '{ findNodesPaginated(limit: 5, tags: ["alpha"], fragment: "repair") '
            "{ edges { node { name tags { name } } } } }",
            None,
        ),
        # The same declines for the plain list.
        ("{ findNodes(limit: 5, ascending: true) { name } }", None),
        ("{ findNodes(limit: 5, orderBy: NAME) { name } }", None),
        ('{ findNodes(limit: 5, tags: ["alpha"], search: "repair") { name } }', None),
        ("{ findNodes(limit: 5) { name current { query } } }", None),
    ],
)
async def test_planner_falls_back(
    seeded: AsyncClient,
    query: str,
    variables: dict | None,
) -> None:
    """Unsupported selections and arguments return the ORM path's result."""
    with sql_planner(False):
        expected = await graphql(seeded, query, variables)
    assert "errors" not in expected
    with (
        sql_planner(True),
        mock.patch.object(
            nodes_queries,
            "find_nodes_by",
            wraps=nodes_queries.find_nodes_by,
        ) as orm_path,
    ):
        actual = await graphql(seeded, query, variables)
    assert orm_path.call_count == 1
    assert actual == expected


@pytest.mark.asyncio
async def test_planner_is_used_when_supported_and_switchable(
    seeded: AsyncClient,
) -> None:
    """The ORM path is skipped when the SQL planner serves the request, and is the kill switch."""
    with (
        sql_planner(True),
        mock.patch.object(
            nodes_queries,
            "find_nodes_by",
            wraps=nodes_queries.find_nodes_by,
        ) as orm_path,
    ):
        await graphql(seeded, INDEXER_QUERY, {"limit": 5})
    assert orm_path.call_count == 0
    with (
        sql_planner(False),
        mock.patch.object(
            nodes_queries,
            "find_nodes_by",
            wraps=nodes_queries.find_nodes_by,
        ) as orm_path,
    ):
        await graphql(seeded, INDEXER_QUERY, {"limit": 5})
    assert orm_path.call_count == 1


async def crawl(client, enabled_per_page, limit=7):
    """Follow endCursor, choosing the path per page; return pages of names."""
    pages, cursors, after = [], [], None
    for enabled in enabled_per_page:
        with sql_planner(enabled):
            data = await graphql(
                client,
                INDEXER_QUERY,
                {"limit": limit, "after": after},
            )
        page = data["data"]["findNodesPaginated"]
        pages.append([e["node"]["name"] for e in page["edges"]])
        cursors.append(page["pageInfo"])
        if not page["pageInfo"]["hasNextPage"]:
            break
        after = page["pageInfo"]["endCursor"]
    return pages, cursors


@pytest.mark.asyncio
async def test_planner_pagination_visits_every_node_once(seeded: AsyncClient) -> None:
    """Pages chain by cursor with no gaps or repeats, and match the ORM path."""
    planned_pages, planned_info = await crawl(seeded, [True] * 100)
    orm_pages, orm_info = await crawl(seeded, [False] * 100)
    flat = [name for page in planned_pages for name in page]
    assert len(flat) == len(set(flat))
    assert planned_pages == orm_pages
    assert planned_info == orm_info
    assert [len(p) for p in planned_pages[:-1]] == [7] * (len(planned_pages) - 1)
    assert planned_info[-1]["hasNextPage"] is False
    assert all(info["hasNextPage"] for info in planned_info[:-1])

    everything = await graphql(seeded, INDEXER_QUERY, {"limit": 1000})
    all_names = [
        e["node"]["name"] for e in everything["data"]["findNodesPaginated"]["edges"]
    ]
    assert flat == all_names


@pytest.mark.asyncio
async def test_planner_cursors_work_across_paths(seeded: AsyncClient) -> None:
    """A crawl can switch between the SQL planner and the ORM path at any page."""
    reference, _ = await crawl(seeded, [False] * 100)
    alternating = [i % 2 == 0 for i in range(100)]
    mixed, _ = await crawl(seeded, alternating)
    assert mixed == reference
    mixed, _ = await crawl(seeded, [not flag for flag in alternating])
    assert mixed == reference


FIND_NODES_QUERY = """
query Q($limit: Int, $tags: [String!], $types: [NodeType!]) {
  findNodes(limit: $limit, tags: $tags, nodeTypes: $types) {
    name tags { name }
    gitInfo { repo branch defaultBranch isDefaultBranch path parentNamespace gitOnly }
    createdBy { username } owners { username }
    current { description displayName }
  }
}
"""


async def planned_and_orm(client, query, variables):
    """Both paths' responses, and whether the planner served the planned one."""
    with sql_planner(False):
        orm = await graphql(client, query, variables)
    with (
        sql_planner(True),
        mock.patch.object(
            nodes_queries,
            "find_nodes_by",
            wraps=nodes_queries.find_nodes_by,
        ) as orm_path,
    ):
        planned = await graphql(client, query, variables)
    assert "errors" not in planned, planned
    return orm, planned, orm_path.call_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [None, 3, 1000])
async def test_find_nodes_planned_matches_orm_path(
    seeded: AsyncClient,
    limit: int | None,
) -> None:
    """The plain list is served by the planner with the ORM path's result and limit."""
    orm, planned, served = await planned_and_orm(
        seeded,
        FIND_NODES_QUERY,
        {"limit": limit},
    )
    assert served
    assert planned == orm
    nodes = planned["data"]["findNodes"]
    if limit == 3:
        assert len(nodes) == 3
    else:
        assert len(nodes) > 3  # the default and a large limit are not clipped
    assert "default.municipality_dim" not in {n["name"] for n in nodes}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "tags,expected",
    [
        (["alpha"], {"default.repair_orders"}),
        (["beta"], {"default.repair_orders", "default.hard_hat"}),
        (["alpha", "beta"], {"default.repair_orders", "default.hard_hat"}),
        (["ALPHA"], set()),
        (["nope"], set()),
        (["nope", "alpha"], {"default.repair_orders"}),
    ],
)
async def test_tags_filter_matches_orm_path(
    seeded: AsyncClient,
    tags: list[str],
    expected: set[str],
) -> None:
    """Tags filter is any-of, by exact name, for findNodes and findNodesPaginated."""
    orm, planned, served = await planned_and_orm(
        seeded,
        FIND_NODES_QUERY,
        {"tags": tags},
    )
    assert served
    assert planned == orm
    assert {n["name"] for n in planned["data"]["findNodes"]} == expected
    # A node with several matching tags is returned once.
    assert len(planned["data"]["findNodes"]) == len(expected)

    paginated = (
        "query Q($tags: [String!]) { findNodesPaginated(limit: 50, tags: $tags) "
        "{ edges { node { name tags { name } } } } }"
    )
    orm, planned, served = await planned_and_orm(seeded, paginated, {"tags": tags})
    assert served
    assert planned == orm
    assert {
        e["node"]["name"] for e in planned["data"]["findNodesPaginated"]["edges"]
    } == (expected)


@pytest.mark.asyncio
async def test_tags_filter_applies_before_the_limit(seeded: AsyncClient) -> None:
    """Untagged nodes would fill a small page if tags were ignored."""
    untagged = await graphql(seeded, "{ findNodes(limit: 2) { name } }")
    assert {n["name"] for n in untagged["data"]["findNodes"]} != {
        "default.repair_orders",
        "default.hard_hat",
    }
    orm, planned, served = await planned_and_orm(
        seeded,
        FIND_NODES_QUERY,
        {"tags": ["beta"], "limit": 2},
    )
    assert served
    assert planned == orm
    assert {n["name"] for n in planned["data"]["findNodes"]} == {
        "default.repair_orders",
        "default.hard_hat",
    }


@pytest.mark.asyncio
async def test_find_nodes_tagged_cubes(
    seeded: AsyncClient,
    session: AsyncSession,
) -> None:
    """The gateway shape: tagged cubes only, though a newer untagged cube exists."""
    from .sql_planner_cubes_test import create_cube

    # Git-managed namespaces reject edits; lift that while building the data.
    namespace = (
        await session.execute(
            sa.select(NodeNamespace).where(NodeNamespace.namespace == "default"),
        )
    ).scalar_one()
    repo = namespace.github_repo_path
    namespace.github_repo_path = None
    await session.commit()
    await create_cube(seeded, "default.cube_tagged_a", 1, 1)
    await create_cube(seeded, "default.cube_tagged_b", 2, 2)
    await create_cube(seeded, "default.cube_untagged", 1, 1)
    response = await seeded.post(
        "/tags/",
        json={
            "name": "x",
            "display_name": "X",
            "description": "x tag",
            "tag_type": "report",
            "tag_metadata": {},
        },
    )
    assert response.status_code < 300, response.text
    for name in ("default.cube_tagged_a", "default.cube_tagged_b"):
        assert (await seeded.post(f"/nodes/{name}/tags/?tag_names=x")).status_code < 300
    # A tagged non-cube, excluded by the node type filter.
    await seeded.post("/nodes/default.hard_hat/tags/?tag_names=x")
    namespace = (
        await session.execute(
            sa.select(NodeNamespace).where(NodeNamespace.namespace == "default"),
        )
    ).scalar_one()
    namespace.github_repo_path = repo
    await session.commit()
    session.expunge_all()

    orm, planned, served = await planned_and_orm(
        seeded,
        FIND_NODES_QUERY,
        {"tags": ["x"], "types": ["CUBE"], "limit": 5},
    )
    assert served
    assert planned == orm
    nodes = planned["data"]["findNodes"]
    assert [n["name"] for n in nodes] == [
        "default.cube_tagged_b",
        "default.cube_tagged_a",
    ]
    assert nodes[0]["tags"] == [{"name": "x"}]
    assert nodes[0]["gitInfo"]["repo"] == "org/repo"

    # With the filter ignored the newest cube would be the untagged one.
    unfiltered = await graphql(
        seeded,
        FIND_NODES_QUERY,
        {"types": ["CUBE"], "limit": 1},
    )
    assert unfiltered["data"]["findNodes"][0]["name"] == "default.cube_untagged"


@pytest.mark.asyncio
async def test_planner_tags_statement() -> None:
    """The tag filter is one EXISTS over the tag join; ``findNodes`` plans from node fields."""
    from strawberry.types.nodes import SelectedField

    root = SelectedField(
        name="findNodes",
        directives={},
        arguments={},
        selections=[
            SelectedField(name="name", directives={}, arguments={}, selections=[]),
        ],
    )
    plan = plan_page(mock.Mock(selected_fields=[root]), connection=False)
    sql = str(
        plan.main_statement(limit=5, tags=["x"]).compile(dialect=postgresql.dialect()),
    )
    assert "EXISTS (SELECT tagnoderelationship.node_id" in sql
    assert "tag.name IN (" in sql
    assert " IN (" not in str(plan.main_statement(limit=5).compile())


def test_find_nodes_without_node_fields_declines() -> None:
    """A ``findNodes`` selection with no node fields is declined, not planned."""
    from strawberry.types.nodes import SelectedField

    from datajunction_server.api.graphql.sql_planner import Decline

    root = SelectedField(name="findNodes", directives={}, arguments={}, selections=[])
    with pytest.raises(Decline):
        plan_page(mock.Mock(selected_fields=[root]), connection=False)
