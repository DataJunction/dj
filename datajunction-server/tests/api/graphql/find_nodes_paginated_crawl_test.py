"""
Full-catalog crawl through ``findNodesPaginated``.

An indexer pages through every node with a fixed selection (scalars, owners,
tags, git info, column names/types, primary key, dimension link targets). The
response must stay stable and the SQL cost per page must not grow with the
number of columns or dimension links.
"""

import pytest
import sqlalchemy as sa
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.database.namespace import NodeNamespace

CRAWL_QUERY = """
query($limit: Int, $after: String, $names: [String!]) {
  findNodesPaginated(limit: $limit, after: $after, names: $names) {
    pageInfo { hasNextPage endCursor }
    edges { node {
      name type currentVersion deactivatedAt
      createdBy { username }
      owners { username }
      tags { name }
      gitInfo { repo branch parentNamespace }
      current {
        customMetadata displayName description status mode schema_ table
        catalog { name }
        primaryKey
        columns { name type }
        dimensionLinks { dimension { name } }
      }
    } }
  }
}
"""

NAMES = [
    "default.repair_orders",  # source
    "default.repair_orders_fact",  # transform with dimension links
    "default.hard_hat",  # dimension with a primary key
]


EXPECTED_EDGES = [
    {
        "node": {
            "createdBy": {"username": "dj"},
            "current": {
                "catalog": {"name": "default"},
                "columns": [
                    {"name": "repair_order_id", "type": "int"},
                    {"name": "municipality_id", "type": "string"},
                    {"name": "hard_hat_id", "type": "int"},
                    {"name": "dispatcher_id", "type": "int"},
                    {"name": "order_date", "type": "timestamp"},
                    {"name": "dispatched_date", "type": "timestamp"},
                    {"name": "required_date", "type": "timestamp"},
                    {"name": "discount", "type": "float"},
                    {"name": "price", "type": "float"},
                    {"name": "quantity", "type": "int"},
                    {"name": "repair_type_id", "type": "int"},
                    {"name": "total_repair_cost", "type": "float"},
                    {"name": "time_to_dispatch", "type": "timestamp"},
                    {"name": "dispatch_delay", "type": "timestamp"},
                ],
                "customMetadata": {"foo": "bar"},
                "description": "Fact transform with all details on repair orders",
                "dimensionLinks": [
                    {"dimension": {"name": "default.municipality_dim"}},
                    {"dimension": {"name": "default.hard_hat"}},
                    {"dimension": {"name": "default.hard_hat_to_delete"}},
                    {"dimension": {"name": "default.dispatcher"}},
                ],
                "displayName": "Repair Orders Fact",
                "mode": "PUBLISHED",
                "primaryKey": [],
                "schema_": None,
                "status": "VALID",
                "table": None,
            },
            "currentVersion": "v1.4",
            "deactivatedAt": None,
            "gitInfo": {"branch": "main", "parentNamespace": None, "repo": "org/repo"},
            "name": "default.repair_orders_fact",
            "owners": [{"username": "dj"}],
            "tags": [{"name": "crawl_tag"}],
            "type": "TRANSFORM",
        },
    },
    {
        "node": {
            "createdBy": {"username": "dj"},
            "current": {
                "catalog": {"name": "default"},
                "columns": [
                    {"name": "hard_hat_id", "type": "int"},
                    {"name": "last_name", "type": "string"},
                    {"name": "first_name", "type": "string"},
                    {"name": "title", "type": "string"},
                    {"name": "birth_date", "type": "timestamp"},
                    {"name": "hire_date", "type": "timestamp"},
                    {"name": "address", "type": "string"},
                    {"name": "city", "type": "string"},
                    {"name": "state", "type": "string"},
                    {"name": "postal_code", "type": "string"},
                    {"name": "country", "type": "string"},
                    {"name": "manager", "type": "int"},
                    {"name": "contractor_id", "type": "int"},
                ],
                "customMetadata": None,
                "description": "Hard hat dimension",
                "dimensionLinks": [{"dimension": {"name": "default.us_state"}}],
                "displayName": "Hard Hat",
                "mode": "PUBLISHED",
                "primaryKey": ["hard_hat_id"],
                "schema_": None,
                "status": "VALID",
                "table": None,
            },
            "currentVersion": "v1.1",
            "deactivatedAt": None,
            "gitInfo": {"branch": "main", "parentNamespace": None, "repo": "org/repo"},
            "name": "default.hard_hat",
            "owners": [{"username": "dj"}],
            "tags": [],
            "type": "DIMENSION",
        },
    },
    {
        "node": {
            "createdBy": {"username": "dj"},
            "current": {
                "catalog": {"name": "default"},
                "columns": [
                    {"name": "repair_order_id", "type": "int"},
                    {"name": "municipality_id", "type": "string"},
                    {"name": "hard_hat_id", "type": "int"},
                    {"name": "order_date", "type": "timestamp"},
                    {"name": "required_date", "type": "timestamp"},
                    {"name": "dispatched_date", "type": "timestamp"},
                    {"name": "dispatcher_id", "type": "int"},
                ],
                "customMetadata": None,
                "description": "All repair orders",
                "dimensionLinks": [
                    {"dimension": {"name": "default.repair_order"}},
                    {"dimension": {"name": "default.dispatcher"}},
                ],
                "displayName": "default.roads.repair_orders",
                "mode": "PUBLISHED",
                "primaryKey": [],
                "schema_": "roads",
                "status": "VALID",
                "table": "repair_orders",
            },
            "currentVersion": "v1.2",
            "deactivatedAt": None,
            "gitInfo": {"branch": "main", "parentNamespace": None, "repo": "org/repo"},
            "name": "default.repair_orders",
            "owners": [{"username": "dj"}],
            "tags": [],
            "type": "SOURCE",
        },
    },
]


@pytest.fixture
async def crawl_client(
    client_with_roads: AsyncClient,
    session: AsyncSession,
) -> AsyncClient:
    """Roads fixture plus a tag and git configuration on the namespace."""
    response = await client_with_roads.post(
        "/tags/",
        json={"name": "crawl_tag", "display_name": "Crawl", "tag_type": "group"},
    )
    assert response.status_code == 201, response.text
    response = await client_with_roads.post(
        "/nodes/default.repair_orders_fact/tags/",
        params={"tag_names": ["crawl_tag"]},
    )
    assert response.status_code == 200, response.text
    await session.execute(
        sa.update(NodeNamespace)
        .where(NodeNamespace.namespace == "default")
        .values(github_repo_path="org/repo", git_branch="main"),
    )
    await session.commit()
    return client_with_roads


async def _page(client: AsyncClient, **variables) -> dict:
    response = await client.post(
        "/graphql",
        json={"query": CRAWL_QUERY, "variables": variables},
    )
    body = response.json()
    assert "errors" not in body, body
    return body["data"]["findNodesPaginated"]


@pytest.mark.asyncio
async def test_crawl_page_response_is_pinned(crawl_client: AsyncClient) -> None:
    page = await _page(crawl_client, limit=10, names=NAMES)
    assert page["pageInfo"]["hasNextPage"] is False
    assert page["edges"] == EXPECTED_EDGES


@pytest.mark.asyncio
async def test_crawl_pages_cover_every_node_once(crawl_client: AsyncClient) -> None:
    seen: list[str] = []
    after = None
    for _ in range(100):
        page = await _page(crawl_client, limit=7, after=after)
        seen.extend(edge["node"]["name"] for edge in page["edges"])
        if not page["pageInfo"]["hasNextPage"]:
            break
        after = page["pageInfo"]["endCursor"]
    assert len(seen) == len(set(seen))
    assert set(NAMES) <= set(seen)


@pytest.mark.asyncio
async def test_crawl_page_query_count_is_bounded(
    crawl_client: AsyncClient,
    capture_queries: list[str],
) -> None:
    capture_queries.clear()
    page = await _page(crawl_client, limit=50)
    assert len(page["edges"]) > 10
    node_queries = [
        q
        for q in capture_queries
        if "FROM node" in q or 'FROM "column"' in q or "FROM dimensionlink" in q
    ]
    # Statements must not scale with the number of columns (attribute loads were
    # chunked per batch of columns) or per linked dimension.
    assert len(capture_queries) <= 15, "\n\n".join(capture_queries)
    assert len(node_queries) <= 10, "\n\n".join(node_queries)


@pytest.mark.asyncio
async def test_crawl_columns_filtered_by_attribute(crawl_client: AsyncClient) -> None:
    query = """
    {
      findNodesPaginated(names: ["default.hard_hat"]) {
        edges { node { current {
          primaryKey
          columns(attributes: ["primary_key"]) { name }
        } } }
      }
    }
    """
    body = (await crawl_client.post("/graphql", json={"query": query})).json()
    current = body["data"]["findNodesPaginated"]["edges"][0]["node"]["current"]
    assert current == {
        "primaryKey": ["hard_hat_id"],
        "columns": [{"name": "hard_hat_id"}],
    }


@pytest.mark.asyncio
async def test_columns_beyond_name_and_type_still_load_attributes(
    crawl_client: AsyncClient,
) -> None:
    query = """
    {
      findNodesPaginated(names: ["default.hard_hat"]) {
        edges { node { current {
          columns { name attributes { attributeType { name } } }
        } } }
      }
    }
    """
    body = (await crawl_client.post("/graphql", json={"query": query})).json()
    current = body["data"]["findNodesPaginated"]["edges"][0]["node"]["current"]
    first = current["columns"][0]
    assert first["name"] == "hard_hat_id"
    assert first["attributes"] == [{"attributeType": {"name": "primary_key"}}]
