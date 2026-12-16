"""
``cubeMetrics`` / ``cubeDimensions`` classify a cube's own columns by the node of
each cube element, so they stay correct when a metric element's column name is
stale (branch and node copies) or when a metric was hard deleted. The planner,
the ORM scalar-only fast path and the ORM full path must all agree.
"""

from http import HTTPStatus
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import AsyncClient

from datajunction_server.api.graphql.queries import nodes as nodes_queries
from datajunction_server.api.graphql.resolvers import nodes as nodes_resolvers

from .sql_planner_hardening_test import post
from .sql_planner_test import sql_planner

# ``names`` is a filter the SQL planner supports; ``fragment`` would make it decline.
SCALAR_QUERY = """
query Q($names: [String!]) {
  findNodesPaginated(names: $names, nodeTypes: [CUBE], limit: 50) {
    edges { node { name current { cubeMetrics { name } cubeDimensions { name } } } }
  }
}
"""
# Selecting ``columns`` rules out the ORM scalar-only fast path; the planner supports it.
FULL_QUERY = """
query Q($names: [String!]) {
  findNodesPaginated(names: $names, nodeTypes: [CUBE], limit: 50) {
    edges { node { name current {
      columns { name } cubeMetrics { name } cubeDimensions { name }
    } } }
  }
}
"""


async def make_nodes(client: AsyncClient, ns: str):
    """Sources, a dimension, two linked metrics and a cube in namespace ``ns``."""
    calls = [
        (
            "source",
            {
                "name": f"{ns}.orders",
                "catalog": "default",
                "schema_": "s",
                "table": "orders",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "region_id", "type": "int"},
                    {"name": "amount", "type": "float"},
                ],
                "mode": "published",
                "description": "orders",
            },
        ),
        (
            "source",
            {
                "name": f"{ns}.regions_src",
                "catalog": "default",
                "schema_": "s",
                "table": "regions",
                "columns": [
                    {"name": "region_id", "type": "int"},
                    {"name": "region_name", "type": "string"},
                ],
                "mode": "published",
                "description": "regions",
            },
        ),
        (
            "dimension",
            {
                "name": f"{ns}.regions",
                "query": f"SELECT region_id, region_name FROM {ns}.regions_src",
                "primary_key": ["region_id"],
                "mode": "published",
                "description": "regions",
            },
        ),
        (
            "metric",
            {
                "name": f"{ns}.total_amount",
                "query": f"SELECT SUM(amount) FROM {ns}.orders",
                "mode": "published",
                "description": "total",
            },
        ),
        (
            "metric",
            {
                "name": f"{ns}.num_orders",
                "query": f"SELECT COUNT(id) FROM {ns}.orders",
                "mode": "published",
                "description": "count",
            },
        ),
    ]
    for kind, body in calls:
        response = await client.post(f"/nodes/{kind}/", json=body)
        assert response.status_code < 300, response.text
    response = await client.post(
        f"/nodes/{ns}.orders/link",
        json={
            "dimension_node": f"{ns}.regions",
            "join_type": "left",
            "join_on": f"{ns}.orders.region_id = {ns}.regions.region_id",
        },
    )
    assert response.status_code < 300, response.text
    response = await client.post(
        "/nodes/cube/",
        json={
            "name": f"{ns}.cube1",
            "metrics": [f"{ns}.total_amount", f"{ns}.num_orders"],
            "dimensions": [f"{ns}.regions.region_name"],
            "mode": "published",
            "description": "cube",
        },
    )
    assert response.status_code < 300, response.text


async def all_paths(client: AsyncClient, cube: str) -> dict[str, tuple[list, list]]:
    """(cubeMetrics, cubeDimensions) names, in response order, for every path."""
    out = {}
    # label, query, planner on, ORM path used, raw-column scalar-only fast path used
    for label, query, planner, orm, scalar_only in [
        ("planner", SCALAR_QUERY, True, False, False),
        ("orm_scalar_only", SCALAR_QUERY, False, True, True),
        ("orm_full", FULL_QUERY, False, True, False),
        ("planner_enabled_full_selection", FULL_QUERY, True, False, False),
    ]:
        with (
            sql_planner(planner),
            patch.object(
                nodes_queries,
                "find_nodes_by",
                wraps=nodes_queries.find_nodes_by,
            ) as orm_path,
            patch.object(
                nodes_resolvers,
                "_attach_raw_columns",
                wraps=nodes_resolvers._attach_raw_columns,
            ) as raw_columns,
        ):
            response = await post(client, query, {"names": [cube]})
        # Each label must really take the path it names.
        assert orm_path.call_count == int(orm), label
        assert raw_columns.call_count == int(scalar_only), label
        edges = response.json()["data"]["findNodesPaginated"]["edges"]
        current = next(e["node"] for e in edges if e["node"]["name"] == cube)["current"]
        out[label] = (
            [m["name"] for m in current["cubeMetrics"]],
            [d["name"] for d in current["cubeDimensions"]],
        )
    return out


def assert_agree(paths: dict, metrics: list[str], dimensions: list[str]):
    expected = (metrics, dimensions)
    assert paths == {label: expected for label in paths}, paths


async def create_branch(client: AsyncClient, parent: str, name: str):
    with patch("datajunction_server.api.branches.GitHubService") as github:
        service = MagicMock()
        service.create_branch = AsyncMock(
            return_value={"ref": f"refs/heads/{name}", "object": {"sha": "abc"}},
        )
        github.return_value = service
        response = await client.post(
            f"/namespaces/{parent}/branches",
            json={"branch_name": name},
        )
    assert response.status_code == HTTPStatus.CREATED, response.text


@pytest.mark.asyncio
async def test_healthy_cube(client_with_service_setup: AsyncClient):
    client = client_with_service_setup
    await client.post("/namespaces/plain")
    await make_nodes(client, "plain")
    assert_agree(
        await all_paths(client, "plain.cube1"),
        ["plain.total_amount", "plain.num_orders"],
        ["plain.regions.region_name"],
    )


@pytest.mark.asyncio
async def test_branch_creation_stale_metric_columns(
    client_with_service_setup: AsyncClient,
):
    """A branch's metric columns keep the source namespace's names."""
    client = client_with_service_setup
    await client.post("/namespaces/sales.main")
    await make_nodes(client, "sales.main")
    await client.post("/namespaces/sales")
    response = await client.patch(
        "/namespaces/sales.main/git",
        json={
            "github_repo_path": "myorg/myrepo",
            "git_branch": "main",
            "git_path": "definitions",
        },
    )
    assert response.status_code < 300, response.text
    await create_branch(client, "sales.main", "feature-x")
    # The stale element column name is what the old name match depended on.
    response = await client.get("/nodes/sales.feature_x.num_orders")
    assert response.json()["columns"][0]["name"] == "sales_DOT_main_DOT_num_orders"
    assert_agree(
        await all_paths(client, "sales.feature_x.cube1"),
        ["sales.feature_x.total_amount", "sales.feature_x.num_orders"],
        ["sales.feature_x.regions.region_name"],
    )


@pytest.mark.asyncio
async def test_node_copy_stale_metric_columns(client_with_service_setup: AsyncClient):
    client = client_with_service_setup
    await client.post("/namespaces/plain")
    await client.post("/namespaces/copy")
    await make_nodes(client, "plain")
    for name in ["orders", "regions_src", "regions", "total_amount", "num_orders"]:
        response = await client.post(
            f"/nodes/plain.{name}/copy",
            params={"new_name": f"copy.{name}"},
        )
        assert response.status_code < 300, response.text
    response = await client.post(
        "/nodes/cube/",
        json={
            "name": "copy.cube2",
            "metrics": ["copy.total_amount", "copy.num_orders"],
            "dimensions": ["plain.regions.region_name"],
            "mode": "published",
            "description": "cube",
        },
    )
    assert response.status_code < 300, response.text
    response = await client.get("/nodes/copy.num_orders")
    assert response.json()["columns"][0]["name"] == "plain_DOT_num_orders"
    assert_agree(
        await all_paths(client, "copy.cube2"),
        ["copy.total_amount", "copy.num_orders"],
        ["plain.regions.region_name"],
    )


@pytest.mark.asyncio
async def test_hard_deleted_metric_is_dropped(client_with_service_setup: AsyncClient):
    """The orphaned own column of a hard-deleted metric is neither listed."""
    client = client_with_service_setup
    await client.post("/namespaces/plain")
    await make_nodes(client, "plain")
    response = await client.delete("/nodes/plain.num_orders/hard")
    assert response.status_code < 300, response.text
    assert_agree(
        await all_paths(client, "plain.cube1"),
        ["plain.total_amount"],
        ["plain.regions.region_name"],
    )
