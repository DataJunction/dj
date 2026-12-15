"""
The SQL planner and response builder for a crawl of cubes: ``current.cubeMetrics{name}`` and
``current.cubeDimensions{name}`` must match the ORM path's scalar-only cube path.
"""

import pytest
import pytest_asyncio
import sqlalchemy as sa
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.api.graphql import main as graphql_main

from .response_builder_test import canonical, with_builder, post
from .sql_planner_hardening_test import three_ways, unordered_sets  # noqa: F401
from .sql_planner_test import (  # noqa: F401
    captured_statements,
    data_statements,
    sql_planner,
)

builder = graphql_main.response_builder

CUBES_QUERY = """
query Cubes($limit: Int, $after: String) {
  findNodesPaginated(nodeTypes: [CUBE], limit: $limit, after: $after) {
    pageInfo { hasNextPage endCursor }
    edges { node { name deactivatedAt current { cubeMetrics { name } cubeDimensions { name } } } }
  }
}
"""

METRICS = [
    "default.num_repair_orders",
    "default.avg_repair_price",
    "default.total_repair_cost",
    "default.avg_length_of_employment",
]
DIMENSIONS = [
    "default.hard_hat.city",
    "default.hard_hat.state",
    "default.hard_hat.first_name",
    "default.hard_hat.last_name",
    "default.hard_hat.country",
    "default.hard_hat.postal_code",
]


async def create_cube(client: AsyncClient, name: str, metrics: int, dimensions: int):
    response = await client.post(
        "/nodes/cube/",
        json={
            "metrics": METRICS[:metrics],
            "dimensions": DIMENSIONS[:dimensions],
            "description": f"{name} description",
            "mode": "published",
            "name": name,
        },
    )
    assert response.status_code < 300, response.text


@pytest_asyncio.fixture
async def cubes(client_with_roads: AsyncClient, session: AsyncSession):
    """Several cubes: small, wide, reordered, emptied and deactivated."""
    seeded = client_with_roads
    await create_cube(seeded, "default.cube_small", 1, 1)
    await create_cube(seeded, "default.cube_wide", 4, 6)
    await create_cube(seeded, "default.cube_reordered", 3, 4)
    await create_cube(seeded, "default.cube_empty", 2, 2)
    await create_cube(seeded, "default.cube_gone", 2, 2)
    assert (await seeded.delete("/nodes/default.cube_gone")).status_code < 300
    await session.execute(
        sa.text(
            'update "column" set "order" = 100 - "order" where node_revision_id = '
            "(select nr.id from noderevision nr join node n on n.id = nr.node_id "
            "and n.current_version = nr.version where n.name = 'default.cube_reordered')",
        ),
    )
    emptied = (
        "(select nr.id from noderevision nr join node n on n.id = nr.node_id "
        "and n.current_version = nr.version where n.name = 'default.cube_empty')"
    )
    await session.execute(sa.text(f"delete from cube where cube_id = {emptied}"))
    await session.execute(
        sa.text(f'delete from "column" where node_revision_id = {emptied}'),
    )
    await session.commit()
    session.expunge_all()
    return seeded


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [1, 2, 500])
async def test_cubes_crawl_matches_orm_path(cubes: AsyncClient, limit: int) -> None:
    """Every page of the cubes crawl is identical on the ORM path, SQL planner and response builder."""
    after, seen, pages = None, [], 0
    while True:
        orm, served = await three_ways(
            cubes,
            CUBES_QUERY,
            {"limit": limit, "after": after},
        )
        assert served == 1
        page = orm.json()["data"]["findNodesPaginated"]
        seen += [e["node"] for e in page["edges"]]
        pages += 1
        if not page["pageInfo"]["hasNextPage"]:
            break
        after = page["pageInfo"]["endCursor"]
    by_name = {n["name"]: n["current"] for n in seen}
    assert "default.cube_gone" not in by_name  # deactivated
    assert by_name["default.cube_empty"] == {"cubeMetrics": [], "cubeDimensions": []}
    assert len(by_name["default.cube_wide"]["cubeMetrics"]) == 4
    assert len(by_name["default.cube_wide"]["cubeDimensions"]) == 6
    assert by_name["default.cube_small"]["cubeDimensions"] == [
        {"name": "default.hard_hat.city"},
    ]
    assert len(seen) >= 4
    assert pages >= (1 if limit == 500 else 2)


@pytest.mark.asyncio
async def test_cube_fields_on_every_node_type_and_with_columns(
    cubes: AsyncClient,
) -> None:
    """Non-cubes get empty lists; selecting columns too uses the ORM's full path."""
    query = """
    { findNodesPaginated(limit: 500) { edges { node { name current {
      type cubeMetrics { name } cubeDimensions { name } } } } } }
    """
    orm, served = await three_ways(cubes, query)
    assert served == 1
    nodes = [e["node"] for e in orm.json()["data"]["findNodesPaginated"]["edges"]]
    assert any(n["current"]["type"] != "CUBE" for n in nodes)
    assert all(
        n["current"]["cubeMetrics"] == []
        for n in nodes
        if n["current"]["type"] != "CUBE"
    )
    no_cubes = """
    { findNodesPaginated(nodeTypes: [SOURCE], limit: 5) { edges { node { name current {
      cubeMetrics { name } cubeDimensions { name } } } } } }
    """
    orm, served = await three_ways(cubes, no_cubes)
    assert served == 1
    with_columns = """
    { findNodesPaginated(nodeTypes: [CUBE], limit: 500) { edges { node { name current {
      columns { name } cubeMetrics { name } cubeDimensions { name } } } } } }
    """
    await three_ways(cubes, with_columns)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "selection",
    [
        "cubeMetrics { name description }",
        "cubeDimensions { name dimensionNode { name } }",
        "cubeDimensions { name type }",
    ],
)
async def test_other_cube_subfields_are_declined(
    cubes: AsyncClient,
    selection: str,
) -> None:
    """Anything beyond names uses the ORM path."""
    query = (
        "{ findNodesPaginated(nodeTypes: [CUBE], limit: 5) { edges { node { name "
        f"current {{ {selection} }} }} }} }}"
    )
    with sql_planner(False):
        expected = await post(cubes, query)
    served = builder.served
    with with_builder(True):
        actual = await post(cubes, query)
    assert canonical(actual) == canonical(expected)
    assert builder.served == served


@pytest.mark.asyncio
async def test_cubes_crawl_statement_count(cubes: AsyncClient) -> None:
    """One main statement, one for the cubes' columns, one for their metric elements."""
    with with_builder(True), captured_statements() as statements:
        response = await post(cubes, CUBES_QUERY, {"limit": 50})
    assert response.json()["data"]["findNodesPaginated"]["edges"]
    assert len(data_statements(statements)) == 3
