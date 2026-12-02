"""Druid routing metadata follows the selected cube through every SQL API."""

import time

import pytest
from cachelib import SimpleCache

from datajunction_server.database.catalog import Catalog
from datajunction_server.database.materialization import Materialization
from datajunction_server.database.node import Node
from datajunction_server.internal.caching.cachelib_cache import cachelib_cache
from datajunction_server.models.dialect import Dialect


@pytest.mark.parametrize("cluster", [None, "prod"])
async def test_sql_apis_return_selected_druid_cluster(
    client_with_build_v3,
    session,
    cluster,
    monkeypatch,
):
    # SQL cache keys intentionally omit the test database name.
    monkeypatch.setattr(cachelib_cache, "cache", SimpleCache())
    client = client_with_build_v3
    cube_name = f"v3.cluster_cube_{cluster or 'default'}"
    metrics = ["v3.total_revenue"]
    dimensions = ["v3.product.category"]
    response = await client.post(
        "/nodes/cube/",
        json={
            "name": cube_name,
            "metrics": metrics,
            "dimensions": dimensions,
            "mode": "published",
            "description": "Cube on a configured Druid cluster",
        },
    )
    assert response.status_code == 201, response.text
    cube = await Node.get_cube_by_name(session, cube_name)
    cube.current.materializations.append(
        Materialization(
            node_revision_id=cube.current.id,
            name="druid_cluster_materialization",
            schedule="0 0 * * *",
            config={"platform": {"druid_cluster": cluster}} if cluster else {},
            job="DruidCubeMaterializationJob",
        ),
    )
    # A Druid-only catalog also exercises the legacy API's engine resolution.
    catalog = await Catalog.get_by_name(session, "default")
    catalog.engines = [
        engine for engine in catalog.engines if engine.dialect == Dialect.DRUID
    ]
    assert catalog.engines
    await session.commit()
    response = await client.post(
        f"/data/{cube_name}/availability/",
        json={
            "catalog": "default",
            "schema_": "analytics",
            "table": "cluster_cube",
            "valid_through_ts": int(time.time() * 1000),
        },
    )
    assert response.status_code == 200, response.text

    requests = [
        ("/sql/metrics/v3/", {"metrics": metrics, "dimensions": dimensions}),
        ("/sql/metrics/v3/", {"cube": cube_name}),
        ("/sql/dimensions/v3/", {"cube": cube_name, "dimensions": dimensions}),
        (
            "/djsql/",
            {
                "query": "SELECT v3.total_revenue, v3.product.category FROM metrics GROUP BY v3.product.category",
            },
        ),
        (f"/sql/{cube_name}/", {"engine_name": "druid"}),
        (
            "/sql/",
            {"metrics": metrics, "dimensions": dimensions, "engine_name": "druid"},
        ),
    ]
    for path, params in requests:
        # Repeat to cover both the initial build and cache replay where supported.
        for _ in range(2):
            response = await client.get(path, params=params)
            assert response.status_code == 200, (path, response.text)
            body = response.json()
            assert body["dialect"] == "druid", (path, body)
            assert body["druid_cluster"] == (cluster or "datajunction"), (path, body)

    # Measures SQL reads source tables rather than the materialized cube.
    for path in ["/sql/measures/v3/", "/sql/measures/v3/combined"]:
        response = await client.get(
            path,
            params={"metrics": metrics, "dimensions": dimensions, "dialect": "druid"},
        )
        assert response.status_code == 200, response.text
        assert response.json()["druid_cluster"] == "datajunction"

    response = await client.post(
        "/graphql",
        json={
            "query": """
        query {
            measuresSql(cube: {metrics: ["v3.total_revenue"], dimensions: ["v3.product.category"]}, engine: {name: "druid"}) {
                dialect
                druidCluster
            }
        }
    """,
        },
    )
    assert response.status_code == 200, response.text
    assert "errors" not in response.json(), response.text
    assert response.json()["data"]["measuresSql"]
    assert all(
        item == {"dialect": "DRUID", "druidCluster": "datajunction"}
        for item in response.json()["data"]["measuresSql"]
    )

    for query in [
        {"metrics": metrics, "dimensions": dimensions},
        {"dimensions": dimensions},
    ]:
        response = await client.post(
            f"/semantic/views/{cube_name}/sql",
            json={"query": query},
        )
        assert response.status_code == 200, response.text
        assert response.json()["dialect"] == "druid"
        assert response.json()["druid_cluster"] == (cluster or "datajunction")

    # A pinned cube must not leak its cluster when the query uses source tables.
    response = await client.get(
        "/sql/metrics/v3/",
        params={"cube": cube_name, "dialect": "trino"},
    )
    assert response.status_code == 200, response.text
    assert response.json()["dialect"] == "trino"
    assert response.json()["druid_cluster"] is None
