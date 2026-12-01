"""Metric defaults select rows only inside the declaring metric's branch."""

import duckdb
import pytest
import sqlglot


async def create_model(
    client,
    *,
    b_default=None,
    c_default=None,
    a_expression="SUM(amount)",
):
    response = await client.post(
        "/nodes/source/",
        json={
            "name": "v3.scope_sales",
            "description": "Sales with different countries",
            "catalog": "default",
            "schema_": "v3",
            "table": "scope_sales",
            "columns": [
                {"name": "amount", "type": "double"},
                {"name": "country", "type": "string"},
            ],
            "mode": "published",
        },
    )
    assert response.status_code == 200, response.text

    response = await client.post(
        "/nodes/dimension/",
        json={
            "name": "v3.scope_country",
            "description": "Countries",
            "query": "SELECT DISTINCT country FROM v3.scope_sales",
            "primary_key": ["country"],
            "mode": "published",
        },
    )
    assert response.status_code == 201, response.text
    response = await client.post(
        "/nodes/v3.scope_sales/link",
        json={
            "dimension_node": "v3.scope_country",
            "join_on": "v3.scope_sales.country = v3.scope_country.country",
            "join_type": "left",
        },
    )
    assert response.status_code == 201, response.text

    for name, query, default in (
        ("a", f"SELECT {a_expression} FROM v3.scope_sales", "US"),
        ("b", "SELECT SUM(amount) FROM v3.scope_sales", b_default),
        ("c", "SELECT v3.scope_a + v3.scope_b", c_default),
    ):
        response = await client.post(
            "/nodes/metric/",
            json={
                "name": f"v3.scope_{name}",
                "description": name,
                "query": query,
                "mode": "published",
                "required_filters": [
                    {
                        "dimension": "v3.scope_sales.country",
                        "default": f"v3.scope_sales.country = '{default}'",
                    },
                ]
                if default
                else [],
            },
        )
        assert response.status_code == 201, response.text


async def values(client, metrics, filters=None, dimensions=None):
    response = await client.get(
        "/sql/metrics/v3/",
        params={
            "metrics": metrics,
            "filters": filters or [],
            "dimensions": dimensions or [],
            "dialect": "spark",
        },
    )
    assert response.status_code == 200, response.text
    with duckdb.connect() as conn:
        conn.execute("ATTACH ':memory:' AS \"default\"")
        conn.execute('CREATE SCHEMA "default".v3')
        conn.execute(
            'CREATE TABLE "default".v3.scope_sales AS '
            "SELECT * FROM (VALUES (10.0, 'US'), (20.0, 'CA')) t(amount, country)",
        )
        sql = sqlglot.transpile(response.json()["sql"], read="spark", write="duckdb")[0]
        rows = conn.execute(sql).fetchall()
    if dimensions:
        return sorted(rows)
    assert len(rows) == 1, response.json()["sql"]
    return dict(zip(metrics, rows[0]))


@pytest.mark.asyncio
@pytest.mark.parametrize("derived", [False, True])
async def test_default_does_not_filter_sibling_on_same_fact(
    client_with_build_v3,
    derived,
):
    client = client_with_build_v3
    await create_model(client)
    metrics = ["v3.scope_c"] if derived else ["v3.scope_a", "v3.scope_b"]
    result = await values(client, metrics)
    assert result == (
        {"v3.scope_c": 40} if derived else {"v3.scope_a": 10, "v3.scope_b": 30}
    )


@pytest.mark.asyncio
async def test_siblings_can_have_different_defaults(client_with_build_v3):
    client = client_with_build_v3
    await create_model(client, b_default="CA")
    assert await values(client, ["v3.scope_a", "v3.scope_b", "v3.scope_c"]) == {
        "v3.scope_a": 10,
        "v3.scope_b": 20,
        "v3.scope_c": 30,
    }


@pytest.mark.asyncio
async def test_explicit_query_filter_overrides_defaults_for_every_branch(
    client_with_build_v3,
):
    client = client_with_build_v3
    await create_model(client, b_default="CA")
    assert await values(
        client,
        ["v3.scope_a", "v3.scope_b", "v3.scope_c"],
        ["v3.scope_sales.country = 'CA'"],
    ) == {"v3.scope_a": 20, "v3.scope_b": 20, "v3.scope_c": 40}


@pytest.mark.asyncio
async def test_derived_default_does_not_change_directly_requested_parent(
    client_with_build_v3,
):
    client = client_with_build_v3
    await create_model(client, c_default="CA")
    assert await values(client, ["v3.scope_a", "v3.scope_c"]) == {
        "v3.scope_a": 10,
        "v3.scope_c": 40,
    }


@pytest.mark.asyncio
async def test_grouping_keeps_rows_supplied_only_by_unfiltered_sibling(
    client_with_build_v3,
):
    client = client_with_build_v3
    await create_model(client)
    assert await values(
        client,
        ["v3.scope_a", "v3.scope_b"],
        dimensions=["v3.scope_country.country"],
    ) == [("CA", None, 20), ("US", 10, 10)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("expression", "expected"),
    [("AVG(amount)", 10), ("COUNT(*)", 1), ("COUNT(DISTINCT amount)", 1)],
)
async def test_scoping_preserves_aggregate_semantics(
    client_with_build_v3,
    expression,
    expected,
):
    client = client_with_build_v3
    await create_model(client, a_expression=expression)
    assert await values(client, ["v3.scope_a", "v3.scope_b"]) == {
        "v3.scope_a": expected,
        "v3.scope_b": 30,
    }
