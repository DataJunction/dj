"""Metric defaults select rows only inside the declaring metric's branch."""

import duckdb
import pytest
import sqlglot
from sqlalchemy.orm import joinedload, selectinload

from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.semantic_fingerprints.v2 import (
    SemanticGraphSnapshot,
    compare_components,
)
from datajunction_server.semantic_fingerprints.v2_configured import (
    compute_configured_v2_fingerprints,
)


async def create_model(
    client,
    *,
    b_default=None,
    c_default=None,
    a_expression="SUM(amount)",
    b_expression="SUM(amount)",
    default_dimension="v3.scope_sales.country",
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
        ("b", f"SELECT {b_expression} FROM v3.scope_sales", b_default),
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
                        "dimension": default_dimension,
                        "default": f"{default_dimension} = '{default}'",
                    },
                ]
                if default
                else [],
            },
        )
        assert response.status_code == 201, response.text


async def values(
    client,
    metrics,
    filters=None,
    dimensions=None,
    rows=None,
    query_options=None,
):
    response = await client.get(
        "/sql/metrics/v3/",
        params={
            "metrics": metrics,
            "filters": filters or [],
            "dimensions": dimensions or [],
            "dialect": "spark",
            **(query_options or {}),
        },
    )
    assert response.status_code == 200, response.text
    with duckdb.connect() as conn:
        conn.execute("ATTACH ':memory:' AS \"default\"")
        conn.execute('CREATE SCHEMA "default".v3')
        conn.execute(
            'CREATE TABLE "default".v3.scope_sales (amount DOUBLE, country VARCHAR)',
        )
        conn.executemany(
            'INSERT INTO "default".v3.scope_sales VALUES (?, ?)',
            rows or [(10, "US"), (20, "CA")],
        )
        conn.execute(
            'CREATE TABLE "default".v3.scope_calendar AS '
            "SELECT DISTINCT CAST(amount AS INT) AS day, FLOOR(amount / 20) AS week "
            'FROM "default".v3.scope_sales',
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
async def test_moving_default_changes_both_sql_results_and_fingerprints(
    client_with_build_v3,
    session,
):
    client = client_with_build_v3
    await create_model(client, b_expression="COUNT(*)")
    metrics = ["v3.scope_a", "v3.scope_b", "v3.scope_c"]

    async def fingerprints():
        nodes = await Node.get_by_names(
            session,
            ["v3.scope_sales", "v3.scope_country", *metrics],
            options=[
                joinedload(Node.current).options(*NodeRevision.export_load_options()),
                selectinload(Node.tags),
                selectinload(Node.owners),
            ],
        )
        specs = {node.name: await node.to_spec(session) for node in nodes}
        return await compute_configured_v2_fingerprints(SemanticGraphSnapshot(specs))

    before = await fingerprints()
    assert await values(client, metrics) == {
        "v3.scope_a": 10,
        "v3.scope_b": 2,
        "v3.scope_c": 12,
    }
    for name, requirements in (
        ("v3.scope_a", []),
        (
            "v3.scope_b",
            [
                {
                    "dimension": "v3.scope_sales.country",
                    "default": "v3.scope_sales.country = 'US'",
                },
            ],
        ),
    ):
        response = await client.patch(
            f"/nodes/{name}/",
            json={"required_filters": requirements},
        )
        assert response.status_code == 200, response.text
    after = await fingerprints()
    assert await values(client, metrics) == {
        "v3.scope_a": 30,
        "v3.scope_b": 1,
        "v3.scope_c": 31,
    }
    for name in metrics:
        assert (
            compare_components(before.nodes[name].full, after.nodes[name].full)
            == "changed"
        )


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


@pytest.mark.asyncio
async def test_scoped_instances_preserve_mixed_aggregate_grains(client_with_build_v3):
    client = client_with_build_v3
    await create_model(
        client,
        a_expression="COUNT(DISTINCT amount)",
        b_default="US",
        c_default="CA",
    )
    assert await values(
        client,
        ["v3.scope_a", "v3.scope_b", "v3.scope_c"],
        rows=[(10, "US"), (30, "US"), (20, "CA"), (40, "CA")],
    ) == {
        "v3.scope_a": 2,
        "v3.scope_b": 40,
        "v3.scope_c": 62,
    }


@pytest.mark.asyncio
async def test_window_reads_the_correct_filtered_instance(client_with_build_v3):
    client = client_with_build_v3
    await create_model(client, c_default="CA")
    response = await client.post(
        "/nodes/metric/",
        json={
            "name": "v3.scope_window",
            "description": "Window over a derived metric",
            "query": "SELECT LAG(v3.scope_c) OVER (ORDER BY v3.scope_country.country)",
            "mode": "published",
        },
    )
    assert response.status_code == 201, response.text
    assert await values(
        client,
        ["v3.scope_a", "v3.scope_window"],
        dimensions=["v3.scope_country.country"],
    ) == [
        ("CA", None, None),
        ("US", 10, 40),
    ]


async def create_period_dimension(client):
    response = await client.post(
        "/nodes/source/",
        json={
            "name": "v3.scope_calendar",
            "description": "Calendar source",
            "catalog": "default",
            "schema_": "v3",
            "table": "scope_calendar",
            "columns": [
                {"name": "day", "type": "int"},
                {"name": "week", "type": "int"},
            ],
            "mode": "published",
        },
    )
    assert response.status_code == 200, response.text
    response = await client.post(
        "/nodes/dimension/",
        json={
            "name": "v3.scope_period",
            "description": "Days and weeks",
            "query": "SELECT day, week FROM v3.scope_calendar",
            "primary_key": ["day"],
            "mode": "published",
        },
    )
    assert response.status_code == 201, response.text
    response = await client.post(
        "/nodes/v3.scope_sales/link",
        json={
            "dimension_node": "v3.scope_period",
            "join_on": "v3.scope_sales.amount = v3.scope_period.day",
            "join_type": "left",
        },
    )
    assert response.status_code == 201, response.text


@pytest.mark.asyncio
async def test_coarse_window_uses_its_parent_scan_scope(client_with_build_v3):
    client = client_with_build_v3
    await create_model(client)
    await create_period_dimension(client)
    response = await client.post(
        "/nodes/metric/",
        json={
            "name": "v3.scope_window",
            "description": "Previous week of US sales",
            "query": "SELECT LAG(v3.scope_a) OVER (ORDER BY v3.scope_period.week)",
            "mode": "published",
        },
    )
    assert response.status_code == 201, response.text
    assert await values(
        client,
        ["v3.scope_b", "v3.scope_window"],
        dimensions=["v3.scope_period.day", "v3.scope_period.week"],
        rows=[
            (10, "US"),
            (15, "CA"),
            (20, "US"),
            (25, "CA"),
            (30, "US"),
            (35, "CA"),
            (40, "US"),
        ],
    ) == [
        (10, 0, 10, None),
        (15, 0, 15, None),
        (20, 1, 20, 10),
        (25, 1, 25, 10),
        (30, 1, 30, 10),
        (35, 1, 35, 10),
        (40, 2, 40, 50),
    ]


@pytest.mark.asyncio
async def test_live_lookback_keeps_scoped_scan_filters(client_with_build_v3):
    client = client_with_build_v3
    await create_model(client)
    await create_period_dimension(client)
    response = await client.post(
        "/nodes/metric/",
        json={
            "name": "v3.scope_window",
            "description": "Trailing US sales",
            "query": "SELECT SUM(v3.scope_a) OVER (ORDER BY v3.scope_period.day ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
            "mode": "published",
        },
    )
    assert response.status_code == 201, response.text
    assert await values(
        client,
        ["v3.scope_b", "v3.scope_window"],
        filters=["v3.scope_period.day = 30"],
        dimensions=["v3.scope_period.day"],
        rows=[
            (10, "US"),
            (15, "CA"),
            (20, "US"),
            (25, "CA"),
            (30, "US"),
            (35, "CA"),
            (40, "US"),
        ],
    ) == [(30, 30, 50)]


@pytest.mark.asyncio
async def test_raw_metric_scope_join_is_rejected_before_it_can_multiply_sums(
    client_with_build_v3,
):
    client = client_with_build_v3
    await create_model(client, a_expression="MAX_BY(amount, amount)")
    response = await client.get(
        "/sql/metrics/v3/",
        params={"metrics": ["v3.scope_a", "v3.scope_b"], "dialect": "spark"},
    )
    assert response.status_code == 422, response.text
    assert "retain raw grain" in response.text


@pytest.mark.asyncio
async def test_distinct_window_scope_join_rejects_uncollapsed_grain(
    client_with_build_v3,
):
    client = client_with_build_v3
    await create_model(client, a_expression="COUNT(DISTINCT amount)")
    response = await client.post(
        "/nodes/metric/",
        json={
            "name": "v3.scope_window",
            "description": "Previous country",
            "query": "SELECT LAG(v3.scope_b) OVER (ORDER BY v3.scope_country.country)",
            "mode": "published",
        },
    )
    assert response.status_code == 201, response.text
    response = await client.get(
        "/sql/metrics/v3/",
        params={
            "metrics": ["v3.scope_a", "v3.scope_window"],
            "dimensions": ["v3.scope_country.country"],
            "dialect": "spark",
        },
    )
    assert response.status_code == 422, response.text
    assert "SQL window metrics with cross-fact fanout" in response.text


@pytest.mark.asyncio
async def test_linked_dimension_default_is_private_to_its_metric(client_with_build_v3):
    client = client_with_build_v3
    await create_model(client, default_dimension="v3.scope_country.country")
    assert await values(client, ["v3.scope_a", "v3.scope_b", "v3.scope_c"]) == {
        "v3.scope_a": 10,
        "v3.scope_b": 30,
        "v3.scope_c": 40,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("aggregation", "expected"),
    [("MIN", 57), ("MAX", 62), ("AVG", 47 + 35 / 3), ("SUM", 82)],
)
async def test_coarse_window_merges_scoped_components(
    client_with_build_v3,
    aggregation,
    expected,
):
    client = client_with_build_v3
    await create_model(client, a_expression=f"{aggregation}(amount)")
    await create_period_dimension(client)
    response = await client.post(
        "/nodes/metric/",
        json={
            "name": "v3.scope_window",
            "description": "Previous week of a scoped formula",
            "query": "SELECT LAG(v3.scope_c) OVER (ORDER BY v3.scope_period.week)",
            "mode": "published",
        },
    )
    assert response.status_code == 201, response.text
    result = await values(
        client,
        ["v3.scope_b", "v3.scope_window"],
        dimensions=["v3.scope_period.day", "v3.scope_period.week"],
        rows=[(10, "US"), (10, "US"), (12, "CA"), (15, "US"), (20, "US"), (22, "CA")],
    )
    assert result[:3] == [(10, 0, 20, None), (12, 0, 12, None), (15, 0, 15, None)]
    assert result[3] == pytest.approx((20, 1, 20, expected))
    assert result[4] == pytest.approx((22, 1, 22, expected))


async def create_date_default_window(client, default_owner="base", day=30, suffix=""):
    base = f"v3.scope_date_base{suffix}"
    window = f"v3.scope_rolling{suffix}"
    formula = f"v3.scope_rolling_formula{suffix}"
    for name, query, owner in (
        (base, "SELECT SUM(amount) FROM v3.scope_sales", "base"),
        (
            window,
            f"SELECT SUM({base}) OVER (ORDER BY v3.scope_period.day "
            "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
            "window",
        ),
        (formula, f"SELECT {window} * 2", "formula"),
    ):
        response = await client.post(
            "/nodes/metric/",
            json={
                "name": name,
                "description": name,
                "query": query,
                "mode": "published",
                "required_filters": [
                    {
                        "dimension": "v3.scope_period.day",
                        "default": f"v3.scope_period.day = {day}",
                    },
                ]
                if owner == default_owner
                else [],
            },
        )
        assert response.status_code == 201, response.text
    return base, window, formula


@pytest.mark.parametrize("default_owner", ["base", "window", "formula"])
@pytest.mark.parametrize("derived", [False, True])
async def test_private_window_range_is_invariant_to_sibling_selection(
    client_with_build_v3,
    default_owner,
    derived,
):
    client = client_with_build_v3
    await create_model(client)
    await create_period_dimension(client)
    _, window, formula = await create_date_default_window(client, default_owner)
    metric = formula if default_owner == "formula" else window
    kwargs = {
        "dimensions": ["v3.scope_period.day"],
        "rows": [(10, "US"), (20, "US"), (30, "US")],
    }
    expected = 120 if default_owner == "formula" else 60
    assert await values(client, [metric], **kwargs) == [(30, expected)]
    if derived:
        response = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.scope_rolling_plus_sibling",
                "description": "Formula above a private window",
                "query": f"SELECT COALESCE({metric}, 0) + v3.scope_b + v3.scope_period.day",
                "mode": "published",
            },
        )
        assert response.status_code == 201, response.text
        assert await values(client, ["v3.scope_rolling_plus_sibling"], **kwargs) == [
            (10, 20),
            (20, 40),
            (30, expected + 60),
        ]
        assert await values(
            client,
            ["v3.scope_rolling_plus_sibling"],
            filters=[f"{metric} > 40"],
            **kwargs,
        ) == [(30, expected + 60)]
    else:
        for metrics in (["v3.scope_b", metric], [metric, "v3.scope_b"]):
            result = await values(client, metrics, **kwargs)
            position = metrics.index(metric) + 1
            assert [row[0] for row in result] == [10, 20, 30]
            assert [row[position] for row in result] == [None, None, expected]
            assert [row[3 - position] for row in result] == [10, 20, 30]


async def test_private_windows_keep_distinct_ranges_and_filter_completed_values(
    client_with_build_v3,
):
    client = client_with_build_v3
    await create_model(client)
    await create_period_dimension(client)
    _, first, _ = await create_date_default_window(client, day=20, suffix="_first")
    second_base, second, _ = await create_date_default_window(
        client,
        day=30,
        suffix="_second",
    )
    kwargs = {
        "dimensions": ["v3.scope_period.day"],
        "rows": [(10, "US"), (20, "US"), (30, "US")],
    }
    assert await values(client, [first, second], **kwargs) == [
        (20, 30, None),
        (30, None, 60),
    ]
    assert await values(
        client,
        [first, second],
        filters=[f"{second} > 40"],
        **kwargs,
    ) == [(30, None, 60)]
    assert await values(
        client,
        [first, second],
        filters=[f"{second_base} > 25"],
        **kwargs,
    ) == [(30, None, 60)]

    assert await values(client, [first, second, "v3.scope_b"], **kwargs) == [
        (10, None, None, 10),
        (20, 30, None, 20),
        (30, None, 60, 30),
    ]
    assert await values(
        client,
        [first, second, "v3.scope_b"],
        query_options={"orderby": "v3.scope_period.day DESC", "limit": 1},
        **kwargs,
    ) == [(30, None, 60, 30)]
    assert await values(
        client,
        [first, second],
        filters=[f"{second} > 40 OR v3.scope_country.country = 'CA'"],
        dimensions=["v3.scope_period.day", "v3.scope_country.country"],
        rows=kwargs["rows"],
    ) == [(30, "US", None, 60)]
    response = await client.get(
        "/sql/metrics/v3/",
        params={
            "metrics": [first, second],
            "dimensions": ["v3.scope_period.day"],
            "filters": [f"{second} > 40 OR v3.scope_sales.country = 'US'"],
            "dialect": "spark",
        },
    )
    assert response.status_code == 422, response.text
    assert "must reference output dimensions" in response.text


async def test_private_window_range_can_share_other_scoped_defaults(
    client_with_build_v3,
):
    client = client_with_build_v3
    await create_model(client)
    await create_period_dimension(client)
    response = await client.post(
        "/nodes/metric/",
        json={
            "name": "v3.scope_mixed_rolling",
            "description": "Rolling formula with both shared and private defaults",
            "query": "SELECT SUM(v3.scope_c) OVER (ORDER BY v3.scope_period.day "
            "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
            "required_filters": [
                {
                    "dimension": "v3.scope_period.day",
                    "default": "v3.scope_period.day = 30",
                },
            ],
            "mode": "published",
        },
    )
    assert response.status_code == 201, response.text
    kwargs = {
        "dimensions": ["v3.scope_period.day"],
        "rows": [(10, "US"), (20, "CA"), (30, "US")],
    }
    # At day 20 the US-only input is NULL, so scope_c is NULL as well.
    assert await values(client, ["v3.scope_mixed_rolling"], **kwargs) == [(30, 80)]
    assert await values(client, ["v3.scope_b", "v3.scope_mixed_rolling"], **kwargs) == [
        (10, 10, None),
        (20, 20, None),
        (30, 30, 80),
    ]


async def test_boolean_predicate_filters_completed_private_window(client_with_build_v3):
    client = client_with_build_v3
    await create_model(client)
    await create_period_dimension(client)
    _, window, _ = await create_date_default_window(client)
    metric = "v3.scope_rolling_is_large"
    response = await client.post(
        "/nodes/metric/",
        json={
            "name": metric,
            "description": "Boolean window result",
            "query": f"SELECT {window} > 40",
            "mode": "published",
        },
    )
    assert response.status_code == 201, response.text
    assert await values(
        client,
        [metric, "v3.scope_b"],
        filters=[metric],
        dimensions=["v3.scope_period.day"],
        rows=[(10, "US"), (20, "US"), (30, "US")],
    ) == [(30, True, 30)]
