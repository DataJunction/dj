"""Scratch repro: does a sub-unit slice shrink the observation window?"""

import pytest

from . import get_first_grain_group


async def post(client, path, body):
    resp = await client.post(path, json=body)
    assert resp.status_code in (200, 201), resp.json()


@pytest.mark.asyncio
async def test_repro(client_with_build_v3):
    c = client_with_build_v3
    await post(
        c,
        "/nodes/source/",
        {
            "name": "v3.src_alloc",
            "description": "alloc",
            "columns": [
                {"name": "account_id", "type": "int"},
                {"name": "observation_day", "type": "int"},
                {"name": "country", "type": "string"},
            ],
            "mode": "published",
            "catalog": "default",
            "schema_": "v3",
            "table": "alloc",
        },
    )
    await post(
        c,
        "/nodes/dimension/",
        {
            "name": "v3.alloc_day",
            "description": "allocation exploded per day",
            "query": "SELECT account_id, observation_day, country FROM v3.src_alloc",
            "mode": "published",
            "primary_key": ["account_id", "observation_day"],
        },
    )
    await post(
        c,
        "/nodes/source/",
        {
            "name": "v3.src_dev",
            "description": "device",
            "columns": [
                {"name": "device_id", "type": "int"},
                {"name": "device_category", "type": "string"},
            ],
            "mode": "published",
            "catalog": "default",
            "schema_": "v3",
            "table": "dev",
        },
    )
    await post(
        c,
        "/nodes/dimension/",
        {
            "name": "v3.device",
            "description": "device",
            "query": "SELECT device_id, device_category FROM v3.src_dev",
            "mode": "published",
            "primary_key": ["device_id"],
        },
    )
    await post(
        c,
        "/nodes/source/",
        {
            "name": "v3.src_plays",
            "description": "plays",
            "columns": [
                {"name": "account_id", "type": "int"},
                {"name": "device_id", "type": "int"},
                {"name": "days_since_alloc", "type": "int"},
                {"name": "hours", "type": "double"},
            ],
            "mode": "published",
            "catalog": "default",
            "schema_": "v3",
            "table": "plays",
        },
    )
    await post(
        c,
        "/nodes/v3.src_plays/link",
        {
            "dimension_node": "v3.device",
            "join_type": "left",
            "join_on": "v3.src_plays.device_id = v3.device.device_id",
        },
    )
    await post(
        c,
        "/nodes/v3.src_plays/link",
        {
            "dimension_node": "v3.alloc_day",
            "join_type": "right",
            "join_cardinality": "one_to_many",
            "join_on": (
                "v3.src_plays.account_id = v3.alloc_day.account_id "
                "AND v3.src_plays.days_since_alloc = v3.alloc_day.observation_day"
            ),
        },
    )
    await post(
        c,
        "/nodes/metric/",
        {
            "name": "v3.days_alloc_side",
            "mode": "published",
            "query": (
                "SELECT 28.0 * COUNT(DISTINCT days_since_alloc) "
                "/ MAX(v3.alloc_day.observation_day) FROM v3.src_plays"
            ),
        },
    )
    await post(
        c,
        "/nodes/metric/",
        {
            "name": "v3.days_fact_side",
            "mode": "published",
            "query": (
                "SELECT 28.0 * COUNT(DISTINCT days_since_alloc) "
                "/ (MAX(days_since_alloc) + 1) FROM v3.src_plays"
            ),
        },
    )
    for metric in ("v3.days_alloc_side", "v3.days_fact_side"):
        for filters in (["v3.device.device_category = 'TV'"], ["v3.alloc_day.country = 'US'"]):
            r = await c.get(
                "/sql/measures/v3/",
                params={
                    "metrics": [metric],
                    "dimensions": ["v3.alloc_day.account_id"],
                    "filters": filters,
                },
            )
            assert r.status_code == 200, r.json()
            print(f"\n=== {metric} | {filters}\n{get_first_grain_group(r.json())['sql']}")
