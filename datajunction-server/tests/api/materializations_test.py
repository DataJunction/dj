"""Tests for /materialization api"""

import json
import os
from collections.abc import Callable
from pathlib import Path
from unittest import mock

import pytest
import pytest_asyncio
from httpx import AsyncClient
from sqlalchemy import event

from datajunction_server.models.cube_materialization import (
    Aggregability,
    AggregationRule,
    MetricComponent,
    NodeNameVersion,
)
from datajunction_server.models.partition import Granularity, PartitionBackfill
from datajunction_server.database.user import PrincipalKind
from datajunction_server.models.cube_materialization import PrincipalRef
from datajunction_server.service_clients import QueryServiceClient
from datajunction_server.sql.parsing.backends.antlr4 import parse

TEST_DIR = os.path.dirname(os.path.abspath(__file__))


@pytest.fixture
def load_expected_file():
    """
    Loads expected fixture file
    """

    def _load(filename: str):
        expected_path = TEST_DIR / Path("files/materializations_test")
        with open(expected_path / filename, encoding="utf-8") as fe:
            if filename.endswith(".json"):
                return json.loads(fe.read().strip())
            return fe.read().strip()

    return _load


@pytest_asyncio.fixture
async def client_with_repairs_cube(
    module__client_with_roads: AsyncClient,
):
    """
    Adds a repairs cube to the test client
    """

    async def _client_with_repairs_cube(cube_name: str = "default.repairs_cube"):
        response = await module__client_with_roads.post(
            "/nodes/default.repair_orders_fact/columns/order_date/attributes/",
            json=[{"name": "dimension"}],
        )
        assert response.status_code in (200, 201)
        response = await module__client_with_roads.post(
            "/nodes/cube/",
            json={
                "metrics": [
                    "default.num_repair_orders",
                    "default.total_repair_cost",
                ],
                "dimensions": [
                    "default.repair_orders_fact.order_date",
                    "default.hard_hat.state",
                    "default.dispatcher.company_name",
                    "default.municipality_dim.local_region",
                ],
                "filters": ["default.hard_hat.state='AZ'"],
                "description": "Cube of various metrics related to repairs",
                "mode": "published",
                "name": f"{cube_name}",
            },
        )
        assert response.status_code == 201
        assert response.json()["version"] == "v1.0"
        return module__client_with_roads

    return _client_with_repairs_cube


@pytest.fixture
def set_temporal_column():
    """
    Sets the given column as a temporal partition on the specified node.
    """

    async def _set_temporal_column(client: AsyncClient, node_name: str, column: str):
        response = await client.post(
            f"/nodes/{node_name}/columns/{column}/partition",
            json={
                "type_": "temporal",
                "granularity": "day",
                "format": "yyyyMMdd",
            },
        )
        assert response.status_code in (200, 201)

    return _set_temporal_column


@pytest.fixture
def set_categorical_partition():
    """
    Sets the given column as a categorical partition on the specified node.
    """

    async def _set_categorical_partition(
        client: AsyncClient,
        node_name: str,
        column: str,
    ):
        response = await client.post(
            f"/nodes/{node_name}/columns/{column}/partition",
            json={
                "type_": "categorical",
            },
        )
        assert response.status_code in (200, 201)

    return _set_categorical_partition


@pytest.mark.asyncio
async def test_materialization_info(module__client: AsyncClient) -> None:
    """
    Test ``GET /materialization/info``.
    """
    response = await module__client.get("/materialization/info")
    data = response.json()

    assert response.status_code == 200
    assert data == {
        "job_types": [
            {
                "allowed_node_types": ["transform", "dimension", "cube"],
                "description": "Spark SQL materialization job",
                "job_class": "SparkSqlMaterializationJob",
                "label": "Spark SQL",
                "name": "spark_sql",
            },
            {
                "allowed_node_types": ["cube"],
                "description": "Used to materialize a cube's measures to Druid for "
                "low-latency access to a set of metrics and "
                "dimensions. While the logical cube definition "
                "is at the level of metrics and dimensions, this "
                "materialized Druid cube will contain "
                "measures and dimensions, with rollup "
                "configured on the measures where appropriate.",
                "job_class": "DruidMeasuresCubeMaterializationJob",
                "label": "Druid Measures Cube (Pre-Agg Cube)",
                "name": "druid_measures_cube",
            },
            {
                "allowed_node_types": ["cube"],
                "description": "Used to materialize a cube of metrics and "
                "dimensions to Druid for low-latency access. "
                "The materialized cube is at the metric level, "
                "meaning that all metrics will be aggregated to "
                "the level of the cube's dimensions.",
                "job_class": "DruidMetricsCubeMaterializationJob",
                "label": "Druid Metrics Cube (Post-Agg Cube)",
                "name": "druid_metrics_cube",
            },
            {
                "allowed_node_types": [
                    "cube",
                ],
                "description": "Used to materialize a cube of metrics and dimensions to Druid for "
                "low-latency access.Will replace the other cube materialization "
                "types.",
                "job_class": "DruidCubeMaterializationJob",
                "label": "Druid Cube",
                "name": "druid_cube",
            },
        ],
        "strategies": [
            {"label": "Full", "name": "full"},
            {"label": "Snapshot", "name": "snapshot"},
            {"label": "Snapshot Partition", "name": "snapshot_partition"},
            {"label": "Incremental Time", "name": "incremental_time"},
            {"label": "View", "name": "view"},
            {"label": "External", "name": "external"},
        ],
    }


@pytest.mark.asyncio
async def test_crud_materialization(module__client_with_basic: AsyncClient):
    """
    Verifies the CRUD endpoints for adding/updating/deleting materialization and backfill
    """
    client_with_query_service = module__client_with_basic
    # Create the engine and check the existing transform node
    await client_with_query_service.post(
        "/engines/",
        json={
            "name": "spark",
            "version": "2.4.4",
            "dialect": "spark",
        },
    )
    response = await client_with_query_service.get(
        "/nodes/basic.transform.country_agg/",
    )
    old_node_data = response.json()
    assert old_node_data["version"] == "v1.0"
    assert old_node_data["materializations"] == []

    # Setting the materialization config should succeed
    response = await client_with_query_service.post(
        "/nodes/basic.transform.country_agg/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "full",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    data = response.json()
    assert (
        data["message"] == "Successfully updated materialization config named "
        "`spark_sql__full` for node `basic.transform.country_agg`"
    )

    # Check history of the node with materialization
    response = await client_with_query_service.get(
        "/history?node=basic.transform.country_agg",
    )
    history = response.json()
    assert [
        (activity["activity_type"], activity["entity_type"]) for activity in history
    ] == [("create", "materialization"), ("create", "node")]

    # Setting it again should inform that it already exists
    response = await client_with_query_service.post(
        "/nodes/basic.transform.country_agg/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "full",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    assert response.json() == {
        "info": {
            "output_tables": ["common.a", "common.b"],
            "urls": ["http://fake.url/job"],
            "workflow_names": [],
        },
        "message": "The same materialization config with name "
        "`spark_sql__full` already exists for node "
        "`basic.transform.country_agg` so no update was performed.",
    }

    # Deactivating it should work
    response = await client_with_query_service.delete(
        "/nodes/basic.transform.country_agg/materializations/"
        "?materialization_name=spark_sql__full",
    )
    assert response.json() == {
        "message": "Materialization named `spark_sql__full` on node "
        "`basic.transform.country_agg` version `v1.0` has been successfully deactivated",
    }

    # Setting it again should inform that it already exists but was reactivated
    response = await client_with_query_service.post(
        "/nodes/basic.transform.country_agg/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "full",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    assert response.json()["message"] == (
        "The same materialization config with name `spark_sql__full` already "
        "exists for node `basic.transform.country_agg` but was deactivated. It has "
        "now been restored."
    )
    response = await client_with_query_service.get(
        "/history?node=basic.transform.country_agg",
    )
    assert [
        (
            activity["activity_type"],
            activity["entity_type"],
            activity["entity_name"],
        )
        for activity in response.json()
    ] == [
        ("restore", "materialization", "spark_sql__full"),
        ("delete", "materialization", "spark_sql__full"),
        ("create", "materialization", "spark_sql__full"),
        ("create", "node", "basic.transform.country_agg"),
    ]


@pytest.mark.asyncio
async def test_druid_measures_cube_full(
    client_with_repairs_cube: AsyncClient,
    module__query_service_client: QueryServiceClient,
    load_expected_file,
    set_temporal_column,
):
    """
    Verifying this materialization setup:
    - Job Type: druid_measures_cube
    - Strategy: full
    Cases to check:
    - [success] When there is a column on the cube with the partition label
    - [failure] When there are no columns on the cube with type `timestamp` and no partition labels
    - [failure] If nothing has changed, will not update the existing materialization
    """
    client_with_repairs_cube = await client_with_repairs_cube()  # type: ignore
    # [success] When there is a column on the cube with a temporal partition label:
    await set_temporal_column(
        client_with_repairs_cube,
        "default.repairs_cube",
        "default.repair_orders_fact.order_date",
    )
    response = await client_with_repairs_cube.post(
        "/nodes/default.repairs_cube/materialization/",
        json={
            "job": "druid_measures_cube",
            "strategy": "full",
            "config": {
                "spark": {},
            },
            "schedule": "",
        },
    )
    assert (
        response.json()["message"]
        == "Successfully updated materialization config named "
        "`druid_measures_cube__full__default.repair_orders_fact.order_date` "
        "for node `default.repairs_cube`"
    )
    # args, _ = module__query_service_client.materialize.call_args_list[0]  # type: ignore
    checked = False
    for args, _ in module__query_service_client.materialize.call_args_list:  # type: ignore
        if args[0].node_name == "default.repairs_cube":
            assert str(parse(args[0].query)) == str(
                parse(load_expected_file("druid_measures_cube.full.query.sql")),
            )
            assert args[0].druid_spec == load_expected_file(
                "druid_measures_cube.full.druid_spec.json",
            )
            checked = True
            break
    assert checked

    # Reset by deleting the materialization
    response = await client_with_repairs_cube.delete(
        "/nodes/default.repairs_cube/materializations/",
        params={
            "materialization_name": "druid_measures_cube__full",
        },
    )
    assert response.status_code == 404

    # [failure] When there are no columns on the cube with type `timestamp` and no partition labels
    response = await client_with_repairs_cube.post(
        "/nodes/cube/",
        json={
            "metrics": [
                "default.num_repair_orders",
                "default.total_repair_cost",
            ],
            "dimensions": [
                "default.hard_hat.state",
                "default.dispatcher.company_name",
                "default.municipality_dim.local_region",
            ],
            "filters": ["default.hard_hat.state='AZ'"],
            "description": "Cube of various metrics related to repairs",
            "mode": "published",
            "name": "default.bad_repairs_cube",
        },
    )
    assert response.status_code in (200, 201)
    response = await client_with_repairs_cube.post(
        "/nodes/default.bad_repairs_cube/materialization/",
        json={
            "job": "druid_measures_cube",
            "strategy": "full",
            "config": {
                "spark": {},
            },
            "schedule": "",
        },
    )
    assert response.json()["message"] == (
        "The cube materialization cannot be configured if there is no "
        "temporal partition specified on the cube. Please make sure at "
        "least one cube element has a temporal partition defined"
    )

    # [failure] If nothing has changed, will not update the existing materialization
    response = await client_with_repairs_cube.post(
        "/nodes/default.repairs_cube/materialization/",
        json={
            "job": "druid_measures_cube",
            "strategy": "full",
            "config": {
                "druid": {"a": "b"},
                "spark": {},
            },
            "schedule": "",
        },
    )
    assert response.json()["message"] == (
        "The same materialization config with name "
        "`druid_measures_cube__full__default.repair_orders_fact.order_date` already "
        "exists for node `default.repairs_cube` so no update was performed."
    )


@pytest.mark.asyncio
async def test_druid_measures_cube_incremental(
    client_with_repairs_cube: AsyncClient,
    module__query_service_client: QueryServiceClient,
    load_expected_file,
    set_temporal_column,
    set_categorical_partition,
):
    """
    Verifying this materialization setup:
    - Job Type: druid_measures_cube
    - Strategy: incremental_time
    Cases to check:
    - [failure] If there is no time partition column configured, fail. This is because without the
                time partition we don't know the granularity for incremental materialization.
    - [success] When there is a column on the cube with the partition label
    - [success] When the underlying measures node contains DJ_LOGICAL_TIMESTAMP
    """
    cube_name = "default.repairs_cube__incremental"
    client_with_repairs_cube = await client_with_repairs_cube(cube_name=cube_name)  # type: ignore
    # [failure] If there is no time partition column configured
    response = await client_with_repairs_cube.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_measures_cube",
            "strategy": "incremental_time",
            "config": {},
            "schedule": "@daily",
        },
    )
    assert response.json()["message"] == (
        "Cannot create materialization with strategy `incremental_time` "
        "without specifying a time partition column!"
    )

    # [success] When there is a column on the cube with the partition label, should succeed.
    await set_temporal_column(
        client_with_repairs_cube,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    response = await client_with_repairs_cube.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_measures_cube",
            "strategy": "incremental_time",
            "config": {},
            "schedule": "@daily",
        },
    )
    assert response.status_code in (200, 201)
    assert response.json()["message"] == (
        "Successfully updated materialization config named "
        "`druid_measures_cube__incremental_time__default.repair_orders_fact.order_date` "
        f"for node `{cube_name}`"
    )
    args, _ = module__query_service_client.materialize.call_args_list[-1]  # type: ignore
    assert str(
        parse(
            args[0].query.replace("${dj_logical_timestamp}", "DJ_LOGICAL_TIMESTAMP()"),
        ),
    ) == str(
        parse(
            load_expected_file("druid_measures_cube.incremental.query.sql").replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            ),
        ),
    )
    assert args[0].druid_spec == load_expected_file(
        "druid_measures_cube.incremental.druid_spec.json",
    )

    # [success] When the node itself contains DJ_LOGICAL_TIMESTAMP
    response = await client_with_repairs_cube.patch(
        "/nodes/default.repair_orders_fact",
        json={
            "query": """SELECT
  repair_orders.repair_order_id,
  repair_orders.municipality_id,
  repair_orders.hard_hat_id,
  repair_orders.dispatcher_id,
  repair_orders.order_date,
  repair_orders.dispatched_date,
  repair_orders.required_date,
  repair_order_details.discount,
  repair_order_details.price,
  repair_order_details.quantity,
  repair_order_details.repair_type_id,
  repair_order_details.price * repair_order_details.quantity AS total_repair_cost,
  repair_orders.dispatched_date - repair_orders.order_date AS time_to_dispatch,
  repair_orders.dispatched_date - repair_orders.required_date AS dispatch_delay
FROM
  default.repair_orders repair_orders
JOIN
  default.repair_order_details repair_order_details
ON repair_orders.repair_order_id = repair_order_details.repair_order_id
WHERE repair_orders.order_date = DJ_LOGICAL_TIMESTAMP()""",
        },
    )
    assert response.status_code in (200, 201)
    response = await client_with_repairs_cube.get("/nodes/default.repair_orders_fact")

    # Delete previous
    response = await client_with_repairs_cube.delete(
        f"/nodes/{cube_name}/materializations/",
        params={
            "materialization_name": "druid_measures_cube__incremental_time__default."
            "repair_orders_fact.order_date",
        },
    )
    assert response.status_code in (200, 201)
    response = await client_with_repairs_cube.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_measures_cube",
            "strategy": "incremental_time",
            "config": {},
            "schedule": "@daily",
        },
    )
    assert response.status_code in (200, 201)
    args, _ = module__query_service_client.materialize.call_args_list[-1]  # type: ignore
    assert str(
        parse(
            args[0].query.replace("${dj_logical_timestamp}", "DJ_LOGICAL_TIMESTAMP()"),
        ),
    ) == str(
        parse(
            load_expected_file(
                "druid_measures_cube.incremental.patched.query.sql",
            ).replace("${dj_logical_timestamp}", "DJ_LOGICAL_TIMESTAMP()"),
        ),
    )
    assert args[0].druid_spec == load_expected_file(
        "druid_measures_cube.incremental.druid_spec.json",
    )

    # [success] When there is a column on the cube with the partition label, should succeed.
    await set_temporal_column(
        client_with_repairs_cube,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    await set_categorical_partition(
        client_with_repairs_cube,
        cube_name,
        "default.dispatcher.company_name",
    )
    response = await client_with_repairs_cube.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_measures_cube",
            "strategy": "incremental_time",
            "config": {},
            "schedule": "@daily",
        },
    )
    assert response.status_code in (200, 201)
    assert response.json()["message"] == (
        "Successfully updated materialization config named "
        "`druid_measures_cube__incremental_time__default.repair_"
        "orders_fact.order_date__default.dispatcher.company_name` "
        f"for node `{cube_name}`"
    )
    args, _ = module__query_service_client.materialize.call_args_list[-1]  # type: ignore
    assert str(
        parse(
            args[0]
            .query.replace("${dj_logical_timestamp}", "DJ_LOGICAL_TIMESTAMP()")
            .replace("${default_DOT_dispatcher_DOT_company_name}", "DJ_COMPANY_NAME()"),
        ),
    ) == str(
        parse(
            load_expected_file("druid_measures_cube.incremental.categorical.query.sql")
            .replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            )
            .replace("${default_DOT_dispatcher_DOT_company_name}", "DJ_COMPANY_NAME()"),
        ),
    )
    assert args[0].druid_spec == load_expected_file(
        "druid_measures_cube.incremental.druid_spec.json",
    )

    # Restore repair_orders_fact to its original SQL so later tests are not affected
    restore_response = await client_with_repairs_cube.patch(
        "/nodes/default.repair_orders_fact",
        json={
            "query": """SELECT
  repair_orders.repair_order_id,
  repair_orders.municipality_id,
  repair_orders.hard_hat_id,
  repair_orders.dispatcher_id,
  repair_orders.order_date,
  repair_orders.dispatched_date,
  repair_orders.required_date,
  repair_order_details.discount,
  repair_order_details.price,
  repair_order_details.quantity,
  repair_order_details.repair_type_id,
  repair_order_details.price * repair_order_details.quantity AS total_repair_cost,
  repair_orders.dispatched_date - repair_orders.order_date AS time_to_dispatch,
  repair_orders.dispatched_date - repair_orders.required_date AS dispatch_delay
FROM
  default.repair_orders repair_orders
JOIN
  default.repair_order_details repair_order_details
ON repair_orders.repair_order_id = repair_order_details.repair_order_id""",
        },
    )
    assert restore_response.status_code in (200, 201)


@pytest.mark.asyncio
@pytest.mark.skip(reason="The test is unstable depending on run order")
async def test_druid_metrics_cube_incremental(
    client_with_repairs_cube: AsyncClient,
    module__query_service_client: QueryServiceClient,
    load_expected_file,
    set_temporal_column,
    set_categorical_partition,
):
    """
    Verifying this materialization setup:
    - Job Type: druid_metrics_cube
    - Strategy: incremental_time
    Cases to check:
    - [failure] If there is no time partition column configured, fail. This is because without the
                time partition we don't know the granularity for incremental materialization.
    - [success] When there is a column on the cube with the partition label
    - [success] When the underlying measures node contains DJ_LOGICAL_TIMESTAMP
    """
    cube_name = "default.repairs_cube__metrics_incremental"
    client_with_repairs_cube = await client_with_repairs_cube(cube_name=cube_name)  # type: ignore

    # [failure] If there is no time partition column configured
    response = await client_with_repairs_cube.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_metrics_cube",
            "strategy": "incremental_time",
            "config": {},
            "schedule": "@daily",
        },
    )
    assert response.json()["message"] == (
        "Cannot create materialization with strategy `incremental_time` "
        "without specifying a time partition column!"
    )

    # [success] When there is a temporal partition column on the cube, should succeed.
    await set_temporal_column(
        client_with_repairs_cube,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    response = await client_with_repairs_cube.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_metrics_cube",
            "strategy": "incremental_time",
            "config": {},
            "schedule": "@daily",
        },
    )
    assert response.status_code in (200, 201)
    assert response.json()["message"] == (
        "Successfully updated materialization config named "
        "`druid_metrics_cube__incremental_time__default.repair_orders_fact.order_date` "
        f"for node `{cube_name}`"
    )
    args, _ = module__query_service_client.materialize.call_args_list[-1]  # type: ignore
    assert str(
        parse(
            args[0].query.replace("${dj_logical_timestamp}", "DJ_LOGICAL_TIMESTAMP()"),
        ),
    ) == str(
        parse(
            load_expected_file("druid_metrics_cube.incremental.query.sql").replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            ),
        ),
    )
    assert args[0].druid_spec == load_expected_file(
        "druid_metrics_cube.incremental.druid_spec.json",
    )

    # [success] When there is both a temporal and categorical partition column on the cube
    await set_temporal_column(
        client_with_repairs_cube,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    await set_categorical_partition(
        client_with_repairs_cube,
        cube_name,
        "default.hard_hat.state",
    )
    response = await client_with_repairs_cube.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_metrics_cube",
            "strategy": "incremental_time",
            "config": {},
            "schedule": "@daily",
        },
    )
    assert response.status_code in (200, 201)
    assert response.json()["message"] == (
        "Successfully updated materialization config named "
        "`druid_metrics_cube__incremental_time__default.repair_"
        "orders_fact.order_date__default.hard_hat.state` "
        f"for node `{cube_name}`"
    )
    args, _ = module__query_service_client.materialize.call_args_list[-1]  # type: ignore
    assert str(
        parse(
            args[0]
            .query.replace("${dj_logical_timestamp}", "DJ_LOGICAL_TIMESTAMP()")
            .replace("${default_DOT_hard_hat_DOT_state}", "DJ_STATE()"),
        ),
    ) == str(
        parse(
            load_expected_file("druid_metrics_cube.incremental.categorical.query.sql")
            .replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            )
            .replace("${default_DOT_hard_hat_DOT_state}", "DJ_STATE()"),
        ),
    )
    assert args[0].druid_spec == load_expected_file(
        "druid_metrics_cube.incremental.druid_spec.json",
    )


@pytest.mark.asyncio
async def test_druid_cube_incremental(
    client_with_repairs_cube: AsyncClient,
    module__query_service_client: QueryServiceClient,
    set_temporal_column,
):
    """
    Verifying this materialization setup:
    - Job Type: druid_cube
    - Strategy: incremental_time
    """
    cube_name = "default.repairs_cube__default_incremental"
    client_with_repairs_cube = await client_with_repairs_cube(cube_name=cube_name)  # type: ignore
    # [failure] If there is no time partition column configured
    response = await client_with_repairs_cube.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_cube",
            "strategy": "incremental_time",
            "schedule": "@daily",
            "lookback_window": "1 DAY",
        },
    )
    assert response.json()["message"] == (
        "Cannot create materialization with strategy `incremental_time` "
        "without specifying a time partition column!"
    )

    # [success] When there is a column on the cube with the partition label, should succeed.
    await set_temporal_column(
        client_with_repairs_cube,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    response = await client_with_repairs_cube.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_cube",
            "strategy": "incremental_time",
            "schedule": "@daily",
            "lookback_window": "7 DAY",
        },
    )
    assert response.status_code in (200, 201)
    assert response.json()["message"] == (
        "Successfully updated materialization config named `druid_cube__incremental_time__default"
        ".repair_orders_fact.order_date` for node `default.repairs_cube__default_incremental`"
    )
    _, kwargs = module__query_service_client.materialize_cube.call_args_list[0]  # type: ignore
    mat = kwargs["materialization_input"]
    assert (
        mat.name
        == "druid_cube__incremental_time__default.repair_orders_fact.order_date"
    )
    assert mat.job == "DruidCubeMaterializationJob"
    assert mat.lookback_window == "7 DAY"
    # Retention was not authored, so the default has to reach the query service: a
    # Druid datasource with no rule of its own inherits a cluster default unrelated
    # to the span of data the cube holds.
    assert mat.retention == "400 DAYS"
    assert mat.cube == NodeNameVersion(
        name="default.repairs_cube__default_incremental",
        version="v1.0",
        display_name="Repairs Cube  Default Incremental",
    )
    assert mat.dimensions == [
        "default.repair_orders_fact.order_date",
        "default.hard_hat.state",
        "default.dispatcher.company_name",
        "default.municipality_dim.local_region",
    ]
    assert len(mat.metrics) == 2

    metric1 = mat.metrics[0]
    assert metric1.metric.name == "default.num_repair_orders"
    assert metric1.metric.display_name == "Num Repair Orders"
    assert len(metric1.required_measures) == 1
    assert metric1.required_measures[0].node.name == "default.repair_orders_fact"
    assert metric1.required_measures[0].node.display_name == "Repair Orders Fact"
    assert metric1.required_measures[0].measure_name == "repair_order_id_count_bd241964"
    assert "SUM(repair_order_id_count_bd241964)" in metric1.derived_expression
    assert metric1.metric_expression == "SUM(repair_order_id_count_bd241964)"

    metric2 = mat.metrics[1]
    assert metric2.metric.name == "default.total_repair_cost"
    assert metric2.metric.display_name == "Total Repair Cost"
    assert len(metric2.required_measures) == 1
    assert metric2.required_measures[0].node.name == "default.repair_orders_fact"
    assert metric2.required_measures[0].node.display_name == "Repair Orders Fact"
    assert metric2.required_measures[0].measure_name == "total_repair_cost_sum_67874507"
    assert "SUM(total_repair_cost_sum_67874507)" in metric2.derived_expression
    assert metric2.metric_expression == "SUM(total_repair_cost_sum_67874507)"
    actual_node = mat.measures_materializations[0].node
    assert actual_node.name == "default.repair_orders_fact"
    assert actual_node.display_name == "Repair Orders Fact"
    # v3 uses the short SQL alias for each column (semantic_entity carries the
    # full dotted name). Grain is sorted alphabetically by alias.
    expected_dim_grain = [
        "company_name",
        "local_region",
        "order_date",
        "state",
    ]
    # dimensions follows the original cube column order (not alphabetical)
    expected_dimensions_in_order = [
        "order_date",
        "state",
        "company_name",
        "local_region",
    ]
    assert mat.measures_materializations[0].grain == expected_dim_grain
    assert mat.measures_materializations[0].dimensions == expected_dimensions_in_order
    expected_components = [
        MetricComponent(
            name="repair_order_id_count_bd241964",
            expression="repair_order_id",
            aggregation="COUNT",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL, level=None),
        ),
        MetricComponent(
            name="total_repair_cost_sum_67874507",
            expression="total_repair_cost",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL, level=None),
        ),
    ]
    assert sorted(
        mat.measures_materializations[0].measures,
        key=lambda m: m.name,
    ) == sorted(expected_components, key=lambda m: m.name)
    # v3 emits ``metric_node:component_name`` as the semantic identifier for
    # measure columns; the v2 path stitched ``parent_fact.component_name``
    # instead. Both are usable downstream — assert structurally.
    columns_by_name = {c.name: c for c in mat.measures_materializations[0].columns}
    assert set(columns_by_name) == {
        "order_date",
        "state",
        "company_name",
        "local_region",
        "repair_order_id_count_bd241964",
        "total_repair_cost_sum_67874507",
    }
    assert (
        columns_by_name["order_date"].semantic_entity
        == "default.repair_orders_fact.order_date"
    )
    assert columns_by_name["order_date"].semantic_type == "dimension"
    assert columns_by_name["repair_order_id_count_bd241964"].semantic_type == "measure"
    assert mat.measures_materializations[0].timestamp_column == "order_date"
    assert mat.measures_materializations[0].timestamp_format == "yyyyMMdd"
    assert mat.measures_materializations[0].granularity == Granularity.DAY
    assert mat.measures_materializations[0].spark_conf is None
    # Order varies (set traversal); compare as a set.
    assert set(mat.measures_materializations[0].upstream_tables) == {
        "default.roads.repair_orders",
        "default.roads.repair_order_details",
        "default.roads.hard_hats",
        "default.roads.dispatchers",
        "default.roads.municipality",
        "default.roads.municipality_municipality_type",
        "default.roads.municipality_type",
    }
    assert mat.measures_materializations[0].output_table_name.startswith(
        "default_repair_orders_fact",
    )
    # Check combiner node - should be the cube, not the underlying parent node
    combiner_node = mat.combiners[0].node
    assert combiner_node.name == cube_name
    assert combiner_node.version == "v1.0"
    assert combiner_node.display_name == "Repairs Cube  Default Incremental"
    assert mat.combiners[0].query is None
    combiner_cols_by_name = {c.name: c for c in mat.combiners[0].columns}
    assert set(combiner_cols_by_name) == set(columns_by_name)
    assert mat.combiners[0].grain == expected_dim_grain
    assert mat.combiners[0].dimensions == expected_dimensions_in_order
    assert sorted(mat.combiners[0].measures, key=lambda m: m.name) == sorted(
        expected_components,
        key=lambda m: m.name,
    )
    assert mat.combiners[0].timestamp_column == "order_date"
    assert mat.combiners[0].timestamp_format == "yyyyMMdd"
    assert mat.combiners[0].granularity == Granularity.DAY
    assert mat.combiners[0].upstream_tables[0].startswith("default_repair_orders_fact")


@pytest.mark.asyncio
async def test_druid_cube_full(
    client_with_repairs_cube: AsyncClient,
    module__query_service_client: QueryServiceClient,
    set_temporal_column,
):
    """
    Verifying this materialization setup:
    - Job Type: druid_cube
    - Strategy: full
    Cases to check:
    - [success] FULL strategy should NOT include temporal partition filters in the SQL
    """
    cube_name = "default.repairs_cube__default_full"
    client_with_repairs_cube = await client_with_repairs_cube(cube_name=cube_name)  # type: ignore
    await set_temporal_column(
        client_with_repairs_cube,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    response = await client_with_repairs_cube.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_cube",
            "strategy": "full",
            "schedule": "@daily",
        },
    )
    assert response.status_code in (200, 201), response.json()
    assert "Successfully updated materialization config" in response.json()["message"]

    _, kwargs = module__query_service_client.materialize_cube.call_args_list[-1]  # type: ignore
    mat = kwargs["materialization_input"]
    assert mat.job == "DruidCubeMaterializationJob"
    # `lookback_window` is dropped for FULL, but retention is not -- a full rebuild
    # is exactly the case that loads the widest span of history.
    assert (mat.lookback_window, mat.retention) == (None, "400 DAYS")
    measures_query = mat.measures_materializations[0].query
    assert "DJ_LOGICAL_TIMESTAMP" not in measures_query
    assert "dj_logical_timestamp" not in measures_query.lower()


@pytest.mark.asyncio
async def test_spark_sql_full(
    module__client_with_roads: AsyncClient,
    module__query_service_client: QueryServiceClient,
    load_expected_file,
):
    """
    Verifying this materialization setup:
    - Job Type: SPARK_SQL
    - Strategy: FULL
    Cases to check:
    - [failure] If the node SQL uses DJ_LOGICAL_TIMESTAMP(), the FULL strategy is not allowed
    - [success] A transform/dimension with no partitions should work
    - [success] A transform/dimension with partitions but no DJ_LOGICAL_TIMESTAMP() should work
                This just means that the output table will be partitioned by the partition cols
    """
    # [success] A transform/dimension with no partitions should work
    response = await module__client_with_roads.post(
        "/nodes/default.hard_hat/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "full",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    data = response.json()
    assert (
        data["message"]
        == "Successfully updated materialization config named `spark_sql__full` for node "
        "`default.hard_hat`"
    )

    # Reading the node should yield the materialization config
    response = await module__client_with_roads.get("/nodes/default.hard_hat/")
    data = response.json()
    assert data["version"] == "v1.1"
    materialization_query = data["materializations"][0]["config"]["query"]
    assert str(parse(materialization_query)) == str(
        parse(load_expected_file("spark_sql.full.query.sql")),
    )
    del data["materializations"][0]["config"]["query"]
    expected_config = load_expected_file("spark_sql.full.config.json")
    expected_config[0]["node_revision_id"] = mock.ANY
    assert data["materializations"] == expected_config

    # Set both temporal and categorical partitions on node
    response = await module__client_with_roads.post(
        "/nodes/default.hard_hat/columns/birth_date/partition",
        json={
            "type_": "temporal",
            "granularity": "day",
            "format": "yyyyMMdd",
        },
    )
    assert response.status_code in (200, 201)

    response = await module__client_with_roads.post(
        "/nodes/default.hard_hat/columns/country/partition",
        json={
            "type_": "categorical",
        },
    )
    assert response.status_code in (200, 201)

    # Setting the materialization config should succeed and it should reschedule
    # the materialization with the temporal partition
    response = await module__client_with_roads.post(
        "/nodes/default.hard_hat/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "full",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    data = response.json()
    assert (
        data["message"] == "Successfully updated materialization config named "
        "`spark_sql__full__birth_date__country` for node `default.hard_hat`"
    )
    expected_query = load_expected_file("spark_sql.full.query.sql")
    args, _ = module__query_service_client.materialize.call_args_list[-1]  # type: ignore
    assert str(parse(args[0].query)) == str(parse(expected_query))

    # Check that the temporal partition is appended onto the list of partitions in the
    # materialization config but is not included directly in the materialization query
    response = await module__client_with_roads.get("/nodes/default.hard_hat/")
    data = response.json()
    assert data["version"] == "v1.1"
    assert len(data["materializations"]) == 2

    expected_query = load_expected_file("spark_sql.full.partition.query.sql")
    args, _ = module__query_service_client.materialize.call_args_list[-1]  # type: ignore
    assert str(parse(args[0].query)) == str(parse(expected_query))
    materialization_with_partitions = next(
        materialization
        for materialization in data["materializations"]
        if materialization["name"] == "spark_sql__full__birth_date__country"
    )
    del materialization_with_partitions["config"]["query"]
    expected_config = load_expected_file("spark_sql.full.partition.config.json")
    expected_config["node_revision_id"] = mock.ANY
    assert materialization_with_partitions == expected_config

    # Check listing materializations of the node
    response = await module__client_with_roads.get(
        "/nodes/default.hard_hat/materializations/",
    )
    materializations = response.json()
    materializations_by_name = {
        materialization["name"]: materialization for materialization in materializations
    }
    unpartitioned = materializations_by_name["spark_sql__full"]
    unpartitioned["config"]["query"] = mock.ANY
    unpartitioned["node_revision_id"] = mock.ANY
    assert unpartitioned == load_expected_file(
        "spark_sql.full.materializations.json",
    )
    partitioned = materializations_by_name["spark_sql__full__birth_date__country"]
    partitioned["config"]["query"] = mock.ANY
    partitioned["node_revision_id"] = mock.ANY
    assert partitioned == load_expected_file(
        "spark_sql.full.partition.materializations.json",
    )

    # Kick off backfill for this materialization
    response = await module__client_with_roads.post(
        "/nodes/default.hard_hat/materializations/spark_sql__full__birth_date__country/backfill",
        json=[
            {
                "column_name": "birth_date",
                "range": ["20230101", "20230201"],
            },
        ],
    )
    assert module__query_service_client.run_backfill.call_args_list[0].args == (  # type: ignore
        "default.hard_hat",
        "v1.1",
        "dimension",
        "spark_sql__full__birth_date__country",
        [
            PartitionBackfill(
                column_name="birth_date",
                values=None,
                range=["20230101", "20230201"],
            ),
        ],
    )
    assert response.json() == {
        "output_tables": [],
        "urls": ["http://fake.url/job"],
        "workflow_names": [],
    }


@pytest.mark.run_background_tasks
@pytest.mark.asyncio
async def test_spark_sql_incremental(
    module__client_with_roads: AsyncClient,
    module__query_service_client: QueryServiceClient,
    set_temporal_column,
    set_categorical_partition,
    load_expected_file,
):
    """
    Verifying this materialization setup:
    - Job Type: SPARK_SQL
    - Strategy: INCREMENTAL
    Cases to check:
    - [failure] If the node SQL uses DJ_LOGICAL_TIMESTAMP(), the FULL strategy is not allowed
    - [success] A transform/dimension with a time partition should work
    - [success] A transform/dimension with a time partition and additional usage of
                DJ_LOGICAL_TIMESTAMP() should work
    - [success] A transform/dimension with a time partition and a categorical partition should work
    """
    # [failure] No time partitions
    response = await module__client_with_roads.post(
        "/nodes/default.hard_hat_2/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "incremental_time",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    data = response.json()
    assert (
        data["message"]
        == "Cannot create materialization with strategy `incremental_time` without "
        "specifying a time partition column!"
    )

    # [success] A transform/dimension with a time partition should work
    await set_temporal_column(
        module__client_with_roads,
        "default.hard_hat_2",
        "birth_date",
    )
    response = await module__client_with_roads.post(
        "/nodes/default.hard_hat_2/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "incremental_time",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    assert response.json()["message"] == (
        "Successfully updated materialization config named "
        "`spark_sql__incremental_time__birth_date` for node `default.hard_hat_2`"
    )

    # The materialization query contains a filter on the time partition column
    # to the DJ_LOGICAL_TIMESTAMP
    args, _ = module__query_service_client.materialize.call_args_list[-1]  # type: ignore
    materialization_query = args[0].query
    assert str(
        parse(
            materialization_query.replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            ),
        ),
    ) == str(
        parse(
            load_expected_file("spark_sql.incremental.query.sql").replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            ),
        ),
    )

    # Reading the node should yield the materialization config
    response = await module__client_with_roads.get("/nodes/default.hard_hat_2/")
    data = response.json()
    assert data["version"] == "v1.0"
    del data["materializations"][0]["config"]["query"]
    data["materializations"][0]["node_revision_id"] = mock.ANY
    assert data["materializations"] == load_expected_file(
        "spark_sql.incremental.config.json",
    )

    # Kick off backfill for this materialization
    response = await module__client_with_roads.post(
        "/nodes/default.hard_hat_2/materializations/"
        "spark_sql__incremental_time__birth_date/backfill",
        json=[
            {
                "column_name": "birth_date",
                "range": ["20230101", "20230201"],
            },
        ],
    )
    assert module__query_service_client.run_backfill.call_args_list[-1].args == (  # type: ignore
        "default.hard_hat_2",
        "v1.0",
        "dimension",
        "spark_sql__incremental_time__birth_date",
        [
            PartitionBackfill(
                column_name="birth_date",
                values=None,
                range=["20230101", "20230201"],
            ),
        ],
    )
    assert response.json() == {
        "output_tables": [],
        "urls": ["http://fake.url/job"],
        "workflow_names": [],
    }

    # [success] A transform/dimension with a time partition and additional usage of
    # DJ_LOGICAL_TIMESTAMP() should work
    response = await module__client_with_roads.patch(
        "/nodes/default.hard_hat_2",
        json={
            "query": "SELECT last_name, first_name, birth_date, country FROM default.hard_hats"
            " WHERE DATE_FORMAT(birth_date, 'yyyyMMdd') = "
            "DATE_FORMAT(DJ_LOGICAL_TIMESTAMP(), 'yyyyMMdd')",
        },
    )
    assert response.status_code in (200, 201)

    # The materialization query contains a filter on the time partition column
    # to the DJ_LOGICAL_TIMESTAMP
    args, _ = module__query_service_client.materialize.call_args_list[-1]  # type: ignore
    materialization_query = args[0].query
    assert str(
        parse(
            materialization_query.replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            ),
        ),
    ) == str(
        parse(
            load_expected_file("spark_sql.incremental.additional.query.sql").replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            ),
        ),
    )

    # [success] A transform/dimension with a time partition and a categorical partition should work
    await set_temporal_column(
        module__client_with_roads,
        "default.hard_hat_2",
        "birth_date",
    )
    await set_categorical_partition(
        module__client_with_roads,
        "default.hard_hat_2",
        "country",
    )
    response = await module__client_with_roads.post(
        "/nodes/default.hard_hat_2/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "incremental_time",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    assert response.status_code in (200, 201)

    # The materialization query contains a filter on the time partition column
    # and the categorical partition columns
    args, _ = module__query_service_client.materialize.call_args_list[-1]  # type: ignore
    materialization_query = args[0].query

    assert str(
        parse(
            materialization_query.replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            ).replace("${country}", "DJ_COUNTRY()"),
        ),
    ) == str(
        parse(
            load_expected_file("spark_sql.incremental.categorical.query.sql")
            .replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            )
            .replace("${country}", "DJ_COUNTRY()"),
        ),
    )

    # [success] A transform/dimension with a time partition and a categorical partition,
    # along with a lookback window configured
    await set_temporal_column(
        module__client_with_roads,
        "default.hard_hat_2",
        "birth_date",
    )
    await set_categorical_partition(
        module__client_with_roads,
        "default.hard_hat_2",
        "country",
    )
    response = await module__client_with_roads.post(
        "/nodes/default.hard_hat_2/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "incremental_time",
            "config": {
                "lookback_window": "100 DAYS",
            },
            "schedule": "0 * * * *",
        },
    )
    assert response.status_code in (200, 201)

    # The materialization query's temporal partition filter includes the lookback window
    args, _ = module__query_service_client.materialize.call_args_list[-1]  # type: ignore
    materialization_query = args[0].query

    assert str(
        parse(
            materialization_query.replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            ).replace("${country}", "DJ_COUNTRY()"),
        ),
    ) == str(
        parse(
            load_expected_file("spark_sql.incremental.lookback.query.sql")
            .replace(
                "${dj_logical_timestamp}",
                "DJ_LOGICAL_TIMESTAMP()",
            )
            .replace("${country}", "DJ_COUNTRY()"),
        ),
    )


@pytest.mark.asyncio
async def test_spark_with_availablity(
    module__client_with_roads: AsyncClient,
):
    """
    Verify that we build the Query correctly with or without the materialization availability.
    """
    # add one transform node
    response = await module__client_with_roads.post(
        "/nodes/transform/",
        json={
            "query": ("SELECT first_name, birth_date FROM default.hard_hats"),
            "description": "test transform",
            "mode": "published",
            "name": "default.test_transform",
        },
    )
    assert response.status_code in (200, 201)

    # add another transform node on top of the 1st one
    response = await module__client_with_roads.post(
        "/nodes/transform/",
        json={
            "query": ("SELECT first_name, birth_date FROM default.test_transform"),
            "description": "test transform two",
            "mode": "published",
            "name": "default.test_transform_two",
        },
    )
    assert response.status_code in (200, 201)

    # create a materialization on the 1st node (w/o availability)
    response = await module__client_with_roads.post(
        "/nodes/default.test_transform/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "full",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    assert response.status_code in (200, 201)

    # check the materialization on 1st node
    query_one = """
    WITH default_DOT_test_transform AS (
      SELECT
        default_DOT_hard_hats.first_name,
        default_DOT_hard_hats.birth_date
      FROM roads.hard_hats AS default_DOT_hard_hats
    )
    SELECT
      default_DOT_test_transform.first_name,
      default_DOT_test_transform.birth_date
    FROM default_DOT_test_transform
    """
    response = await module__client_with_roads.get(
        "/nodes/default.test_transform/materializations/",
    )
    assert response.status_code in (200, 201)
    assert str(parse(response.json()[0]["config"]["query"])) == str(parse(query_one))

    # create a materialization on the 2nd node (w/o availability)
    response = await module__client_with_roads.post(
        "/nodes/default.test_transform_two/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "full",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    assert response.status_code in (200, 201)

    # check the materialization on 2nd node
    query_two = """WITH default_DOT_test_transform AS (
          SELECT
            default_DOT_hard_hats.first_name,
            default_DOT_hard_hats.birth_date
          FROM roads.hard_hats AS default_DOT_hard_hats
        ),
        default_DOT_test_transform_two AS (
          SELECT
            default_DOT_test_transform.first_name,
            default_DOT_test_transform.birth_date
          FROM default_DOT_test_transform
        )
        SELECT
          default_DOT_test_transform_two.first_name,
          default_DOT_test_transform_two.birth_date
        FROM default_DOT_test_transform_two
        """
    response = await module__client_with_roads.get(
        "/nodes/default.test_transform_two/materializations/",
    )
    assert response.status_code in (200, 201)

    # add some availability to the 1st node
    response = await module__client_with_roads.post(
        "/data/default.test_transform/availability/",
        json={
            "catalog": "default",
            "schema_": "accounting",
            "table": "test_transform_materialized",
            "valid_through_ts": 20230125,
            "max_temporal_partition": ["2023", "01", "25"],
            "min_temporal_partition": ["2022", "01", "01"],
            "url": "http://some.catalog.com/default.accounting.pmts",
        },
    )
    assert response.status_code in (200, 201)

    # refresh the materialization on 1st node now with availability (query should be the same)
    response = await module__client_with_roads.post(
        "/nodes/default.test_transform/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "full",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    assert response.status_code in (200, 201)

    # check the materialization query again (query should be the same)
    response = await module__client_with_roads.get(
        "/nodes/default.test_transform/materializations/",
    )
    assert response.status_code in (200, 201)
    assert str(parse(response.json()[0]["config"]["query"])) == str(parse(query_one))

    # refresh the materialization on 2nd node now with availability
    # (query should now include availability of the 1st node)
    response = await module__client_with_roads.post(
        "/nodes/default.test_transform_two/validate/",
    )
    assert response.status_code in (200, 201)

    response = await module__client_with_roads.post(
        "/nodes/default.test_transform_two/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "full",
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    assert response.status_code in (200, 201)

    # check the materialization query again (query should be the same)
    response = await module__client_with_roads.get(
        "/nodes/default.test_transform_two/materializations/",
    )
    assert response.status_code in (200, 201)
    assert response.json()[0]["config"]["query"] != query_two
    assert (
        "FROM accounting.test_transform_materialized "
        in response.json()[0]["config"]["query"]
    )


@pytest.mark.asyncio
async def test_generated_python_client_code_adding_materialization(
    module__client_with_basic: AsyncClient,
):
    """
    Test that generating python client code for adding materialization works
    """
    await module__client_with_basic.post(
        "/engines/",
        json={
            "name": "spark",
            "version": "2.4.4",
            "dialect": "spark",
        },
    )
    await module__client_with_basic.post(
        "/nodes/basic.transform.country_agg/materialization/",
        json={
            "job": "spark_sql",
            "strategy": "full",
            "config": {
                "spark": {},
            },
            "schedule": "0 * * * *",
        },
    )
    response = await module__client_with_basic.get(
        "/datajunction-clients/python/add_materialization/"
        "basic.transform.country_agg/spark_sql__full",
    )
    assert (
        response.json()
        == """dj = DJBuilder(DJ_URL)

country_agg = dj.transform(
    "basic.transform.country_agg"
)
materialization = MaterializationConfig(
    job="spark_sql",
    strategy="full",
    schedule="0 * * * *",
    config={
        "spark": {}
    },
)
country_agg.add_materialization(
    materialization
)"""
    )


async def create_cube_with_materialization(
    client: AsyncClient,
    set_temporal_column: Callable,
    cube_name: str,
    strategy: str,
    schedule: str,
):
    # cube_name = "default.repair_revenue_analysis"
    response = await client.post(
        "/nodes/default.repair_orders_fact/columns/order_date/attributes/",
        json=[{"name": "dimension"}],
    )
    assert response.status_code in (200, 201)
    response = await client.post(
        "/nodes/cube/",
        json={
            "metrics": [
                "default.num_repair_orders",
                "default.total_repair_cost",
            ],
            "dimensions": [
                "default.repair_orders_fact.order_date",
                "default.hard_hat.state",
                "default.dispatcher.company_name",
                "default.municipality_dim.local_region",
            ],
            "filters": ["default.hard_hat.state='AZ'"],
            "description": "Cube of various metrics related to repairs",
            "mode": "published",
            "name": cube_name,
        },
    )
    assert response.status_code == 201

    await set_temporal_column(
        client,
        cube_name,
        "default.repair_orders_fact.order_date",
    )

    # Create a materialization config
    response = await client.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_measures_cube",
            "strategy": strategy,
            "schedule": schedule,
        },
    )
    assert (
        response.json()["message"]
        == "Successfully updated materialization config named "
        f"`druid_measures_cube__{strategy}__default.repair_orders_fact.order_date` "
        f"for node `{cube_name}`"
    )


@pytest.mark.asyncio
async def test_getting_materializations_for_all_revisions(
    module__client_with_roads: AsyncClient,
    set_temporal_column: Callable,
):
    """
    Test getting all materialization configs for all versions using include_all=true
    """
    client = module__client_with_roads
    cube_name = "default.repair_analytics"
    await create_cube_with_materialization(
        client,
        set_temporal_column,
        cube_name=cube_name,
        strategy="incremental_time",
        schedule="@daily",
    )

    # Update the cube (side-effect is a new materialization is created for the new revision)
    await client.patch(
        f"/nodes/{cube_name}/",
        json={
            "metrics": ["default.num_repair_orders", "default.total_repair_cost"],
            "dimensions": [
                "default.repair_orders_fact.order_date",
                "default.hard_hat.state",
                "default.dispatcher.company_name",
            ],
        },
    )

    materialization_name = (
        "druid_measures_cube__incremental_time__default.repair_orders_fact.order_date"
    )
    response = await client.get(
        f"/nodes/{cube_name}/materializations",
    )
    assert [mat["name"] for mat in response.json()] == [materialization_name]

    # Make sure both materializations show up when all materializations are requested
    response = await client.get(
        f"/nodes/{cube_name}/materializations"
        "?include_all_revisions=true&show_inactive=true",
    )
    assert [mat["name"] for mat in response.json()] == [
        materialization_name,
        materialization_name,
    ]


@pytest.mark.asyncio
async def test_getting_materializations_after_deletion(
    module__client_with_roads: AsyncClient,
    set_temporal_column,
):
    """
    Test that a materialization is no longer returned after deletion (inactivation) and
    that it can be retrieved using the show_inactive=true query param
    """
    client = module__client_with_roads
    cube_name = "default.repair_revenue_analysis"
    await create_cube_with_materialization(
        client,
        set_temporal_column,
        cube_name=cube_name,
        strategy="full",
        schedule="",
    )

    # Delete the materialization
    response = await client.delete(
        f"/nodes/{cube_name}/materializations/"
        "?materialization_name=druid_measures_cube__full__default.repair_orders_fact.order_date&node_version=v1.0",
    )
    assert response.json() == {
        "message": "Materialization named `druid_measures_cube__full__default.repair_orders_fact.order_date` on node "
        f"`{cube_name}` version `v1.0` has been successfully deactivated",
    }

    # Test that the materialization is no longer being returned
    response = await client.get(
        f"/nodes/{cube_name}/materializations",
    )
    assert len(response.json()) == 0

    # Test that the materialization is returned when show_inactive=true is used
    response = await client.get(
        f"/nodes/{cube_name}/materializations?show_inactive=true",
    )
    assert len(response.json()) == 1


async def test_deleting_node_with_materialization(
    module__client_with_roads: AsyncClient,
    set_temporal_column: Callable,
):
    """
    Test that deleting a node with a materialization works
    """
    client = module__client_with_roads
    cube_name = "default.repairs_analysis"
    await create_cube_with_materialization(
        client,
        set_temporal_column,
        cube_name=cube_name,
        strategy="incremental_time",
        schedule="@daily",
    )
    response = await client.delete(f"/nodes/{cube_name}")
    assert (
        response.json()["message"]
        == f"Node `{cube_name}` has been successfully deleted."
    )


@pytest.mark.asyncio
async def test_hard_deleting_cube_stops_its_materialization_workflows(
    module__client_with_roads: AsyncClient,
    module__query_service_client: QueryServiceClient,
    set_temporal_column: Callable,
    mocker,
):
    """
    Hard deleting a materialized cube must ask the query service to stop the
    workflows behind it. The delete cascades away the materialization rows, so a
    workflow left running is one nothing can ever find or stop again.
    """
    client = module__client_with_roads
    cube_name = "default.repairs_hard_delete_cube"
    await create_cube_with_materialization(
        client,
        set_temporal_column,
        cube_name=cube_name,
        strategy="full",
        schedule="@daily",
    )
    deactivate_cube_workflow = mocker.patch.object(
        module__query_service_client,
        "deactivate_cube_workflow",
        return_value={"status": "deactivated"},
    )
    deactivate_workflows = mocker.patch.object(
        module__query_service_client,
        "deactivate_workflows",
        return_value={"status": "deactivated"},
    )

    response = await client.delete(f"/nodes/{cube_name}/hard/")
    assert response.status_code == 200
    assert response.json() == {
        "message": f"The node `{cube_name}` has been completely removed.",
        "impact": [],
    }
    assert deactivate_cube_workflow.call_args_list == [
        mocker.call(cube_name, version="v1.0", request_headers=mocker.ANY),
    ]
    assert deactivate_workflows.call_args_list == []


@pytest.mark.asyncio
async def test_hard_deleting_unmaterialized_node_calls_no_query_service(
    module__client_with_roads: AsyncClient,
    module__query_service_client: QueryServiceClient,
    mocker,
):
    """
    A node with no materializations has no workflows to stop, so the delete must
    not talk to the query service at all.
    """
    client = module__client_with_roads
    node_name = "default.unmaterialized_teardown_probe"
    response = await client.post(
        "/nodes/transform/",
        json={
            "description": "A transform nobody materialized",
            "query": "SELECT repair_order_id FROM default.repair_orders",
            "mode": "published",
            "name": node_name,
        },
    )
    assert response.status_code == 201, response.json()
    deactivate_cube_workflow = mocker.patch.object(
        module__query_service_client,
        "deactivate_cube_workflow",
    )
    deactivate_workflows = mocker.patch.object(
        module__query_service_client,
        "deactivate_workflows",
    )
    deactivate_materialization = mocker.patch.object(
        module__query_service_client,
        "deactivate_materialization",
    )

    response = await client.delete(f"/nodes/{node_name}/hard/")
    assert response.status_code == 200
    assert response.json() == {
        "message": f"The node `{node_name}` has been completely removed.",
        "impact": [],
    }
    assert deactivate_cube_workflow.call_args_list == []
    assert deactivate_workflows.call_args_list == []
    assert deactivate_materialization.call_args_list == []


@pytest.mark.asyncio
async def test_hard_deleting_cube_completes_when_query_service_fails(
    module__client_with_roads: AsyncClient,
    module__query_service_client: QueryServiceClient,
    set_temporal_column: Callable,
    mocker,
):
    """
    A query service that cannot be reached must not stop the deletion the user
    asked for -- but the failure is reported, since DJ has just thrown away the
    only record of what that workflow was called.
    """
    client = module__client_with_roads
    cube_name = "default.repairs_hard_delete_failure_cube"
    await create_cube_with_materialization(
        client,
        set_temporal_column,
        cube_name=cube_name,
        strategy="full",
        schedule="@daily",
    )
    mocker.patch.object(
        module__query_service_client,
        "deactivate_cube_workflow",
        side_effect=Exception("query service unreachable"),
    )
    materialization_name = (
        "druid_measures_cube__full__default.repair_orders_fact.order_date"
    )

    response = await client.delete(f"/nodes/{cube_name}/hard/")
    assert response.status_code == 200
    assert response.json() == {
        "message": f"The node `{cube_name}` has been completely removed.",
        "impact": [],
        "materialization_failures": [
            f"Cube `{cube_name}`: DJ retired the materialization "
            f"`{materialization_name}` at version v1.0, but the query service did "
            "not stop its workflow: query service unreachable. The workflow may "
            "still be running.",
        ],
    }

    # The node really is gone
    response = await client.get(f"/nodes/{cube_name}/")
    assert response.status_code == 404


@pytest.mark.run_background_tasks
@pytest.mark.asyncio
async def test_deactivating_cube_stops_its_materialization_workflows(
    module__client_with_roads: AsyncClient,
    module__query_service_client: QueryServiceClient,
    set_temporal_column: Callable,
    mocker,
):
    """
    Deactivating a cube stops its workflows too. Restoring the node does not
    reschedule anything, so a workflow left running writes a table whose node
    nobody can read.
    """
    client = module__client_with_roads
    cube_name = "default.repairs_deactivate_cube"
    await create_cube_with_materialization(
        client,
        set_temporal_column,
        cube_name=cube_name,
        strategy="full",
        schedule="@daily",
    )
    deactivate_cube_workflow = mocker.patch.object(
        module__query_service_client,
        "deactivate_cube_workflow",
        return_value={"status": "deactivated"},
    )

    response = await client.delete(f"/nodes/{cube_name}")
    assert response.status_code == 200
    assert response.json() == {
        "message": f"Node `{cube_name}` has been successfully deleted.",
    }
    assert deactivate_cube_workflow.call_args_list == [
        mocker.call(cube_name, version="v1.0", request_headers=mocker.ANY),
    ]


@pytest.mark.asyncio
async def test_list_node_availability_states_across_versions(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Test listing availability states across all node versions.
    This is the endpoint used by the UI for version-based materialization tabs.
    """
    client = module__client_with_roads

    # Create a cube for testing
    cube_name = "default.test_availability_cube"
    response = await client.post(
        "/nodes/cube/",
        json={
            "metrics": ["default.num_repair_orders"],
            "dimensions": ["default.hard_hat.country"],
            "description": "Test cube for availability states",
            "mode": "published",
            "name": cube_name,
        },
    )
    assert response.status_code == 201
    initial_version = response.json()["version"]

    # Add availability state for the initial version
    await client.post(
        f"/data/{cube_name}/availability/",
        json={
            "catalog": "default",
            "schema_": "test_schema",
            "table": "test_table_v1",
            "valid_through_ts": 20220131,
            "url": "http://example.com/table_v1",
            "min_temporal_partition": ["2022", "01", "01"],
            "max_temporal_partition": ["2022", "01", "31"],
        },
    )

    # Update cube with refresh_materialization to create new version
    response = await client.patch(
        f"/nodes/{cube_name}/?refresh_materialization=true",
        json={
            "description": "Updated cube to create new version",
        },
    )
    assert response.status_code == 200
    new_version = response.json()["version"]
    assert new_version != initial_version

    # Add availability state for the new version
    await client.post(
        f"/data/{cube_name}/availability/",
        json={
            "catalog": "default",
            "schema_": "test_schema",
            "table": "test_table_v2",
            "valid_through_ts": 20220228,
            "url": "http://example.com/table_v2",
            "min_temporal_partition": ["2022", "02", "01"],
            "max_temporal_partition": ["2022", "02", "28"],
        },
    )

    # List availability states across all versions
    response = await client.get(f"/nodes/{cube_name}/availability/")
    assert response.status_code == 200
    availability_states = response.json()

    # Should have availability states for both versions
    assert len(availability_states) == 2

    # Group by node_version to verify we have both versions
    states_by_version: dict[str, list] = {}
    for state in availability_states:
        version = state.get("node_version", initial_version)
        if version not in states_by_version:
            states_by_version[version] = []
        states_by_version[version].append(state)

    assert len(states_by_version) == 2
    assert initial_version in states_by_version
    assert new_version in states_by_version

    # Verify each version has the correct table name
    v1_states = states_by_version[initial_version]
    v2_states = states_by_version[new_version]

    assert len(v1_states) == 1
    assert len(v2_states) == 1
    assert v1_states[0]["table"] == "test_table_v1"
    assert v2_states[0]["table"] == "test_table_v2"


@pytest.mark.asyncio
async def test_list_node_availability_states_single_version(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Test listing availability states for a node with only one version.
    """
    client = module__client_with_roads

    # Create a simple cube
    cube_name = "default.single_version_cube"
    response = await client.post(
        "/nodes/cube/",
        json={
            "metrics": ["default.num_repair_orders"],
            "dimensions": ["default.hard_hat.country"],
            "description": "Single version test cube",
            "mode": "published",
            "name": cube_name,
        },
    )
    assert response.status_code == 201

    # Add one availability state
    await client.post(
        f"/data/{cube_name}/availability/",
        json={
            "catalog": "default",
            "schema_": "test_schema",
            "table": "single_version_table",
            "valid_through_ts": 20220131,
            "url": "http://example.com/single_table",
            "min_temporal_partition": ["2022", "01", "01"],
            "max_temporal_partition": ["2022", "01", "31"],
        },
    )

    # List availability states
    response = await client.get(f"/nodes/{cube_name}/availability/")
    assert response.status_code == 200
    availability_states = response.json()

    assert len(availability_states) == 1
    state = availability_states[0]
    assert state["table"] == "single_version_table"
    assert state["catalog"] == "default"
    assert state["schema_"] == "test_schema"
    assert state["url"] == "http://example.com/single_table"
    assert state["valid_through_ts"] == 20220131
    assert state["min_temporal_partition"] == ["2022", "01", "01"]
    assert state["max_temporal_partition"] == ["2022", "01", "31"]


@pytest.mark.asyncio
async def test_list_node_availability_states_no_states(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Test listing availability states for a node with no availability states.
    """
    client = module__client_with_roads

    # Create a cube with no availability states
    cube_name = "default.no_availability_cube"
    response = await client.post(
        "/nodes/cube/",
        json={
            "metrics": ["default.num_repair_orders"],
            "dimensions": ["default.hard_hat.country"],
            "description": "Cube with no availability states",
            "mode": "published",
            "name": cube_name,
        },
    )
    assert response.status_code == 201

    # List availability states - should be empty
    response = await client.get(f"/nodes/{cube_name}/availability/")
    assert response.status_code == 200
    availability_states = response.json()
    assert len(availability_states) == 0


@pytest.mark.asyncio
async def test_list_node_availability_states_nonexistent_node(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Test listing availability states for a node that doesn't exist.
    """
    client = module__client_with_roads

    # Try to list availability states for non-existent node
    response = await client.get("/nodes/nonexistent.node/availability/")
    assert response.status_code == 404
    assert "does not exist" in response.json()["message"]


@pytest.mark.asyncio
async def test_list_node_availability_states_with_links_and_partitions(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Test listing availability states with complex partition and link data.
    """
    client = module__client_with_roads

    # Create a cube for testing
    cube_name = "default.complex_availability_cube"
    response = await client.post(
        "/nodes/cube/",
        json={
            "metrics": ["default.num_repair_orders"],
            "dimensions": ["default.hard_hat.country"],
            "description": "Test cube with complex availability",
            "mode": "published",
            "name": cube_name,
        },
    )
    assert response.status_code == 201

    # Add availability state with links and partitions
    await client.post(
        f"/data/{cube_name}/availability/",
        json={
            "catalog": "default",
            "schema_": "test_schema",
            "table": "complex_table",
            "valid_through_ts": 20220131,
            "url": "http://example.com/complex_table",
            "min_temporal_partition": ["2022", "01", "01"],
            "max_temporal_partition": ["2022", "01", "31"],
            "categorical_partitions": ["country", "region"],
            "temporal_partitions": ["date", "hour"],
            "links": {"dashboard": "http://dashboard.example.com"},
            "partitions": [
                {
                    "value": ["US", "west"],
                    "min_temporal_partition": ["2022", "01", "01"],
                    "max_temporal_partition": ["2022", "01", "15"],
                    "valid_through_ts": 20220115,
                },
            ],
        },
    )

    # List availability states
    response = await client.get(f"/nodes/{cube_name}/availability/")
    assert response.status_code == 200
    availability_states = response.json()

    assert len(availability_states) == 1
    state = availability_states[0]
    assert state["categorical_partitions"] == ["country", "region"]
    assert state["temporal_partitions"] == ["date", "hour"]
    assert state["links"] == {"dashboard": "http://dashboard.example.com"}
    assert len(state["partitions"]) == 1
    partition = state["partitions"][0]
    assert partition["value"] == ["US", "west"]
    assert partition["valid_through_ts"] == 20220115


@pytest.mark.asyncio
async def test_cube_materialization_round_trips_to_spec(
    module__session,
    client_with_repairs_cube: AsyncClient,
    module__query_service_client: QueryServiceClient,
    set_temporal_column,
):
    """
    A cube materialized through the API exports as a declarative `materialization:`
    block, so a repo-managed cube can be pulled and re-deployed without losing it.

    Only the authored fields come back. The stored config also holds the
    measures queries, combiner SQL and Druid spec, all of which DJ regenerates on
    every build -- re-exporting those would drop generated artifacts into a
    hand-edited file.
    """
    from sqlalchemy import inspect as sa_inspect

    from datajunction_server.database.node import Node
    from datajunction_server.models.deployment import MaterializationSpec
    from datajunction_server.models.materialization import MaterializationStrategy

    cube_name = "default.repairs_cube__spec_round_trip"
    client = await client_with_repairs_cube(cube_name=cube_name)  # type: ignore

    # An unmaterialized cube exports no block at all, rather than an empty one.
    cube = await Node.get_by_name(
        module__session,
        cube_name,
        options=Node.cube_load_options(),
    )
    assert cube is not None
    assert (await cube.to_spec(module__session)).materialization is None

    await set_temporal_column(
        client,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    response = await client.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_cube",
            "strategy": "incremental_time",
            "schedule": "0 6 * * *",
            "lookback_window": "7 DAY",
            "retention": "90 DAYS",
        },
    )
    assert response.status_code in (200, 201)

    # An authored retention rides all the way to the query service.
    _, kwargs = module__query_service_client.materialize_cube.call_args_list[-1]  # type: ignore
    assert kwargs["materialization_input"].retention == "90 DAYS"

    module__session.expire_all()
    cube = await Node.get_by_name(
        module__session,
        cube_name,
        options=Node.cube_load_options(),
    )
    assert cube is not None
    spec = await cube.to_spec(module__session)
    assert spec.materialization == MaterializationSpec(
        schedule="0 6 * * *",
        strategy=MaterializationStrategy.INCREMENTAL_TIME,
        lookback_window="7 DAY",
        retention="90 DAYS",
    )

    # The exported block is exactly the authored surface -- no derived config leaks.
    assert spec.model_dump(mode="json", exclude_none=True)["materialization"] == {
        "schedule": "0 6 * * *",
        "strategy": "incremental_time",
        "lookback_window": "7 DAY",
        "retention": "90 DAYS",
    }

    # The export path itself loads with `export_load_options`, which deliberately
    # omits materializations so that exporting a source or metric does not pay a
    # SELECT to serve the cube minority. The block still has to come back there, so
    # the relationship is refreshed on demand rather than eagerly loaded.
    module__session.expire_all()
    cube = await Node.get_by_name(
        module__session,
        cube_name,
        options=Node.export_load_options(),
    )
    assert cube is not None
    assert "materializations" in sa_inspect(cube.current).unloaded
    assert (await cube.to_spec(module__session)).materialization == MaterializationSpec(
        schedule="0 6 * * *",
        strategy=MaterializationStrategy.INCREMENTAL_TIME,
        lookback_window="7 DAY",
        retention="90 DAYS",
    )


@pytest.mark.asyncio
async def test_cube_materialization_carries_owners_and_custom_metadata(
    module__client_with_roads: AsyncClient,
    module__query_service_client: QueryServiceClient,
    set_temporal_column,
):
    """
    The query service is handed the cube's owners and its `custom_metadata`, so the
    workflow it creates can be attributed to someone. Nothing about a scheduled build
    names a caller -- it is DJ that asks for it, on a cron, long after whoever set it
    up walked away -- so the node's own ownership is the only attribution available.

    `custom_metadata` goes across verbatim, nested values and all. DJ reads no keys
    out of it: it is there so a deployment-specific consumer can find what it needs
    without this payload growing a field for each one.
    """
    client = module__client_with_roads
    cube_name = "default.repairs_cube__owner_payload"
    custom_metadata = {
        "ownership_override": {"team": "metrics", "contacts": ["a@example.com"]},
        "cost_center": 42,
        "unset": None,
    }
    response = await client.post(
        "/nodes/default.repair_orders_fact/columns/order_date/attributes/",
        json=[{"name": "dimension"}],
    )
    assert response.status_code in (200, 201)
    response = await client.post(
        "/nodes/cube/",
        json={
            "metrics": ["default.num_repair_orders"],
            "dimensions": [
                "default.repair_orders_fact.order_date",
                "default.hard_hat.state",
            ],
            "description": "Cube whose materialization is attributed to its owners",
            "mode": "published",
            "name": cube_name,
            "custom_metadata": custom_metadata,
        },
    )
    assert response.status_code == 201

    await set_temporal_column(
        client,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    response = await client.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_cube",
            "strategy": "incremental_time",
            "schedule": "0 6 * * *",
            "lookback_window": "1 DAY",
        },
    )
    assert response.status_code in (200, 201)

    _, kwargs = module__query_service_client.materialize_cube.call_args_list[-1]  # type: ignore
    payload = kwargs["materialization_input"]
    # Creating a node makes its creator its owner, so this is the cube's real owner
    # rather than a value the test planted on it.
    assert payload.owners == [PrincipalRef(username="dj", kind=PrincipalKind.USER)]
    assert payload.custom_metadata == custom_metadata


@pytest.mark.asyncio
async def test_cube_materialization_without_owners_or_custom_metadata(
    module__session,
    module__query_service_client: QueryServiceClient,
    client_with_repairs_cube: AsyncClient,
    set_temporal_column,
):
    """
    A cube nobody owns, with nothing in `custom_metadata`, still materializes. Both
    fields are attribution rather than build input, so their absence is an empty list
    and a null in the payload, not a failure.
    """
    from datajunction_server.database.node import Node

    cube_name = "default.repairs_cube__unowned"
    client = await client_with_repairs_cube(cube_name=cube_name)  # type: ignore

    # Nothing in the API drops a node's last owner, so the ownerless case is set up
    # directly. It is reachable all the same: owners are deletable users, and a node
    # predating the owners table has none.
    cube = await Node.get_by_name(
        module__session,
        cube_name,
        options=Node.cube_load_options(),
    )
    assert cube is not None
    cube.owners = []
    await module__session.commit()

    await set_temporal_column(
        client,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    response = await client.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_cube",
            "strategy": "incremental_time",
            "schedule": "0 6 * * *",
            "lookback_window": "1 DAY",
        },
    )
    assert response.status_code in (200, 201)

    _, kwargs = module__query_service_client.materialize_cube.call_args_list[-1]  # type: ignore
    payload = kwargs["materialization_input"]
    assert (payload.owners, payload.custom_metadata) == ([], None)


@pytest.mark.asyncio
async def test_ownership_edit_leaves_the_materialization_config_alone(
    module__session,
    module__query_service_client: QueryServiceClient,
    client_with_repairs_cube: AsyncClient,
    set_temporal_column,
):
    """
    Handing a cube to someone else must not read as a materialization change.

    Both this endpoint and `reconcile_declared_materialization` decide whether
    anything moved by comparing the stored config, so every field on that config feeds
    rebuild decisions. That is right for a schedule or a retention window and wrong
    for ownership: the datasource a rename builds is byte-for-byte the one that was
    already there, and tearing a live workflow down to re-create it over a change of
    hands is pure churn. Hence owners on the payload and not on the config.

    The new owner still reaches the query service, because an unchanged config is
    re-scheduled rather than skipped.
    """
    from datajunction_server.database.user import OAuthProvider, User

    cube_name = "default.repairs_cube__owner_edit"
    client = await client_with_repairs_cube(cube_name=cube_name)  # type: ignore
    await set_temporal_column(
        client,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    materialization = {
        "job": "druid_cube",
        "strategy": "incremental_time",
        "schedule": "0 6 * * *",
        "lookback_window": "1 DAY",
    }
    response = await client.post(
        f"/nodes/{cube_name}/materialization/",
        json=materialization,
    )
    assert response.status_code in (200, 201)
    before = (await client.get(f"/nodes/{cube_name}/")).json()

    module__session.add(
        User(
            username="new.owner@example.com",
            oauth_provider=OAuthProvider.BASIC,
        ),
    )
    await module__session.commit()
    response = await client.patch(
        f"/nodes/{cube_name}/",
        json={"owners": ["new.owner@example.com"]},
    )
    assert response.status_code == 200
    after = (await client.get(f"/nodes/{cube_name}/")).json()
    # Owners hang off the node rather than the revision, so the cube that gets
    # re-declared below is the very same revision, config and all.
    assert (after["owners"], after["version"]) == (
        [{"username": "new.owner@example.com"}],
        before["version"],
    )

    response = await client.post(
        f"/nodes/{cube_name}/materialization/",
        json=materialization,
    )
    assert response.status_code == 201
    materialization_name = (
        "druid_cube__incremental_time__default.repair_orders_fact.order_date"
    )
    assert response.json()["message"] == (
        f"The same materialization config with name `{materialization_name}` "
        f"already exists for node `{cube_name}` so no update was performed."
    )

    _, kwargs = module__query_service_client.materialize_cube.call_args_list[-1]  # type: ignore
    assert kwargs["materialization_input"].owners == [
        PrincipalRef(username="new.owner@example.com", kind=PrincipalKind.USER),
    ]


@pytest.mark.asyncio
async def test_cube_materialization_owners_carry_their_principal_kind(
    module__session,
    module__query_service_client: QueryServiceClient,
    client_with_repairs_cube: AsyncClient,
    set_temporal_column,
):
    """
    A cube owned by a mix of principals reaches the query service with each owner's
    kind alongside its name.

    The consumer routes on the kind rather than guessing from the string: a group and
    an individual go to different destinations, and the one for individuals rejects
    anything that is not email-shaped, which is what a group handle looks like. The
    ordering is by username across all three kinds, so adding a group owner does not
    reshuffle the people.
    """
    from datajunction_server.database.user import OAuthProvider, User

    cube_name = "default.repairs_cube__owner_kinds"
    client = await client_with_repairs_cube(cube_name=cube_name)  # type: ignore
    module__session.add_all(
        [
            User(
                username="data-eng-team",
                oauth_provider=OAuthProvider.BASIC,
                kind=PrincipalKind.GROUP,
            ),
            User(
                username="etl-bot",
                oauth_provider=OAuthProvider.BASIC,
                kind=PrincipalKind.SERVICE_ACCOUNT,
            ),
        ],
    )
    await module__session.commit()
    response = await client.patch(
        f"/nodes/{cube_name}/",
        json={"owners": ["etl-bot", "dj", "data-eng-team"]},
    )
    assert response.status_code == 200

    await set_temporal_column(
        client,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    response = await client.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_cube",
            "strategy": "incremental_time",
            "schedule": "0 6 * * *",
            "lookback_window": "1 DAY",
        },
    )
    assert response.status_code in (200, 201)

    _, kwargs = module__query_service_client.materialize_cube.call_args_list[-1]  # type: ignore
    assert kwargs["materialization_input"].owners == [
        PrincipalRef(username="data-eng-team", kind=PrincipalKind.GROUP),
        PrincipalRef(username="dj", kind=PrincipalKind.USER),
        PrincipalRef(username="etl-bot", kind=PrincipalKind.SERVICE_ACCOUNT),
    ]


@pytest.mark.asyncio
async def test_loading_a_cube_to_schedule_it_does_not_fan_out_through_its_owners(
    module__session,
    client_with_repairs_cube: AsyncClient,
    set_temporal_column,
):
    """
    Reading a couple of owners off a cube must not drag the owners' own nodes in.

    `Materialization.get_by_names` is where the owners get loaded, because `schedule()`
    is sync and cannot reach for an unloaded relationship. Loading them as `User` rows
    is what makes that a risk: `User.owned_nodes` is eagerly loaded, and every `Node`
    behind it eagerly loads more still, so an owner who owns hundreds of nodes could
    cost hundreds of rows to answer "who owns this cube".

    The check is comparative rather than an absolute row count, because this query
    already pulls a pile of unrelated rows in through `created_by` -- a separate,
    older problem. What is pinned here is the delta: with an owner who owns every node
    in the database, asking for the owners costs one more query and not one more node.
    """
    from sqlalchemy import and_, delete, event, insert, select
    from sqlalchemy.orm import joinedload

    from datajunction_server.database.column import Column
    from datajunction_server.database.materialization import Materialization
    from datajunction_server.database.node import Node, NodeRevision
    from datajunction_server.database.nodeowner import NodeOwner
    from datajunction_server.database.user import OAuthProvider, User

    cube_name = "default.repairs_cube__owner_fan_out"
    client = await client_with_repairs_cube(cube_name=cube_name)  # type: ignore
    await set_temporal_column(
        client,
        cube_name,
        "default.repair_orders_fact.order_date",
    )
    response = await client.post(
        f"/nodes/{cube_name}/materialization/",
        json={
            "job": "druid_cube",
            "strategy": "incremental_time",
            "schedule": "0 6 * * *",
            "lookback_window": "1 DAY",
        },
    )
    assert response.status_code in (200, 201)

    # An owner with a lot to their name: without a guard, loading them loads all of it.
    busy = User(username="busy.owner@example.com", oauth_provider=OAuthProvider.BASIC)
    module__session.add(busy)
    await module__session.commit()
    all_node_ids = (await module__session.execute(select(Node.id))).scalars().all()
    assert len(all_node_ids) > 100
    await module__session.execute(
        insert(NodeOwner),
        [{"node_id": node_id, "user_id": busy.id} for node_id in all_node_ids],
    )
    await module__session.commit()

    cube = await Node.get_by_name(module__session, cube_name)
    assert cube is not None
    revision_id = cube.current.id
    materialization_name = (
        "druid_cube__incremental_time__default.repair_orders_fact.order_date"
    )
    queries: list[str] = []
    sync_engine = module__session.bind.sync_engine

    def record(_conn, _cursor, statement, _params, _context, _executemany):
        queries.append(statement)

    async def load(with_owners: bool):
        """Load the materialization, with and without the owners the payload needs."""
        module__session.expunge_all()
        queries.clear()
        event.listen(sync_engine, "before_cursor_execute", record)
        if with_owners:
            loaded = await Materialization.get_by_names(
                module__session,
                revision_id,
                [materialization_name],
            )
        else:
            # The same query minus the owners, to price them. Deliberately spelled out
            # rather than derived from `get_by_names`, so that dropping the guard there
            # shows up here as a difference.
            result = await module__session.execute(
                select(Materialization)
                .where(
                    and_(
                        Materialization.name == materialization_name,
                        Materialization.node_revision_id == revision_id,
                    ),
                )
                .options(
                    joinedload(Materialization.node_revision).options(
                        joinedload(NodeRevision.columns).joinedload(Column.partition),
                    ),
                ),
            )
            loaded = result.unique().scalars().all()
        event.remove(sync_engine, "before_cursor_execute", record)
        nodes = [
            obj
            for obj in module__session.identity_map.values()
            if isinstance(obj, Node)
        ]
        return loaded, len(queries), len(nodes)

    without_owners, queries_without, nodes_without = await load(with_owners=False)
    with_owners, queries_with, nodes_with = await load(with_owners=True)

    # Reading the owners off the loaded revision is the whole point of the eager load:
    # this is what `schedule()` does, from sync code, where a lazy load cannot happen.
    owners = with_owners[0].node_revision.node.owners
    assert sorted((owner.username, owner.kind) for owner in owners) == [
        ("busy.owner@example.com", PrincipalKind.USER),
        ("dj", PrincipalKind.USER),
    ]
    assert (len(without_owners), len(with_owners)) == (1, 1)
    # One more query -- the owners themselves -- and not one row more of anything else,
    # though the owner has every node in the database to their name.
    assert (queries_with, nodes_with) == (queries_without + 1, nodes_without)

    # Hand every node back, so nothing later in this module inherits an extra owner.
    await module__session.execute(delete(NodeOwner).where(NodeOwner.user_id == busy.id))
    await module__session.commit()


async def _add_materialization(client: AsyncClient, node: str, strategy: str):
    response = await client.post(
        f"/nodes/{node}/materialization/",
        json={
            "job": "spark_sql",
            "strategy": strategy,
            "config": {},
            "schedule": "0 * * * *",
        },
    )
    assert response.status_code in (200, 201), response.json()


@pytest.mark.asyncio
async def test_list_node_materializations_behavior(
    client_with_query_service_example_loader,
    query_service_client: QueryServiceClient,
):
    """
    Pins the response of listing a node's materializations: no materializations,
    several, inactive ones, all revisions, and a missing node.
    """
    client = await client_with_query_service_example_loader(["BASIC"])
    await client.post(
        "/engines/",
        json={"name": "spark", "version": "2.4.4", "dialect": "spark"},
    )
    node = "basic.transform.country_agg"
    url = f"/nodes/{node}/materializations/"

    # No materializations, and no query service calls
    query_service_client.get_materialization_info.reset_mock()  # type: ignore
    response = await client.get(url)
    assert response.status_code == 200
    assert response.json() == []
    query_service_client.get_materialization_info.assert_not_called()  # type: ignore

    # Missing node
    response = await client.get("/nodes/basic.does_not_exist/materializations/")
    assert response.status_code == 404
    assert "does not exist" in response.json()["message"]

    # Two materializations on the current revision
    await _add_materialization(client, node, "full")
    await _add_materialization(client, node, "snapshot")
    response = await client.get(url)
    assert response.status_code == 200
    data = response.json()
    assert sorted(m["name"] for m in data) == ["spark_sql__full", "spark_sql__snapshot"]
    for materialization in data:
        assert set(materialization) == {
            "node_revision_id",
            "name",
            "config",
            "schedule",
            "job",
            "backfills",
            "strategy",
            "deactivated_at",
            "output_tables",
            "urls",
            "workflow_names",
            "node_version",
        }
        assert materialization["urls"] == ["http://fake.url/job"]
        assert materialization["output_tables"] == ["common.a", "common.b"]
        assert materialization["node_version"] == "v1.0"
        assert materialization["backfills"] == []
    assert query_service_client.get_materialization_info.call_count == 2  # type: ignore

    # Deactivated ones only show up with show_inactive
    response = await client.delete(
        f"/nodes/{node}/materializations/?materialization_name=spark_sql__snapshot",
    )
    assert response.status_code == 200
    response = await client.get(url)
    assert [m["name"] for m in response.json()] == ["spark_sql__full"]
    response = await client.get(url, params={"show_inactive": True})
    inactive = {m["name"]: m["deactivated_at"] for m in response.json()}
    assert inactive["spark_sql__full"] is None
    assert inactive["spark_sql__snapshot"] is not None

    # A new revision starts without materializations, old ones need include_all_revisions
    response = await client.patch(f"/nodes/{node}/", json={"description": "changed"})
    assert response.status_code == 200
    new_version = response.json()["version"]
    assert new_version != "v1.0"
    response = await client.get(url)
    assert [m for m in response.json() if m["node_version"] == "v1.0"] == []
    response = await client.get(
        url,
        params={"include_all_revisions": True, "show_inactive": True},
    )
    assert {(m["name"], m["node_version"]) for m in response.json()} >= {
        ("spark_sql__full", "v1.0"),
        ("spark_sql__snapshot", "v1.0"),
    }


@pytest.mark.asyncio
async def test_list_node_materializations_query_count(
    client_with_query_service_example_loader,
    session,
    capture_queries: list[str],
):
    """
    Listing materializations should take a couple of queries, regardless of how
    much the node has hanging off of it.
    """
    client = await client_with_query_service_example_loader(["BASIC"])
    await client.post(
        "/engines/",
        json={"name": "spark", "version": "2.4.4", "dialect": "spark"},
    )
    node = "basic.transform.country_agg"
    await _add_materialization(client, node, "full")
    await _add_materialization(client, node, "snapshot")

    # Ignoring the per-request user and permission lookups
    auth_tables = ("FROM users", "FROM group_members", "FROM role_assignments")
    for node_name, expected in ((node, 1), ("basic.source.users", 1)):
        session.expunge_all()
        del capture_queries[:]
        response = await client.get(f"/nodes/{node_name}/materializations/")
        assert response.status_code == 200
        queries = [q for q in capture_queries if not any(t in q for t in auth_tables)]
        assert len(queries) <= expected, "\n".join(q[:150] for q in queries)


async def _post_availability(client: AsyncClient, node: str, table: str, **extra):
    response = await client.post(
        f"/data/{node}/availability/",
        json={
            "catalog": "default",
            "schema_": "test_schema",
            "table": table,
            "valid_through_ts": 20220131,
            "url": f"http://example.com/{table}",
            "min_temporal_partition": ["2022", "01", "01"],
            "max_temporal_partition": ["2022", "01", "31"],
            **extra,
        },
    )
    assert response.status_code in (200, 201), response.json()


async def _new_revision(client: AsyncClient, node: str, description: str) -> str:
    response = await client.patch(
        f"/nodes/{node}/?refresh_materialization=true",
        json={"description": description},
    )
    assert response.status_code == 200, response.json()
    return response.json()["version"]


@pytest.mark.asyncio
async def test_list_node_availability_states_behavior(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Pins the whole availability response: every field, ordering across revisions,
    revisions without availability, and the 404s for missing and deactivated nodes.
    """
    client = module__client_with_roads
    cube = "default.availability_behavior_cube"
    response = await client.post(
        "/nodes/cube/",
        json={
            "metrics": ["default.num_repair_orders"],
            "dimensions": ["default.hard_hat.country"],
            "description": "Cube for pinning availability behavior",
            "mode": "published",
            "name": cube,
        },
    )
    assert response.status_code == 201
    v1 = response.json()["version"]

    # No availability yet
    response = await client.get(f"/nodes/{cube}/availability/")
    assert response.status_code == 200
    assert response.json() == []

    # Availability on the first and third revisions, none on the second
    await _post_availability(
        client,
        cube,
        "behavior_t1",
        categorical_partitions=["country"],
        temporal_partitions=["date"],
        links={"dashboard": "http://dashboard.example.com"},
        partitions=[
            {
                "value": ["US"],
                "min_temporal_partition": ["2022", "01", "01"],
                "max_temporal_partition": ["2022", "01", "15"],
                "valid_through_ts": 20220115,
            },
        ],
        total_size_bytes=1024,
        total_row_count=10,
        total_partitions=3,
        ttl_days=30,
    )
    v2 = await _new_revision(client, cube, "second")
    v3 = await _new_revision(client, cube, "third")
    await _post_availability(client, cube, "behavior_t3")
    assert len({v1, v2, v3}) == 3

    response = await client.get(f"/nodes/{cube}/availability/")
    assert response.status_code == 200
    states = response.json()
    assert [s["node_version"] for s in states] == [v1, v3]
    assert [s["table"] for s in states] == ["behavior_t1", "behavior_t3"]
    assert len({s["node_revision_id"] for s in states}) == 2
    assert len({s["id"] for s in states}) == 2

    expected_keys = {
        "id",
        "catalog",
        "schema_",
        "table",
        "valid_through_ts",
        "url",
        "links",
        "categorical_partitions",
        "temporal_partitions",
        "min_temporal_partition",
        "max_temporal_partition",
        "partitions",
        "updated_at",
        "node_revision_id",
        "node_version",
        "total_size_bytes",
        "total_row_count",
        "total_partitions",
        "ttl_days",
    }
    first, third = states
    assert set(first) == expected_keys == set(third)
    assert {
        k: v
        for k, v in first.items()
        if k not in ("id", "updated_at", "node_revision_id")
    } == {
        "catalog": "default",
        "schema_": "test_schema",
        "table": "behavior_t1",
        "valid_through_ts": 20220131,
        "url": "http://example.com/behavior_t1",
        "links": {"dashboard": "http://dashboard.example.com"},
        "categorical_partitions": ["country"],
        "temporal_partitions": ["date"],
        "min_temporal_partition": ["2022", "01", "01"],
        "max_temporal_partition": ["2022", "01", "31"],
        "partitions": [
            {
                "value": ["US"],
                "min_temporal_partition": ["2022", "01", "01"],
                "max_temporal_partition": ["2022", "01", "15"],
                "valid_through_ts": 20220115,
            },
        ],
        "node_version": v1,
        "total_size_bytes": 1024,
        "total_row_count": 10,
        "total_partitions": 3,
        "ttl_days": 30,
    }
    assert third["total_size_bytes"] is None
    assert third["ttl_days"] is None
    assert third["links"] == {}
    assert third["partitions"] == []
    assert isinstance(first["updated_at"], str)

    # Missing node
    response = await client.get("/nodes/default.not_a_node/availability/")
    assert response.status_code == 404
    assert "does not exist" in response.json()["message"]

    # Deactivated node
    response = await client.delete(f"/nodes/{cube}/")
    assert response.status_code == 200
    response = await client.get(f"/nodes/{cube}/availability/")
    assert response.status_code == 404
    assert "does not exist" in response.json()["message"]


@pytest.mark.asyncio
async def test_list_node_availability_states_query_count(
    module__client_with_roads: AsyncClient,
    module__session,
) -> None:
    """
    Listing availability states should be a single statement, however many
    revisions and relationships the node has.
    """
    client = module__client_with_roads
    cube = "default.availability_query_count_cube"
    response = await client.post(
        "/nodes/cube/",
        json={
            "metrics": ["default.num_repair_orders"],
            "dimensions": ["default.hard_hat.country"],
            "description": "Cube for counting availability queries",
            "mode": "published",
            "name": cube,
        },
    )
    assert response.status_code == 201
    await _post_availability(client, cube, "query_count_t1")
    await _new_revision(client, cube, "second")
    await _post_availability(client, cube, "query_count_t2")

    # Ignoring the per-request user and permission lookups
    auth_tables = ("FROM users", "FROM group_members", "FROM role_assignments")
    module__session.expunge_all()
    capture_queries: list[str] = []

    def record(_conn, _cursor, statement, *_args):
        capture_queries.append(statement)

    sync_engine = module__session.bind.sync_engine
    event.listen(sync_engine, "before_cursor_execute", record)
    try:
        response = await client.get(f"/nodes/{cube}/availability/")
    finally:
        event.remove(sync_engine, "before_cursor_execute", record)
    assert response.status_code == 200
    assert len(response.json()) == 2
    queries = [q for q in capture_queries if not any(t in q for t in auth_tables)]
    assert len(queries) <= 1, "\n".join(q[:150] for q in queries)
