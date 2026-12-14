"""
Tests for the nodes API.
"""

import asyncio
import re
from typing import Any
from unittest import mock
from uuid import uuid4

import pytest
import pytest_asyncio
from httpx import AsyncClient
from pytest_mock import MockerFixture
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.database import Catalog
from datajunction_server.database.column import Column
from datajunction_server.database.node import Node, NodeRelationship, NodeRevision
from datajunction_server.database.user import User
from datajunction_server.errors import DJDoesNotExistException
from datajunction_server.internal.materializations import decompose_expression
from datajunction_server.models.node import NodeStatus
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.table_metadata import TableMetadata, TableOwner
from datajunction_server.service_clients import QueryServiceClient
from datajunction_server.sql.dag import get_upstream_nodes
from datajunction_server.sql.parsing import ast, types
from datajunction_server.sql.parsing.backends.antlr4 import parse
from datajunction_server.sql.parsing.types import (
    DoubleType,
    IntegerType,
    StringType,
    TimestampType,
)
from datajunction_server.models.access import AccessDecision, ResourceAction
from tests.authz import (
    VALIDATOR_AUTH_SERVICE,
    RecordingAuthorizationService,
    deny,
)
from tests.sql.utils import compare_query_strings


def materialization_compare(response, expected):
    """Compares two materialization lists of json
    configs paying special attention to query comparison"""
    for materialization_response, materialization_expected in zip(response, expected):
        assert compare_query_strings(
            materialization_response["config"]["query"],
            materialization_expected["config"]["query"],
        )
        del materialization_response["config"]["query"]
        del materialization_expected["config"]["query"]
        assert materialization_response == materialization_expected


@pytest.mark.asyncio
async def test_read_node(client_with_roads: AsyncClient) -> None:
    """
    Test ``GET /nodes/{node_id}``.
    """
    response = await client_with_roads.get("/nodes/default.repair_orders/")
    data = response.json()

    assert response.status_code == 200
    assert data["version"] == "v1.2"
    assert data["node_id"] == 1
    assert data["node_revision_id"] > 1
    assert data["type"] == "source"

    response = await client_with_roads.get("/nodes/default.nothing/")
    data = response.json()

    assert response.status_code == 404
    assert data["message"] == "A node with name `default.nothing` does not exist."

    # Check that getting nodes via prefixes works
    response = await client_with_roads.get("/nodes/?prefix=default.ha")
    data = response.json()
    assert set(data) == {
        "default.hard_hats",
        "default.hard_hat_state",
        "default.hard_hat_to_delete",
        "default.hard_hat",
        "default.hard_hat_2",
    }

    response = await client_with_roads.get("/nodes/?prefix=default.hard_hat")
    assert response.status_code == 200
    assert set(response.json()) == {
        "default.hard_hats",
        "default.hard_hat_state",
        "default.hard_hat_to_delete",
        "default.hard_hat",
        "default.hard_hat_2",
    }

    response = await client_with_roads.get("/nodes/?prefix=default.ha_")
    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.asyncio
async def test_list_nodes_pagination(client_with_roads: AsyncClient) -> None:
    """
    Test ``limit`` and ``offset`` on ``GET /nodes/``.
    """
    full = (await client_with_roads.get("/nodes/")).json()
    assert len(full) > 5
    assert full == sorted(full)

    response = await client_with_roads.get("/nodes/?limit=3")
    assert response.status_code == 200
    assert response.json() == full[:3]

    response = await client_with_roads.get("/nodes/?limit=3&offset=3")
    assert response.status_code == 200
    assert response.json() == full[3:6]

    response = await client_with_roads.get(f"/nodes/?offset={len(full) - 2}")
    assert response.json() == full[-2:]

    response = await client_with_roads.get(f"/nodes/?limit=5&offset={len(full)}")
    assert response.status_code == 200
    assert response.json() == []

    response = await client_with_roads.get(f"/nodes/?limit=5&offset={len(full) + 100}")
    assert response.json() == []

    assert (await client_with_roads.get("/nodes/?limit=0")).status_code == 422
    assert (await client_with_roads.get("/nodes/?offset=-1")).status_code == 422


@pytest.mark.asyncio
async def test_list_nodes_pagination_with_filters(
    client_with_roads: AsyncClient,
) -> None:
    """
    Test ``limit`` and ``offset`` combined with ``prefix`` and ``node_type``.
    """
    by_prefix = (await client_with_roads.get("/nodes/?prefix=default.ha")).json()
    assert by_prefix == sorted(by_prefix)
    assert len(by_prefix) == 5

    response = await client_with_roads.get("/nodes/?prefix=default.ha&limit=2&offset=2")
    assert response.json() == by_prefix[2:4]

    metrics = (await client_with_roads.get("/nodes/?node_type=metric")).json()
    assert len(metrics) > 2
    assert metrics == sorted(metrics)

    response = await client_with_roads.get("/nodes/?node_type=metric&limit=2&offset=1")
    assert response.json() == metrics[1:3]

    response = await client_with_roads.get(
        "/nodes/?node_type=metric&prefix=default.ha&limit=10",
    )
    assert response.status_code == 200
    assert all(name in metrics and name in by_prefix for name in response.json())


@pytest.mark.asyncio
async def test_list_nodes_pagination_skips_denied_names(
    client_with_roads: AsyncClient,
    mocker: MockerFixture,
) -> None:
    """
    Names the caller cannot READ are excluded and do not consume page slots.
    """
    full = (await client_with_roads.get("/nodes/")).json()
    allowed = set(full[::2])

    class AllowSome(RecordingAuthorizationService):
        """Approves READ only for an allowed set of names."""

        def authorize(self, auth_context, requests):
            return [
                AccessDecision(
                    request=request,
                    approved=request.access_object.name in allowed,
                )
                for request in requests
            ]

    mocker.patch(VALIDATOR_AUTH_SERVICE, lambda: AllowSome())
    visible = (await client_with_roads.get("/nodes/")).json()
    assert visible == full[::2]

    response = await client_with_roads.get("/nodes/?limit=2&offset=1")
    assert response.json() == visible[1:3]

    response = await client_with_roads.get(f"/nodes/?offset={len(visible)}")
    assert response.json() == []


@pytest.mark.asyncio
async def test_read_nodes(
    session: AsyncSession,
    client: AsyncClient,
    current_user: User,
) -> None:
    """
    Test ``GET /nodes/``.
    NOTE: Uses unique node names to avoid conflicts with template database.
    """
    # Get the initial count of nodes (template database has many)
    initial_response = await client.get("/nodes/")
    initial_count = len(initial_response.json())

    node1 = Node(
        name="testread.not-a-metric",
        type=NodeType.SOURCE,
        current_version="1",
        created_by_id=current_user.id,
    )
    node_rev1 = NodeRevision(
        node=node1,
        version="1",
        name=node1.name,
        type=node1.type,
        created_by_id=current_user.id,
    )
    node2 = Node(
        name="testread.also-not-a-metric",
        type=NodeType.TRANSFORM,
        current_version="1",
        created_by_id=current_user.id,
    )
    node_rev2 = NodeRevision(
        name=node2.name,
        node=node2,
        version="1",
        query="SELECT 42 AS answer",
        type=node2.type,
        columns=[
            Column(name="answer", type=IntegerType(), order=0),
        ],
        created_by_id=current_user.id,
    )
    node3 = Node(
        name="testread.a-metric",
        type=NodeType.METRIC,
        current_version="1",
        created_by_id=current_user.id,
    )
    node_rev3 = NodeRevision(
        name=node3.name,
        node=node3,
        version="1",
        query="SELECT COUNT(*) FROM my_table",
        columns=[
            Column(name="_col0", type=IntegerType(), order=0),
        ],
        type=node3.type,
        created_by_id=current_user.id,
    )
    session.add(node_rev1)
    session.add(node_rev2)
    session.add(node_rev3)
    await session.commit()

    response = await client.get("/nodes/")
    data = response.json()

    assert response.status_code == 200
    assert len(data) == initial_count + 3
    assert "testread.not-a-metric" in data
    assert "testread.also-not-a-metric" in data
    assert "testread.a-metric" in data

    response = await client.get("/nodes?node_type=metric")
    data = response.json()

    assert response.status_code == 200
    # Template database has many metrics, just check our test metric is included
    assert "testread.a-metric" in data


@pytest.mark.asyncio
async def test_get_nodes_with_details(client_with_examples: AsyncClient):
    """
    Test getting all nodes with some details
    """
    response = await client_with_examples.get("/nodes/details/")
    assert response.status_code in (200, 201)
    data = response.json()
    assert {d["name"] for d in data} == {
        "different.basic.dimension.countries",
        "different.basic.dimension.users",
        "different.basic.num_comments",
        "different.basic.num_users",
        "different.basic.source.comments",
        "different.basic.source.users",
        "different.basic.transform.country_agg",
        "default.country_dim",
        "foo.bar.us_state",
        "basic.paint_colors_trino",
        "foo.bar.us_region",
        "default.avg_repair_order_discounts",
        "foo.bar.hard_hats",
        "foo.bar.dispatchers",
        "foo.bar.us_states",
        "default.sales",
        "basic.patches",
        "foo.bar.local_hard_hats",
        "default.date_dim",
        "foo.bar.hard_hat",
        "default.long_events_distinct_countries",
        "default.repair_type",
        "default.total_repair_order_discounts",
        "default.total_repair_cost",
        "basic.source.comments",
        "foo.bar.municipality_type",
        "default.large_revenue_payments_and_business_only",
        "default.large_revenue_payments_and_business_only_1",
        "default.payment_type_table",
        "default.local_hard_hats",
        "default.local_hard_hats_1",
        "default.local_hard_hats_2",
        "default.dispatcher",
        "foo.bar.repair_orders",
        "basic.transform.country_agg",
        "foo.bar.hard_hat_state",
        "foo.bar.municipality_dim",
        "foo.bar.repair_order_details",
        "foo.bar.dispatcher",
        "default.dispatchers",
        "dbt.source.stripe.payments",
        "default.national_level_agg",
        "default.us_region",
        "default.repair_order_details",
        "default.contractor",
        "foo.bar.total_repair_order_discounts",
        "default.repair_orders",
        "default.repair_orders_view",
        "basic.paint_colors_spark",
        "default.long_events",
        "default.items",
        "default.special_country_dim",
        "default.avg_user_age",
        "foo.bar.contractor",
        "basic.avg_luminosity_patches",
        "default.countries",
        "default.discounted_orders_rate",
        "default.municipality_municipality_type",
        "default.user_dim",
        "basic.corrected_patches",
        "basic.num_users",
        "default.regional_level_agg",
        "default.revenue",
        "foo.bar.contractors",
        "foo.bar.avg_repair_order_discounts",
        "foo.bar.municipality",
        "dbt.source.jaffle_shop.customers",
        "foo.bar.repair_order",
        "default.account_type",
        "foo.bar.avg_time_to_dispatch",
        "basic.dimension.users",
        "dbt.dimension.customers",
        "basic.num_comments",
        "default.us_state",
        "default.hard_hats",
        "default.items_sold_count",
        "default.users",
        "default.avg_repair_price",
        "basic.murals",
        "default.avg_length_of_employment",
        "default.municipality_type",
        "default.hard_hat_state",
        "default.hard_hat_to_delete",
        "default.num_repair_orders",
        "default.num_unique_hard_hats_approx",
        "basic.source.users",
        "default.date",
        "default.us_states",
        "foo.bar.total_repair_cost",
        "default.device_ids_count",
        "dbt.source.jaffle_shop.orders",
        "dbt.transform.customer_agg",
        "default.regional_repair_efficiency",
        "foo.bar.num_repair_orders",
        "default.hard_hat",
        "default.hard_hat_2",
        "foo.bar.municipality_municipality_type",
        "basic.dimension.countries",
        "default.number_of_account_types",
        "default.municipality",
        "default.payment_type",
        "default.municipality_dim",
        "default.contractors",
        "default.total_profit",
        "default.account_type_table",
        "default.repair_order",
        "foo.bar.avg_length_of_employment",
        "foo.bar.avg_repair_price",
        "default.avg_time_to_dispatch",
        "default.event_source",
        "foo.bar.repair_type",
        "default.large_revenue_payments_only",
        "default.large_revenue_payments_only_1",
        "default.large_revenue_payments_only_2",
        "default.large_revenue_payments_only_custom",
        "default.repair_orders_fact",
        "hll.category_dim",
        "hll.events",
        "hll.total_events",
        "hll.unique_users",
        # DERIVED_METRICS examples
        "default.orders_source",
        "default.events_source",
        "default.inventory_source",
        "default.dates_source",
        "default.customers_source",
        "default.warehouses_source",
        "default.derived_date",
        "default.customer",
        "default.warehouse",
        "default.dm_revenue",
        "default.dm_orders",
        "default.dm_page_views",
        "default.dm_total_inventory",
        "default.dm_revenue_per_order",
        "default.dm_revenue_per_page_view",
        "default.dm_wow_revenue_change",
        "default.dm_mom_revenue_change",
        # V3 examples
        "v3.avg_items_per_order",
        "v3.avg_order_value",
        "v3.avg_unit_price",
        "v3.completed_order_revenue",
        "v3.conversion_rate",
        "v3.customer",
        "v3.customer_count",
        "v3.date",
        "v3.location",
        "v3.max_unit_price",
        "v3.min_unit_price",
        "v3.mom_revenue_change",
        "v3.order_count",
        "v3.order_details",
        "v3.page_view_count",
        "v3.page_views_enriched",
        "v3.pages_per_session",
        "v3.price_spread",
        "v3.price_spread_pct",
        "v3.product",
        "v3.product_view_count",
        "v3.revenue_per_customer",
        "v3.revenue_per_page_view",
        "v3.revenue_per_visitor",
        "v3.session_count",
        "v3.src_customers",
        "v3.src_dates",
        "v3.src_locations",
        "v3.src_order_items",
        "v3.src_orders",
        "v3.src_page_views",
        "v3.src_products",
        "v3.top_product_by_revenue",
        "v3.total_quantity",
        "v3.total_revenue",
        "v3.total_unit_price",
        "v3.trailing_7d_revenue",
        "v3.trailing_7d_revenue_inferred_dim",
        "v3.trailing_wow_revenue_change",
        "v3.visitor_count",
        "v3.wow_order_growth",
        "v3.wow_revenue_change",
        "v3.product_session_count",
        # New v3 window and derived metrics
        "v3.aov_growth_index",
        "v3.efficiency_ratio",
        "v3.wow_aov_change",
        "v3.first_product_when_any_quantity",
    }


class TestNodeCRUD:
    """
    Test node CRUD
    """

    @pytest.fixture
    def create_dimension_node_payload(self) -> dict[str, Any]:
        """
        Payload for creating a dimension node.
        NOTE: Uses unique name to avoid conflicts with template database.
        """

        return {
            "description": "Country dimension",
            "query": "SELECT country, COUNT(1) AS user_cnt "
            "FROM testcrud.source.users GROUP BY country",
            "mode": "published",
            "name": "testcrud.countries",
            "primary_key": ["country"],
        }

    @pytest.fixture
    def create_invalid_transform_node_payload(self) -> dict[str, Any]:
        """
        Payload for creating a transform node.
        """

        return {
            "name": "default.country_agg",
            "query": "SELECT country, COUNT(DISTINCT id) AS num_users FROM comments",
            "mode": "published",
            "description": "Distinct users per country",
            "columns": [
                {"name": "country", "type": "string"},
                {"name": "num_users", "type": "int"},
            ],
        }

    @pytest.fixture
    def create_transform_node_payload(self) -> dict[str, Any]:
        """
        Payload for creating a transform node.
        """

        return {
            "name": "default.country_agg",
            "query": "SELECT country, COUNT(DISTINCT id) AS num_users FROM basic.source.users",
            "mode": "published",
            "description": "Distinct users per country",
            "columns": [
                {"name": "country", "type": "string"},
                {"name": "num_users", "type": "int"},
            ],
        }

    @pytest_asyncio.fixture
    async def catalog(self, session: AsyncSession) -> Catalog:
        """
        A database fixture.
        """

        catalog = Catalog(name="prod", uuid=uuid4())
        session.add(catalog)
        await session.commit()
        return catalog

    @pytest_asyncio.fixture
    async def source_node(self, session: AsyncSession, current_user: User) -> Node:
        """
        A source node fixture.
        NOTE: Uses a unique name to avoid conflicts with template database nodes.
        """
        node = Node(
            name="testcrud.source.users",
            type=NodeType.SOURCE,
            current_version="v1",
            created_by_id=current_user.id,
        )
        node_revision = NodeRevision(
            node=node,
            name=node.name,
            catalog_id=1,
            type=node.type,
            version="v1",
            columns=[
                Column(name="id", type=IntegerType(), order=0),
                Column(name="full_name", type=StringType(), order=1),
                Column(name="age", type=IntegerType(), order=2),
                Column(name="country", type=StringType(), order=3),
                Column(name="gender", type=StringType(), order=4),
                Column(name="preferred_language", type=StringType(), order=5),
            ],
            created_by_id=current_user.id,
        )
        session.add(node_revision)
        await session.commit()
        return node

    @pytest.mark.asyncio
    async def test_create_dimension_without_catalog(
        self,
        client_with_roads: AsyncClient,
    ):
        """
        Test that creating a dimension that's purely query-based and therefore
        doesn't reference a catalog works.
        """
        response = await client_with_roads.post(
            "/nodes/dimension/",
            json={
                "description": "Title",
                "query": (
                    "SELECT 0 AS title_code, 'Agha' AS Title "
                    "UNION ALL SELECT 1, 'Abbot' "
                    "UNION ALL SELECT 2, 'Akhoond' "
                    "UNION ALL SELECT 3, 'Apostle'"
                ),
                "mode": "published",
                "name": "default.title",
                "primary_key": ["title"],
            },
        )
        assert response.json()["columns"] == [
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Title Code",
                "name": "title_code",
                "type": "int",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [
                    {"attribute_type": {"name": "primary_key", "namespace": "system"}},
                ],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Title",
                "name": "title",
                "type": "string",
                "partition": None,
                "unit": None,
            },
        ]

        # Link the dimension to a column on the source node
        response = await client_with_roads.post(
            "/nodes/default.hard_hats/columns/title/"
            "?dimension=default.title&dimension_column=title",
        )
        assert response.status_code in (200, 201)
        response = await client_with_roads.get("/nodes/default.hard_hats/")
        assert {
            "attributes": [],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Title",
            "name": "title",
            "type": "string",
            "partition": None,
            "unit": None,
        } in response.json()["columns"]

        assert response.json()["dimension_links"] == [
            {
                "dimension": {"name": "default.title"},
                "foreign_keys": {"default.hard_hats.title": "default.title.title"},
                "join_cardinality": "many_to_one",
                "join_sql": "default.hard_hats.title = default.title.title",
                "join_type": "left",
                "role": None,
                "default_value": None,
                "default_values": None,
                "spark_hints": None,
            },
        ]

    @pytest.mark.asyncio
    async def test_update_parentless_node_uses_default_catalog(
        self,
        client_with_roads: AsyncClient,
        mocker,
    ):
        """
        Test that updating a parentless dimension uses the server default catalog
        when configured, instead of keeping the virtual catalog.
        """
        # First create a parentless dimension (gets virtual catalog)
        response = await client_with_roads.post(
            "/nodes/dimension/",
            json={
                "description": "Color codes",
                "query": "SELECT 1 AS code, 'red' AS color UNION ALL SELECT 2, 'blue'",
                "mode": "published",
                "name": "default.colors",
                "primary_key": ["code"],
            },
        )
        assert response.status_code == 201
        assert response.json()["catalog"]["name"] == "default"

        # Patch the config to set a default catalog name, then update the node.
        # The "default" catalog (id=1) already exists in the test DB; we configure
        # the server setting to point at it so the fallback path is exercised.
        from unittest.mock import patch as _patch

        from datajunction_server.config import SeedSetup

        patched_setup = SeedSetup(default_catalog_name="default")
        with (
            _patch(
                "datajunction_server.internal.nodes.get_settings",
            ) as mock_settings,
            _patch(
                "datajunction_server.database.catalog.get_settings",
            ) as mock_settings2,
        ):
            mock_settings.return_value.seed_setup = patched_setup
            mock_settings2.return_value.seed_setup = patched_setup
            response = await client_with_roads.patch(
                "/nodes/default.colors/",
                json={"description": "Updated color codes"},
            )
        assert response.status_code == 200

        # Verify the node now has the "default" catalog (from server default, not virtual fallback)
        response = await client_with_roads.get("/nodes/default.colors/")
        assert response.json()["catalog"]["name"] == "default"

    @pytest.mark.asyncio
    async def test_deleting_node(
        self,
        client_with_basic: AsyncClient,
    ):
        """
        Test deleting a node
        """
        # Delete a node
        response = await client_with_basic.delete("/nodes/basic.source.users/")
        assert response.status_code == 200
        # Check that then retrieving the node returns an error
        response = await client_with_basic.get("/nodes/basic.source.users/")
        assert response.status_code >= 400
        assert response.json() == {
            "message": "A node with name `basic.source.users` does not exist.",
            "errors": [],
            "warnings": [],
        }
        # All downstream nodes should be invalid
        expected_downstreams = [
            "basic.dimension.users",
            "basic.transform.country_agg",
            "basic.dimension.countries",
            "basic.num_users",
        ]
        for downstream in expected_downstreams:
            response = await client_with_basic.get(f"/nodes/{downstream}/")
            assert response.json()["status"] == NodeStatus.INVALID

            # The downstreams' status change should be recorded in their histories
            response = await client_with_basic.get(f"/history?node={downstream}")
            assert [
                (activity["pre"], activity["post"], activity["details"])
                for activity in response.json()
                if activity["activity_type"] == "status_change"
            ] == [
                (
                    {"status": "valid"},
                    {"status": "invalid"},
                    {"upstream_node": "basic.source.users"},
                ),
            ]

        # Trying to create the node again should work.
        response = await client_with_basic.post(
            "/nodes/source/",
            json={
                "name": "basic.source.users",
                "description": "A user table",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "full_name", "type": "string"},
                    {"name": "age", "type": "int"},
                    {"name": "country", "type": "string"},
                    {"name": "gender", "type": "string"},
                    {"name": "preferred_language", "type": "string"},
                    {"name": "secret_number", "type": "float"},
                    {"name": "created_at", "type": "timestamp"},
                    {"name": "post_processing_timestamp", "type": "timestamp"},
                ],
                "mode": "published",
                "catalog": "public",
                "schema_": "basic",
                "table": "dim_users",
            },
        )
        assert response.status_code in (200, 201)

        # The deletion action should be recorded in the node's history
        response = await client_with_basic.get("/history?node=basic.source.users")
        history = response.json()
        assert history == [
            {
                "id": mock.ANY,
                "entity_type": "node",
                "entity_name": "basic.source.users",
                "node": "basic.source.users",
                "activity_type": "restore",
                "user": "dj",
                "pre": {},
                "post": {},
                "details": {},
                "created_at": mock.ANY,
            },
            {
                "id": mock.ANY,
                "entity_type": "node",
                "entity_name": "basic.source.users",
                "node": "basic.source.users",
                "activity_type": "update",
                "user": "dj",
                "pre": {},
                "post": {},
                "details": {"version": "v2.0"},
                "created_at": mock.ANY,
            },
            {
                "activity_type": "delete",
                "node": "basic.source.users",
                "created_at": mock.ANY,
                "details": {},
                "entity_name": "basic.source.users",
                "entity_type": "node",
                "id": mock.ANY,
                "post": {},
                "pre": {},
                "user": "dj",
            },
            {
                "activity_type": "create",
                "node": "basic.source.users",
                "created_at": mock.ANY,
                "details": {},
                "entity_name": "basic.source.users",
                "entity_type": "node",
                "id": mock.ANY,
                "post": {},
                "pre": {},
                "user": "dj",
            },
        ]

    @pytest.mark.asyncio
    async def test_deleting_nonexistent_node_returns_404(
        self,
        client_with_basic: AsyncClient,
    ):
        """
        DELETE on an unknown node must return 404, not 500. Previously
        `deactivate_node` looked the node up without `raise_if_not_exists` and
        then dereferenced `None` on `node.deactivated_at`, producing an
        AttributeError 500.
        """
        response = await client_with_basic.delete("/nodes/basic.does_not_exist/")
        assert response.status_code == 404
        assert response.json()["message"] == (
            "A node with name `basic.does_not_exist` does not exist."
        )

        # And the same on a node that was already deleted.
        response = await client_with_basic.delete("/nodes/basic.source.users/")
        assert response.status_code == 200
        response = await client_with_basic.delete("/nodes/basic.source.users/")
        assert response.status_code == 404

    @pytest.mark.asyncio
    async def test_deleting_source_upstream_from_metric(
        self,
        client: AsyncClient,
    ):
        """
        Test deleting a source that's upstream from a metric.
        NOTE: Uses unique namespace to avoid conflicts with template database.
        """
        response = await client.post("/catalogs/", json={"name": "warehouse"})
        assert response.status_code in (200, 201, 409)  # May already exist in template
        response = await client.post("/namespaces/testdelsrc/")
        assert response.status_code in (200, 201, 409)  # May already exist in template
        response = await client.post(
            "/nodes/source/",
            json={
                "name": "testdelsrc.users",
                "description": "A user table",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "full_name", "type": "string"},
                    {"name": "age", "type": "int"},
                    {"name": "country", "type": "string"},
                    {"name": "gender", "type": "string"},
                    {"name": "preferred_language", "type": "string"},
                    {"name": "secret_number", "type": "float"},
                    {"name": "created_at", "type": "timestamp"},
                    {"name": "post_processing_timestamp", "type": "timestamp"},
                ],
                "mode": "published",
                "catalog": "warehouse",
                "schema_": "db",
                "table": "users",
            },
        )
        assert response.status_code in (200, 201)
        response = await client.post(
            "/nodes/metric/",
            json={
                "description": "Total number of users",
                "query": "SELECT COUNT(DISTINCT id) FROM testdelsrc.users",
                "mode": "published",
                "name": "testdelsrc.num_users",
            },
        )
        assert response.status_code in (200, 201)
        # Delete the source node
        response = await client.delete("/nodes/testdelsrc.users/")
        assert response.status_code in (200, 201)
        # The downstream metric should have an invalid status
        assert (await client.get("/nodes/testdelsrc.num_users/")).json()[
            "status"
        ] == NodeStatus.INVALID
        response = await client.get("/history?node=testdelsrc.num_users")
        assert [
            (activity["pre"], activity["post"], activity["details"])
            for activity in response.json()
            if activity["activity_type"] == "status_change"
        ] == [
            (
                {"status": "valid"},
                {"status": "invalid"},
                {"upstream_node": "testdelsrc.users"},
            ),
        ]

        # Restore the source node
        response = await client.post("/nodes/testdelsrc.users/restore/")
        assert response.status_code in (200, 201)
        # Retrieving the restored node should work
        response = await client.get("/nodes/testdelsrc.users/")
        assert response.status_code in (200, 201)
        # The downstream metric should have been changed to valid
        response = await client.get("/nodes/testdelsrc.num_users/")
        assert response.json()["status"] == NodeStatus.VALID
        # Check activity history of downstream metric
        response = await client.get("/history?node=testdelsrc.num_users")
        assert [
            (activity["pre"], activity["post"], activity["details"])
            for activity in response.json()
            if activity["activity_type"] == "status_change"
        ] == [
            (
                {"status": "invalid"},
                {"status": "valid"},
                {"upstream_node": "testdelsrc.users"},
            ),
            (
                {"status": "valid"},
                {"status": "invalid"},
                {"upstream_node": "testdelsrc.users"},
            ),
        ]

    @pytest.mark.asyncio
    async def test_deleting_transform_upstream_from_metric(
        self,
        client: AsyncClient,
    ):
        """
        Test deleting a transform that's upstream from a metric.
        NOTE: Uses unique namespace to avoid conflicts with template database.
        """
        response = await client.post("/catalogs/", json={"name": "warehouse"})
        assert response.status_code in (200, 201, 409)  # May already exist in template
        response = await client.post("/namespaces/testdeltr/")
        assert response.status_code in (200, 201, 409)  # May already exist in template
        response = await client.post(
            "/nodes/source/",
            json={
                "name": "testdeltr.users",
                "description": "A user table",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "full_name", "type": "string"},
                    {"name": "age", "type": "int"},
                    {"name": "country", "type": "string"},
                    {"name": "gender", "type": "string"},
                    {"name": "preferred_language", "type": "string"},
                    {"name": "secret_number", "type": "float"},
                    {"name": "created_at", "type": "timestamp"},
                    {"name": "post_processing_timestamp", "type": "timestamp"},
                ],
                "mode": "published",
                "catalog": "warehouse",
                "schema_": "db",
                "table": "users",
            },
        )
        assert response.status_code in (200, 201, 409)  # May already exist in template
        response = await client.post(
            "/nodes/transform/",
            json={
                "name": "testdeltr.us_users",
                "description": "US users",
                "query": """
                    SELECT
                    id,
                    full_name,
                    age,
                    country,
                    gender,
                    preferred_language,
                    secret_number,
                    created_at,
                    post_processing_timestamp
                    FROM testdeltr.users
                    WHERE country = 'US'
                """,
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201)
        response = await client.post(
            "/nodes/metric/",
            json={
                "description": "Total number of US users",
                "query": "SELECT COUNT(DISTINCT id) FROM testdeltr.us_users",
                "mode": "published",
                "name": "testdeltr.num_us_users",
            },
        )
        assert response.status_code in (200, 201)
        # Create an invalid draft downstream node
        # so we can test that it stays invalid
        # when the upstream node is restored
        response = await client.post(
            "/nodes/metric/",
            json={
                "description": "An invalid node downstream of testdeltr.us_users",
                "query": "SELECT COUNT(DISTINCT non_existent_column) FROM testdeltr.us_users",
                "mode": "draft",
                "name": "testdeltr.invalid_metric",
            },
        )
        assert response.status_code in (200, 201)
        response = await client.get("/nodes/testdeltr.invalid_metric/")
        assert response.status_code in (200, 201)
        assert response.json()["status"] == NodeStatus.INVALID
        # Delete the transform node
        response = await client.delete("/nodes/testdeltr.us_users/")
        assert response.status_code in (200, 201)
        # Retrieving the deleted node should respond that the node doesn't exist
        assert (await client.get("/nodes/testdeltr.us_users/")).json()["message"] == (
            "A node with name `testdeltr.us_users` does not exist."
        )
        # The downstream metrics should have an invalid status
        assert (await client.get("/nodes/testdeltr.num_us_users/")).json()[
            "status"
        ] == NodeStatus.INVALID
        assert (await client.get("/nodes/testdeltr.invalid_metric/")).json()[
            "status"
        ] == NodeStatus.INVALID

        # Check history of downstream metrics
        response = await client.get("/history?node=testdeltr.num_us_users")
        assert [
            (activity["pre"], activity["post"], activity["details"])
            for activity in response.json()
            if activity["activity_type"] == "status_change"
        ] == [
            (
                {"status": "valid"},
                {"status": "invalid"},
                {"upstream_node": "testdeltr.us_users"},
            ),
        ]
        # No change recorded here because the metric was already invalid
        response = await client.get("/history?node=testdeltr.invalid_metric")
        assert [
            (activity["pre"], activity["post"])
            for activity in response.json()
            if activity["activity_type"] == "status_change"
        ] == []

        # Restore the transform node
        response = await client.post("/nodes/testdeltr.us_users/restore/")
        assert response.status_code in (200, 201)
        # Retrieving the restored node should work
        response = await client.get("/nodes/testdeltr.us_users/")
        assert response.status_code in (200, 201)
        # Check history of the restored node
        response = await client.get("/history?node=testdeltr.us_users")
        history = response.json()
        assert [
            (activity["activity_type"], activity["entity_type"]) for activity in history
        ] == [("restore", "node"), ("delete", "node"), ("create", "node")]

        # This downstream metric should have been changed to valid
        response = await client.get("/nodes/testdeltr.num_us_users/")
        assert response.json()["status"] == NodeStatus.VALID
        # Check history of downstream metric
        response = await client.get("/history?node=testdeltr.num_us_users")
        assert [
            (activity["pre"], activity["post"], activity["details"])
            for activity in response.json()
            if activity["activity_type"] == "status_change"
        ] == [
            (
                {"status": "invalid"},
                {"status": "valid"},
                {"upstream_node": "testdeltr.us_users"},
            ),
            (
                {"status": "valid"},
                {"status": "invalid"},
                {"upstream_node": "testdeltr.us_users"},
            ),
        ]

        # The other downstream metric should have remained invalid
        response = await client.get("/nodes/testdeltr.invalid_metric/")
        assert response.json()["status"] == NodeStatus.INVALID
        # Check history of downstream metric
        response = await client.get("/history?node=testdeltr.invalid_metric")
        assert [
            (activity["pre"], activity["post"])
            for activity in response.json()
            if activity["activity_type"] == "status_change"
        ] == []

    @pytest.mark.asyncio
    async def test_deleting_linked_dimension(
        self,
        client: AsyncClient,
    ):
        """
        Test deleting a dimension that's linked to columns on other nodes
        """
        response = await client.post("/catalogs/", json={"name": "warehouse"})
        assert response.status_code in (200, 201, 409)  # May already exist in template
        response = await client.post("/namespaces/testdld/")
        assert response.status_code in (200, 201, 409)  # May already exist in template
        response = await client.post(
            "/nodes/source/",
            json={
                "name": "testdld.users",
                "description": "A user table",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "full_name", "type": "string"},
                    {"name": "age", "type": "int"},
                    {"name": "country", "type": "string"},
                    {"name": "gender", "type": "string"},
                    {"name": "preferred_language", "type": "string"},
                    {"name": "secret_number", "type": "float"},
                    {"name": "created_at", "type": "timestamp"},
                    {"name": "post_processing_timestamp", "type": "timestamp"},
                ],
                "mode": "published",
                "catalog": "warehouse",
                "schema_": "db",
                "table": "users",
            },
        )
        assert response.status_code in (200, 201, 409)  # May already exist in template
        response = await client.post(
            "/nodes/dimension/",
            json={
                "name": "testdld.us_users",
                "description": "US users",
                "query": """
                    SELECT
                    id,
                    full_name,
                    age,
                    country,
                    gender,
                    preferred_language,
                    secret_number,
                    created_at,
                    post_processing_timestamp
                    FROM testdld.users
                    WHERE country = 'US'
                """,
                "primary_key": ["id"],
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201)
        response = await client.post(
            "/nodes/source/",
            json={
                "name": "testdld.messages",
                "description": "A table of user messages",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "user_id", "type": "int"},
                    {"name": "message", "type": "int"},
                    {"name": "posted_at", "type": "timestamp"},
                ],
                "mode": "published",
                "catalog": "warehouse",
                "schema_": "db",
                "table": "messages",
            },
        )
        assert response.status_code in (200, 201)
        # Create a metric on the source node
        response = await client.post(
            "/nodes/metric/",
            json={
                "description": "Total number of user messages",
                "query": "SELECT COUNT(DISTINCT id) FROM testdld.messages",
                "mode": "published",
                "name": "testdld.num_messages",
            },
        )
        assert response.status_code in (200, 201)

        # Create a metric on the source node w/ bound dimensions
        response = await client.post(
            "/nodes/metric/",
            json={
                "description": "Total number of user messages by id",
                "query": "SELECT COUNT(DISTINCT id) FROM testdld.messages",
                "mode": "published",
                "name": "testdld.num_messages_id",
                "required_dimensions": ["user_id"],
            },
        )
        assert response.status_code in (200, 201)

        # Create a metric w/ bound dimensions that to not exist
        with pytest.raises(Exception) as exc:
            response = await client.post(
                "/nodes/metric/",
                json={
                    "description": "Total number of user messages by id",
                    "query": "SELECT COUNT(DISTINCT id) FROM testdld.messages",
                    "mode": "published",
                    "name": "testdld.num_messages_id",
                    "required_dimensions": ["testdld.nothin.id"],
                },
            )
            assert "required dimensions that are not on parent nodes" in str(exc)

        # Create a metric on the source node w/ an invalid bound dimension
        response = await client.post(
            "/nodes/metric/",
            json={
                "description": "Total number of user messages by id",
                "query": "SELECT COUNT(DISTINCT id) FROM testdld.messages",
                "mode": "published",
                "name": "testdld.num_messages_id_invalid_dimension",
                "required_dimensions": ["testdld.messages.foo"],
            },
        )
        assert response.status_code == 422
        assert response.json() == {
            "message": "Node definition contains references to "
            "columns as required dimensions that are not on parent nodes.",
            "errors": [
                {
                    "code": "INVALID_COLUMN",
                    "message": "Node definition contains references to columns "
                    "as required dimensions that are not on parent nodes.",
                    "debug": {"invalid_required_dimensions": ["testdld.messages.foo"]},
                    "context": "",
                },
            ],
            "warnings": [],
        }

        # Link the dimension to a column on the source node
        response = await client.post(
            "/nodes/testdld.messages/columns/user_id/"
            "?dimension=testdld.us_users&dimension_column=id",
        )
        assert response.status_code in (200, 201)
        # The dimension's attributes should now be available to the metric
        response = await client.get("/metrics/testdld.num_messages/")
        assert response.status_code in (200, 201)
        assert response.json()["dimensions"] == [
            {
                "name": "testdld.us_users.age",
                "node_display_name": "Us Users",
                "column_display_name": "Age",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "int",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.country",
                "node_display_name": "Us Users",
                "column_display_name": "Country",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "string",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.created_at",
                "node_display_name": "Us Users",
                "column_display_name": "Created At",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "timestamp",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.full_name",
                "node_display_name": "Us Users",
                "column_display_name": "Full Name",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "string",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.gender",
                "node_display_name": "Us Users",
                "column_display_name": "Gender",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "string",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.id",
                "node_display_name": "Us Users",
                "column_display_name": "Id",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "int",
                "filter_only": False,
                "properties": ["primary_key"],
            },
            {
                "name": "testdld.us_users.post_processing_timestamp",
                "node_display_name": "Us Users",
                "column_display_name": "Post Processing Timestamp",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "timestamp",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.preferred_language",
                "node_display_name": "Us Users",
                "column_display_name": "Preferred Language",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "string",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.secret_number",
                "node_display_name": "Us Users",
                "column_display_name": "Secret Number",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "float",
                "filter_only": False,
                "properties": [],
            },
        ]

        # Check history of the node with column dimension link
        response = await client.get(
            "/history?node=testdld.messages",
        )
        history = response.json()
        assert [
            (activity["activity_type"], activity["entity_type"]) for activity in history
        ] == [("create", "link"), ("create", "node")]

        # Delete the dimension node
        response = await client.delete("/nodes/testdld.us_users/")
        assert response.status_code in (200, 201)
        # Retrieving the deleted node should respond that the node doesn't exist
        assert (await client.get("/nodes/testdld.us_users/")).json()["message"] == (
            "A node with name `testdld.us_users` does not exist."
        )
        # The deleted dimension's attributes should no longer be available to the metric
        response = await client.get("/metrics/testdld.num_messages/")
        assert response.status_code in (200, 201)
        assert [] == response.json()["dimensions"]
        # The metric should still be VALID
        response = await client.get("/nodes/testdld.num_messages/")
        assert response.json()["status"] == NodeStatus.VALID
        # Restore the dimension node
        response = await client.post("/nodes/testdld.us_users/restore/")
        assert response.status_code in (200, 201)
        # Retrieving the restored node should work
        response = await client.get("/nodes/testdld.us_users/")
        assert response.status_code in (200, 201)
        # The dimension's attributes should now once again show for the linked metric
        response = await client.get("/metrics/testdld.num_messages/")
        assert response.status_code in (200, 201)
        assert response.json()["dimensions"] == [
            {
                "name": "testdld.us_users.age",
                "node_display_name": "Us Users",
                "column_display_name": "Age",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "int",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.country",
                "node_display_name": "Us Users",
                "column_display_name": "Country",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "string",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.created_at",
                "node_display_name": "Us Users",
                "column_display_name": "Created At",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "timestamp",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.full_name",
                "node_display_name": "Us Users",
                "column_display_name": "Full Name",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "string",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.gender",
                "node_display_name": "Us Users",
                "column_display_name": "Gender",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "string",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.id",
                "node_display_name": "Us Users",
                "column_display_name": "Id",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "int",
                "filter_only": False,
                "properties": ["primary_key"],
            },
            {
                "name": "testdld.us_users.post_processing_timestamp",
                "node_display_name": "Us Users",
                "column_display_name": "Post Processing Timestamp",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "timestamp",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.preferred_language",
                "node_display_name": "Us Users",
                "column_display_name": "Preferred Language",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "string",
                "filter_only": False,
                "properties": [],
            },
            {
                "name": "testdld.us_users.secret_number",
                "node_display_name": "Us Users",
                "column_display_name": "Secret Number",
                "node_name": "testdld.us_users",
                "path": ["testdld.messages"],
                "type": "float",
                "filter_only": False,
                "properties": [],
            },
        ]
        # The metric should still be VALID
        response = await client.get("/nodes/testdld.num_messages/")
        assert response.json()["status"] == NodeStatus.VALID

    @pytest.mark.asyncio
    async def test_restoring_an_already_active_node(
        self,
        client: AsyncClient,
    ):
        """
        Test raising when restoring an already active node
        """
        response = await client.post("/catalogs/", json={"name": "warehouse"})
        assert response.status_code in (200, 201, 409)  # May already exist in template
        response = await client.post("/namespaces/default/")
        assert response.status_code in (200, 201, 409)  # May already exist in template
        response = await client.post(
            "/nodes/source/",
            json={
                "name": "default.users",
                "description": "A user table",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "full_name", "type": "string"},
                    {"name": "age", "type": "int"},
                    {"name": "country", "type": "string"},
                    {"name": "gender", "type": "string"},
                    {"name": "preferred_language", "type": "string"},
                    {"name": "secret_number", "type": "float"},
                    {"name": "created_at", "type": "timestamp"},
                    {"name": "post_processing_timestamp", "type": "timestamp"},
                ],
                "mode": "published",
                "catalog": "warehouse",
                "schema_": "db",
                "table": "users",
            },
        )
        assert response.status_code in (200, 201, 409)  # May already exist in template
        response = await client.post("/nodes/default.users/restore/")
        assert response.status_code == 400
        assert response.json() == {
            "message": "Cannot restore `default.users`, node already active.",
            "errors": [],
            "warnings": [],
        }

    @pytest.mark.asyncio
    async def test_restore_node_with_downstream_cube(
        self,
        client_with_roads: AsyncClient,
    ):
        """
        Test restoring a node that has a downstream cube.
        This tests the fix for the greenlet_spawn async lazy-loading issue
        when accessing cube_element.node_revision during node restoration.
        """
        # Create a cube that depends on some metrics and dimensions
        response = await client_with_roads.post(
            "/nodes/cube/",
            json={
                "metrics": ["default.num_repair_orders", "default.avg_repair_price"],
                "dimensions": [
                    "default.hard_hat.country",
                    "default.dispatcher.company_name",
                ],
                "description": "Cube for testing restore",
                "mode": "published",
                "name": "default.test_restore_cube",
            },
        )
        assert response.status_code == 201

        # Verify the cube is valid
        response = await client_with_roads.get("/nodes/default.test_restore_cube/")
        assert response.json()["status"] == NodeStatus.VALID

        # Deactivate a node that's upstream of the cube's metrics
        # (repair_orders_fact is upstream of num_repair_orders and avg_repair_price)
        response = await client_with_roads.delete("/nodes/default.repair_orders_fact/")
        assert response.status_code == 200

        # Verify the cube became invalid
        response = await client_with_roads.get("/nodes/default.test_restore_cube/")
        assert response.json()["status"] == NodeStatus.INVALID

        # Restore the upstream node - this is where the greenlet_spawn bug would occur
        response = await client_with_roads.post(
            "/nodes/default.repair_orders_fact/restore/",
        )
        assert response.status_code in (200, 201)

        # Verify the cube is valid again after restore
        response = await client_with_roads.get("/nodes/default.test_restore_cube/")
        assert response.json()["status"] == NodeStatus.VALID

        # Clean up
        response = await client_with_roads.delete("/nodes/default.test_restore_cube/")
        assert response.status_code == 200

    async def verify_complete_hard_delete(
        self,
        session: AsyncSession,
        client_with_roads: AsyncClient,
        node_name: str,
    ):
        """
        Verify that after hard deleting a node, all node revisions and node relationship
        references are removed.
        """
        # Record its upstream nodes
        upstream_names = [
            node.name for node in await get_upstream_nodes(session, node_name=node_name)
        ]

        # Hard delete the node
        response = await client_with_roads.delete(f"/nodes/{node_name}/hard/")
        assert response.status_code in (200, 201)

        # Expire all cached objects in the session to avoid stale references
        # This is needed because the HTTP delete uses a different session which
        # cascade deletes related objects that may be cached in this session
        session.expire_all()

        # Check that all revisions (and their relations) for the node have been deleted
        nodes = (
            (await session.execute(select(Node).where(Node.name == node_name)))
            .unique()
            .scalars()
            .all()
        )
        revisions = (
            (
                await session.execute(
                    select(NodeRevision).where(NodeRevision.name == node_name),
                )
            )
            .unique()
            .scalars()
            .all()
        )
        relations = (
            (
                await session.execute(
                    select(NodeRelationship).where(
                        NodeRelationship.child_id.in_(  # type: ignore
                            [rev.id for rev in revisions],
                        ),
                    ),
                )
            )
            .unique()
            .scalars()
            .all()
        )
        assert nodes == []
        assert revisions == []
        assert relations == []

        # Check that upstreams and downstreams of the node still remain
        upstreams = (
            (
                await session.execute(
                    select(Node).where(
                        Node.name.in_(upstream_names),  # type: ignore
                    ),
                )
            )
            .unique()
            .scalars()
            .all()
        )
        assert len(upstreams) == len(upstream_names)

    @pytest.mark.asyncio
    async def test_hard_deleting_node_with_versions(
        self,
        client_with_roads: AsyncClient,
        session: AsyncSession,
    ):
        """
        Test that hard deleting a node will remove all previous node revisions.
        """
        # Create a few revisions for the `default.repair_order` dimension
        await client_with_roads.patch(
            "/nodes/default.repair_order/",
            json={"query": """SELECT repair_order_id FROM default.repair_orders"""},
        )
        await client_with_roads.patch(
            "/nodes/default.repair_order/",
            json={
                "query": """SELECT
                        repair_order_id,
                        municipality_id,
                        hard_hat_id,
                        order_date,
                        required_date,
                        dispatched_date,
                        dispatcher_id
                        FROM default.repair_orders""",
            },
        )
        response = await client_with_roads.get("/nodes/default.repair_order")
        assert response.json()["version"] == "v3.0"

        # Hard delete all nodes and verify after each delete
        default_nodes = (await client_with_roads.get("/namespaces/default/")).json()
        for node_name in default_nodes:
            await self.verify_complete_hard_delete(
                session,
                client_with_roads,
                node_name["name"],
            )

        # Check that all nodes under the `default` namespace and their revisions have been deleted
        nodes = (
            (await session.execute(select(Node).where(Node.namespace == "default")))
            .unique()
            .scalars()
            .all()
        )
        assert len(nodes) == 0

        revisions = (
            (
                await session.execute(
                    select(NodeRevision).where(
                        NodeRevision.name.like("default%"),  # type: ignore
                    ),
                )
            )
            .unique()
            .scalars()
            .all()
        )
        assert len(revisions) == 0

    @pytest.mark.asyncio
    async def test_hard_deleting_a_node(
        self,
        client_with_roads: AsyncClient,
    ):
        """
        Test raising when restoring an already active node
        """
        # Hard deleting a source node causes downstream nodes to become invalid
        response = await client_with_roads.delete("/nodes/default.repair_orders/hard/")
        assert response.status_code in (200, 201)
        data = response.json()
        data["impact"] = sorted(data["impact"], key=lambda x: x["name"])
        assert data == {
            "impact": [
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.avg_repair_order_discounts",
                    "status": "invalid",
                },
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.avg_repair_price",
                    "status": "invalid",
                },
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.avg_time_to_dispatch",
                    "status": "invalid",
                },
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.discounted_orders_rate",
                    "status": "invalid",
                },
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.num_repair_orders",
                    "status": "invalid",
                },
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.num_unique_hard_hats_approx",
                    "status": "invalid",
                },
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.regional_level_agg",
                    "status": "invalid",
                },
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.regional_repair_efficiency",
                    "status": "invalid",
                },
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.repair_order",
                    "status": "invalid",
                },
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.repair_orders_fact",
                    "status": "invalid",
                },
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.total_repair_cost",
                    "status": "invalid",
                },
                {
                    "effect": "downstream node is now invalid",
                    "name": "default.total_repair_order_discounts",
                    "status": "invalid",
                },
            ],
            "message": "The node `default.repair_orders` has been completely removed.",
        }

        # Hard deleting a dimension creates broken links
        response = await client_with_roads.delete("/nodes/default.repair_order/hard/")
        assert response.status_code in (200, 201)
        data = response.json()
        assert sorted(data["impact"], key=lambda x: x["name"]) == sorted(
            [
                {
                    "effect": "broken link",
                    "name": "default.repair_order_details",
                    "status": "valid",
                },
            ],
            key=lambda x: x["name"],
        )
        assert (
            data["message"]
            == "The node `default.repair_order` has been completely removed."
        )

        # Hard deleting an unlinked node has no impact
        response = await client_with_roads.delete(
            "/nodes/default.regional_repair_efficiency/hard/",
        )
        assert response.status_code in (200, 201)
        assert response.json() == {
            "message": "The node `default.regional_repair_efficiency` has been completely removed.",
            "impact": [],
        }

        # Hard delete a metric
        response = await client_with_roads.delete(
            "/nodes/default.avg_repair_order_discounts/hard/",
        )
        assert response.status_code in (200, 201)
        assert response.json() == {
            "message": "The node `default.avg_repair_order_discounts` has been completely removed.",
            "impact": [],
        }

    @pytest.mark.asyncio
    async def test_register_table_without_query_service(
        self,
        client: AsyncClient,
    ):
        """
        Trying to register a table without a query service set up should fail.
        """
        response = await client.post("/register/table/foo/bar/baz/")
        data = response.json()
        assert data["message"] == (
            "Registering tables or views requires that a query "
            "service is configured for columns inference"
        )
        assert response.status_code == 500

    @pytest.mark.asyncio
    async def test_register_view_without_query_service(
        self,
        client: AsyncClient,
    ):
        """
        Trying to register a view without a query service set up should fail.
        """
        response = await client.post(
            "/register/view/foo/bar/baz/?query=SELECT+1&replace=True",
        )
        data = response.json()
        assert data["message"] == (
            "Registering tables or views requires that a query "
            "service is configured for columns inference"
        )
        assert response.status_code == 500

    @pytest.mark.asyncio
    async def test_register_view_with_query_service(
        self,
        module__client_with_basic,
    ):
        """
        Registering a view with a query service set up should succeed.
        """
        await module__client_with_basic.get("/catalogs")
        response = await module__client_with_basic.post(
            "/register/view/public/main/view_foo?query=SELECT+1+AS+one+,+'two'+AS+two",
        )
        data = response.json()
        assert data["name"] == "source.public.main.view_foo"
        assert data["type"] == "source"
        assert data["display_name"] == "source.public.main.view_foo"
        assert data["version"] == "v1.0"
        assert data["status"] == "valid"
        assert data["mode"] == "published"
        assert data["catalog"]["name"] == "public"
        assert data["schema_"] == "main"
        assert data["table"] == "view_foo"
        assert data["columns"] == [
            {
                "name": "one",
                "type": "int",
                "display_name": "One",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
            {
                "name": "two",
                "type": "string",
                "display_name": "Two",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
        ]
        assert response.status_code == 201

    @pytest.mark.asyncio
    async def test_register_table_denies_before_creating_namespace(
        self,
        module__client_with_basic,
        mocker,
    ):
        """
        A caller without WRITE must be denied *before* the namespace is created or
        reactivated (regression: register_table used to mutate then check).
        """
        mocker.patch(
            VALIDATOR_AUTH_SERVICE,
            deny(ResourceAction.WRITE),
        )
        response = await module__client_with_basic.post(
            "/register/table/public/denied_reg/widgets/",
        )
        assert response.status_code == 403
        assert "Access denied" in response.json()["message"]

        # The namespace must not have been created (mutation must not precede auth).
        namespaces = await module__client_with_basic.get("/namespaces/")
        assert "source.public.denied_reg" not in namespaces.text

    async def test_create_source_node_with_query_service(
        self,
        module__client_with_basic,
    ):
        """
        Creating a source node without columns but with a query service set should
        result in the source node columns being inferred via the query service.
        """
        response = await module__client_with_basic.post(
            "/register/table/public/basic/comments/",
        )
        data = response.json()
        assert data["name"] == "source.public.basic.comments"
        assert data["type"] == "source"
        assert data["display_name"] == "source.public.basic.comments"
        assert data["version"] == "v1.0"
        assert data["status"] == "valid"
        assert data["mode"] == "published"
        assert data["catalog"]["name"] == "public"
        assert data["schema_"] == "basic"
        assert data["table"] == "comments"
        assert data["owners"] == [{"username": "dj"}]
        assert data["columns"] == [
            {
                "name": "id",
                "type": "int",
                "display_name": "Id",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
            {
                "name": "user_id",
                "type": "int",
                "display_name": "User Id",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
            {
                "name": "timestamp",
                "type": "timestamp",
                "display_name": "Timestamp",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
            {
                "name": "text",
                "type": "string",
                "display_name": "Text",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
        ]
        assert response.status_code == 201

        response = await module__client_with_basic.post(
            "/register/table/public/basic/comments/?source_node_namespace=default",
        )
        data = response.json()
        assert data["name"] == "default.public.basic.comments"

    @pytest.mark.asyncio
    async def test_patch_source_node_to_yaml_managed(
        self,
        module__client_with_basic,
    ):
        """
        PATCH ``missing_table=True`` on an existing warehouse-tracked source
        flips it to YAML-managed. Subsequent /refresh/ calls then short-circuit
        instead of overwriting the YAML-declared columns.
        """
        # Create a warehouse-tracked source (missing_table defaults to False).
        create = await module__client_with_basic.post(
            "/nodes/source/",
            json={
                "name": "basic.source.convert_target",
                "description": "Source we'll later flip to YAML-managed",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "label", "type": "string"},
                ],
                "mode": "published",
                "catalog": "public",
                "schema_": "basic",
                "table": "convert_target",
            },
        )
        assert create.status_code in (200, 201), create.json()
        assert create.json()["missing_table"] is False

        # Convert: flip missing_table to True via PATCH.
        patch = await module__client_with_basic.patch(
            "/nodes/basic.source.convert_target/",
            json={"missing_table": True},
        )
        assert patch.status_code == 200, patch.json()
        assert patch.json()["missing_table"] is True

        # Round-trip: GET should reflect the new flag.
        fetched = await module__client_with_basic.get(
            "/nodes/basic.source.convert_target/",
        )
        assert fetched.json()["missing_table"] is True

    @pytest.mark.asyncio
    async def test_create_source_node_with_missing_table(
        self,
        module__client_with_basic,
    ):
        """
        ``missing_table=True`` in the create payload is honored on the new node.

        Use case: YAML-managed sources where the column list is the source of
        truth and DJ shouldn't introspect the warehouse. Setting the flag at
        create time keeps the node out of the auto-refresh self-rewrite loop.
        """
        response = await module__client_with_basic.post(
            "/nodes/source/",
            json={
                "name": "basic.source.yaml_managed",
                "description": "YAML-managed source with no real warehouse table",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "label", "type": "string"},
                ],
                "mode": "published",
                "catalog": "public",
                "schema_": "basic",
                "table": "yaml_managed",
                "missing_table": True,
            },
        )
        assert response.status_code in (200, 201), response.json()
        data = response.json()
        assert data["missing_table"] is True
        assert [c["name"] for c in data["columns"]] == ["id", "label"]

    @pytest.mark.asyncio
    async def test_refresh_source_node(
        self,
        module__client_with_roads,
    ):
        """
        Refresh a source node with a query service
        """
        custom_client = module__client_with_roads
        response = await custom_client.post(
            "/nodes/default.repair_orders/refresh/",
        )
        data = response.json()

        # Columns have changed, so the new node revision should be bumped to a new
        # version with an additional `ratings` column. Existing dimension links remain
        new_columns = [
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Repair Order Id",
                "name": "repair_order_id",
                "type": "int",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Municipality Id",
                "name": "municipality_id",
                "type": "string",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Hard Hat Id",
                "name": "hard_hat_id",
                "type": "int",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Order Date",
                "name": "order_date",
                "type": "timestamp",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Required Date",
                "name": "required_date",
                "type": "timestamp",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Dispatched Date",
                "name": "dispatched_date",
                "type": "timestamp",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Dispatcher Id",
                "name": "dispatcher_id",
                "type": "int",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Rating",
                "name": "rating",
                "type": "int",
                "partition": None,
                "unit": None,
            },
        ]

        assert data["version"] == "v2.0"
        assert data["columns"] == new_columns
        assert response.status_code == 201

        response = await custom_client.get("/history?node=default.repair_orders")
        history = response.json()
        assert [
            (activity["activity_type"], activity["entity_type"]) for activity in history
        ] == [
            ("refresh", "node"),
            ("create", "link"),
            ("create", "link"),
            ("create", "node"),
        ]

        # Refresh it again, but this time no columns will have changed so
        # verify that the node revision stays the same
        response = await custom_client.post(
            "/nodes/default.repair_orders/refresh/",
        )
        data_second = response.json()
        assert data_second["version"] == "v2.0"
        assert data_second["node_revision_id"] == data["node_revision_id"]
        assert data_second["columns"] == new_columns

        # The refreshed source node should retain the existing dimension links
        response = await custom_client.get("/nodes/default.repair_orders")
        assert response.json()["dimension_links"] == [
            {
                "dimension": {"name": "default.repair_order"},
                "foreign_keys": {
                    "default.repair_orders.repair_order_id": "default.repair_order.repair_order_id",
                },
                "join_cardinality": "many_to_one",
                "join_sql": "default.repair_orders.repair_order_id = "
                "default.repair_order.repair_order_id",
                "join_type": "inner",
                "role": None,
                "default_value": None,
                "default_values": None,
                "spark_hints": None,
            },
            {
                "dimension": {"name": "default.dispatcher"},
                "foreign_keys": {
                    "default.repair_orders.dispatcher_id": "default.dispatcher.dispatcher_id",
                },
                "join_cardinality": "many_to_one",
                "join_sql": "default.repair_orders.dispatcher_id = "
                "default.dispatcher.dispatcher_id",
                "join_type": "inner",
                "role": None,
                "default_value": None,
                "default_values": None,
                "spark_hints": None,
            },
        ]

    @pytest.mark.asyncio
    async def test_refresh_source_node_with_problems(
        self,
        module__client_with_roads,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """
        Refresh a source node with a query service and find that no columns are returned.
        """
        response = await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        data = response.json()

        the_good_columns = await module__query_service_client.get_columns_for_table(
            "default",
            "roads",
            "repair_orders",
            request_headers={},
        )

        # Columns have changed, so the new node revision should be bumped to a new version
        assert data["version"] == "v2.0"
        assert len(data["columns"]) == 8
        assert response.status_code == 201
        assert data["status"] == "valid"
        assert data["missing_table"] is False

        response = await module__client_with_roads.get(
            "/history?node=default.repair_orders",
        )
        history = response.json()
        assert [
            (activity["activity_type"], activity["entity_type"]) for activity in history
        ] == [
            ("refresh", "node"),
            ("create", "link"),
            ("create", "link"),
            ("create", "node"),
        ]

        # Refresh it again, but this time no columns are found
        async def _empty_columns_async(*args, **kwargs):
            return []

        mocker.patch.object(
            module__query_service_client,
            "get_columns_for_table",
            _empty_columns_async,
        )
        response = await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        data_new = response.json()
        assert data_new["version"] == "v3.0"
        assert data_new["node_revision_id"] != data["node_revision_id"]
        assert len(data_new["columns"]) == 8
        assert data_new["status"] == "valid"
        assert data_new["missing_table"] is True

        # Refresh it again, but this time the table is missing
        data = data_new

        async def _missing_table_async(*args, **kwargs):
            raise DJDoesNotExistException(message="Table not found: foo.bar.baz")

        mocker.patch.object(
            module__query_service_client,
            "get_columns_for_table",
            _missing_table_async,
        )
        response = await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        data_new = response.json()
        assert data_new["version"] == "v3.0"
        assert data_new["node_revision_id"] == data["node_revision_id"]
        assert len(data_new["columns"]) == 8
        assert data_new["status"] == "valid"
        assert data_new["missing_table"] is True

        # Refresh it again, table is still missing
        data = data_new
        response = await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        data_new = response.json()
        assert data_new["version"] == "v3.0"
        assert data_new["node_revision_id"] == data["node_revision_id"]
        assert len(data_new["columns"]) == 8
        assert data_new["status"] == "valid"
        assert data_new["missing_table"] is True

        # Refresh it again, back to normal state
        data = data_new

        async def _good_columns_async(*args, **kwargs):
            return the_good_columns

        mocker.patch.object(
            module__query_service_client,
            "get_columns_for_table",
            _good_columns_async,
        )
        response = await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        data_new = response.json()
        assert data_new["version"] == "v4.0"
        assert data_new["node_revision_id"] != data["node_revision_id"]
        assert len(data_new["columns"]) == 8
        assert data_new["status"] == "valid"
        assert data_new["missing_table"] is False

    @pytest.mark.asyncio
    async def test_refresh_source_node_with_query(
        self,
        module__client_with_roads,
    ):
        """
        Refresh a source node based on a view.
        """
        custom_client = module__client_with_roads
        response = await custom_client.post(
            "/nodes/default.repair_orders_view/refresh/",
        )
        data = response.json()

        # Columns have changed, so the new node revision should be bumped to a new
        # version with an additional `ratings` column. Existing dimension links remain
        new_columns = [
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Repair Order Id",
                "name": "repair_order_id",
                "type": "int",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Municipality Id",
                "name": "municipality_id",
                "type": "string",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Hard Hat Id",
                "name": "hard_hat_id",
                "type": "int",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Order Date",
                "name": "order_date",
                "type": "timestamp",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Required Date",
                "name": "required_date",
                "type": "timestamp",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Dispatched Date",
                "name": "dispatched_date",
                "type": "timestamp",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Dispatcher Id",
                "name": "dispatcher_id",
                "type": "int",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Rating",
                "name": "rating",
                "type": "int",
                "partition": None,
                "unit": None,
            },
        ]

        assert data["version"] == "v2.0"
        assert data["columns"] == new_columns
        assert response.status_code == 201

        response = await custom_client.get("/history?node=default.repair_orders_view")
        history = response.json()
        assert [
            (activity["activity_type"], activity["entity_type"]) for activity in history
        ] == [
            ("refresh", "node"),
            ("create", "node"),
        ]

    @pytest.mark.asyncio
    async def test_refresh_sets_owner_from_table(
        self,
        module__client_with_roads,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """An owner reported by the query service becomes the node's only owner."""
        columns = await module__query_service_client.get_columns_for_table(
            "default",
            "roads",
            "repair_orders",
            request_headers={},
        )

        async def _with_owner(*args, **kwargs):
            return TableMetadata(
                columns=columns,
                owner=TableOwner(
                    username="owner@example.com",
                    full_name="Example Owner",
                ),
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _with_owner,
        )
        before = (
            await module__client_with_roads.get("/nodes/default.repair_orders/")
        ).json()
        response = await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        assert response.status_code in (200, 201)

        after = (
            await module__client_with_roads.get("/nodes/default.repair_orders/")
        ).json()
        assert after["owners"] == [{"username": "owner@example.com"}]
        # The columns are unchanged, so this is an ownership-only refresh: owners
        # live on Node rather than NodeRevision, so no revision may be forked.
        assert after["version"] == before["version"]
        assert after["node_revision_id"] == before["node_revision_id"]

        # The change is recorded, naming both the old and the new owners
        history = (
            await module__client_with_roads.get(
                "/history?node=default.repair_orders",
            )
        ).json()
        assert history[0]["details"] == {
            "old_owners": ["dj"],
            "new_owners": ["owner@example.com"],
        }
        assert history[0]["activity_type"] == "update"

    @pytest.mark.asyncio
    async def test_refresh_with_no_owner_leaves_owners_untouched(
        self,
        module__client_with_roads,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """owner=None must never clear an existing owner."""
        columns = await module__query_service_client.get_columns_for_table(
            "default",
            "roads",
            "repair_orders",
            request_headers={},
        )

        async def _without_owner(*args, **kwargs):
            return TableMetadata(columns=columns, owner=None)

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _without_owner,
        )
        before = (
            await module__client_with_roads.get("/nodes/default.repair_orders/")
        ).json()
        assert before["owners"] == [{"username": "owner@example.com"}]

        await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        after = (
            await module__client_with_roads.get("/nodes/default.repair_orders/")
        ).json()
        assert after["owners"] == before["owners"]
        assert after["version"] == before["version"]

    @pytest.mark.asyncio
    async def test_refresh_repeating_the_same_owner_is_a_noop(
        self,
        module__client_with_roads,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """Refreshing with the owner the node already has records no history."""
        columns = await module__query_service_client.get_columns_for_table(
            "default",
            "roads",
            "repair_orders",
            request_headers={},
        )

        async def _same_owner(*args, **kwargs):
            return TableMetadata(
                columns=columns,
                owner=TableOwner(
                    username="owner@example.com",
                    display_name="Example Owner",
                ),
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _same_owner,
        )
        before = (
            await module__client_with_roads.get(
                "/history?node=default.repair_orders",
            )
        ).json()
        await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        after = (
            await module__client_with_roads.get(
                "/history?node=default.repair_orders",
            )
        ).json()
        assert len(after) == len(before)

    @pytest.mark.asyncio
    async def test_refresh_owner_change_with_column_changes(
        self,
        module__client_with_roads,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """
        An owner change lands alongside a column change, in the same refresh, and
        the new user row is created on the fly since usernames are emails.
        """
        columns = await module__query_service_client.get_columns_for_table(
            "default",
            "roads",
            "repair_orders",
            request_headers={},
        )

        async def _new_owner_and_columns(*args, **kwargs):
            return TableMetadata(
                columns=[
                    *columns,
                    Column(name="reviewer", type=StringType(), order=len(columns)),
                ],
                owner=TableOwner(username="new.owner@example.com"),
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _new_owner_and_columns,
        )
        before = (
            await module__client_with_roads.get("/nodes/default.repair_orders/")
        ).json()
        await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        after = (
            await module__client_with_roads.get("/nodes/default.repair_orders/")
        ).json()
        assert after["owners"] == [{"username": "new.owner@example.com"}]
        assert [col["name"] for col in after["columns"]] == [
            *[col["name"] for col in before["columns"]],
            "reviewer",
        ]
        assert after["version"] != before["version"]

    @pytest.mark.asyncio
    async def test_refresh_keeps_dimension_link_roles(
        self,
        module__client_with_roads,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """
        A refresh that adds columns copies the source's links into the new
        revision, and a link's role must come with it.
        """
        client = module__client_with_roads
        columns = await module__query_service_client.get_columns_for_table(
            "default",
            "roads",
            "repair_orders",
            request_headers={},
        )
        response = await client.post(
            "/nodes/source/",
            json={
                "name": "default.role_kept_events",
                "mode": "published",
                "catalog": "default",
                "schema_": "roads",
                "table": "repair_orders",
                "columns": [
                    {"name": col.name, "type": str(col.type)} for col in columns
                ],
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client.post(
            "/nodes/default.role_kept_events/link/",
            json={
                "dimension_node": "default.repair_order",
                "join_type": "left",
                "join_on": (
                    "default.role_kept_events.repair_order_id = "
                    "default.repair_order.repair_order_id"
                ),
                "role": "measure",
            },
        )
        assert response.status_code in (200, 201), response.text

        async def _with_new_column(*args, **kwargs):
            return TableMetadata(
                columns=[
                    *columns,
                    Column(name="reviewer", type=StringType(), order=len(columns)),
                ],
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _with_new_column,
        )
        before = (await client.get("/nodes/default.role_kept_events/")).json()
        response = await client.post("/nodes/default.role_kept_events/refresh/")
        assert response.status_code == 201, response.text
        after = (await client.get("/nodes/default.role_kept_events/")).json()

        assert after["version"] != before["version"]
        assert [link["role"] for link in after["dimension_links"]] == ["measure"]

        # The roads client is shared across the module, so leave no linked node behind.
        await client.delete("/nodes/default.role_kept_events/")

    @pytest.mark.asyncio
    async def test_update_and_copy_keep_dimension_link_roles(
        self,
        module__client_with_roads,
    ):
        """
        Patching a node and copying it both rebuild its links, and neither may
        drop a link's role.
        """
        client = module__client_with_roads
        response = await client.post(
            "/nodes/source/",
            json={
                "name": "default.role_copied_events",
                "mode": "published",
                "catalog": "default",
                "schema_": "roads",
                "table": "repair_orders",
                "columns": [{"name": "repair_order_id", "type": "int"}],
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client.post(
            "/nodes/default.role_copied_events/link/",
            json={
                "dimension_node": "default.repair_order",
                "join_type": "left",
                "join_on": (
                    "default.role_copied_events.repair_order_id = "
                    "default.repair_order.repair_order_id"
                ),
                "role": "measure",
            },
        )
        assert response.status_code in (200, 201), response.text

        response = await client.patch(
            "/nodes/default.role_copied_events/",
            json={"description": "patched"},
        )
        assert response.status_code == 200, response.text
        patched = (await client.get("/nodes/default.role_copied_events/")).json()
        assert patched["description"] == "patched"
        assert [link["role"] for link in patched["dimension_links"]] == ["measure"]

        response = await client.post(
            "/nodes/default.role_copied_events/copy?new_name=default.role_copied_events_2",
        )
        assert response.status_code in (200, 201), response.text
        copied = (await client.get("/nodes/default.role_copied_events_2/")).json()
        assert [link["role"] for link in copied["dimension_links"]] == ["measure"]

        # The roads client is shared across the module, so leave no linked node behind.
        await client.delete("/nodes/default.role_copied_events/")
        await client.delete("/nodes/default.role_copied_events_2/")

    @pytest.mark.asyncio
    async def test_refresh_reassigns_owner_to_an_existing_user(
        self,
        module__client_with_roads,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """An owner who already has a DJ user row is reused, not recreated."""
        columns = await module__query_service_client.get_columns_for_table(
            "default",
            "roads",
            "repair_orders",
            request_headers={},
        )

        async def _known_owner(*args, **kwargs):
            return TableMetadata(
                columns=[
                    *columns,
                    Column(name="reviewer", type=StringType(), order=len(columns)),
                ],
                owner=TableOwner(
                    username="owner@example.com",
                    display_name="Example Owner",
                ),
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _known_owner,
        )
        await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        after = (
            await module__client_with_roads.get("/nodes/default.repair_orders/")
        ).json()
        assert after["owners"] == [{"username": "owner@example.com"}]

    @pytest.mark.asyncio
    async def test_refresh_fills_empty_descriptions_from_the_table(
        self,
        module__client_with_roads: AsyncClient,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """A table comment fills a node description that DJ does not have."""
        # A dedicated node with an empty description: the shared roads fixture
        # already has one, and fill-when-empty would (correctly) decline.
        response = await module__client_with_roads.post(
            "/nodes/source/",
            json={
                "name": "default.undocumented_table",
                "description": "",
                "columns": [{"name": "id", "type": "int"}],
                "mode": "published",
                "catalog": "default",
                "schema_": "roads",
                "table": "undocumented_table",
            },
        )
        assert response.status_code in (200, 201)

        async def _with_descriptions(*args, **kwargs):
            return TableMetadata(
                columns=[
                    Column(
                        name="id",
                        type=IntegerType(),
                        order=0,
                        description="described id",
                    ),
                ],
                description="Table comment from the warehouse",
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _with_descriptions,
        )
        await module__client_with_roads.post(
            "/nodes/default.undocumented_table/refresh/",
        )
        after = (
            await module__client_with_roads.get("/nodes/default.undocumented_table/")
        ).json()
        assert after["description"] == "Table comment from the warehouse"
        described_columns = {
            column["name"]: column.get("description") for column in after["columns"]
        }
        assert described_columns["id"] == "described id"

    @pytest.mark.asyncio
    async def test_refresh_sets_a_group_owner(
        self,
        module__client_with_roads: AsyncClient,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """
        A table owned by a group is applied as the node's owner.

        Some catalogs only name a group for a table. Recording it as a USER would
        both misstate what it is and collide with the group principal that group
        membership sync creates under the same username.
        """
        columns = await module__query_service_client.get_columns_for_table(
            "default",
            "roads",
            "repair_orders",
            request_headers={},
        )

        async def _group_owner(*args, **kwargs):
            return TableMetadata(
                columns=columns,
                owner=TableOwner(
                    username="data-eng@example.com",
                    email="data-eng@example.com",
                    display_name="Data Engineering",
                    is_group=True,
                ),
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _group_owner,
        )
        await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        after = (
            await module__client_with_roads.get("/nodes/default.repair_orders/")
        ).json()
        # The principal kind itself is asserted in
        # tests/database/nodeowner_test.py, against the same session that writes
        # it -- this fixture's session is a different container and cannot see it.
        assert after["owners"] == [{"username": "data-eng@example.com"}]

    @pytest.mark.asyncio
    async def test_refresh_hydrates_the_primary_key(
        self,
        module__client_with_roads: AsyncClient,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """The catalog's primary key becomes the node's primary key attribute."""
        response = await module__client_with_roads.post(
            "/nodes/source/",
            json={
                "name": "default.keyless_table",
                "description": "A table with no primary key set in DJ",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "amount", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "roads",
                "table": "keyless_table",
            },
        )
        assert response.status_code in (200, 201)

        async def _with_pk(*args, **kwargs):
            return TableMetadata(
                columns=[
                    Column(name="id", type=IntegerType(), order=0),
                    Column(name="amount", type=IntegerType(), order=1),
                ],
                primary_key=["id"],
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _with_pk,
        )
        await module__client_with_roads.post(
            "/nodes/default.keyless_table/refresh/",
        )
        after = (
            await module__client_with_roads.get("/nodes/default.keyless_table/")
        ).json()
        keyed = {
            column["name"]: [a["attribute_type"]["name"] for a in column["attributes"]]
            for column in after["columns"]
        }
        assert keyed == {"id": ["primary_key"], "amount": []}

    @pytest.mark.asyncio
    async def test_refresh_does_not_replace_an_existing_primary_key(
        self,
        module__client_with_roads: AsyncClient,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """
        A primary key already set in DJ wins over the catalog's.

        A primary key is structural -- dimension joins and cube grain depend on
        it -- so a hand-chosen one is a deliberate modelling decision.
        """
        response = await module__client_with_roads.post(
            "/nodes/source/",
            json={
                "name": "default.keyed_table",
                "description": "A table whose primary key DJ already declares",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "other_id", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "roads",
                "table": "keyed_table",
            },
        )
        assert response.status_code in (200, 201)
        await module__client_with_roads.post(
            "/nodes/default.keyed_table/columns/other_id/attributes/",
            json=[{"name": "primary_key"}],
        )

        async def _with_pk(*args, **kwargs):
            return TableMetadata(
                columns=[
                    Column(name="id", type=IntegerType(), order=0),
                    Column(name="other_id", type=IntegerType(), order=1),
                ],
                primary_key=["id"],
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _with_pk,
        )
        await module__client_with_roads.post(
            "/nodes/default.keyed_table/refresh/",
        )
        after = (
            await module__client_with_roads.get("/nodes/default.keyed_table/")
        ).json()
        keyed = {
            column["name"]: [a["attribute_type"]["name"] for a in column["attributes"]]
            for column in after["columns"]
        }
        assert keyed == {"id": [], "other_id": ["primary_key"]}

    @pytest.mark.asyncio
    async def test_refresh_skips_a_primary_key_column_the_node_lacks(
        self,
        module__client_with_roads: AsyncClient,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """
        A primary key naming a column the node does not have hydrates nothing.

        The column diff is what reconciles a table that gained a column, so the
        column arrives on the refreshed node but without the attribute -- the
        catalog's primary key is only applied to columns the node already had.
        """
        response = await module__client_with_roads.post(
            "/nodes/source/",
            json={
                "name": "default.late_key_table",
                "description": "A table that gains its primary key column later",
                "columns": [
                    {"name": "amount", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "roads",
                "table": "late_key_table",
            },
        )
        assert response.status_code in (200, 201)

        async def _with_unknown_pk(*args, **kwargs):
            return TableMetadata(
                columns=[
                    Column(name="amount", type=IntegerType(), order=0),
                    Column(name="id", type=IntegerType(), order=1),
                ],
                primary_key=["id"],
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _with_unknown_pk,
        )
        refreshed = await module__client_with_roads.post(
            "/nodes/default.late_key_table/refresh/",
        )
        assert refreshed.status_code == 201
        after = (
            await module__client_with_roads.get("/nodes/default.late_key_table/")
        ).json()
        keyed = {
            column["name"]: [a["attribute_type"]["name"] for a in column["attributes"]]
            for column in after["columns"]
        }
        assert keyed == {"amount": [], "id": []}

    @pytest.mark.asyncio
    async def test_refresh_records_column_type_changes(
        self,
        module__client_with_roads: AsyncClient,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """
        A column changing type is recorded in the refresh event.

        This is the part of a refresh worth auditing: a source column changing
        type can change the value of a metric computed from it, so a version bump
        with no explanation leaves no way to account for a number that moved.
        """
        response = await module__client_with_roads.post(
            "/nodes/source/",
            json={
                "name": "default.retyped_table",
                "description": "A table whose column type changes",
                "columns": [{"name": "amount", "type": "int"}],
                "mode": "published",
                "catalog": "default",
                "schema_": "roads",
                "table": "retyped_table",
            },
        )
        assert response.status_code in (200, 201)

        async def _retyped(*args, **kwargs):
            return TableMetadata(
                columns=[Column(name="amount", type=DoubleType(), order=0)],
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _retyped,
        )
        await module__client_with_roads.post(
            "/nodes/default.retyped_table/refresh/",
        )

        history = (
            await module__client_with_roads.get(
                "/history?node=default.retyped_table",
            )
        ).json()
        refreshes = [event for event in history if event["activity_type"] == "refresh"]
        assert refreshes, "the refresh should be recorded"
        assert refreshes[0]["details"]["type_changes"] == [
            {"column": "amount", "from": "int", "to": "double"},
        ]

    @pytest.mark.asyncio
    async def test_refresh_does_not_overwrite_existing_descriptions(
        self,
        module__client_with_roads: AsyncClient,
        module__query_service_client: QueryServiceClient,
        mocker: MockerFixture,
    ):
        """Curated prose in DJ wins over the warehouse comment."""
        columns = await module__query_service_client.get_columns_for_table(
            "default",
            "roads",
            "repair_orders",
            request_headers={},
        )

        async def _with_descriptions(*args, **kwargs):
            return TableMetadata(
                columns=columns,
                description="Should not replace what DJ already has",
            )

        mocker.patch.object(
            module__query_service_client,
            "get_table_metadata",
            _with_descriptions,
        )
        before = (
            await module__client_with_roads.get("/nodes/default.repair_orders/")
        ).json()
        await module__client_with_roads.post(
            "/nodes/default.repair_orders/refresh/",
        )
        after = (
            await module__client_with_roads.get("/nodes/default.repair_orders/")
        ).json()
        assert after["description"] == before["description"]

    @pytest.mark.asyncio
    async def test_create_update_source_node(
        self,
        client_with_basic: AsyncClient,
    ) -> None:
        """
        Test creating and updating a source node
        """
        basic_source_comments = {
            "name": "basic.source.comments",
            "description": "A fact table with comments",
            "columns": [
                {"name": "id", "type": "int"},
                {
                    "name": "user_id",
                    "type": "int",
                    "dimension": "basic.dimension.users",
                },
                {"name": "timestamp", "type": "timestamp"},
                {"name": "text", "type": "string"},
            ],
            "mode": "published",
            "catalog": "public",
            "schema_": "basic",
            "table": "comments",
        }

        # Trying to create it again should fail
        response = await client_with_basic.post(
            "/nodes/source/",
            json=basic_source_comments,
        )
        data = response.json()
        assert (
            data["message"]
            == "A node with name `basic.source.comments` already exists."
        )
        assert response.status_code == 409

        # Update node with a new description should create a new revision
        response = await client_with_basic.patch(
            f"/nodes/{basic_source_comments['name']}/",
            json={
                "description": "New description",
                "display_name": "Comments facts",
            },
        )
        data = response.json()

        assert data["name"] == "basic.source.comments"
        assert data["display_name"] == "Comments facts"
        assert data["type"] == "source"
        assert data["version"] == "v1.1"
        assert data["description"] == "New description"

        # Try to update node with no changes
        response = await client_with_basic.patch(
            f"/nodes/{basic_source_comments['name']}/",
            json={"description": "New description", "display_name": "Comments facts"},
        )
        new_data = response.json()
        assert data == new_data

        # Try to update a node with a table that has different columns
        response = await client_with_basic.patch(
            f"/nodes/{basic_source_comments['name']}/",
            json={
                "columns": [
                    {"name": "id", "type": "int"},
                    {
                        "name": "user_id",
                        "type": "int",
                        "dimension": "basic.dimension.users",
                    },
                    {"name": "timestamp", "type": "timestamp"},
                    {"name": "text_v2", "type": "string"},
                ],
            },
        )
        data = response.json()
        assert data["version"] == "v2.0"
        assert data["columns"] == [
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Id",
                "name": "id",
                "type": "int",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": "basic.dimension.users",
                "display_name": "User Id",
                "name": "user_id",
                "type": "int",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Timestamp",
                "name": "timestamp",
                "type": "timestamp",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Text V2",
                "name": "text_v2",
                "type": "string",
                "partition": None,
                "unit": None,
            },
        ]

    @pytest.mark.asyncio
    async def test_update_nonexistent_node(
        self,
        client: AsyncClient,
    ) -> None:
        """
        Test updating a non-existent node.
        """
        response = await client.patch(
            "/nodes/something/",
            json={"description": "new"},
        )
        data = response.json()
        assert response.status_code == 404
        assert data["message"] == "A node with name `something` does not exist."

    @pytest.mark.asyncio
    async def test_update_node_with_deactivated_children(
        self,
        client_with_roads: AsyncClient,
    ) -> None:
        """
        Test updating a node with deactivated children
        """
        # Test updating a transform with a deactivated downstream cube
        response = await client_with_roads.post(
            "/nodes/cube/",
            json={
                "metrics": ["default.num_repair_orders", "default.avg_repair_price"],
                "dimensions": [
                    "default.hard_hat.country",
                    "default.dispatcher.company_name",
                ],
                "description": "Cube of various metrics related to repairs",
                "mode": "published",
                "name": "default.repairs_cube",
            },
        )
        assert response.status_code == 201
        response = await client_with_roads.delete(
            "/nodes/default.repairs_cube/",
        )
        assert response.status_code == 200

        # Check upstreams for a downstream metric
        response = await client_with_roads.get(
            "/nodes/default.num_repair_orders/upstream",
        )
        upstream_names = [upstream["name"] for upstream in response.json()]
        assert "default.repair_orders_fact" in upstream_names

        response = await client_with_roads.patch(
            "/nodes/default.repair_orders_fact",
            json={
                "query": """SELECT
          repair_orders.repair_order_id,
          repair_orders.municipality_id
        FROM
          default.repair_orders repair_orders""",
            },
        )
        assert response.status_code == 200

        # Check upstreams for a downstream metric
        response = await client_with_roads.get(
            "/nodes/default.num_repair_orders/upstream",
        )
        upstream_names = [upstream["name"] for upstream in response.json()]
        assert "default.repair_orders_fact" in upstream_names

        # Test updating a transform with a deactivated downstream metric
        response = await client_with_roads.delete(
            "/nodes/default.num_repair_orders/",
        )
        assert response.status_code == 200
        response = await client_with_roads.patch(
            "/nodes/default.repair_orders_fact",
            json={
                "query": """SELECT
          repair_orders.repair_order_id
        FROM
          default.repair_orders repair_orders""",
            },
        )
        assert response.status_code == 200

    @pytest.mark.asyncio
    async def test_raise_on_source_node_with_no_catalog(
        self,
        client: AsyncClient,
    ) -> None:
        """
        Test raise on source node with no catalog
        """
        response = await client.post(
            "/nodes/source/",
            json={
                "name": "basic.source.comments",
                "description": "A fact table with comments",
                "columns": [
                    {"name": "id", "type": "int"},
                    {
                        "name": "user_id",
                        "type": "int",
                        "dimension": "basic.dimension.users",
                    },
                    {"name": "timestamp", "type": "timestamp"},
                    {"name": "text", "type": "string"},
                ],
                "mode": "published",
            },
        )
        assert response.status_code == 422
        response_data = response.json()
        assert "detail" in response_data

        # Check that all required fields are mentioned in validation errors
        error_fields = set()
        for error in response_data["detail"]:
            if "loc" in error and len(error["loc"]) >= 2:
                error_fields.add(error["loc"][1])

        required_fields = {"catalog", "schema_", "table"}
        assert required_fields.issubset(error_fields), (
            f"Missing required field errors: {required_fields - error_fields}"
        )

    @pytest.mark.asyncio
    async def test_create_invalid_transform_node(
        self,
        catalog: Catalog,
        source_node: Node,
        client: AsyncClient,
        create_invalid_transform_node_payload: dict[str, Any],
    ) -> None:
        """
        Test creating an invalid transform node in draft and published modes.
        """
        await client.post("/namespaces/default/")
        response = await client.post(
            "/nodes/transform/",
            json=create_invalid_transform_node_payload,
        )
        data = response.json()
        assert response.status_code == 422
        assert data["message"].startswith(
            "Node definition contains references to nodes that do not exist",
        )

    @pytest.mark.asyncio
    async def test_create_node_with_type_inference_failure(
        self,
        client_with_namespaced_roads: AsyncClient,
    ):
        """
        Attempting to create a published metric where type inference fails should raise
        an appropriate error and fail.
        """
        response = await client_with_namespaced_roads.post(
            "/nodes/metric/",
            json={
                "description": "Average length of employment",
                "query": (
                    "SELECT avg(NOW() - hire_date + 1) as "
                    "default_DOT_avg_length_of_employment_plus_one "
                    "FROM foo.bar.hard_hats"
                ),
                "mode": "published",
                "name": "default.avg_length_of_employment_plus_one",
            },
        )
        data = response.json()
        assert data == {
            "message": (
                "Incompatible types in binary operation NOW() - "
                "foo.bar.hard_hats.hire_date + 1. Got left timestamp, right int."
            ),
            "errors": [
                {
                    "code": "TYPE_INFERENCE",
                    "message": (
                        "Incompatible types in binary operation NOW() - "
                        "foo.bar.hard_hats.hire_date + 1. Got left timestamp, right int."
                    ),
                    "debug": {
                        "columns": ["default_DOT_avg_length_of_employment_plus_one"],
                        "errors": [],
                    },
                    "context": "",
                },
            ],
            "warnings": [],
        }

    @pytest.mark.asyncio
    async def test_create_update_transform_node(
        self,
        catalog: Catalog,
        source_node: Node,
        client: AsyncClient,
        create_transform_node_payload: dict[str, Any],
    ) -> None:
        """
        Test creating and updating a transform node that references an existing source.
        """
        await client.post("/namespaces/default/")
        # Create a transform node
        response = await client.post(
            "/nodes/transform/",
            json=create_transform_node_payload,
        )
        data = response.json()
        assert data["name"] == "default.country_agg"
        assert data["display_name"] == "Country Agg"
        assert data["type"] == "transform"
        assert data["description"] == "Distinct users per country"
        assert (
            data["query"]
            == "SELECT country, COUNT(DISTINCT id) AS num_users FROM basic.source.users"
        )
        assert data["status"] == "valid"
        assert data["owners"] == [{"username": "dj"}]
        assert data["columns"] == [
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Country",
                "name": "country",
                "type": "string",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Num Users",
                "name": "num_users",
                "type": "bigint",
                "partition": None,
                "unit": None,
            },
        ]

        assert data["parents"] == [{"name": "basic.source.users"}]

        # Update the transform node with two minor changes
        response = await client.patch(
            "/nodes/default.country_agg/",
            json={
                "description": "Some new description",
                "display_name": "Country Aggregation by User",
            },
        )
        data = response.json()
        assert data["name"] == "default.country_agg"
        assert data["display_name"] == "Country Aggregation by User"
        assert data["type"] == "transform"
        assert data["version"] == "v1.1"
        assert data["description"] == "Some new description"
        assert (
            data["query"]
            == "SELECT country, COUNT(DISTINCT id) AS num_users FROM basic.source.users"
        )
        assert data["status"] == "valid"
        assert data["parents"] == [{"name": "basic.source.users"}]

        # Try to update with a new query that references a non-existent source
        response = await client.patch(
            "/nodes/default.country_agg/",
            json={
                "query": "SELECT country, COUNT(DISTINCT id) AS num_users FROM comments",
            },
        )
        data = response.json()
        assert data["message"].startswith(
            "Node definition contains references to nodes that do not exist",
        )

        # Try to update with a new query that references an existing source
        response = await client.patch(
            "/nodes/default.country_agg/",
            json={
                "query": "SELECT country, COUNT(DISTINCT id) AS num_users, "
                "COUNT(*) AS num_entries FROM basic.source.users",
            },
        )
        data = response.json()
        assert data["version"] == "v2.0"
        assert (
            data["query"] == "SELECT country, COUNT(DISTINCT id) AS num_users, "
            "COUNT(*) AS num_entries FROM basic.source.users"
        )
        assert data["columns"] == [
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Country",
                "name": "country",
                "type": "string",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Num Users",
                "name": "num_users",
                "type": "bigint",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Num Entries",
                "name": "num_entries",
                "type": "bigint",
                "partition": None,
                "unit": None,
            },
        ]

        assert data["status"] == "valid"
        assert data["parents"] == [{"name": "basic.source.users"}]

        # Verify that asking for revisions for a non-existent transform fails
        response = await client.get("/nodes/random_transform/revisions/")
        data = response.json()
        assert data["message"] == "A node with name `random_transform` does not exist."

        # Verify that all historical revisions are available for the node
        response = await client.get("/nodes/default.country_agg/revisions/")
        data = response.json()
        assert {rev["version"]: rev["query"] for rev in data} == {
            "v1.0": "SELECT country, COUNT(DISTINCT id) AS num_users FROM basic.source.users",
            "v1.1": "SELECT country, COUNT(DISTINCT id) AS num_users FROM basic.source.users",
            "v2.0": "SELECT country, COUNT(DISTINCT id) AS num_users, COUNT(*) AS num_entries "
            "FROM basic.source.users",
        }
        assert {rev["version"]: rev["columns"] for rev in data} == {
            "v1.0": [
                {
                    "attributes": [],
                    "description": None,
                    "dimension": None,
                    "dimension_column": None,
                    "display_name": "Country",
                    "name": "country",
                    "type": "string",
                    "partition": None,
                    "unit": None,
                },
                {
                    "attributes": [],
                    "description": None,
                    "dimension": None,
                    "dimension_column": None,
                    "display_name": "Num Users",
                    "name": "num_users",
                    "type": "bigint",
                    "partition": None,
                    "unit": None,
                },
            ],
            "v1.1": [
                {
                    "attributes": [],
                    "description": None,
                    "dimension": None,
                    "dimension_column": None,
                    "display_name": "Country",
                    "name": "country",
                    "type": "string",
                    "partition": None,
                    "unit": None,
                },
                {
                    "attributes": [],
                    "description": None,
                    "dimension": None,
                    "dimension_column": None,
                    "display_name": "Num Users",
                    "name": "num_users",
                    "type": "bigint",
                    "partition": None,
                    "unit": None,
                },
            ],
            "v2.0": [
                {
                    "attributes": [],
                    "description": None,
                    "dimension": None,
                    "dimension_column": None,
                    "display_name": "Country",
                    "name": "country",
                    "type": "string",
                    "partition": None,
                    "unit": None,
                },
                {
                    "attributes": [],
                    "description": None,
                    "dimension": None,
                    "dimension_column": None,
                    "display_name": "Num Users",
                    "name": "num_users",
                    "type": "bigint",
                    "partition": None,
                    "unit": None,
                },
                {
                    "attributes": [],
                    "description": None,
                    "dimension": None,
                    "dimension_column": None,
                    "display_name": "Num Entries",
                    "name": "num_entries",
                    "type": "bigint",
                    "partition": None,
                    "unit": None,
                },
            ],
        }

    @pytest.mark.asyncio
    async def test_update_metric_node(self, client_with_roads: AsyncClient):
        """
        Verify that during metric node updates, if the query changes, DJ will automatically
        alias the metric column. If this aliased query is the same as the current revision's
        query, DJ won't promote the version.
        """
        response = await client_with_roads.patch(
            "/nodes/default.total_repair_cost/",
            json={
                "query": (
                    "SELECT sum(repair_orders_fact.total_repair_cost) "
                    "FROM default.repair_orders_fact repair_orders_fact"
                ),
                "metric_metadata": {
                    "kind": "count",
                    "direction": "higher_is_better",
                    "unit": "dollar",
                    "significant_digits": 6,
                    "min_decimal_exponent": 2,
                },
            },
        )
        node_data = response.json()
        assert node_data["query"] == (
            "SELECT sum(repair_orders_fact.total_repair_cost) "
            "FROM default.repair_orders_fact repair_orders_fact"
        )
        response = await client_with_roads.get("/metrics/default.total_repair_cost")
        metric_data = response.json()
        assert metric_data["metric_metadata"] == {
            "direction": "higher_is_better",
            "unit": {
                "abbreviation": "$",
                "category": "currency",
                "description": None,
                "label": "Dollar",
                "name": "dollar",
            },
            "significant_digits": 6,
            "min_decimal_exponent": 2,
            "max_decimal_exponent": None,
        }

        response = await client_with_roads.get("/nodes/default.total_repair_cost")
        assert response.json()["version"] == "v2.0"

        response = await client_with_roads.patch(
            "/nodes/default.total_repair_cost/",
            json={
                "query": "SELECT count(price) FROM default.repair_order_details",
                "required_dimensions": ["repair_order_id"],
            },
        )
        node_data = response.json()
        assert node_data["query"] == (
            "SELECT count(price) FROM default.repair_order_details"
        )
        response = await client_with_roads.get("/nodes/default.total_repair_cost")
        data = response.json()
        assert data["version"] == "v3.0"
        response = await client_with_roads.get("/metrics/default.total_repair_cost")
        data = response.json()
        assert data["required_dimensions"] == [
            "default.repair_order_details.repair_order_id",
        ]

    @pytest.mark.asyncio
    async def test_metric_required_dimensions_are_full_names_in_stable_order(
        self,
        client_with_roads: AsyncClient,
    ):
        """
        Required dimensions have no order, so the metrics endpoint returns
        their full names sorted.
        """
        response = await client_with_roads.patch(
            "/nodes/default.total_repair_cost/",
            json={
                "query": "SELECT count(price) FROM default.repair_order_details",
                "required_dimensions": ["repair_order_id", "price"],
            },
        )
        assert response.status_code == 200, response.json()

        response = await client_with_roads.get("/metrics/default.total_repair_cost")
        assert response.json()["required_dimensions"] == [
            "default.repair_order_details.price",
            "default.repair_order_details.repair_order_id",
        ]

        # The returned names are accepted back as input.
        response = await client_with_roads.patch(
            "/nodes/default.total_repair_cost/",
            json={
                "required_dimensions": [
                    "default.repair_order_details.price",
                    "default.repair_order_details.repair_order_id",
                ],
            },
        )
        assert response.status_code == 200, response.json()

    @pytest.mark.asyncio
    async def test_metric_unknown_unit_does_not_set_column_unit(
        self,
        client_with_roads: AsyncClient,
    ):
        """
        MetricUnit.UNKNOWN maps to None in legacy_unit_to_structured, so setting
        unit: "unknown" via metric_metadata must not write anything to column.unit.
        Covers the structured-is-None branch in internal/nodes.py (line 604).
        """
        response = await client_with_roads.post(
            "/nodes/metric/",
            json={
                "name": "default.test_unknown_unit_metric",
                "description": "Test metric with unknown unit",
                "query": "SELECT count(repair_order_id) FROM default.repair_orders",
                "mode": "published",
                "metric_metadata": {
                    "unit": "unknown",
                },
            },
        )
        assert response.status_code in (200, 201)
        node = response.json()
        col = next(
            c
            for c in node["columns"]
            if c["name"] == "default_DOT_test_unknown_unit_metric"
        )
        assert col.get("unit") is None

    @pytest.mark.asyncio
    async def test_create_dimension_node_fails(
        self,
        catalog: Catalog,
        source_node: Node,
        client: AsyncClient,
    ):
        """
        Test various failure cases for dimension node creation.
        NOTE: Uses unique names to avoid conflicts with template database.
        """
        await client.post("/namespaces/testcrud/")
        response = await client.post(
            "/nodes/dimension/",
            json={
                "description": "Country dimension",
                "query": "SELECT country, COUNT(1) AS user_cnt "
                "FROM testcrud.source.users GROUP BY country",
                "mode": "published",
                "name": "testcrud.countries_nopk",
            },
        )
        assert (
            response.json()["message"] == "Dimension nodes must define a primary key!"
        )

        response = await client.post(
            "/nodes/dimension/",
            json={
                "description": "Country dimension",
                "query": "SELECT country, COUNT(1) AS user_cnt "
                "FROM testcrud.source.users GROUP BY country",
                "mode": "published",
                "name": "testcrud.countries_invalid_pk",
                "primary_key": ["country", "id"],
            },
        )
        assert response.json()["message"] == (
            "Some columns in the primary key [country,id] were not "
            "found in the list of available columns for the node "
            "testcrud.countries_invalid_pk."
        )

    @pytest.mark.asyncio
    async def test_create_update_dimension_node(
        self,
        catalog: Catalog,
        source_node: Node,
        client: AsyncClient,
        create_dimension_node_payload: dict[str, Any],
    ) -> None:
        """
        Test creating and updating a dimension node that references an existing source.
        """
        await client.post("/namespaces/testcrud/")
        response = await client.post(
            "/nodes/dimension/",
            json=create_dimension_node_payload,
        )
        data = response.json()

        assert response.status_code == 201
        assert data["name"] == "testcrud.countries"
        assert data["display_name"] == "Countries"
        assert data["type"] == "dimension"
        assert data["version"] == "v1.0"
        assert data["description"] == "Country dimension"
        assert (
            data["query"] == "SELECT country, COUNT(1) AS user_cnt "
            "FROM testcrud.source.users GROUP BY country"
        )
        assert data["columns"] == [
            {
                "attributes": [
                    {"attribute_type": {"name": "primary_key", "namespace": "system"}},
                ],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Country",
                "name": "country",
                "type": "string",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "User Cnt",
                "name": "user_cnt",
                "type": "bigint",
                "partition": None,
                "unit": None,
            },
        ]

        # Test updating the dimension node with a new query
        response = await client.patch(
            "/nodes/testcrud.countries/",
            json={
                "query": "SELECT country FROM testcrud.source.users GROUP BY country",
            },
        )
        data = response.json()
        # Should result in a major version update due to the query change
        assert data["version"] == "v2.0"

        # The columns should have been updated
        assert data["columns"] == [
            {
                "attributes": [
                    {"attribute_type": {"name": "primary_key", "namespace": "system"}},
                ],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Country",
                "name": "country",
                "type": "string",
                "partition": None,
                "unit": None,
            },
        ]

        # Test updating the dimension node with a new primary key
        response = await client.patch(
            "/nodes/testcrud.countries/",
            json={
                "query": "SELECT country, SUM(age) as sum_age, count(1) AS num_users "
                "FROM testcrud.source.users GROUP BY country",
                "primary_key": ["sum_age"],
            },
        )
        data = response.json()
        # Should result in a major version update
        assert data["version"] == "v3.0"
        assert data["columns"] == [
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Country",
                "name": "country",
                "type": "string",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [
                    {"attribute_type": {"name": "primary_key", "namespace": "system"}},
                ],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Sum Age",
                "name": "sum_age",
                "type": "bigint",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Num Users",
                "name": "num_users",
                "type": "bigint",
                "partition": None,
                "unit": None,
            },
        ]

        response = await client.patch(
            "/nodes/testcrud.countries/",
            json={
                "primary_key": ["country"],
            },
        )
        data = response.json()
        assert data["columns"] == [
            {
                "attributes": [
                    {"attribute_type": {"name": "primary_key", "namespace": "system"}},
                ],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Country",
                "name": "country",
                "type": "string",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Sum Age",
                "name": "sum_age",
                "type": "bigint",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Num Users",
                "name": "num_users",
                "type": "bigint",
                "partition": None,
                "unit": None,
            },
        ]

    @pytest.mark.asyncio
    async def test_raise_on_multi_catalog_node(self, client_example_loader):
        """
        Test raising when trying to select from multiple catalogs
        """
        custom_client = await client_example_loader(["BASIC", "ACCOUNT_REVENUE"])
        response = await custom_client.post(
            "/nodes/transform/",
            json={
                "query": (
                    "SELECT payment_id, payment_amount, customer_id, account_type "
                    "FROM default.revenue r LEFT JOIN basic.source.comments b on r.id = b.id"
                ),
                "description": "Multicatalog",
                "mode": "published",
                "name": "default.multicatalog",
            },
        )
        assert (
            "Cannot create nodes with multi-catalog dependencies"
            in response.json()["message"]
        )

    @pytest.mark.asyncio
    async def test_updating_node_to_invalid_draft(
        self,
        catalog: Catalog,
        source_node: Node,
        client: AsyncClient,
        create_dimension_node_payload: dict[str, Any],
    ) -> None:
        """
        Test creating an invalid node in draft mode
        """
        await client.post("/namespaces/testcrud/")
        response = await client.post(
            "/nodes/dimension/",
            json=create_dimension_node_payload,
        )
        data = response.json()

        assert response.status_code == 201
        assert data["name"] == "testcrud.countries"
        assert data["display_name"] == "Countries"
        assert data["type"] == "dimension"
        assert data["version"] == "v1.0"
        assert data["description"] == "Country dimension"
        assert (
            data["query"] == "SELECT country, COUNT(1) AS user_cnt "
            "FROM testcrud.source.users GROUP BY country"
        )
        assert data["columns"] == [
            {
                "attributes": [
                    {"attribute_type": {"name": "primary_key", "namespace": "system"}},
                ],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Country",
                "name": "country",
                "type": "string",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "User Cnt",
                "name": "user_cnt",
                "type": "bigint",
                "partition": None,
                "unit": None,
            },
        ]

        response = await client.patch(
            "/nodes/testcrud.countries/",
            json={"mode": "draft"},
        )
        assert response.status_code == 200

        # Test updating the dimension node with an invalid query
        response = await client.patch(
            "/nodes/testcrud.countries/",
            json={"query": "SELECT country FROM missing_parent GROUP BY country"},
        )
        assert response.status_code == 200

        # Check that node is now a draft with an invalid status
        response = await client.get("/nodes/testcrud.countries")
        assert response.status_code == 200
        data = response.json()
        assert data["mode"] == "draft"
        assert data["status"] == "invalid"

    @pytest.mark.asyncio
    async def test_upsert_materialization_config(
        self,
        client_with_query_service_example_loader,
    ) -> None:
        """
        Test creating & updating materialization config for a node.
        """
        custom_client = await client_with_query_service_example_loader(["BASIC"])
        # Setting the materialization config for a source node should fail
        response = await custom_client.post(
            "/nodes/basic.source.comments/materialization/",
            json={
                "job": "spark_sql",
                "schedule": "0 * * * *",
                "config": {},
                "strategy": "full",
            },
        )
        assert response.status_code == 400
        assert (
            response.json()["message"]
            == "Cannot set materialization config for source node `basic.source.comments`!"
        )

        # Setting the materialization config for a materialization job type that
        # doesn't exist should fail
        response = await custom_client.post(
            "/nodes/basic.transform.country_agg/materialization/",
            json={
                "job": "something",
                "strategy": "full",
                "config": {},
                "schedule": "0 * * * *",
            },
        )
        assert response.status_code == 422

    @pytest.mark.asyncio
    async def test_node_with_struct(
        self,
        session: AsyncSession,
        client_with_roads: AsyncClient,
    ):
        """
        Test that building a query string with structs yields a correctly formatted struct
        reference.
        """
        response = await client_with_roads.post(
            "/nodes/transform/",
            json={
                "description": "Regional level agg with structs",
                "query": """SELECT
    usr.us_region_id,
    us.state_name,
    CONCAT(us.state_name, '-', usr.us_region_description) AS location_hierarchy,
    EXTRACT(YEAR FROM ro.order_date) AS order_year,
    EXTRACT(MONTH FROM ro.order_date) AS order_month,
    EXTRACT(DAY FROM ro.order_date) AS order_day,
    STRUCT(
        COUNT(DISTINCT CASE WHEN ro.dispatched_date IS NOT NULL THEN ro.repair_order_id ELSE NULL END) AS completed_repairs,
        COUNT(DISTINCT ro.repair_order_id) AS total_repairs_dispatched,
        SUM(rd.price * rd.quantity) AS total_amount_in_region,
        AVG(rd.price * rd.quantity) AS avg_repair_amount_in_region,
        AVG(DATEDIFF(ro.dispatched_date, ro.order_date)) AS avg_dispatch_delay,
        COUNT(DISTINCT c.contractor_id) AS unique_contractors
    ) AS measures
FROM default.repair_orders ro
JOIN
    default.municipality m ON ro.municipality_id = m.municipality_id
JOIN
    default.us_states us ON m.state_id = us.state_id
JOIN
    default.us_states us ON m.state_id = us.state_id
JOIN
    default.us_region usr ON us.state_region = usr.us_region_id
JOIN
    default.repair_order_details rd ON ro.repair_order_id = rd.repair_order_id
JOIN
    default.repair_type rt ON rd.repair_type_id = rt.repair_type_id
JOIN
    default.contractors c ON rt.contractor_id = c.contractor_id
GROUP BY
    usr.us_region_id,
    EXTRACT(YEAR FROM ro.order_date),
    EXTRACT(MONTH FROM ro.order_date),
    EXTRACT(DAY FROM ro.order_date)""",
                "mode": "published",
                "name": "default.regional_level_agg_structs",
                "primary_key": [
                    "us_region_id",
                    "state_name",
                    "order_year",
                    "order_month",
                    "order_day",
                ],
            },
        )
        assert {
            "attributes": [],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "name": "measures",
            "type": "struct<completed_repairs bigint,"
            "total_repairs_dispatched bigint,"
            "total_amount_in_region double,"
            "avg_repair_amount_in_region double,"
            "avg_dispatch_delay double,unique_contractors "
            "bigint>",
            "display_name": "Measures",
            "partition": None,
            "unit": None,
        } in response.json()["columns"]

        await client_with_roads.post(
            "/nodes/transform/",
            json={
                "description": "Total Repair Amounts during the COVID-19 Pandemic",
                "name": "default.total_amount_in_region_from_struct_transform",
                "query": "SELECT location_hierarchy, SUM(IF(order_year = 2020, "
                "measures.total_amount_in_region, 0)) "
                "col0 FROM default.regional_level_agg_structs",
                "mode": "published",
            },
        )
        response = await client_with_roads.get(
            "/sql/default.total_amount_in_region_from_struct_transform"
            "?dimensions=default.total_amount_in_region_from_struct_transform.location_hierarchy",
        )
        expected = """
        WITH default_regional_level_agg_structs AS (
          SELECT  usr.us_region_id,
            us.state_name,
            CONCAT(us.state_name, '-', usr.us_region_description) AS location_hierarchy,
            EXTRACT(YEAR, ro.order_date) AS order_year,
            EXTRACT(MONTH, ro.order_date) AS order_month,
            EXTRACT(DAY, ro.order_date) AS order_day,
            struct(COUNT( DISTINCT CASE
                WHEN ro.dispatched_date IS NOT NULL THEN ro.repair_order_id
                ELSE NULL
            END) AS completed_repairs, COUNT( DISTINCT ro.repair_order_id) AS total_repairs_dispatched, SUM(rd.price * rd.quantity) AS total_amount_in_region, AVG(rd.price * rd.quantity) AS avg_repair_amount_in_region, AVG(DATEDIFF(ro.dispatched_date, ro.order_date)) AS avg_dispatch_delay, COUNT( DISTINCT c.contractor_id) AS unique_contractors) AS measures
          FROM default.roads.repair_orders ro
          JOIN default.roads.municipality m ON ro.municipality_id = m.municipality_id
          JOIN default.roads.us_states us ON m.state_id = us.state_id
          JOIN default.roads.us_states us ON m.state_id = us.state_id
          JOIN default.roads.us_region usr ON us.state_region = usr.us_region_id
          JOIN default.roads.repair_order_details rd ON ro.repair_order_id = rd.repair_order_id
          JOIN default.roads.repair_type rt ON rd.repair_type_id = rt.repair_type_id
          JOIN default.roads.contractors c ON rt.contractor_id = c.contractor_id
          GROUP BY  usr.us_region_id, EXTRACT(YEAR, ro.order_date), EXTRACT(MONTH, ro.order_date), EXTRACT(DAY, ro.order_date)
        ),
        default_total_amount_in_region_from_struct_transform AS (
          SELECT  location_hierarchy,
            SUM(IF(order_year = 2020, measures.total_amount_in_region, 0)) col0
          FROM default_regional_level_agg_structs
        )
        SELECT  t1.col0,
            t1.location_hierarchy
        FROM default_total_amount_in_region_from_struct_transform t1
        """
        assert str(parse(response.json()["sql"])) == str(parse(expected))

    @pytest.mark.asyncio
    async def test_node_with_incremental_time_materialization(
        self,
        client_with_query_service_example_loader,
        query_service_client,
    ) -> None:
        """
        1. Create a transform node that uses dj_logical_timestamp (i.e., it is
           meant to be incrementally materialized).
        2. Create a metric node that references the above transform.
        3. When SQL for the metric is requested without the transform having been materialized,
           the request will fail.
        """
        custom_client = await client_with_query_service_example_loader(["ROADS"])
        await custom_client.post(
            "/nodes/transform/",
            json={
                "description": "Repair orders transform (partitioned)",
                "query": """
                    SELECT
                        repair_order_id,
                        municipality_id,
                        hard_hat_id,
                        order_date,
                        required_date,
                        dispatched_date,
                        dispatcher_id
                    FROM default.repair_orders
                    """,
                "mode": "published",
                "name": "default.repair_orders_partitioned",
                "primary_key": ["repair_order_id"],
            },
        )
        # Mark one of the columns as a time partition
        await custom_client.post(
            "/nodes/default.repair_orders_partitioned/columns/dispatched_date/partition",
            json={
                "type_": "temporal",
                "granularity": "day",
                "format": "yyyyMMdd",
            },
        )

        # Set an incremental time materialization config with a lookback window of 100 days
        await custom_client.post(
            "/nodes/default.repair_orders_partitioned/materialization/",
            json={
                "job": "spark_sql",
                "strategy": "incremental_time",
                "config": {
                    "lookback_window": "100 DAYS",
                },
                "schedule": "0 * * * *",
            },
        )

        args, _ = query_service_client.materialize.call_args_list[0]  # type: ignore
        format_regex = r"\${(?P<capture>[^}]+)}"
        match = re.search(format_regex, args[0].query)
        assert match and match.group("capture") == "dj_logical_timestamp"
        query = re.sub(format_regex, "DJ_LOGICAL_TIMESTAMP()", args[0].query)
        expected_query = """
        SELECT
          repair_order_id,
          municipality_id,
          hard_hat_id,
          order_date,
          required_date,
          dispatched_date,
          dispatcher_id
        FROM (
          SELECT
            default_DOT_repair_orders.repair_order_id,
            default_DOT_repair_orders.municipality_id,
            default_DOT_repair_orders.hard_hat_id,
            default_DOT_repair_orders.order_date,
            default_DOT_repair_orders.required_date,
            default_DOT_repair_orders.dispatched_date,
            default_DOT_repair_orders.dispatcher_id
          FROM roads.repair_orders AS default_DOT_repair_orders
        ) AS default_DOT_repair_orders_partitioned
        WHERE
          dispatched_date BETWEEN CAST(
              DATE_FORMAT(
                CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP) - INTERVAL 100 DAYS, 'yyyyMMdd'
              ) AS TIMESTAMP
            )
            AND CAST(
              DATE_FORMAT(
                CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP),
                'yyyyMMdd'
              ) AS TIMESTAMP
            )
        """
        compare_query_strings(query, expected_query)

        # Set an incremental time materialization config without a lookback window
        # (defaults to 1 day)
        await custom_client.post(
            "/nodes/default.repair_orders_partitioned/materialization/",
            json={
                "job": "spark_sql",
                "strategy": "incremental_time",
                "config": {},
                "schedule": "0 * * * *",
            },
        )

        args, _ = query_service_client.materialize.call_args_list[0]  # type: ignore
        match = re.search(format_regex, args[0].query)
        assert match and match.group("capture") == "dj_logical_timestamp"
        query = re.sub(format_regex, "DJ_LOGICAL_TIMESTAMP()", args[0].query)
        expected_query = """
        SELECT
          repair_order_id,
          municipality_id,
          hard_hat_id,
          order_date,
          required_date,
          dispatched_date,
          dispatcher_id
        FROM (
          SELECT
            default_DOT_repair_orders.repair_order_id,
            default_DOT_repair_orders.municipality_id,
            default_DOT_repair_orders.hard_hat_id,
            default_DOT_repair_orders.order_date,
            default_DOT_repair_orders.required_date,
            default_DOT_repair_orders.dispatched_date,
            default_DOT_repair_orders.dispatcher_id
          FROM roads.repair_orders AS default_DOT_repair_orders
        ) AS default_DOT_repair_orders_partitioned
        WHERE  dispatched_date = CAST(
          DATE_FORMAT(
            CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP),
            'yyyyMMdd'
          ) AS TIMESTAMP
        )
        """
        compare_query_strings(query, expected_query)

    @pytest.mark.asyncio
    async def test_node_with_dj_logical_timestamp(
        self,
        client_with_query_service_example_loader,
    ) -> None:
        """
        1. Create a transform node that uses dj_logical_timestamp (i.e., it is
           meant to be incrementally materialized).
        2. Create a metric node that references the above transform.
        3. When SQL for the metric is requested without the transform having been materialized,
           the request will fail.
        """
        custom_client = await client_with_query_service_example_loader(["ROADS"])
        await custom_client.post(
            "/nodes/transform/",
            json={
                "description": "Repair orders transform (partitioned)",
                "query": """
                        SELECT
                        repair_order_id,
                        municipality_id,
                        hard_hat_id,
                        order_date,
                        required_date,
                        dispatched_date,
                        dispatcher_id,
                        dj_logical_timestamp('%Y%m%d') as date_partition
                        FROM default.repair_orders
                        WHERE date_format(order_date, 'yyyyMMdd') = dj_logical_timestamp('%Y%m%d')
                    """,
                "mode": "published",
                "name": "default.repair_orders_partitioned",
                "primary_key": ["repair_order_id"],
            },
        )
        await custom_client.post(
            "/nodes/default.repair_orders_partitioned/columns/hard_hat_id/"
            "?dimension=default.hard_hat&dimension_column=hard_hat_id",
        )

        await custom_client.post(
            "/nodes/metric/",
            json={
                "description": "Number of repair orders",
                "query": "SELECT count(repair_order_id) FROM default.repair_orders_partitioned",
                "mode": "published",
                "name": "default.num_repair_orders_partitioned",
            },
        )
        response = await custom_client.get(
            "/sql?metrics=default.num_repair_orders_partitioned"
            "&dimensions=default.hard_hat.last_name",
        )
        format_regex = r"\${(?P<capture>[^}]+)}"

        result_sql = response.json()["sql"]
        match = re.search(format_regex, result_sql)
        assert match and match.group("capture") == "dj_logical_timestamp"
        query = re.sub(format_regex, "FORMATTED", result_sql)
        compare_query_strings(
            query,
            """WITH
m0_default_DOT_num_repair_orders_partitioned AS (SELECT  default_DOT_hard_hat.last_name,
        count(default_DOT_repair_orders_partitioned.repair_order_id)
        default_DOT_num_repair_orders_partitioned
 FROM (SELECT  FORMATTED AS date_partition,
        default_DOT_repair_orders.dispatched_date,
        default_DOT_repair_orders.dispatcher_id,
        default_DOT_repair_orders.hard_hat_id,
        default_DOT_repair_orders.municipality_id,
        default_DOT_repair_orders.order_date,
        default_DOT_repair_orders.repair_order_id,
        default_DOT_repair_orders.required_date
 FROM roads.repair_orders AS default_DOT_repair_orders
 WHERE  date_format(default_DOT_repair_orders.order_date, 'yyyyMMdd') = FORMATTED)
 AS default_DOT_repair_orders_partitioned LEFT JOIN
 (SELECT  default_DOT_hard_hats.hard_hat_id,
        default_DOT_hard_hats.last_name,
        default_DOT_hard_hats.state
 FROM roads.hard_hats AS default_DOT_hard_hats)
 AS default_DOT_hard_hat ON
 default_DOT_repair_orders_partitioned.hard_hat_id = default_DOT_hard_hat.hard_hat_id
 GROUP BY  default_DOT_hard_hat.last_name
)

SELECT  m0_default_DOT_num_repair_orders_partitioned.default_DOT_num_repair_orders_partitioned,
        m0_default_DOT_num_repair_orders_partitioned.last_name
 FROM m0_default_DOT_num_repair_orders_partitioned""",
        )

        await custom_client.post(
            "/engines/",
            json={
                "name": "spark",
                "version": "2.4.4",
                "dialect": "spark",
            },
        )

        # Setting the materialization config should succeed
        response = await custom_client.post(
            "/nodes/default.repair_orders_partitioned/materialization/",
            json={
                "job": "spark_sql",
                "strategy": "full",
                "config": {
                    "partitions": [],
                },
                "schedule": "0 * * * *",
            },
        )
        data = response.json()
        assert (
            data["message"] == "Successfully updated materialization config named "
            "`spark_sql__full` for node `default.repair_orders_partitioned`"
        )

        response = await custom_client.get(
            "/nodes/default.repair_orders_partitioned",
        )
        result_sql = response.json()["materializations"][0]["config"]["query"]
        match = re.search(format_regex, result_sql)
        assert match and match.group("capture") == "dj_logical_timestamp"
        query = re.sub(format_regex, "FORMATTED", result_sql)
        compare_query_strings(
            query,
            "SELECT  FORMATTED AS date_partition,\n\t"
            "default_DOT_repair_orders.dispatched_date,\n\t"
            "default_DOT_repair_orders.dispatcher_id,\n\t"
            "default_DOT_repair_orders.hard_hat_id,\n\t"
            "default_DOT_repair_orders.municipality_id,\n\t"
            "default_DOT_repair_orders.order_date,\n\t"
            "default_DOT_repair_orders.repair_order_id,\n\t"
            "default_DOT_repair_orders.required_date \n"
            " FROM roads.repair_orders AS "
            "default_DOT_repair_orders \n"
            " WHERE  "
            "date_format(default_DOT_repair_orders.order_date, "
            "'yyyyMMdd') = FORMATTED\n\n",
        )

    @pytest.mark.asyncio
    async def test_update_node_query_with_materializations(
        self,
        client_with_query_service_example_loader,
    ):
        """
        Testing updating a node's query when the node already has materializations. The node's
        materializations should be updated based on the new query and rescheduled.
        """
        custom_client = await client_with_query_service_example_loader(["BASIC"])
        await custom_client.post(
            "/engines/",
            json={
                "name": "spark",
                "version": "2.4.4",
                "dialect": "spark",
            },
        )

        await custom_client.post(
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
        await custom_client.patch(
            "/nodes/basic.transform.country_agg/",
            json={
                "query": (
                    "SELECT country, COUNT(DISTINCT id) AS num_users, "
                    "COUNT(DISTINCT preferred_language) AS languages "
                    "FROM basic.source.users GROUP BY 1"
                ),
            },
        )
        response = await custom_client.get("/nodes/basic.transform.country_agg")
        assert response.json()["version"] == "v2.0"
        response = await custom_client.get("/nodes/basic.transform.country_agg/")
        node_output = response.json()
        assert node_output["materializations"] == [
            {
                "backfills": [],
                "config": {
                    "columns": [
                        {
                            "column": None,
                            "name": "country",
                            "node": None,
                            "semantic_entity": None,
                            "semantic_type": None,
                            "type": "string",
                        },
                        {
                            "column": None,
                            "name": "num_users",
                            "node": None,
                            "semantic_entity": None,
                            "semantic_type": None,
                            "type": "bigint",
                        },
                        {
                            "column": None,
                            "name": "languages",
                            "node": None,
                            "semantic_entity": None,
                            "semantic_type": None,
                            "type": "bigint",
                        },
                    ],
                    "lookback_window": None,
                    "query": mock.ANY,
                    "spark": {},
                    "upstream_tables": ["public.basic.dim_users"],
                },
                "deactivated_at": None,
                "strategy": "full",
                "job": "SparkSqlMaterializationJob",
                "name": "spark_sql__full",
                "schedule": "0 * * * *",
                "node_revision_id": mock.ANY,
            },
        ]

    @pytest.mark.asyncio
    async def test_update_column_display_name(self, client_with_roads: AsyncClient):
        """
        Test that updating a column display name works.
        """
        response = await client_with_roads.patch(
            url="/nodes/default.hard_hat/columns/hard_hat_id",
            params={"display_name": "test"},
        )
        assert response.status_code == 201
        assert response.json() == {
            "attributes": [
                {"attribute_type": {"name": "primary_key", "namespace": "system"}},
            ],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "test",
            "name": "hard_hat_id",
            "type": "int",
            "partition": None,
            "unit": None,
        }

    @pytest.mark.asyncio
    async def test_update_column_description(self, client_with_roads: AsyncClient):
        """
        Test that updating a column description works.
        """
        response = await client_with_roads.patch(
            url="/nodes/default.hard_hat/columns/hard_hat_id/description",
            params={"description": "test description"},
        )
        assert response.status_code == 201
        assert response.json() == {
            "attributes": [
                {"attribute_type": {"name": "primary_key", "namespace": "system"}},
            ],
            "description": "test description",
            "dimension": None,
            "dimension_column": None,
            "display_name": "Hard Hat Id",
            "name": "hard_hat_id",
            "type": "int",
            "partition": None,
            "unit": None,
        }

    @pytest.mark.asyncio
    async def test_backfill_failures(self, client_with_query_service):
        """Run backfill failure modes"""

        # Kick off backfill for non-existent materalization
        response = await client_with_query_service.post(
            "/nodes/default.hard_hat/materializations/non_existent/backfill",
            json=[
                {
                    "column_name": "birth_date",
                    "range": ["20230101", "20230201"],
                },
            ],
        )
        assert (
            response.json()["message"]
            == "Materialization with name non_existent not found"
        )


class TestNodeColumnsAttributes:
    """
    Test ``POST /nodes/{name}/attributes/``.
    """

    @pytest.fixture
    def create_source_node_payload(self) -> dict[str, Any]:
        """
        Payload for creating a source node.
        """

        return {
            "name": "comments",
            "description": "A fact table with comments",
            "type": "source",
            "columns": [
                {"name": "id", "type": "int"},
                {
                    "name": "user_id",
                    "type": "int",
                    "dimension": "basic.dimension.users",
                },
                {"name": "event_timestamp", "type": "timestamp"},
                {"name": "post_processing_timestamp", "type": "timestamp"},
                {"name": "text", "type": "string"},
            ],
            "mode": "published",
        }

    @pytest_asyncio.fixture
    async def catalog(self, session: AsyncSession) -> Catalog:
        """
        A catalog fixture.
        """

        catalog = Catalog(name="postgres", uuid=uuid4())
        session.add(catalog)
        await session.commit()
        return catalog

    @pytest_asyncio.fixture
    async def source_node(self, session: AsyncSession) -> Node:
        """
        A source node fixture.
        NOTE: Uses a unique name to avoid conflicts with template database nodes.
        """
        node = Node(
            name="testvalidate.source.users",
            type=NodeType.SOURCE,
            current_version="1",
        )
        node_revision = NodeRevision(
            node=node,
            name=node.name,
            type=node.type,
            version="1",
            columns=[
                Column(name="id", type=IntegerType()),
                Column(name="created_at", type=TimestampType()),
                Column(name="full_name", type=StringType()),
                Column(name="age", type=IntegerType()),
                Column(name="country", type=StringType()),
                Column(name="gender", type=StringType()),
                Column(name="preferred_language", type=StringType()),
            ],
        )
        session.add(node_revision)
        await session.commit()
        return node

    async def set_id_primary_key(self, client_with_basic: AsyncClient):
        """
        Helper function to set id as primary key on basic.dimension.users
        """
        response = await client_with_basic.post(
            "/nodes/basic.dimension.users/columns/id/attributes/",
            json=[
                {
                    "namespace": "system",
                    "name": "primary_key",
                },
            ],
        )
        data = response.json()
        assert data == [
            {
                "name": "id",
                "type": "int",
                "display_name": "Id",
                "attributes": [
                    {"attribute_type": {"name": "primary_key", "namespace": "system"}},
                ],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
        ]

    @pytest.mark.asyncio
    async def test_set_column_attributes(
        self,
        client_with_basic: AsyncClient,
    ):
        """
        Validate that setting column attributes on the node works.
        """
        # Set id as primary key
        await self.set_id_primary_key(client_with_basic)

        # Can set again (idempotent)
        await self.set_id_primary_key(client_with_basic)

        # Set column attributes
        response = await client_with_basic.post(
            "/nodes/basic.dimension.users/columns/id/attributes/",
            json=[
                {
                    "namespace": "system",
                    "name": "primary_key",
                },
            ],
        )
        data = response.json()
        assert data == [
            {
                "name": "id",
                "type": "int",
                "display_name": "Id",
                "attributes": [
                    {"attribute_type": {"name": "primary_key", "namespace": "system"}},
                ],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
        ]

        # Remove primary key attribute from column
        response = await client_with_basic.post(
            "/nodes/basic.source.comments/columns/id/attributes",
            json=[],
        )
        data = response.json()
        assert data == [
            {
                "name": "id",
                "type": "int",
                "display_name": "Id",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
        ]

    @pytest.mark.asyncio
    async def test_set_column_hidden(
        self,
        client_with_basic: AsyncClient,
    ):
        """
        Test setting columns with the `hidden` attribute.
        """
        response = await client_with_basic.post(
            "/nodes/basic.dimension.users/columns/secret_number/attributes/",
            json=[{"namespace": "system", "name": "hidden"}],
        )
        data = response.json()
        assert data == [
            {
                "name": "secret_number",
                "type": "float",
                "display_name": "Secret Number",
                "attributes": [
                    {"attribute_type": {"name": "hidden", "namespace": "system"}},
                ],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
        ]
        response = await client_with_basic.get(
            "/nodes/basic.dimension.users/dimensions",
        )
        column_attributes = {col["name"]: col["properties"] for col in response.json()}
        assert column_attributes == {
            "basic.dimension.users.age": [],
            "basic.dimension.users.country": [],
            "basic.dimension.users.created_at": [],
            "basic.dimension.users.full_name": [],
            "basic.dimension.users.gender": [],
            "basic.dimension.users.id": ["primary_key"],
            "basic.dimension.users.post_processing_timestamp": [],
            "basic.dimension.users.preferred_language": [],
            "basic.dimension.users.secret_number": ["hidden"],
        }

    @pytest.mark.asyncio
    async def test_set_columns_attributes_failed(self, client_with_basic: AsyncClient):
        """
        Test setting column attributes with different failure modes.
        """
        response = await client_with_basic.post(
            "/nodes/basic.dimension.users/columns/created_at/attributes/",
            json=[
                {
                    "namespace": "system",
                    "name": "dimension",
                },
            ],
        )
        data = response.json()
        assert response.status_code == 422
        assert (
            data["message"]
            == "Attribute type `system.dimension` not allowed on node type `dimension`!"
        )

        await client_with_basic.get(
            "/nodes/basic.source.comments/",
        )

        response = await client_with_basic.post(
            "/nodes/basic.source.comments/columns/nonexistent_col/attributes/",
            json=[
                {
                    "name": "primary_key",
                },
            ],
        )
        assert response.status_code == 404
        data = response.json()
        assert data == {
            "message": "Column `nonexistent_col` does not exist on node `basic.source.comments`!",
            "errors": [],
            "warnings": [],
        }

        response = await client_with_basic.post(
            "/nodes/basic.source.comments/columns/id/attributes/",
            json=[
                {
                    "name": "nonexistent_attribute",
                },
            ],
        )
        assert response.status_code == 404
        data = response.json()
        assert data == {
            "message": "Attribute type `system.nonexistent_attribute` does not exist!",
            "errors": [],
            "warnings": [],
        }

        response = await client_with_basic.post(
            "/nodes/basic.source.comments/columns/user_id/attributes/",
            json=[
                {
                    "name": "primary_key",
                },
            ],
        )
        assert response.status_code == 201
        data = response.json()
        assert [col for col in data if col["attributes"]] == [
            {
                "name": "user_id",
                "type": "int",
                "display_name": "User Id",
                "attributes": [
                    {"attribute_type": {"name": "primary_key", "namespace": "system"}},
                ],
                "description": None,
                "dimension": {"name": "basic.dimension.users"},
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
        ]

        response = await client_with_basic.post(
            "/attributes/",
            json={
                "namespace": "example",
                "name": "event_time",
                "description": "Points to a column which represents the time of the event in a "
                "given fact related node. Used to facilitate proper joins with dimension node "
                "to match the desired effect.",
                "allowed_node_types": ["source", "transform"],
                "uniqueness_scope": ["node", "column_type"],
            },
        )
        data = response.json()

        await client_with_basic.post(
            "/nodes/basic.source.comments/columns/event_timestamp/attributes/",
            json=[
                {
                    "namespace": "example",
                    "name": "event_time",
                },
            ],
        )

        response = await client_with_basic.post(
            "/nodes/basic.source.comments/columns/post_processing_timestamp/attributes/",
            json=[
                {
                    "namespace": "example",
                    "name": "event_time",
                },
            ],
        )
        data = response.json()
        assert data == {
            "message": "The column attribute `event_time` is scoped to be unique to the "
            "`['node', 'column_type']` level, but there is more than one column"
            " tagged with it: `event_timestamp, post_processing_timestamp`",
            "errors": [],
            "warnings": [],
        }

        await client_with_basic.post(
            "/nodes/basic.source.comments/columns/event_timestamp/attributes/",
            json=[],
        )

        response = await client_with_basic.get("/nodes/basic.source.comments/")
        data = response.json()
        assert data["columns"] == [
            {
                "name": "id",
                "type": "int",
                "display_name": "Id",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
            {
                "name": "user_id",
                "type": "int",
                "display_name": "User Id",
                "attributes": [
                    {"attribute_type": {"namespace": "system", "name": "primary_key"}},
                ],
                "dimension": {"name": "basic.dimension.users"},
                "dimension_column": None,
                "description": None,
                "partition": None,
                "unit": None,
            },
            {
                "name": "timestamp",
                "type": "timestamp",
                "display_name": "Timestamp",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
            {
                "name": "text",
                "type": "string",
                "display_name": "Text",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
            {
                "name": "event_timestamp",
                "type": "timestamp",
                "display_name": "Event Timestamp",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
            {
                "name": "created_at",
                "type": "timestamp",
                "display_name": "Created At",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
            {
                "name": "post_processing_timestamp",
                "type": "timestamp",
                "display_name": "Post Processing Timestamp",
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "partition": None,
                "unit": None,
            },
        ]


class TestValidateNodes:
    """
    Test ``POST /nodes/validate/``.
    """

    @pytest.mark.asyncio
    async def test_validating_a_valid_node(
        self,
        client_with_account_revenue: AsyncClient,
    ) -> None:
        """
        Test validating a valid node
        """
        response = await client_with_account_revenue.post(
            "/nodes/validate/",
            json={
                "name": "foo",
                "description": "This is my foo transform node!",
                "query": "SELECT payment_id FROM default.large_revenue_payments_only",
                "type": "transform",
            },
        )
        data = response.json()

        assert response.status_code == 200
        assert len(data) == 6
        assert data["columns"] == [
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Payment Id",
                "name": "payment_id",
                "partition": None,
                "unit": None,
                "type": "int",
            },
        ]
        assert data["status"] == "valid"
        assert data["dependencies"][0]["name"] == "default.large_revenue_payments_only"
        assert data["message"] == "Node `foo` is valid."
        assert data["missing_parents"] == []
        assert data["errors"] == []

    @pytest.mark.asyncio
    async def test_validating_an_invalid_node(self, client: AsyncClient) -> None:
        """
        Test validating an invalid node
        """

        response = await client.post(
            "/nodes/validate/",
            json={
                "name": "foo",
                "description": "This is my foo transform node!",
                "query": "SELECT bar FROM large_revenue_payments_only",
                "type": "transform",
            },
        )
        data = response.json()
        assert data["message"] == "Node `foo` is invalid."
        assert [
            e
            for e in data["errors"]
            if e
            == {
                "code": "MISSING_PARENT",
                "message": "Node definition contains references to nodes that do not exist: "
                "large_revenue_payments_only",
                "debug": {"missing_parents": ["large_revenue_payments_only"]},
                "context": "",
            }
        ]

    @pytest.mark.xfail(
        strict=True,
        reason="DJ's synchronous node-create path (validate_node_data in "
        "internal/validation.py) silently accepts transforms with duplicate "
        "output aliases; the deployment validator would reject the same ",
    )
    @pytest.mark.asyncio
    async def test_transform_with_duplicate_output_aliases(
        self,
        client_with_roads: AsyncClient,
    ) -> None:
        """A transform query that projects two columns under the same output
        alias is a SQL anti-pattern; node creation should reject it so the
        bad spec never reaches downstream deploys.
        """
        resp = await client_with_roads.post(
            "/nodes/transform/",
            json={
                "name": "default.ambiguous_alias",
                "description": "Two output columns sharing alias 'dup'.",
                "query": """
                    SELECT
                        ro.repair_order_id,
                        ro.dispatcher_id AS dup,
                        ro.hard_hat_id AS dup
                    FROM default.repair_orders ro
                """,
                "mode": "published",
                "primary_key": ["repair_order_id"],
            },
        )
        assert resp.status_code in (400, 422), resp.json()

    @pytest.mark.asyncio
    async def test_validating_invalid_sql(self, client: AsyncClient) -> None:
        """
        Test validating an invalid node with invalid SQL
        """

        response = await client.post(
            "/nodes/validate/",
            json={
                "name": "foo",
                "description": "This is my foo transform node!",
                "query": "SUPER invalid SQL query",
                "type": "transform",
            },
        )
        data = response.json()

        assert response.status_code == 422
        assert data["message"] == "Node `foo` is invalid."
        assert data["status"] == "invalid"
        assert data["errors"] == [
            {
                "code": "INVALID_SQL_QUERY",
                "message": (
                    "Error parsing SQL `SUPER invalid SQL query`: "
                    "('Parse error 1:0:', \"mismatched input 'SUPER' expecting "
                    "{'(', 'ADD', 'ALTER', 'ANALYZE', 'CACHE', 'CLEAR', 'COMMENT', "
                    "'COMMIT', 'CREATE', 'DELETE', 'DESC', 'DESCRIBE', 'DFS', 'DROP', "
                    "'EXPLAIN', 'EXPORT', 'FROM', 'GRANT', 'IMPORT', 'INSERT', "
                    "'LIST', 'LOAD', 'LOCK', 'MAP', 'MERGE', 'MSCK', 'REDUCE', "
                    "'REFRESH', 'REPAIR', 'REPLACE', 'RESET', 'REVOKE', 'ROLLBACK', "
                    "'SELECT', 'SET', 'SHOW', 'START', 'TABLE', 'TRUNCATE', 'UNCACHE', "
                    "'UNLOCK', 'UPDATE', 'USE', 'VALUES', 'WITH'}\")"
                ),
                "debug": None,
                "context": "",
            },
        ]

    @pytest.mark.asyncio
    async def test_validating_with_missing_parents(self, client: AsyncClient) -> None:
        """
        Test validating a node with a query that has missing parents
        """

        response = await client.post(
            "/nodes/validate/",
            json={
                "name": "foo",
                "description": "This is my foo transform node!",
                "query": "SELECT 1 FROM node_that_does_not_exist",
                "type": "transform",
            },
        )
        data = response.json()

        assert response.status_code == 422
        assert data == {
            "message": "Node `foo` is invalid.",
            "status": "invalid",
            "dependencies": [],
            "missing_parents": ["node_that_does_not_exist"],
            "columns": [
                {
                    "attributes": [],
                    "description": None,
                    "dimension": None,
                    "dimension_column": None,
                    "display_name": "Col0",
                    "name": "col0",
                    "partition": None,
                    "unit": None,
                    "type": "int",
                },
            ],
            "errors": [
                {
                    "code": "MISSING_PARENT",
                    "message": "Node definition contains references to nodes that do not exist: "
                    "node_that_does_not_exist",
                    "debug": {"missing_parents": ["node_that_does_not_exist"]},
                    "context": "",
                },
            ],
        }

    @pytest.mark.asyncio
    async def test_allowing_missing_parents_for_draft_nodes(
        self,
        client: AsyncClient,
    ) -> None:
        """
        Test validating a draft node that's allowed to have missing parents
        """

        response = await client.post(
            "/nodes/validate/",
            json={
                "name": "foo",
                "description": "This is my foo transform node!",
                "query": "SELECT 1 FROM node_that_does_not_exist",
                "type": "transform",
                "mode": "draft",
            },
        )
        data = response.json()

        assert response.status_code == 422
        assert data["message"] == "Node `foo` is invalid."
        assert data["status"] == "invalid"
        assert data["columns"] == [
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Col0",
                "name": "col0",
                "partition": None,
                "unit": None,
                "type": "int",
            },
        ]
        assert data["missing_parents"] == ["node_that_does_not_exist"]
        assert data["errors"] == [
            {
                "code": "MISSING_PARENT",
                "context": "",
                "debug": {"missing_parents": ["node_that_does_not_exist"]},
                "message": "Node definition contains references to nodes that do not exist: "
                "node_that_does_not_exist",
            },
        ]

    @pytest.mark.asyncio
    async def test_raise_when_trying_to_validate_a_source_node(
        self,
        client: AsyncClient,
    ) -> None:
        """
        Test validating a source node which is not possible
        """

        response = await client.post(
            "/nodes/validate/",
            json={
                "name": "foo",
                "description": "This is my foo source node!",
                "type": "source",
                "columns": [
                    {"name": "payment_id", "type": "int"},
                    {"name": "payment_amount", "type": "float"},
                    {"name": "customer_id", "type": "int"},
                    {"name": "account_type", "type": "int"},
                ],
                "tables": [
                    {
                        "database_id": 1,
                        "catalog": "test",
                        "schema": "accounting",
                        "table": "revenue",
                    },
                ],
            },
        )
        data = response.json()

        assert response.status_code == 422
        assert data == {
            "message": "Source nodes cannot be validated",
            "errors": [],
            "warnings": [],
        }

    @pytest.mark.asyncio
    async def test_adding_dimensions_to_node_columns(
        self,
        client_example_loader,
    ):
        """
        Test linking dimensions to node columns
        """
        custom_client = await client_example_loader(["ACCOUNT_REVENUE", "BASIC"])
        # Attach the payment_type dimension to the payment_type column on the revenue node
        response = await custom_client.post(
            "/nodes/default.revenue/columns/payment_type/?dimension=default.payment_type",
        )
        data = response.json()
        assert data == {
            "message": (
                "Dimension node default.payment_type has been successfully "
                "linked to node default.revenue using column payment_type."
            ),
        }
        response = await custom_client.get("/nodes/default.revenue")
        data = response.json()
        assert [
            col["dimension"]["name"] for col in data["columns"] if col["dimension"]
        ] == []

        # Check that after deleting the dimension link, none of the columns have links
        response = await custom_client.delete(
            "/nodes/default.revenue/columns/payment_type/?dimension=default.payment_type",
        )
        data = response.json()
        assert data == {
            "message": (
                "Dimension link default.payment_type to node default.revenue has "
                "been removed."
            ),
        }
        response = await custom_client.get("/nodes/default.revenue")
        data = response.json()
        assert data["dimension_links"] == []
        # assert all(col["dimension"] is None for col in data["columns"])
        response = await custom_client.get("/history?node=default.revenue")
        assert [
            (activity["activity_type"], activity["entity_type"])
            for activity in response.json()
        ] == [("delete", "link"), ("create", "link"), ("create", "node")]

        # Removing the dimension link again will result in no change
        response = await custom_client.delete(
            "/nodes/default.revenue/columns/payment_type/?dimension=default.payment_type",
        )
        data = response.json()
        assert response.status_code == 404
        assert data == {
            "message": "Dimension link to node default.payment_type not found",
        }
        # Check history again, no change
        response = await custom_client.get("/history?node=default.revenue")
        assert [
            (activity["activity_type"], activity["entity_type"])
            for activity in response.json()
        ] == [("delete", "link"), ("create", "link"), ("create", "node")]

        # Check that the proper error is raised when the column doesn't exist
        response = await custom_client.post(
            "/nodes/default.revenue/columns/non_existent_column/?dimension=default.payment_type",
        )
        assert response.status_code == 404
        data = response.json()
        assert data["message"] == (
            "Column non_existent_column does not exist on node default.revenue"
        )

        # Add a dimension including a specific dimension column name
        response = await custom_client.post(
            "/nodes/default.revenue/columns/payment_type/"
            "?dimension=default.payment_type"
            "&dimension_column=payment_type_name",
        )
        assert response.status_code == 422
        data = response.json()
        assert data["message"] == (
            "The column payment_type has type int and is being linked "
            "to the dimension default.payment_type via the dimension column "
            "payment_type_name, which has type string. These column "
            "types are incompatible and the dimension cannot be linked"
        )

        response = await custom_client.post(
            "/nodes/default.revenue/columns/payment_type/?dimension=basic.dimension.users",
        )
        data = response.json()
        assert data["message"] == (
            "Cannot link dimension to node, because catalogs do not match: basic, public"
        )

    @pytest.mark.asyncio
    async def test_link_dimension_compound_pk_rejected(
        self,
        client_example_loader,
    ):
        """
        Linking a dimension that has a compound primary key via the simple
        column-level endpoint must fail with a clear error rather than
        producing a one-column join (which would silently fan out) or
        crashing with IndexError.
        """
        custom_client = await client_example_loader(["ACCOUNT_REVENUE"])
        response = await custom_client.post(
            "/nodes/dimension/",
            json={
                "description": "Compound-PK payment type dim",
                "query": (
                    "SELECT id, payment_type_name, payment_type_classification "
                    "FROM default.payment_type_table"
                ),
                "mode": "published",
                "name": "default.payment_type_compound",
                "primary_key": ["id", "payment_type_name"],
            },
        )
        assert response.status_code in (200, 201), response.json()

        response = await custom_client.post(
            "/nodes/default.revenue/columns/payment_type/"
            "?dimension=default.payment_type_compound",
        )
        assert response.status_code == 422
        assert "compound primary key" in response.json()["message"]

        # Supplying dimension_column doesn't bypass the check — a single-column
        # join still can't correctly link a compound-PK dimension.
        response = await custom_client.post(
            "/nodes/default.revenue/columns/payment_type/"
            "?dimension=default.payment_type_compound&dimension_column=id",
        )
        assert response.status_code == 422
        assert "compound primary key" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_link_dimension_no_pk_requires_dimension_column(
        self,
        client_example_loader,
    ):
        """
        A dimension with no primary key attribute set can't be auto-joined.
        Without `dimension_column` we should return a clean 422 — not crash
        with IndexError. With an explicit `dimension_column` the link should
        succeed and use that column on the dimension side of the join.
        """
        custom_client = await client_example_loader(["ACCOUNT_REVENUE"])
        response = await custom_client.post(
            "/nodes/dimension/",
            json={
                "description": "Payment type dim, PK attribute cleared below",
                "query": (
                    "SELECT id, payment_type_name, payment_type_classification "
                    "FROM default.payment_type_table"
                ),
                "mode": "published",
                "name": "default.payment_type_no_pk",
                "primary_key": ["id"],
            },
        )
        assert response.status_code in (200, 201), response.json()

        # Server requires a PK at create time, so create with one then clear
        # the primary_key attribute to simulate a dim with no PK attribute set.
        response = await custom_client.post(
            "/nodes/default.payment_type_no_pk/columns/id/attributes/",
            json=[],
        )
        assert response.status_code in (200, 201), response.json()

        response = await custom_client.post(
            "/nodes/default.revenue/columns/payment_type/"
            "?dimension=default.payment_type_no_pk",
        )
        assert response.status_code == 422
        assert "no primary key" in response.json()["message"]

        response = await custom_client.post(
            "/nodes/default.revenue/columns/payment_type/"
            "?dimension=default.payment_type_no_pk&dimension_column=id",
        )
        assert response.status_code in (200, 201), response.json()

        node = (await custom_client.get("/nodes/default.revenue")).json()
        link = next(
            link
            for link in node["dimension_links"]
            if link["dimension"]["name"] == "default.payment_type_no_pk"
        )
        assert link["join_sql"] == (
            "default.revenue.payment_type = default.payment_type_no_pk.id"
        )

    @pytest.mark.asyncio
    async def test_link_dimension_uses_provided_dimension_column(
        self,
        client_example_loader,
    ):
        """
        When the caller supplies `dimension_column` on a dim that also has a
        primary key, the join must be built against the supplied column —
        not the primary key (which was silently the case before).
        """
        custom_client = await client_example_loader(["ACCOUNT_REVENUE"])
        # default.payment_type's PK is `id`. We override with payment_type_name
        # (compatible type) and verify the join_sql reflects the override.
        # `default.revenue.payment_type` is int, so first widen its type by
        # picking a compatible column on the revenue side: `account_type` (string).
        response = await custom_client.post(
            "/nodes/default.revenue/columns/account_type/"
            "?dimension=default.payment_type"
            "&dimension_column=payment_type_name",
        )
        assert response.status_code in (200, 201), response.json()

        node = (await custom_client.get("/nodes/default.revenue")).json()
        link = next(
            link
            for link in node["dimension_links"]
            if link["dimension"]["name"] == "default.payment_type"
        )
        assert link["join_sql"] == (
            "default.revenue.account_type = default.payment_type.payment_type_name"
        )

    @pytest.mark.asyncio
    async def test_update_node_with_dimension_links(
        self,
        client_with_roads: AsyncClient,
    ):
        """
        When a node is updated with a new query, the original dimension links and attributes
        on its columns should be preserved where possible (that is, where the new and old
        columns have the same names).
        """
        await client_with_roads.patch(
            "/nodes/default.hard_hat/",
            json={
                "query": """
                SELECT
                    hard_hat_id,
                    title,
                    state
                FROM default.hard_hats
                """,
            },
        )
        response = await client_with_roads.get("/nodes/default.hard_hat/dimensions")
        dimensions = response.json()
        assert {dim["name"] for dim in dimensions} == {
            "default.hard_hat.hard_hat_id",
            "default.hard_hat.state",
            "default.hard_hat.title",
            "default.us_state.state_id",
            "default.us_state.state_name",
            "default.us_state.state_region",
            "default.us_state.state_short",
        }

        response = await client_with_roads.get("/history?node=default.hard_hat")
        history = response.json()
        assert [
            (activity["activity_type"], activity["entity_type"]) for activity in history
        ] == [
            ("update", "node"),
            ("create", "link"),
            ("create", "node"),
        ]

        response = (await client_with_roads.get("/nodes/default.hard_hat")).json()
        assert response["columns"] == [
            {
                "attributes": [
                    {"attribute_type": {"name": "primary_key", "namespace": "system"}},
                ],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Hard Hat Id",
                "name": "hard_hat_id",
                "type": "int",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Title",
                "name": "title",
                "type": "string",
                "partition": None,
                "unit": None,
            },
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "State",
                "name": "state",
                "type": "string",
                "partition": None,
                "unit": None,
            },
        ]

        # Check history of the node with column attribute set
        response = await client_with_roads.get(
            "/history?node=default.hard_hat",
        )
        history = response.json()
        assert [
            (activity["activity_type"], activity["entity_type"]) for activity in history
        ] == [
            ("update", "node"),
            ("create", "link"),
            ("create", "node"),
        ]

        response = await client_with_roads.patch(
            "/nodes/default.hard_hat/",
            json={
                "query": """
                SELECT
                    hard_hat_id,
                    title
                FROM default.hard_hats
                """,
            },
        )
        response = await client_with_roads.get("/nodes/default.hard_hat/dimensions")
        dimensions = response.json()
        assert {dim["name"] for dim in dimensions} == {
            "default.hard_hat.hard_hat_id",
            "default.hard_hat.title",
        }

    @pytest.mark.asyncio
    async def test_propagate_update_downstream(
        self,
        client_with_roads: AsyncClient,
    ):
        """
        Tests that propagating updates downstream preserves dimension links
        """
        # Extract existing dimension links on transform
        response = await client_with_roads.get("/nodes/default.repair_orders_fact")
        existing_dimension_links = response.json()["dimension_links"]

        # Update one of the transform's parents
        response = await client_with_roads.patch(
            "/nodes/default.repair_order_details",
            json={
                "columns": [
                    {"name": "repair_order_id", "type": "int"},
                    {"name": "repair_type_id", "type": "int"},
                    {"name": "discount", "type": "float"},
                ],
            },
        )
        assert response.status_code == 200

        # Check that the transform's original dimension links remain after the parent node's
        # update has been propagated to the transform
        response = await client_with_roads.get("/nodes/default.repair_orders_fact")
        data = response.json()
        assert sorted(
            data["dimension_links"],
            key=lambda key: key["dimension"]["name"],
        ) == sorted(
            existing_dimension_links,
            key=lambda key: key["dimension"]["name"],
        )
        # Node may be valid or invalid depending on whether removed columns were used
        assert data["status"] in ("valid", "invalid")

    @pytest.mark.asyncio
    async def test_update_dimension_remove_pk_column(
        self,
        client_with_roads: AsyncClient,
    ):
        """
        When a dimension node is updated with a new query that removes the original primary key
        column, either a new primary key must be set or the node will be set to invalid.
        """
        response = await client_with_roads.patch(
            "/nodes/default.hard_hat/",
            json={
                "query": """
                SELECT
                    title,
                    state
                FROM default.hard_hats
                """,
                # "primary_key": ["title"],
            },
        )
        assert response.json()["status"] == "invalid"
        response = await client_with_roads.patch(
            "/nodes/default.hard_hat/",
            json={
                "query": """
                SELECT
                    title,
                    state
                FROM default.hard_hats
                """,
                "primary_key": ["title"],
            },
        )
        assert response.json()["status"] == "valid"

    @pytest.mark.asyncio
    async def test_node_downstreams(self, client_with_event: AsyncClient):
        """
        Test getting downstream nodes of different node types.
        """
        response = await client_with_event.get(
            "/nodes/default.event_source/downstream/?node_type=metric",
        )
        data = response.json()
        assert {node["name"] for node in data} == {
            "default.long_events_distinct_countries",
            "default.device_ids_count",
        }

        response = await client_with_event.get(
            "/nodes/default.event_source/downstream/?node_type=transform",
        )
        data = response.json()
        assert {node["name"] for node in data} == {"default.long_events"}

        response = await client_with_event.get(
            "/nodes/default.event_source/downstream/?node_type=dimension",
        )
        data = response.json()
        assert {node["name"] for node in data} == {"default.country_dim"}

        response = await client_with_event.get(
            "/nodes/default.event_source/downstream/",
        )
        data = response.json()
        assert {node["name"] for node in data} == {
            "default.long_events_distinct_countries",
            "default.device_ids_count",
            "default.long_events",
            "default.country_dim",
        }

        # Test depth limiting
        response = await client_with_event.get(
            "/nodes/default.event_source/downstream/?depth=2",
        )
        data = response.json()
        assert {node["name"] for node in data} == {
            "default.long_events_distinct_countries",
            "default.device_ids_count",
            "default.long_events",
            "default.country_dim",
        }
        response = await client_with_event.get(
            "/nodes/default.event_source/downstream/?depth=1",
        )
        data = response.json()
        assert {node["name"] for node in data} == {
            "default.long_events",
            "default.country_dim",
            "default.device_ids_count",
        }
        response = await client_with_event.get(
            "/nodes/default.event_source/downstream/?depth=0",
        )
        data = response.json()
        assert {node["name"] for node in data} == set()

        response = await client_with_event.get(
            "/nodes/default.device_ids_count/downstream/",
        )
        data = response.json()
        assert data == []

        response = await client_with_event.get("/nodes/default.long_events/downstream/")
        data = response.json()
        assert {node["name"] for node in data} == {
            "default.long_events_distinct_countries",
        }

    @pytest.mark.asyncio
    async def test_node_upstreams(self, client_with_event: AsyncClient):
        """
        Test getting upstream nodes of different node types.
        """
        response = await client_with_event.get(
            "/nodes/default.long_events_distinct_countries/upstream/",
        )
        data = response.json()
        assert {node["name"] for node in data} == {
            "default.event_source",
            "default.long_events",
        }
        # Uses cached response
        response = await client_with_event.get(
            "/nodes/default.long_events_distinct_countries/upstream/",
        )
        data = response.json()
        assert {node["name"] for node in data} == {
            "default.event_source",
            "default.long_events",
        }

    @pytest.mark.asyncio
    async def test_list_node_dag(self, client_example_loader):
        """
        Test getting the DAG for a node
        """
        custom_client = await client_example_loader(["EVENT", "ROADS"])
        response = await custom_client.get(
            "/nodes/default.long_events_distinct_countries/dag",
        )
        data = response.json()
        assert {node["name"] for node in data} == {
            "default.country_dim",
            "default.event_source",
            "default.long_events",
            "default.long_events_distinct_countries",
        }

        response = await custom_client.get("/nodes/default.num_repair_orders/dag")
        data = response.json()
        assert {node["name"] for node in data} == {
            "default.dispatcher",
            "default.hard_hat",
            "default.hard_hat_to_delete",
            "default.municipality_dim",
            "default.num_repair_orders",
            "default.repair_order_details",
            "default.repair_orders",
            "default.repair_orders_fact",
            "default.us_state",
        }

    @pytest.mark.asyncio
    async def test_node_column_lineage(self, client_with_roads: AsyncClient):
        """
        Test endpoint to retrieve a node's column-level lineage
        """
        response = await client_with_roads.get(
            "/nodes/default.num_repair_orders/lineage/",
        )
        assert response.json() == [
            {
                "column_name": "default_DOT_num_repair_orders",
                "display_name": "Num Repair Orders",
                "lineage": [
                    {
                        "column_name": "repair_order_id",
                        "display_name": "Repair Orders Fact",
                        "lineage": [
                            {
                                "column_name": "repair_order_id",
                                "display_name": "default.roads.repair_orders",
                                "lineage": [],
                                "node_name": "default.repair_orders",
                                "node_type": "source",
                            },
                        ],
                        "node_name": "default.repair_orders_fact",
                        "node_type": "transform",
                    },
                ],
                "node_name": "default.num_repair_orders",
                "node_type": "metric",
            },
        ]

        await client_with_roads.post(
            "/nodes/metric/",
            json={
                "name": "default.discounted_repair_orders",
                "query": (
                    """
                    SELECT
                      cast(sum(if(discount > 0.0, 1, 0)) as double) / NULLIF(count(repair_order_id), 0)
                    FROM default.repair_order_details
                    """
                ),
                "mode": "published",
                "description": "Discounted Repair Orders",
            },
        )
        response = await client_with_roads.get(
            "/nodes/default.discounted_repair_orders/lineage/",
        )
        assert response.json() == [
            {
                "column_name": "default_DOT_discounted_repair_orders",
                "node_name": "default.discounted_repair_orders",
                "node_type": "metric",
                "display_name": "Discounted Repair Orders",
                "lineage": [
                    {
                        "column_name": "repair_order_id",
                        "node_name": "default.repair_order_details",
                        "node_type": "source",
                        "display_name": "default.roads.repair_order_details",
                        "lineage": [],
                    },
                    {
                        "column_name": "discount",
                        "node_name": "default.repair_order_details",
                        "node_type": "source",
                        "display_name": "default.roads.repair_order_details",
                        "lineage": [],
                    },
                ],
            },
        ]

    @pytest.mark.asyncio
    async def test_node_column_lineage_derived_metric(
        self,
        client_with_roads: AsyncClient,
    ):
        """
        A derived metric (references another metric, no FROM clause, no explicit alias)
        stores its output column as 'col0' during creation, but column_lineage uses
        format_metric_alias which aliases it to amenable_name(node_name). These names
        don't match, so the projection lookup returns an empty list. Verify that the
        endpoint returns 200 with empty lineage rather than crashing with IndexError.
        """
        await client_with_roads.post(
            "/nodes/metric/",
            json={
                "name": "default.derived_orders_scaled",
                "query": "SELECT default.num_repair_orders * 2.0",
                "mode": "published",
                "description": "Derived metric with no explicit alias",
            },
        )
        response = await client_with_roads.get(
            "/nodes/default.derived_orders_scaled/lineage/",
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data) == 1
        assert data[0]["node_name"] == "default.derived_orders_scaled"
        assert data[0]["node_type"] == "metric"

    @pytest.mark.asyncio
    async def test_revalidating_existing_nodes(self, client_with_roads: AsyncClient):
        """
        Test revalidating all example nodes and confirm that they are set to valid
        """
        await client_with_roads.post(
            "/nodes/cube/",
            json={
                "metrics": [
                    "default.num_repair_orders",
                    "default.avg_repair_price",
                    "default.total_repair_cost",
                ],
                "dimensions": [
                    "default.hard_hat.hire_date",
                    "default.hard_hat.state",
                    "default.dispatcher.company_name",
                ],
                "filters": [],
                "description": "Cube of various metrics related to repairs",
                "mode": "published",
                "name": "default.repairs_cube",
            },
        )
        for node in (await client_with_roads.get("/nodes/")).json():
            if node.startswith("default."):
                response = (
                    await client_with_roads.post(
                        f"/nodes/{node}/validate/",
                    )
                ).json()
                status = response["status"]
                print("node", node, "status", response)
                assert status == "valid"
                print("node", node, "status", status)
                assert status == "valid"
        # Confirm that they still show as valid server-side
        for node in (await client_with_roads.get("/nodes/")).json():
            if node.startswith("default."):
                node = (await client_with_roads.get(f"/nodes/{node}")).json()
                assert node["status"] == "valid"

    @pytest.mark.asyncio
    async def test_lineage_on_complex_transforms(self, client_with_roads: AsyncClient):
        """
        Test metric lineage on more complex transforms and metrics
        """
        response = (
            await client_with_roads.get("/nodes/default.regional_level_agg/")
        ).json()
        columns = response["columns"]
        columns_map = {col["name"]: col for col in columns}
        assert columns_map["us_region_id"] == {
            "attributes": [
                {"attribute_type": {"name": "primary_key", "namespace": "system"}},
            ],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Us Region Id",
            "name": "us_region_id",
            "type": "int",
            "partition": None,
            "unit": None,
        }
        assert columns_map["state_name"] == {
            "attributes": [
                {"attribute_type": {"name": "primary_key", "namespace": "system"}},
            ],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "State Name",
            "name": "state_name",
            "type": "string",
            "partition": None,
            "unit": None,
        }
        assert columns_map["location_hierarchy"] == {
            "attributes": [],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Location Hierarchy",
            "name": "location_hierarchy",
            "type": "string",
            "partition": None,
            "unit": None,
        }
        assert columns_map["order_year"] == {
            "attributes": [
                {"attribute_type": {"name": "primary_key", "namespace": "system"}},
            ],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Order Year",
            "name": "order_year",
            "type": "int",
            "partition": None,
            "unit": None,
        }
        assert columns_map["order_month"] == {
            "attributes": [
                {"attribute_type": {"name": "primary_key", "namespace": "system"}},
            ],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Order Month",
            "name": "order_month",
            "type": "int",
            "partition": None,
            "unit": None,
        }
        assert columns_map["order_day"] == {
            "attributes": [
                {"attribute_type": {"name": "primary_key", "namespace": "system"}},
            ],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Order Day",
            "name": "order_day",
            "type": "int",
            "partition": None,
            "unit": None,
        }
        assert columns_map["completed_repairs"] == {
            "attributes": [],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Completed Repairs",
            "name": "completed_repairs",
            "type": "bigint",
            "partition": None,
            "unit": None,
        }
        assert columns_map["total_repairs_dispatched"] == {
            "attributes": [],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Total Repairs Dispatched",
            "name": "total_repairs_dispatched",
            "type": "bigint",
            "partition": None,
            "unit": None,
        }
        assert columns_map["total_amount_in_region"] == {
            "attributes": [],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Total Amount In Region",
            "name": "total_amount_in_region",
            "type": "double",
            "partition": None,
            "unit": None,
        }
        assert columns_map["avg_repair_amount_in_region"] == {
            "attributes": [],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Avg Repair Amount In Region",
            "name": "avg_repair_amount_in_region",
            "type": "double",
            "partition": None,
            "unit": None,
        }
        assert columns_map["avg_dispatch_delay"] == {
            "attributes": [],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Avg Dispatch Delay",
            "name": "avg_dispatch_delay",
            "type": "double",
            "partition": None,
            "unit": None,
        }
        assert columns_map["unique_contractors"] == {
            "attributes": [],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Unique Contractors",
            "name": "unique_contractors",
            "type": "bigint",
            "partition": None,
            "unit": None,
        }

        response = (
            await client_with_roads.get(
                "/nodes/default.regional_repair_efficiency/",
            )
        ).json()
        assert response["columns"] == [
            {
                "attributes": [],
                "description": None,
                "dimension": None,
                "dimension_column": None,
                "display_name": "Regional Repair Efficiency",
                "name": "default_DOT_regional_repair_efficiency",
                "type": "double",
                "partition": None,
                "unit": None,
            },
        ]
        response = (
            await client_with_roads.get(
                "/nodes/default.regional_repair_efficiency/lineage/",
            )
        ).json()
        assert response == [
            {
                "column_name": "default_DOT_regional_repair_efficiency",
                "node_name": "default.regional_repair_efficiency",
                "node_type": "metric",
                "display_name": "Regional Repair Efficiency",
                "lineage": [
                    {
                        "column_name": "total_amount_nationwide",
                        "node_name": "default.national_level_agg",
                        "node_type": "transform",
                        "display_name": "National Level Agg",
                        "lineage": [
                            {
                                "column_name": "quantity",
                                "node_name": "default.repair_order_details",
                                "node_type": "source",
                                "display_name": "default.roads.repair_order_details",
                                "lineage": [],
                            },
                            {
                                "column_name": "price",
                                "node_name": "default.repair_order_details",
                                "node_type": "source",
                                "display_name": "default.roads.repair_order_details",
                                "lineage": [],
                            },
                        ],
                    },
                    {
                        "column_name": "total_amount_in_region",
                        "node_name": "default.regional_level_agg",
                        "node_type": "transform",
                        "display_name": "Regional Level Agg",
                        "lineage": [
                            {
                                "column_name": "quantity",
                                "node_name": "default.repair_order_details",
                                "node_type": "source",
                                "display_name": "default.roads.repair_order_details",
                                "lineage": [],
                            },
                            {
                                "column_name": "price",
                                "node_name": "default.repair_order_details",
                                "node_type": "source",
                                "display_name": "default.roads.repair_order_details",
                                "lineage": [],
                            },
                        ],
                    },
                    {
                        "column_name": "total_repairs_dispatched",
                        "node_name": "default.regional_level_agg",
                        "node_type": "transform",
                        "display_name": "Regional Level Agg",
                        "lineage": [
                            {
                                "column_name": "repair_order_id",
                                "node_name": "default.repair_orders",
                                "node_type": "source",
                                "display_name": "default.roads.repair_orders",
                                "lineage": [],
                            },
                        ],
                    },
                    {
                        "column_name": "completed_repairs",
                        "node_name": "default.regional_level_agg",
                        "node_type": "transform",
                        "display_name": "Regional Level Agg",
                        "lineage": [
                            {
                                "column_name": "repair_order_id",
                                "node_name": "default.repair_orders",
                                "node_type": "source",
                                "display_name": "default.roads.repair_orders",
                                "lineage": [],
                            },
                            {
                                "column_name": "dispatched_date",
                                "node_name": "default.repair_orders",
                                "node_type": "source",
                                "display_name": "default.roads.repair_orders",
                                "lineage": [],
                            },
                        ],
                    },
                ],
            },
        ]

    @pytest.mark.asyncio
    async def test_revalidate_restores_parents_when_query_uses_alias(
        self,
        session: AsyncSession,
        client_with_roads: AsyncClient,
    ):
        """
        Regression test: revalidate_node must use NodeRevision.name (from
        dependencies_map.keys()) not str(ast.Table) (from .values()), which
        includes the SQL alias and produces names like
        "default.repair_orders AS ro" that never match DB rows.

        Create a transform whose query aliases its source table, clear the
        stored parent links, revalidate, and confirm the parent is restored.
        """
        response = await client_with_roads.post(
            "/nodes/transform/",
            json={
                "name": "default.test_alias_parent",
                "query": (
                    "SELECT ro.repair_order_id, ro.dispatcher_id "
                    "FROM default.repair_orders AS ro"
                ),
                "description": "Transform using a table alias",
                "mode": "published",
            },
        )
        assert response.status_code == 201
        assert response.json()["parents"] == [{"name": "default.repair_orders"}]

        # Wipe the stored parent relationships to simulate drift
        await session.execute(
            text(
                """
                DELETE FROM noderelationship
                WHERE child_id IN (
                    SELECT id FROM noderevision WHERE name = 'default.test_alias_parent'
                )
                """,
            ),
        )
        await session.commit()
        session.expire_all()

        # Confirm they're gone
        node_data = (
            await client_with_roads.get("/nodes/default.test_alias_parent/")
        ).json()
        assert node_data["parents"] == []

        # Revalidate — must restore the parent using the clean node name
        result = await client_with_roads.post(
            "/nodes/default.test_alias_parent/validate/",
        )
        assert result.status_code == 200
        assert result.json()["status"] == "valid"

        node_data = (
            await client_with_roads.get("/nodes/default.test_alias_parent/")
        ).json()
        assert node_data["parents"] == [{"name": "default.repair_orders"}]

    @pytest.mark.asyncio
    async def test_revalidate_sets_column_order_when_missing(
        self,
        session: AsyncSession,
        client_with_roads: AsyncClient,
    ):
        """Test that revalidation sets order on columns that don't have it

        This test exercises the code path in revalidate_node where:
        - existing_col.order is None
        - The order is set based on the column's position
        """
        # Create a transform node
        response = await client_with_roads.post(
            "/nodes/transform/",
            json={
                "name": "default.test_order",
                "query": "SELECT repair_order_id, dispatcher_id FROM default.repair_orders",
                "description": "Test transform",
                "mode": "published",
            },
        )
        assert response.status_code == 201

        # Clear order on columns to simulate legacy data without order field populated
        await session.execute(
            text(
                """
            UPDATE "column"
            SET "order" = NULL
            WHERE node_revision_id IN (
                SELECT id FROM noderevision WHERE name = 'default.test_order'
            )
            """,
            ),
        )
        await session.commit()
        # Expire all cached objects so SQLAlchemy reloads fresh data from the database
        session.expire_all()

        # Revalidate - this should succeed and set order on columns
        result = await client_with_roads.post("/nodes/default.test_order/validate/")
        assert result.status_code == 200
        assert result.json()["status"] == "valid"

        # Verify the node is accessible and has the correct columns
        node_data = (await client_with_roads.get("/nodes/default.test_order/")).json()
        assert len(node_data["columns"]) == 2
        assert {col["name"] for col in node_data["columns"]} == {
            "repair_order_id",
            "dispatcher_id",
        }

    @pytest.mark.asyncio
    async def test_revalidate_adds_new_columns_with_order(
        self,
        client_with_roads: AsyncClient,
        session: AsyncSession,
    ):
        """
        Test that revalidation adds new columns with proper order
        """
        # Create a transform node
        response = await client_with_roads.post(
            "/nodes/transform/",
            json={
                "name": "default.test_new_cols",
                "query": "SELECT repair_order_id, dispatcher_id FROM default.repair_orders",
                "description": "Test transform",
                "mode": "published",
            },
        )
        assert response.status_code == 201

        # Delete all columns from this node to simulate a state where columns need to be added
        await session.execute(
            text(
                """
                DELETE FROM "column"
                WHERE node_revision_id IN (
                    SELECT id FROM noderevision WHERE name = 'default.test_new_cols'
                )
                """,
            ),
        )
        await session.commit()
        # Expire all cached objects so SQLAlchemy reloads fresh data from the database
        session.expire_all()

        # Revalidate - this should discover columns and add them with the correct order
        result = await client_with_roads.post("/nodes/default.test_new_cols/validate/")
        assert result.status_code == 200

        # Verify the node now has the columns with proper order
        node_data = (
            await client_with_roads.get("/nodes/default.test_new_cols/")
        ).json()
        assert len(node_data["columns"]) == 2
        column_names = [col["name"] for col in node_data["columns"]]
        assert set(column_names) == {"repair_order_id", "dispatcher_id"}

    @pytest.mark.asyncio
    async def test_revalidate_preserves_column_metadata(
        self,
        client_with_roads: AsyncClient,
        session: AsyncSession,
    ):
        """When revalidation triggers a new revision, user-supplied column
        metadata (description, display_name) on the old revision must survive
        the bump. Previously revalidate_node wholesale-replaced new_revision
        columns with the validator's bare columns, wiping descriptions.
        """
        response = await client_with_roads.post(
            "/nodes/transform/",
            json={
                "name": "default.test_meta_preserved",
                "query": "SELECT repair_order_id, dispatcher_id FROM default.repair_orders",
                "description": "Test transform",
                "mode": "published",
            },
        )
        assert response.status_code == 201

        # Seed descriptions and display_names on the current revision's columns
        # to simulate user-supplied metadata.
        await session.execute(
            text(
                """
                UPDATE "column"
                SET description = 'desc-' || name,
                    display_name = 'Display ' || name
                WHERE node_revision_id IN (
                    SELECT id FROM noderevision WHERE name = 'default.test_meta_preserved'
                )
                """,
            ),
        )
        # Also move a stored column's type away from what the query produces, so
        # revalidate detects a real change and forks a new revision. (A cleared
        # column order would not: that is backfilled in place without a bump.)
        await session.execute(
            text(
                """
                UPDATE "column"
                SET type = 'string'
                WHERE name = 'dispatcher_id' AND node_revision_id IN (
                    SELECT id FROM noderevision WHERE name = 'default.test_meta_preserved'
                )
                """,
            ),
        )
        await session.commit()
        session.expire_all()

        result = await client_with_roads.post(
            "/nodes/default.test_meta_preserved/validate/",
        )
        assert result.status_code == 200
        assert result.json()["status"] == "valid"

        node_data = (
            await client_with_roads.get("/nodes/default.test_meta_preserved/")
        ).json()
        cols_by_name = {col["name"]: col for col in node_data["columns"]}
        assert set(cols_by_name) == {"repair_order_id", "dispatcher_id"}
        for col_name, col in cols_by_name.items():
            assert col["description"] == f"desc-{col_name}", (
                f"description was wiped on revalidation for {col_name}: "
                f"got {col['description']!r}"
            )
            assert col["display_name"] == f"Display {col_name}", (
                f"display_name was wiped on revalidation for {col_name}: "
                f"got {col['display_name']!r}"
            )

    @pytest.mark.asyncio
    async def test_revalidate_preserves_column_metadata_post_deployment(
        self,
        client_with_roads: AsyncClient,
        session: AsyncSession,
    ):
        """End-to-end: a node deployed via POST /deployments with user-supplied
        column descriptions must keep those descriptions across a subsequent
        revalidate_node call.

        Production pattern: dj-arc CI deploys → descriptions land in
        revision N. Some external POST /nodes/{name}/validate/ (or a PATCH on
        an upstream that schedules propagate_update_downstream) fires
        revalidate_node, which used to wipe descriptions when it bumped to
        revision N+1. This test exercises that full sequence: deploy via the
        modern deployments API, then revalidate, and assert descriptions
        survive.
        """
        # Use a fresh namespace so the deployment doesn't try to delete the
        # client_with_roads fixture's existing nodes in 'default'.
        ns = "meta_preserve_test"
        deployment_spec = {
            "namespace": ns,
            "nodes": [
                {
                    "node_type": "source",
                    "name": "src",
                    "catalog": "default",
                    "schema": "test",
                    "table": "src",
                    "columns": [
                        {"name": "repair_order_id", "type": "int"},
                        {"name": "dispatcher_id", "type": "int"},
                    ],
                },
                {
                    "node_type": "transform",
                    "name": "test_deploy_meta",
                    "query": "SELECT repair_order_id, dispatcher_id FROM ${prefix}src",
                    "description": "Transform deployed with column metadata",
                    "mode": "published",
                    "columns": [
                        {
                            "name": "repair_order_id",
                            "type": "int",
                            "display_name": "Repair Order ID",
                            "description": "The repair order identifier",
                        },
                        {
                            "name": "dispatcher_id",
                            "type": "int",
                            "display_name": "Dispatcher ID",
                            "description": "The dispatcher's identifier",
                        },
                    ],
                },
            ],
        }

        deploy_response = await client_with_roads.post(
            "/deployments",
            json=deployment_spec,
        )
        assert deploy_response.status_code in (200, 201), deploy_response.text
        deployment_id = deploy_response.json()["uuid"]
        # Wait for deployment to complete.
        status_data = None
        for _ in range(30):
            status_response = await client_with_roads.get(
                f"/deployments/{deployment_id}",
            )
            status_data = status_response.json()
            if status_data["status"] in ("success", "failed"):
                break
            await asyncio.sleep(0.1)
        assert status_data is not None and status_data["status"] == "success", (
            f"Deployment did not succeed: {status_data}"
        )

        # Confirm descriptions landed in the deploy.
        node_after_deploy = (
            await client_with_roads.get("/nodes/meta_preserve_test.test_deploy_meta/")
        ).json()
        post_deploy_descriptions = {
            col["name"]: col["description"] for col in node_after_deploy["columns"]
        }
        assert post_deploy_descriptions == {
            "repair_order_id": "The repair order identifier",
            "dispatcher_id": "The dispatcher's identifier",
        }, f"Deploy did not land descriptions: {post_deploy_descriptions}"

        # Force revalidate_node to detect a column change so it creates a new
        # revision. A stored type that disagrees with the query is a major change;
        # a cleared column order is not, since that is backfilled in place.
        await session.execute(
            text(
                """
                UPDATE "column"
                SET type = 'string'
                WHERE name = 'dispatcher_id' AND node_revision_id IN (
                    SELECT id FROM noderevision WHERE name = 'meta_preserve_test.test_deploy_meta'
                )
                """,
            ),
        )
        await session.commit()
        session.expire_all()

        result = await client_with_roads.post(
            "/nodes/meta_preserve_test.test_deploy_meta/validate/",
        )
        assert result.status_code == 200
        assert result.json()["status"] == "valid"

        # Descriptions must still be present on the new revision.
        node_after_validate = (
            await client_with_roads.get("/nodes/meta_preserve_test.test_deploy_meta/")
        ).json()
        post_validate_descriptions = {
            col["name"]: col["description"] for col in node_after_validate["columns"]
        }
        assert post_validate_descriptions == post_deploy_descriptions, (
            f"Revalidation wiped descriptions deployed via the deployment API. "
            f"Before: {post_deploy_descriptions}, after: {post_validate_descriptions}"
        )

    @pytest.mark.asyncio
    async def test_revalidate_writes_history_event(
        self,
        client_with_roads: AsyncClient,
        session: AsyncSession,
    ):
        """revalidate_node must record a history event when it changes a node's
        stored columns. Without it, /history?node=<name> only shows deploy-driven
        updates and silently masks what revalidation did (UI validate, downstream
        propagation, manual /validate calls).

        The column-order backfill exercised here no longer bumps the version --
        filling in DJ's own bookkeeping is not a change to the node -- but it does
        still rewrite the stored row, so the audit trail must still explain it.
        Losing the bump must not mean losing the record.
        """
        response = await client_with_roads.post(
            "/nodes/transform/",
            json={
                "name": "default.test_revalidate_history",
                "query": "SELECT repair_order_id FROM default.repair_orders",
                "description": "Test transform",
                "mode": "published",
            },
        )
        assert response.status_code == 201

        # Clear the stored order so revalidate_node has a backfill to do.
        await session.execute(
            text(
                """
                UPDATE "column"
                SET "order" = NULL
                WHERE node_revision_id IN (
                    SELECT id FROM noderevision WHERE name = 'default.test_revalidate_history'
                )
                """,
            ),
        )
        await session.commit()
        session.expire_all()

        history_before = (
            await client_with_roads.get(
                "/history?node=default.test_revalidate_history",
            )
        ).json()

        result = await client_with_roads.post(
            "/nodes/default.test_revalidate_history/validate/",
        )
        assert result.status_code == 200
        assert result.json()["status"] == "valid"

        history_after = (
            await client_with_roads.get(
                "/history?node=default.test_revalidate_history",
            )
        ).json()

        # An additional history event was emitted by revalidate_node, naming the
        # columns whose missing order it backfilled and the version it left the
        # node on. Without this the audit trail says nothing at all: no version
        # changed, so nothing else records that the row was rewritten.
        revalidate_events = [
            e["details"]
            for e in history_after
            if e.get("activity_type") == "update"
            and (e.get("details") or {}).get("reason") == "column order backfill"
        ]
        assert revalidate_events == [
            {
                "version": "v1.0",
                "reason": "column order backfill",
                "order_fixed": ["repair_order_id"],
            },
        ], f"Expected one backfill event; got events: {history_after}"
        assert len(history_after) > len(history_before)

        # And the node itself did not turn over.
        node_after = (
            await client_with_roads.get("/nodes/default.test_revalidate_history")
        ).json()
        assert node_after["version"] == "v1.0"

    @pytest.mark.asyncio
    async def test_revalidate_via_propagation_writes_one_history_event(
        self,
        client_with_roads: AsyncClient,
        session: AsyncSession,
    ):
        """revalidate_node accepts ``record_revision_bump_event`` so that
        callers which write their own (richer) history event don't end up
        with two audit rows per downstream version bump.

        ``propagate_update_downstream`` already records an UPDATE event with
        upstream context for each downstream it bumps; the inner revalidate
        event would duplicate that row.
        """
        from datajunction_server.database.user import User
        from datajunction_server.internal.nodes import revalidate_node

        async def capture_history(event, session):  # type: ignore
            captured.append(event)

        captured: list = []

        response = await client_with_roads.post(
            "/nodes/transform/",
            json={
                "name": "default.test_one_event_only",
                "query": "SELECT repair_order_id FROM default.repair_orders",
                "description": "Test transform",
                "mode": "published",
            },
        )
        assert response.status_code == 201

        # Force the revalidate code path to create a new revision. It has to be a
        # real change -- a stored type the query disagrees with -- because the
        # cheaper triggers no longer fork a revision, and a test that suppresses an
        # event which was never going to be written proves nothing.
        await session.execute(
            text(
                """
                UPDATE "column"
                SET type = 'string'
                WHERE node_revision_id IN (
                    SELECT id FROM noderevision WHERE name = 'default.test_one_event_only'
                )
                """,
            ),
        )
        await session.commit()
        session.expire_all()

        user = (
            await session.execute(select(User).where(User.username == "dj"))
        ).scalar_one()

        await revalidate_node(
            name="default.test_one_event_only",
            session=session,
            current_user=user,
            save_history=capture_history,
            record_revision_bump_event=False,
        )

        # The opt-out caller path emits no inner history event.
        revalidate_events = [
            e
            for e in captured
            if getattr(e, "activity_type", None) == "update"
            and (getattr(e, "details", None) or {}).get("reason") == "revalidate"
        ]
        assert revalidate_events == [], (
            f"Expected no revalidate-reason history event when "
            f"record_revision_bump_event=False; got {revalidate_events}"
        )

    @pytest.mark.asyncio
    async def test_update_node_preserves_column_metadata(
        self,
        client_with_roads: AsyncClient,
        session: AsyncSession,
    ):
        """PATCH /nodes/{name} with a columns payload must preserve
        user-supplied metadata (description, display_name, unit, partition)
        on surviving columns, even when those fields aren't in the payload.

        The PATCH path goes through ``update_any_node`` →
        ``create_new_revision_from_existing``, which previously built fresh
        Column objects with only name/type/dimension/attributes/order —
        silently wiping the rest. This is the same antipattern that
        ``revalidate_node`` had; the fix mirrors the merge-by-name pattern.
        """
        response = await client_with_roads.post(
            "/nodes/source/",
            json={
                "name": "default.test_patch_meta",
                "node_type": "source",
                "catalog": "default",
                "schema_": "test",
                "table": "patch_meta",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "name", "type": "string"},
                ],
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.text

        await session.execute(
            text(
                """
                UPDATE "column"
                SET description = 'desc-' || name,
                    display_name = 'Display ' || name
                WHERE node_revision_id IN (
                    SELECT id FROM noderevision WHERE name = 'default.test_patch_meta'
                )
                """,
            ),
        )
        await session.commit()
        session.expire_all()

        # PATCH with a columns payload that doesn't repeat description/display_name.
        patch_response = await client_with_roads.patch(
            "/nodes/default.test_patch_meta/",
            json={
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "name", "type": "string"},
                    {"name": "extra", "type": "string"},
                ],
            },
        )
        assert patch_response.status_code == 200, patch_response.text

        node_after = (
            await client_with_roads.get("/nodes/default.test_patch_meta/")
        ).json()
        cols_by_name = {col["name"]: col for col in node_after["columns"]}

        # Surviving columns retain their seeded metadata.
        for col_name in ("id", "name"):
            assert cols_by_name[col_name]["description"] == f"desc-{col_name}", (
                f"description was wiped on PATCH for {col_name}: "
                f"{cols_by_name[col_name]}"
            )
            assert cols_by_name[col_name]["display_name"] == f"Display {col_name}", (
                f"display_name was wiped on PATCH for {col_name}: "
                f"{cols_by_name[col_name]}"
            )

        # Newly added columns have no preserved metadata (correct — there's
        # nothing to preserve), but they're still present.
        assert "extra" in cols_by_name

    @pytest.mark.asyncio
    async def test_update_node_preserves_column_partition(
        self,
        client_with_roads: AsyncClient,
        session: AsyncSession,
    ):
        """PATCH /nodes with a columns payload must deep-copy the existing
        column's partition onto the new revision so partition metadata
        isn't silently dropped.
        """
        response = await client_with_roads.post(
            "/nodes/source/",
            json={
                "name": "default.test_patch_partition",
                "node_type": "source",
                "catalog": "default",
                "schema_": "test",
                "table": "patch_partition",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "event_date", "type": "date"},
                ],
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.text

        # Seed a partition on event_date.
        await session.execute(
            text(
                """
                INSERT INTO partition (type_, granularity, format, column_id)
                SELECT 'TEMPORAL', 'DAY', 'yyyyMMdd', c.id
                FROM "column" c
                JOIN noderevision nr ON c.node_revision_id = nr.id
                WHERE nr.name = 'default.test_patch_partition' AND c.name = 'event_date'
                """,
            ),
        )
        await session.commit()
        session.expire_all()

        # PATCH with a columns payload that doesn't repeat the partition.
        patch_response = await client_with_roads.patch(
            "/nodes/default.test_patch_partition/",
            json={
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "event_date", "type": "date"},
                ],
            },
        )
        assert patch_response.status_code == 200, patch_response.text

        node_after = (
            await client_with_roads.get("/nodes/default.test_patch_partition/")
        ).json()
        cols_by_name = {col["name"]: col for col in node_after["columns"]}
        partition = cols_by_name["event_date"]["partition"]
        assert partition is not None, (
            f"partition was wiped on PATCH: {cols_by_name['event_date']}"
        )
        assert partition["type_"] == "temporal"
        assert partition["granularity"] == "day"

    @pytest.mark.asyncio
    async def test_patch_column_fields_are_categorized(self):
        """Every Column field must be categorized as either preserved-on-PATCH,
        settable-via-PATCH, or infrastructure. This is the meta-guard that
        catches the failure mode of this PR's bug at the source: someone adds
        a new Column field and forgets to thread it through
        ``_build_columns_for_revision_update``.

        When this test fails for an uncategorized field, the maintainer must
        make a deliberate choice and update both the categorization sets here
        AND ``_build_columns_for_revision_update`` (or the PATCH payload
        schema, ``SourceColumnOutput``).
        """
        from sqlalchemy import inspect as sa_inspect

        # Fields PATCH must preserve when the payload doesn't repeat them.
        # Adding to this set requires also updating
        # ``_build_columns_for_revision_update`` to copy from the existing column.
        preserved_scalars = {"display_name", "description", "unit"}
        preserved_relationships = {"partition"}

        # Fields the PATCH payload (SourceColumnOutput) lets the user set.
        # Adding to this set requires also updating ``SourceColumnOutput``
        # and ``_build_columns_for_revision_update``'s constructor args.
        settable_scalars = {"name", "type", "order", "dimension_id", "dimension_column"}
        settable_relationships = {"attributes", "dimension"}

        # FK plumbing / backrefs / admin-managed fields not touched by PATCH.
        infrastructure_scalars = {
            "id",
            "node_revision_id",
            "partition_id",
            "measure_id",
        }
        infrastructure_relationships = {"node_revision", "measure"}

        all_scalars = {c.key for c in sa_inspect(Column).columns}
        all_relationships = {r.key for r in sa_inspect(Column).mapper.relationships}

        categorized_scalars = (
            preserved_scalars | settable_scalars | infrastructure_scalars
        )
        uncategorized_scalars = all_scalars - categorized_scalars
        assert uncategorized_scalars == set(), (
            f"Column has uncategorized scalar field(s) {uncategorized_scalars}. "
            "Decide one: (a) PATCH preserves it — add to `preserved_scalars` "
            "here AND to `_build_columns_for_revision_update` (copy from "
            "`existing`); (b) PATCH sets it — add to `settable_scalars` here, "
            "to `SourceColumnOutput`, and as a constructor arg in "
            "`_build_columns_for_revision_update`; or (c) it's plumbing — "
            "add to `infrastructure_scalars` here."
        )

        categorized_relationships = (
            preserved_relationships
            | settable_relationships
            | infrastructure_relationships
        )
        uncategorized_relationships = all_relationships - categorized_relationships
        assert uncategorized_relationships == set(), (
            f"Column has uncategorized relationship(s) {uncategorized_relationships}. "
            "Decide one: preserved on PATCH (add to `preserved_relationships` "
            "AND to `_build_columns_for_revision_update`), settable via PATCH "
            "(add to `settable_relationships` AND to `SourceColumnOutput`), or "
            "infrastructure (add to `infrastructure_relationships`)."
        )

    @pytest.mark.asyncio
    async def test_patch_preserves_all_metadata_fields(
        self,
        client_with_roads: AsyncClient,
        session: AsyncSession,
    ):
        """Seed every preserved-on-PATCH field on a column, PATCH with just
        name/type, and assert each survives. Companion to
        ``test_patch_column_fields_are_categorized`` — that test asserts the
        categorization is complete; this one asserts the categorization holds
        end-to-end through ``_build_columns_for_revision_update``.
        """
        response = await client_with_roads.post(
            "/nodes/source/",
            json={
                "name": "default.test_patch_all_meta",
                "node_type": "source",
                "catalog": "default",
                "schema_": "test",
                "table": "patch_all_meta",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "event_date", "type": "date"},
                ],
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.text

        # Seed every preserved-on-PATCH scalar field plus the partition
        # relationship on event_date.
        await session.execute(
            text(
                """
                UPDATE "column"
                SET description = 'seeded-desc',
                    display_name = 'Seeded Display',
                    unit = '{"kind": "currency", "code": "USD"}'::jsonb
                WHERE node_revision_id IN (
                    SELECT id FROM noderevision WHERE name = 'default.test_patch_all_meta'
                ) AND name = 'event_date'
                """,
            ),
        )
        await session.execute(
            text(
                """
                INSERT INTO partition (type_, granularity, format, column_id)
                SELECT 'TEMPORAL', 'DAY', 'yyyyMMdd', c.id
                FROM "column" c
                JOIN noderevision nr ON c.node_revision_id = nr.id
                WHERE nr.name = 'default.test_patch_all_meta' AND c.name = 'event_date'
                """,
            ),
        )
        await session.commit()
        session.expire_all()

        # PATCH with name+type only — every preserved field must survive.
        patch_response = await client_with_roads.patch(
            "/nodes/default.test_patch_all_meta/",
            json={
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "event_date", "type": "date"},
                ],
            },
        )
        assert patch_response.status_code == 200, patch_response.text

        node_after = (
            await client_with_roads.get("/nodes/default.test_patch_all_meta/")
        ).json()
        col = {c["name"]: c for c in node_after["columns"]}["event_date"]

        assert col["description"] == "seeded-desc", col
        assert col["display_name"] == "Seeded Display", col
        assert col["unit"] == {"kind": "currency", "code": "USD"}, col
        assert col["partition"] is not None, col
        assert col["partition"]["type_"] == "temporal"
        assert col["partition"]["granularity"] == "day"
        assert col["partition"]["format"] == "yyyyMMdd"


@pytest.mark.asyncio
async def test_node_similarity(
    session: AsyncSession,
    client: AsyncClient,
    current_user: User,
):
    """
    Test determining node similarity based on their queries
    """
    source_data = Node(
        name="source_data",
        type=NodeType.SOURCE,
        current_version="1",
        created_by_id=current_user.id,
    )
    source_data_rev = NodeRevision(
        node=source_data,
        version="1",
        name=source_data.name,
        type=source_data.type,
        created_by_id=current_user.id,
    )
    a_transform = Node(
        name="a_transform",
        type=NodeType.TRANSFORM,
        current_version="1",
        created_by_id=current_user.id,
    )
    a_transform_rev = NodeRevision(
        name=a_transform.name,
        node=a_transform,
        version="1",
        query="SELECT 1 as num",
        type=a_transform.type,
        columns=[
            Column(name="num", type=IntegerType()),
        ],
        created_by_id=current_user.id,
    )
    another_transform = Node(
        name="another_transform",
        type=NodeType.TRANSFORM,
        current_version="1",
        created_by_id=current_user.id,
    )
    another_transform_rev = NodeRevision(
        name=another_transform.name,
        node=another_transform,
        version="1",
        query="SELECT 1 as num",
        type=another_transform.type,
        columns=[
            Column(name="num", type=IntegerType()),
        ],
        created_by_id=current_user.id,
    )
    yet_another_transform = Node(
        name="yet_another_transform",
        type=NodeType.TRANSFORM,
        current_version="1",
        created_by_id=current_user.id,
    )
    yet_another_transform_rev = NodeRevision(
        name=yet_another_transform.name,
        node=yet_another_transform,
        version="1",
        query="SELECT 2 as num",
        type=yet_another_transform.type,
        columns=[
            Column(name="num", type=IntegerType()),
        ],
        created_by_id=current_user.id,
    )
    session.add(source_data_rev)
    session.add(a_transform_rev)
    session.add(another_transform_rev)
    session.add(yet_another_transform_rev)
    await session.commit()

    response = await client.get("/nodes/similarity/a_transform/another_transform")
    assert response.status_code == 200
    data = response.json()
    assert data["similarity"] == 1.0

    response = await client.get("/nodes/similarity/a_transform/yet_another_transform")
    assert response.status_code == 200
    data = response.json()
    assert data["similarity"] == 0.75

    response = await client.get(
        "/nodes/similarity/yet_another_transform/another_transform",
    )
    assert response.status_code == 200
    data = response.json()
    assert data["similarity"] == 0.75

    # Check that the proper error is raised when using a source node
    response = await client.get("/nodes/similarity/a_transform/source_data")
    assert response.status_code == 409
    data = response.json()
    assert data == {
        "message": "Cannot determine similarity of source nodes",
        "errors": [],
        "warnings": [],
    }


@pytest.mark.asyncio
async def test_resolving_downstream_status(
    client_with_service_setup: AsyncClient,
) -> None:
    """
    Test creating and updating a source node
    """
    # Create draft transform and metric nodes with missing parents
    transform1 = {
        "name": "default.comments_by_migrated_users",
        "description": "Comments by users who have already migrated",
        "query": "SELECT id, user_id FROM default.comments WHERE text LIKE '%migrated%'",
        "mode": "draft",
    }

    transform2 = {
        "name": "default.comments_by_users_pending_a_migration",
        "description": "Comments by users who have a migration pending",
        "query": "SELECT id, user_id FROM default.comments WHERE text LIKE '%migration pending%'",
        "mode": "draft",
    }

    transform3 = {
        "name": "default.comments_by_users_partially_migrated",
        "description": "Comments by users are partially migrated",
        "query": (
            "SELECT p.id, p.user_id FROM default.comments_by_users_pending_a_migration p "
            "INNER JOIN default.comments_by_migrated_users m ON p.user_id = m.user_id"
        ),
        "mode": "draft",
    }

    transform4 = {
        "name": "default.comments_by_banned_users",
        "description": "Comments by users are partially migrated",
        "query": (
            "SELECT id, user_id FROM default.comments AS comment "
            "INNER JOIN default.banned_users AS banned_users "
            "ON comments.user_id = banned_users.banned_user_id"
        ),
        "mode": "draft",
    }

    transform5 = {
        "name": "default.comments_by_users_partially_migrated_sample",
        "description": "Sample of comments by users are partially migrated",
        "query": "SELECT id, user_id, foo FROM default.comments_by_users_partially_migrated",
        "mode": "draft",
    }

    metric1 = {
        "name": "default.number_of_migrated_users",
        "description": "Number of migrated users",
        "query": "SELECT COUNT(DISTINCT user_id) FROM default.comments_by_migrated_users",
        "mode": "draft",
    }

    metric2 = {
        "name": "default.number_of_users_with_pending_migration",
        "description": "Number of users with a migration pending",
        "query": (
            "SELECT COUNT(DISTINCT user_id) FROM "
            "default.comments_by_users_pending_a_migration"
        ),
        "mode": "draft",
    }

    metric3 = {
        "name": "default.number_of_users_partially_migrated",
        "description": "Number of users partially migrated",
        "query": "SELECT COUNT(DISTINCT user_id) FROM default.comments_by_users_partially_migrated",
        "mode": "draft",
    }

    for node, node_type in [
        (transform1, NodeType.TRANSFORM),
        (transform2, NodeType.TRANSFORM),
        (transform3, NodeType.TRANSFORM),
        (transform4, NodeType.TRANSFORM),
        (transform5, NodeType.TRANSFORM),
        (metric1, NodeType.METRIC),
        (metric2, NodeType.METRIC),
        (metric3, NodeType.METRIC),
    ]:
        response = await client_with_service_setup.post(
            f"/nodes/{node_type.value}/",
            json=node,
        )
        assert response.status_code == 201
        data = response.json()
        assert data["name"] == node["name"]
        assert data["mode"] == node["mode"]
        assert data["status"] == "invalid"

    # Add the missing parent
    missing_parent_node = {
        "name": "default.comments",
        "description": "A fact table with comments",
        "columns": [
            {"name": "id", "type": "int"},
            {"name": "user_id", "type": "int"},
            {"name": "timestamp", "type": "timestamp"},
            {"name": "text", "type": "string"},
        ],
        "mode": "published",
        "catalog": "public",
        "schema_": "basic",
        "table": "comments",
    }

    response = await client_with_service_setup.post(
        "/nodes/source/",
        json=missing_parent_node,
    )
    assert response.status_code == 200
    data = response.json()
    assert data["name"] == missing_parent_node["name"]
    assert data["mode"] == missing_parent_node["mode"]
    assert data["status"] == "valid"

    # Check that downstream nodes have now been switched to a "valid" status
    for node in [transform1, transform2, transform3, metric1, metric2, metric3]:
        response = await client_with_service_setup.get(f"/nodes/{node['name']}/")
        assert response.status_code == 200
        data = response.json()
        assert data["name"] == node["name"]
        assert data["mode"] == node["mode"]  # make sure the mode hasn't been changed
        assert (
            data["status"] == "valid"
        )  # make sure the node's status has been updated to valid

    # Check that nodes still not valid have an invalid status
    for node in [transform4, transform5]:
        response = await client_with_service_setup.get(f"/nodes/{node['name']}/")
        assert response.status_code == 200
        data = response.json()
        assert data["name"] == node["name"]
        assert data["mode"] == node["mode"]  # make sure the mode hasn't been changed
        assert data["status"] == "invalid"


def test_decompose_expression():
    """
    Verify metric expression decomposition into measures for cubes
    """
    res = decompose_expression(ast.Number(value=5.5))
    assert res == (ast.Number(value=5.5), [])

    # Decompose `avg(orders)`
    res = decompose_expression(
        ast.Function(ast.Name("avg"), args=[ast.Column(ast.Name("orders"))]),
    )
    assert (
        str(res[0])
        == "sum(orders3845127662_sum) / NULLIF(count(orders3845127662_count), 0)"
    )
    assert [measure.alias_or_name.name for measure in res[1]] == [
        "orders3845127662_sum",
        "orders3845127662_count",
    ]

    # Decompose `avg(orders) + 5.5`
    res = decompose_expression(
        ast.BinaryOp(
            left=ast.Function(ast.Name("avg"), args=[ast.Column(ast.Name("orders"))]),
            right=ast.Number(value=5.5),
            op=ast.BinaryOpKind.Plus,
        ),
    )
    assert (
        str(res[0])
        == "sum(orders3845127662_sum) / NULLIF(count(orders3845127662_count), 0) + 5.5"
    )
    assert [measure.alias_or_name.name for measure in res[1]] == [
        "orders3845127662_sum",
        "orders3845127662_count",
    ]

    # Decompose `max(avg(orders_a) + avg(orders_b))`
    res = decompose_expression(
        ast.Function(
            ast.Name("max"),
            args=[
                ast.BinaryOp(
                    op=ast.BinaryOpKind.Plus,
                    left=ast.Function(
                        ast.Name("avg"),
                        args=[ast.Column(ast.Name("orders_a"))],
                    ),
                    right=ast.Function(
                        ast.Name("avg"),
                        args=[ast.Column(ast.Name("orders_b"))],
                    ),
                ),
            ],
        ),
    )
    assert (
        str(res[0])
        == "max(sum(orders_a1170126662_sum) / NULLIF(count(orders_a1170126662_count), 0) "
        "+ sum(orders_b3703039740_sum) / NULLIF(count(orders_b3703039740_count), 0))"
    )

    # Decompose `sum(max(orders))`
    res = decompose_expression(
        ast.Function(
            ast.Name("sum"),
            args=[
                ast.Function(
                    ast.Name("max"),
                    args=[ast.Column(ast.Name("orders"))],
                ),
            ],
        ),
    )
    assert str(res[0]) == "sum(max(orders3845127662_max))"
    assert [measure.alias_or_name.name for measure in res[1]] == [
        "orders3845127662_max",
    ]

    # Decompose `(max(orders) + min(validations))/sum(total)`
    res = decompose_expression(
        ast.BinaryOp(
            left=ast.BinaryOp(
                left=ast.Function(
                    ast.Name("max"),
                    args=[ast.Column(ast.Name("orders"))],
                ),
                right=ast.Function(
                    ast.Name("min"),
                    args=[ast.Column(ast.Name("validations"))],
                ),
                op=ast.BinaryOpKind.Plus,
            ),
            right=ast.Function(ast.Name("sum"), args=[ast.Column(ast.Name("total"))]),
            op=ast.BinaryOpKind.Divide,
        ),
    )
    assert (
        str(res[0])
        == "max(orders3845127662_max) + min(validations2970758927_min) / NULLIF(sum(total3257917790_sum), 0)"
    )
    assert [measure.alias_or_name.name for measure in res[1]] == [
        "orders3845127662_max",
        "validations2970758927_min",
        "total3257917790_sum",
    ]

    # Decompose `cast(sum(coalesce(has_ordered, 0.0)) as double)/count(total)`
    res = decompose_expression(
        ast.BinaryOp(
            left=ast.Cast(
                expression=ast.Function(
                    name=ast.Name("sum"),
                    args=[
                        ast.Function(
                            ast.Name("coalesce"),
                            args=[ast.Column(ast.Name("has_ordered")), ast.Number(0.0)],
                        ),
                    ],
                ),
                data_type=types.DoubleType(),
            ),
            right=ast.Function(
                name=ast.Name("sum"),
                args=[ast.Column(ast.Name("total"))],
            ),
            op=ast.BinaryOpKind.Divide,
        ),
    )
    assert (
        str(res[0])
        == "sum(has_ordered2766370626_sum) / NULLIF(sum(total3257917790_sum), 0)"
    )
    assert [measure.alias_or_name.name for measure in res[1]] == [
        "has_ordered2766370626_sum",
        "total3257917790_sum",
    ]


@pytest.mark.asyncio
async def test_list_dimension_attributes(client_with_roads: AsyncClient) -> None:
    """
    Test that listing dimension attributes for any node works.
    """
    response = await client_with_roads.get(
        "/nodes/default.regional_level_agg/dimensions/",
    )
    assert response.status_code in (200, 201)
    assert sorted(response.json(), key=lambda x: (x["name"], str(x["path"]))) == sorted(
        [
            {
                "filter_only": False,
                "name": "default.regional_level_agg.order_day",
                "node_display_name": "Regional Level Agg",
                "column_display_name": "Order Day",
                "node_name": "default.regional_level_agg",
                "path": [],
                "type": "int",
                "properties": ["primary_key"],
            },
            {
                "filter_only": False,
                "name": "default.regional_level_agg.order_month",
                "node_display_name": "Regional Level Agg",
                "column_display_name": "Order Month",
                "node_name": "default.regional_level_agg",
                "path": [],
                "type": "int",
                "properties": ["primary_key"],
            },
            {
                "filter_only": False,
                "name": "default.regional_level_agg.order_year",
                "node_display_name": "Regional Level Agg",
                "column_display_name": "Order Year",
                "node_name": "default.regional_level_agg",
                "path": [],
                "type": "int",
                "properties": ["primary_key"],
            },
            {
                "filter_only": False,
                "name": "default.regional_level_agg.state_name",
                "node_display_name": "Regional Level Agg",
                "column_display_name": "State Name",
                "node_name": "default.regional_level_agg",
                "path": [],
                "type": "string",
                "properties": ["primary_key"],
            },
            {
                "filter_only": False,
                "name": "default.regional_level_agg.us_region_id",
                "node_display_name": "Regional Level Agg",
                "column_display_name": "Us Region Id",
                "node_name": "default.regional_level_agg",
                "path": [],
                "type": "int",
                "properties": ["primary_key"],
            },
            {
                "filter_only": True,
                "name": "default.repair_order.repair_order_id",
                "node_display_name": "Repair Order",
                "column_display_name": "Repair Order Id",
                "node_name": "default.repair_order",
                "path": ["default.repair_orders"],
                "type": "int",
                "properties": ["primary_key"],
            },
            {
                "filter_only": True,
                "name": "default.dispatcher.dispatcher_id",
                "node_display_name": "Dispatcher",
                "column_display_name": "Dispatcher Id",
                "node_name": "default.dispatcher",
                "path": ["default.repair_orders"],
                "type": "int",
                "properties": ["primary_key"],
            },
            {
                "filter_only": True,
                "name": "default.repair_order.repair_order_id",
                "node_display_name": "Repair Order",
                "column_display_name": "Repair Order Id",
                "node_name": "default.repair_order",
                "path": ["default.repair_order_details"],
                "type": "int",
                "properties": ["primary_key"],
            },
            {
                "filter_only": True,
                "name": "default.contractor.contractor_id",
                "node_display_name": "Contractor",
                "column_display_name": "Contractor Id",
                "node_name": "default.contractor",
                "path": ["default.repair_type"],
                "type": "int",
                "properties": ["primary_key"],
            },
            {
                "filter_only": True,
                "name": "default.us_state.state_short",
                "node_display_name": "Us State",
                "column_display_name": "State Short",
                "node_name": "default.us_state",
                "path": [
                    "default.contractors",
                ],
                "type": "string",
                "properties": ["primary_key"],
            },
        ],
        key=lambda x: (x["name"], str(x["path"])),  # type: ignore
    )


@pytest.mark.asyncio
async def test_cycle_detection_dimensions_graph(client_with_roads: AsyncClient) -> None:
    """
    Test that getting the dimensions graph detects cycles and does not continue with
    infinite recursion.
    """
    response = await client_with_roads.post(
        "/nodes/transform",
        json={
            "description": "Events",
            "query": """
            SELECT
                1 AS event_id,
                2 AS user_id
            """,
            "mode": "published",
            "name": "default.events",
            "primary_key": ["event_id"],
        },
    )
    response = await client_with_roads.post(
        "/nodes/dimension",
        json={
            "description": "User dimension",
            "query": """
            SELECT
                1 AS user_id,
                2 AS birth_country
            """,
            "mode": "published",
            "name": "default.user",
            "primary_key": ["user_id"],
        },
    )
    assert response.status_code == 201
    response = await client_with_roads.post(
        "/nodes/dimension",
        json={
            "description": "Country dimension",
            "query": """
            SELECT
                1 AS country_id,
                2 AS user_id
            """,
            "mode": "published",
            "name": "default.country",
            "primary_key": ["country_id"],
        },
    )
    assert response.status_code == 201

    # Create dimension links that are in a cycle
    response = await client_with_roads.post(
        "/nodes/default.user/link",
        json={
            "dimension_node": "default.country",
            "join_type": "left",
            "join_on": ("default.user.birth_country = default.country.country_id"),
        },
    )
    assert response.status_code == 201
    response = await client_with_roads.post(
        "/nodes/default.country/link",
        json={
            "dimension_node": "default.user",
            "join_type": "left",
            "join_on": ("default.user.user_id = default.country.user_id"),
        },
    )
    assert response.status_code == 201
    response = await client_with_roads.post(
        "/nodes/default.events/link",
        json={
            "dimension_node": "default.user",
            "join_type": "left",
            "join_on": ("default.events.user_id = default.user.user_id"),
        },
    )
    assert response.status_code == 201

    # Requesting dimensions for any of the above nodes should have a finite end
    response = await client_with_roads.get("/nodes/default.user/dimensions")
    assert {
        " -> ".join(dim["path"] + [""]) + dim["name"] for dim in response.json()
    } == {
        "default.user -> default.country -> default.user -> default.user.birth_country",
        "default.user -> default.country -> default.user -> default.user.user_id",
        "default.user -> default.country -> default.user -> default.country -> default.country.user_id",
        "default.user.user_id",
        "default.user -> default.country -> default.user -> default.country -> default.country.country_id",
        "default.user -> default.country -> default.country.user_id",
        "default.user -> default.country -> default.country.country_id",
        "default.user.birth_country",
    }

    response = await client_with_roads.get("/nodes/default.events/dimensions")
    assert {
        " -> ".join(dim["path"] + [""]) + dim["name"] for dim in response.json()
    } == {
        "default.events -> default.user -> default.country -> default.country.user_id",
        "default.events.event_id",
        "default.events -> default.user -> default.country -> default.user -> default.user.birth_country",
        "default.events -> default.user -> default.user.birth_country",
        "default.events -> default.user -> default.user.user_id",
        "default.events -> default.user -> default.country -> default.country.country_id",
        "default.events -> default.user -> default.country -> default.user -> default.user.user_id",
    }


@pytest.mark.asyncio
async def test_set_column_partition(client_with_roads: AsyncClient):
    """
    Test setting temporal and categorical partitions on node
    """
    # Set hire_date to temporal
    response = await client_with_roads.post(
        "/nodes/default.hard_hat/columns/hire_date/partition",
        json={
            "type_": "temporal",
            "granularity": "hour",
            "format": "yyyyMMddHH",
        },
    )
    assert response.json() == {
        "attributes": [],
        "description": None,
        "dimension": None,
        "dimension_column": None,
        "display_name": "Hire Date",
        "name": "hire_date",
        "partition": {
            "expression": None,
            "format": "yyyyMMddHH",
            "type_": "temporal",
            "granularity": "hour",
        },
        "type": "timestamp",
        "unit": None,
    }

    # Set state to categorical
    response = await client_with_roads.post(
        "/nodes/default.hard_hat/columns/state/partition",
        json={
            "type_": "categorical",
        },
    )
    assert response.json() == {
        "attributes": [],
        "description": None,
        "dimension": None,
        "dimension_column": None,
        "display_name": "State",
        "name": "state",
        "partition": {
            "expression": None,
            "type_": "categorical",
            "format": None,
            "granularity": None,
        },
        "type": "string",
        "unit": None,
    }

    # Attempt to set country to temporal (missing granularity)
    response = await client_with_roads.post(
        "/nodes/default.hard_hat/columns/country/partition",
        json={
            "type_": "temporal",
        },
    )
    assert (
        response.json()["message"]
        == "The granularity must be provided for temporal partitions. One of: "
        "['SECOND', 'MINUTE', 'HOUR', 'DAY', 'WEEK', 'MONTH', 'QUARTER', "
        "'YEAR']"
    )

    # Attempt to set country to temporal (missing format)
    response = await client_with_roads.post(
        "/nodes/default.hard_hat/columns/country/partition",
        json={
            "type_": "temporal",
            "granularity": "day",
        },
    )
    assert (
        response.json()["message"]
        == "The temporal partition column's datetime format must be provided."
    )

    # Set country to temporal
    await client_with_roads.post(
        "/nodes/default.hard_hat/columns/country/partition",
        json={
            "type_": "temporal",
            "granularity": "day",
            "format": "yyyyMMdd",
        },
    )

    # Update country to categorical
    response = await client_with_roads.post(
        "/nodes/default.hard_hat/columns/country/partition",
        json={
            "type_": "categorical",
            "expression": "",
        },
    )
    assert response.json() == {
        "attributes": [],
        "description": None,
        "dimension": None,
        "dimension_column": None,
        "display_name": "Country",
        "name": "country",
        "partition": {
            "expression": None,
            "type_": "categorical",
            "format": None,
            "granularity": None,
        },
        "type": "string",
        "unit": None,
    }


@pytest.mark.asyncio
async def test_remove_column_partition(client_with_roads: AsyncClient):
    """
    Test removing partition configuration from a node column.
    """
    # Set a temporal partition on hire_date
    response = await client_with_roads.post(
        "/nodes/default.hard_hat/columns/hire_date/partition",
        json={
            "type_": "temporal",
            "granularity": "day",
            "format": "yyyyMMdd",
        },
    )
    assert response.status_code == 201
    assert response.json()["partition"] == {
        "expression": None,
        "format": "yyyyMMdd",
        "type_": "temporal",
        "granularity": "day",
    }

    # Remove the partition
    response = await client_with_roads.delete(
        "/nodes/default.hard_hat/columns/hire_date/partition",
    )
    assert response.status_code == 200
    body = response.json()
    assert body["name"] == "hire_date"
    assert body["partition"] is None

    # Removing again is a no-op (idempotent)
    response = await client_with_roads.delete(
        "/nodes/default.hard_hat/columns/hire_date/partition",
    )
    assert response.status_code == 200
    assert response.json()["partition"] is None

    # Removing partition from a column that never had one is also a no-op
    response = await client_with_roads.delete(
        "/nodes/default.hard_hat/columns/state/partition",
    )
    assert response.status_code == 200
    assert response.json()["partition"] is None

    # Delete event is recorded in history
    response = await client_with_roads.get(
        "/history/?node=default.hard_hat",
    )
    assert response.status_code == 200
    partition_deletes = [
        event
        for event in response.json()
        if event["entity_type"] == "partition" and event["activity_type"] == "delete"
    ]
    assert len(partition_deletes) >= 1
    assert partition_deletes[0]["details"] == {"column": "hire_date"}


@pytest.mark.asyncio
async def test_delete_recreate_for_all_nodes(client_with_roads: AsyncClient):
    """
    Test deleting and recreating for all node types
    """
    # Delete a source node
    await client_with_roads.delete("/nodes/default.dispatchers")
    # Recreating it should succeed
    response = await client_with_roads.post(
        "/nodes/source",
        json={
            "columns": [
                {"name": "dispatcher_id", "type": "int"},
                {"name": "company_name", "type": "string"},
                {"name": "phone", "type": "string"},
            ],
            "description": "Information on dispatchers",
            "mode": "published",
            "name": "default.dispatchers",
            "catalog": "default",
            "schema_": "roads",
            "table": "dispatchers",
        },
    )
    assert response.json()["version"] == "v2.0"
    response = await client_with_roads.get("/history?node=default.dispatchers")
    assert [activity["activity_type"] for activity in response.json()] == [
        "restore",
        "update",
        "delete",
        "create",
    ]
    await client_with_roads.patch(
        "/nodes/default.dispatcher",
        json={"primary_key": ["dispatcher_id"]},
    )

    # Delete a dimension node
    await client_with_roads.delete("/nodes/default.us_state")
    # Trying to create a transform node with the same name will fail
    response = await client_with_roads.post(
        "/nodes/transform",
        json={
            "description": "US state transform",
            "query": """SELECT
  state_id,
  state_name,
  state_abbr AS state_short
FROM default.us_states s
LEFT JOIN default.us_region r
ON s.state_region = r.us_region_id""",
            "mode": "published",
            "name": "default.us_state",
            "primary_key": ["state_id"],
        },
    )
    assert response.json()["message"] == (
        "A node with name `default.us_state` of a `dimension` type existed "
        "before. If you want to re-create it with a different type, you "
        "need to remove all traces of the previous node with a hard delete call: "
        "DELETE /nodes/{node_name}/hard"
    )
    # Trying to create a dimension node with the same name but an updated query will succeed
    response = await client_with_roads.post(
        "/nodes/dimension",
        json={
            "description": "US state",
            "query": """SELECT
  state_id,
  state_name,
  state_abbr AS state_short
FROM default.us_states s
LEFT JOIN default.us_region r
ON s.state_region = r.us_region_id""",
            "mode": "published",
            "name": "default.us_state",
            "primary_key": ["state_id"],
        },
    )
    node_data = response.json()
    assert node_data["version"] == "v2.0"
    assert node_data["owners"] == [{"username": "dj"}]
    response = await client_with_roads.get("/history?node=default.us_state")
    assert [activity["activity_type"] for activity in response.json()] == [
        "restore",
        "update",
        "delete",
        "create",
    ]

    create_cube_payload = {
        "metrics": [
            "default.num_repair_orders",
            "default.avg_repair_price",
            "default.total_repair_cost",
        ],
        "dimensions": [
            "default.hard_hat.country",
            "default.dispatcher.company_name",
            "default.municipality_dim.local_region",
        ],
        "filters": ["default.hard_hat.state='AZ'"],
        "description": "Cube of various metrics related to repairs",
        "mode": "published",
        "name": "default.repairs_cube",
    }
    await client_with_roads.post(
        "/nodes/cube/",
        json=create_cube_payload,
    )
    await client_with_roads.delete("/nodes/default.repairs_cube")
    await client_with_roads.post(
        "/nodes/cube/",
        json=create_cube_payload,
    )
    response = await client_with_roads.get("/history?node=default.repairs_cube")
    assert [activity["activity_type"] for activity in response.json()] == [
        "restore",
        "delete",
        "create",
    ]


class TestCopyNode:
    """Tests for the copy node API endpoint"""

    @pytest.fixture
    def repairs_cube_payload(self):
        """Repairs cube creation payload"""
        return {
            "metrics": [
                "default.num_repair_orders",
                "default.avg_repair_price",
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
            "name": "default.repairs_cube",
        }

    @pytest.fixture
    def metric_with_required_dim_payload(self):
        """Metric with required dimension"""
        return {
            "description": "Average length of employment per manager",
            "query": "SELECT avg(NOW() - hire_date) FROM default.hard_hats",
            "mode": "published",
            "name": "default.avg_length_of_employment_per_manager",
            "required_dimensions": ["manager"],
        }

    @pytest.mark.asyncio
    async def test_copy_node_failures(self, client_with_roads: AsyncClient):
        """
        Test reaching various failure states when copying nodes
        """
        response = await client_with_roads.post(
            "/nodes/default.repair_order/copy?new_name=default.contractor",
        )
        assert (
            response.json()["message"]
            == "A node with name default.contractor already exists."
        )

        response = await client_with_roads.post(
            "/nodes/default.repair_order/copy?new_name=default.blah.repair_order",
        )
        assert (
            response.json()["message"]
            == "node namespace `default.blah` does not exist."
        )

        # Test copying over deactivated node
        await client_with_roads.delete("/nodes/default.contractor")
        await client_with_roads.post(
            "/nodes/default.repair_order/copy?new_name=default.contractor",
        )
        copied = (await client_with_roads.get("/nodes/default.contractor")).json()
        original = (await client_with_roads.get("/nodes/default.repair_order")).json()
        for field in [
            "name",
            "node_id",
            "node_revision_id",
            "updated_at",
            "version",
            "current_version",
        ]:
            copied[field] = mock.ANY
        copied_dimension_links = sorted(
            copied["dimension_links"],
            key=lambda li: li["dimension"]["name"],
        )
        copied["dimension_links"] = mock.ANY
        assert copied == original
        assert copied_dimension_links == [
            {
                "dimension": {"name": "default.dispatcher"},
                "foreign_keys": {
                    "default.contractor.dispatcher_id": (
                        "default.dispatcher.dispatcher_id"
                    ),
                },
                "join_cardinality": "many_to_one",
                "join_sql": "default.contractor.dispatcher_id = "
                "default.dispatcher.dispatcher_id",
                "join_type": "inner",
                "role": None,
                "default_value": None,
                "default_values": None,
                "spark_hints": None,
            },
            {
                "dimension": {"name": "default.hard_hat"},
                "foreign_keys": {
                    "default.contractor.hard_hat_id": ("default.hard_hat.hard_hat_id"),
                },
                "join_cardinality": "many_to_one",
                "join_sql": "default.contractor.hard_hat_id = default.hard_hat.hard_hat_id",
                "join_type": "inner",
                "role": None,
                "default_value": None,
                "default_values": None,
                "spark_hints": None,
            },
            {
                "dimension": {"name": "default.hard_hat_to_delete"},
                "foreign_keys": {
                    "default.contractor.hard_hat_id": (
                        "default.hard_hat_to_delete.hard_hat_id"
                    ),
                },
                "join_cardinality": "many_to_one",
                "join_sql": "default.contractor.hard_hat_id = "
                "default.hard_hat_to_delete.hard_hat_id",
                "join_type": "left",
                "role": None,
                "default_value": None,
                "default_values": None,
                "spark_hints": None,
            },
            {
                "dimension": {"name": "default.municipality_dim"},
                "foreign_keys": {
                    "default.contractor.municipality_id": (
                        "default.municipality_dim.municipality_id"
                    ),
                },
                "join_cardinality": "many_to_one",
                "join_sql": "default.contractor.municipality_id = "
                "default.municipality_dim.municipality_id",
                "join_type": "inner",
                "role": None,
                "default_value": None,
                "default_values": None,
                "spark_hints": None,
            },
        ]

    @pytest.mark.asyncio
    async def test_copy_nodes(
        self,
        client_with_roads: AsyncClient,
        repairs_cube_payload,
        metric_with_required_dim_payload,
    ):
        """
        Test copying all nodes in the roads database
        """
        expected_dimension_links = {
            "default.repair_orders": [
                {
                    "dimension": {"name": "default.dispatcher"},
                    "foreign_keys": {
                        "default.repair_orders_copy.dispatcher_id": (
                            "default.dispatcher.dispatcher_id"
                        ),
                    },
                    "join_cardinality": "many_to_one",
                    "join_sql": "default.repair_orders_copy.dispatcher_id = "
                    "default.dispatcher.dispatcher_id",
                    "join_type": "inner",
                    "role": None,
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
                {
                    "dimension": {"name": "default.repair_order"},
                    "foreign_keys": {
                        "default.repair_orders_copy.repair_order_id": (
                            "default.repair_order.repair_order_id"
                        ),
                    },
                    "join_cardinality": "many_to_one",
                    "join_sql": "default.repair_orders_copy.repair_order_id "
                    "= default.repair_order.repair_order_id",
                    "join_type": "inner",
                    "role": None,
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
            ],
            "default.repair_order_details": [
                {
                    "dimension": {"name": "default.repair_order"},
                    "join_type": "inner",
                    "join_sql": "default.repair_order_details_copy.repair_order_id "
                    "= default.repair_order.repair_order_id",
                    "join_cardinality": "many_to_one",
                    "role": None,
                    "foreign_keys": {
                        "default.repair_order_details_copy.repair_order_id": (
                            "default.repair_order.repair_order_id"
                        ),
                    },
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
            ],
            "default.repair_type": [
                {
                    "dimension": {"name": "default.contractor"},
                    "join_type": "inner",
                    "join_sql": "default.repair_type_copy.contractor_id = "
                    "default.contractor.contractor_id",
                    "join_cardinality": "many_to_one",
                    "role": None,
                    "foreign_keys": {
                        "default.repair_type_copy.contractor_id": (
                            "default.contractor.contractor_id"
                        ),
                    },
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
            ],
            "default.repair_orders_fact": [
                {
                    "dimension": {"name": "default.dispatcher"},
                    "join_type": "inner",
                    "join_sql": "default.repair_orders_fact_copy.dispatcher_id = "
                    "default.dispatcher.dispatcher_id",
                    "join_cardinality": "many_to_one",
                    "role": None,
                    "foreign_keys": {
                        "default.repair_orders_fact_copy.dispatcher_id": (
                            "default.dispatcher.dispatcher_id"
                        ),
                    },
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
                {
                    "dimension": {"name": "default.hard_hat"},
                    "join_type": "inner",
                    "join_sql": "default.repair_orders_fact_copy.hard_hat_id = "
                    "default.hard_hat.hard_hat_id",
                    "join_cardinality": "many_to_one",
                    "role": None,
                    "foreign_keys": {
                        "default.repair_orders_fact_copy.hard_hat_id": (
                            "default.hard_hat.hard_hat_id"
                        ),
                    },
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
                {
                    "dimension": {"name": "default.hard_hat_to_delete"},
                    "join_type": "left",
                    "join_sql": "default.repair_orders_fact_copy.hard_hat_id = "
                    "default.hard_hat_to_delete.hard_hat_id",
                    "join_cardinality": "many_to_one",
                    "role": None,
                    "foreign_keys": {
                        "default.repair_orders_fact_copy.hard_hat_id": (
                            "default.hard_hat_to_delete.hard_hat_id"
                        ),
                    },
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
                {
                    "dimension": {"name": "default.municipality_dim"},
                    "join_type": "inner",
                    "join_sql": "default.repair_orders_fact_copy.municipality_id = "
                    "default.municipality_dim.municipality_id",
                    "join_cardinality": "many_to_one",
                    "role": None,
                    "foreign_keys": {
                        "default.repair_orders_fact_copy.municipality_id": (
                            "default.municipality_dim.municipality_id"
                        ),
                    },
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
            ],
            "default.hard_hat": [
                {
                    "dimension": {"name": "default.us_state"},
                    "join_type": "inner",
                    "join_sql": "default.hard_hat_copy.state = default.us_state.state_short",
                    "join_cardinality": "many_to_one",
                    "role": None,
                    "foreign_keys": {
                        "default.hard_hat_copy.state": "default.us_state.state_short",
                    },
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
            ],
            "default.repair_order": [
                {
                    "dimension": {"name": "default.dispatcher"},
                    "join_type": "inner",
                    "join_sql": "default.repair_order_copy.dispatcher_id = "
                    "default.dispatcher.dispatcher_id",
                    "join_cardinality": "many_to_one",
                    "role": None,
                    "foreign_keys": {
                        "default.repair_order_copy.dispatcher_id": (
                            "default.dispatcher.dispatcher_id"
                        ),
                    },
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
                {
                    "dimension": {"name": "default.hard_hat"},
                    "join_type": "inner",
                    "join_sql": "default.repair_order_copy.hard_hat_id = "
                    "default.hard_hat.hard_hat_id",
                    "join_cardinality": "many_to_one",
                    "role": None,
                    "foreign_keys": {
                        "default.repair_order_copy.hard_hat_id": (
                            "default.hard_hat.hard_hat_id"
                        ),
                    },
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
                {
                    "dimension": {"name": "default.hard_hat_to_delete"},
                    "join_type": "left",
                    "join_sql": "default.repair_order_copy.hard_hat_id = "
                    "default.hard_hat_to_delete.hard_hat_id",
                    "join_cardinality": "many_to_one",
                    "role": None,
                    "foreign_keys": {
                        "default.repair_order_copy.hard_hat_id": (
                            "default.hard_hat_to_delete.hard_hat_id"
                        ),
                    },
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
                {
                    "dimension": {"name": "default.municipality_dim"},
                    "join_type": "inner",
                    "join_sql": "default.repair_order_copy.municipality_id = "
                    "default.municipality_dim.municipality_id",
                    "join_cardinality": "many_to_one",
                    "role": None,
                    "foreign_keys": {
                        "default.repair_order_copy.municipality_id": (
                            "default.municipality_dim.municipality_id"
                        ),
                    },
                    "default_value": None,
                    "default_values": None,
                    "spark_hints": None,
                },
            ],
        }
        await client_with_roads.post("/nodes/cube", json=repairs_cube_payload)
        await client_with_roads.post(
            "/nodes/metric",
            json=metric_with_required_dim_payload,
        )

        # Copy all nodes to a node name with _copy appended
        nodes = (await client_with_roads.get("/nodes")).json()
        for node in sorted(nodes):
            await client_with_roads.post(f"/nodes/{node}/copy?new_name={node}_copy")

        # Check that each node was successfully copied by comparing against the original
        for node in nodes:
            original = (await client_with_roads.get(f"/nodes/{node}")).json()
            copied = (await client_with_roads.get(f"/nodes/{node}_copy")).json()
            for field in [
                "name",
                "node_id",
                "node_revision_id",
                "updated_at",
                "created_by",
            ]:
                copied[field] = mock.ANY
            original["created_by"] = mock.ANY
            copied_dimension_links = sorted(
                copied["dimension_links"],
                key=lambda link: link["dimension"]["name"],
            )
            assert sorted(original["parents"], key=lambda node: node["name"]) == sorted(
                copied["parents"],
                key=lambda node: node["name"],
            )
            copied["dimension_links"] = mock.ANY
            copied["parents"] = mock.ANY
            copied["current_version"] = mock.ANY
            copied["version"] = mock.ANY
            original["dimension_links"] = sorted(
                original["dimension_links"],
                key=lambda link: link["dimension"]["name"],
            )
            assert original == copied

            # Compare the dimension links, which should have updated join clauses
            expected_link = expected_dimension_links.get(node)
            if expected_link:
                assert expected_link == copied_dimension_links

            # Metrics contain additional metadata, so compare the /metrics endpoint as well
            if original["type"] == "metric":
                metric_orig = (await client_with_roads.get(f"/metrics/{node}")).json()
                metric_copied = (
                    await client_with_roads.get(f"/metrics/{node}_copy")
                ).json()
                for field in ["id", "name", "updated_at"]:
                    metric_copied[field] = mock.ANY
                assert metric_orig == metric_copied

            # Cubes contain additional metadata, so compare the /metrics endpoint as well
            if original["type"] == "cube":
                cube_orig = (await client_with_roads.get(f"/cubes/{node}")).json()
                cube_copied = (
                    await client_with_roads.get(f"/cubes/{node}_copy")
                ).json()
                for field in ["name", "node_id", "node_revision_id", "updated_at"]:
                    cube_copied[field] = mock.ANY
                assert cube_orig == cube_copied

            # Check that the dimensions DAG for the node has been copied
            # original_dimensions = [
            #     dim["name"]
            #     for dim in (
            #         await client_with_roads.get(f"/nodes/{node}/dimensions")
            #     ).json()
            # ]
            # copied_dimensions = [
            #     dim["name"].replace(f"{node}_copy", node)
            #     for dim in (
            #         await client_with_roads.get(
            #             f"/nodes/{node}_copy/dimensions",
            #         )
            #     ).json()
            # ]
            # for copied in copied_dimensions:
            #     assert copied in original_dimensions


@pytest.mark.asyncio
async def test_get_dimension_dag(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Test ``GET /nodes/{name}/dimension-dag/``.
    """
    response = await module__client_with_roads.get(
        "/nodes/default.us_state/dimension-dag/",
    )
    assert response.status_code == 200
    assert response.json() == {
        "inbound": [
            {
                "name": "default.contractors",
                "display_name": "default.roads.contractors",
                "type": "source",
            },
            {
                "name": "default.hard_hat",
                "display_name": "Hard Hat",
                "type": "dimension",
            },
            {
                "name": "default.repair_order",
                "display_name": "Repair Order",
                "type": "dimension",
            },
            {
                "name": "default.repair_order_details",
                "display_name": "default.roads.repair_order_details",
                "type": "source",
            },
            {
                "name": "default.repair_orders",
                "display_name": "default.roads.repair_orders",
                "type": "source",
            },
            {
                "name": "default.repair_orders_fact",
                "display_name": "Repair Orders Fact",
                "type": "transform",
            },
        ],
        "inbound_edges": [
            {"source": "default.contractors", "target": "default.us_state"},
            {"source": "default.hard_hat", "target": "default.us_state"},
            {"source": "default.repair_order", "target": "default.hard_hat"},
            {
                "source": "default.repair_order_details",
                "target": "default.repair_order",
            },
            {"source": "default.repair_orders", "target": "default.repair_order"},
            {"source": "default.repair_orders_fact", "target": "default.hard_hat"},
        ],
        "outbound": [],
        "outbound_edges": [],
    }

    response = await module__client_with_roads.get(
        "/nodes/default.hard_hat/dimension-dag/",
    )
    assert response.status_code == 200
    assert response.json() == {
        "inbound": [
            {
                "name": "default.repair_order",
                "display_name": "Repair Order",
                "type": "dimension",
            },
            {
                "name": "default.repair_order_details",
                "display_name": "default.roads.repair_order_details",
                "type": "source",
            },
            {
                "name": "default.repair_orders",
                "display_name": "default.roads.repair_orders",
                "type": "source",
            },
            {
                "name": "default.repair_orders_fact",
                "display_name": "Repair Orders Fact",
                "type": "transform",
            },
        ],
        "inbound_edges": [
            {"source": "default.repair_order", "target": "default.hard_hat"},
            {
                "source": "default.repair_order_details",
                "target": "default.repair_order",
            },
            {"source": "default.repair_orders", "target": "default.repair_order"},
            {
                "source": "default.repair_orders_fact",
                "target": "default.hard_hat",
            },
        ],
        "outbound": [
            {
                "name": "default.us_state",
                "display_name": "Us State",
                "type": "dimension",
            },
        ],
        "outbound_edges": [
            {"source": "default.hard_hat", "target": "default.us_state"},
        ],
    }


@pytest.mark.asyncio
async def test_get_dimension_dag_no_links(
    module__client_with_roads: AsyncClient,
) -> None:
    """A dimension with no dimension_links in either direction returns empty lists."""
    response = await module__client_with_roads.get(
        "/nodes/default.payment_type/dimension-dag/",
    )
    assert response.status_code == 200
    assert response.json() == {
        "inbound": [],
        "inbound_edges": [],
        "outbound": [],
        "outbound_edges": [],
    }


@pytest.mark.asyncio
async def test_get_dimension_dag_depth_limit(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    With depth=1, both BFS loops exhaust all range() iterations with a non-empty
    frontier — exiting normally rather than via break. Covers the for-loop
    normal-exit path in get_dimension_inbound_bfs (1648->1687) and
    get_dimension_outbound_bfs (1727->1763).
    """
    response = await module__client_with_roads.get(
        "/nodes/default.hard_hat/dimension-dag/?depth=1",
    )
    assert response.status_code == 200
    data = response.json()

    # First-level inbound nodes are present
    inbound_names = {n["name"] for n in data["inbound"]}
    assert "default.repair_orders_fact" in inbound_names
    assert "default.repair_order" in inbound_names
    # Second-level nodes are cut off (frontier was non-empty when range(1) ran out)
    assert "default.repair_orders" not in inbound_names
    assert "default.repair_order_details" not in inbound_names

    # Outbound still finds us_state (one hop)
    outbound_names = {n["name"] for n in data["outbound"]}
    assert "default.us_state" in outbound_names


@pytest.mark.asyncio
async def test_get_dimension_dag_diamond_inbound(
    client_with_roads: AsyncClient,
) -> None:
    """
    Diamond pattern: source_node links to dim_left and dim_right; both dim_left and
    dim_right link to dim_top. In the second BFS batch, source_node appears in the
    result rows twice (once per frontier dim). The second occurrence hits
    row.id in visited → continue (line 1671).
    """
    # Create dim_top
    response = await client_with_roads.post(
        "/nodes/dimension/",
        json={
            "name": "default.dag_test_dim_top",
            "query": "SELECT hard_hat_id FROM default.hard_hats",
            "primary_key": ["hard_hat_id"],
            "mode": "published",
        },
    )
    assert response.status_code == 201

    # Create dim_left → links to dim_top
    response = await client_with_roads.post(
        "/nodes/dimension/",
        json={
            "name": "default.dag_test_dim_left",
            "query": "SELECT hard_hat_id FROM default.hard_hats",
            "primary_key": ["hard_hat_id"],
            "mode": "published",
        },
    )
    assert response.status_code == 201
    await client_with_roads.post(
        "/nodes/default.dag_test_dim_left/link",
        json={
            "dimension_node": "default.dag_test_dim_top",
            "join_on": "default.dag_test_dim_left.hard_hat_id = default.dag_test_dim_top.hard_hat_id",
        },
    )

    # Create dim_right → links to dim_top
    response = await client_with_roads.post(
        "/nodes/dimension/",
        json={
            "name": "default.dag_test_dim_right",
            "query": "SELECT hard_hat_id FROM default.hard_hats",
            "primary_key": ["hard_hat_id"],
            "mode": "published",
        },
    )
    assert response.status_code == 201
    await client_with_roads.post(
        "/nodes/default.dag_test_dim_right/link",
        json={
            "dimension_node": "default.dag_test_dim_top",
            "join_on": "default.dag_test_dim_right.hard_hat_id = default.dag_test_dim_top.hard_hat_id",
        },
    )

    # Create source_node → links to both dim_left and dim_right
    response = await client_with_roads.post(
        "/nodes/transform/",
        json={
            "name": "default.dag_test_source_both",
            "query": "SELECT hard_hat_id FROM default.hard_hats",
            "mode": "published",
        },
    )
    assert response.status_code == 201
    await client_with_roads.post(
        "/nodes/default.dag_test_source_both/link",
        json={
            "dimension_node": "default.dag_test_dim_left",
            "join_on": "default.dag_test_source_both.hard_hat_id = default.dag_test_dim_left.hard_hat_id",
        },
    )
    await client_with_roads.post(
        "/nodes/default.dag_test_source_both/link",
        json={
            "dimension_node": "default.dag_test_dim_right",
            "join_on": "default.dag_test_source_both.hard_hat_id = default.dag_test_dim_right.hard_hat_id",
        },
    )

    # Inbound BFS on dim_top: batch 2 frontier=[dim_left_id, dim_right_id],
    # source_both appears twice → second hit is already-visited (1671)
    response = await client_with_roads.get(
        "/nodes/default.dag_test_dim_top/dimension-dag/",
    )
    assert response.status_code == 200
    data = response.json()
    inbound_names = [n["name"] for n in data["inbound"]]
    # source_both deduplicated to one entry
    assert inbound_names.count("default.dag_test_source_both") == 1
    assert "default.dag_test_dim_left" in inbound_names
    assert "default.dag_test_dim_right" in inbound_names


@pytest.mark.asyncio
async def test_list_dimension_attributes_depth_limit(
    client_with_roads: AsyncClient,
) -> None:
    """
    ``GET /nodes/{name}/dimensions/?depth=`` should bound how many dimension-link
    hops are traversed. Build a 3-level chain of dimension nodes
    (source -> dim_1 -> dim_2 -> dim_3) and confirm a small ``depth`` excludes the
    attributes of the deeper dimension nodes while a larger ``depth`` includes them.
    """
    for name in ("dim_1", "dim_2", "dim_3"):
        response = await client_with_roads.post(
            "/nodes/dimension/",
            json={
                "name": f"default.depth_limit_{name}",
                "query": "SELECT hard_hat_id FROM default.hard_hats",
                "primary_key": ["hard_hat_id"],
                "mode": "published",
            },
        )
        assert response.status_code == 201

    response = await client_with_roads.post(
        "/nodes/transform/",
        json={
            "name": "default.depth_limit_source",
            "query": "SELECT hard_hat_id FROM default.hard_hats",
            "mode": "published",
        },
    )
    assert response.status_code == 201

    links = [
        ("default.depth_limit_source", "default.depth_limit_dim_1"),
        ("default.depth_limit_dim_1", "default.depth_limit_dim_2"),
        ("default.depth_limit_dim_2", "default.depth_limit_dim_3"),
    ]
    for from_node, to_node in links:
        response = await client_with_roads.post(
            f"/nodes/{from_node}/link",
            json={
                "dimension_node": to_node,
                "join_on": f"{from_node}.hard_hat_id = {to_node}.hard_hat_id",
            },
        )
        assert response.status_code in (200, 201)

    response = await client_with_roads.get(
        "/nodes/default.depth_limit_source/dimensions/?depth=1",
    )
    assert response.status_code == 200
    depth_1_node_names = {d["node_name"] for d in response.json()}
    assert "default.depth_limit_dim_1" in depth_1_node_names
    assert "default.depth_limit_dim_2" not in depth_1_node_names
    assert "default.depth_limit_dim_3" not in depth_1_node_names

    response = await client_with_roads.get(
        "/nodes/default.depth_limit_source/dimensions/?depth=2",
    )
    assert response.status_code == 200
    depth_2_node_names = {d["node_name"] for d in response.json()}
    assert "default.depth_limit_dim_1" in depth_2_node_names
    assert "default.depth_limit_dim_2" in depth_2_node_names
    assert "default.depth_limit_dim_3" not in depth_2_node_names

    response = await client_with_roads.get(
        "/nodes/default.depth_limit_source/dimensions/?depth=30",
    )
    assert response.status_code == 200
    depth_full_node_names = {d["node_name"] for d in response.json()}
    assert "default.depth_limit_dim_1" in depth_full_node_names
    assert "default.depth_limit_dim_2" in depth_full_node_names
    assert "default.depth_limit_dim_3" in depth_full_node_names


@pytest.mark.asyncio
async def test_get_dimension_dag_duplicate_role_links(
    client_with_roads: AsyncClient,
) -> None:
    """
    When a node has two DimensionLink entries pointing to the same dimension
    (distinguished by role), the inbound BFS SQL returns two rows with the same
    (source_id, dimension_id). The second row hits the duplicate edge guard
    (1661->1670) then the already-visited guard (1671). The outbound BFS does
    the same for the source node (1739->1748, 1749).
    """
    # Add a second link from repair_orders_fact → hard_hat with a different role
    response = await client_with_roads.post(
        "/nodes/default.repair_orders_fact/link",
        json={
            "dimension_node": "default.hard_hat",
            "join_on": (
                "default.repair_orders_fact.hard_hat_id = default.hard_hat.hard_hat_id"
            ),
            "role": "secondary",
        },
    )
    assert response.status_code == 201

    # Inbound BFS on hard_hat: repair_orders_fact appears twice in SQL result
    # (two DimensionLink rows with same dimension_id, different role).
    # First row: edge added, node added to visited.
    # Second row: edge_key already in seen_edges (1661->1670), node already visited (1671).
    response = await client_with_roads.get(
        "/nodes/default.hard_hat/dimension-dag/",
    )
    assert response.status_code == 200
    data = response.json()
    inbound_names = [n["name"] for n in data["inbound"]]
    assert inbound_names.count("default.repair_orders_fact") == 1
    inbound_edges = [(e["source"], e["target"]) for e in data["inbound_edges"]]
    assert inbound_edges.count(("default.repair_orders_fact", "default.hard_hat")) == 1

    # Outbound BFS on repair_orders_fact: hard_hat appears twice in SQL result
    # (two outbound DimensionLink rows for same dimension).
    # First row: edge added, node added to visited.
    # Second row: edge_key already in seen_edges (1739->1748), node already visited (1749).
    response = await client_with_roads.get(
        "/nodes/default.repair_orders_fact/dimension-dag/",
    )
    assert response.status_code == 200
    data = response.json()
    outbound_names = [n["name"] for n in data["outbound"]]
    assert outbound_names.count("default.hard_hat") == 1
    outbound_edges = [(e["source"], e["target"]) for e in data["outbound_edges"]]
    assert outbound_edges.count(("default.repair_orders_fact", "default.hard_hat")) == 1


@pytest.mark.asyncio
async def test_get_dimension_dag_cube(
    client_with_roads: AsyncClient,
) -> None:
    """
    For a cube node, dimension-dag returns:
      inbound  = the cube's metrics + their upstream source/transform nodes
      inbound_edges  = parent→metric and metric→cube edges
      outbound = all dimension nodes reachable via the upstream parents' dimension links
      outbound_edges = the actual source/transform→dimension (and dim→dim chain) edges
    Both metrics here use default.repair_orders_fact as their only parent.
    repair_orders_fact links to municipality_dim, hard_hat, hard_hat_to_delete,
    dispatcher; hard_hat further chains to us_state.
    """
    response = await client_with_roads.post(
        "/nodes/cube/",
        json={
            "metrics": ["default.num_repair_orders", "default.avg_repair_price"],
            "dimensions": [
                "default.hard_hat.country",
                "default.dispatcher.company_name",
            ],
            "description": "Cube for dimension-dag test",
            "mode": "published",
            "name": "default.test_dim_dag_cube",
        },
    )
    assert response.status_code == 201

    response = await client_with_roads.get(
        "/nodes/default.test_dim_dag_cube/dimension-dag/",
    )
    assert response.status_code == 200
    data = response.json()

    inbound_by_name = {n["name"]: n for n in data["inbound"]}
    inbound_edge_pairs = {(e["source"], e["target"]) for e in data["inbound_edges"]}
    outbound_names = {n["name"] for n in data["outbound"]}
    outbound_edge_pairs = {(e["source"], e["target"]) for e in data["outbound_edges"]}

    # Both metrics appear as inbound nodes
    assert inbound_by_name["default.num_repair_orders"]["type"] == "metric"
    assert (
        inbound_by_name["default.num_repair_orders"]["display_name"]
        == "Num Repair Orders"
    )
    assert inbound_by_name["default.avg_repair_price"]["type"] == "metric"
    assert (
        inbound_by_name["default.avg_repair_price"]["display_name"]
        == "Avg Repair Price"
    )

    # Their shared upstream parent also appears as an inbound node
    assert inbound_by_name["default.repair_orders_fact"]["type"] == "transform"
    assert (
        inbound_by_name["default.repair_orders_fact"]["display_name"]
        == "Repair Orders Fact"
    )

    # Inbound edges: repair_orders_fact → each metric, each metric → cube
    assert (
        "default.repair_orders_fact",
        "default.num_repair_orders",
    ) in inbound_edge_pairs
    assert (
        "default.repair_orders_fact",
        "default.avg_repair_price",
    ) in inbound_edge_pairs
    assert (
        "default.num_repair_orders",
        "default.test_dim_dag_cube",
    ) in inbound_edge_pairs
    assert (
        "default.avg_repair_price",
        "default.test_dim_dag_cube",
    ) in inbound_edge_pairs

    # Outbound = all dimensions reachable from repair_orders_fact's dimension links
    assert "default.municipality_dim" in outbound_names
    assert "default.hard_hat" in outbound_names
    assert "default.hard_hat_to_delete" in outbound_names
    assert "default.dispatcher" in outbound_names
    assert "default.us_state" in outbound_names  # chained via hard_hat → us_state

    # Outbound edges: direct links from repair_orders_fact + chained hard_hat → us_state
    assert (
        "default.repair_orders_fact",
        "default.municipality_dim",
    ) in outbound_edge_pairs
    assert ("default.repair_orders_fact", "default.hard_hat") in outbound_edge_pairs
    assert (
        "default.repair_orders_fact",
        "default.hard_hat_to_delete",
    ) in outbound_edge_pairs
    assert ("default.repair_orders_fact", "default.dispatcher") in outbound_edge_pairs
    assert ("default.hard_hat", "default.us_state") in outbound_edge_pairs

    # Clean up
    await client_with_roads.delete("/nodes/default.test_dim_dag_cube/")
