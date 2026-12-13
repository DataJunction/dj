"""
Tests for the metrics API.
"""

from unittest.mock import patch
from uuid import uuid4

import pytest
import pytest_asyncio
from httpx import AsyncClient
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.database.attributetype import AttributeType, ColumnAttribute
from datajunction_server.database.column import Column
from datajunction_server.database.database import Database
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.database.user import OAuthProvider, User
from datajunction_server.models.node_type import NodeType
from datajunction_server.sql.parsing.types import FloatType, IntegerType, StringType

expected_dimensions = [
    {
        "name": "default.dispatcher.company_name",
        "node_name": "default.dispatcher",
        "node_display_name": "Dispatcher",
        "column_display_name": "Company Name",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.dispatcher.dispatcher_id",
        "node_name": "default.dispatcher",
        "node_display_name": "Dispatcher",
        "column_display_name": "Dispatcher Id",
        "filter_only": False,
        "type": "int",
        "path": ["default.repair_orders_fact"],
        "properties": ["primary_key"],
    },
    {
        "name": "default.dispatcher.phone",
        "node_name": "default.dispatcher",
        "node_display_name": "Dispatcher",
        "column_display_name": "Phone",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.address",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "Address",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.birth_date",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "Birth Date",
        "filter_only": False,
        "type": "timestamp",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.city",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "City",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.contractor_id",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "Contractor Id",
        "filter_only": False,
        "type": "int",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.country",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "Country",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.first_name",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "First Name",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.hard_hat_id",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "Hard Hat Id",
        "filter_only": False,
        "type": "int",
        "path": ["default.repair_orders_fact"],
        "properties": ["primary_key"],
    },
    {
        "name": "default.hard_hat.hire_date",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "Hire Date",
        "filter_only": False,
        "type": "timestamp",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.last_name",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "Last Name",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.manager",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "Manager",
        "filter_only": False,
        "type": "int",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.postal_code",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "Postal Code",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.state",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "State",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat.title",
        "node_name": "default.hard_hat",
        "node_display_name": "Hard Hat",
        "column_display_name": "Title",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.address",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "Address",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.birth_date",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "Birth Date",
        "filter_only": False,
        "type": "timestamp",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.city",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "City",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.contractor_id",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "Contractor Id",
        "filter_only": False,
        "type": "int",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.country",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "Country",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.first_name",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "First Name",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.hard_hat_id",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "Hard Hat Id",
        "filter_only": False,
        "type": "int",
        "path": ["default.repair_orders_fact"],
        "properties": ["primary_key"],
    },
    {
        "name": "default.hard_hat_to_delete.hire_date",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "Hire Date",
        "filter_only": False,
        "type": "timestamp",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.last_name",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "Last Name",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.manager",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "Manager",
        "filter_only": False,
        "type": "int",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.postal_code",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "Postal Code",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.state",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "State",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.hard_hat_to_delete.title",
        "node_name": "default.hard_hat_to_delete",
        "node_display_name": "Hard Hat To Delete",
        "column_display_name": "Title",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.municipality_dim.contact_name",
        "node_name": "default.municipality_dim",
        "node_display_name": "Municipality Dim",
        "column_display_name": "Contact Name",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.municipality_dim.contact_title",
        "node_name": "default.municipality_dim",
        "node_display_name": "Municipality Dim",
        "column_display_name": "Contact Title",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.municipality_dim.local_region",
        "node_name": "default.municipality_dim",
        "node_display_name": "Municipality Dim",
        "column_display_name": "Local Region",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.municipality_dim.municipality_id",
        "node_name": "default.municipality_dim",
        "node_display_name": "Municipality Dim",
        "column_display_name": "Municipality Id",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": ["primary_key"],
    },
    {
        "name": "default.municipality_dim.municipality_type_desc",
        "node_name": "default.municipality_dim",
        "node_display_name": "Municipality Dim",
        "column_display_name": "Municipality Type Desc",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.municipality_dim.municipality_type_id",
        "node_name": "default.municipality_dim",
        "node_display_name": "Municipality Dim",
        "column_display_name": "Municipality Type Id",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.municipality_dim.state_id",
        "node_name": "default.municipality_dim",
        "node_display_name": "Municipality Dim",
        "column_display_name": "State Id",
        "filter_only": False,
        "type": "int",
        "path": ["default.repair_orders_fact"],
        "properties": [],
    },
    {
        "name": "default.us_state.state_id",
        "node_name": "default.us_state",
        "node_display_name": "Us State",
        "column_display_name": "State Id",
        "filter_only": False,
        "type": "int",
        "path": ["default.repair_orders_fact", "default.hard_hat"],
        "properties": [],
    },
    {
        "name": "default.us_state.state_name",
        "node_name": "default.us_state",
        "node_display_name": "Us State",
        "column_display_name": "State Name",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact", "default.hard_hat"],
        "properties": [],
    },
    {
        "name": "default.us_state.state_region",
        "node_name": "default.us_state",
        "node_display_name": "Us State",
        "column_display_name": "State Region",
        "filter_only": False,
        "type": "int",
        "path": ["default.repair_orders_fact", "default.hard_hat"],
        "properties": [],
    },
    {
        "name": "default.us_state.state_short",
        "node_name": "default.us_state",
        "node_display_name": "Us State",
        "column_display_name": "State Short",
        "filter_only": False,
        "type": "string",
        "path": ["default.repair_orders_fact", "default.hard_hat"],
        "properties": ["primary_key"],
    },
]


@pytest.mark.asyncio
async def test_read_metrics(module__client_with_roads: AsyncClient) -> None:
    """
    Test ``GET /metrics/``.
    """
    response = await module__client_with_roads.get("/metrics/")
    data = response.json()

    assert response.status_code == 200
    assert len(data) > 5

    response = await module__client_with_roads.get("/metrics/default.num_repair_orders")
    data = response.json()
    assert data["metric_metadata"] == {
        "direction": "higher_is_better",
        "unit": {
            "abbreviation": "$",
            "category": "currency",
            "description": None,
            "label": "Dollar",
            "name": "dollar",
        },
        "max_decimal_exponent": None,
        "min_decimal_exponent": None,
        "significant_digits": None,
    }
    assert data["upstream_node"] == "default.repair_orders_fact"
    assert data["expression"] == "count(repair_order_id)"
    assert data["custom_metadata"] == {"foo": "bar"}
    assert data["is_measure"] is True  # single COUNT aggregation

    response = await module__client_with_roads.get(
        "/metrics/default.discounted_orders_rate",
    )
    data = response.json()
    assert data["is_measure"] is False  # ratio: sum(...) / count(*)
    assert data["incompatible_druid_functions"] == ["IF"]
    assert data["measures"] == [
        {
            "aggregation": "SUM",
            "expression": "if(discount > 0.0, 1, 0)",
            "grain_alias": None,
            "merge_args": [],
            "serialize": None,
            "serialize_targets": [],
            "serialize_type": None,
            "params": None,
            "name": "discount_sum_30b84e6c",
            "merge": "SUM",
            "rule": {
                "level": None,
                "reaggregate": None,
                "fixed_grain": None,
                "type": "full",
            },
        },
        {
            "aggregation": "COUNT",
            "expression": "*",
            "grain_alias": None,
            "merge_args": [],
            "serialize": None,
            "serialize_targets": [],
            "serialize_type": None,
            "params": None,
            "merge": "SUM",
            "name": "count_c8e42e74",
            "rule": {
                "level": None,
                "reaggregate": None,
                "fixed_grain": None,
                "type": "full",
            },
        },
    ]
    assert data["derived_query"] == (
        "SELECT  CAST(SUM(discount_sum_30b84e6c) AS DOUBLE) / NULLIF(SUM(count_c8e42e74), 0) AS "
        "default_DOT_discounted_orders_rate \n FROM default.repair_orders_fact"
    )
    assert data["derived_expression"] == (
        "CAST(SUM(discount_sum_30b84e6c) AS DOUBLE) / NULLIF(SUM(count_c8e42e74), 0) "
        "AS default_DOT_discounted_orders_rate"
    )
    assert data["custom_metadata"] is None


@pytest.mark.asyncio
async def test_metric_reaggregate_roundtrip_and_validation(
    client_with_roads: AsyncClient,
) -> None:
    """
    Semi-additive declarations round-trip and validate their protected dimension.
    """
    metric_name = f"default.reaggregate_repairs_{uuid4().hex}"
    response = await client_with_roads.post(
        "/nodes/metric/",
        json={
            "name": metric_name,
            "description": "Repair orders with semi-additive declaration",
            "query": "SELECT COUNT(repair_order_id) FROM default.repair_orders_fact",
            "mode": "published",
            "reaggregate": {
                "rules": [
                    {
                        "dimension": "default.repair_orders_fact.repair_order_id",
                        "fn": "last_value",
                    },
                ],
            },
        },
    )
    assert response.status_code in (200, 201), response.json()
    assert response.json()["reaggregate"] == {
        "fn": None,
        "params": None,
        "rules": [
            {
                "dimension": "default.repair_orders_fact.repair_order_id",
                "fn": "last_value",
            },
        ],
    }

    response = await client_with_roads.get(f"/nodes/{metric_name}/")
    assert response.status_code == 200
    assert response.json()["reaggregate"] == {
        "fn": None,
        "params": None,
        "rules": [
            {
                "dimension": "default.repair_orders_fact.repair_order_id",
                "fn": "last_value",
            },
        ],
    }

    response = await client_with_roads.get(f"/metrics/{metric_name}/")
    assert response.status_code == 200
    assert response.json()["reaggregate"] == {
        "fn": None,
        "params": None,
        "rules": [
            {
                "dimension": "default.repair_orders_fact.repair_order_id",
                "fn": "last_value",
            },
        ],
    }

    invalid_metric_name = f"default.invalid_reaggregate_{uuid4().hex}"
    response = await client_with_roads.post(
        "/nodes/metric/",
        json={
            "name": invalid_metric_name,
            "description": "Invalid semi-additive declaration",
            "query": "SELECT COUNT(repair_order_id) FROM default.repair_orders_fact",
            "mode": "published",
            "reaggregate": {
                "rules": [
                    {
                        "dimension": "default.repair_orders_fact.nope",
                        "fn": "last_value",
                    },
                ],
            },
        },
    )
    assert response.status_code == 422
    assert response.json() == {
        "message": "Node definition contains references to columns as "
        "reaggregate dimensions that are not on parent nodes.",
        "errors": [
            {
                "code": "INVALID_COLUMN",
                "message": "Node definition contains references to columns as "
                "reaggregate dimensions that are not on parent nodes.",
                "debug": {
                    "invalid_reaggregate_dimensions": [
                        "default.repair_orders_fact.nope",
                    ],
                },
                "context": "",
            },
        ],
        "warnings": [],
    }


@pytest.mark.asyncio
async def test_legacy_reaggregate_shape_does_not_force_major_revision(
    client_with_roads: AsyncClient,
    session: AsyncSession,
) -> None:
    """A legacy rules-only JSON spec is equal to the new canonical shape."""
    metric_name = f"default.legacy_reaggregate_{uuid4().hex}"
    rules = [
        {
            "dimension": "default.repair_orders_fact.repair_order_id",
            "fn": "last_value",
        },
    ]
    response = await client_with_roads.post(
        "/nodes/metric/",
        json={
            "name": metric_name,
            "query": "SELECT COUNT(repair_order_id) FROM default.repair_orders_fact",
            "mode": "published",
            "reaggregate": {"rules": rules},
        },
    )
    assert response.status_code in (200, 201), response.json()

    node = await Node.get_by_name(session, metric_name)
    assert node is not None and node.current is not None
    node.current.reaggregate = {"rules": rules}
    await session.commit()
    original_version = node.current_version

    response = await client_with_roads.patch(
        f"/nodes/{metric_name}/",
        json={"reaggregate": {"rules": rules}},
    )
    assert response.status_code == 200, response.json()
    assert response.json()["current_version"] == original_version


@pytest.mark.asyncio
async def test_metric_reaggregate_params_validate_before_persistence(
    client_with_roads: AsyncClient,
    session: AsyncSession,
) -> None:
    """Invalid params fail create and update before derivation is scheduled."""
    invalid_name = f"default.invalid_params_{uuid4().hex}"
    payload = {
        "name": invalid_name,
        "query": "SELECT AVG(total_repair_cost) FROM default.repair_orders_fact",
        "mode": "published",
        "reaggregate": {"fn": "avg", "params": {"compression": 200}},
    }

    response = await client_with_roads.post("/nodes/metric/", json=payload)
    assert response.status_code == 422, response.json()
    assert "requires a parameterized reaggregate.fn" in str(response.json())
    assert await Node.get_by_name(session, invalid_name) is None

    valid_name = f"default.valid_before_invalid_patch_{uuid4().hex}"
    response = await client_with_roads.post(
        "/nodes/metric/",
        json={
            "name": valid_name,
            "query": "SELECT AVG(total_repair_cost) FROM default.repair_orders_fact",
            "mode": "published",
        },
    )
    assert response.status_code in (200, 201), response.json()
    original_version = response.json()["current_version"]

    response = await client_with_roads.patch(
        f"/nodes/{valid_name}/",
        json={"reaggregate": payload["reaggregate"]},
    )
    assert response.status_code == 422, response.json()
    assert "requires a parameterized reaggregate.fn" in str(response.json())

    response = await client_with_roads.get(f"/nodes/{valid_name}/")
    assert response.status_code == 200, response.json()
    assert response.json()["current_version"] == original_version
    assert response.json()["reaggregate"] is None


@pytest_asyncio.fixture(scope="module")
async def module__current_user(module__session: AsyncSession) -> User:
    """
    A user fixture.
    """
    new_user = User(
        username="dj",
        password="dj",
        email="dj@datajunction.io",
        name="DJ",
        oauth_provider=OAuthProvider.BASIC,
        is_admin=False,
    )
    existing_user = await User.get_by_username(module__session, new_user.username)
    if not existing_user:
        module__session.add(new_user)
        await module__session.commit()
        user = new_user
    else:
        user = existing_user
    return user


@pytest.mark.asyncio
async def test_read_metric(
    module__session: AsyncSession,
    module__client: AsyncClient,
    module__current_user: User,
) -> None:
    """
    Test ``GET /metric/{node_id}/``.
    """
    await module__client.get("/attributes/")
    dimension_attribute = (
        await module__session.execute(
            select(AttributeType).where(AttributeType.name == "dimension"),
        )
    ).scalar_one()
    parent_rev = NodeRevision(
        name="parent",
        type=NodeType.SOURCE,
        version="1",
        columns=[
            Column(
                name="ds",
                type=StringType(),
                attributes=[ColumnAttribute(attribute_type=dimension_attribute)],
                order=0,
            ),
            Column(
                name="user_id",
                type=IntegerType(),
                attributes=[ColumnAttribute(attribute_type=dimension_attribute)],
                order=2,
            ),
            Column(
                name="foo",
                type=FloatType(),
                attributes=[ColumnAttribute(attribute_type=dimension_attribute)],
                order=3,
            ),
        ],
        created_by_id=module__current_user.id,
    )
    parent_node = Node(
        name=parent_rev.name,
        namespace="default",
        type=NodeType.SOURCE,
        current_version="1",
        created_by_id=module__current_user.id,
    )
    parent_rev.node = parent_node

    child_node = Node(
        name="child",
        namespace="default",
        type=NodeType.METRIC,
        current_version="1",
        created_by_id=module__current_user.id,
    )
    child_rev = NodeRevision(
        name=child_node.name,
        node=child_node,
        type=child_node.type,
        version="1",
        query="SELECT COUNT(*) FROM parent",
        parents=[parent_node],
        created_by_id=module__current_user.id,
    )

    module__session.add(child_rev)
    await module__session.commit()

    response = await module__client.get("/metrics/child/")
    data = response.json()

    assert response.status_code == 200
    assert data["name"] == "child"
    assert data["query"] == "SELECT COUNT(*) FROM parent"
    assert data["dimensions"] == [
        {
            "filter_only": False,
            "name": "parent.ds",
            "node_display_name": "Parent",
            "column_display_name": "Ds",
            "node_name": "parent",
            "path": [],
            "type": "string",
            "properties": ["dimension"],
        },
        {
            "filter_only": False,
            "name": "parent.foo",
            "node_display_name": "Parent",
            "column_display_name": "Foo",
            "node_name": "parent",
            "path": [],
            "type": "float",
            "properties": ["dimension"],
        },
        {
            "filter_only": False,
            "name": "parent.user_id",
            "node_display_name": "Parent",
            "column_display_name": "User Id",
            "node_name": "parent",
            "path": [],
            "type": "int",
            "properties": ["dimension"],
        },
    ]


@pytest.mark.asyncio
async def test_read_metrics_errors(
    module__session: AsyncSession,
    module__client: AsyncClient,
    module__current_user: User,
) -> None:
    """
    Test errors on ``GET /metrics/{node_id}/``.
    """
    database = Database(name="test", URI="sqlite://")
    node = Node(
        name="a-metric",
        namespace="default",
        type=NodeType.TRANSFORM,
        current_version="1",
        created_by_id=module__current_user.id,
    )
    node_revision = NodeRevision(
        name=node.name,
        type=node.type,
        node=node,
        version="1",
        query="SELECT 1 AS col",
        created_by_id=module__current_user.id,
    )
    module__session.add(database)
    module__session.add(node_revision)
    await module__session.execute(text("CREATE TABLE my_table (one TEXT)"))
    await module__session.commit()

    response = await module__client.get("/metrics/foo")
    assert response.status_code == 404
    data = response.json()
    assert data["message"] == "A node with name `foo` does not exist."

    response = await module__client.get("/metrics/a-metric")
    assert response.status_code == 400
    assert response.json() == {"detail": "Not a metric node: `a-metric`"}


@pytest.mark.asyncio
async def test_common_dimensions(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Test ``GET /metrics/common/dimensions``.
    """
    response = await module__client_with_roads.get(
        "/metrics/common/dimensions?"
        "metric=default.total_repair_order_discounts"
        "&metric=default.total_repair_cost",
    )
    assert response.status_code == 200
    assert response.json() == expected_dimensions


@pytest.mark.asyncio
async def test_no_common_dimensions(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Test getting common dimensions for metrics that have none in common
    """
    await module__client_with_roads.post(
        "/nodes/source/",
        json={
            "columns": [
                {
                    "name": "counts",
                    "type": "struct<a string, b bigint>",
                },
            ],
            "description": "Collection of dreams",
            "mode": "published",
            "name": "basic.dreams_1",
            "catalog": "public",
            "schema_": "basic",
            "table": "dreams",
        },
    )

    response = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "query": "SELECT SUM(counts.b) FROM basic.dreams_1",
            "description": "Dream Counts",
            "mode": "published",
            "name": "basic.dream_count_1",
        },
    )
    response = await module__client_with_roads.get(
        "/metrics/common/dimensions?"
        "metric=basic.dream_count_1&metric=default.total_repair_order_discounts",
    )
    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.asyncio
async def test_raise_common_dimensions_not_a_metric_node(
    module__client_with_account_revenue,
) -> None:
    """
    Test raising ``GET /metrics/common/dimensions`` when not a metric node
    """
    response = await module__client_with_account_revenue.get(
        "/metrics/common/dimensions?"
        "metric=default.total_repair_order_discounts"
        "&metric=default.payment_type",
    )
    assert response.status_code == 422
    assert response.json()["message"] == "Not a metric node: default.payment_type"


@pytest.mark.asyncio
async def test_raise_common_dimensions_metric_not_found(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Test raising ``GET /metrics/common/dimensions`` when metric not found
    """
    response = await module__client_with_roads.get(
        "/metrics/common/dimensions?metric=default.foo&metric=default.bar",
    )
    assert response.status_code == 422
    assert response.json() == {
        "errors": [
            {
                "code": "UNKNOWN_NODE",
                "context": "",
                "debug": None,
                "message": "Metric nodes not found: default.foo,default.bar",
            },
        ],
        "message": "Metric nodes not found: default.foo,default.bar",
        "warnings": [],
    }


@pytest.mark.asyncio
async def test_get_dimensions(module__client_with_roads: AsyncClient):
    """
    Testing get dimensions for a metric
    """
    response = await module__client_with_roads.get("/metrics/default.avg_repair_price/")

    data = response.json()
    assert data["dimensions"] == expected_dimensions


@pytest.mark.asyncio
async def test_get_multi_link_dimensions(
    module__client_with_dimension_link,
):
    """
    In some cases, the same dimension may be linked to different columns on a node.
    The returned dimension attributes should the join path between the given dimension
    attribute and the original node, in order to help disambiguate the source of the dimension.
    """
    response = await module__client_with_dimension_link.get(
        "/metrics/default.avg_user_age/",
    )
    assert response.json()["dimensions"] == [
        {
            "name": "default.date_dim.dateint[birth_country->formation_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Dateint",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.birth_country",
                "default.special_country_dim.formation_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": ["primary_key"],
        },
        {
            "name": "default.date_dim.dateint[birth_country->last_election_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Dateint",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.birth_country",
                "default.special_country_dim.last_election_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": ["primary_key"],
        },
        {
            "name": "default.date_dim.dateint[residence_country->formation_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Dateint",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.residence_country",
                "default.special_country_dim.formation_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": ["primary_key"],
        },
        {
            "name": "default.date_dim.dateint[residence_country->last_election_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Dateint",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.residence_country",
                "default.special_country_dim.last_election_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": ["primary_key"],
        },
        {
            "name": "default.date_dim.day[birth_country->formation_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Day",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.birth_country",
                "default.special_country_dim.formation_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.date_dim.day[birth_country->last_election_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Day",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.birth_country",
                "default.special_country_dim.last_election_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.date_dim.day[residence_country->formation_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Day",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.residence_country",
                "default.special_country_dim.formation_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.date_dim.day[residence_country->last_election_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Day",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.residence_country",
                "default.special_country_dim.last_election_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.date_dim.month[birth_country->formation_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Month",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.birth_country",
                "default.special_country_dim.formation_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.date_dim.month[birth_country->last_election_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Month",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.birth_country",
                "default.special_country_dim.last_election_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.date_dim.month[residence_country->formation_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Month",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.residence_country",
                "default.special_country_dim.formation_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.date_dim.month[residence_country->last_election_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Month",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.residence_country",
                "default.special_country_dim.last_election_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.date_dim.year[birth_country->formation_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Year",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.birth_country",
                "default.special_country_dim.formation_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.date_dim.year[birth_country->last_election_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Year",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.birth_country",
                "default.special_country_dim.last_election_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.date_dim.year[residence_country->formation_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Year",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.residence_country",
                "default.special_country_dim.formation_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.date_dim.year[residence_country->last_election_date]",
            "node_display_name": "Date Dim",
            "column_display_name": "Year",
            "node_name": "default.date_dim",
            "path": [
                "default.user_dim.residence_country",
                "default.special_country_dim.last_election_date",
            ],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.special_country_dim.country_code[birth_country]",
            "node_display_name": "Special Country Dim",
            "column_display_name": "Country Code",
            "node_name": "default.special_country_dim",
            "path": ["default.user_dim.birth_country"],
            "type": "string",
            "filter_only": False,
            "properties": ["primary_key"],
        },
        {
            "name": "default.special_country_dim.country_code[residence_country]",
            "node_display_name": "Special Country Dim",
            "column_display_name": "Country Code",
            "node_name": "default.special_country_dim",
            "path": ["default.user_dim.residence_country"],
            "type": "string",
            "filter_only": False,
            "properties": ["primary_key"],
        },
        {
            "name": "default.special_country_dim.formation_date[birth_country]",
            "node_display_name": "Special Country Dim",
            "column_display_name": "Formation Date",
            "node_name": "default.special_country_dim",
            "path": ["default.user_dim.birth_country"],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.special_country_dim.formation_date[residence_country]",
            "node_display_name": "Special Country Dim",
            "column_display_name": "Formation Date",
            "node_name": "default.special_country_dim",
            "path": ["default.user_dim.residence_country"],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.special_country_dim.last_election_date[birth_country]",
            "node_display_name": "Special Country Dim",
            "column_display_name": "Last Election Date",
            "node_name": "default.special_country_dim",
            "path": ["default.user_dim.birth_country"],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.special_country_dim.last_election_date[residence_country]",
            "node_display_name": "Special Country Dim",
            "column_display_name": "Last Election Date",
            "node_name": "default.special_country_dim",
            "path": ["default.user_dim.residence_country"],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.special_country_dim.name[birth_country]",
            "node_display_name": "Special Country Dim",
            "column_display_name": "Name",
            "node_name": "default.special_country_dim",
            "path": ["default.user_dim.birth_country"],
            "type": "string",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.special_country_dim.name[residence_country]",
            "node_display_name": "Special Country Dim",
            "column_display_name": "Name",
            "node_name": "default.special_country_dim",
            "path": ["default.user_dim.residence_country"],
            "type": "string",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.user_dim.age",
            "node_display_name": "User Dim",
            "column_display_name": "Age",
            "node_name": "default.user_dim",
            "path": [],
            "type": "int",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.user_dim.birth_country",
            "node_display_name": "User Dim",
            "column_display_name": "Birth Country",
            "node_name": "default.user_dim",
            "path": [],
            "type": "string",
            "filter_only": False,
            "properties": [],
        },
        {
            "filter_only": False,
            "name": "default.user_dim.birth_date",
            "node_display_name": "User Dim",
            "column_display_name": "Birth Date",
            "node_name": "default.user_dim",
            "path": [],
            "properties": [],
            "type": "int",
        },
        {
            "name": "default.user_dim.residence_country",
            "node_display_name": "User Dim",
            "column_display_name": "Residence Country",
            "node_name": "default.user_dim",
            "path": [],
            "type": "string",
            "filter_only": False,
            "properties": [],
        },
        {
            "name": "default.user_dim.user_id",
            "node_display_name": "User Dim",
            "column_display_name": "User Id",
            "node_name": "default.user_dim",
            "path": [],
            "type": "int",
            "filter_only": False,
            "properties": ["primary_key"],
        },
    ]


@pytest.mark.asyncio
async def test_type_inference_structs(module__client_with_roads: AsyncClient):
    """
    Testing type resolution for structs select
    """
    await module__client_with_roads.post(
        "/nodes/source/",
        json={
            "columns": [
                {
                    "name": "counts",
                    "type": "struct<a string, b bigint>",
                },
            ],
            "description": "Collection of dreams",
            "mode": "published",
            "name": "basic.dreams_3",
            "catalog": "public",
            "schema_": "basic",
            "table": "dreams",
        },
    )

    response = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "query": "SELECT SUM(counts.b) FROM basic.dreams_3",
            "description": "Dream Counts",
            "mode": "published",
            "name": "basic.dream_count",
        },
    )
    response.json()


@pytest.mark.asyncio
async def test_metric_expression_auto_aliased(module__client_with_roads: AsyncClient):
    """
    Testing that a metric's expression column is automatically aliased
    """
    await module__client_with_roads.post("/namespaces/basic")
    await module__client_with_roads.post(
        "/nodes/source/",
        json={
            "columns": [
                {
                    "name": "counts",
                    "type": "struct<a string, b bigint>",
                },
            ],
            "description": "Collection of dreams",
            "mode": "published",
            "name": "basic.dreams_4",
            "catalog": "public",
            "schema_": "basic",
            "table": "dreams",
        },
    )

    response = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "query": "SELECT SUM(counts.b) + SUM(counts.b) FROM basic.dreams_4",
            "description": "Dream Counts",
            "mode": "published",
            "name": "basic.dream_count_4",
        },
    )
    assert response.status_code == 201
    data = response.json()
    assert data["owners"] == [{"username": "dj"}]
    assert data["query"] == "SELECT SUM(counts.b) + SUM(counts.b) FROM basic.dreams_4"
    assert data["columns"] == [
        {
            "attributes": [],
            "description": None,
            "dimension": None,
            "dimension_column": None,
            "display_name": "Dream Count 4",
            "name": "basic_DOT_dream_count_4",
            "partition": None,
            "unit": None,
            "type": "bigint",
        },
    ]


@pytest.mark.asyncio
async def test_raise_on_malformated_expression_alias(
    module__client_with_roads: AsyncClient,
):
    """
    Test that using an invalid alias for a metric expression is saved, but the alias
    is overridden when creating the column name
    """
    await module__client_with_roads.post("/namespaces/basic")
    response = await module__client_with_roads.post(
        "/nodes/source/",
        json={
            "columns": [
                {
                    "name": "counts",
                    "type": "struct<a string, b bigint>",
                },
            ],
            "description": "Collection of dreams",
            "mode": "published",
            "name": "basic.dreams_5",
            "catalog": "public",
            "schema_": "basic",
            "table": "dreams",
        },
    )
    assert response.status_code == 200

    response = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "query": "SELECT SUM(counts.b) as foo FROM basic.dreams_5",
            "description": "Dream Counts",
            "mode": "published",
            "name": "basic.dream_count_5",
        },
    )
    assert response.status_code == 201
    data = response.json()
    assert data["query"] == "SELECT SUM(counts.b) as foo FROM basic.dreams_5"
    assert data["columns"][0]["name"] == "basic_DOT_dream_count_5"


@pytest.mark.asyncio
async def test_raise_on_multiple_expressions(module__client_with_roads: AsyncClient):
    """
    Testing raising when there is more than one expression
    """
    await module__client_with_roads.post("/namespaces/basic")
    response = await module__client_with_roads.post(
        "/nodes/source/",
        json={
            "columns": [
                {
                    "name": "counts",
                    "type": "struct<a string, b bigint>",
                },
            ],
            "description": "Collection of dreams",
            "mode": "published",
            "name": "basic.dreams_2",
            "catalog": "public",
            "schema_": "basic",
            "table": "dreams",
        },
    )
    assert response.status_code == 200

    response = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "query": "SELECT SUM(counts.b), COUNT(counts.b) FROM basic.dreams_2",
            "description": "Dream Counts",
            "mode": "published",
            "name": "basic.dream_count_2",
        },
    )
    assert response.status_code == 400
    assert (
        "Metric queries can only have a single expression, found 2"
    ) in response.json()["message"]


@pytest.mark.asyncio
async def test_list_metric_metadata(module__client: AsyncClient):
    """
    Test listing metric metadata values
    """
    metric_metadata_options = (await module__client.get("/metrics/metadata")).json()
    assert metric_metadata_options == {
        "directions": ["higher_is_better", "lower_is_better", "neutral"],
        "units": [
            {
                "abbreviation": None,
                "category": "",
                "description": None,
                "label": "Unknown",
                "name": "unknown",
            },
            {
                "abbreviation": None,
                "category": "",
                "description": None,
                "label": "Unitless",
                "name": "unitless",
            },
            {
                "abbreviation": "%",
                "category": "",
                "description": "A ratio expressed as a number out of 100. Values "
                "range from 0 to 100.",
                "label": "Percentage",
                "name": "percentage",
            },
            {
                "abbreviation": "",
                "category": "",
                "description": "A ratio that compares a part to a whole. Values "
                "range from 0 to 1.",
                "label": "Proportion",
                "name": "proportion",
            },
            {
                "abbreviation": "$",
                "category": "currency",
                "description": None,
                "label": "Dollar",
                "name": "dollar",
            },
            {
                "abbreviation": "ms",
                "category": "time",
                "description": None,
                "label": "Millisecond",
                "name": "millisecond",
            },
            {
                "abbreviation": "s",
                "category": "time",
                "description": None,
                "label": "Second",
                "name": "second",
            },
            {
                "abbreviation": "m",
                "category": "time",
                "description": None,
                "label": "Minute",
                "name": "minute",
            },
            {
                "abbreviation": "h",
                "category": "time",
                "description": None,
                "label": "Hour",
                "name": "hour",
            },
            {
                "abbreviation": "d",
                "category": "time",
                "description": None,
                "label": "Day",
                "name": "day",
            },
            {
                "abbreviation": "w",
                "category": "time",
                "description": None,
                "label": "Week",
                "name": "week",
            },
            {
                "abbreviation": "mo",
                "category": "time",
                "description": None,
                "label": "Month",
                "name": "month",
            },
            {
                "abbreviation": "y",
                "category": "time",
                "description": None,
                "label": "Year",
                "name": "year",
            },
            {
                "abbreviation": "b",
                "category": "data_size",
                "description": None,
                "label": "Bit",
                "name": "bit",
            },
            {
                "abbreviation": "B",
                "category": "data_size",
                "description": None,
                "label": "Byte",
                "name": "byte",
            },
        ],
    }


@pytest.mark.asyncio
async def test_create_valid_metrics(module__client_with_roads: AsyncClient):
    """
    Validate that creating a metric wo description is aOK.
    """
    # without description
    response = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "query": ("SELECT sum(total_repair_cost) FROM default.repair_orders_fact"),
            "mode": "published",
            "name": "default.invalid_metric_example_wo_desc",
        },
    )
    assert response.status_code == 201

    # without mode
    response = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "query": ("SELECT sum(total_repair_cost) FROM default.repair_orders_fact"),
            "name": "default.invalid_metric_example_wo_mode",
        },
    )
    assert response.status_code == 201


@pytest.mark.asyncio
async def test_create_invalid_metric(module__client_with_roads: AsyncClient):
    """
    Validate that creating a metric with invalid SQL raises errors.
    """
    response = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "query": (
                "SELECT sum(total_repair_cost), "
                "sum(total_repair_cost) FROM default.repair_orders_fact"
            ),
            "description": "Something invalid",
            "mode": "published",
            "name": "default.invalid_metric_example",
        },
    )
    assert response.json()["message"] == (
        "Metric queries can only have a single expression, found 2"
    )

    response = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "query": (
                "SELECT sum(total_repair_cost) FROM default.repair_orders_fact"
                " WHERE total_repair_cost > 0"
            ),
            "description": "Something invalid",
            "mode": "published",
            "name": "default.invalid_metric_example",
        },
    )
    assert response.json()["message"] == (
        "Metric cannot have a WHERE clause. Please use IF(<clause>, ...) instead"
    )

    response = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "query": (
                "SELECT sum(total_repair_cost) FROM default.repair_orders_fact "
                "GROUP BY total_repair_cost HAVING count(*) > 0 ORDER BY 1"
            ),
            "description": "Something invalid",
            "mode": "published",
            "name": "default.invalid_metric_example",
        },
    )
    assert response.json()["message"] == (
        "Metric has an invalid query. The following are not allowed: GROUP BY, HAVING, ORDER BY"
    )

    response = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "query": (
                "SELECT sum(non_existent_column) FROM default.repair_orders_fact"
            ),
            "description": "Metric with non-existent column",
            "mode": "published",
            "name": "default.invalid_metric_missing_column",
        },
    )
    data = response.json()
    assert response.status_code == 422
    assert (
        "Metric definition references missing columns: non_existent_column"
        in data["message"]
    )


@pytest.mark.asyncio
async def test_read_metrics_uncached_returns_names(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    ``GET /metrics/`` with the cache bypassed calls ``list_nodes`` directly
    and still returns names.
    """
    response = await module__client_with_roads.get(
        "/metrics/",
        headers={"Cache-Control": "no-cache"},
    )
    assert response.status_code == 200
    assert "default.num_repair_orders" in response.json()


@pytest.mark.asyncio
async def test_read_metrics_when_cached(
    module__client: AsyncClient,
) -> None:
    """
    Test ``GET /metrics/`` with mocked cache returning a list of strings.
    """
    with patch(
        "datajunction_server.api.metrics.list_nodes",
        return_value=["metric1", "metric2", "metric3"],
    ) as mock_list_nodes:
        # Should be a cache miss
        response1 = await module__client.get(
            "/metrics/",
            headers={"Cache-Control": "no-cache"},
        )
        assert response1.status_code == 200

        # list_nodes should be called
        assert mock_list_nodes.call_count == 1

        # Should be a cache miss and repopulate the cache
        response1 = await module__client.get("/metrics/")
        assert response1.status_code == 200

        # Should be a cache hit
        response2 = await module__client.get("/metrics/")
        assert response2.status_code == 200
