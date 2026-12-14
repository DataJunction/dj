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


# Dimensions shared by a metric on the order details fact and a metric on the
# page views fact: only the date and customer paths overlap.
V3_PARTIAL_OVERLAP = [
    ("v3.customer.customer_id[customer]", ["v3.order_details.customer"]),
    ("v3.customer.email[customer]", ["v3.order_details.customer"]),
    ("v3.customer.location_id[customer]", ["v3.order_details.customer"]),
    ("v3.customer.name[customer]", ["v3.order_details.customer"]),
    ("v3.customer.registration_date[customer]", ["v3.order_details.customer"]),
    (
        "v3.date.date_id[customer->registration]",
        ["v3.order_details.customer", "v3.customer.registration"],
    ),
    ("v3.date.date_id[order]", ["v3.order_details.order"]),
    (
        "v3.date.date_value[customer->registration]",
        ["v3.order_details.customer", "v3.customer.registration"],
    ),
    ("v3.date.date_value[order]", ["v3.order_details.order"]),
    (
        "v3.date.day_of_week[customer->registration]",
        ["v3.order_details.customer", "v3.customer.registration"],
    ),
    ("v3.date.day_of_week[order]", ["v3.order_details.order"]),
    (
        "v3.date.month[customer->registration]",
        ["v3.order_details.customer", "v3.customer.registration"],
    ),
    ("v3.date.month[order]", ["v3.order_details.order"]),
    (
        "v3.date.quarter[customer->registration]",
        ["v3.order_details.customer", "v3.customer.registration"],
    ),
    ("v3.date.quarter[order]", ["v3.order_details.order"]),
    (
        "v3.date.week[customer->registration]",
        ["v3.order_details.customer", "v3.customer.registration"],
    ),
    ("v3.date.week[order]", ["v3.order_details.order"]),
    (
        "v3.date.year[customer->registration]",
        ["v3.order_details.customer", "v3.customer.registration"],
    ),
    ("v3.date.year[order]", ["v3.order_details.order"]),
    (
        "v3.location.city[customer->home]",
        ["v3.order_details.customer", "v3.customer.home"],
    ),
    (
        "v3.location.country[customer->home]",
        ["v3.order_details.customer", "v3.customer.home"],
    ),
    (
        "v3.location.location_id[customer->home]",
        ["v3.order_details.customer", "v3.customer.home"],
    ),
    (
        "v3.location.postal_code[customer->home]",
        ["v3.order_details.customer", "v3.customer.home"],
    ),
    (
        "v3.location.region[customer->home]",
        ["v3.order_details.customer", "v3.customer.home"],
    ),
    ("v3.product.category", ["v3.order_details"]),
    ("v3.product.name", ["v3.order_details"]),
    ("v3.product.price", ["v3.order_details"]),
    ("v3.product.product_id", ["v3.order_details"]),
    ("v3.product.subcategory", ["v3.order_details"]),
]


def _names_and_paths(response) -> list[tuple[str, list[str]]]:
    return [(dim["name"], dim["path"]) for dim in response.json()]


async def _common_dimensions(client: AsyncClient, *metrics: str, **params):
    return await client.get(
        "/metrics/common/dimensions/",
        params={"metric": metrics, **params},
    )


@pytest.mark.asyncio
async def test_common_dimensions_response_shape(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    A single metric returns its full dimension attributes, sorted by name and path.
    """
    response = await _common_dimensions(
        module__client_with_build_v3,
        "v3.total_revenue",
    )
    assert response.status_code == 200
    dims = response.json()
    assert len(dims) == 41
    assert [(d["name"], d["path"]) for d in dims] == sorted(
        (d["name"], d["path"]) for d in dims
    )
    assert {
        "name": "v3.product.category",
        "node_name": "v3.product",
        "node_display_name": "Product",
        "column_display_name": "Category",
        "filter_only": False,
        "type": "string",
        "path": ["v3.order_details"],
        "properties": [],
    } in dims


@pytest.mark.asyncio
async def test_common_dimensions_metrics_with_partial_overlap(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    Metrics on different facts share only the dimensions both can reach.
    """
    client = module__client_with_build_v3
    response = await _common_dimensions(
        client,
        "v3.total_revenue",
        "v3.page_view_count",
    )
    assert response.status_code == 200
    assert _names_and_paths(response) == V3_PARTIAL_OVERLAP

    # Order does not matter, and neither does repeating a metric
    reversed_response = await _common_dimensions(
        client,
        "v3.page_view_count",
        "v3.total_revenue",
        "v3.page_view_count",
    )
    assert _names_and_paths(reversed_response) == V3_PARTIAL_OVERLAP


@pytest.mark.asyncio
async def test_common_dimensions_metrics_sharing_a_parent(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    Metrics on the same fact have the same dimensions as each one alone.
    """
    client = module__client_with_build_v3
    single = await _common_dimensions(client, "v3.total_revenue")
    pair = await _common_dimensions(client, "v3.total_revenue", "v3.order_count")
    assert single.status_code == pair.status_code == 200
    assert pair.json() == single.json()


@pytest.mark.asyncio
async def test_common_dimensions_derived_metric(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    A derived metric gets the union of its base metrics' dimensions, and
    combining it with a base metric does not change what it shares.
    """
    client = module__client_with_build_v3
    base = await _common_dimensions(client, "v3.total_revenue")
    derived = await _common_dimensions(client, "v3.conversion_rate")
    assert derived.status_code == 200
    base_names = {name for name, _ in _names_and_paths(base)}
    derived_names = {name for name, _ in _names_and_paths(derived)}
    assert derived_names - base_names == {"v3.page_views_enriched.view_id"}
    assert base_names <= derived_names

    combined = await _common_dimensions(
        client,
        "v3.conversion_rate",
        "v3.total_revenue",
    )
    assert combined.json() == base.json()


@pytest.mark.asyncio
async def test_common_dimensions_metric_with_required_dimensions(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    Required dimensions do not change which dimensions a metric shares.
    """
    client = module__client_with_build_v3
    base = await _common_dimensions(client, "v3.total_revenue")
    required = await _common_dimensions(client, "v3.wow_revenue_change")
    assert required.status_code == 200
    assert required.json() == base.json()
    assert ("v3.date.week[order]", ["v3.order_details.order"]) in _names_and_paths(
        required,
    )

    mixed = await _common_dimensions(
        client,
        "v3.wow_revenue_change",
        "v3.page_view_count",
    )
    # Paths come from whichever metric is read first, so compare names only
    assert [name for name, _ in _names_and_paths(mixed)] == [
        name for name, _ in V3_PARTIAL_OVERLAP
    ]


@pytest.mark.asyncio
async def test_common_dimensions_non_metric_and_unknown_names(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    A non-metric node or an unknown name is rejected with a specific error.
    """
    client = module__client_with_build_v3
    response = await _common_dimensions(client, "v3.total_revenue", "v3.order_details")
    assert response.status_code == 422
    assert response.json() == {
        "message": "Not a metric node: v3.order_details",
        "errors": [
            {
                "code": "NODE_TYPE_ERROR",
                "message": "Not a metric node: v3.order_details",
                "debug": None,
                "context": "",
            },
        ],
        "warnings": [],
    }

    response = await _common_dimensions(client, "v3.does_not_exist")
    assert response.status_code == 422
    assert response.json()["message"] == "Metric nodes not found: v3.does_not_exist"
    assert response.json()["errors"][0]["code"] == "UNKNOWN_NODE"


@pytest.mark.asyncio
async def test_common_dimensions_deactivated_metric(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    A deactivated metric is treated as not found.
    """
    client = module__client_with_build_v3
    response = await client.post(
        "/nodes/metric/",
        json={
            "name": "v3.deactivated_metric",
            "description": "Metric that is deactivated right away",
            "query": "SELECT COUNT(*) FROM v3.order_details",
            "mode": "published",
        },
    )
    assert response.status_code < 400, response.text
    assert (
        await _common_dimensions(client, "v3.deactivated_metric")
    ).status_code == 200

    assert (await client.delete("/nodes/v3.deactivated_metric/")).status_code < 400
    response = await _common_dimensions(client, "v3.deactivated_metric")
    assert response.status_code == 422
    assert response.json()["message"] == "Metric nodes not found: v3.deactivated_metric"


@pytest.mark.asyncio
async def test_common_dimensions_query_count(
    client_with_build_v3: AsyncClient,
    session: AsyncSession,
    capture_queries: list[str],
) -> None:
    """
    Statement count is flat per metric: a fixed three statements plus the
    dimension walk for each distinct parent, with no tag or owner loads.
    """
    client = client_with_build_v3
    auth_tables = ("FROM users", "FROM group_members", "FROM role_assignments")
    counts = {}
    for key, metrics in {
        "one": ("v3.total_revenue",),
        "same_parent": ("v3.total_revenue", "v3.order_count", "v3.avg_unit_price"),
        "two_parents": ("v3.total_revenue", "v3.page_view_count"),
    }.items():
        session.expunge_all()
        del capture_queries[:]
        response = await _common_dimensions(client, *metrics)
        assert response.status_code == 200
        queries = [q for q in capture_queries if not any(t in q for t in auth_tables)]
        counts[key] = len(queries)
        assert not [q for q in queries if "FROM tag" in q or "node_owners" in q], (
            "\n".join(q[:150] for q in queries)
        )
    assert counts["same_parent"] == counts["one"], counts
    assert counts["one"] <= 11, counts
    assert counts["two_parents"] <= 16, counts


def _matches(dim: dict, term: str) -> bool:
    term = term.lower()
    return any(
        term in (dim[field] or "").lower()
        for field in ("name", "node_display_name", "column_display_name")
    )


@pytest.mark.asyncio
async def test_common_dimensions_search_is_case_insensitive_substring(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    Search narrows the full list to attributes containing the term, in the same order.
    """
    client = module__client_with_build_v3
    full = (await _common_dimensions(client, "v3.total_revenue")).json()

    lower = await _common_dimensions(client, "v3.total_revenue", search="customer")
    upper = await _common_dimensions(client, "v3.total_revenue", search="CuStOmEr")
    assert lower.status_code == upper.status_code == 200
    expected = [dim for dim in full if _matches(dim, "customer")]
    assert 0 < len(expected) < len(full)
    assert lower.json() == expected
    assert upper.json() == expected

    # Matches the full attribute name, including the role suffix
    by_name = await _common_dimensions(
        client,
        "v3.total_revenue",
        search="date_id[order]",
    )
    assert [d["name"] for d in by_name.json()] == ["v3.date.date_id[order]"]

    # Matches the dimension node's display name
    by_display = await _common_dimensions(client, "v3.total_revenue", search="Product")
    assert by_display.json() == [dim for dim in full if _matches(dim, "product")]
    assert any(dim["node_display_name"] == "Product" for dim in by_display.json())


@pytest.mark.asyncio
async def test_common_dimensions_search_without_match(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    A search with no match returns an empty list.
    """
    response = await _common_dimensions(
        module__client_with_build_v3,
        "v3.total_revenue",
        search="no_such_attribute",
    )
    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.asyncio
async def test_common_dimensions_limit_is_a_stable_prefix(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    Limit returns the first N of the sorted list, the same on every call.
    """
    client = module__client_with_build_v3
    full = (await _common_dimensions(client, "v3.total_revenue")).json()
    first = await _common_dimensions(client, "v3.total_revenue", limit=5)
    second = await _common_dimensions(client, "v3.total_revenue", limit=5)
    assert first.status_code == 200
    assert first.json() == second.json() == full[:5]

    larger = await _common_dimensions(client, "v3.total_revenue", limit=1000)
    assert larger.json() == full
    one = await _common_dimensions(client, "v3.total_revenue", limit=1)
    assert one.json() == full[:1]


@pytest.mark.asyncio
async def test_common_dimensions_search_and_limit(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    Limit applies after search.
    """
    client = module__client_with_build_v3
    searched = (
        await _common_dimensions(client, "v3.total_revenue", search="date")
    ).json()
    assert len(searched) > 3
    response = await _common_dimensions(
        client,
        "v3.total_revenue",
        search="date",
        limit=3,
    )
    assert response.status_code == 200
    assert response.json() == searched[:3]


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [0, -1, "abc"])
async def test_common_dimensions_invalid_limit(
    module__client_with_build_v3: AsyncClient,
    limit,
) -> None:
    """
    A limit below one or a non-integer is rejected.
    """
    response = await _common_dimensions(
        module__client_with_build_v3,
        "v3.total_revenue",
        limit=limit,
    )
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_common_dimensions_search_and_limit_across_metrics(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    Search and limit apply to the intersection, not to each metric on its own.
    """
    client = module__client_with_build_v3
    metrics = ("v3.total_revenue", "v3.page_view_count")
    full = (await _common_dimensions(client, *metrics)).json()

    searched = await _common_dimensions(client, *metrics, search="location")
    assert searched.json() == [dim for dim in full if _matches(dim, "location")]
    assert searched.json()

    # Only the first metric has these attributes, so the intersection is empty
    only_first = (
        await _common_dimensions(client, "v3.total_revenue", search="product")
    ).json()
    assert only_first
    response = await _common_dimensions(
        client,
        "v3.total_revenue",
        "v3.page_view_count",
        search="page_views_enriched",
    )
    assert response.json() == []

    limited = await _common_dimensions(client, *metrics, limit=4)
    assert limited.json() == full[:4]

    both = await _common_dimensions(client, *metrics, search="date", limit=4)
    assert both.json() == [dim for dim in full if _matches(dim, "date")][:4]


@pytest.mark.asyncio
async def test_common_dimensions_search_and_limit_errors_unchanged(
    module__client_with_build_v3: AsyncClient,
) -> None:
    """
    Invalid metrics are still rejected when search or limit is given.
    """
    client = module__client_with_build_v3
    response = await _common_dimensions(
        client,
        "v3.total_revenue",
        "v3.order_details",
        search="date",
        limit=3,
    )
    assert response.status_code == 422
    assert response.json()["message"] == "Not a metric node: v3.order_details"

    response = await _common_dimensions(
        client,
        "v3.does_not_exist",
        search="date",
        limit=3,
    )
    assert response.status_code == 422
    assert response.json()["errors"][0]["code"] == "UNKNOWN_NODE"
