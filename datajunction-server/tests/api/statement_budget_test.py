"""
Statement-count budgets and load-profile guards for the hot node endpoints.

Counts are deterministic, unlike timings: a change that reintroduces redundant
loads shows up here as extra SQL statements. Each budget is a little above the
measured count, which includes the six statements of authentication and
authorization every request makes.
"""

import contextlib
from collections.abc import Iterator
from typing import Any

import pytest
from httpx import AsyncClient
from sqlalchemy import event, inspect
from sqlalchemy.engine import Engine
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from datajunction_server.database.node import Node
from datajunction_server.internal.nodes import can_copy_without_loading
from datajunction_server.models.node import DAGNodeOutput, NodeOutput
from datajunction_server.sql.dag import dag_listing_options


@contextlib.contextmanager
def count_statements() -> Iterator[list[str]]:
    """
    Record every SQL statement executed on any engine inside the block.
    """
    statements: list[str] = []

    def record(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    event.listen(Engine, "before_cursor_execute", record)
    try:
        yield statements
    finally:
        event.remove(Engine, "before_cursor_execute", record)


def assert_within_budget(statements: list[str], budget: int, what: str) -> None:
    """
    Fail with the statement count when over budget.
    """
    assert len(statements) <= budget, (
        f"{what} ran {len(statements)} SQL statements, budget is {budget}"
    )


@pytest.mark.asyncio
async def test_create_metric_statement_budget(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Creating a metric: 61 statements before the lean loads, 49 now.
    """
    with count_statements() as statements:
        response = await module__client_with_roads.post(
            "/nodes/metric/",
            json={
                "name": "default.budget_metric",
                "description": "A metric used to count statements",
                "query": "SELECT COUNT(*) FROM default.repair_orders",
                "mode": "published",
            },
        )
    assert response.status_code == 201, response.text
    assert_within_budget(statements, 52, "create metric")


@pytest.mark.asyncio
async def test_get_node_statement_budget(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Reading a node: 24 statements before the lean loads, 18 now.
    """
    with count_statements() as statements:
        response = await module__client_with_roads.get("/nodes/default.repair_orders/")
    assert response.status_code == 200, response.text
    assert_within_budget(statements, 21, "get node")


@pytest.mark.asyncio
async def test_patch_node_statement_budget(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Updating a node: 112 statements before the lean loads, 100 now.
    """
    created = await module__client_with_roads.post(
        "/nodes/metric/",
        json={
            "name": "default.budget_patched_metric",
            "description": "A metric to update",
            "query": "SELECT COUNT(*) FROM default.repair_orders",
            "mode": "published",
        },
    )
    assert created.status_code == 201, created.text
    with count_statements() as statements:
        response = await module__client_with_roads.patch(
            "/nodes/default.budget_patched_metric/",
            json={"description": "Number of repair orders, as counted"},
        )
    assert response.status_code == 200, response.text
    assert_within_budget(statements, 103, "patch node")


@pytest.mark.asyncio
async def test_link_dimension_statement_budget(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Linking a dimension: 74 statements before the lean loads, 54 now.
    """
    with count_statements() as statements:
        response = await module__client_with_roads.post(
            "/nodes/default.repair_orders/link",
            json={
                "dimension_node": "default.dispatcher",
                "join_type": "left",
                "join_on": (
                    "default.repair_orders.dispatcher_id = "
                    "default.dispatcher.dispatcher_id"
                ),
            },
        )
    assert response.status_code == 201, response.text
    assert_within_budget(statements, 57, "link dimension")


@pytest.mark.asyncio
async def test_downstream_nodes_statement_budget(
    module__client_with_roads: AsyncClient,
) -> None:
    """
    Listing downstream nodes: 35 statements before the lean loads, 22 now.
    """
    with count_statements() as statements:
        response = await module__client_with_roads.get(
            "/nodes/default.repair_orders/downstream/",
        )
    assert response.status_code == 200, response.text
    assert len(response.json()) > 0
    assert_within_budget(statements, 25, "list downstream nodes")


async def _load_and_serialize(
    session: AsyncSession,
    name: str,
    options,
    output=NodeOutput,
) -> tuple[Node, dict[str, Any]]:
    """
    Load a node in a session of its own, so no earlier load is in the identity
    map, and serialize it while that session is open.
    """
    factory = async_sessionmaker(bind=session.bind, expire_on_commit=False)
    async with factory() as fresh:
        node = await Node.get_by_name(
            fresh,
            name,
            options=options,
            raise_if_not_exists=True,
        )
        assert node is not None
        return node, output.model_validate(node).model_dump(mode="json")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "name",
    [
        "default.repair_orders",  # source
        "default.repair_order",  # dimension
        "default.regional_level_agg",  # transform
        "default.num_repair_orders",  # metric
        "default.avg_repair_price",  # metric over a linked parent
    ],
)
async def test_response_profile_serializes_like_the_default_profile(
    name: str,
    module__client_with_roads: AsyncClient,
    module__session: AsyncSession,
) -> None:
    """
    The lean response profile serializes exactly as the full default profile.
    """
    _, full = await _load_and_serialize(
        module__session,
        name,
        NodeOutput.load_options(),
    )
    _, lean = await _load_and_serialize(
        module__session,
        name,
        NodeOutput.response_load_options(),
    )
    assert lean == full


@pytest.mark.asyncio
async def test_response_profile_omits_only_what_is_documented(
    module__client_with_roads: AsyncClient,
    module__session: AsyncSession,
) -> None:
    """
    Pins what the response profile loads and what it leaves out.

    Parents are read by name only: their current revisions and tags are not
    loaded and raise when touched, instead of lazy loading.
    """
    node, _ = await _load_and_serialize(
        module__session,
        "default.num_repair_orders",
        NodeOutput.response_load_options(),
    )
    revision = node.current
    loaded = inspect(revision).dict
    for attribute in (
        "columns",
        "catalog",
        "parents",
        "materializations",
        "metric_metadata",
        "availability",
        "dimension_links",
        "created_by",
    ):
        assert attribute in loaded, f"{attribute} should be loaded by the profile"
    assert "required_dimensions" not in loaded

    parent = revision.parents[0]
    assert parent.name == "default.repair_orders_fact"
    for omitted in ("current", "tags"):
        assert omitted not in inspect(parent).dict
        with pytest.raises(InvalidRequestError):
            getattr(parent, omitted)


@pytest.mark.asyncio
async def test_dag_listing_profile_omits_only_what_is_documented(
    module__client_with_roads: AsyncClient,
    module__session: AsyncSession,
) -> None:
    """
    Pins what the downstream-listing profile loads and what it leaves out.
    """
    node, _ = await _load_and_serialize(
        module__session,
        "default.num_repair_orders",
        dag_listing_options(),
        output=DAGNodeOutput,
    )
    loaded = inspect(node.current).dict
    for attribute in ("columns", "catalog", "parents", "dimension_links"):
        assert attribute in loaded, f"{attribute} should be loaded by the profile"
    for omitted in ("created_by", "node"):
        assert omitted not in loaded
        with pytest.raises(InvalidRequestError):
            getattr(node.current, omitted)
    assert {"tags", "created_by", "owners"} <= set(inspect(node).dict)


@pytest.mark.asyncio
async def test_can_copy_without_loading(
    module__client_with_roads: AsyncClient,
    module__session: AsyncSession,
) -> None:
    """
    A revision is copied as loaded only when everything the copy reads is loaded.
    """
    factory = async_sessionmaker(bind=module__session.bind, expire_on_commit=False)

    async def load(name: str, options=None) -> Node:
        async with factory() as fresh:
            node = await Node.get_by_name(
                fresh,
                name,
                options=options,
                raise_if_not_exists=True,
            )
            assert node is not None
            return node

    # Loaded with the default profile: everything the copy reads is there.
    node = await load("default.repair_order")
    assert any(column.attributes for column in node.current.columns)
    assert can_copy_without_loading(node.current)

    # The response profile leaves required dimensions out.
    node = await load("default.repair_order", NodeOutput.response_load_options())
    assert not can_copy_without_loading(node.current)

    # An expired attribute of the revision, of a column, or of a column attribute.
    for expire in (
        lambda n: (n.current, ["columns"]),
        lambda n: (n.current.columns[0], ["attributes"]),
        lambda n: (
            next(c for c in n.current.columns if c.attributes).attributes[0],
            ["attribute_type"],
        ),
    ):
        async with factory() as fresh:
            loaded = await Node.get_by_name(
                fresh,
                "default.repair_order",
                raise_if_not_exists=True,
            )
            assert loaded is not None
            assert can_copy_without_loading(loaded.current)
            target, attributes = expire(loaded)
            fresh.expire(target, attributes)
            assert not can_copy_without_loading(loaded.current)
