"""
The SQL planner for ``current { availability }`` and ``current { requiredFilters }``:
the same output as the ORM path, served without falling back.
"""

from unittest import mock

import pytest
import pytest_asyncio
import sqlalchemy as sa
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.api.graphql import sql_planner
from datajunction_server.api.graphql.queries import nodes as nodes_queries
from datajunction_server.api.graphql.sql_planner import Decline
from datajunction_server.database.availabilitystate import (
    AvailabilityState,
    NodeAvailabilityState,
)
from datajunction_server.database.namespace import NodeNamespace
from datajunction_server.database.node import Node, NodeRevision

from .sql_planner_cubes_test import create_cube
from .sql_planner_test import (  # noqa: F401
    graphql,
    planned_and_orm,
    seeded,
    sql_planner as planner_switch,
)

# Cubes with their availability.
SHAPE_A = """
query Cubes($limit: Int, $after: String) {
  findNodesPaginated(nodeTypes: [CUBE], limit: $limit, after: $after) {
    pageInfo { hasNextPage endCursor }
    edges { node { name type current {
      displayName description status mode updatedAt availability { catalog table }
    } } }
  }
}
"""

# A namespace listing with tags, required filters, git info and owners.
SHAPE_B = """
query Nodes($limit: Int, $after: String, $namespace: String) {
  findNodesPaginated(
    nodeTypes: [METRIC, CUBE, SOURCE], limit: $limit, after: $after, namespace: $namespace
  ) {
    pageInfo { hasNextPage endCursor }
    edges { node {
      name type
      tags { name tagType displayName }
      current {
        displayName description status mode customMetadata
        requiredFilters { dimension }
      }
      gitInfo { branch defaultBranch }
      owners { username name }
    } }
  }
}
"""

# Cubes with git info and availability.
SHAPE_C = """
query Cubes($limit: Int, $after: String) {
  findNodesPaginated(nodeTypes: [CUBE], limit: $limit, after: $after) {
    pageInfo { hasNextPage endCursor }
    edges { node { name gitInfo { branch defaultBranch } current {
      status availability { table }
    } } }
  }
}
"""

EVERY_FIELD = """
query Nodes($limit: Int) {
  findNodesPaginated(limit: $limit) {
    edges { node { name type current {
      requiredFilters { dimension default }
      availability {
        catalog schema_ table validThroughTs url categoricalPartitions
        temporalPartitions minTemporalPartition maxTemporalPartition
      }
    } } }
  }
}
"""

FIND_NODES = """
query Nodes($limit: Int) {
  findNodes(limit: $limit) { name current { availability { table } requiredFilters { dimension } } }
}
"""


def revision_id(name: str):
    """The id of a node's current revision."""
    return (
        sa.select(NodeRevision.id)
        .join(
            Node,
            (Node.id == NodeRevision.node_id)
            & (NodeRevision.version == Node.current_version),
        )
        .where(Node.name == name)
        .scalar_subquery()
    )


async def make_available(session: AsyncSession, name: str, **values) -> int:
    """Give a node's current revision an availability state; return its id."""
    state = AvailabilityState(
        **{
            "catalog": "prod",
            "schema_": "analytics",
            "table": f"{name.split('.')[-1]}_tbl",
            "valid_through_ts": 1_700_000_000_000,
            "url": None,
            "categorical_partitions": [],
            "temporal_partitions": ["dateint"],
            "min_temporal_partition": ["20240101"],
            "max_temporal_partition": ["20240131"],
            "partitions": [],
            **values,
        },
    )
    session.add(state)
    await session.flush()
    await session.execute(
        sa.insert(NodeAvailabilityState).values(
            availability_id=state.id,
            node_id=revision_id(name),
        ),
    )
    return state.id


@pytest_asyncio.fixture
async def data(seeded: AsyncClient, session: AsyncSession):  # noqa: F811
    """Cubes with and without availability; metrics, and others, with and without required filters."""
    client = seeded
    namespace = (
        await session.execute(
            sa.select(NodeNamespace).where(NodeNamespace.namespace == "default"),
        )
    ).scalar_one()
    repo = namespace.github_repo_path
    namespace.github_repo_path = None  # git-managed namespaces reject edits
    await session.commit()
    for name, metrics in (
        ("default.cube_a", 1),
        ("default.cube_b", 2),
        ("default.cube_c", 3),
        ("default.cube_bare", 1),
    ):
        await create_cube(client, name, metrics, 1)
    namespace = (
        await session.execute(
            sa.select(NodeNamespace).where(NodeNamespace.namespace == "default"),
        )
    ).scalar_one()
    namespace.github_repo_path = repo
    await session.commit()

    await make_available(session, "default.cube_a")
    await make_available(
        session,
        "default.cube_b",
        schema_=None,
        url="http://example.com/b",
        categorical_partitions=["country"],
        temporal_partitions=["dateint", "hour"],
        min_temporal_partition=[],
        max_temporal_partition=None,
    )
    await make_available(session, "default.cube_c", catalog="other", table="c")
    # Also available: a metric and a source, to show nodes of other types are served too.
    await make_available(session, "default.num_repair_orders")
    await make_available(session, "default.repair_orders")

    filters = [{"dimension": ["default", "hard_hat", "country"]}]
    await session.execute(
        sa.update(NodeRevision)
        .where(NodeRevision.id == revision_id("default.num_repair_orders"))
        .values(
            required_filters=[
                *filters,
                {"dimension": ["default", "hard_hat", "state"], "default": "CA"},
            ],
        ),
    )
    await session.execute(
        sa.update(NodeRevision)
        .where(NodeRevision.id == revision_id("default.avg_repair_price"))
        .values(required_filters=[]),
    )
    # Non-metrics with required filters set: the resolver returns null for them.
    for name in ("default.repair_orders", "default.cube_a"):
        await session.execute(
            sa.update(NodeRevision)
            .where(NodeRevision.id == revision_id(name))
            .values(required_filters=filters),
        )
    await session.commit()
    session.expunge_all()
    return client


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query,variables",
    [
        (SHAPE_A, {"limit": 50}),
        (SHAPE_A, {"limit": 2}),
        (SHAPE_B, {"limit": 100, "namespace": "default"}),
        (SHAPE_B, {"limit": 100}),
        (SHAPE_C, {"limit": 50}),
        (EVERY_FIELD, {"limit": 500}),
        (FIND_NODES, {"limit": 500}),
    ],
)
async def test_availability_and_required_filters_match_orm(
    data: AsyncClient,
    query: str,
    variables: dict,
) -> None:
    """The planner serves each query shape with the ORM path's exact output."""
    orm, planned, served = await planned_and_orm(data, query, variables)
    assert served
    assert planned == orm


@pytest.mark.asyncio
async def test_availability_output_is_not_trivial(data: AsyncClient) -> None:
    """The data covers every case, and no node's availability leaks to another."""
    orm, planned, served = await planned_and_orm(data, EVERY_FIELD, {"limit": 500})
    assert served
    nodes = {
        e["node"]["name"]: e["node"]["current"]
        for e in planned["data"]["findNodesPaginated"]["edges"]
    }
    tables = {
        n: c["availability"] and c["availability"]["table"] for n, c in nodes.items()
    }
    assert tables["default.cube_a"] == "cube_a_tbl"
    assert tables["default.cube_b"] == "cube_b_tbl"
    assert tables["default.cube_c"] == "c"
    assert tables["default.cube_bare"] is None
    assert tables["default.num_repair_orders"] == "num_repair_orders_tbl"
    assert tables["default.repair_orders"] == "repair_orders_tbl"
    assert tables["default.hard_hat"] is None
    assert sum(t is not None for t in tables.values()) == 5
    assert nodes["default.cube_b"]["availability"] == {
        "catalog": "prod",
        "schema_": None,
        "table": "cube_b_tbl",
        "validThroughTs": 1_700_000_000_000,
        "url": "http://example.com/b",
        "categoricalPartitions": ["country"],
        "temporalPartitions": ["dateint", "hour"],
        "minTemporalPartition": [],
        "maxTemporalPartition": None,
    }
    assert nodes["default.num_repair_orders"]["requiredFilters"] == [
        {"dimension": ["default", "hard_hat", "country"], "default": None},
        {"dimension": ["default", "hard_hat", "state"], "default": "CA"},
    ]
    assert nodes["default.avg_repair_price"]["requiredFilters"] == []
    assert nodes["default.total_repair_cost"]["requiredFilters"] is None  # unset
    # Required filters on a source or a cube are not reported.
    assert nodes["default.repair_orders"]["requiredFilters"] is None
    assert nodes["default.cube_a"]["requiredFilters"] is None
    assert planned == orm


@pytest.mark.asyncio
async def test_partitions_are_declined(data: AsyncClient) -> None:
    """The partition list is not a plain scalar, so selecting it uses the ORM path."""
    query = "{ findNodes(limit: 5) { name current { availability { partitions { value } } } } }"
    with planner_switch(False):
        expected = await graphql(data, query)
    with (
        planner_switch(True),
        mock.patch.object(
            nodes_queries,
            "find_nodes_by",
            wraps=nodes_queries.find_nodes_by,
        ) as orm_path,
    ):
        actual = await graphql(data, query)
    assert orm_path.call_count == 1
    assert actual == expected


@pytest.mark.asyncio
async def test_unsupported_availability_subfield_is_declined(
    data: AsyncClient,
) -> None:
    """A selection the planner has no declaration for falls back, with the ORM's answer."""
    query = (
        "{ findNodes(limit: 5) { name current { availability { table __typename } } } }"
    )
    with planner_switch(False):
        expected = await graphql(data, query)
    with (
        planner_switch(True),
        mock.patch.object(
            nodes_queries,
            "find_nodes_by",
            wraps=nodes_queries.find_nodes_by,
        ) as orm_path,
    ):
        actual = await graphql(data, query)
    assert orm_path.call_count == 1
    assert actual == expected


@pytest.mark.asyncio
async def test_two_association_rows_fall_back_to_the_orm(
    data: AsyncClient,
    session: AsyncSession,
) -> None:
    """With several availability rows the ORM's pick is unordered, so the planner declines."""
    await make_available(session, "default.cube_a", table="second")
    await session.commit()
    session.expunge_all()
    orm, planned, served = await planned_and_orm(data, SHAPE_A, {"limit": 50})
    assert not served
    assert planned == orm


@pytest.mark.asyncio
async def test_availability_with_partitions_falls_back_to_the_orm(
    data: AsyncClient,
    session: AsyncSession,
) -> None:
    """Partition entries are not read correctly by the resolver; the ORM path answers."""
    await make_available(
        session,
        "default.cube_bare",
        partitions=[{"value": ["US"], "valid_through_ts": 5}],
    )
    await session.commit()
    session.expunge_all()
    with planner_switch(False):
        expected = await graphql(data, SHAPE_C, {"limit": 50})
    with (
        planner_switch(True),
        mock.patch.object(
            nodes_queries,
            "find_nodes_by",
            wraps=nodes_queries.find_nodes_by,
        ) as orm_path,
    ):
        actual = await graphql(data, SHAPE_C, {"limit": 50})
    assert orm_path.call_count == 1
    assert actual == expected
    assert expected["errors"]  # the ORM path's answer, whatever it is


def test_ambiguous_availability_check() -> None:
    """The row-count guard accepts exactly one association row."""
    sql_planner._check_one_availability({"_matches": 1, "partitions": []})
    with pytest.raises(Decline):
        sql_planner._check_one_availability({"_matches": 2, "partitions": []})
    with pytest.raises(Decline):
        sql_planner._check_one_availability({"_matches": 1, "partitions": [{}]})


def test_availability_joined_through_the_association_table() -> None:
    """One outer join through ``nodeavailabilitystate``, keyed on the revision."""
    from strawberry.types.nodes import SelectedField

    def field(name, *selections):
        return SelectedField(
            name=name,
            directives={},
            arguments={},
            selections=list(selections),
        )

    root = field("findNodes", field("current", field("availability", field("table"))))
    plan = sql_planner.plan_page(mock.Mock(selected_fields=[root]), connection=False)
    sql = str(plan.main_statement(limit=5).compile())
    assert "LEFT OUTER JOIN" in sql
    assert "nodeavailabilitystate.node_id = noderevision.id" in sql.replace(
        "availability_pick",
        "nodeavailabilitystate",
    )
    assert "availabilitystate.id = availability_pick.availability_id" in sql


def test_availability_defaults_cover_what_the_resolver_reads() -> None:
    """Unselected availability fields default, so the resolver can read all of them."""
    assert set(sql_planner.AVAILABILITY.defaults) == set(
        sql_planner.AVAILABILITY_FIELDS,
    )
    assert "_matches" not in sql_planner.AVAILABILITY.defaults
