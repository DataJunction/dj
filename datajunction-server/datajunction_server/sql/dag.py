"""
DAG related functions.
"""

import functools
import itertools
import logging
import time
from collections import namedtuple
from dataclasses import dataclass, field
from typing import cast

from sqlalchemy import (
    and_,
    bindparam,
    func,
    literal,
    or_,
    select,
    text,
    true,
    union_all,
)
from sqlalchemy.dialects.postgresql import array
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import (
    aliased,
    joinedload,
    load_only,
    noload,
    raiseload,
    selectinload,
)
from sqlalchemy.sql.base import ExecutableOption
from sqlalchemy.sql.operators import is_

from datajunction_server.database.attributetype import ColumnAttribute
from datajunction_server.database.column import Column
from datajunction_server.database.dimensionlink import DimensionLink
from datajunction_server.database.node import (
    CubeRelationship,
    Node,
    NodeRelationship,
    NodeRevision,
    RequiredDimension,
)
from datajunction_server.errors import DJGraphCycleException
from datajunction_server.models.attribute import ColumnAttributes
from datajunction_server.models.node import DimensionAttributeOutput
from datajunction_server.models.node_type import (
    DimensionDAGEdge,
    NodeNameVersion,
    NodeType,
    NodeTypeDisplay,
)
from datajunction_server.utils import SEPARATOR, get_settings, refresh_if_needed

logger = logging.getLogger(__name__)
settings = get_settings()


def _dag_timed(operation: str):
    """
    Local timing decorator for DAG traversal functions.

    Uses a lazy import of ``get_metrics_provider`` to avoid the circular
    dependency that arises when ``dag.py`` imports ``instrumentation.provider``
    at module level (database → models → dag creates a cycle).
    """

    def decorator(fn):
        @functools.wraps(fn)
        async def wrapper(*args, **kwargs):
            _start = time.monotonic()
            try:
                return await fn(*args, **kwargs)
            finally:
                from datajunction_server.instrumentation.provider import (
                    get_metrics_provider,
                )

                get_metrics_provider().timer(
                    "dj.dag.traversal_ms",
                    (time.monotonic() - _start) * 1000,
                    {"operation": operation},
                )

        return wrapper

    return decorator


# State during BFS traversal of the dimensions DAG in _walk_dimension_graph.
# start_id:   ID of the Node the walk began from
# node_id:    ID of the current Node (not NodeRevision)
# node_name:  name of the current node (used to build edge labels)
# path_edges: list of edge labels like "A.b_id" or "A.role_name" accumulated so far
# role_path:  accumulated "role_a->role_b" string for the name suffix (empty if no roles)
# visited:    frozenset of node_ids already seen (cycle prevention)
DimBFSState = namedtuple(
    "DimBFSState",
    ["start_id", "node_id", "node_name", "path_edges", "role_path", "visited"],
)


def _node_output_options():
    """
    Statement options to retrieve all NodeOutput objects in one query
    """
    return [
        selectinload(Node.current).options(
            selectinload(NodeRevision.columns).options(
                selectinload(Column.attributes).joinedload(
                    ColumnAttribute.attribute_type,
                ),
                selectinload(Column.dimension),
                selectinload(Column.partition),
            ),
            selectinload(NodeRevision.catalog),
            selectinload(NodeRevision.parents),
            selectinload(NodeRevision.dimension_links).options(
                selectinload(DimensionLink.dimension).options(
                    selectinload(Node.current),
                ),
            ),
        ),
        selectinload(Node.tags),
        selectinload(Node.owners),
    ]


def dag_listing_options():
    """
    Statement options to load nodes only to serialize them as ``DAGNodeOutput``.

    Leaner than ``_node_output_options``: the output reads parents and
    dimension-link targets by name only, so their current revisions, tags and
    creators are not loaded (and raise if touched), nor are a revision's own
    creator or node, which the output does not read. A node's creator is joined
    into the node query. For read-only listings; not for nodes that are passed on
    to code walking their parents or links.
    """
    name_only = (
        raiseload(Node.current),
        raiseload(Node.tags),
        raiseload(Node.created_by),
    )
    return [
        selectinload(Node.current).options(
            raiseload(NodeRevision.created_by),
            raiseload(NodeRevision.node),
            selectinload(NodeRevision.columns).options(
                selectinload(Column.attributes).joinedload(
                    ColumnAttribute.attribute_type,
                ),
                selectinload(Column.dimension).options(*name_only),
                selectinload(Column.partition),
            ),
            selectinload(NodeRevision.catalog),
            selectinload(NodeRevision.parents).options(*name_only),
            selectinload(NodeRevision.dimension_links).options(
                selectinload(DimensionLink.dimension).options(*name_only),
            ),
        ),
        selectinload(Node.tags),
        joinedload(Node.created_by),
        selectinload(Node.owners),
    ]


def _dimension_graph_node_options():
    """
    Statement options for ``get_dimension_nodes``, covering only the display
    names and column attributes that ``get_dimension_attributes`` reads.
    """
    return [
        noload(Node.created_by),
        noload(Node.tags),
        selectinload(Node.current).options(
            noload(NodeRevision.created_by),
            noload(NodeRevision.node),
            noload(NodeRevision.catalog),
            selectinload(NodeRevision.columns).options(
                selectinload(Column.attributes).joinedload(
                    ColumnAttribute.attribute_type,
                ),
                noload(Column.dimension),
                noload(Column.partition),
            ),
        ),
    ]


@_dag_timed("get_downstream_nodes")
async def get_downstream_nodes(
    session: AsyncSession,
    node_name: str,
    node_type: NodeType | None = None,
    include_deactivated: bool = True,
    include_cubes: bool = True,
    depth: int = -1,
    options: list[ExecutableOption] | None = None,
) -> list[Node]:
    """
    Gets all downstream children of the given node, filterable by node type.

    Uses layered BFS over the noderelationship table — one raw SQL query per depth level —
    collecting node IDs cheaply, then loading all matched nodes in a single batched query
    with the caller-supplied options. This avoids the Postgres recursive CTE materialization
    overhead on wide/deep graphs and the per-node ORM queries of the old BFS fallback.
    """
    result_options = options if options is not None else _node_output_options()

    # Only the id is needed; selecting it avoids loading the node's relationships.
    node_id = (
        await session.execute(
            select(Node.id).where(
                Node.name == node_name,
                is_(Node.deactivated_at, None),
            ),
        )
    ).scalar_one_or_none()
    if node_id is None:
        return []

    visited: set[int] = {node_id}
    frontier: list[int] = [node_id]
    current_depth = 0

    deactivated_filter = (
        "AND n.deactivated_at IS NULL" if not include_deactivated else ""
    )
    cube_filter = "AND nr.type != 'CUBE'::nodetype" if not include_cubes else ""

    while frontier and (depth == -1 or current_depth < depth):
        rows = await session.execute(
            text(f"""
                SELECT DISTINCT n.id
                FROM noderelationship rel
                JOIN noderevision nr ON rel.child_id = nr.id
                JOIN node n ON n.id = nr.node_id
                    AND n.current_version = nr.version
                WHERE rel.parent_id IN :parent_ids
                  {deactivated_filter}
                  {cube_filter}
            """).bindparams(bindparam("parent_ids", expanding=True)),
            {"parent_ids": frontier},
        )
        child_ids = [r[0] for r in rows if r[0] not in visited]
        if not child_ids:
            break
        visited.update(child_ids)
        frontier = child_ids
        current_depth += 1

        if len(visited) >= settings.node_list_max:
            logger.warning(
                "get_downstream_nodes: hit node_list_max (%d) at depth %d for %s",
                settings.node_list_max,
                current_depth,
                node_name,
            )
            break

    all_downstream_ids = visited - {node_id}
    if not all_downstream_ids:
        return []

    results = (
        (
            await session.execute(
                select(Node)
                .where(Node.id.in_(all_downstream_ids))
                .options(*result_options),
            )
        )
        .unique()
        .scalars()
        .all()
    )

    filtered = [
        n
        for n in results
        if (node_type is None or n.type == node_type)
        and (include_deactivated or n.deactivated_at is None)
    ]
    return filtered[: settings.node_list_max]


@_dag_timed("get_upstream_nodes")
async def get_upstream_nodes(
    session: AsyncSession,
    node_name: str | list[str],
    node_type: NodeType | None = None,
    include_deactivated: bool = True,
    options: list | None = None,
) -> list[Node]:
    """
    Gets all upstreams of the given node(s), filterable by node type.

    Uses layered BFS over noderelationship — one raw SQL query per depth level —
    collecting parent node IDs cheaply, then loading all matched nodes in a single
    batched query with the caller-supplied options.
    """
    node_names = [node_name] if isinstance(node_name, str) else node_name
    result_options = options if options is not None else _node_output_options()

    nodes = await Node.get_by_names(
        session,
        node_names,
        options=[joinedload(Node.current)],
    )
    if not nodes:
        return []  # pragma: no cover

    starting_node_ids = {n.id for n in nodes}
    visited: set[int] = set(starting_node_ids)
    frontier: list[int] = list(starting_node_ids)

    deactivated_filter = (
        "AND parent_n.deactivated_at IS NULL" if not include_deactivated else ""
    )

    while frontier:  # pragma: no branch
        rows = await session.execute(
            text(f"""
                SELECT DISTINCT parent_n.id
                FROM node child_n
                JOIN noderevision child_nr
                    ON child_n.id = child_nr.node_id
                    AND child_n.current_version = child_nr.version
                JOIN noderelationship rel ON rel.child_id = child_nr.id
                JOIN node parent_n ON parent_n.id = rel.parent_id
                WHERE child_n.id IN :frontier_ids
                {deactivated_filter}
            """).bindparams(bindparam("frontier_ids", expanding=True)),
            {"frontier_ids": frontier},
        )
        parent_ids = [r[0] for r in rows if r[0] not in visited]
        if not parent_ids:
            break
        visited.update(parent_ids)
        frontier = parent_ids

    all_upstream_ids = visited - starting_node_ids
    if not all_upstream_ids:
        return []

    results = (
        (
            await session.execute(
                select(Node)
                .where(Node.id.in_(all_upstream_ids))
                .order_by(Node.name)
                .options(*result_options),
            )
        )
        .unique()
        .scalars()
        .all()
    )

    return [n for n in results if node_type is None or n.type == node_type]


async def build_reference_link(
    session: AsyncSession,
    col: Column,
    path: list[str],
    role: list[str] | None = None,
    dimension_node: Node | None = None,
) -> DimensionAttributeOutput | None:
    """
    Builds a reference link dimension attribute output for a column.

    ``dimension_node`` must already have ``current.columns`` loaded. Passing it
    skips the refresh chain, which is what callers in a loop should do.
    """
    if not (col.dimension_id and col.dimension_column):
        return None  # pragma: no cover
    if dimension_node is None:
        await session.refresh(col, ["dimension"])
        dimension_node = col.dimension
        await session.refresh(dimension_node, ["current"])
        await session.refresh(dimension_node.current, ["columns"])

    dim_cols = dimension_node.current.columns
    if dim_col := next(
        (dc for dc in dim_cols if dc.name == col.dimension_column),
        None,
    ):
        return DimensionAttributeOutput(
            name=f"{dimension_node.name}.{col.dimension_column}"
            + (f"[{'->'.join(role)}]" if role else ""),
            node_name=dimension_node.name,
            node_display_name=dimension_node.current.display_name,
            column_display_name=dim_col.display_name,
            properties=dim_col.attribute_names(),
            type=str(col.type),
            path=path,
        )
    return None  # pragma: no cover


async def get_dimension_attributes(
    session: AsyncSession,
    node_name: str,
    include_deactivated: bool = True,
    depth: int = 30,
):
    """
    Get all dimension attributes for a given node. `depth` bounds how many
    dimension link hops are traversed from the node.
    """
    node = cast(
        Node,
        await Node.get_by_name(
            session,
            node_name,
            options=[
                joinedload(Node.current).options(
                    selectinload(NodeRevision.columns).options(
                        selectinload(Column.attributes).joinedload(
                            ColumnAttribute.attribute_type,
                        ),
                    ),
                ),
            ],
            raise_if_not_exists=True,
        ),
    )
    if node.type == NodeType.METRIC:
        # For metrics, check if it's a base metric (parent is non-metric) or
        # derived metric (parent is another metric)
        await refresh_if_needed(session, node.current, ["parents"])

        # Categorize parents: metric (derived), fact/transform (base), or dimension
        # (metric defined directly on a dimension node).
        metric_parents = [p for p in node.current.parents if p.type == NodeType.METRIC]
        non_metric_parents = [
            p
            for p in node.current.parents
            if p.type not in (NodeType.METRIC, NodeType.DIMENSION)
        ]
        dimension_parents = [
            p for p in node.current.parents if p.type == NodeType.DIMENSION
        ]

        if metric_parents:
            # Derived metric - use get_dimensions which handles intersection
            dimensions = cast(
                list[DimensionAttributeOutput],
                await get_dimensions(
                    session,
                    node,
                    with_attributes=True,
                    depth=depth,
                ),
            )
            # Prepend the metric's name to each dimension's path
            for dim in dimensions:
                dim.path = [node_name] + dim.path
            return dimensions
        elif non_metric_parents:
            # Base metric - use the first non-metric parent (fact/transform)
            await refresh_if_needed(session, non_metric_parents[0], ["current"])
            node = non_metric_parents[0]
        elif dimension_parents:
            # Base metric defined directly on a dimension node - inherit that
            # dimension node's own attributes and linked dimensions.
            await refresh_if_needed(session, dimension_parents[0], ["current"])
            node = dimension_parents[0]
        else:
            # No valid parents found
            return []  # pragma: no cover

    # Discover all dimension nodes in the given node's dimensions graph
    dimension_nodes_and_paths = await get_dimension_nodes(
        session,
        node,
        include_deactivated,
        depth,
    )
    dimensions_map = {dim.id: dim for dim, _, _ in dimension_nodes_and_paths}

    # Collect the columns that reference a dimension, then resolve them in one
    # batch rather than a refresh per column.
    await refresh_if_needed(session, node.current, ["columns"])
    candidate_columns: list[tuple[Column, list[str], list[str] | None]] = []
    for col in node.current.columns:
        await refresh_if_needed(session, col, ["dimension_id", "dimension_column"])
        if col.dimension_id and col.dimension_column:
            candidate_columns.append((col, [f"{node.name}.{col.name}"], None))
    for dimension_node, path, role in dimension_nodes_and_paths:
        await refresh_if_needed(session, dimension_node.current, ["columns"])
        for col in dimension_node.current.columns:
            await refresh_if_needed(session, col, ["dimension_id", "dimension_column"])
            if col.dimension_id and col.dimension_column:
                join_path = (
                    [node.name] if dimension_node.name != node.name else []
                ) + [dimensions_map[int(node_id)].name for node_id in path]
                candidate_columns.append((col, join_path, role))

    referenced_dimension_ids = {
        col.dimension_id for col, _, _ in candidate_columns if col.dimension_id
    }
    dimension_nodes_by_id: dict[int, Node] = {}
    if referenced_dimension_ids:
        referenced_dimension_nodes = (
            (
                await session.execute(
                    select(Node)
                    .where(Node.id.in_(referenced_dimension_ids))
                    .options(*_dimension_graph_node_options()),
                )
            )
            .unique()
            .scalars()
            .all()
        )
        dimension_nodes_by_id = {n.id: n for n in referenced_dimension_nodes}

    reference_links = []
    for col, ref_path, role in candidate_columns:
        if ref_link := await build_reference_link(
            session,
            col,
            ref_path,
            role,
            dimension_node=dimension_nodes_by_id.get(col.dimension_id),
        ):
            reference_links.append(ref_link)

    # Build all dimension attributes from the dimension nodes in the graph
    graph_dimensions = [
        DimensionAttributeOutput(
            name=f"{dim.name}.{col.name}" + (f"[{'->'.join(role)}]" if role else ""),
            node_name=dim.name,
            node_display_name=dim.current.display_name,
            column_display_name=col.display_name,
            properties=col.attribute_names(),
            type=str(col.type),
            path=[node_name] + [dimensions_map[int(node_id)].name for node_id in path],
        )
        for dim, path, role in dimension_nodes_and_paths
        for col in dim.current.columns
    ]

    # Build all local dimension attributes from the original node
    local_dimensions = [
        DimensionAttributeOutput(
            name=f"{node.name}.{col.name}",
            node_name=node.name,
            node_display_name=node.current.display_name,
            column_display_name=col.display_name,
            properties=col.attribute_names(),
            type=str(col.type),
            path=[],
        )
        for col in node.current.columns
    ]
    local_dimensions = [
        dim
        for dim in local_dimensions
        if "primary_key" in (dim.properties or [])
        or "dimension" in (dim.properties or [])
        or node.type == NodeType.DIMENSION
    ]
    return reference_links + graph_dimensions + local_dimensions


async def get_dimension_nodes(
    session: AsyncSession,
    node: Node,
    include_deactivated: bool = True,
    depth: int = 30,
) -> list[tuple[Node, list[str], list[str] | None]]:
    """
    Discovers all dimension nodes in the given node's dimensions graph using a recursive
    CTE query to build out the dimension links. The traversal stops once `join_path`
    reaches `depth` hops from the starting node.
    """
    dag = (
        (
            select(
                DimensionLink.node_revision_id,
                NodeRevision.id,
                NodeRevision.node_id,
                array([NodeRevision.node_id]).label("join_path"),  # start path
                array([DimensionLink.role]).label("role"),
                literal(1).label("level"),
            )
            .where(DimensionLink.node_revision_id == node.current.id)
            .join(Node, DimensionLink.dimension_id == Node.id)
            .join(
                NodeRevision,
                (Node.id == NodeRevision.node_id)
                & (Node.current_version == NodeRevision.version),
            )
        )
        .cte("dimensions", recursive=True)
        .suffix_with(
            "CYCLE node_id SET is_cycle USING path",
        )
    )

    paths = dag.union_all(
        select(
            dag.c.node_revision_id,
            NodeRevision.id,
            NodeRevision.node_id,
            func.array_cat(dag.c.join_path, array([NodeRevision.node_id])).label(
                "join_path",
            ),
            func.array_cat(dag.c.role, array([DimensionLink.role])).label("role"),
            (dag.c.level + 1).label("level"),
        )
        .join(DimensionLink, dag.c.id == DimensionLink.node_revision_id)
        .join(Node, DimensionLink.dimension_id == Node.id)
        .join(
            NodeRevision,
            (Node.id == NodeRevision.node_id)
            & (Node.current_version == NodeRevision.version),
        )
        .where(dag.c.level < depth),
    )

    node_selector = select(Node, paths.c.join_path, paths.c.role)
    if not include_deactivated:
        node_selector = node_selector.where(  # pragma: no cover
            is_(Node.deactivated_at, None),
        )
    statement = (
        node_selector.join(paths, paths.c.node_id == Node.id)
        .join(
            NodeRevision,
            (Node.current_version == NodeRevision.version)
            & (Node.id == NodeRevision.node_id),
        )
        .options(*_dimension_graph_node_options())
    )
    return [
        (node, path, [r for r in role if r])
        for node, path, role in (await session.execute(statement)).all()
    ]


@_dag_timed("get_dimensions_dag")
async def get_dimensions_dag(
    session: AsyncSession,
    node_revision: "NodeRevision | NodeRevisionRef",
    with_attributes: bool = True,
    depth: int = 30,
) -> list[DimensionAttributeOutput | Node]:
    """
    Gets the dimensions graph of the given node revision using layered BFS raw SQL queries.
    This graph is split out into dimension attributes or dimension nodes depending on the
    `with_attributes` flag.

    Replaces the former recursive CTE approach with an iterative BFS that issues one
    batched query per graph depth, avoiding Postgres recursive-CTE materialization overhead
    on wide/deep graphs.
    """
    return await _get_dimensions_dag_bfs(
        session,
        node_revision,
        with_attributes,
        depth,
    )


async def _get_dimensions_dag_bfs(
    session: AsyncSession,
    node_revision: "NodeRevision | NodeRevisionRef",
    with_attributes: bool = True,
    depth: int = 30,
) -> list[DimensionAttributeOutput | Node]:
    """
    Dimensions graph of one node revision, as attributes or as dimension Nodes.
    """
    discovered = (await _walk_dimension_graph(session, [node_revision], depth))[
        node_revision.node_id
    ]
    if not with_attributes:
        # Return dimension Node objects via ORM
        if not discovered:
            return []
        discovered_names = list({name for (name, _) in discovered.values()})
        result = await session.execute(
            select(Node)
            .where(Node.name.in_(discovered_names))
            .options(*_node_output_options()),
        )
        return result.unique().scalars().all()
    return (
        await _dimension_attributes(
            session,
            [node_revision],
            {node_revision.node_id: discovered},
        )
    )[node_revision.node_id]


@_dag_timed("get_dimensions_dag_many")
async def get_dimensions_dag_many(
    session: AsyncSession,
    node_revisions: "list[NodeRevision | NodeRevisionRef]",
    depth: int = 30,
) -> dict[int, list[DimensionAttributeOutput]]:
    """
    Dimension attributes of several node revisions, keyed by node id, with each
    query shared across all of them.
    """
    revisions = list(
        {revision.node_id: revision for revision in node_revisions}.values(),
    )
    if not revisions:  # pragma: no cover
        return {}
    discovered = await _walk_dimension_graph(session, revisions, depth)
    return await _dimension_attributes(session, revisions, discovered)


async def _walk_dimension_graph(
    session: AsyncSession,
    revisions: "list[NodeRevision | NodeRevisionRef]",
    depth: int,
) -> dict[int, dict[tuple[int, str], tuple[str, list[str]]]]:
    """
    Layered BFS over the dimension links of every starting revision at once.

    Each layer is one query for all starting nodes. Depth 0 follows BOTH
    DimensionLink edges AND Column->dimension edges; depth 1+ follows
    DimensionLink edges only.

    Returns, per starting node id, (node_id, role_path) -> (node_name, path_edges).
    The path edges are each of the form ``"from_node_name"`` (DimensionLink, no
    role), ``"from_node_name.role"`` (DimensionLink with role), or
    ``"from_node_name.col_name"`` (Column->dim edge). The same node reached via
    different role paths is a separate entry.
    """
    discovered: dict[int, dict[tuple[int, str], tuple[str, list[str]]]] = {
        revision.node_id: {} for revision in revisions
    }
    frontier: list[DimBFSState] = [
        DimBFSState(
            start_id=revision.node_id,
            node_id=revision.node_id,
            node_name=revision.name,
            path_edges=[],
            role_path="",
            visited=frozenset([revision.node_id]),
        )
        for revision in revisions
    ]

    for current_depth in range(depth + 1):
        if not frontier:
            break

        # Group frontier items by node_id so we issue one query per layer
        frontier_by_node: dict[int, list[DimBFSState]] = {}
        for item in frontier:
            frontier_by_node.setdefault(item.node_id, []).append(item)

        if current_depth == 0:
            # col_name is NULL for DimensionLink rows, non-NULL for Column->dim rows.
            expand_query = text("""
                SELECT from_node_id, to_node_id, to_node_name, link_role, col_name FROM (
                    SELECT
                        nr.node_id AS from_node_id,
                        n.id       AS to_node_id,
                        n.name     AS to_node_name,
                        COALESCE(dl.role, '') AS link_role,
                        NULL       AS col_name
                    FROM noderevision nr
                    JOIN dimensionlink dl ON dl.node_revision_id = nr.id
                    JOIN node n ON dl.dimension_id = n.id AND n.deactivated_at IS NULL
                    WHERE nr.id IN :node_revision_ids
                    UNION ALL
                    SELECT
                        nr2.node_id AS from_node_id,
                        n2.id       AS to_node_id,
                        n2.name     AS to_node_name,
                        ''          AS link_role,
                        c.name      AS col_name
                    FROM noderevision nr2
                    JOIN "column" c ON c.node_revision_id = nr2.id
                    JOIN node n2 ON c.dimension_id = n2.id AND n2.deactivated_at IS NULL
                    WHERE nr2.id IN :node_revision_ids
                      AND c.dimension_id IS NOT NULL
                ) edges
            """).bindparams(bindparam("node_revision_ids", expanding=True))
            rows_result = await session.execute(
                expand_query,
                {"node_revision_ids": [revision.id for revision in revisions]},
            )
        else:
            # Depth 1+: expand via DimensionLink only (col_name always NULL)
            expand_query = text("""
                SELECT
                    nr.node_id   AS from_node_id,
                    n.id         AS to_node_id,
                    n.name       AS to_node_name,
                    COALESCE(dl.role, '') AS link_role,
                    NULL         AS col_name
                FROM noderevision nr
                JOIN dimensionlink dl ON dl.node_revision_id = nr.id
                JOIN node n ON dl.dimension_id = n.id AND n.deactivated_at IS NULL
                WHERE nr.node_id IN :node_ids
                  AND nr.version = (
                      SELECT current_version FROM node WHERE id = nr.node_id
                  )
            """).bindparams(bindparam("node_ids", expanding=True))
            rows_result = await session.execute(
                expand_query,
                {"node_ids": list(frontier_by_node)},
            )

        new_frontier: list[DimBFSState] = []
        for row in rows_result.fetchall():
            for item in frontier_by_node.get(row.from_node_id, []):
                if row.to_node_id in item.visited:
                    continue  # cycle prevention

                # Build role_path (same logic as find_join_paths_batch)
                link_role = row.link_role or ""
                if not item.role_path and not link_role:
                    new_role_path = ""
                elif not item.role_path:
                    new_role_path = link_role
                elif not link_role:
                    new_role_path = item.role_path
                else:
                    new_role_path = item.role_path + "->" + link_role

                # Build edge label matching the old CTE's join_path format
                col_name = row.col_name
                if col_name is not None:
                    edge_label = f"{item.node_name}.{col_name}"
                elif link_role:
                    edge_label = f"{item.node_name}.{link_role}"
                else:
                    edge_label = item.node_name

                new_path_edges = item.path_edges + [edge_label]
                disc_key = (row.to_node_id, new_role_path)

                # Record path for this (node, role_path) combination.
                # Skip if already recorded to avoid re-exploring identical states.
                if disc_key not in discovered[item.start_id]:
                    discovered[item.start_id][disc_key] = (
                        row.to_node_name,
                        new_path_edges,
                    )
                    new_frontier.append(
                        DimBFSState(
                            start_id=item.start_id,
                            node_id=row.to_node_id,
                            node_name=row.to_node_name,
                            path_edges=new_path_edges,
                            role_path=new_role_path,
                            visited=item.visited | frozenset([row.to_node_id]),
                        ),
                    )

        frontier = new_frontier

    return discovered


async def _dimension_attributes(
    session: AsyncSession,
    revisions: "list[NodeRevision | NodeRevisionRef]",
    discovered: dict[int, dict[tuple[int, str], tuple[str, list[str]]]],
) -> dict[int, list[DimensionAttributeOutput]]:
    """
    Dimension attributes for each starting revision, from what the walk found.
    One query reads the columns of every dimension node reached, and one reads
    the starting revisions' own columns.
    """
    is_sqlite = session.bind.dialect.name == "sqlite"
    agg_fn = "group_concat(at.name, ',')" if is_sqlite else "string_agg(at.name, ',')"

    # node_name -> list of (col_name, col_type, attribute_types_csv, col_display_name)
    dim_columns: dict[str, list[tuple[str, str, str | None, str | None]]] = {}
    dim_display_names: dict[str, str] = {}

    discovered_names = list(
        {name for found in discovered.values() for (name, _) in found.values()},
    )
    if discovered_names:
        dim_col_query = text(f"""
            SELECT
                n.name          AS node_name,
                nr.display_name AS node_display_name,
                c.name          AS col_name,
                c.display_name  AS col_display_name,
                CAST(c.type AS TEXT) AS col_type,
                {agg_fn}        AS attribute_types
            FROM node n
            JOIN noderevision nr
                ON nr.node_id = n.id AND nr.version = n.current_version
            JOIN "column" c ON c.node_revision_id = nr.id
            LEFT JOIN columnattribute ca ON ca.column_id = c.id
            LEFT JOIN attributetype at ON at.id = ca.attribute_type_id
            WHERE n.name IN :dim_names
            GROUP BY n.name, nr.display_name, c.name, c.display_name, c.type
        """).bindparams(bindparam("dim_names", expanding=True))

        dim_col_result = await session.execute(
            dim_col_query,
            {"dim_names": discovered_names},
        )
        for row in dim_col_result.fetchall():
            dim_columns.setdefault(row.node_name, []).append(
                (row.col_name, row.col_type, row.attribute_types, row.col_display_name),
            )
            dim_display_names[row.node_name] = row.node_display_name

    # Also fetch the columns of the starting revisions (for local dimension attrs)
    local_col_query = text(f"""
        SELECT
            nr.node_id      AS start_id,
            nr.display_name AS node_display_name,
            c.name          AS col_name,
            c.display_name  AS col_display_name,
            CAST(c.type AS TEXT) AS col_type,
            {agg_fn}        AS attribute_types
        FROM noderevision nr
        JOIN "column" c ON c.node_revision_id = nr.id
        LEFT JOIN columnattribute ca ON ca.column_id = c.id
        LEFT JOIN attributetype at ON at.id = ca.attribute_type_id
        WHERE nr.id IN :node_revision_ids
        GROUP BY nr.node_id, nr.display_name, c.name, c.display_name, c.type
    """).bindparams(bindparam("node_revision_ids", expanding=True))
    local_col_result = await session.execute(
        local_col_query,
        {"node_revision_ids": [revision.id for revision in revisions]},
    )
    local_display_names: dict[int, str] = {}
    local_columns: dict[int, list[tuple[str, str, str | None, str | None]]] = {}
    for row in local_col_result.fetchall():
        local_display_names[row.start_id] = row.node_display_name
        local_columns.setdefault(row.start_id, []).append(
            (row.col_name, row.col_type, row.attribute_types, row.col_display_name),
        )

    output: dict[int, list[DimensionAttributeOutput]] = {}
    for revision in revisions:
        results: list[DimensionAttributeOutput] = []

        # Columns from discovered dimension nodes
        for (_, role_path), (node_name, path_edges) in discovered[
            revision.node_id
        ].items():
            role_suffix = f"[{role_path}]" if role_path else ""
            node_display_name = dim_display_names.get(node_name, node_name)
            for (
                col_name,
                col_type,
                attribute_types,
                col_display_name,
            ) in dim_columns.get(node_name, []):
                attr_list = attribute_types.split(",") if attribute_types else []
                results.append(
                    DimensionAttributeOutput(
                        name=f"{node_name}.{col_name}{role_suffix}",
                        node_name=node_name,
                        node_display_name=node_display_name,
                        column_display_name=col_display_name,
                        properties=attr_list,
                        type=col_type,
                        path=list(path_edges),
                    ),
                )

        # Local columns on the starting node: only include if tagged dimension or
        # primary_key, or if the starting node itself is a dimension
        for col_name, col_type, attribute_types, col_display_name in local_columns.get(
            revision.node_id,
            [],
        ):
            attr_list = attribute_types.split(",") if attribute_types else []
            is_dim_attr = (
                ColumnAttributes.DIMENSION.value in attr_list
                or ColumnAttributes.PRIMARY_KEY.value in attr_list
            )
            if is_dim_attr or revision.type == NodeType.DIMENSION:
                results.append(
                    DimensionAttributeOutput(
                        name=f"{revision.name}.{col_name}",
                        node_name=revision.name,
                        node_display_name=local_display_names.get(
                            revision.node_id,
                            revision.name,
                        ),
                        column_display_name=col_display_name,
                        properties=attr_list,
                        type=col_type,
                        path=[],
                    ),
                )

        output[revision.node_id] = sorted(
            results,
            key=lambda x: (x.name, ",".join(x.path)),
        )
    return output


async def _get_current_revisions(
    session: AsyncSession,
    nodes: list[Node],
) -> dict[int, NodeRevision]:
    """
    Return the current revision of each node, keyed by node id, in one query.
    Loaded in full: callers later read these revisions from the session.
    """
    if not nodes:  # pragma: no cover
        return {}
    statement = (
        select(NodeRevision)
        .join(Node, NodeRevision.node_id == Node.id)
        .where(
            Node.id.in_([node.id for node in nodes]),
            NodeRevision.version == Node.current_version,
        )
    )
    revisions = (await session.execute(statement)).scalars().all()
    return {revision.node_id: revision for revision in revisions}


@dataclass(frozen=True)
class NodeRevisionRef:
    """The NodeRevision fields the dimension graph walk reads."""

    id: int
    node_id: int
    name: str
    type: NodeType


async def _get_current_revision_refs(
    session: AsyncSession,
    nodes: list[Node],
) -> dict[int, NodeRevisionRef]:
    """
    Return the walk fields of each node's current revision, keyed by node id,
    in one query. Nothing enters the session, so callers must not read the
    revisions from it afterwards.
    """
    statement = (
        select(
            NodeRevision.id,
            NodeRevision.node_id,
            NodeRevision.name,
            NodeRevision.type,
        )
        .join(Node, NodeRevision.node_id == Node.id)
        .where(
            Node.id.in_([node.id for node in nodes]),
            NodeRevision.version == Node.current_version,
        )
    )
    return {
        row.node_id: NodeRevisionRef(row.id, row.node_id, row.name, row.type)
        for row in (await session.execute(statement)).all()
    }


async def get_dimensions(
    session: AsyncSession,
    node: Node,
    with_attributes: bool = True,
    depth: int = 30,
) -> list[DimensionAttributeOutput | Node]:
    """
    Return all available dimensions for a given node.
    * Setting `attributes` to True will return a list of dimension attributes,
    * Setting `attributes` to False will return a list of dimension nodes

    For metrics, returns the intersection of dimensions available from
    all non-metric parents.
    """
    if node.type != NodeType.METRIC:
        node_revision = (await _get_current_revisions(session, [node]))[node.id]
        return await get_dimensions_dag(
            session,
            node_revision,
            with_attributes,
            depth=depth,
        )

    # For metrics, get ultimate non-metric parents
    # This handles both base metrics (returns immediate parents) and
    # derived metrics (returns base metrics' parents)
    ultimate_parents = await get_metric_parents(session, [node])

    if not ultimate_parents:
        return []  # pragma: no cover

    # Get dimensions for all ultimate parents
    all_dimensions: list[list[DimensionAttributeOutput]] = []
    for parent in ultimate_parents:
        node_revision = (await _get_current_revisions(session, [parent]))[parent.id]
        parent_dims = await get_dimensions_dag(
            session,
            node_revision,
            with_attributes,
            depth=depth,
        )
        all_dimensions.append(parent_dims)

    return _intersect_parent_dimensions(all_dimensions)


def _intersect_parent_dimensions(
    all_dimensions: list[list[DimensionAttributeOutput]],
) -> list[DimensionAttributeOutput]:
    """
    Keep the dimensions that every parent offers, taken from the first parent.
    """
    if not all_dimensions:
        return []

    if len(all_dimensions) == 1:
        return all_dimensions[0]

    # Find intersection by dimension name
    common_names = {d.name for d in all_dimensions[0]}
    for dims in all_dimensions[1:]:
        common_names &= {d.name for d in dims}

    # Return dimensions from first parent that are in the intersection
    return sorted(
        [d for d in all_dimensions[0] if d.name in common_names],
        key=lambda x: (x.name, ",".join(x.path)),
    )


async def get_metrics_dimensions(
    session: AsyncSession,
    metric_nodes: list[Node],
    with_attributes: bool = True,
    depth: int = 30,
) -> dict[str, list[DimensionAttributeOutput | Node]]:
    """
    Batched get_dimensions for metrics: returns each metric's dimensions by
    metric name, computing the dimensions of each shared parent only once.
    """
    if not metric_nodes:
        return {}
    metric_to_parents = await get_metric_parents_map(session, metric_nodes)
    unique_parents = {
        parent.id: parent
        for parents in metric_to_parents.values()
        for parent in parents
    }
    revisions: dict[int, NodeRevision] = {}
    if unique_parents:
        rows = await session.execute(
            select(NodeRevision).where(
                or_(
                    *(
                        and_(
                            NodeRevision.node_id == parent.id,
                            NodeRevision.version == parent.current_version,
                        )
                        for parent in unique_parents.values()
                    ),
                ),
            ),
        )
        revisions = {rev.node_id: rev for rev in rows.scalars()}
    parent_dims: dict[int, list] = {
        parent_id: await get_dimensions_dag(
            session,
            revisions[parent_id],
            with_attributes,
            depth=depth,
        )
        for parent_id in unique_parents
    }
    return {
        metric.name: _intersect_parent_dimensions(
            [parent_dims[parent.id] for parent in metric_to_parents[metric.name]],
        )
        for metric in metric_nodes
    }


async def get_filter_only_dimensions(
    session: AsyncSession,
    node_name: str,
):
    """
    Get dimensions for this node that can only be filtered by and cannot be grouped by
    or retrieved as a part of the node's SELECT clause.
    """
    filter_only_dimensions = []
    upstreams = await get_upstream_nodes(
        session,
        node_name,
        node_type=NodeType.SOURCE,
        options=[
            selectinload(Node.current).options(
                selectinload(NodeRevision.dimension_links).options(
                    selectinload(DimensionLink.dimension).options(
                        selectinload(Node.current).options(
                            selectinload(NodeRevision.columns).options(
                                selectinload(Column.attributes).joinedload(
                                    ColumnAttribute.attribute_type,
                                ),
                            ),
                        ),
                    ),
                ),
            ),
        ],
    )
    for upstream in upstreams:
        for link in upstream.current.dimension_links:
            column_mapping = {col.name: col for col in link.dimension.current.columns}
            filter_only_dimensions.extend(
                [
                    DimensionAttributeOutput(
                        name=dim,
                        node_name=link.dimension.name,
                        node_display_name=link.dimension.current.display_name,
                        column_display_name=column_mapping[
                            dim.split(SEPARATOR)[-1]
                        ].display_name,
                        type=str(column_mapping[dim.split(SEPARATOR)[-1]].type),
                        path=[upstream.name],
                        filter_only=True,
                        properties=column_mapping[
                            dim.split(SEPARATOR)[-1]
                        ].attribute_names(),
                    )
                    for dim in link.foreign_keys.values()
                ],
            )
    return filter_only_dimensions


@dataclass
class SharedDimensionsResult:
    """Result of get_shared_dimensions, carrying both the shared list and per-metric detail."""

    shared: list[DimensionAttributeOutput] = field(default_factory=list)
    # metric_name → {dim_name → [DimensionAttributeOutput]}
    per_metric: dict[str, dict[str, list[DimensionAttributeOutput]]] = field(
        default_factory=dict,
    )
    # metric_name → [parent Node]
    metric_to_parents: dict[str, list[Node]] = field(default_factory=dict)


async def get_shared_dimensions(
    session: AsyncSession,
    metric_nodes: list[Node],
) -> SharedDimensionsResult:
    """
    Return a list of dimensions that are common between the metric nodes.

    For each individual metric:
    - If it has multiple parents (e.g., derived metric referencing multiple base metrics),
      returns the union of dimensions from all its parents.

    Across multiple metrics:
    - Returns the intersection of dimensions available for each metric.

    This allows derived metrics to use dimensions from any of their base metrics,
    while still ensuring compatibility when querying multiple metrics together.
    """
    if not metric_nodes:
        return SharedDimensionsResult()

    # Get the per-metric parent mapping (batched for efficiency)
    metric_to_parents = await get_metric_parents_map(session, metric_nodes)

    # Collect all unique parent nodes across all metrics
    unique_parents: dict[int, Node] = {}
    for parents in metric_to_parents.values():
        for parent in parents:
            if parent.id not in unique_parents:
                unique_parents[parent.id] = parent

    # Compute dimensions once per unique parent
    revisions = await _get_current_revisions(session, list(unique_parents.values()))
    parent_dims_cache: dict[int, dict[str, list[DimensionAttributeOutput]]] = {}
    walked = await get_dimensions_dag_many(session, list(revisions.values()))
    for parent_id in unique_parents:
        dimensions = walked[parent_id]
        parent_dims_cache[parent_id] = {
            k: list(v)
            for k, v in itertools.groupby(dimensions, key=lambda dim: dim.name)
        }

    # Map cached results back to each metric, keyed by metric name
    per_metric: dict[str, dict[str, list[DimensionAttributeOutput]]] = {}
    for metric_node in metric_nodes:
        parents = metric_to_parents.get(metric_node.name, [])
        if not parents:
            continue  # pragma: no cover

        # Compute union of dimensions from all parents (using cached results)
        dims_by_name: dict[str, list[DimensionAttributeOutput]] = {}
        for parent in parents:
            parent_dims = parent_dims_cache[parent.id]
            for dim_name, dim_list in parent_dims.items():
                if dim_name not in dims_by_name:
                    dims_by_name[dim_name] = dim_list
                # If already present, keep existing (they should be equivalent)

        per_metric[metric_node.name] = dims_by_name

    if not per_metric:
        return SharedDimensionsResult(  # pragma: no cover
            metric_to_parents=metric_to_parents,
        )

    per_metric_list = list(per_metric.values())

    if len(per_metric_list) == 1:
        # Single metric - return all its dimensions
        shared = sorted(
            [dim for dims in per_metric_list[0].values() for dim in dims],
            key=lambda x: (x.name, x.path),
        )
        return SharedDimensionsResult(
            shared=shared,
            per_metric=per_metric,
            metric_to_parents=metric_to_parents,
        )

    # Multiple metrics - find intersection across metrics
    common_names = set(per_metric_list[0].keys())
    for dims_by_name in per_metric_list[1:]:
        common_names &= set(dims_by_name.keys())

    shared = sorted(
        [
            dim
            for name, dims in per_metric_list[0].items()
            if name in common_names
            for dim in dims
        ],
        key=lambda x: (x.name, x.path),
    )
    return SharedDimensionsResult(
        shared=shared,
        per_metric=per_metric,
        metric_to_parents=metric_to_parents,
    )


async def _get_current_parents(
    session: AsyncSession,
    node_names: list[str],
    parent_node_options: list[ExecutableOption],
) -> list[tuple[str, Node]]:
    """
    Return (child name, parent Node) rows for each named node's current revision.
    Starts from node.name, which has a btree index; noderevision.name does not.
    """
    child = aliased(Node)
    statement = (
        select(child.name, Node)
        .select_from(child)
        .join(
            NodeRevision,
            and_(
                NodeRevision.node_id == child.id,
                NodeRevision.version == child.current_version,
            ),
        )
        .join(NodeRelationship, NodeRelationship.child_id == NodeRevision.id)
        .join(Node, NodeRelationship.parent_id == Node.id)
        .where(child.name.in_(node_names))
        .options(*parent_node_options)
    )
    return [(row[0], row[1]) for row in (await session.execute(statement)).all()]


async def get_metric_parents_map(
    session: AsyncSession,
    metric_nodes: list[Node],
) -> dict[str, list[Node]]:
    """
    Return a mapping from metric name to its non-metric parent nodes.

    For derived metrics (metrics that reference base metrics), returns the
    non-metric parents of those base metrics.

    This batched version maintains the relationship between metrics and their
    parents, which is needed to compute per-metric dimension unions.

    Supports nested derived metrics - will recursively resolve until reaching
    non-metric parents (facts/transforms).
    """
    if not metric_nodes:
        return {}

    metric_names = {m.name for m in metric_nodes}
    result: dict[str, list[Node]] = {name: [] for name in metric_names}

    # Callers read only id, name, type and current_version off these parents.
    parent_node_options = [
        load_only(Node.id, Node.name, Node.type, Node.current_version),
        noload(Node.created_by),
        noload(Node.tags),
    ]

    rows = await _get_current_parents(
        session,
        [metric_node.name for metric_node in metric_nodes],
        parent_node_options,
    )

    # Per metric: its non-metric parents and its metric parents
    direct_parents: dict[str, tuple[list[Node], list[str]]] = {}

    def record_parents(parent_rows) -> list[str]:
        """Store each metric's direct parents; return its metric parent names."""
        by_metric: dict[str, list[Node]] = {}
        for metric_name, parent_node in parent_rows:
            by_metric.setdefault(metric_name, []).append(parent_node)
        unresolved: list[str] = []
        for metric_name, parents in by_metric.items():
            metric_parents = [p for p in parents if p.type == NodeType.METRIC]
            other_parents = [
                p
                for p in parents
                if p.type not in (NodeType.METRIC, NodeType.DIMENSION)
            ]
            # Dimension parents count only when nothing else is a parent
            # (the metric is defined directly on a dimension node)
            if not metric_parents and not other_parents:
                other_parents = [p for p in parents if p.type == NodeType.DIMENSION]
            names = [p.name for p in metric_parents]
            direct_parents[metric_name] = (other_parents, names)
            unresolved.extend(names)
        return unresolved

    to_fetch = [n for n in record_parents(rows) if n not in direct_parents]

    # Fetch parents of base metrics level by level until none are left
    while to_fetch:
        base_names = list(dict.fromkeys(to_fetch))
        for name in base_names:
            direct_parents[name] = ([], [])
        base_metrics_stmt = (
            select(Node)
            .where(Node.name.in_(base_names))
            .where(is_(Node.deactivated_at, None))
            .options(*parent_node_options)
        )
        base_metrics = list((await session.execute(base_metrics_stmt)).scalars().all())
        if not base_metrics:
            break  # pragma: no cover

        base_rows = await _get_current_parents(
            session,
            [m.name for m in base_metrics],
            parent_node_options,
        )
        to_fetch = [n for n in record_parents(base_rows) if n not in direct_parents]

    def leaf_parents(name: str, seen: set[str]) -> list[Node]:
        """Non-metric parents of a metric, through any nesting depth."""
        if name in seen:
            return []
        seen.add(name)
        leaves, metric_names = direct_parents.get(name, ([], []))
        found = list(leaves)
        for metric_name in metric_names:
            found.extend(leaf_parents(metric_name, seen))
        return found

    # Deduplicate parents for each metric
    return {name: list(set(leaf_parents(name, set()))) for name in result}


async def get_metric_parents(
    session: AsyncSession,
    metric_nodes: list[Node],
) -> list[Node]:
    """
    Return a flat list of non-metric parent nodes of the metrics.

    For derived metrics (metrics that reference base metrics), returns the
    non-metric parents of those base metrics.

    Note: Only 1 level of metric nesting is supported. Derived metrics can
    reference base metrics, but not other derived metrics.
    """
    metric_to_parents = await get_metric_parents_map(session, metric_nodes)
    all_parents = []
    for parents in metric_to_parents.values():
        all_parents.extend(parents)
    return list(set(all_parents))


async def get_common_dimensions(session: AsyncSession, nodes: list[Node]):
    """
    Return a list of dimensions that are common between the nodes.
    """
    metric_nodes = [node for node in nodes if node.type == NodeType.METRIC]
    other_nodes = [node for node in nodes if node.type != NodeType.METRIC]
    if metric_nodes:
        nodes = list(set(other_nodes + await get_metric_parents(session, metric_nodes)))

    if not nodes:
        return []

    revisions = await _get_current_revision_refs(session, nodes)
    walked = await get_dimensions_dag_many(session, list(revisions.values()))
    common: dict[str, list[DimensionAttributeOutput]] = {}
    for index, node in enumerate(nodes):
        node_dimensions = {
            name: list(group)
            for name, group in itertools.groupby(
                walked[node.id],
                key=lambda dim: dim.name,
            )
        }
        common = (
            node_dimensions
            if index == 0
            else {
                name: dims for name, dims in common.items() if name in node_dimensions
            }
        )
        if not common:
            return []
    return sorted(
        [y for x in common.values() for y in x],
        key=lambda x: (x.name, x.path),
    )


async def get_nodes_with_common_dimensions(
    session: AsyncSession,
    common_dimensions: list[Node],
    node_types: list[NodeType] | None = None,
) -> list[NodeNameVersion]:
    """
    Find all nodes that share a list of common dimensions.

    This traverses the dimension graph recursively to find:
    1. Nodes directly linked to any dimension in the graph that leads to the target dimensions
    2. Metrics that inherit those dimensions from their parent nodes

    For example, if dim A -> dim B -> dim C, searching for dim C will find nodes
    linked to dim C, dim B, or dim A (since they all lead to dim C).

    Args:
        common_dimensions: List of dimension nodes to find common nodes for
        node_types: Optional list of node types to filter by

    Returns:
        List of NodeNameVersion objects containing node name and version
    """
    if not common_dimensions:
        return []

    dimension_ids = [d.id for d in common_dimensions]
    num_dimensions = len(dimension_ids)

    # Build a CTE that merges column -> dimension, dimension link -> dimension,
    # and metric required_dimensions -> dimension relationships. These are the
    # "branches" of the dimensions graph. The required_dimensions branch makes
    # a metric that depends on a dimension *only* via a full-path
    # required_dimensions entry (never through a column or dimension link)
    # visible to this graph -- e.g. for dimension-deletion impact analysis.
    graph_branches = union_all(
        select(
            Column.node_revision_id.label("node_revision_id"),
            Column.dimension_id.label("dimension_id"),
        ).where(Column.dimension_id.isnot(None)),
        select(
            DimensionLink.node_revision_id.label("node_revision_id"),
            DimensionLink.dimension_id.label("dimension_id"),
        ),
        select(
            RequiredDimension.metric_id.label("node_revision_id"),
            RequiredDimension.dimension_id.label("dimension_id"),
        ).where(RequiredDimension.dimension_id.isnot(None)),
    ).cte("graph_branches")

    # Recursive CTE: find all dimensions that lead to each target dimension
    # Base case: the target dimensions themselves
    dimension_graph = (
        select(
            Node.id.label("target_dim_id"),  # The original target dimension
            Node.id.label("reachable_dim_id"),  # Dimensions that can reach the target
        )
        .where(Node.id.in_(dimension_ids))
        .where(Node.deactivated_at.is_(None))
    ).cte("dimension_graph", recursive=True)

    # Add cycle detection for PostgreSQL
    dimension_graph = dimension_graph.suffix_with(
        "CYCLE reachable_dim_id SET is_cycle USING path",
    )

    # Recursive case: find dimensions that link to dimensions already in our set.
    # LATERAL turns each step into index lookups on dimension_id instead of a
    # join against all of graph_branches. required_dimensions are skipped here
    # since they only exist on metrics, which are never DIMENSION nodes.
    def _linking_dimension_ids(model):
        return (
            select(Node.id.label("source_node_id"))
            .select_from(model)
            .join(NodeRevision, model.node_revision_id == NodeRevision.id)
            .join(
                Node,
                (NodeRevision.node_id == Node.id)
                & (Node.current_version == NodeRevision.version),
            )
            .where(model.dimension_id == dimension_graph.c.reachable_dim_id)
            .where(Node.type == NodeType.DIMENSION)
            .where(Node.deactivated_at.is_(None))
        )

    linking_dimensions = (
        union_all(
            _linking_dimension_ids(Column),
            _linking_dimension_ids(DimensionLink),
        )
        .subquery("linking_dimensions")
        .lateral()
    )
    dimension_graph = dimension_graph.union_all(
        select(
            dimension_graph.c.target_dim_id,
            linking_dimensions.c.source_node_id.label("reachable_dim_id"),
        )
        .select_from(dimension_graph)
        .join(linking_dimensions, true()),
    )

    if num_dimensions == 1:
        # With a single target every reachable link qualifies, so a DISTINCT
        # replaces the GROUP BY/HAVING and is computed once for both uses.
        nodes_with_all_dims = (
            select(graph_branches.c.node_revision_id)
            .select_from(graph_branches)
            .join(
                dimension_graph,
                graph_branches.c.dimension_id == dimension_graph.c.reachable_dim_id,
            )
            .distinct()
            .cte("linked")
            .prefix_with("MATERIALIZED")
        )
    else:
        nodes_linked_to_expanded_dims = (
            select(
                graph_branches.c.node_revision_id,
                dimension_graph.c.target_dim_id,
            )
            .select_from(graph_branches)
            .join(
                dimension_graph,
                graph_branches.c.dimension_id == dimension_graph.c.reachable_dim_id,
            )
        ).subquery()

        # Find node_revisions linked to all target dimensions
        nodes_with_all_dims = (
            select(nodes_linked_to_expanded_dims.c.node_revision_id)
            .group_by(nodes_linked_to_expanded_dims.c.node_revision_id)
            .having(
                func.count(
                    func.distinct(nodes_linked_to_expanded_dims.c.target_dim_id),
                )
                >= num_dimensions,
            )
        ).subquery()

    # Find parent node IDs that have all dimensions
    parents_with_all_dims = (
        select(Node.id.label("parent_node_id"))
        .select_from(nodes_with_all_dims)
        .join(
            NodeRevision,
            nodes_with_all_dims.c.node_revision_id == NodeRevision.id,
        )
        .join(
            Node,
            (NodeRevision.node_id == Node.id)
            & (Node.current_version == NodeRevision.version),
        )
        .where(Node.deactivated_at.is_(None))
    ).subquery()

    # Find metrics whose parents have all dimensions
    metrics_via_parents = (
        select(NodeRevision.id.label("node_revision_id"))
        .select_from(NodeRelationship)
        .join(
            NodeRevision,
            NodeRelationship.child_id == NodeRevision.id,
        )
        .join(
            Node,
            (NodeRevision.node_id == Node.id)
            & (Node.current_version == NodeRevision.version),
        )
        .join(
            parents_with_all_dims,
            NodeRelationship.parent_id == parents_with_all_dims.c.parent_node_id,
        )
        .where(NodeRevision.type == NodeType.METRIC)
        .where(Node.deactivated_at.is_(None))
    )

    # Combine: nodes directly linked + metrics via parents
    all_matching_nodes = (
        select(nodes_with_all_dims.c.node_revision_id)
        .union(metrics_via_parents)
        .subquery()
    )

    # Final query to get only node name and version (lightweight)
    statement = (
        select(Node.name, Node.current_version)
        .select_from(all_matching_nodes)
        .join(
            NodeRevision,
            all_matching_nodes.c.node_revision_id == NodeRevision.id,
        )
        .join(
            Node,
            (NodeRevision.node_id == Node.id)
            & (Node.current_version == NodeRevision.version),
        )
        .where(Node.deactivated_at.is_(None))
    )

    if node_types:
        statement = statement.where(NodeRevision.type.in_(node_types))

    results = await session.execute(statement)
    return [NodeNameVersion(name=row[0], version=row[1]) for row in results.all()]


def topological_sort(nodes: list[Node]) -> list[Node]:
    """
    Sort a list of nodes into topological order so that the nodes with the most dependencies
    are later in the list, and the nodes with the fewest dependencies are earlier.
    """
    all_nodes = {node.name: node for node in nodes}

    # Build adjacency list and calculate in-degrees
    adjacency_list: dict[str, list[Node]] = {}
    in_degrees: dict[str, int] = {}
    for node in nodes:
        adjacency_list[node.name] = [
            parent for parent in node.current.parents if parent.name in all_nodes
        ]
        in_degrees[node.name] = 0

    # Build reverse mapping: parent -> children, and set in-degrees
    children_to_parents = adjacency_list.copy()  # Save for in-degree calc
    adjacency_list = {}  # Reset to build parent->children mapping

    for node in nodes:
        adjacency_list[node.name] = []
        in_degrees[node.name] = len(children_to_parents[node.name])

    # Populate parent->children mapping
    for node_name, parents in children_to_parents.items():
        for parent in parents:
            adjacency_list[parent.name].append(all_nodes[node_name])

    # Initialize queue with nodes having in-degree 0
    queue: list[Node] = [
        all_nodes[name] for name, degree in in_degrees.items() if degree == 0
    ]

    # Perform topological sort using Kahn's algorithm
    sorted_nodes: list[Node] = []
    while queue:
        current_node = queue.pop(0)
        sorted_nodes.append(current_node)
        for child in adjacency_list.get(current_node.name, []):
            in_degrees[child.name] -= 1
            if in_degrees[child.name] == 0:
                queue.append(child)

    # Check for cycles
    if len(sorted_nodes) != len(in_degrees):
        raise DJGraphCycleException("Graph has at least one cycle")

    return sorted_nodes


async def get_dimension_dag_indegree(session, node_names: list[str]) -> dict[str, int]:
    """
    For a given node, calculate the indegrees for its dimensions graph by finding the number
    of dimension links that reference this node. Non-dimension nodes will always have an
    indegree of 0.
    """
    if not node_names:
        return {}

    # Aggregate directly rather than hydrating ORM nodes and their eager loads.
    linking_revision = aliased(NodeRevision)
    linking_node = aliased(Node)
    statement = (
        select(Node.name, func.count(linking_node.id))
        .select_from(Node)
        .outerjoin(DimensionLink, DimensionLink.dimension_id == Node.id)
        .outerjoin(
            linking_revision,
            DimensionLink.node_revision_id == linking_revision.id,
        )
        # Only a node's current revision contributes to indegree; a failed join
        # leaves a NULL that count() skips.
        .outerjoin(
            linking_node,
            and_(
                linking_node.id == linking_revision.node_id,
                linking_node.current_version == linking_revision.version,
            ),
        )
        .where(
            Node.name.in_(node_names),
            is_(Node.deactivated_at, None),
        )
        .group_by(Node.name)
    )
    result = await session.execute(statement)
    return {name: indegree for name, indegree in result.all()}


async def get_cubes_using_dimensions(
    session: AsyncSession,
    dimension_names: list[str],
) -> dict[str, int]:
    """
    Find cube revisions that use all the specified dimension node
    """
    cubes_subquery = (
        select(NodeRevision.id, Node.name)
        .select_from(Node)
        .join(
            NodeRevision,
            and_(
                NodeRevision.node_id == Node.id,
                Node.current_version == NodeRevision.version,
            ),
        )
        .where(
            Node.type == NodeType.CUBE,
            Node.deactivated_at.is_(None),
        )
        .subquery()
    )

    dimensions_subquery = (
        select(NodeRevision.id, Node.name)
        .select_from(Node)
        .join(
            NodeRevision,
            and_(
                NodeRevision.node_id == Node.id,
                Node.current_version == NodeRevision.version,
            ),
        )
        .where(
            Node.type == NodeType.DIMENSION,
            Node.deactivated_at.is_(None),
        )
        .subquery()
    )

    find_statement = (
        select(
            dimensions_subquery.c.name,
            func.count(func.distinct(CubeRelationship.cube_id)).label(
                "cubes_using_dim",
            ),
        )
        .select_from(cubes_subquery)
        .join(CubeRelationship, cubes_subquery.c.id == CubeRelationship.cube_id)
        .join(Column, CubeRelationship.cube_element_id == Column.id)
        .join(dimensions_subquery, Column.node_revision_id == dimensions_subquery.c.id)
        .where(dimensions_subquery.c.name.in_(dimension_names))
        .group_by(dimensions_subquery.c.name)
    )
    result = await session.execute(find_statement)
    return {res[0]: res[1] for res in result.fetchall()}


async def get_dimension_inbound_bfs(
    session: AsyncSession,
    dimension_node: Node,
    depth: int = 10,
) -> tuple[list[NodeTypeDisplay], list[DimensionDAGEdge]]:
    """
    BFS over the inbound dimension-link graph.

    Starting from ``dimension_node``, each layer finds all nodes whose current
    NodeRevision has a DimensionLink pointing to any node in the current frontier.
    The next frontier is restricted to dimension-type nodes only, because only
    dimension nodes can themselves be the target of a DimensionLink.

    Returns a tuple of (nodes, edges) where edges preserve the multi-level graph
    structure (e.g. A->B->C).
    """
    visited: set[int] = {dimension_node.id}
    frontier_ids: list[int] = [dimension_node.id]
    results: dict[int, NodeTypeDisplay] = {}
    edges: list[DimensionDAGEdge] = []
    id_to_name: dict[int, str] = {dimension_node.id: dimension_node.name}

    inbound_query = text(
        """
        SELECT n.id, n.name, nr.display_name, n.type, dl.dimension_id AS links_to_id
        FROM dimensionlink dl
        JOIN noderevision nr ON nr.id = dl.node_revision_id
        JOIN node n ON n.id = nr.node_id AND n.deactivated_at IS NULL
        WHERE dl.dimension_id IN :frontier_ids
          AND nr.version = (
              SELECT current_version FROM node WHERE id = nr.node_id
          )
        """,
    ).bindparams(bindparam("frontier_ids", expanding=True))

    for _ in range(depth):
        if not frontier_ids:
            break

        rows = (
            await session.execute(inbound_query, {"frontier_ids": frontier_ids})
        ).fetchall()

        new_frontier_ids: list[int] = []
        seen_edges: set[tuple[int, int]] = set()
        for row in rows:
            # Always record the edge (even if node already visited via another path)
            edge_key = (row.id, row.links_to_id)
            if edge_key not in seen_edges and row.links_to_id in id_to_name:
                seen_edges.add(edge_key)
                edges.append(
                    DimensionDAGEdge(
                        source=row.name,
                        target=id_to_name[row.links_to_id],
                    ),
                )

            if row.id in visited:
                continue
            visited.add(row.id)
            id_to_name[row.id] = row.name
            node_type = NodeType(row.type.lower()) if row.type else None
            results[row.id] = NodeTypeDisplay(
                name=row.name,
                display_name=row.display_name,
                type=node_type,
            )
            # Only dimension nodes can be targets of dimension_links, so only they
            # need to be in the next frontier.
            if node_type == NodeType.DIMENSION:
                new_frontier_ids.append(row.id)

        frontier_ids = new_frontier_ids

    return sorted(results.values(), key=lambda n: n.name), sorted(
        edges,
        key=lambda e: (e.source, e.target),
    )


async def get_dimension_outbound_bfs(
    session: AsyncSession,
    node: Node,
    depth: int = 10,
) -> tuple[list[NodeTypeDisplay], list[DimensionDAGEdge]]:
    """
    BFS over the *outbound* dimension-link graph.

    Starting from ``node``, each layer follows DimensionLink edges to the dimension
    nodes they point to.  Only dimension nodes are expanded further (they are the
    only node type that can be a DimensionLink target).

    Returns a tuple of (nodes, edges) that preserves the chain structure so the UI
    can render e.g.  seed -> dim_A -> dim_B.
    """
    visited: set[int] = {node.id}
    frontier_ids: list[int] = [node.id]
    results: dict[int, NodeTypeDisplay] = {}
    edges: list[DimensionDAGEdge] = []
    id_to_name: dict[int, str] = {node.id: node.name}

    outbound_query = text(
        """
        SELECT d.id, d.name, d.type, cur.display_name,
               src.id AS source_id, src.name AS source_name
        FROM dimensionlink dl
        JOIN noderevision nr ON nr.id = dl.node_revision_id
        JOIN node src ON src.id = nr.node_id AND src.deactivated_at IS NULL
        JOIN node d ON d.id = dl.dimension_id AND d.deactivated_at IS NULL
        LEFT JOIN noderevision cur
               ON cur.node_id = d.id
              AND cur.version = (SELECT current_version FROM node WHERE id = d.id)
        WHERE src.id IN :frontier_ids
          AND nr.version = (SELECT current_version FROM node WHERE id = src.id)
        """,
    ).bindparams(bindparam("frontier_ids", expanding=True))

    for _ in range(depth):
        if not frontier_ids:
            break

        rows = (
            await session.execute(outbound_query, {"frontier_ids": frontier_ids})
        ).fetchall()

        new_frontier_ids: list[int] = []
        seen_edges: set[tuple[int, int]] = set()
        for row in rows:
            edge_key = (row.source_id, row.id)
            if edge_key not in seen_edges and row.source_id in id_to_name:
                seen_edges.add(edge_key)
                edges.append(
                    DimensionDAGEdge(
                        source=id_to_name[row.source_id],
                        target=row.name,
                    ),
                )

            if row.id in visited:
                continue
            visited.add(row.id)
            id_to_name[row.id] = row.name
            node_type = NodeType(row.type.lower()) if row.type else None
            results[row.id] = NodeTypeDisplay(
                name=row.name,
                display_name=row.display_name,
                type=node_type,
            )
            if node_type == NodeType.DIMENSION:  # pragma: no branch
                new_frontier_ids.append(row.id)

        frontier_ids = new_frontier_ids

    return sorted(results.values(), key=lambda n: n.name), sorted(
        edges,
        key=lambda e: (e.source, e.target),
    )
