"""
Find nodes GraphQL queries.
"""

import logging
from enum import Enum
from typing import Annotated, Any

import strawberry
from strawberry.scalars import JSON
from strawberry.types import Info

from datajunction_server.api.graphql.sql_planner import find_nodes_planned
from datajunction_server.api.graphql.resolvers.nodes import (
    count_nodes_by,
    count_nodes_grouped,
    find_nodes_by,
)
from datajunction_server.api.graphql.scalars import Connection
from datajunction_server.api.graphql.scalars.node import (
    Node,
    NodeCount,
    NodeGroupBy,
    NodeSortField,
)
from datajunction_server.api.graphql.utils import extract_fields
from datajunction_server.database.node import Node as DBNode
from datajunction_server.database.node import NodeRevision as DBNodeRevision
from datajunction_server.models.custom_metadata import (
    CustomMetadataFilter,
    CustomMetadataOp,
)
from datajunction_server.models.node import (
    NodeCursor,
    NodeMode,
    NodeStatus,
    NodeType,
    encode_sort_value,
)

CustomMetadataOpGQL = strawberry.enum(CustomMetadataOp)


@strawberry.input
class CustomMetadataFilterInput:
    """Input type for filtering nodes by custom metadata."""

    key: str
    op: CustomMetadataOpGQL = CustomMetadataOp.EQ  # type: ignore[valid-type]
    value: JSON | None = None


DEFAULT_LIMIT = 1000
UPPER_LIMIT = 10000
DEFAULT_BRANCH_ONLY_DESCRIPTION = (
    "Only return nodes whose namespace tracks its repo's default branch, or "
    "is not repo-backed. Excludes the copies of nodes that live on feature "
    "branches."
)

logger = logging.getLogger(__name__)

# Maps a groupable field to the column the count is grouped on.
_GROUP_BY_COLUMNS = {
    NodeGroupBy.TYPE: DBNode.type,
}


async def node_counts(
    group_by: Annotated[
        NodeGroupBy,
        strawberry.argument(description="Field to group node counts by"),
    ],
    namespace: Annotated[
        str | None,
        strawberry.argument(
            description="Count nodes in this namespace (and its descendants)",
        ),
    ] = None,
    *,
    info: Info,
) -> list[NodeCount]:
    """
    Count nodes grouped by a field (e.g. type), in a single grouped query rather
    than one count per value. Values with zero nodes are omitted.
    """
    counts = await count_nodes_grouped(
        info=info,
        group_by=_GROUP_BY_COLUMNS[group_by],
        namespace=namespace,
    )
    return [
        NodeCount(  # type: ignore
            value=key.name if isinstance(key, Enum) else str(key),
            count=count,
        )
        for key, count in counts.items()
    ]


async def find_nodes(
    search: Annotated[
        str | None,
        strawberry.argument(
            description=(
                "Full-text search across node name, display name, and description. "
                "Results are ranked by pg_trgm similarity and boosted toward the "
                "main branch when a node exists in a git-backed namespace."
            ),
        ),
    ] = None,
    fragment: Annotated[
        str | None,
        strawberry.argument(
            description="A fragment of a node name to search for",
        ),
    ] = None,
    names: Annotated[
        list[str] | None,
        strawberry.argument(
            description="Filter to nodes with these names",
        ),
    ] = None,
    node_types: Annotated[
        list[NodeType] | None,
        strawberry.argument(
            description="Filter nodes to these node types",
        ),
    ] = None,
    tags: Annotated[
        list[str] | None,
        strawberry.argument(
            description="Filter to nodes tagged with these tags",
        ),
    ] = None,
    dimensions: Annotated[
        list[str] | None,
        strawberry.argument(
            description="Filter to nodes that have ALL of these dimensions. "
            "Accepts dimension node names or dimension attributes",
        ),
    ] = None,
    tables: Annotated[
        list[str] | None,
        strawberry.argument(
            description="Filter to nodes backed by any of these physical tables. "
            "Each entry may be fully qualified (catalog.schema.table), partially "
            "qualified (schema.table) or a bare table name; matching is "
            "case-insensitive. Only source nodes carry a table, so this returns "
            "source nodes -- use downstreamNodes to reach the transforms and "
            "metrics built on them.",
        ),
    ] = None,
    edited_by: Annotated[
        str | None,
        strawberry.argument(
            description="Filter to nodes edited by this user",
        ),
    ] = None,
    namespace: Annotated[
        str | None,
        strawberry.argument(
            description="Filter to nodes in this namespace",
        ),
    ] = None,
    mode: Annotated[
        NodeMode | None,
        strawberry.argument(
            description="Filter to nodes with this mode (published or draft)",
        ),
    ] = None,
    owned_by: Annotated[
        str | None,
        strawberry.argument(
            description="Filter to nodes owned by this user",
        ),
    ] = None,
    include_team: Annotated[
        bool,
        strawberry.argument(
            description="When combined with ownedBy, also include nodes owned "
            "by any group the user is a member of.",
        ),
    ] = False,
    missing_description: Annotated[
        bool,
        strawberry.argument(
            description="Filter to nodes missing descriptions (for data quality checks)",
        ),
    ] = False,
    missing_owner: Annotated[
        bool,
        strawberry.argument(
            description="Filter to nodes without any owners (for data quality checks)",
        ),
    ] = False,
    statuses: Annotated[
        list[NodeStatus] | None,
        strawberry.argument(
            description="Filter to nodes with these statuses (e.g., VALID, INVALID)",
        ),
    ] = None,
    has_materialization: Annotated[
        bool,
        strawberry.argument(
            description="Filter to nodes that have materializations configured",
        ),
    ] = False,
    orphaned_dimension: Annotated[
        bool,
        strawberry.argument(
            description="Filter to dimension nodes that are not linked to by any other node",
        ),
    ] = False,
    custom_metadata_filters: Annotated[
        list[CustomMetadataFilterInput] | None,
        strawberry.argument(
            description="Filter to nodes matching ALL of these custom metadata conditions",
        ),
    ] = None,
    default_branch_only: Annotated[
        bool | None,
        strawberry.argument(description=DEFAULT_BRANCH_ONLY_DESCRIPTION),
    ] = False,
    limit: Annotated[
        int | None,
        strawberry.argument(description="Limit nodes"),
    ] = DEFAULT_LIMIT,
    order_by: NodeSortField = NodeSortField.CREATED_AT,
    ascending: bool = False,
    *,
    info: Info,
) -> list[Node]:
    """
    Find nodes based on the search parameters.
    """
    if not limit or limit < 0:
        limit = DEFAULT_LIMIT

    if limit > UPPER_LIMIT:
        logger.warning(
            "Limit of %s is greater than the maximum limit of %s. Setting limit to %s.",
            limit,
            UPPER_LIMIT,
            UPPER_LIMIT,
        )
        limit = UPPER_LIMIT

    # The argument is nullable in the schema; an explicit null means off.
    default_branch_only = bool(default_branch_only)

    pyd_filters = (
        [
            CustomMetadataFilter(key=f.key, op=f.op, value=f.value)
            for f in custom_metadata_filters
        ]
        if custom_metadata_filters
        else None
    )

    # Selection-driven SQL planner; ``None`` means it declined.
    planned: list[Any] | None = await find_nodes_planned(
        info,
        limit=limit,
        after=None,
        names=names,
        node_types=node_types,
        namespace=namespace,
        tags=tags,
        default_branch_only=default_branch_only,
        connection=False,
        unsupported={
            "search": search,
            "fragment": fragment,
            "dimensions": dimensions,
            "tables": tables,
            "edited_by": edited_by,
            "mode": mode,
            "owned_by": owned_by,
            "include_team": include_team,
            "missing_description": missing_description,
            "missing_owner": missing_owner,
            "statuses": statuses,
            "has_materialization": has_materialization,
            "orphaned_dimension": orphaned_dimension,
            "custom_metadata_filters": custom_metadata_filters,
            "ascending": ascending,
            "order_by": order_by != NodeSortField.CREATED_AT,
        },
    )
    if planned is not None:
        return planned

    return await find_nodes_by(  # type: ignore
        info=info,
        names=names,
        fragment=fragment,
        node_types=node_types,
        tags=tags,
        dimensions=dimensions,
        tables=tables,
        edited_by=edited_by,
        namespace=namespace,
        mode=mode,
        owned_by=owned_by,
        include_team=include_team,
        missing_description=missing_description,
        missing_owner=missing_owner,
        statuses=statuses,
        has_materialization=has_materialization,
        orphaned_dimension=orphaned_dimension,
        custom_metadata_filters=pyd_filters,
        limit=limit,
        order_by=order_by,
        ascending=ascending,
        search=search,
        default_branch_only=default_branch_only,
    )


def _node_cursor(dj_node: DBNode, order_by: NodeSortField) -> NodeCursor:
    """
    Cursor for a node that also records its value for the sort field, so the next
    page resumes from the same place in that order.
    """
    column = order_by.column
    owner = dj_node.current if column.class_ is DBNodeRevision else dj_node
    return NodeCursor(
        created_at=dj_node.created_at,
        id=dj_node.id,
        sort_by=order_by.value,
        sort_value=encode_sort_value(getattr(owner, column.key, None)),
    )


async def find_nodes_paginated(
    search: Annotated[
        str | None,
        strawberry.argument(
            description=(
                "Full-text search across node name, display name, and description. "
                "When set, results are filtered by trigram match. Ranking by "
                "similarity is applied only on the unpaginated `findNodes` query; "
                "paginated results keep the normal sort order."
            ),
        ),
    ] = None,
    fragment: Annotated[
        str | None,
        strawberry.argument(
            description="A fragment of a node name to search for",
        ),
    ] = None,
    names: Annotated[
        list[str] | None,
        strawberry.argument(
            description="Filter to nodes with these names",
        ),
    ] = None,
    node_types: Annotated[
        list[NodeType] | None,
        strawberry.argument(
            description="Filter nodes to these node types",
        ),
    ] = None,
    tags: Annotated[
        list[str] | None,
        strawberry.argument(
            description="Filter to nodes tagged with these tags",
        ),
    ] = None,
    dimensions: Annotated[
        list[str] | None,
        strawberry.argument(
            description="Filter to nodes that have ALL of these dimensions. "
            "Accepts dimension node names or dimension attributes",
        ),
    ] = None,
    tables: Annotated[
        list[str] | None,
        strawberry.argument(
            description="Filter to nodes backed by any of these physical tables. "
            "Each entry may be fully qualified (catalog.schema.table), partially "
            "qualified (schema.table) or a bare table name; matching is "
            "case-insensitive. Only source nodes carry a table, so this returns "
            "source nodes -- use downstreamNodes to reach the transforms and "
            "metrics built on them.",
        ),
    ] = None,
    edited_by: Annotated[
        str | None,
        strawberry.argument(
            description="Filter to nodes edited by this user",
        ),
    ] = None,
    namespace: Annotated[
        str | None,
        strawberry.argument(
            description="Filter to nodes in this namespace",
        ),
    ] = None,
    mode: Annotated[
        NodeMode | None,
        strawberry.argument(
            description="Filter to nodes with this mode (published or draft)",
        ),
    ] = None,
    owned_by: Annotated[
        str | None,
        strawberry.argument(
            description="Filter to nodes owned by this user",
        ),
    ] = None,
    include_team: Annotated[
        bool,
        strawberry.argument(
            description="When combined with ownedBy, also include nodes owned "
            "by any group the user is a member of.",
        ),
    ] = False,
    missing_description: Annotated[
        bool,
        strawberry.argument(
            description="Filter to nodes missing descriptions (for data quality checks)",
        ),
    ] = False,
    missing_owner: Annotated[
        bool,
        strawberry.argument(
            description="Filter to nodes without any owners (for data quality checks)",
        ),
    ] = False,
    statuses: Annotated[
        list[NodeStatus] | None,
        strawberry.argument(
            description="Filter to nodes with these statuses (e.g., VALID, INVALID)",
        ),
    ] = None,
    has_materialization: Annotated[
        bool,
        strawberry.argument(
            description="Filter to nodes that have materializations configured",
        ),
    ] = False,
    orphaned_dimension: Annotated[
        bool,
        strawberry.argument(
            description="Filter to dimension nodes that are not linked to by any other node",
        ),
    ] = False,
    custom_metadata_filters: Annotated[
        list[CustomMetadataFilterInput] | None,
        strawberry.argument(
            description="Filter to nodes matching ALL of these custom metadata conditions",
        ),
    ] = None,
    default_branch_only: Annotated[
        bool | None,
        strawberry.argument(description=DEFAULT_BRANCH_ONLY_DESCRIPTION),
    ] = False,
    after: str | None = None,
    before: str | None = None,
    limit: Annotated[
        int | None,
        strawberry.argument(description="Limit nodes"),
    ] = 100,
    order_by: NodeSortField = NodeSortField.CREATED_AT,
    ascending: bool = False,
    *,
    info: Info,
) -> Connection[Node]:
    """
    Find nodes based on the search parameters.
    """
    if not limit or limit < 0:
        limit = 100

    # The argument is nullable in the schema; an explicit null means off.
    default_branch_only = bool(default_branch_only)

    pyd_filters = (
        [
            CustomMetadataFilter(key=f.key, op=f.op, value=f.value)
            for f in custom_metadata_filters
        ]
        if custom_metadata_filters
        else None
    )

    # Selection-driven SQL planner; ``None`` means it declined.
    nodes_list: list[Any] | None = await find_nodes_planned(
        info,
        limit=limit + 1,
        after=after,
        names=names,
        node_types=node_types,
        namespace=namespace,
        tags=tags,
        default_branch_only=default_branch_only,
        unsupported={
            "search": search,
            "fragment": fragment,
            "dimensions": dimensions,
            "tables": tables,
            "edited_by": edited_by,
            "before": before,
            "mode": mode,
            "owned_by": owned_by,
            "include_team": include_team,
            "missing_description": missing_description,
            "missing_owner": missing_owner,
            "statuses": statuses,
            "has_materialization": has_materialization,
            "orphaned_dimension": orphaned_dimension,
            "custom_metadata_filters": custom_metadata_filters,
            "ascending": ascending,
            "order_by": order_by != NodeSortField.CREATED_AT,
        },
    )
    if nodes_list is None:
        nodes_list = await find_nodes_by(
            info=info,
            names=names,
            fragment=fragment,
            node_types=node_types,
            tags=tags,
            dimensions=dimensions,
            tables=tables,
            edited_by=edited_by,
            namespace=namespace,
            limit=limit + 1,
            before=before,
            after=after,
            order_by=order_by,
            ascending=ascending,
            mode=mode,
            owned_by=owned_by,
            include_team=include_team,
            missing_description=missing_description,
            missing_owner=missing_owner,
            statuses=statuses,
            has_materialization=has_materialization,
            orphaned_dimension=orphaned_dimension,
            search=search,
            custom_metadata_filters=pyd_filters,
            # Ranking is for the unpaginated query; a rank-ordered first page can't
            # be resumed from a cursor.
            rank_search=False,
            default_branch_only=default_branch_only,
        )

    # Run a separate count query only when the client asked for totalCount
    total_count: int | None = None
    if "total_count" in extract_fields(info):
        total_count = await count_nodes_by(
            info=info,
            names=names,
            fragment=fragment,
            node_types=node_types,
            tags=tags,
            dimensions=dimensions,
            tables=tables,
            edited_by=edited_by,
            namespace=namespace,
            mode=mode,
            owned_by=owned_by,
            include_team=include_team,
            missing_description=missing_description,
            missing_owner=missing_owner,
            statuses=statuses,
            has_materialization=has_materialization,
            orphaned_dimension=orphaned_dimension,
            search=search,
            custom_metadata_filters=pyd_filters,
            default_branch_only=default_branch_only,
        )

    return Connection.from_list(
        items=nodes_list,
        before=before,
        after=after,
        limit=limit,
        encode_cursor=lambda dj_node: _node_cursor(dj_node, order_by),
        total_count=total_count,
    )
