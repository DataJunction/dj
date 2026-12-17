"""
DAG-related queries.
"""

from typing import Annotated

import strawberry
from sqlalchemy import select
from sqlalchemy.orm import load_only, noload
from sqlalchemy.sql.operators import is_
from strawberry.types import Info

from datajunction_server.api.graphql.resolvers.nodes import load_node_options
from datajunction_server.api.graphql.scalars.node import DimensionAttribute
from datajunction_server.api.graphql.utils import extract_fields, resolver_session
from datajunction_server.database.node import Node
from datajunction_server.models.node_type import NodeType
from datajunction_server.sql.dag import (
    get_common_dimensions,
    get_downstream_nodes,
    get_upstream_nodes,
)
from datajunction_server.utils import SEPARATOR


async def common_dimensions(
    nodes: Annotated[
        list[str] | None,
        strawberry.argument(
            description="A list of nodes to find common dimensions for",
        ),
    ] = None,
    *,
    info: Info,
) -> list[DimensionAttribute]:
    """
    Return a list of common dimensions for a set of nodes.
    """
    async with resolver_session(info) as dims_session:
        # Load nodes in the independent session
        # Every requested node counts, and only these four fields are read
        dims_nodes = (
            (
                await dims_session.execute(
                    select(Node)
                    .where(Node.name.in_(nodes or []), is_(Node.deactivated_at, None))
                    .options(
                        load_only(Node.id, Node.name, Node.type, Node.current_version),
                        noload(Node.created_by),
                        noload(Node.tags),
                    ),
                )
            )
            .scalars()
            .all()
        )
        dimensions = await get_common_dimensions(dims_session, dims_nodes)  # type: ignore
        # Drop the partly loaded nodes so nested fields load them in full
        dims_session.expunge_all()

        result = [
            DimensionAttribute(  # type: ignore
                name=dim.name,
                attribute=dim.name.split(SEPARATOR)[-1],
                properties=dim.properties,  # type: ignore
                type=dim.type,  # type: ignore
            )
            for dim in dimensions
        ]

        # Check if dimensionNode field is requested
        fields = extract_fields(info)
        # Note: extract_fields converts camelCase to snake_case
        has_dimension_node_field = "dimension_node" in fields

        if has_dimension_node_field:  # pragma: no branch
            dimension_node_names = list(
                {dim.name.rsplit(".", 1)[0] for dim in dimensions},
            )
            dimension_node_fields = fields.get("dimension_node", {})

            # Load dimension nodes in the same independent session
            loaded_nodes = await Node.find_by(
                dims_session,
                names=dimension_node_names,
                options=load_node_options(dimension_node_fields),
            )

            # Create lookup map
            node_map = {node.name: node for node in loaded_nodes}

            # Pre-populate the _dimension_node on each DimensionAttribute
            for dim_attr in result:
                dimension_node_name = dim_attr.name.rsplit(".", 1)[0]
                dim_attr._dimension_node = node_map.get(dimension_node_name)

    return result


async def downstream_nodes(
    node_names: Annotated[
        list[str],
        strawberry.argument(
            description="The node names to find downstream nodes for.",
        ),
    ],
    node_type: Annotated[
        NodeType | None,
        strawberry.argument(
            description="The node type to filter the downstream nodes on.",
        ),
    ] = None,
    include_deactivated: Annotated[
        bool,
        strawberry.argument(
            description="Whether to include deactivated nodes in the result.",
        ),
    ] = False,
    *,
    info: Info,
) -> list[Node]:
    """
    Return a list of downstream nodes for one or more nodes.
    Results are deduplicated by node ID.

    Note: Unlike upstreams, downstreams uses per-node queries because the
    fanout threshold check and BFS fallback work better with single nodes.
    """
    async with resolver_session(info) as session:
        # Build load options based on requested GraphQL fields
        fields = extract_fields(info)
        options = load_node_options(fields)

        all_downstreams: dict[int, Node] = {}
        for node_name in node_names:
            downstreams = await get_downstream_nodes(
                session,
                node_name=node_name,
                node_type=node_type,
                include_deactivated=include_deactivated,
                options=options,
            )
            for node in downstreams:
                if node.id not in all_downstreams:  # pragma: no cover
                    all_downstreams[node.id] = node
        return list(all_downstreams.values())


async def upstream_nodes(
    node_names: Annotated[
        list[str],
        strawberry.argument(
            description="The node names to find upstream nodes for.",
        ),
    ],
    node_type: Annotated[
        NodeType | None,
        strawberry.argument(
            description="The node type to filter the upstream nodes on.",
        ),
    ] = None,
    include_deactivated: Annotated[
        bool,
        strawberry.argument(
            description="Whether to include deactivated nodes in the result.",
        ),
    ] = False,
    *,
    info: Info,
) -> list[Node]:
    """
    Return a list of upstream nodes for one or more nodes.
    Results are deduplicated by node ID.
    """
    async with resolver_session(info) as session:
        # Build load options based on requested GraphQL fields
        fields = extract_fields(info)
        options = load_node_options(fields)

        return await get_upstream_nodes(  # type: ignore
            session,
            node_name=node_names,
            node_type=node_type,
            include_deactivated=include_deactivated,
            options=options,
        )
