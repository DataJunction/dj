"""SQL-related scalars."""

from functools import cached_property
from typing import Annotated

import strawberry
from strawberry.types import Info

from datajunction_server.api.graphql.scalars.errors import DJError
from datajunction_server.api.graphql.scalars.metricmetadata import MetricComponent
from datajunction_server.api.graphql.scalars.node import Node
from datajunction_server.api.graphql.utils import extract_fields
from datajunction_server.database.queryrequest import QueryBuildType as QueryBuildType_
from datajunction_server.models.column import SemanticType as SemanticType_
from datajunction_server.models.engine import Dialect as Dialect_
from datajunction_server.models.sql import GeneratedSQL as GeneratedSQL_
from datajunction_server.utils import SEPARATOR

SemanticType = strawberry.enum(SemanticType_)
Dialect = strawberry.enum(Dialect_)
QueryBuildType = strawberry.enum(QueryBuildType_)


@strawberry.type
class SemanticEntity:
    """
    Column metadata for generated SQL
    """

    name: str

    @cached_property
    def _split_name(self) -> list[str]:
        """
        Private, cached property that splits the name into node and column parts.
        """
        return self.name.rsplit(SEPARATOR, 1)

    @strawberry.field(description="The node this semantic entity is sourced from")
    async def node(self) -> str:
        """
        Returns the node name that this semantic entity is sourced from
        """
        return self._split_name[0]

    @strawberry.field(
        description="The column on the node this semantic entity is sourced from",
    )
    async def column(self) -> str:
        """
        Returns the column on the node this semantic entity is sourced from
        """
        return self._split_name[1]


@strawberry.type
class ColumnMetadata:
    """
    Column metadata for generated SQL
    """

    name: str
    type: str
    semantic_entity: SemanticEntity | None
    semantic_type: SemanticType | None  # type: ignore


@strawberry.type
class GeneratedSQL:
    """
    Generated SQL for a given node
    """

    node: Node
    sql: str
    columns: list[ColumnMetadata]
    dialect: Dialect  # type: ignore
    druid_cluster: str | None
    upstream_tables: list[str]
    errors: list[DJError]

    @classmethod
    async def from_pydantic(cls, info: Info, obj: GeneratedSQL_):
        """
        Loads a strawberry GeneratedSQL from the original pydantic model.
        """
        from datajunction_server.api.graphql.resolvers.nodes import (
            _attach_git_info,
            get_node_by_name,
        )
        from datajunction_server.api.graphql.utils import resolver_session
        from datajunction_server.database.node import Node as DBNode

        async with resolver_session(info) as session:
            fields = extract_fields(info)
            node_fields = fields.get("node") or {}
            node_obj = await get_node_by_name(
                session=session,
                fields=node_fields,
                name=obj.node.name,
            )

            # Mirror the per-list pre-attach so the sync gitInfo child
            # resolver sees the value it expects on the single-node path.
            if isinstance(node_obj, DBNode) and "git_info" in node_fields:
                await _attach_git_info(info, [node_obj])

            return GeneratedSQL(  # type: ignore
                node=node_obj,
                sql=obj.sql,
                columns=[
                    ColumnMetadata(  # type: ignore
                        name=col.name,
                        type=col.type,
                        semantic_entity=SemanticEntity(name=col.semantic_entity),  # type: ignore
                        semantic_type=SemanticType(col.semantic_type),
                    )
                    for col in obj.columns  # type: ignore
                ],
                dialect=obj.dialect,
                druid_cluster=obj.druid_cluster,
                upstream_tables=obj.upstream_tables,
                errors=obj.errors,
            )


@strawberry.input
class CubeDefinition:
    """
    The cube definition for the query
    """

    cube: Annotated[
        str | None,
        strawberry.argument(
            description="The name of the cube to query",
        ),
    ] = None  # type: ignore
    metrics: Annotated[
        list[str] | None,
        strawberry.argument(
            description="A list of metric node names",
        ),
    ] = None  # type: ignore
    dimensions: Annotated[
        list[str] | None,
        strawberry.argument(
            description="A list of dimension attribute names",
        ),
    ] = None
    filters: Annotated[
        list[str] | None,
        strawberry.argument(
            description="A list of filter SQL clauses",
        ),
    ] = None
    orderby: Annotated[
        list[str] | None,
        strawberry.argument(
            description="A list of order by clauses",
        ),
    ] = None


@strawberry.input
class EngineSettings:
    """
    The engine settings for the query
    """

    name: str = strawberry.field(
        description="The name of the engine used by the generated SQL",
    )
    version: str | None = strawberry.field(
        description="The version of the engine used by the generated SQL",
    )


@strawberry.type
class VersionedRef:
    """
    Versioned reference
    """

    name: str
    version: str


@strawberry.type
class MaterializationUnit:
    """ """

    upstream: VersionedRef
    grain_dimensions: list[VersionedRef]
    measures: list[MetricComponent]
    filter_refs: list[VersionedRef]
    filters: list[str]


@strawberry.type
class MaterializationPlan:
    """ """

    units: list[MaterializationUnit]
