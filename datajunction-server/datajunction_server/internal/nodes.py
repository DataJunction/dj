"""Nodes endpoint helper functions"""

import logging
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from http import HTTPStatus
from typing import Any, cast

from fastapi import BackgroundTasks, Request
from fastapi.responses import JSONResponse
from sqlalchemy import inspect as sqla_inspect
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload, selectinload
from sqlalchemy.orm.attributes import flag_modified

from datajunction_server.api.helpers import (
    dedupe_cube_elements,
    get_attribute_type,
    get_catalog_by_name,
    get_column,
    get_node_by_name,
    get_node_namespace,
    raise_if_node_exists,
    resolve_column,
    resolve_downstream_references,
    validate_cube,
)
from datajunction_server.construction.build_v2 import compile_node_ast
from datajunction_server.database.attributetype import AttributeType, ColumnAttribute
from datajunction_server.database.catalog import Catalog
from datajunction_server.database.column import Column
from datajunction_server.database.dimensionlink import DimensionLink
from datajunction_server.database.history import History
from datajunction_server.database.measure import (
    FrozenMeasure,
    NodeRevisionFrozenMeasure,
)
from datajunction_server.database.metricmetadata import MetricMetadata
from datajunction_server.database.node import (
    MissingParent,
    Node,
    NodeMissingParents,
    NodeRelationship,
    NodeRevision,
)
from datajunction_server.database.partition import Partition
from datajunction_server.database.preaggregation import (
    compute_expression_hash,
    measure_identity_token,
)
from datajunction_server.database.user import OAuthProvider, PrincipalKind, User
from datajunction_server.errors import (
    DJDoesNotExistException,
    DJError,
    DJException,
    DJInvalidInputException,
    DJNodeNotFound,
    ErrorCode,
)
from datajunction_server.internal.access.authorization import (
    AccessChecker,
    AccessDenialMode,
)
from datajunction_server.internal.access.authorization.context import AuthContext
from datajunction_server.internal.caching.interface import Cache
from datajunction_server.internal.custom_metadata import validate_custom_metadata
from datajunction_server.internal.history import ActivityType, EntityType
from datajunction_server.internal.materializations import (
    apply_cube_materialization_swap,
    collect_materialization_teardowns,
    create_new_materialization,
    schedule_materialization_jobs_bg,
    stop_materialization_workflows,
    swap_cube_materializations,
)
from datajunction_server.internal.validation import (
    NodeValidator,
    validate_node_data,
    validate_node_data_v2,
)
from datajunction_server.models.access import (
    Resource,
    ResourceAction,
    ResourceRequest,
)
from datajunction_server.models.attribute import (
    AttributeTypeIdentifier,
    ColumnAttributes,
    UniquenessScope,
)
from datajunction_server.models.base import labelize
from datajunction_server.models.cube import CubeRevisionMetadata
from datajunction_server.models.cube_materialization import (
    UpsertCubeMaterialization,
    principal_refs,
)
from datajunction_server.models.decompose import (
    AggregationRule as DecomposeAggregationRule,
)
from datajunction_server.models.decompose import (
    MetricComponent,
)
from datajunction_server.models.deployment import (
    ChangeTier,
    CubeSpec,
    DeploymentResult,
    bump_version,
    fold_change_tiers,
    version_change_tier,
)
from datajunction_server.models.dimensionlink import (
    JoinLinkInput,
    JoinType,
    LinkDimensionIdentifier,
    missing_join_on_message,
)
from datajunction_server.models.history import status_change_history
from datajunction_server.models.materialization import (
    MaterializationJobTypeEnum,
    UpsertMaterialization,
)
from datajunction_server.models.node import (
    DEFAULT_DRAFT_VERSION,
    DEFAULT_PUBLISHED_VERSION,
    CreateCubeNode,
    CreateNode,
    CreateSourceNode,
    LineageColumn,
    NodeMode,
    NodeOutput,
    NodeStatus,
    UpdateNode,
)
from datajunction_server.models.fixed_grain import fixed_grain_identity
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.query import QueryCreate
from datajunction_server.models.filter_requirements import (
    dump_filter_requirements,
    filter_requirements_identity,
)
from datajunction_server.models.reaggregate import dump_reaggregate_spec
from datajunction_server.models.table_metadata import TableMetadata, TableOwner
from datajunction_server.service_clients import QueryServiceClient
from datajunction_server.sql.dag import (
    _node_output_options,
    get_downstream_nodes,
    get_nodes_with_common_dimensions,
    topological_sort,
)
from datajunction_server.sql.decompose import (
    MetricComponentExtractor,
    component_params_match,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.ast import CompileContext
from datajunction_server.sql.parsing.backends.antlr4 import parse, parse_rule
from datajunction_server.typing import UTCDatetime
from datajunction_server.utils import (
    SEPARATOR,
    Version,
    VersionUpgrade,
    get_namespace_from_name,
    get_settings,
    session_context,
)

_logger = logging.getLogger(__name__)

settings = get_settings()


async def create_a_source_node(
    request: Request,
    session: AsyncSession,
    data: CreateSourceNode,
    current_user: User,
    query_service_client: QueryServiceClient,
    background_tasks: BackgroundTasks,
    access_checker: AccessChecker,
    save_history: Callable,
):
    request_headers = dict(request.headers)
    await raise_if_node_exists(session, data.name)

    # if the node previously existed and now is inactive
    if recreated_node := await create_node_from_inactive(
        new_node_type=NodeType.SOURCE,
        data=data,
        session=session,
        current_user=current_user,
        request_headers=request_headers,
        query_service_client=query_service_client,
        access_checker=access_checker,
        background_tasks=background_tasks,
        save_history=save_history,
        access_target=_create_access_target(data),
    ):
        return recreated_node

    namespace = get_namespace_from_name(data.name)
    await get_node_namespace(
        session=session,
        namespace=namespace,
    )  # Will return 404 if namespace doesn't exist
    data.namespace = namespace

    node = Node(
        name=data.name,
        namespace=data.namespace,
        display_name=data.display_name or f"{data.catalog}.{data.schema_}.{data.table}",
        type=NodeType.SOURCE,
        current_version=0,
        created_by_id=current_user.id,
        # YAML-managed sources can opt out of warehouse introspection by passing
        # missing_table=True. /nodes/{name}/refresh/ then short-circuits instead
        # of overwriting the YAML schema.
        missing_table=data.missing_table,
    )
    catalog = await get_catalog_by_name(session=session, name=data.catalog)

    columns = [
        Column(
            name=column_data.name,
            type=column_data.type,
            dimension=(
                await get_node_by_name(
                    session,
                    name=column_data.dimension,
                    node_type=NodeType.DIMENSION,
                    raise_if_not_exists=False,
                )
            ),
            order=idx,
        )
        for idx, column_data in enumerate(data.columns)
    ]
    node_revision = NodeRevision(
        name=data.name,
        display_name=data.display_name or f"{catalog.name}.{data.schema_}.{data.table}",
        description=data.description,
        type=NodeType.SOURCE,
        status=NodeStatus.VALID,
        catalog_id=catalog.id,
        schema_=data.schema_,
        table=data.table,
        columns=columns,
        parents=[],
        created_by_id=current_user.id,
        query=data.query,
    )
    node.display_name = node_revision.display_name

    # Point the node to the new node revision.
    await save_node(
        session,
        node_revision,
        node,
        data.mode,
        current_user=current_user,
        save_history=save_history,
    )

    return await Node.get_by_name(  # type: ignore
        session,
        node.name,
        options=NodeOutput.response_load_options(),
    )


async def create_a_node(
    data: CreateNode,
    request: Request,
    node_type: NodeType,
    session: AsyncSession,
    current_user: User,
    query_service_client: QueryServiceClient,
    background_tasks: BackgroundTasks,
    access_checker: AccessChecker,
    save_history: Callable,
    cache: Cache,
) -> Node:
    request_headers = dict(request.headers)
    if node_type == NodeType.DIMENSION and not data.primary_key:
        raise DJInvalidInputException("Dimension nodes must define a primary key!")

    await raise_if_node_exists(session, data.name)

    create_access_target = _create_access_target(data)

    # if the node previously existed and now is inactive
    if recreated_node := await create_node_from_inactive(
        new_node_type=node_type,
        data=data,
        session=session,
        current_user=current_user,
        request_headers=request_headers,
        query_service_client=query_service_client,
        background_tasks=background_tasks,
        access_checker=access_checker,
        save_history=save_history,
        cache=cache,
        access_target=create_access_target,
    ):
        return recreated_node  # pragma: no cover

    namespace = get_namespace_from_name(data.name)
    await get_node_namespace(
        session=session,
        namespace=namespace,
    )  # Will return 404 if namespace doesn't exist
    data.namespace = namespace

    node = Node(
        name=data.name,
        namespace=data.namespace,
        type=NodeType(node_type),
        current_version=0,
        created_by_id=current_user.id,
    )
    node_revision = await create_node_revision(data, node_type, session, current_user)

    await validate_custom_metadata(
        session,
        namespace=namespace,
        node_type=node_type,
        custom_metadata=data.custom_metadata,
    )

    column_names = {col.name: col for col in node_revision.columns}
    if data.primary_key:
        if any(key_column not in column_names for key_column in data.primary_key):
            raise DJInvalidInputException(
                f"Some columns in the primary key [{','.join(data.primary_key)}] "
                f"were not found in the list of available columns for the node {node.name}.",
            )
        pk_attribute = await get_attribute_type(
            session=session,
            name=ColumnAttributes.PRIMARY_KEY.value,
            namespace="system",
        )
        for key_column in data.primary_key:
            if key_column in column_names:  # pragma: no cover
                column_names[key_column].attributes.append(
                    ColumnAttribute(attribute_type=pk_attribute),
                )

    await save_node(
        session,
        node_revision,
        node,
        data.mode,
        current_user=current_user,
        save_history=save_history,
    )

    # Scheduled before `derive_frozen_measures`: Starlette's `BackgroundTasks`
    # runs queued tasks sequentially and stops at the first one that raises,
    # so lineage must not be ordered after a task that's allowed to raise on
    # a real bug.
    background_tasks.add_task(
        save_column_level_lineage,
        node_revision_id=node_revision.id,
        current_user=current_user,
        access_target=create_access_target,
    )

    # For metric nodes, derive the referenced frozen measures and save them
    if node.type == NodeType.METRIC:
        background_tasks.add_task(
            derive_frozen_measures,
            node_revision.id,
            current_user=current_user,
            access_target=create_access_target,
        )

    return await Node.get_by_name(  # type: ignore
        session,
        node.name,
        options=NodeOutput.response_load_options(),
    )


async def create_a_cube(
    request: Request,
    session: AsyncSession,
    data: CreateCubeNode,
    current_user: User,
    query_service_client: QueryServiceClient,
    background_tasks: BackgroundTasks,
    access_checker: AccessChecker,
    save_history: Callable,
) -> Node:
    request_headers = dict(request.headers)
    await raise_if_node_exists(session, data.name)

    # if the node previously existed and now is inactive
    if recreated_node := await create_node_from_inactive(
        new_node_type=NodeType.CUBE,
        data=data,
        session=session,
        current_user=current_user,
        request_headers=request_headers,
        query_service_client=query_service_client,
        background_tasks=background_tasks,
        access_checker=access_checker,
        save_history=save_history,
        access_target=_create_access_target(data),
    ):
        return recreated_node  # pragma: no cover

    namespace = get_namespace_from_name(data.name)
    await get_node_namespace(
        session=session,
        namespace=namespace,
    )
    data.namespace = namespace

    await validate_custom_metadata(
        session,
        namespace=namespace,
        node_type=NodeType.CUBE,
        custom_metadata=data.custom_metadata,
    )

    node = Node(
        name=data.name,
        namespace=data.namespace,
        type=NodeType.CUBE,
        current_version=0,
        created_by_id=current_user.id,
    )
    node_revision = await create_cube_node_revision(
        session=session,
        data=data,
        current_user=current_user,
    )
    await save_node(
        session,
        node_revision,
        node,
        data.mode,
        current_user=current_user,
        save_history=save_history,
    )
    return node


def get_node_column(node: Node, column_name: str) -> Column:
    """
    Gets the specified column on a node.

    Resolution order:
      1. Role-qualified identity: `<name>[<role>]` (i.e. name + dimension_column),
         so a caller can target a specific role-played dimension column.
      2. Bare name, when unambiguous (backward compatible).
      3. Bare name that maps to multiple role-played columns -> raise, listing the
         role-qualified options, instead of silently binding the last one.
    """
    return resolve_column(
        node.current.columns,
        column_name,
        node.name,
        node.type,
    )


async def validate_and_build_attribute(
    session: AsyncSession,
    column: Column,
    attribute: AttributeTypeIdentifier,
    node: Node,
) -> ColumnAttribute:
    """
    Run some validation and build column attribute.
    """
    # Verify attribute type exists
    attribute_type = await get_attribute_type(
        session,
        attribute.name,
        attribute.namespace,
    )
    if not attribute_type:
        raise DJDoesNotExistException(
            message=f"Attribute type `{attribute.namespace}"
            f".{attribute.name}` "
            f"does not exist!",
        )

    # Verify that the attribute type is allowed for this node
    if node.type not in attribute_type.allowed_node_types:
        raise DJInvalidInputException(
            message=f"Attribute type `{attribute.namespace}.{attribute_type.name}` "
            f"not allowed on node type `{node.type}`!",
        )

    return ColumnAttribute(
        attribute_type=attribute_type,
        column=column,
    )


async def set_node_column_attributes(
    session: AsyncSession,
    node: Node,
    column_name: str,
    attributes: list[AttributeTypeIdentifier],
    current_user: User,
    save_history: Callable,
) -> list[Column]:
    """
    Sets the column attributes on the node if allowed.
    """
    column = get_node_column(node, column_name)
    existing_attributes = column.attributes
    existing_attributes_map = {
        attr.attribute_type.name: attr for attr in existing_attributes
    }
    await session.refresh(column)
    column.attributes = []
    for attribute in attributes:
        if attribute.name in existing_attributes_map:
            column.attributes.append(existing_attributes_map[attribute.name])
        else:
            column.attributes.append(
                await validate_and_build_attribute(session, column, attribute, node),
            )

    # Validate column attributes by building mapping between
    # attribute scope and columns
    attributes_columns_map = defaultdict(set)
    all_columns = node.current.columns

    for _col in all_columns:
        for attribute in _col.attributes:
            scopes_map = {
                UniquenessScope.NODE: attribute.attribute_type,
                UniquenessScope.COLUMN_TYPE: _col.type,
            }
            attributes_columns_map[
                (  # type: ignore
                    attribute.attribute_type,
                    tuple(
                        scopes_map[item]
                        for item in attribute.attribute_type.uniqueness_scope
                    ),
                )
            ].add(
                _col.cube_element_name if node.type == NodeType.CUBE else _col.name,
            )

    for (attribute, _), columns in attributes_columns_map.items():
        if len(columns) > 1 and attribute.uniqueness_scope:
            column.attributes = existing_attributes
            raise DJInvalidInputException(
                message=f"The column attribute `{attribute.name}` is scoped to be "
                f"unique to the `{attribute.uniqueness_scope}` level, but there "
                "is more than one column tagged with it: "
                f"`{', '.join(sorted(list(columns)))}`",
            )

    session.add(column)
    await save_history(
        event=History(
            entity_type=EntityType.COLUMN_ATTRIBUTE,
            node=node.name,
            activity_type=ActivityType.SET_ATTRIBUTE,
            details={
                "column": (
                    column.cube_element_name
                    if node.type == NodeType.CUBE
                    else column.name
                ),
                "attributes": [attr.model_dump() for attr in attributes],
            },
            user=current_user.username,
        ),
        session=session,
    )
    await session.commit()
    await session.refresh(column)
    return [column]


async def create_node_revision(
    data: CreateNode,
    node_type: NodeType,
    session: AsyncSession,
    current_user: User,
) -> NodeRevision:
    """
    Create a non-source node revision.
    """
    node_revision = NodeRevision(
        name=data.name,
        display_name=(
            data.display_name
            if data.display_name
            else labelize(data.name.split(SEPARATOR)[-1])
        ),
        description=data.description,
        type=node_type,
        status=NodeStatus.VALID,
        query=data.query,
        mode=data.mode,
        reaggregate=(
            dump_reaggregate_spec(data.reaggregate)
            if node_type == NodeType.METRIC
            else None
        ),
        # Passed through for every node type so `extra_validation` can reject
        # it, rather than silently dropping a declaration the author wrote.
        fixed_grain=data.fixed_grain,
        required_filters=dump_filter_requirements(data.required_filters),
        recommended_filters=dump_filter_requirements(data.recommended_filters),
        created_by_id=current_user.id,
        custom_metadata=data.custom_metadata,
    )
    node_validator = await validate_node_data(
        node_revision,
        session,
        required_dimensions=data.required_dimensions or [],
    )

    if node_validator.status == NodeStatus.INVALID:
        if node_revision.mode == NodeMode.DRAFT:
            node_revision.status = NodeStatus.INVALID
        else:
            raise DJInvalidInputException(
                errors=node_validator.errors,
            )
    else:
        node_revision.status = NodeStatus.VALID
    node_revision.missing_parents = [
        MissingParent(name=missing_parent)
        for missing_parent in node_validator.missing_parents_map
    ]
    node_revision.required_dimensions = node_validator.required_dimensions
    node_revision.metric_metadata = (
        MetricMetadata.from_input(data.metric_metadata)
        if node_type == NodeType.METRIC and data.metric_metadata is not None
        else None
    )
    new_parents = [node.name for node in node_validator.dependencies_map]
    catalog_ids = [
        node.catalog_id
        for node in node_validator.dependencies_map
        if node.catalog_id
        and node.catalog.name != settings.seed_setup.virtual_catalog_name
    ]
    if node_revision.mode == NodeMode.PUBLISHED and not len(set(catalog_ids)) <= 1:
        raise DJException(
            f"Cannot create nodes with multi-catalog dependencies: {set(catalog_ids)}",
        )
    default_catalog = await Catalog.get_default_catalog(session)
    fallback_catalog_id = (
        default_catalog.id
        if default_catalog
        else (await Catalog.get_virtual_catalog(session)).id
    )
    catalog_id = next(
        iter(catalog_ids),
        fallback_catalog_id,
    )
    parent_refs = (
        (
            await session.execute(
                select(Node).where(
                    Node.name.in_(  # type: ignore
                        new_parents,
                    ),
                ),
            )
        )
        .unique()
        .scalars()
        .all()
    )
    node_revision.parents = parent_refs
    node_revision.columns = node_validator.columns or []
    if node_revision.type == NodeType.METRIC:
        if node_revision.columns:
            node_revision.columns[0].display_name = node_revision.display_name
            # Bridge legacy metric_metadata.unit onto columns[0].unit so this
            # endpoint produces the same DB state as the deployment
            # orchestrator. Without this, metrics created here have no
            # column.unit while the same node copied via branch fast-path
            # (which routes through the orchestrator) does — causing spec
            # drift that surfaces as cube column inheritance mismatches.
            if (
                node_revision.metric_metadata
                and node_revision.metric_metadata.unit
                and node_revision.columns[0].unit is None
            ):
                from datajunction_server.models.unit import (
                    legacy_unit_to_structured,
                )

                structured = legacy_unit_to_structured(
                    node_revision.metric_metadata.unit,
                )
                if structured is not None:
                    node_revision.columns[0].unit = structured
    node_revision.catalog_id = catalog_id
    return node_revision


async def create_cube_node_revision(
    session: AsyncSession,
    data: CreateCubeNode,
    current_user: User,
) -> NodeRevision:
    """
    Create a cube node revision.
    """
    (
        metric_columns,
        metric_nodes,
        dimension_nodes,
        dimension_columns,
        dimension_roles,
        catalog,
    ) = await validate_cube(
        session,
        data.metrics or [],
        data.dimensions or [],
        require_dimensions=False,
    )
    status = (
        NodeStatus.VALID
        if (
            all(metric.current.status == NodeStatus.VALID for metric in metric_nodes)
            and all(dim.current.status == NodeStatus.VALID for dim in dimension_nodes)
        )
        else NodeStatus.INVALID
    )

    # Build the "columns" for this node based on the cube elements. These are used
    # for marking partition columns when the cube gets materialized.
    node_columns = []
    # Role suffix per cube element, aligned to metric_columns + dimension_columns.
    # Metrics never carry a role; validate_cube returns dimension_roles 1:1 with
    # the resolved dimension_columns, so a silently-skipped (unresolvable)
    # dimension reference can't shift roles onto the wrong column.
    element_roles = [None] * len(metric_columns) + dimension_roles
    for idx, col in enumerate(metric_columns + dimension_columns):
        await session.refresh(col, ["node_revision"])
        referenced_node = col.node_revision
        full_element_name = (
            referenced_node.name  # type: ignore
            if referenced_node.type == NodeType.METRIC  # type: ignore
            else f"{referenced_node.name}.{col.name}"  # type: ignore
        )
        node_column = Column(
            name=full_element_name,
            display_name=referenced_node.display_name
            if referenced_node.type == NodeType.METRIC
            else col.display_name,
            type=col.type,
            unit=col.unit,
            attributes=[
                ColumnAttribute(attribute_type_id=attr.attribute_type_id)
                for attr in col.attributes
            ],
            order=idx,
        )
        if element_roles[idx]:
            node_column.dimension_column = element_roles[idx]

        node_columns.append(node_column)

    node_revision = NodeRevision(
        name=data.name,
        display_name=data.display_name or labelize(data.name.split(SEPARATOR)[-1]),
        description=data.description,
        type=NodeType.CUBE,
        query="",
        columns=node_columns,
        cube_elements=dedupe_cube_elements(metric_columns + dimension_columns),
        parents=list(set(dimension_nodes + metric_nodes)),
        status=status,
        catalog=catalog,
        created_by_id=current_user.id,
        mode=data.mode,
        cube_filters=data.filters or None,
        custom_metadata=data.custom_metadata,
    )
    return node_revision


def _create_access_target(
    data: CreateSourceNode | CreateNode | CreateCubeNode,
) -> Resource:
    """
    The resource a create endpoint governs: the node's target namespace.

    Background work scheduled by a create re-authorizes this rather than the node
    (see ``_background_write_allowed``), including on the re-creation path, which
    routes through the update helper.
    """
    return Resource.from_namespace(data.namespace or get_namespace_from_name(data.name))


async def _background_write_allowed(
    session: AsyncSession,
    access_target: Resource,
    current_user: User,
    action_description: str,
) -> bool:
    """
    Whether ``current_user`` may WRITE ``access_target``.

    Background tasks mutate after the response has returned, outside the request's
    AccessChecker, so they re-authorize here instead of trusting the scheduling
    caller. The target is supplied by that caller rather than derived here,
    because the endpoints do not all govern the same resource: node creation
    authorizes the target namespace while updates authorize the node. Deriving a
    node request here would deny the create path, whose grant may be a namespace
    scope that no node pattern matches.

    Denials are logged and skip the mutation rather than raising, since the
    callers swallow exceptions and an exception would be indistinguishable from
    a failure.
    """
    access_checker = AccessChecker(await AuthContext.from_user(session, current_user))
    access_checker.add_request(
        ResourceRequest(verb=ResourceAction.WRITE, access_object=access_target),
    )
    decisions = await access_checker.check(on_denied=AccessDenialMode.RETURN)
    if any(not decision.approved for decision in decisions):
        _logger.warning(
            "Skipping %s for %s %s: %s lacks WRITE",
            action_description,
            access_target.resource_type.value,
            access_target.name,
            current_user.username,
        )
        return False
    return True


async def derive_frozen_measures(
    node_revision_id: int,
    current_user: User,
    access_target: Resource,
) -> list[FrozenMeasure]:
    """
    Find or create frozen measures for a metric.

    For base metrics: extracts aggregation components from the metric query.
    For derived metrics: collects components from referenced base metrics.

    Used by the background-task call sites (``create_a_node_revision``,
    ``revalidate_node``) where the HTTP response has already returned and
    the derivation runs asynchronously. Opens its own session and commits
    on completion. The deployment path uses ``derive_frozen_measures_bulk``
    instead to batch DB work across all metrics in a single transaction.

    Runs after the response, so it authorizes ``current_user`` for WRITE on
    ``access_target`` -- the resource the scheduling endpoint governed -- rather
    than trusting that caller to have checked (#2234 step 0).
    """
    try:
        async with session_context() as session:
            if not await _background_write_allowed(
                session,
                access_target,
                current_user,
                "deriving frozen measures",
            ):
                return []
            result = await _derive_frozen_measures_impl(node_revision_id, session)
            await session.commit()
            return result
    except Exception:
        # Re-raise exceptions so extraction failures are logged by Starlette
        # instead of silently saving a metric with an empty measures list.
        # This runs as a BackgroundTask after the HTTP response is sent.
        # Note: BackgroundTasks abort on the first exception, so this must be
        # scheduled after other critical tasks (like save_column_level_lineage).
        _logger.exception(
            "Error deriving frozen measures for node revision %s",
            node_revision_id,
        )
        raise


async def _derive_frozen_measures_impl(
    node_revision_id: int,
    session: AsyncSession,
) -> list[FrozenMeasure]:
    """Core derivation logic. Does not commit — caller is responsible."""
    node_revision = cast(
        NodeRevision,
        await NodeRevision.get_by_id(
            session=session,
            node_revision_id=node_revision_id,
            options=[
                joinedload(NodeRevision.parents).joinedload(Node.current),
            ],
        ),
    )
    if not node_revision:
        return []  # pragma: no cover

    frozen_measures: list[FrozenMeasure] = []
    if not node_revision.parents:
        return frozen_measures  # pragma: no cover

    # Extract components using the node revision ID.
    # The extractor auto-detects base vs derived metrics.
    extractor = MetricComponentExtractor(node_revision.id)
    measures, derived_sql = await extractor.extract(
        session,
        validate_fixed_grain_windows=False,
    )

    node_revision.derived_expression = str(derived_sql)

    # Use the first direct parent for the frozen measure upstream_revision_id
    await session.refresh(node_revision.parents[0], ["current"])
    upstream_revision_id = node_revision.parents[0].current.id

    for measure in measures:
        frozen_measure = await FrozenMeasure.get_by_name(
            session=session,
            name=measure.name,
        )
        if frozen_measure:
            _raise_if_frozen_measure_conflicts(frozen_measure, measure)
        if not frozen_measure and measure.aggregation:
            frozen_measure = _new_frozen_measure(measure, upstream_revision_id)
            session.add(frozen_measure)
        if frozen_measure:
            frozen_measure.used_by_node_revisions.append(node_revision)
            frozen_measures.append(frozen_measure)
    return frozen_measures


async def derive_frozen_measures_bulk(
    session: AsyncSession,
    node_revision_ids: list[int],
) -> None:
    """Batched equivalent of `derive_frozen_measures` for many metric revisions.

    The per-revision entry point issues N × (2 + avg_measures) DB queries for a
    deployment of N metrics: one `NodeRevision.get_by_id`, one
    `_load_metric_data`, and one `FrozenMeasure.get_by_name` per measure. This
    bulk path replaces all of that with:

      * one query to load all target revisions + their parent chain eagerly,
      * zero-DB `MetricComponentExtractor.extract` calls (via the extractor's
        `nodes_cache` / `parent_map` params), and
      * one batch `SELECT` against FrozenMeasure.name IN (...).

    Caller owns the transaction and commit; used by the deployment
    orchestrator inside its SAVEPOINT so derivation is atomic with the rest
    of the deployment (and rolled back naturally on dry-run).
    """
    if not node_revision_ids:
        return

    # 1. Load target revisions with parents + parent.current + grandparent chain.
    #    Two selectinload levels cover the common metric-parent chain depths
    #    (base metrics: depth 0; single-level derived: depth 1). Deeper chains
    #    are expanded iteratively below.
    revisions = (
        (
            await session.execute(
                select(NodeRevision)
                .where(NodeRevision.id.in_(node_revision_ids))
                .options(
                    joinedload(NodeRevision.node),
                    selectinload(NodeRevision.parents)
                    .joinedload(Node.current)
                    .options(
                        selectinload(NodeRevision.parents).joinedload(Node.current),
                    ),
                ),
            )
        )
        .unique()
        .scalars()
        .all()
    )
    if not revisions:  # pragma: no cover
        return

    # 2. Build the caches MetricComponentExtractor.extract expects. The
    #    two-level selectinload above is enough for the common depth-2
    #    metric chain (deployed derived metric → base metric → source);
    #    deeper chains rely on SQLAlchemy's session identity map to
    #    populate any already-known intermediates.
    nodes_cache: dict[str, Node] = {}
    parent_map: dict[str, list[str]] = {}
    for rev in revisions:
        nodes_cache[rev.node.name] = rev.node
        parent_map[rev.node.name] = [p.name for p in rev.parents]
        for parent in rev.parents:
            nodes_cache.setdefault(parent.name, parent)
            if (
                parent.current
                and parent.type == NodeType.METRIC
                and parent.name not in parent_map
            ):
                parent_map[parent.name] = [gp.name for gp in parent.current.parents]
                for grandparent in parent.current.parents:
                    nodes_cache.setdefault(grandparent.name, grandparent)

    # 3. Per-metric extract with caches — zero DB calls in this loop.
    extraction_results: list[tuple[NodeRevision, list]] = []
    for rev in revisions:
        extractor = MetricComponentExtractor(rev.id)
        measures, derived_sql = await extractor.extract(
            session,
            nodes_cache=nodes_cache,
            parent_map=parent_map,
            metric_node=rev.node,
            validate_fixed_grain_windows=False,
        )
        rev.derived_expression = str(derived_sql)
        extraction_results.append((rev, measures))

    # 4. Batch-fetch all existing FrozenMeasures matching any extracted name.
    all_measure_names = {m.name for _, measures in extraction_results for m in measures}
    fm_by_name: dict[str, FrozenMeasure] = {}
    if all_measure_names:
        existing_fms = (
            (
                await session.execute(
                    select(FrozenMeasure).where(
                        FrozenMeasure.name.in_(list(all_measure_names)),
                    ),
                )
            )
            .scalars()
            .all()
        )
        fm_by_name = {fm.name: fm for fm in existing_fms}

    # 5. Link / create in-memory. New FrozenMeasures added to fm_by_name so a
    #    later metric in the same deployment referencing the same measure
    #    reuses the freshly-added row instead of creating a duplicate.
    for rev, measures in extraction_results:
        if not rev.parents:
            continue  # pragma: no cover
        upstream_revision_id = rev.parents[0].current.id
        for measure in measures:
            frozen_measure = fm_by_name.get(measure.name)
            if frozen_measure is None:
                if not measure.aggregation:
                    continue
                frozen_measure = _new_frozen_measure(measure, upstream_revision_id)
                session.add(frozen_measure)
                fm_by_name[measure.name] = frozen_measure
            else:
                _raise_if_frozen_measure_conflicts(frozen_measure, measure)
            frozen_measure.used_by_node_revisions.append(rev)


# Declarations that ride on the aggregation rule but are not part of a measure's
# identity, so two metrics differing only in grain share one frozen measure.
#
# Comparison and persistence must agree on this set. When they drift, the stored
# rule depends on whichever metric happened to create the measure first.
_METRIC_LEVEL_RULE_FIELDS = frozenset({"reaggregate", "fixed_grain"})


def _aggregation_rule_identity(rule: DecomposeAggregationRule) -> dict[str, Any]:
    """Return the stable JSON shape used for frozen-measure rule comparison."""
    # `[]` survives `exclude_none`, keeping the global grain distinct from absent.
    return rule.model_dump(
        mode="json",
        exclude_none=True,
        exclude=set(_METRIC_LEVEL_RULE_FIELDS),
    )


def _frozen_measure_rule(rule: DecomposeAggregationRule) -> DecomposeAggregationRule:
    """
    Return the metric-independent rule persisted on a shared frozen measure.
    """
    return rule.model_copy(
        update={field: None for field in _METRIC_LEVEL_RULE_FIELDS},
    )


def _new_frozen_measure(
    measure: MetricComponent,
    upstream_revision_id: int,
) -> FrozenMeasure:
    """Construct a shared frozen measure without metric-level policy."""
    if not measure.aggregation:  # pragma: no cover
        raise ValueError("Frozen measures require an aggregation")
    return FrozenMeasure(
        name=measure.name,
        upstream_revision_id=upstream_revision_id,
        expression=measure.expression,
        aggregation=measure.aggregation,
        params=measure.params,
        rule=_frozen_measure_rule(measure.rule),
        used_by_node_revisions=[],
    )


def _raise_if_frozen_measure_conflicts(
    frozen_measure: FrozenMeasure,
    measure: MetricComponent,
) -> None:
    """
    Prevent component-name collisions from reusing a different frozen measure.
    """
    if (
        frozen_measure.expression == measure.expression
        and frozen_measure.aggregation == measure.aggregation
        and component_params_match(measure, frozen_measure.params)
        and _aggregation_rule_identity(frozen_measure.rule)
        == _aggregation_rule_identity(measure.rule)
    ):
        return

    raise DJInvalidInputException(
        f"Frozen measure `{measure.name}` already exists with a different "
        "expression, aggregation, aggregation rule, or tuning parameters.",
    )


async def save_node(
    session: AsyncSession,
    node_revision: NodeRevision,
    node: Node,
    node_mode: NodeMode,
    current_user: User,
    save_history: Callable,
):
    """
    Saves the newly created node revision
    Links the node and node revision together and saves them
    """
    node_revision.node = node
    node_revision.version = (
        str(DEFAULT_DRAFT_VERSION)
        if node_mode == NodeMode.DRAFT
        else str(DEFAULT_PUBLISHED_VERSION)
    )
    node.current_version = node_revision.version
    node_revision.extra_validation()
    node.owners.append(current_user)

    session.add(node)
    await save_history(
        event=History(
            node=node.name,
            entity_type=EntityType.NODE,
            entity_name=node.name,
            activity_type=ActivityType.CREATE,
            user=current_user.username,
        ),
        session=session,
    )
    await session.commit()
    await session.refresh(node, ["current"])
    newly_valid_nodes = await resolve_downstream_references(
        session=session,
        node_revision=node_revision,
        current_user=current_user,
        save_history=save_history,
    )
    await propagate_valid_status(
        session=session,
        valid_nodes=newly_valid_nodes,
        catalog_id=node.current.catalog_id,
        current_user=current_user,
        save_history=save_history,
    )
    await session.refresh(node.current)


async def copy_to_new_node(
    session: AsyncSession,
    existing_node_name: str,
    new_name: str,
    current_user: User,
    save_history: Callable,
) -> Node:
    """
    Copies the existing node to a new node with a new name.
    """
    node = await Node.get_by_name(
        session,
        existing_node_name,
        options=[
            joinedload(Node.current).options(
                *NodeRevision.default_load_options(),
                joinedload(NodeRevision.missing_parents),
                selectinload(NodeRevision.cube_elements),
            ),
            joinedload(Node.tags),
        ],
    )
    old_revision = node.current  # type: ignore
    new_node = Node(
        name=new_name,
        type=node.type,  # type: ignore
        display_name=node.display_name,  # type: ignore
        namespace=".".join(new_name.split(".")[:-1]),
        current_version=node.current_version,  # type: ignore
        created_at=node.created_at,  # type: ignore
        deactivated_at=node.deactivated_at,  # type: ignore
        tags=node.tags,  # type: ignore
        missing_table=node.missing_table,  # type: ignore
        created_by_id=current_user.id,
        owners=[current_user],
    )
    new_revision = NodeRevision(
        name=new_name,
        display_name=old_revision.display_name,
        type=old_revision.type,
        description=old_revision.description,
        query=old_revision.query,
        mode=old_revision.mode,
        version=old_revision.version,
        node=new_node,
        catalog=old_revision.catalog,
        schema_=old_revision.schema_,
        table=old_revision.table,
        required_dimensions=[rd.copy() for rd in old_revision.required_dimensions],
        metric_metadata=old_revision.metric_metadata,
        reaggregate=old_revision.reaggregate,
        fixed_grain=old_revision.fixed_grain,
        required_filters=old_revision.required_filters,
        recommended_filters=old_revision.recommended_filters,
        cube_elements=list(old_revision.cube_elements),
        cube_filters=old_revision.cube_filters,
        status=old_revision.status,
        parents=old_revision.parents,
        missing_parents=[
            MissingParent(name=missing_parent.name)
            for missing_parent in old_revision.missing_parents
        ],
        columns=[col.copy() for col in old_revision.columns],
        # TODO: availability and materializations are missing here
        lineage=old_revision.lineage,
        created_by_id=current_user.id,
        custom_metadata=old_revision.custom_metadata,
    )

    # Assemble new dimension links, where each link will need to have their join SQL rewritten
    new_dimension_links = []
    for link in old_revision.dimension_links:
        join_ast = link.join_sql_ast()
        for col in join_ast.find_all(ast.Column):
            if str(col.alias_or_name.namespace) == old_revision.name:
                col.alias_or_name.namespace = ast.Name(new_name)
        new_join_sql = str(
            join_ast.select.from_.relations[-1].extensions[-1].criteria.on,
        )
        new_dimension_links.append(
            DimensionLink(
                node_revision=new_revision,
                dimension_id=link.dimension_id,
                join_sql=new_join_sql,
                join_type=link.join_type,
                join_cardinality=link.join_cardinality,
                role=link.role,
                materialization_conf=link.materialization_conf,
                default_value=link.default_value,
                default_values=link.default_values,
                spark_hints=link.spark_hints,
            ),
        )
    new_revision.dimension_links = new_dimension_links

    # Reset the version of the new node
    new_revision.version = (
        str(DEFAULT_DRAFT_VERSION)
        if new_revision.mode == NodeMode.DRAFT
        else str(DEFAULT_PUBLISHED_VERSION)
    )
    new_node.current_version = new_revision.version
    session.add(new_revision)
    session.add(new_node)
    await session.commit()
    await save_history(
        event=History(
            node=new_node.name,
            entity_type=EntityType.NODE,
            entity_name=new_node.name,
            activity_type=ActivityType.CREATE,
            user=current_user.username,
            details={"copied_from": node.name},  # type: ignore
        ),
        session=session,
    )
    await session.refresh(new_node, ["current"])  # type: ignore

    # If the new node makes any downstream nodes valid, propagate
    newly_valid_nodes = await resolve_downstream_references(
        session=session,
        node_revision=new_revision,
        current_user=current_user,
        save_history=save_history,
    )
    await propagate_valid_status(
        session=session,
        valid_nodes=newly_valid_nodes,
        catalog_id=new_node.current.catalog_id,  # type: ignore
        current_user=current_user,
        save_history=save_history,
    )
    await session.refresh(new_node, ["current"])  # type: ignore
    return node  # type: ignore


def _copy_status(results: list[DeploymentResult]):
    """Whether a copy's deployment counts as having succeeded."""
    from datajunction_server.models.deployment import DeploymentStatus

    tolerated = {
        DeploymentResult.Status.SUCCESS,
        DeploymentResult.Status.SKIPPED,
        DeploymentResult.Status.INVALID,
        DeploymentResult.Status.WARNING,
    }
    return (
        DeploymentStatus.SUCCESS
        if all(result.status in tolerated for result in results)
        else DeploymentStatus.FAILED
    )


async def copy_nodes_to_namespace(
    session: AsyncSession,
    source_namespace: str,
    target_namespace: str,
    current_user: User,
) -> list[DeploymentResult]:
    """
    Copies all nodes from source namespace to target namespace.

    Uses the deployment infrastructure to properly handle all node types,
    including cubes with their metrics/dimensions references.

    This works by:
    1. Exporting node specs from source namespace (with ${prefix} injection)
    2. Deploying those specs to the target namespace

    Args:
        session: Database session
        source_namespace: Namespace to copy from (e.g., "sales.main")
        target_namespace: Namespace to copy to (e.g., "sales.feature_x")
        current_user: User performing the operation

    Returns:
        List of deployment results for each node
    """
    import uuid

    from datajunction_server.database.deployment import Deployment
    from datajunction_server.internal.deployment.checks import governing_check_specs
    from datajunction_server.internal.deployment.deployment import deploy
    from datajunction_server.internal.deployment.utils import DeploymentContext
    from datajunction_server.internal.namespaces import get_node_specs_for_export
    from datajunction_server.models.deployment import DeploymentSpec

    # Get all node specs from source namespace with ${prefix} injection
    node_specs = await get_node_specs_for_export(session, source_namespace)

    if not node_specs:
        return []

    # Reuse the exported SQL analysis and columns. The deployment still checks
    # structural dependencies and rejects invalid published definitions.
    for spec in node_specs:
        spec._skip_validation = True

    _logger.info(
        "Copying %d nodes from '%s' to '%s' via deployment",
        len(node_specs),
        source_namespace,
        target_namespace,
    )

    checks, rulesets = await governing_check_specs(session, source_namespace)

    # Create deployment spec for target namespace
    deployment_spec = DeploymentSpec(
        namespace=target_namespace,
        nodes=node_specs,
        checks=checks,
        rulesets=rulesets,
    )

    # Create minimal deployment context (only current_user is used by orchestrator)
    context = DeploymentContext(current_user=current_user)

    # Deploy nodes to target namespace
    deployment_id = str(uuid.uuid4())
    execute_result = await deploy(
        session=session,
        deployment_id=deployment_id,
        deployment=deployment_spec,
        context=context,
    )

    # Recorded so the copy's governance is discoverable afterwards: the checks
    # a node is evaluated against are read from the deployment that wrote it.
    #
    session.add(
        Deployment(
            uuid=uuid.UUID(deployment_id),
            namespace=target_namespace,
            spec=deployment_spec.model_dump(),
            status=_copy_status(execute_result.results),
            created_by_id=current_user.id,
        ),
    )
    await session.flush()

    _logger.info(
        "Deployed %d changes to '%s'",
        len(execute_result.results),
        target_namespace,
    )

    return execute_result.results


async def update_any_node(
    name: str,
    data: UpdateNode,
    session: AsyncSession,
    request_headers: dict[str, str],
    query_service_client: QueryServiceClient,
    current_user: User,
    save_history: Callable,
    background_tasks: BackgroundTasks = None,
    access_checker: AccessChecker | None = None,
    refresh_materialization: bool = False,
    cache: Cache | None = None,
) -> Node:
    """
    Node update helper function that handles updating any node
    """
    node = await Node.get_by_name(
        session,
        name,
        for_update=True,
        include_inactive=True,
        options=[
            selectinload(Node.current).options(*NodeRevision.default_load_options()),
            selectinload(Node.owners),
        ],
        raise_if_not_exists=True,
    )
    node = cast(Node, node)

    if data.owners and data.owners != [owner.username for owner in node.owners]:
        await update_owners(session, node, data.owners, current_user, save_history)

    # Honor an explicit PATCH so that a warehouse-introspected source can be
    # flipped to a YAML-managed one (and back).
    if (
        node.type == NodeType.SOURCE  # type: ignore
        and data.missing_table is not None
        and node.missing_table != data.missing_table  # type: ignore
    ):
        node.missing_table = data.missing_table  # type: ignore
        session.add(node)

    if data.custom_metadata is not None:
        await validate_custom_metadata(
            session,
            namespace=node.namespace,
            node_type=node.type,  # type: ignore[arg-type]
            custom_metadata=data.custom_metadata,
        )

    if node.type == NodeType.CUBE:  # type: ignore
        node = cast(Node, await Node.get_cube_by_name(session, name))
        node_revision = await update_cube_node(
            session,
            node.current,  # type: ignore
            data,
            request_headers=request_headers,
            query_service_client=query_service_client,
            current_user=current_user,
            background_tasks=background_tasks,
            access_checker=access_checker,  # type: ignore
            save_history=save_history,
            refresh_materialization=refresh_materialization,
        )
        return node_revision.node if node_revision else node
    return await update_node_with_query(
        name,
        data,
        session,
        request_headers=request_headers,
        query_service_client=query_service_client,
        current_user=current_user,
        background_tasks=background_tasks,
        access_checker=access_checker,  # type: ignore
        save_history=save_history,
        cache=cache,
    )


async def update_node_with_query(
    name: str,
    data: UpdateNode,
    session: AsyncSession,
    *,
    request_headers: dict[str, str],
    query_service_client: QueryServiceClient,
    current_user: User,
    background_tasks: BackgroundTasks,
    access_checker: AccessChecker,
    save_history: Callable,
    cache: Cache | None = None,
    access_target: Resource | None = None,
) -> Node:
    """
    Update the named node with the changes defined in the UpdateNode object.
    Propagate these changes to all of the node's downstream children.

    ``access_target`` is the resource the calling endpoint authorized, used by the
    background work scheduled below. It defaults to the node, which is what the
    update endpoint governs; re-creating an inactive node routes here from the
    create endpoint, which governs the target namespace instead.

    Note: this function works for both source nodes and nodes with query (transforms,
    dimensions, metrics). We should update it to separate out the logic for source nodes
    """
    node = await Node.get_by_name(
        session,
        name,
        options=[
            joinedload(Node.current).options(*NodeRevision.default_load_options()),
            selectinload(Node.owners),
        ],
        include_inactive=True,
    )
    node = cast(Node, node)
    old_revision = node.current  # type: ignore
    new_revision = await create_new_revision_from_existing(
        session=session,
        old_revision=old_revision,
        node=node,  # type: ignore
        current_user=current_user,
        data=data,
    )

    if not new_revision:
        return node  # type: ignore

    # Disable autoflush to prevent partial state from being persisted if an error
    # occurs during revision creation. This ensures that node.current_version and
    # the new NodeRevision are committed atomically.
    with session.no_autoflush:
        node.current_version = new_revision.version  # type: ignore

        new_revision.extra_validation()

        session.add(new_revision)
        session.add(node)
        await save_history(
            event=node_update_history_event(new_revision, current_user),
            session=session,
        )

        if new_revision.status != old_revision.status:  # type: ignore
            await save_history(
                event=status_change_history(
                    new_revision,  # type: ignore
                    old_revision.status,
                    new_revision.status,  # type: ignore
                    current_user=current_user,
                ),
                session=session,
            )
        await session.commit()

    await session.refresh(new_revision)
    await session.refresh(node)

    # Handle materializations: Note that this must be done after we commit the new revision,
    # as otherwise the SQL build won't know about the new revision's query
    await session.refresh(old_revision, ["materializations"])
    await session.refresh(old_revision, ["columns"])
    active_materializations = [
        mat for mat in old_revision.materializations if not mat.deactivated_at
    ]

    await session.refresh(new_revision, ["materializations"])
    if active_materializations and new_revision.query != old_revision.query:
        for old in active_materializations:
            new_revision.materializations.append(
                await create_new_materialization(
                    session,
                    new_revision,
                    UpsertMaterialization(  # type: ignore
                        name=old.name,
                        config=old.config,
                        schedule=old.schedule,
                        strategy=old.strategy,
                        job=MaterializationJobTypeEnum.find_match(old.job).value.name,
                    )
                    if old.job != MaterializationJobTypeEnum.DRUID_CUBE.value.job_class
                    else (
                        UpsertCubeMaterialization(
                            job=MaterializationJobTypeEnum.find_match(
                                old.job,
                            ).value.name,
                            strategy=old.strategy,
                            schedule=old.schedule,
                            lookback_window=old.lookback_window,
                        )
                    ),
                    access_checker,
                    current_user=current_user,
                ),
            )
        background_tasks.add_task(
            schedule_materialization_jobs_bg,
            node_revision_id=node.current.id,  # type: ignore
            materialization_names=[
                mat.name
                for mat in node.current.materializations  # type: ignore
            ],
            query_service_client=query_service_client,
            request_headers=request_headers,
        )
        session.add(new_revision)
        await session.commit()

    if background_tasks:  # pragma: no cover
        background_tasks.add_task(
            save_column_level_lineage,
            node_revision_id=new_revision.id,
            current_user=current_user,
            access_target=access_target or Resource.from_node(new_revision),
        )
        # TODO: Do not save this until:
        #   1. We get to the bottom of why there are query building discrepancies
        #   2. We audit our database calls to defer pulling the query_ast in most cases
        # background_tasks.add_task(
        #     save_query_ast,
        #     session=session,
        #     node_name=new_revision.name,
        # )

    history_events = {}
    old_columns_map = {col.name: col.type for col in old_revision.columns}

    await session.refresh(new_revision, ["columns"])
    await session.refresh(old_revision)
    history_events[node.name] = {  # type: ignore
        "name": node.name,  # type: ignore
        "current_version": node.current_version,  # type: ignore
        "previous_version": old_revision.version,
        "updated_columns": [
            col.name
            for col in new_revision.columns  # type: ignore
            if col.name not in old_columns_map or old_columns_map[col.name] != col.type
        ],
    }

    background_tasks.add_task(
        propagate_update_downstream,
        node,
        current_user=current_user,
        save_history=save_history,
        cache=cache,
        # Downstream cubes inherit this tier: a cube's own shape can be identical
        # across an upstream change that alters every row it serves.
        change_tier=version_change_tier(old_revision.version, node.current_version),  # type: ignore
        query_service_client=query_service_client,
        request_headers=request_headers,
    )
    await session.refresh(node, ["current"])
    await session.refresh(node.current, ["materializations"])  # type: ignore
    await session.refresh(node, ["owners"])  # type: ignore
    return node  # type: ignore


async def update_owners(
    session: AsyncSession,
    node: Node,
    new_owner_usernames: list[str],
    current_user: "User",
    save_history: Callable,
):
    """
    Update the owners of this node to match the given usernames.
    """
    from datajunction_server.internal.history import ActivityType, EntityType

    existing_owners = node.owners
    users = await User.get_by_usernames(session, usernames=new_owner_usernames)
    node.owners = users
    session.add(node)

    event = History(
        entity_type=EntityType.NODE,
        entity_name=node.name,
        node=node.name,
        activity_type=ActivityType.UPDATE,
        details={
            "version": node.current_version,
            "old_owners": [owner.username for owner in existing_owners],
            "new_owners": [owner.username for owner in node.owners],  # type: ignore
        },
        user=current_user.username,
    )
    await save_history(
        event=event,
        session=session,
    )
    await session.commit()


async def apply_table_owner(
    session: AsyncSession,
    node: Node,
    owner: TableOwner,
    save_history: Callable,
    current_user: User,
) -> bool:
    """
    Set the node's owners to exactly the table's owner.

    Returns True when a change was made. Creates the user if absent, keyed on
    ``owner.username`` -- the query service is responsible for mapping its
    catalog's identity to a DJ username, since DJ usernames are not universally
    emails. Never clears owners: the caller only invokes this with a resolved
    owner.

    Owners live on ``Node`` rather than ``NodeRevision``, so this never forks a
    revision. The caller is responsible for committing.
    """
    await session.refresh(node, ["owners"])
    old_owners = [existing.username for existing in node.owners]
    if old_owners == [owner.username]:
        return False

    user = await User.get_by_username(session, owner.username)
    if user is None:
        user = User(
            username=owner.username,
            email=owner.email,
            name=owner.display_name or owner.username,
            oauth_provider=OAuthProvider.BASIC,
            kind=PrincipalKind.GROUP if owner.is_group else PrincipalKind.USER,
        )
        session.add(user)
        await session.flush()

    node.owners = [user]
    session.add(node)
    await save_history(
        event=History(
            entity_type=EntityType.NODE,
            entity_name=node.name,
            node=node.name,
            activity_type=ActivityType.UPDATE,
            details={"old_owners": old_owners, "new_owners": [owner.username]},
            # The actor is whoever ran the refresh, not the new owner -- the new
            # owner is the object of the change. `get_node_creator`-style callers
            # read this field, so it has to name a real actor.
            user=current_user.username,
        ),
        session=session,
    )
    return True


async def apply_table_primary_key(
    session: AsyncSession,
    node: Node,
    primary_key: list[str],
    current_user: User,
    save_history: Callable,
) -> bool:
    """
    Set the primary key attribute from the catalog's primary key.

    Fill-when-empty: if the node already declares a primary key, leave it alone.
    A primary key is structural -- dimension joins and cube grain depend on it --
    so a hand-chosen one is a deliberate modelling decision and the catalog is
    not automatically more right than the person who set it.

    Goes through set_node_column_attributes so the attribute's uniqueness scopes
    are validated the same way a manual change is, and so any other attribute
    already on the column is preserved rather than replaced.
    """
    if not primary_key or node.current.primary_key():
        return False

    by_name = {column.name: column for column in node.current.columns}
    changed = False
    for column_name in primary_key:
        column = by_name.get(column_name)
        if column is None:
            # The catalog named a column the node does not have; the column diff
            # elsewhere in refresh is what reconciles that, not this.
            continue
        attributes = [
            AttributeTypeIdentifier(name=attribute.attribute_type.name)
            for attribute in column.attributes
        ]
        attributes.append(
            AttributeTypeIdentifier(name=ColumnAttributes.PRIMARY_KEY.value),
        )
        await set_node_column_attributes(
            session,
            node,
            column_name,
            attributes,
            current_user=current_user,
            save_history=save_history,
        )
        changed = True
    return changed


def describe_column_changes(
    existing: list[Column],
    incoming: list[Column],
) -> dict:
    """
    Describe how a table's columns changed, for the audit trail.

    Returns the same keys ``revalidate`` already records -- ``type_changes``,
    ``added_columns``, ``removed_columns`` -- so a version bump is explained the
    same way however it was triggered. Empty when nothing changed, so the result
    doubles as the "did anything change" test.

    Type changes matter beyond documentation: a source column changing type can
    change the value of a metric computed from it, so a refresh that silently
    bumps a version leaves no way to explain a number that moved.
    """
    existing_by_name = {column.name: column for column in existing}
    incoming_by_name = {column.name: column for column in incoming}

    changes: dict = {}
    type_changes = [
        {
            "column": name,
            "from": str(existing_by_name[name].type),
            "to": str(column.type),
        }
        for name, column in incoming_by_name.items()
        if name in existing_by_name
        and str(existing_by_name[name].type) != str(column.type)
    ]
    added = sorted(set(incoming_by_name) - set(existing_by_name))
    removed = sorted(set(existing_by_name) - set(incoming_by_name))

    if type_changes:
        changes["type_changes"] = type_changes
    if added:
        changes["added_columns"] = added
    if removed:
        changes["removed_columns"] = removed
    return changes


def apply_table_descriptions(
    session: AsyncSession,
    revision: NodeRevision,
    table_metadata: TableMetadata,
) -> bool:
    """
    Fill in the node's and columns' descriptions from the warehouse table.

    Fill-when-empty, never overwrite: a description is curated prose that
    someone may have written in DJ, and the table's comment is not automatically
    the better one. This only closes the gap where DJ has nothing.

    Applied in place rather than by forking a revision -- a comment is not a
    schema change, and the caller commits.
    """
    changed = False

    if table_metadata.description and not revision.description:
        revision.description = table_metadata.description
        changed = True

    incoming = {
        column.name: column.description
        for column in table_metadata.columns
        if column.description
    }
    for column in revision.columns:
        description = incoming.get(column.name)
        if description and not column.description:
            column.description = description
            changed = True

    if changed:
        session.add(revision)
    return changed


def cube_changed_fields(
    old_revision: NodeRevision,
    new_cube: CreateCubeNode,
) -> tuple[list[str], list[str]]:
    """
    Compare a cube's current revision against the fully resolved cube about to
    replace it, returning the fields whose value changed and the fields whose
    contents only moved. `CubeSpec.change_tier` turns those two into a version bump.

    Compares against the resolved `CreateCubeNode`, not the raw `UpdateNode` payload,
    because the resolved object is what gets persisted: a field the payload omitted,
    or supplied a value that resolution then discarded, cannot be reported as changed.
    That rules out guard bugs like `metrics: []` reading as "not supplied" under a
    truthiness check.
    """
    changed: list[str] = []
    reordered: list[str] = []

    old_metrics = [metric.name for metric in old_revision.cube_metrics()]
    old_dimensions = old_revision.cube_dimensions()
    old_filters = old_revision.cube_filters or []

    # Metrics and dimensions: adding or removing one is major, reordering them is
    # minor (it moves the cube's column order but no values). Both tiers live in
    # CubeSpec, so all this has to do is say which of the two happened.
    for field, new_value, old_value in (
        ("metrics", list(new_cube.metrics or []), old_metrics),
        ("dimensions", list(new_cube.dimensions or []), old_dimensions),
    ):
        if set(new_value) != set(old_value):
            changed.append(field)
        elif new_value != old_value:
            reordered.append(field)

    # Filters are compared as sets: they are ANDed, so their ordering carries no
    # meaning, but which rows they keep does -- hence major, not minor.
    if set(new_cube.filters or []) != set(old_filters):
        changed.append("filters")

    if new_cube.description != old_revision.description:
        changed.append("description")
    if new_cube.display_name != old_revision.display_name:
        changed.append("display_name")
    if new_cube.mode != old_revision.mode:
        changed.append("mode")
    if new_cube.custom_metadata != old_revision.custom_metadata:
        changed.append("custom_metadata")

    return changed, reordered


def node_update_history_event(new_revision: NodeRevision, current_user: User):
    """
    History event for node updates
    """
    return History(
        entity_type=EntityType.NODE,
        entity_name=new_revision.name,
        node=new_revision.name,
        activity_type=ActivityType.UPDATE,
        details={
            "version": new_revision.version,  # type: ignore
        },
        user=current_user.username,
    )


def cube_metric_revision_ids(cube_revision: NodeRevision) -> set[int]:
    """
    Ids of the metric node revisions a cube revision points at.

    Requires ``cube_elements`` and each element's ``node_revision`` to be loaded:
    the relationship declares no lazy strategy, so an unloaded access raises
    ``MissingGreenlet`` under async. ``Node.get_cube_by_name`` selectin-loads both,
    and revisions freshly built by ``create_cube_node_revision`` hold them in memory.
    """
    return {
        element.node_revision.id
        for element in cube_revision.cube_elements
        if element.node_revision.type == NodeType.METRIC
    }


async def cube_metric_component_identities(
    session: AsyncSession,
    cube_revision: NodeRevision,
) -> set[str]:
    """
    Identity tokens for every metric component used by a cube revision's metrics.

    A cube revision does not store its own components: it points at metric node
    revisions (through ``cube_elements``) and each of those owns the frozen measures
    derived from its query. A token combines the owning metric, the component name
    and the component's expression hash + phase-1 aggregation, so a metric being
    added, removed, or silently recompiled into a different expression all show up
    as a change to this set.
    """
    metric_revision_ids = cube_metric_revision_ids(cube_revision)
    statement = (
        select(
            NodeRevision.name,
            FrozenMeasure.name,
            FrozenMeasure.expression,
            FrozenMeasure.aggregation,
            FrozenMeasure.params,
        )
        .select_from(NodeRevisionFrozenMeasure)
        .join(
            NodeRevision,
            NodeRevision.id == NodeRevisionFrozenMeasure.node_revision_id,
        )
        .join(
            FrozenMeasure,
            FrozenMeasure.id == NodeRevisionFrozenMeasure.frozen_measure_id,
        )
        .where(NodeRevisionFrozenMeasure.node_revision_id.in_(metric_revision_ids))
    )
    rows = (await session.execute(statement)).all()
    return {
        f"{metric_name}:{component_name}:"
        + measure_identity_token(
            compute_expression_hash(expression),
            aggregation,
            params,
        )
        for metric_name, component_name, expression, aggregation, params in rows
    }


async def is_non_trivial_cube_change(
    session: AsyncSession,
    old_revision: NodeRevision,
    new_revision: NodeRevision,
) -> bool:
    """
    Whether a new cube revision differs from the previous one in a way that
    invalidates the previous revision's materialized table.

    A change is non-trivial when the set of metric components (including their
    expression hashes), the dimension set, or the filters changed. Anything else
    (description, display name, mode, custom metadata, dimension or filter ordering)
    leaves the materialized table's schema and contents valid. Sets are compared
    because filters are ANDed and dimension ordering does not affect the
    materialized table, so neither carries meaning through its ordering.

    Deliberately a different question from the change tier that `cube_changed_fields`
    and `CubeSpec.change_tier` compute: that one decides the version bump, this one
    asks whether the previously materialized table is still usable. The two can and
    do diverge -- reordering dimensions earns a minor bump but leaves the table
    valid, while a filters change is major and invalidates it.

    It no longer decides whether the superseded revision's workflows are stopped:
    `swap_cube_materializations` does that on every new revision, because a revision
    that keeps neither its materialization nor its availability cannot be left
    pointing at another revision's running workflow. What remains is the
    adopt-or-backfill question -- whether the rebuilt materialization can reuse the
    previous revision's data -- which the swap records on its history event.
    """
    if set(old_revision.cube_dimensions()) != set(new_revision.cube_dimensions()):
        return True
    if set(old_revision.cube_filters or []) != set(new_revision.cube_filters or []):
        return True
    # Both revisions pointing at the same metric revisions necessarily own the same
    # frozen measures, so the components — and the table's schema — cannot differ.
    # Checking ids in memory first avoids two joined queries on minor-only edits.
    if cube_metric_revision_ids(old_revision) == cube_metric_revision_ids(
        new_revision,
    ):
        return False
    return await cube_metric_component_identities(
        session,
        old_revision,
    ) != await cube_metric_component_identities(session, new_revision)


async def update_cube_node(
    session: AsyncSession,
    node_revision: NodeRevision,
    data: UpdateNode,
    *,
    request_headers: dict[str, str],
    query_service_client: QueryServiceClient,
    current_user: User,
    background_tasks: BackgroundTasks = None,
    access_checker: AccessChecker,
    save_history: Callable,
    refresh_materialization: bool = False,
) -> NodeRevision | None:
    """
    Update cube node based on changes
    """
    node = await Node.get_cube_by_name(session, node_revision.name)
    node_revision = node.current  # type: ignore
    old_metrics = [m.name for m in node_revision.cube_metrics()]
    old_dimensions = node_revision.cube_dimensions()
    create_cube = CreateCubeNode(
        name=node_revision.name,
        display_name=data.display_name or node_revision.display_name,
        description=data.description or node_revision.description,
        metrics=data.metrics if data.metrics is not None else old_metrics,
        dimensions=data.dimensions if data.dimensions is not None else old_dimensions,
        mode=data.mode or node_revision.mode,
        filters=data.filters
        if data.filters is not None
        else (node_revision.cube_filters or []),
        orderby=data.orderby or None,
        limit=data.limit or None,
        custom_metadata=data.custom_metadata
        if data.custom_metadata is not None
        else node_revision.custom_metadata,
    )
    # "Did anything change?" and "how significant was it?" are one question here:
    # the tier answers both, and it is the same classifier the deployment path uses.
    changed_fields, reordered_fields = cube_changed_fields(node_revision, create_cube)
    change_tier = CubeSpec.change_tier(changed_fields, reordered_fields)
    if change_tier is ChangeTier.NONE:
        # If refresh_materialization requested but no other changes, refresh and return
        if refresh_materialization and query_service_client:
            _logger.info(
                "Refreshing materializations for cube=%s without version change",
                node_revision.name,
            )
            # Re-activate deactivated materializations that match the current version
            current_version = node_revision.version
            for mat in node_revision.materializations:
                mat_config = mat.config if isinstance(mat.config, dict) else {}
                mat_version = mat_config.get("cube", {}).get("version", "")
                if mat.deactivated_at and mat_version == current_version:
                    _logger.info(
                        "Re-activating materialization %s for cube=%s version=%s",
                        mat.name,
                        node_revision.name,
                        current_version,
                    )
                    mat.deactivated_at = None
            await session.commit()

            # ``Node.owners`` is lazy and ``get_cube_by_name`` does not eager-load
            # it, so reading it here without an explicit refresh would emit a sync
            # lazy-load inside the async request and surface as MissingGreenlet
            # whenever the identity map happens not to hold it already.
            await session.refresh(node, ["owners"])  # type: ignore
            owners = [owner.model_dump() for owner in principal_refs(node.owners)]  # type: ignore

            # Serialize active materializations as complete, ready-to-use dicts
            # so dj-query can parse them directly into model inputs without merging.
            # This avoids a callback from query service back to DJ.
            # The attribution fields (owners, custom_metadata) must match what the
            # normal scheduling path in DruidCubeMaterializationJob.schedule sends,
            # or the query service cannot tell who owns the refreshed workflow.
            active_mats = []
            for mat in node_revision.materializations:
                if mat.deactivated_at:
                    continue  # pragma: no cover
                mat_dict = {
                    **(mat.config if isinstance(mat.config, dict) else {}),
                    "name": mat.name,
                    "job": mat.job,
                    "strategy": mat.strategy.value if mat.strategy else None,
                    "schedule": mat.schedule,
                    "cube": {
                        "name": node_revision.name,
                        "version": node_revision.version,
                    },
                    "owners": owners,
                    "custom_metadata": node_revision.custom_metadata,
                }
                active_mats.append(mat_dict)
            query_service_client.refresh_cube_materialization(
                cube_name=node_revision.name,
                cube_version=node_revision.version,
                materializations=active_mats,
                request_headers=request_headers,
            )
        return None

    return await save_new_cube_revision(
        session,
        node_revision,
        create_cube,
        change_tier,
        request_headers=request_headers,
        query_service_client=query_service_client,
        current_user=current_user,
        access_checker=access_checker,
        save_history=save_history,
    )


async def save_new_cube_revision(
    session: AsyncSession,
    node_revision: NodeRevision,
    create_cube: CreateCubeNode,
    change_tier: ChangeTier,
    *,
    request_headers: dict[str, str] | None,
    query_service_client: QueryServiceClient | None,
    current_user: User,
    access_checker: AccessChecker,
    save_history: Callable,
    extra_history_details: dict | None = None,
    previous_table_usable: bool | None = None,
) -> NodeRevision:
    """
    Commit `create_cube` as the cube's next revision, at the version `change_tier`
    earns, and move its materializations onto it.

    Everything a new cube revision needs beyond deciding *that* there should be one:
    resolving the cube against the current metrics and dimensions, the version bump,
    carrying partition columns forward, the audit event, and the materialization
    swap. Both writers that start from a cube's *own* definition go through here --
    a user editing the cube (`update_cube_node`) and an upstream change propagating
    into it -- so the two cannot produce differently-shaped revisions. Deploy builds
    cube revisions on its own path and swaps them itself
    (`orchestrator._swap_cube_materializations`).

    `extra_history_details` is merged into the UPDATE event's details, which is how
    the propagation path records the upstream node and version that caused the bump.

    `previous_table_usable` is recorded on the swap's history event for an operator
    deciding whether the rebuild can adopt the old table or needs a backfill. Left
    unset it is derived from `is_non_trivial_cube_change`, which compares the cube's
    own shape -- correct when the cube itself changed. An upstream change must pass
    False: the shapes can be identical while every row differs, which is the same
    reason propagation does not use that predicate to decide whether to rebuild.
    """
    old_metrics = [m.name for m in node_revision.cube_metrics()]
    old_dimensions = node_revision.cube_dimensions()

    # Disable autoflush to prevent partial state from being persisted if an error
    # occurs during revision creation. This ensures that node.current_version and
    # the new NodeRevision are committed atomically - either both succeed or both
    # fail, preventing data integrity issues where a node points to a non-existent
    # revision.
    with session.no_autoflush:
        new_cube_revision = await create_cube_node_revision(
            session,
            create_cube,
            current_user,
        )

        new_cube_revision.version = bump_version(node_revision.version, change_tier)
        new_cube_revision.node = node_revision.node
        new_cube_revision.node.current_version = new_cube_revision.version  # type: ignore

        await save_history(
            event=History(
                entity_type=EntityType.NODE,
                entity_name=new_cube_revision.name,
                node=new_cube_revision.name,
                activity_type=ActivityType.UPDATE,
                details={
                    "version": new_cube_revision.version,  # type: ignore
                    **(extra_history_details or {}),
                },
                pre={
                    "metrics": old_metrics,
                    "dimensions": old_dimensions,
                },
                post={
                    "metrics": new_cube_revision.cube_node_metrics,
                    "dimensions": new_cube_revision.cube_node_dimensions,
                },
                user=current_user.username,
            ),
            session=session,
        )

        # Bring over existing partition columns, if any
        new_columns_mapping = {
            col.cube_element_name: col for col in new_cube_revision.columns
        }
        for col in node_revision.columns:
            new_col = new_columns_mapping.get(col.cube_element_name)
            if col.partition and new_col:
                new_col.partition = Partition(
                    column=new_col,
                    type_=col.partition.type_,
                    format=col.partition.format,
                    granularity=col.partition.granularity,
                )

        session.add(new_cube_revision)
        session.add(new_cube_revision.node)
        await session.commit()

    # Swap the materializations onto the new revision only once it is committed: the
    # rebuild reads the new revision's columns and partitions back out of the DB.
    swap = await swap_cube_materializations(
        session,
        node_revision,
        new_cube_revision,
        access_checker=access_checker,
        current_user=current_user,
        previous_table_usable=(
            previous_table_usable
            if previous_table_usable is not None
            else not await is_non_trivial_cube_change(
                session,
                node_revision,
                new_cube_revision,
            )
        ),
    )
    if swap:
        # Talk to the query service only once DJ's own record of the swap is
        # committed, so a slow or failing query service can neither hold the
        # transaction open nor leave DJ claiming the superseded materializations are
        # still active. The call never raises: a stop or a schedule that cannot be
        # delivered must not abort a legitimate cube edit, and the History event
        # recorded above says what we attempted.
        await session.commit()
        await apply_cube_materialization_swap(
            session,
            swap,
            query_service_client,
            request_headers=request_headers,
        )

    await session.refresh(new_cube_revision)
    await session.refresh(new_cube_revision.node)
    await session.refresh(new_cube_revision.node.current)
    return new_cube_revision


async def propagate_update_downstream(
    node: Node,
    current_user: User,
    save_history: Callable,
    cache: Cache | None = None,
    change_tier: ChangeTier = ChangeTier.MAJOR,
    query_service_client: QueryServiceClient | None = None,
    request_headers: dict[str, str] | None = None,
):
    """
    Background task to propagate the updated node's changes to all of its downstream children.

    `change_tier` is how significant the change to `node` itself was, which is what
    downstream cubes inherit as their own bump. It defaults to MAJOR because
    over-rebuilding a cube costs compute while under-rebuilding serves wrong numbers.
    """
    try:
        async with session_context() as session:
            await _propagate_update_downstream(
                session=session,
                node=node,
                current_user=current_user,
                save_history=save_history,
                cache=cache,
                change_tier=change_tier,
                query_service_client=query_service_client,
                request_headers=request_headers,
            )
    except Exception:
        _logger.exception(
            "Error propagating update of node %s downstream",
            node.name,
        )


async def _reload_nodes_in_order(
    session: AsyncSession,
    names: list[str],
) -> list[Node]:
    """
    Reload the named nodes in one query, preserving the order they were given in.

    Used to recover the tail of a propagation walk after a rollback has expired the
    instances it was holding. A node that has disappeared meanwhile is dropped
    rather than resurrected, and an empty list of names is a select that matches
    nothing rather than a case to special-case.
    """
    reloaded = (
        (
            await session.execute(
                select(Node)
                .where(Node.name.in_(names))
                .options(*_node_output_options()),
            )
        )
        .unique()
        .scalars()
        .all()
    )
    position = {name: index for index, name in enumerate(names)}
    return sorted(reloaded, key=lambda reloaded_node: position[reloaded_node.name])


async def _rebuild_downstream_cube(
    session: AsyncSession,
    cube: Node,
    upstream: Node,
    change_tier: ChangeTier,
    *,
    current_user: User,
    save_history: Callable,
    query_service_client: QueryServiceClient | None,
    request_headers: dict[str, str] | None,
) -> None:
    """
    Bump a cube because something upstream of it changed.

    Nobody edited the cube, so there is no payload to reconstruct it from: the new
    revision is resolved from the cube's *own* current metrics and dimensions, which
    is exactly what `update_cube_node` falls back to for every field a PATCH omits.
    Re-resolving them is the point -- the metrics and dimensions are the same names,
    but they now resolve against new upstream revisions, so the cube's columns,
    elements and parents recompile against what the upstream became.

    The cube inherits the upstream's tier rather than being classified on its own
    shape. `is_non_trivial_cube_change` asks whether the *cube's* definition moved,
    which is the wrong question here: widening a transform's WHERE clause changes no
    metric, no dimension and no component identity, yet every row in the cube's
    materialized table was computed under the old filter. Over-rebuilding costs
    compute; under-rebuilding serves wrong numbers.
    """
    cube_node = await Node.get_cube_by_name(session, cube.name)
    node_revision = cube_node.current  # type: ignore
    create_cube = CreateCubeNode(
        name=node_revision.name,
        display_name=node_revision.display_name,
        description=node_revision.description,
        metrics=[metric.name for metric in node_revision.cube_metrics()],
        dimensions=node_revision.cube_dimensions(),
        mode=node_revision.mode,
        filters=node_revision.cube_filters or [],
        custom_metadata=node_revision.custom_metadata,
    )
    # Propagation runs after the response returned, outside the request's
    # AccessChecker, so the rebuild gets a fresh one. It does not gate the bump:
    # a cube whose owner pointed it at this upstream is not the updater's call.
    access_checker = AccessChecker(await AuthContext.from_user(session, current_user))
    await save_new_cube_revision(
        session,
        node_revision,
        create_cube,
        change_tier,
        request_headers=request_headers,
        query_service_client=query_service_client,
        current_user=current_user,
        access_checker=access_checker,
        save_history=save_history,
        extra_history_details={
            "upstream": {
                "node": upstream.name,
                "version": upstream.current_version,
            },
            "reason": f"Caused by update of `{upstream.name}` to "
            f"{upstream.current_version}",
        },
        # The cube's own shape can be identical across an upstream change that
        # altered every row, so the old table cannot be assumed adoptable.
        previous_table_usable=False,
    )


async def _propagate_update_downstream(
    session: AsyncSession,
    node: Node,
    current_user: User,
    save_history: Callable,
    cache: Cache | None = None,
    change_tier: ChangeTier = ChangeTier.MAJOR,
    query_service_client: QueryServiceClient | None = None,
    request_headers: dict[str, str] | None = None,
):
    """
    Propagate the updated node's changes to all of its downstream children.
    Some potential changes to the upstream node and their effects on downstream nodes:
    - altered column names: may invalidate downstream nodes
    - altered column types: may invalidate downstream nodes
    - new columns: won't affect downstream nodes

    Authorization: this revalidates nodes the updater may not hold WRITE on, and
    that is deliberate (#2234 step 0). A node is only downstream because its own
    owner pointed it at this upstream, so the blast radius is opt-in rather than
    caller-controlled, and revalidation only makes stored status reflect reality.
    Requiring WRITE here would either block owners from updating their own nodes
    whenever another team depends on them, or skip the denied ones and leave the
    graph asserting VALID for nodes that are now broken -- silently, since the
    caller above swallows exceptions. Pinned by
    tests/internal/nodes/background_authz_test.py.

    Cubes are included. They used to be filtered out, which meant a cube kept
    serving a materialized table built against a definition that no longer existed
    -- the only way to recompile it was a no-op edit to the cube itself. They also
    can't go through `revalidate_node`, whose cube branch only refreshes status; a
    cube's next revision comes from `save_new_cube_revision`, which is what
    `_rebuild_downstream_cube` calls.
    """
    _logger.info("Propagating update of node %s downstream", node.name)
    downstreams = await get_downstream_nodes(
        session,
        node.name,
        include_deactivated=False,
    )
    downstreams = topological_sort(downstreams)
    # Kept separately because the rollback below expires every instance, and
    # reading `.name` back off one would lazy-load from async code.
    downstream_names = [downstream.name for downstream in downstreams]
    _logger.info(
        "Node %s updated — revalidating %s downstreams",
        node.name,
        len(downstreams),
    )

    # The downstreams need to be sorted topologically in order for the updates to be done
    # in the right order. Otherwise it is possible for a leaf node like a metric to be updated
    # before its upstreams are updated.
    for idx, downstream in enumerate(downstreams):
        original_node_revision = downstream.current
        previous_status = original_node_revision.status
        _logger.info(
            "[%s/%s] Revalidating downstream %s due to update of node %s",
            idx + 1,
            len(downstreams),
            downstream.name,
            node.name,
        )

        # Before the per-type work, so a cube -- which returns early -- is
        # invalidated too.
        if cache:
            upstream_cache_key = downstream.upstream_cache_key()
            results = cache.get(upstream_cache_key)
            if results is not None:
                _logger.info(
                    "Clearing upstream cache for node %s due to update of node %s (cache key: %s)",
                    downstream.name,
                    node.name,
                    upstream_cache_key,
                )
                cache.delete(upstream_cache_key)

        if downstream.type == NodeType.CUBE:
            # Any tier rebuilds, and the churn is deliberate. Narrowing this by
            # comparing the upstream's resolved columns was rejected: a query edit
            # can move a filter, a join or a CASE threshold while leaving every
            # column and type identical, and each changes every row the cube serves.
            # Nothing short of reading the SQL tells those apart, so a changed query
            # makes anything built from it suspect. Only NONE is skipped, the one
            # case where DJ knows nothing material happened.
            #
            # A rebuild can fail, and one cube's failure must not cost the remaining
            # downstreams theirs.
            if change_tier is not ChangeTier.NONE:
                try:
                    await _rebuild_downstream_cube(
                        session,
                        downstream,
                        node,
                        change_tier,
                        current_user=current_user,
                        save_history=save_history,
                        query_service_client=query_service_client,
                        request_headers=request_headers,
                    )
                except Exception:
                    _logger.exception(
                        "Error rebuilding downstream cube %s after update of node %s",
                        downstream.name,
                        node.name,
                    )
                    # Discard partial writes, then reload the rest of the walk:
                    # the rollback expires every instance, so the next iteration
                    # would lazy-load from async code. Failure path only.
                    #
                    # `node` and `current_user` survive it because they belong to
                    # the request's session, not this one, so the rollback never
                    # touches them and reading `.name` below needs no IO. Load
                    # either one in this session and that stops being true.
                    await session.rollback()
                    downstreams[idx + 1 :] = await _reload_nodes_in_order(
                        session,
                        downstream_names[idx + 1 :],
                    )
            continue
        node_validator = await revalidate_node(
            downstream.name,
            session,
            current_user=current_user,
            save_history=save_history,
            # propagate_update_downstream writes its own richer history event
            # below (with upstream context); skip the inner one to avoid
            # duplicate audit rows for the same revision bump.
            record_revision_bump_event=False,
        )

        # Record history event
        if (
            original_node_revision.version != downstream.current_version
            or previous_status != node_validator.status
        ):
            await save_history(
                event=History(
                    entity_type=EntityType.NODE,
                    entity_name=downstream.name,
                    node=downstream.name,
                    activity_type=ActivityType.UPDATE,
                    details={
                        "changes": {
                            "updated_columns": sorted(
                                list(node_validator.updated_columns),
                            ),
                        },
                        "upstream": {
                            "node": node.name,
                            "version": node.current_version,
                        },
                        "reason": f"Caused by update of `{node.name}` to "
                        f"{node.current_version}",
                    },
                    pre={
                        "status": previous_status,
                        "version": original_node_revision.version,
                    },
                    post={
                        "status": node_validator.status,
                        "version": downstream.current_version,
                    },
                    user=current_user.username,
                ),
                session=session,
            )
        await session.commit()


def can_copy_without_loading(revision: NodeRevision) -> bool:
    """
    Whether ``copy_existing_node_revision`` can read this revision as it is.

    True only when everything the copy reads is already loaded, so it never
    triggers a lazy load. Anything missing or expired makes it False, and the
    caller loads the revision instead.
    """
    needed = {
        "columns",
        "catalog",
        "parents",
        "materializations",
        "required_dimensions",
        "metric_metadata",
        "dimension_links",
    }
    if sqla_inspect(revision).unloaded & needed:
        return False
    return all(
        not (sqla_inspect(column).unloaded & {"attributes", "partition"})
        and all(
            "attribute_type" not in sqla_inspect(attribute).unloaded
            for attribute in column.attributes
        )
        for column in revision.columns
    )


def copy_existing_node_revision(old_revision: NodeRevision, current_user: User):
    """
    Create an exact copy of the node revision
    """
    return NodeRevision(
        name=old_revision.name,
        version=old_revision.version,
        display_name=old_revision.display_name,
        description=old_revision.description,
        query=old_revision.query,
        type=old_revision.type,
        columns=[col.copy() for col in old_revision.columns],
        catalog=old_revision.catalog,
        schema_=old_revision.schema_,
        table=old_revision.table,
        parents=old_revision.parents,
        mode=old_revision.mode,
        materializations=old_revision.materializations,
        status=old_revision.status,
        required_dimensions=[rd.copy() for rd in old_revision.required_dimensions],
        metric_metadata=old_revision.metric_metadata,
        reaggregate=old_revision.reaggregate,
        fixed_grain=old_revision.fixed_grain,
        required_filters=old_revision.required_filters,
        recommended_filters=old_revision.recommended_filters,
        dimension_links=[
            DimensionLink(
                dimension_id=link.dimension_id,
                join_sql=link.join_sql,
                join_type=link.join_type,
                join_cardinality=link.join_cardinality,
                role=link.role,
                materialization_conf=link.materialization_conf,
                default_value=link.default_value,
                default_values=link.default_values,
                spark_hints=link.spark_hints,
            )
            for link in old_revision.dimension_links
        ],
        created_by_id=current_user.id,
        custom_metadata=old_revision.custom_metadata,
    )


async def create_node_from_inactive(
    new_node_type: NodeType,
    data: CreateSourceNode | CreateNode | CreateCubeNode,
    session: AsyncSession,
    *,
    current_user: User,
    request_headers: dict[str, str],
    query_service_client: QueryServiceClient,
    save_history: Callable,
    background_tasks: BackgroundTasks = None,
    access_checker: AccessChecker | None = None,
    cache: Cache | None = None,
    access_target: Resource | None = None,
) -> Node | None:
    """
    If the node existed and is inactive the re-creation takes different steps than
    creating it from scratch.

    ``access_target`` is forwarded to the update path so background work
    re-authorizes what the *create* endpoint governed (the namespace), not the
    node that path would otherwise assume.
    """
    previous_inactive_node = await Node.get_by_name(
        session,
        data.name,
        options=[
            joinedload(Node.current).options(*NodeRevision.default_load_options()),
        ],
        raise_if_not_exists=False,
        include_inactive=True,
    )
    if previous_inactive_node and previous_inactive_node.deactivated_at:
        if previous_inactive_node.type != new_node_type:
            raise DJInvalidInputException(  # pragma: no cover
                message=f"A node with name `{data.name}` of a `{previous_inactive_node.type.value}` "
                "type existed before. If you want to re-create it with a different type, "
                "you need to remove all traces of the previous node with a hard delete call: "
                "DELETE /nodes/{node_name}/hard",
                http_status_code=HTTPStatus.CONFLICT,
            )
        if new_node_type != NodeType.CUBE:
            update_node = UpdateNode(
                # MutableNodeFields
                display_name=data.display_name,
                description=data.description,
                mode=data.mode,
            )
            if isinstance(data, CreateSourceNode):
                update_node.catalog = data.catalog
                update_node.schema_ = data.schema_
                update_node.table = data.table
                update_node.columns = data.columns
                update_node.missing_table = data.missing_table

            if isinstance(data, CreateNode):
                update_node.query = data.query

            await update_node_with_query(
                name=data.name,
                data=update_node,
                session=session,
                request_headers=request_headers,
                query_service_client=query_service_client,
                current_user=current_user,
                background_tasks=background_tasks,
                access_checker=access_checker,  # type: ignore
                save_history=save_history,
                cache=cache,
                access_target=access_target,
            )
        else:
            await update_cube_node(
                session,
                previous_inactive_node.current,
                data,
                request_headers=request_headers,
                query_service_client=query_service_client,
                current_user=current_user,
                background_tasks=background_tasks,
                access_checker=access_checker,  # type: ignore
                save_history=save_history,
            )
        try:
            await activate_node(
                name=data.name,
                session=session,
                current_user=current_user,
                save_history=save_history,
            )
            return await get_node_by_name(session, data.name, with_current=True)
        except Exception as exc:  # pragma: no cover
            raise DJException(
                f"Restoring node `{data.name}` failed: {exc}",
            ) from exc

    return None


def _build_columns_for_revision_update(
    old_revision: NodeRevision,
    data: "UpdateNode | None",
    node_type: NodeType,
) -> list[Column]:
    """
    Build the columns list for a new NodeRevision when updating an existing
    node, preserving user-supplied metadata (display_name, description, unit,
    partition) from columns of the same name on the old revision.

    The patch payload (``data.columns``) carries name/type/dimension/attributes
    — but not the full set of column fields. Constructing Column rows only
    from the payload silently wipes metadata that wasn't part of the patch.
    """
    if data is None or not data.columns:
        return [col.copy() for col in old_revision.columns]

    old_by_name = {col.name: col for col in old_revision.columns}
    columns: list[Column] = []
    for idx, column_data in enumerate(data.columns):
        name = (
            column_data.name.lower()
            if node_type != NodeType.METRIC
            else column_data.name
        )
        existing = old_by_name.get(name)
        partition = None
        if existing is not None and existing.partition is not None:
            partition = Partition(
                type_=existing.partition.type_,
                granularity=existing.partition.granularity,
                format=existing.partition.format,
            )
        columns.append(
            Column(
                name=name,
                type=column_data.type,
                dimension_column=column_data.dimension,
                attributes=column_data.attributes or [],
                order=idx,
                display_name=existing.display_name if existing else None,
                description=existing.description if existing else None,
                unit=existing.unit if existing else None,
                partition=partition,
            ),
        )
    return columns


async def create_new_revision_from_existing(
    session: AsyncSession,
    old_revision: NodeRevision,
    node: Node,
    current_user: User,
    data: UpdateNode = None,
    version_upgrade: VersionUpgrade | None = None,
) -> NodeRevision | None:
    """
    Creates a new revision from an existing node revision.
    """
    # minor changes
    minor_changes = (
        (data and data.description and old_revision.description != data.description)
        or (data and data.mode and old_revision.mode != data.mode)
        or (
            data
            and data.display_name
            and old_revision.display_name != data.display_name
        )
        or (
            data
            and data.metric_metadata
            and old_revision.metric_metadata != data.metric_metadata
        )
        or (
            data
            and hasattr(data, "custom_metadata")
            and old_revision.custom_metadata != data.custom_metadata
        )
    )

    # major changes
    query_changes = (
        old_revision.type != NodeType.SOURCE
        and data
        and data.query
        and old_revision.query != data.query
    )
    column_changes = (
        old_revision.type == NodeType.SOURCE
        and data
        and data.columns
        and ({col.identifier() for col in old_revision.columns} != data.columns)
    )
    pk_changes = data and (
        data.primary_key == []
        and len(old_revision.primary_key())
        or {col.name for col in old_revision.primary_key()}
        != set(data.primary_key or [])
    )
    required_dim_changes = (
        data
        and isinstance(data.required_dimensions, list)
        and {rd.ref for rd in old_revision.required_dimensions}
        != set(data.required_dimensions)
    )
    # An explicit null clears the grain, an absent one carries it forward; both
    # arrive as `None`, so `model_fields_set` is what separates them.
    fixed_grain_was_set = bool(data and "fixed_grain" in data.model_fields_set)
    new_fixed_grain = (
        data.fixed_grain if fixed_grain_was_set else old_revision.fixed_grain
    )
    fixed_grain_changes = fixed_grain_was_set and fixed_grain_identity(
        old_revision.fixed_grain,
    ) != fixed_grain_identity(new_fixed_grain)
    reaggregate_was_set = bool(
        data and "reaggregate" in data.model_fields_set,
    )
    reaggregate_changes = reaggregate_was_set and dump_reaggregate_spec(
        old_revision.reaggregate,
    ) != dump_reaggregate_spec(data.reaggregate if data else None)
    required_filters_were_set = bool(
        data and "required_filters" in data.model_fields_set,
    )
    new_required_filters = (
        dump_filter_requirements(data.required_filters)
        if required_filters_were_set and data
        else old_revision.required_filters
    )
    recommended_filters_were_set = bool(
        data and "recommended_filters" in data.model_fields_set,
    )
    new_recommended_filters = (
        dump_filter_requirements(data.recommended_filters)
        if recommended_filters_were_set and data
        else old_revision.recommended_filters
    )
    filter_requirement_changes = filter_requirements_identity(
        old_revision.required_filters,
    ) != filter_requirements_identity(new_required_filters) or (
        filter_requirements_identity(old_revision.recommended_filters)
        != filter_requirements_identity(new_recommended_filters)
    )
    major_changes = (
        query_changes
        or column_changes
        or pk_changes
        or required_dim_changes
        or reaggregate_changes
        or fixed_grain_changes
        or filter_requirement_changes
    )

    # If nothing has changed, do not create the new node revision
    if not minor_changes and not major_changes and not version_upgrade:
        return None

    old_version = Version.parse(node.current_version)
    new_mode = data.mode if data and data.mode else old_revision.mode
    new_revision = NodeRevision(
        name=old_revision.name,
        node_id=node.id,
        version=str(
            old_version.next_major_version()
            if major_changes or version_upgrade == VersionUpgrade.MAJOR
            else old_version.next_minor_version(),
        ),
        display_name=(
            data.display_name
            if data and data.display_name
            else old_revision.display_name
        ),
        description=(
            data.description if data and data.description else old_revision.description
        ),
        query=(data.query if data and data.query else old_revision.query),
        type=old_revision.type,
        # Preserve user-supplied column metadata (display_name, description,
        # unit, partition) from the previous revision when the PATCH payload
        # supplies a column with the same name. Constructing a bare Column
        # here previously wiped those fields and forced consumers (UI, dj
        # push, sync jobs) to repopulate them on every refresh — see the
        # equivalent fix in revalidate_node for the same antipattern.
        columns=_build_columns_for_revision_update(
            old_revision,
            data,
            node.type,
        ),
        catalog=old_revision.catalog,
        schema_=old_revision.schema_,
        table=old_revision.table,
        parents=[],
        mode=new_mode,
        materializations=[],
        status=old_revision.status,
        metric_metadata=(
            MetricMetadata.from_input(data.metric_metadata)
            if data and data.metric_metadata
            else old_revision.metric_metadata
        ),
        reaggregate=(
            dump_reaggregate_spec(data.reaggregate)
            if data and data.reaggregate is not None
            else None
            if reaggregate_was_set
            else old_revision.reaggregate
        ),
        fixed_grain=new_fixed_grain,
        required_filters=new_required_filters,
        recommended_filters=new_recommended_filters,
        dimension_links=[
            DimensionLink(
                dimension_id=link.dimension_id,
                join_sql=link.join_sql,
                join_type=link.join_type,
                join_cardinality=link.join_cardinality,
                role=link.role,
                materialization_conf=link.materialization_conf,
                default_value=link.default_value,
                default_values=link.default_values,
                spark_hints=link.spark_hints,
            )
            for link in old_revision.dimension_links
        ],
        # Preserve required_dimensions by default -- previously omitted here,
        # which meant a PATCH touching unrelated fields (but not
        # required_dimensions) silently wiped it out once validation below
        # reassigned `new_revision.required_dimensions` from an empty list.
        required_dimensions=[rd.copy() for rd in old_revision.required_dimensions],
        created_by_id=current_user.id,
        custom_metadata=old_revision.custom_metadata,
    )

    # Set the node_revision relationship on copied columns
    for col in new_revision.columns:
        col.node_revision = new_revision

    required_dimensions_override = (
        data.required_dimensions  # type: ignore
        if data and data.required_dimensions is not None  # type: ignore
        else None
    )

    if data and data.custom_metadata is not None:  # type: ignore
        new_revision.custom_metadata = data.custom_metadata

    # Link the new revision to its parents if a new revision was created and update its status
    if new_revision.type != NodeType.SOURCE:
        node_validator = await validate_node_data(
            new_revision,
            session,
            required_dimensions=required_dimensions_override,
        )
        new_revision.columns = node_validator.columns
        new_revision.status = node_validator.status

        # Re-establish column relationships after validation overwrites them
        for col in new_revision.columns:
            col.node_revision = new_revision
        if node_validator.errors:
            if new_mode == NodeMode.DRAFT:
                new_revision.status = NodeStatus.INVALID
            else:
                raise DJInvalidInputException(
                    errors=node_validator.errors,
                )

        # Update dimension links based on new columns
        new_column_names = {col.name for col in new_revision.columns}
        new_revision.dimension_links = [
            link
            for link in old_revision.dimension_links
            if link.foreign_key_column_names.intersection(new_column_names)
        ]

        new_parents = [n.name for n in node_validator.dependencies_map]
        parent_refs = (
            (
                await session.execute(
                    select(Node)
                    .where(
                        Node.name.in_(  # type: ignore
                            new_parents,
                        ),
                    )
                    .options(joinedload(Node.current)),
                )
            )
            .unique()
            .scalars()
            .all()
        )
        new_revision.parents = list(parent_refs)
        catalogs = [
            parent.current.catalog_id
            for parent in parent_refs
            if parent.current.catalog_id
        ]
        if catalogs:
            new_revision.catalog_id = catalogs[0]
        else:
            default_catalog = await Catalog.get_default_catalog(session)
            fallback_catalog = (
                default_catalog
                if default_catalog
                else await Catalog.get_virtual_catalog(session)
            )
            new_revision.catalog_id = fallback_catalog.id
            new_revision.catalog = fallback_catalog
        new_revision.columns = node_validator.columns or []
        if new_revision.type == NodeType.METRIC and new_revision.columns:
            new_revision.columns[0].display_name = new_revision.display_name

        # Update the primary key if one was set in the input
        if data is not None and (data.primary_key or data.primary_key == []):
            pk_attribute = (
                await session.execute(
                    select(AttributeType).where(
                        AttributeType.name == ColumnAttributes.PRIMARY_KEY.value,
                    ),
                )
            ).scalar_one()
            if set(data.primary_key) - {col.name for col in new_revision.columns}:
                raise DJInvalidInputException(  # pragma: no cover
                    f"Primary key {data.primary_key} does not exist on {new_revision.name}",
                )
            for col in new_revision.columns:
                # Remove the primary key attribute if it's not in the updated PK
                if col.has_primary_key_attribute() and col.name not in data.primary_key:
                    col.attributes = [
                        attr
                        for attr in col.attributes
                        if attr.attribute_type.name
                        != ColumnAttributes.PRIMARY_KEY.value
                    ]
                # Add (or keep) the primary key attribute if it is in the updated PK
                if col.name in data.primary_key and not col.has_primary_key_attribute():
                    col.attributes.append(
                        ColumnAttribute(column=col, attribute_type=pk_attribute),
                    )

        # Replace the raw strings set above (line ~2818) with the resolved
        # RequiredDimension rows from validation. Unconditional (not gated on
        # truthiness): if validation resolved zero entries -- either because
        # none were supplied or because all were invalid in draft mode -- the
        # raw string list must still be cleared out, or it's left sitting in
        # a relationship attribute that expects RequiredDimension rows.
        if new_revision.type == NodeType.METRIC:
            new_revision.required_dimensions = node_validator.required_dimensions

        # Set the node's validity status
        invalid_primary_key = (
            new_revision.type == NodeType.DIMENSION and not new_revision.primary_key()
        )
        if invalid_primary_key:
            new_revision.status = NodeStatus.INVALID

        new_revision.missing_parents = [
            MissingParent(name=missing_parent)
            for missing_parent in node_validator.missing_parents_map
        ]
        _logger.info(
            "Parent nodes for %s (v%s): %s",
            new_revision.name,
            new_revision.version,
            [p.name for p in new_revision.parents],
        )
    return new_revision


async def save_column_level_lineage(
    node_revision_id: int,
    current_user: User,
    access_target: Resource,
):
    """
    Saves the column-level lineage for a node revision

    Runs after the response, so it authorizes ``current_user`` for WRITE on
    ``access_target`` -- the resource the scheduling endpoint governed -- rather
    than trusting that caller to have checked (#2234 step 0).
    """
    try:
        async with session_context() as session:
            if not await _background_write_allowed(
                session,
                access_target,
                current_user,
                "saving column-level lineage",
            ):
                return
            statement = (
                select(NodeRevision)
                .where(NodeRevision.id == node_revision_id)
                .options(
                    selectinload(NodeRevision.columns),
                )
            )
            node_revision = (
                (await session.execute(statement)).unique().scalar_one_or_none()
            )
            if node_revision:  # pragma: no cover
                column_level_lineage = await get_column_level_lineage(
                    session,
                    node_revision,
                )
                node_revision.lineage = [
                    lineage.model_dump() for lineage in column_level_lineage
                ]
                session.add(node_revision)
                await session.commit()
    except Exception as exc:
        # Include the exception repr in the *message* (not just exc_info): some
        # log backends retain only the formatted message and drop the traceback,
        # which otherwise leaves this generic error undiagnosable.
        _logger.exception(
            "Error saving column-level lineage for node revision %s: %r",
            node_revision_id,
            exc,
        )


async def save_query_ast(  # pragma: no cover
    session: AsyncSession,
    node_name: str,
):
    """
    Compile and save query AST for a node
    """
    node = await Node.get_by_name(session, node_name)

    if (
        node
        and node.current.query
        and node.type
        in {
            NodeType.TRANSFORM,
            NodeType.DIMENSION,
        }
    ):
        node.current.query_ast = await compile_node_ast(session, node.current)

    session.add(node.current)  # type: ignore
    await session.commit()


async def get_column_level_lineage(
    session: AsyncSession,
    node_revision: NodeRevision,
) -> list[LineageColumn]:
    """
    Gets the column-level lineage for the node
    """
    if node_revision.status == NodeStatus.VALID and node_revision.type not in (
        NodeType.SOURCE,
        NodeType.CUBE,
    ):
        # Every column of a node reads the same query, so compile each node's
        # query once rather than once per column.
        compiled: dict[int, ast.Query] = {}
        return [
            await column_lineage(
                session,
                node_revision,
                col.name,
                compiled,
            )
            for col in node_revision.columns
        ]
    return []


async def column_lineage(
    session: AsyncSession,
    node_rev: NodeRevision,
    column_name: str,
    compiled: dict[int, ast.Query],
) -> LineageColumn:
    """
    Helper function to determine the lineage for a column on a node.

    ``compiled`` holds the compiled query of each node revision already seen,
    keyed by id, so resolving many columns doesn't compile a query repeatedly.
    """
    if node_rev.type == NodeType.SOURCE:
        return LineageColumn(
            node_name=node_rev.name,
            node_type=node_rev.type,
            display_name=node_rev.display_name,
            column_name=column_name,
            lineage=[],
        )

    if node_rev.id in compiled:
        query_ast = compiled[node_rev.id]
    else:
        ctx = CompileContext(session, DJException())
        query = (
            NodeRevision.format_metric_alias(
                node_rev.query,  # type: ignore
                node_rev.name,
            )
            if node_rev.type == NodeType.METRIC
            else node_rev.query
        )
        query_ast = parse(query)
        await query_ast.compile(ctx)
        query_ast.select.add_aliases_to_unnamed_columns()
        compiled[node_rev.id] = query_ast  # type: ignore

    lineage_column = LineageColumn(
        column_name=column_name,
        node_name=node_rev.name,
        node_type=node_rev.type,
        display_name=node_rev.display_name,
        lineage=[],
    )

    # Find the expression AST for the column on the node
    matching = [
        col
        for col in query_ast.select.projection
        if (  # pragma: no cover
            col != ast.Null() and col.alias_or_name.name.lower() == column_name.lower()  # type: ignore
        )
    ]
    if not matching:
        # The column name (from the DB) doesn't appear in the compiled projection —
        # this can happen for derived metrics whose alias was generated differently.
        # Return what we have (empty lineage) rather than crashing.
        return lineage_column  # pragma: no cover
    column = matching[0]
    column_or_child = column.child if isinstance(column, ast.Alias) else column  # type: ignore
    column_expr = (
        column_or_child.expression  # type: ignore
        if hasattr(column_or_child, "expression")
        else column_or_child
    )

    # At every layer, expand the lineage search tree with all columns referenced
    # by the current column's expression. If we reach an actual table with a DJ
    # node attached, save this to the lineage record. Otherwise, continue the search
    processed = list(column_expr.find_all(ast.Column)) if column_expr else []
    seen = set()
    while processed:
        current = processed.pop()
        if current in seen:
            continue
        if (
            hasattr(current, "table")
            and isinstance(current.table, ast.Table)
            and current.table.dj_node
        ):
            lineage_column.lineage.append(  # type: ignore
                await column_lineage(
                    session,
                    current.table.dj_node,
                    current.name.name
                    if not current.is_struct_ref
                    else current.struct_column_name,
                    compiled,
                ),
            )
        else:
            expr_column_deps = (
                list(
                    current.expression.find_all(ast.Column),
                )
                if current.expression
                else []
            )
            for col_dep in expr_column_deps:
                processed.append(col_dep)
        seen.update({current})
    return lineage_column


async def get_single_cube_revision_metadata(
    session: AsyncSession,
    name: str,
    version: str | None = None,
) -> CubeRevisionMetadata:
    """
    Returns cube revision metadata for a single cube named `name`.
    """
    cube = await NodeRevision.get_cube_revision(session, name=name, version=version)
    if not cube:
        raise DJNodeNotFound(  # pragma: no cover
            message=(
                f"A cube node with name `{name}` does not exist."
                if not version
                else f"A cube node with name `{name}` and version `{version}` does not exist."
            ),
            http_status_code=404,
        )
    return CubeRevisionMetadata.from_cube_revision(cube)


async def get_all_cube_revisions_metadata(
    session: AsyncSession,
    catalog: str | None = None,
    page: int = 1,
    page_size: int = 10,
) -> list[CubeRevisionMetadata]:
    """
    Returns cube revision metadata for the latest version of all cubes, with pagination.
    Optionally filters by the catalog in which the cube is available.
    """
    cubes = await NodeRevision.get_cube_revisions(
        session=session,
        catalog=catalog,
        page=page,
        page_size=page_size,
    )
    return [CubeRevisionMetadata.from_cube_revision(cube) for cube in cubes]


async def validate_complex_dimension_link(
    session: AsyncSession,
    node: Node,
    dimension_node: Node,
    link_input: JoinLinkInput,
    dependencies_cache: dict[str, Node] | None = None,
) -> ast.Join:
    """
    Validate that a set of dimension links are valid
    """
    if not dependencies_cache:
        dependencies_cache = {}  # pragma: no cover
    if node.type not in (NodeType.SOURCE, NodeType.DIMENSION, NodeType.TRANSFORM):  # type: ignore
        raise DJInvalidInputException(
            message=f"Cannot link dimension to a node of type {node.type}. "  # type: ignore
            "Must be a source, dimension, or transform node.",
        )
    if dimension_node.type != NodeType.DIMENSION:
        raise DJInvalidInputException(
            message=f"Cannot link dimension to a node of type {dimension_node.type}. "
            "Must be a dimension node.",
        )
    if not link_input.join_on and link_input.join_type != JoinType.CROSS:
        raise DJInvalidInputException(
            message=missing_join_on_message(node.name, link_input.dimension_node),  # type: ignore
        )

    if (
        dimension_node.current.catalog is not None  # type: ignore
        and node.current.catalog is not None  # type: ignore
        and dimension_node.current.catalog.name
        != settings.seed_setup.virtual_catalog_name  # type: ignore
        and node.current.catalog.name != dimension_node.current.catalog.name  # type: ignore
    ):
        raise DJInvalidInputException(  # pragma: no cover
            message=(
                "Cannot link dimension to node, because catalogs do not match: "
                f"{node.current.catalog.name}, "  # type: ignore
                f"{dimension_node.current.catalog.name}"  # type: ignore
            ),
        )

    # Parse the join query and do some basic verification of its validity
    # Handle self-joins (where a dimension links to itself) by adding aliases
    is_self_join = node.name == link_input.dimension_node

    if is_self_join:
        # Self-joins require a role to distinguish the relationship
        if not link_input.role:
            raise DJInvalidInputException(
                message=(
                    f"Self-join dimension links require a role to distinguish the relationship. "
                    f"Please specify a role for the link from {node.name} to itself."
                ),
            )

        # For self-joins, we need to add aliases to avoid SQL ambiguity
        # Use "origin" for the left side and role for the right side
        rewritten_join_on = link_input.join_on
        if link_input.join_on:  # pragma: no branch
            # Replace table references: first occurrence -> "origin", rest -> role
            # This handles join conditions like:
            # "employee.manager_id = employee.employee_id"
            # Becomes: "origin.manager_id = manager.employee_id"
            table_prefix = f"{link_input.dimension_node}."
            parts = link_input.join_on.split(table_prefix)

            if len(parts) > 1:  # pragma: no branch
                # Reconstruct: first part stays, subsequent parts use appropriate aliases
                rewritten_join_on = parts[0]
                for i, part in enumerate(parts[1:], 1):
                    if i == 1:
                        # First table reference -> use "origin"
                        rewritten_join_on += "origin." + part
                    else:
                        # Subsequent table references -> use role
                        rewritten_join_on += f"{link_input.role}." + part

        join_query = parse(
            f"SELECT 1 FROM {node.name} AS origin "
            f"{link_input.join_type} JOIN {link_input.dimension_node} AS {link_input.role} "
            + (f"ON {rewritten_join_on}" if rewritten_join_on else ""),
        )
    else:
        join_query = parse(
            f"SELECT 1 FROM {node.name} "
            f"{link_input.join_type} JOIN {link_input.dimension_node} "
            + (f"ON {link_input.join_on}" if link_input.join_on else ""),
        )

    exc = DJException()
    ctx = ast.CompileContext(
        session=session,
        exception=exc,
        dependencies_cache=dependencies_cache,
    )
    await join_query.compile(ctx)
    join_relation = join_query.select.from_.relations[0].extensions[0]  # type: ignore

    # Verify that the query references both the node and the dimension being joined
    # For self-joins, skip this check since both references are to the same node
    if not is_self_join:
        expected_references = {node.name, link_input.dimension_node}
        references = (
            {
                table.name.namespace.identifier()  # type: ignore
                for table in join_relation.criteria.on.find_all(ast.Column)  # type: ignore
            }
            if join_relation.criteria
            else {}
        )
        if (
            expected_references.difference(references)
            and link_input.join_type != JoinType.CROSS
        ):
            raise DJInvalidInputException(
                f"The join SQL provided does not reference both the origin node {node.name} and the "
                f"dimension node {link_input.dimension_node} that it's being joined to.",
            )

    # Verify that the columns in the ON clause exist on both nodes
    if ctx.exception.errors:
        raise DJInvalidInputException(
            message=f"Join query {link_input.join_on} is not valid",
            errors=ctx.exception.errors,
        )
    return join_relation


async def upsert_complex_dimension_link(
    session: AsyncSession,
    node_name: str,
    link_input: JoinLinkInput,
    current_user: User,
    save_history: Callable,
) -> ActivityType:
    """
    Create or update a node-level dimension link.

    A dimension link is uniquely identified by the origin node, the dimension node being linked,
    and the role, if any. If an existing dimension link identified by those fields already exists,
    we'll update that dimension link. If no dimension link exists, we'll create a new one.
    """
    node = cast(
        Node,
        await Node.get_by_name(
            session,
            node_name,
            raise_if_not_exists=True,
        ),
    )
    dimension_node = cast(
        Node,
        await Node.get_by_name(
            session,
            link_input.dimension_node,
            raise_if_not_exists=True,
        ),
    )
    join_relation = await validate_complex_dimension_link(
        session,
        node,
        dimension_node,
        link_input,
        dependencies_cache={
            node_name: node,  # type: ignore
            link_input.dimension_node: dimension_node,  # type: ignore
        },
    )

    # Create a new revision for the node to capture the dimension link changes in a new version
    node = cast(Node, node)
    new_revision = await create_new_revision_for_dimension_link_update(
        session,
        node,
        current_user,
    )

    # Find an existing dimension link if there is already one defined for this node
    existing_link = [
        link  # type: ignore
        for link in new_revision.dimension_links  # type: ignore
        if link.dimension_id == dimension_node.id and link.role == link_input.role  # type: ignore
    ]
    activity_type = ActivityType.CREATE
    # A CROSS join has no ON clause, but join_sql is NOT NULL.
    join_sql = link_input.join_on or ""

    if existing_link:
        # Update the existing dimension link
        activity_type = ActivityType.UPDATE
        dimension_link = existing_link[0]
        dimension_link.join_sql = join_sql
        dimension_link.join_type = DimensionLink.parse_join_type(
            join_relation.join_type,
        )
        dimension_link.join_cardinality = link_input.join_cardinality
        dimension_link.default_value = link_input.default_value
        dimension_link.default_values = link_input.default_values
        # SQLAlchemy compares old and new with ==, which counts 1 and True
        # as the same value and skips the column in the UPDATE.
        flag_modified(dimension_link, "default_value")
        flag_modified(dimension_link, "default_values")
        dimension_link.spark_hints = link_input.spark_hints
    else:
        # If there is no existing link, create new dimension link object
        dimension_link = DimensionLink(
            node_revision_id=new_revision.id,  # type: ignore
            dimension_id=dimension_node.id,  # type: ignore
            join_sql=join_sql,
            join_type=DimensionLink.parse_join_type(join_relation.join_type),
            join_cardinality=link_input.join_cardinality,
            role=link_input.role,
            default_value=link_input.default_value,
            default_values=link_input.default_values,
            spark_hints=link_input.spark_hints,
        )
        new_revision.dimension_links.append(dimension_link)  # type: ignore

    # Add/update the dimension link in the database
    session.add(dimension_link)
    session.add(new_revision)  # type: ignore
    await save_history(
        event=History(
            entity_type=EntityType.LINK,
            entity_name=node.name,  # type: ignore
            node=node.name,  # type: ignore
            activity_type=activity_type,
            details={
                "dimension": dimension_node.name,  # type: ignore
                "join_sql": link_input.join_on,
                "join_cardinality": link_input.join_cardinality,
                "role": link_input.role,
                "version": node.current_version,
            },
            user=current_user.username,
        ),
        session=session,
    )
    await session.commit()
    await session.refresh(node)
    return activity_type


async def upsert_simple_dimension_link(
    session: AsyncSession,
    name: str,
    dimension: str,
    column: str,
    dimension_column: str | None,
    current_user: User,
    save_history: Callable,
) -> ActivityType:
    """
    Create or update a simple node-level dimension link on a single column foreign key.
    """

    node = await Node.get_by_name(
        session,
        name,
        raise_if_not_exists=True,
    )
    dimension_node = await Node.get_by_name(
        session,
        dimension,
        raise_if_not_exists=True,
    )
    if dimension_node.type != NodeType.DIMENSION:  # type: ignore  # pragma: no cover
        # pragma: no cover
        raise DJInvalidInputException(f"Node {node.name} is not of type dimension!")  # type: ignore
    primary_key_columns = dimension_node.current.primary_key()  # type: ignore
    if len(primary_key_columns) > 1:
        raise DJInvalidInputException(
            f"Dimension {dimension} has a compound primary key "
            f"({', '.join(c.name for c in primary_key_columns)}); a single-column "
            "FK link cannot join it correctly. Use the complex dimension link "
            "endpoint with an explicit multi-column join expression.",
        )
    if not primary_key_columns and not dimension_column:
        raise DJInvalidInputException(
            f"Dimension {dimension} has no primary key defined. Either set a "
            "primary key attribute on the dimension's column, or provide an "
            "explicit `dimension_column` to join on.",
        )

    target_column = await get_column(session, node.current, column)  # type: ignore
    if dimension_column:
        # Check that the dimension column exists
        column_from_dimension = await get_column(
            session,
            dimension_node.current,  # type: ignore
            dimension_column,
        )

        # Check the dimension column's type is compatible with the target column's type
        if not column_from_dimension.type.is_compatible(target_column.type):
            raise DJInvalidInputException(
                f"The column {target_column.name} has type {target_column.type} "
                f"and is being linked to the dimension {dimension} via the dimension"
                f" column {dimension_column}, which has type {column_from_dimension.type}."
                " These column types are incompatible and the dimension cannot be linked",
            )

    join_column = dimension_column or primary_key_columns[0].name  # type: ignore
    link_input = JoinLinkInput(
        dimension_node=dimension,
        join_type=JoinType.LEFT,
        join_on=(f"{name}.{column} = {dimension_node.name}.{join_column}"),  # type: ignore
    )
    return await upsert_complex_dimension_link(
        session,
        name,
        link_input,
        current_user,
        save_history,
    )


async def remove_dimension_link(
    session: AsyncSession,
    node_name: str,
    link_identifier: LinkDimensionIdentifier,
    current_user: User,
    save_history: Callable,
):
    """
    Removes the dimension link identified by the origin node, the dimension node, and its role.
    """
    role_label = f" (role={link_identifier.role})" if link_identifier.role else ""
    _logger.info(
        "remove_dimension_link: start node=%s dimension=%s%s user=%s",
        node_name,
        link_identifier.dimension_node,
        role_label,
        current_user.username,
    )

    node = await Node.get_by_name(session, node_name)

    # Find the dimension node
    dimension_node = await get_node_by_name(
        session=session,
        name=link_identifier.dimension_node,
        node_type=NodeType.DIMENSION,
        include_inactive=True,
    )
    removed = False

    # Find cubes that are affected by this dimension link removal and update their statuses.
    # Pass targeted options so we only load what cube_elements_with_nodes() needs, rather
    # than the full _node_output_options() which pulls columns, attributes, parents, and
    # nested dimension_links for every downstream node in the graph.
    _logger.info(
        "remove_dimension_link: finding downstream cubes of %s",
        node_name,
    )
    downstream_cubes = await get_downstream_nodes(
        session,
        node_name,
        node_type=NodeType.CUBE,
        options=[
            selectinload(Node.current).options(
                selectinload(NodeRevision.cube_elements).selectinload(
                    Column.node_revision,
                ),
            ),
        ],
    )
    _logger.info(
        "remove_dimension_link: found %d downstream cube(s) of %s",
        len(downstream_cubes),
        node_name,
    )
    for cube in downstream_cubes:
        cube_dimension_nodes = [
            cube_elem_node.name
            for (element, cube_elem_node) in cube.current.cube_elements_with_nodes()
            if cube_elem_node and cube_elem_node.type == NodeType.DIMENSION
        ]
        if dimension_node.name in cube_dimension_nodes:
            _logger.info(
                "remove_dimension_link: invalidating cube %s (contains dimension %s)",
                cube.name,
                dimension_node.name,
            )
            cube.current.status = NodeStatus.INVALID
            session.add(cube)
            await save_history(
                event=status_change_history(
                    cube.current,  # type: ignore
                    NodeStatus.VALID,
                    NodeStatus.INVALID,
                    current_user=current_user,
                ),
                session=session,
            )

    await session.flush()

    # Create a new revision for dimension link removal
    node = cast(Node, node)
    new_revision = await create_new_revision_for_dimension_link_update(
        session,
        node,
        current_user,
    )
    _logger.info(
        "remove_dimension_link: new revision %s created for %s",
        new_revision.version,
        node_name,
    )

    # Delete the dimension link if one exists
    for link in new_revision.dimension_links:  # type: ignore
        if (
            link.dimension_id == dimension_node.id  # pragma: no cover
            and link.role == link_identifier.role  # pragma: no cover
        ):
            removed = True
            await session.delete(link)
    if not removed:
        return JSONResponse(
            status_code=HTTPStatus.NOT_FOUND,
            content={
                "message": f"Dimension link to node {link_identifier.dimension_node} "
                + (f"with role {link_identifier.role} " if link_identifier.role else "")
                + "not found",
            },
        )

    await save_history(
        event=History(
            entity_type=EntityType.LINK,
            entity_name=node.name,  # type: ignore
            node=node.name,  # type: ignore
            activity_type=ActivityType.DELETE,
            details={
                "version": node.current_version,
                "dimension": dimension_node.name,
                "role": link_identifier.role,
            },
            user=current_user.username,
        ),
        session=session,
    )
    await session.commit()
    await session.refresh(new_revision)  # type: ignore
    await session.refresh(node)
    return JSONResponse(
        status_code=201,
        content={
            "message": (
                f"Dimension link {link_identifier.dimension_node} "
                + (f"(role {link_identifier.role}) " if link_identifier.role else "")
                + f"to node {node_name} has been removed."
            )
            if removed
            else (
                f"Dimension link {link_identifier.dimension_node} "
                + (f"(role {link_identifier.role}) " if link_identifier.role else "")
                + f"to node {node_name} does not exist!"
            ),
        },
    )


async def upsert_reference_dimension_link(
    session: AsyncSession,
    node_name: str,
    node_column: str,
    dimension_node: str,
    dimension_column: str,
    role: str | None,
    current_user: User,
    save_history: Callable,
):
    node = await Node.get_by_name(session, node_name, raise_if_not_exists=True)
    dim_node = await Node.get_by_name(session, dimension_node, raise_if_not_exists=True)
    if dim_node.type != NodeType.DIMENSION:  # type: ignore
        raise DJInvalidInputException(
            message=f"Node {node.name} is not of type dimension!",  # type: ignore
        )

    # The target and dimension columns should both exist
    target_column = await get_column(session, node.current, node_column)  # type: ignore
    dim_column = await get_column(session, dim_node.current, dimension_column)  # type: ignore

    # Check the dimension column's type is compatible with the target column's type
    if not dim_column.type.is_compatible(target_column.type):
        raise DJInvalidInputException(
            f"The column {target_column.name} has type {target_column.type} "
            f"and is being linked to the dimension {dimension_node} "
            f"via the dimension column {dimension_column}, which has "
            f"type {dim_column.type}. These column types are incompatible"
            " and the dimension cannot be linked",
        )

    activity_type = (
        ActivityType.UPDATE if target_column.dimension_column else ActivityType.CREATE
    )

    # Create the reference link
    target_column.dimension_id = dim_node.id  # type: ignore
    target_column.dimension_column = (
        f"{dimension_column}[{role}]" if role else dimension_column
    )
    session.add(target_column)
    await save_history(
        event=History(
            entity_type=EntityType.LINK,
            entity_name=node.name,  # type: ignore
            node=node.name,  # type: ignore
            activity_type=activity_type,
            details={
                "node_name": node_name,  # type: ignore
                "node_column": node_column,
                "dimension_node": dimension_node,
                "dimension_column": dimension_column,
                "role": role,
            },
            user=current_user.username,
        ),
        session=session,
    )
    await session.commit()


async def create_new_revision_for_dimension_link_update(
    session: AsyncSession,
    node: Node,
    current_user: User,
) -> NodeRevision:
    """
    Create a new revision for the node to capture the dimension link changes in a new version
    """
    # Lock the node row and re-read current_version atomically to prevent two concurrent
    # requests from computing the same next version and hitting uq_noderevision_version.
    fresh_version = (
        await session.execute(
            select(Node.current_version).where(Node.id == node.id).with_for_update(),
        )
    ).scalar_one()

    # Load the NodeRevision at the locked version with all sub-relationships needed by
    # copy_existing_node_revision. This handles the case where another concurrent request
    # already bumped current_version between when we originally loaded `node` and now.
    loaded_revision = None if "current" in sqla_inspect(node).unloaded else node.current
    if (
        loaded_revision is not None
        and loaded_revision.version == fresh_version
        and can_copy_without_loading(loaded_revision)
    ):
        # The caller already loaded this very revision; querying it again would
        # return the same instance.
        current_revision = loaded_revision
    else:
        current_revision = (
            (
                await session.execute(
                    select(NodeRevision)
                    .where(
                        NodeRevision.node_id == node.id,
                        NodeRevision.version == fresh_version,
                    )
                    .options(*NodeRevision.default_load_options()),
                )
            )
            .unique()
            .scalar_one()
        )

    node.current_version = fresh_version

    new_revision = copy_existing_node_revision(current_revision, current_user)
    new_revision.version = str(Version.parse(fresh_version).next_minor_version())
    node.current_version = new_revision.version
    new_revision.node = node

    session.add(new_revision)
    await session.commit()
    await session.refresh(new_revision)
    await session.refresh(new_revision, ["dimension_links"])

    return new_revision


async def propagate_valid_status(
    session: AsyncSession,
    valid_nodes: list[NodeRevision],
    catalog_id: int,
    current_user: User,
    save_history: Callable,
) -> None:
    """
    Propagate a valid status by revalidating all downstream nodes
    """
    while valid_nodes:
        resolved_nodes = []
        for node_revision in valid_nodes:
            if node_revision.status != NodeStatus.VALID:
                raise DJException(
                    f"Cannot propagate valid status: Node `{node_revision.name}` is not valid",
                )
            downstream_nodes = await get_downstream_nodes(
                session=session,
                node_name=node_revision.name,
            )
            downstream_nodes = topological_sort(downstream_nodes)
            newly_valid_nodes = []
            for node in downstream_nodes:
                node_validator = await validate_node_data(
                    data=node.current,
                    session=session,
                )
                node.current.status = node_validator.status
                if node_validator.status == NodeStatus.VALID:
                    node.current.columns = node_validator.columns or []
                    node.current.status = NodeStatus.VALID
                    node.current.catalog_id = catalog_id
                    await save_history(
                        event=status_change_history(
                            node.current,
                            NodeStatus.INVALID,
                            NodeStatus.VALID,
                            current_user=current_user,
                        ),
                        session=session,
                    )
                    newly_valid_nodes.append(node.current)
                session.add(node.current)
                await session.commit()
                await session.refresh(node.current)
            resolved_nodes.extend(newly_valid_nodes)
        valid_nodes = resolved_nodes


async def delete_orphaned_missing_parents(session: AsyncSession) -> None:
    """
    Delete MissingParent entries that have no remaining references.

    This should be called after operations that remove node references
    (like hard delete or deactivate) to clean up orphaned MissingParents.
    """
    orphaned_missing_parents = (
        (
            await session.execute(
                select(MissingParent)
                .outerjoin(
                    NodeMissingParents,
                    MissingParent.id == NodeMissingParents.missing_parent_id,
                )
                .where(NodeMissingParents.missing_parent_id.is_(None)),
            )
        )
        .scalars()
        .all()
    )

    for orphan in orphaned_missing_parents:
        _logger.info(f"Deleting orphaned MissingParent: {orphan.name}")
        await session.delete(orphan)


async def mark_node_as_missing_parent(
    session: AsyncSession,
    node_name: str,
    node: Node | None,
    invalidate_downstreams: bool = True,
    remove_parent_relationships: bool = False,
    current_user: User | None = None,
    save_history: Callable | None = None,
) -> tuple[MissingParent, list[Node]]:
    """
    Get or create a MissingParent entry for a node and update downstream nodes.

    Args:
        session: Database session
        node_name: Name of the missing/deleted node
        node: The Node object (if available, for removing from parents)
        invalidate_downstreams: Whether to mark downstream nodes as invalid
        remove_parent_relationships: Whether to remove from parents (True for hard delete, False for deactivation)
        current_user: Current user (required if invalidate_downstreams=True)
        save_history: History callback (required if invalidate_downstreams=True)

    Returns:
        A tuple of (MissingParent object, list of downstream nodes)
    """
    # `missingparent.name` has no unique constraint, so duplicates can
    # exist. Reuse the first match; orphans get cleaned up later.
    missing_parent_result = await session.execute(
        select(MissingParent).where(MissingParent.name == node_name),
    )
    existing_missing_parents = list(missing_parent_result.scalars().all())
    if existing_missing_parents:
        missing_parent = existing_missing_parents[0]
        _logger.info(
            f"MissingParent already exists for: {node_name} "
            f"({len(existing_missing_parents)} row(s); using id={missing_parent.id})",
        )
    else:
        _logger.info(f"Creating MissingParent for node: {node_name}")
        missing_parent = MissingParent(name=node_name)
        session.add(missing_parent)
        await session.flush()  # Get the id

    # Find all downstream nodes and update them
    downstreams = await get_downstream_nodes(session, node_name)
    _logger.info(
        f"Found {len(downstreams)} downstream nodes for {node_name}: {[d.name for d in downstreams]}",
    )

    for downstream in downstreams:
        # Mark downstream as invalid if requested
        if invalidate_downstreams and downstream.current.status != NodeStatus.INVALID:
            if not current_user or not save_history:
                raise ValueError(
                    "current_user and save_history are required when invalidate_downstreams=True",
                )
            downstream.current.status = NodeStatus.INVALID
            await save_history(
                event=status_change_history(
                    downstream.current,
                    NodeStatus.VALID,
                    NodeStatus.INVALID,
                    parent_node=node_name,
                    current_user=current_user,
                ),
                session=session,
            )

        # Load relationships before accessing
        await session.refresh(downstream.current, ["missing_parents", "parents"])

        # Add to missing_parents
        if missing_parent not in downstream.current.missing_parents:
            downstream.current.missing_parents.append(missing_parent)

        # Remove from parents only if requested (for hard delete, not deactivation)
        if remove_parent_relationships and node and node in downstream.current.parents:
            downstream.current.parents.remove(node)

        session.add(downstream)

    return missing_parent, downstreams


async def deactivate_node(
    session: AsyncSession,
    name: str,
    current_user: User,
    save_history: Callable,
    query_service_client: QueryServiceClient,
    background_tasks: BackgroundTasks,
    request_headers: dict[str, str] | None = None,
    message: str | None = None,
):
    """
    Deactivates a node and propagates to all downstreams.

    A deactivated node stops materializing. Restoring it does not reschedule
    anything, so leaving its workflows running would keep writing a table whose node
    is not readable -- which is why this path has always asked the query service to
    stop them. It just could not stop a cube's: those workflows are named in the
    materialization config, not derivable from the node and materialization name, so
    the teardown goes through the shared helper that knows both dialects.
    """
    node = await Node.get_by_name(session, name, raise_if_not_exists=True)

    # Mark node as missing parent and update downstream nodes
    # For deactivation, we keep parent relationships intact so upstream queries can still find them
    _, _ = await mark_node_as_missing_parent(
        session=session,
        node_name=name,
        node=node,
        invalidate_downstreams=True,
        remove_parent_relationships=False,  # Keep relationships for deactivation
        current_user=current_user,
        save_history=save_history,
    )

    # If the node has materializations, stop the workflows behind them. Collected
    # here, before the deactivation, and handed to a background task as detached
    # copies so the query service call happens off the request path.
    teardowns = await collect_materialization_teardowns(session, [name])
    if teardowns:
        background_tasks.add_task(
            stop_materialization_workflows,
            query_service_client,
            teardowns,
            request_headers=request_headers,
        )

    now = datetime.now(UTC)
    node.deactivated_at = UTCDatetime(  # type: ignore
        year=now.year,
        month=now.month,
        day=now.day,
        hour=now.hour,
        minute=now.minute,
        second=now.second,
    )
    session.add(node)
    await save_history(
        event=History(
            entity_type=EntityType.NODE,
            entity_name=name,
            node=name,
            activity_type=ActivityType.DELETE,
            details={"message": message} if message else {},
            user=current_user.username,
        ),
        session=session,
    )

    # Clean up orphaned MissingParents
    await delete_orphaned_missing_parents(session)

    await session.commit()
    await session.refresh(node, ["current"])


async def activate_node(
    session: AsyncSession,
    name: str,
    current_user: User,
    save_history: Callable,
    message: str | None = None,
):
    """Restores node and revalidate all downstreams."""
    node = await get_node_by_name(
        session,
        name,
        with_current=True,
        include_inactive=True,
    )
    if not node.deactivated_at:
        raise DJInvalidInputException(
            http_status_code=HTTPStatus.BAD_REQUEST,
            message=f"Cannot restore `{name}`, node already active.",
        )
    node.deactivated_at = None  # type: ignore

    # `missingparent.name` is non-unique, so duplicates can exist; clean
    # up every match below.
    missing_parents_result = await session.execute(
        select(MissingParent).where(MissingParent.name == name),
    )
    missing_parents = list(missing_parents_result.scalars().all())
    _logger.info(
        f"Activating node {name}, found {len(missing_parents)} MissingParent row(s)",
    )

    # Find downstream nodes that need revalidation
    # Since we keep parent relationships during deactivation (only remove on hard delete),
    # we can use the normal get_downstream_nodes which uses NodeRelationship
    downstreams = await get_downstream_nodes(
        session,
        node.name,
        options=[
            selectinload(Node.current).options(
                selectinload(NodeRevision.columns).options(
                    selectinload(Column.attributes).joinedload(
                        ColumnAttribute.attribute_type,
                    ),
                    selectinload(Column.dimension),
                ),
                selectinload(NodeRevision.parents),
                selectinload(NodeRevision.missing_parents),
                selectinload(NodeRevision.cube_elements).selectinload(
                    Column.node_revision,
                ),
            ),
        ],
    )
    _logger.info(
        f"Found {len(downstreams)} downstream nodes to revalidate",
    )
    for downstream in downstreams:
        _logger.info(f"Processing downstream: {downstream.name}")

        # Remove from missing_parents and add back to parents. Iterate over
        # all MissingParent rows with this name — different downstreams
        # may be linked to different duplicates, so we clean up each
        # downstream against the full set.
        for missing_parent in missing_parents:
            if missing_parent in downstream.current.missing_parents:
                downstream.current.missing_parents.remove(missing_parent)
        # Re-link parent directly via INSERT...ON CONFLICT DO NOTHING. The
        # ORM collection approach is racy here: selectinload + autoflush
        # ordering can produce either a missed-row read (we append, then
        # flush a duplicate) or a stale in-memory state that triggers a
        # duplicate insert during a later autoflush. We've seen both on
        # 3.11 and 3.13. Going through the table directly sidesteps both.
        await session.execute(
            pg_insert(NodeRelationship)
            .values(
                parent_id=node.id,
                parent_version="latest",
                child_id=downstream.current.id,
            )
            .on_conflict_do_nothing(index_elements=["parent_id", "child_id"]),
        )

        _logger.info(
            f"Revalidating downstream: {downstream.name} (type={downstream.type}, old_status={downstream.current.status})",
        )
        old_status = downstream.current.status
        if downstream.type == NodeType.CUBE:
            downstream.current.status = NodeStatus.VALID
            # Refresh cube elements to get latest status after revalidation
            for element in downstream.current.cube_elements:
                if element.node_revision:  # pragma: no cover
                    await session.refresh(element.node_revision, ["status"])
                    if element.node_revision.status == NodeStatus.INVALID:
                        downstream.current.status = (  # pragma: no cover
                            NodeStatus.INVALID
                        )
        else:
            # We should not fail node restoration just because of some nodes
            # that have been invalid already and stay that way.
            node_validator = await validate_node_data(downstream.current, session)
            downstream.current.status = node_validator.status
            if node_validator.errors:
                _logger.info(
                    f"  Validation errors: {[str(e) for e in node_validator.errors]}",
                )
                downstream.current.status = NodeStatus.INVALID
        session.add(downstream)
        await session.flush()  # Flush so other nodes can see the updated status
        if old_status != downstream.current.status:
            await save_history(
                event=status_change_history(
                    downstream.current,
                    old_status,
                    downstream.current.status,
                    parent_node=node.name,
                    current_user=current_user,
                ),
                session=session,
            )

    session.add(node)
    await save_history(
        event=History(
            entity_type=EntityType.NODE,
            entity_name=node.name,
            node=node.name,
            activity_type=ActivityType.RESTORE,
            details={"message": message} if message else {},
            user=current_user.username,
        ),
        session=session,
    )

    # Clean up orphaned MissingParents (the restored node's MissingParent may now be orphaned)
    await delete_orphaned_missing_parents(session)

    await session.commit()


async def revalidate_node(
    name: str,
    session: AsyncSession,
    current_user: User,
    save_history: Callable,
    update_query_ast: bool = False,
    background_tasks: BackgroundTasks = None,
    record_revision_bump_event: bool = True,
) -> NodeValidator:
    """
    Revalidate a single existing node and update its status appropriately.

    ``record_revision_bump_event`` controls whether this function emits a
    history event when it creates a new revision. Callers that already write
    their own (richer) event for the same revision bump — notably
    ``propagate_update_downstream`` — pass False to avoid duplicate audit
    rows for the same version change.
    """
    node = await Node.get_by_name(
        session,
        name,
        options=[
            joinedload(Node.current).options(*NodeRevision.default_load_options()),
            joinedload(Node.tags),
        ],
        raise_if_not_exists=True,
    )
    assert node is not None  # raise_if_not_exists=True ensures this
    current_node_revision = node.current  # type: ignore

    # Revalidate source node
    if current_node_revision.type == NodeType.SOURCE:
        if current_node_revision.status != NodeStatus.VALID:  # pragma: no cover
            current_node_revision.status = NodeStatus.VALID
            await save_history(
                event=status_change_history(
                    current_node_revision,
                    NodeStatus.INVALID,
                    NodeStatus.VALID,
                    current_user=current_user,
                ),
                session=session,
            )
            session.add(current_node_revision)
            await session.commit()
            await session.refresh(current_node_revision)
        return NodeValidator(
            status=node.current.status,  # type: ignore
            columns=node.current.columns,  # type: ignore
        )

    # Revalidate cube node
    if current_node_revision.type == NodeType.CUBE:
        cube_node = await Node.get_cube_by_name(session, name)
        current_node_revision = cube_node.current  # type: ignore
        cube_metrics = [metric.name for metric in current_node_revision.cube_metrics()]
        cube_dimensions = current_node_revision.cube_dimensions()
        errors = []
        try:
            await validate_cube(
                session,
                metric_names=cube_metrics,
                dimension_names=cube_dimensions,
                require_dimensions=False,
            )
            current_node_revision.status = NodeStatus.VALID
        except DJException as exc:  # pragma: no cover
            current_node_revision.status = NodeStatus.INVALID
            if exc.errors:
                errors.extend(exc.errors)
            else:
                errors.append(
                    DJError(code=ErrorCode.INVALID_DIMENSION, message=exc.message),
                )
        session.add(current_node_revision)
        await session.commit()
        return NodeValidator(
            status=current_node_revision.status,
            columns=current_node_revision.columns,
            errors=errors,
        )

    # Revalidate all other node types.
    # NOTE: uses validate_node_data_v2 so POST /nodes/{name}/validate/ exercises
    # the new validator. Every other call site (create flows, propagation,
    # downstream reference resolution) stays on legacy until cutover.
    node_validator = await validate_node_data_v2(current_node_revision, session)

    # Compile and save query AST
    if update_query_ast and background_tasks:
        background_tasks.add_task(  # pragma: no cover
            save_query_ast,
            session=session,
            node_name=node.name,  # type: ignore
        )

    # Update the status
    node.current.status = node_validator.status  # type: ignore

    # Update parent relationships from validation
    parent_names = {
        node_revision.name for node_revision in node_validator.dependencies_map.keys()
    }
    if parent_names:
        _logger.info(f"Updating parents for {node.name} to: {parent_names}")
        parent_refs = (
            (
                await session.execute(
                    select(Node)
                    .where(Node.name.in_(parent_names))
                    .options(joinedload(Node.current)),
                )
            )
            .unique()
            .scalars()
            .all()
        )
        # Only reassign when the PK set actually changed. Blind reassignment
        # makes SA diff by Python identity, and a fresh select may return
        # different ORM instances for the same rows, leading it to stage a
        # DELETE+INSERT for an unchanged (parent_id, child_id) pair — the
        # INSERT then races autoflush and hits the PK constraint.
        current_parent_ids = {p.id for p in node.current.parents}  # type: ignore
        target_parent_ids = {p.id for p in parent_refs}
        if current_parent_ids != target_parent_ids:
            node.current.parents = list(parent_refs)  # type: ignore
        _logger.info(f"Updated parents to: {[p.name for p in parent_refs]}")
    else:
        _logger.info(f"No parents found in dependencies for {node.name}")

    existing_columns = {col.name: col for col in node.current.columns}  # type: ignore

    # Validate dimension links
    to_remove = set()
    for link in node.current.dimension_links:  # type: ignore
        if not link.foreign_key_column_names.intersection(set(existing_columns)):
            to_remove.add(link)  # pragma: no cover
            await session.delete(link)  # pragma: no cover

    # Detect column changes from the validator. We DON'T mutate node.current
    # here — if any changes are detected we fork into a new revision below
    # and apply the mutations there, so the previous revision's stored
    # columns remain a faithful snapshot of what was committed at that
    # version. Track *why* the validator decided a column changed so the
    # history event can explain the bump.
    #
    # Uses the shared comparison so removals are seen at all: walking the
    # validator's columns can only find what the validator produced, so a column
    # the revision still stores but the query no longer selects went unnoticed.
    column_changes = describe_column_changes(
        node.current.columns,  # type: ignore
        node_validator.columns,
    )
    type_changes: list[dict] = column_changes.get("type_changes", [])
    added_columns: list[str] = column_changes.get("added_columns", [])
    removed_columns: list[str] = column_changes.get("removed_columns", [])
    # Not a column change, and so not part of the shared comparison: `order` is
    # DJ's own bookkeeping rather than anything the query says.
    order_fixed: list[str] = [
        col.name
        for col in node_validator.columns
        if col.name in existing_columns and existing_columns[col.name].order is None
    ]
    # A tier rather than a version, so propagation can hand the same value to
    # `bump_version` for downstream cubes.
    #
    # Any column change is major. An addition looks harmless -- nothing could
    # already reference a column that did not exist -- but the query produced it,
    # and a query edit can move a filter or a join while leaving the rest of the
    # projection identical. Demoting additions to MINOR buys nothing anyway: the
    # cube rebuild below skips only NONE, so a minor bump rebuilds all the same.
    #
    # `order_fixed` earns no tier. DJ filling in a missing projection index is its
    # own bookkeeping, not a change to the node, so a revision would describe
    # nothing and any tier above NONE would rebuild every cube below. It is applied
    # to the current revision in place instead, below.
    change_tier = fold_change_tiers(
        [
            ChangeTier.MAJOR
            if (type_changes or removed_columns or added_columns)
            else ChangeTier.NONE,
        ],
    )
    updated_columns = change_tier is not ChangeTier.NONE

    _logger.info(
        "Columns updated: %s (tier %s) for node %s (current version: %s) — "
        "type_changes=%s, order_fixed=%s, added_columns=%s, removed_columns=%s",
        updated_columns,
        change_tier.name,
        node.name,
        node.current.version,
        type_changes,
        order_fixed,
        added_columns,
        removed_columns,
    )
    # Only create a new revision if the columns have been updated
    if updated_columns:  # type: ignore
        new_revision = copy_existing_node_revision(node.current, current_user)  # type: ignore
        new_revision.version = bump_version(node.current.version, change_tier)  # type: ignore

        new_revision.status = node_validator.status
        # Snapshot pending m2m state before compile — autoflush during
        # compile has raced a phantom (parent_id, child_id) insert in CI.
        # If it fires again, this log tells us exactly which objects SA
        # thinks have dirty parent collections.
        dirty_m2m = [
            (type(obj).__name__, getattr(obj, "id", None), getattr(obj, "name", None))
            for obj in session.dirty
            if hasattr(obj, "parents")
        ]
        new_objs = [
            (type(obj).__name__, getattr(obj, "name", None)) for obj in session.new
        ]
        _logger.info(
            f"revalidate_node({node.name}) pre-compile session state: "
            f"dirty_with_parents={dirty_m2m}, new={new_objs}, "
            f"node.current.parents={[(p.id, p.name) for p in node.current.parents]}, "  # type: ignore
            f"new_revision.parents={[(p.id, p.name) for p in new_revision.parents]}",
        )
        new_revision.lineage = [
            lineage.model_dump()
            for lineage in await get_column_level_lineage(session, new_revision)
        ]

        # Save which columns were modified vs the previous revision. Compare
        # against node.current — not new_revision — because new_revision.columns
        # is the deep copy that's about to be overwritten by the merge below,
        # while node.current is the unmodified pre-fork snapshot. Pre-refactor
        # this compared against new_revision and got the same answer only
        # because node.current had been mutated in place; with the in-place
        # mutation removed, the right baseline is node.current.
        node_validator.updated_columns = node_validator.modified_columns(
            node.current,  # type: ignore
        )
        # Build new_revision.columns in validator order. Existing columns
        # come from the deep copy (preserving description / display_name /
        # unit / partition); brand-new columns come straight from the
        # validator output. Type and order fixes are applied here — not on
        # node.current — so the previous revision's stored columns remain a
        # faithful snapshot of what was committed at that version.
        #
        # Columns missing from validator output (e.g., the query changed to
        # SELECT fewer fields) are dropped naturally by rebuilding the list.
        copied_by_name = {col.name: col for col in new_revision.columns}
        merged_columns: list[Column] = []
        for idx, validator_col in enumerate(node_validator.columns):
            copied = copied_by_name.get(validator_col.name)
            if copied is not None:
                if copied.type != validator_col.type:
                    copied.type = validator_col.type
                if copied.order is None:
                    copied.order = idx
                merged_columns.append(copied)
            else:
                validator_col.order = idx
                merged_columns.append(validator_col)
        new_revision.columns = merged_columns

        # Save the new revision of the child
        node.current_version = new_revision.version  # type: ignore
        new_revision.node_id = node.id  # type: ignore
        session.add(node)
        session.add(new_revision)

        # Record the revision bump so the audit trail reflects revalidate-
        # driven version changes, not just deploy-driven ones, and explains
        # *which* validator-detected differences triggered it (type changes,
        # new columns, dropped columns, missing column orders). Skip when the
        # caller will write its own (richer) event for the same bump.
        if record_revision_bump_event:
            history_details: dict = {
                "version": new_revision.version,
                "reason": "revalidate",
                **column_changes,
            }
            if order_fixed:
                history_details["order_fixed"] = order_fixed
            await save_history(
                event=History(
                    entity_type=EntityType.NODE,
                    entity_name=node.name,  # type: ignore
                    node=node.name,  # type: ignore
                    activity_type=ActivityType.UPDATE,
                    details=history_details,
                    user=current_user.username,
                ),
                session=session,
            )
    elif order_fixed:
        # No new revision was earned, so the backfill lands on the current one.
        # Leaving it unset is not free: readers sort by `order` with None last, so
        # an unordered column drifts to the end of the projection. Only missing
        # values are filled, so an order set deliberately is never overwritten.
        for idx, validator_col in enumerate(node_validator.columns):
            stored_col = existing_columns[validator_col.name]
            if stored_col.order is None:
                stored_col.order = idx
        session.add(node.current)  # type: ignore

        # The audit trail records that DJ touched the row even though the node's
        # definition did not change, so a column that changes position has an
        # explanation. Not gated on ``record_revision_bump_event``: this is not a
        # revision bump, and no caller writes a richer event in its place.
        await save_history(
            event=History(
                entity_type=EntityType.NODE,
                entity_name=node.name,  # type: ignore
                node=node.name,  # type: ignore
                activity_type=ActivityType.UPDATE,
                details={
                    # The version the node still has -- this event explains a
                    # metadata fix, not a bump.
                    "version": node.current.version,  # type: ignore
                    "reason": "column order backfill",
                    "order_fixed": order_fixed,
                },
                user=current_user.username,
            ),
            session=session,
        )
    await session.commit()
    await session.refresh(node.current)  # type: ignore
    await session.refresh(node, ["current"])

    # For metric nodes, derive frozen measures (ensures they exist even for
    # metrics created via deployment or updated after initial creation)
    if (
        current_node_revision.type == NodeType.METRIC
        and node_validator.status == NodeStatus.VALID
        and background_tasks
    ):
        background_tasks.add_task(
            derive_frozen_measures,
            node.current.id,  # type: ignore
            current_user=current_user,
            # Revalidation is governed on the node itself.
            access_target=Resource.from_node(node),  # type: ignore
        )

    return node_validator


@dataclass
class HardDeleteNodeResult:
    """
    What a hard delete did: its downstream impact, plus any materialization
    workflow the query service would not stop on the way out.
    """

    impact: list[dict[str, Any]]
    materialization_failures: list[str]


async def hard_delete_node(
    name: str,
    session: AsyncSession,
    current_user: User,
    save_history: Callable,
    query_service_client: QueryServiceClient | None = None,
    request_headers: dict[str, str] | None = None,
) -> HardDeleteNodeResult:
    """
    Hard delete a node, destroying all links and invalidating all downstream nodes.
    This should be used with caution, deactivating a node is preferred.

    The node's materializations are read before it is deleted and their workflows
    stopped once the delete has committed. Deleting the node cascades away the rows
    naming those workflows, so a delete that skips this leaves the query service
    firing jobs on schedule that DJ can no longer even name, let alone stop.
    """
    node = await Node.get_by_name(
        session,
        name,
        options=[joinedload(Node.current), joinedload(Node.revisions)],
        include_inactive=True,
        raise_if_not_exists=True,
    )
    node = cast(Node, node)

    # Mark node as missing parent and update downstream nodes (without invalidating)
    # For hard delete, we remove parent relationships since the node is being permanently deleted
    _, downstream_nodes = await mark_node_as_missing_parent(
        session=session,
        node_name=name,
        node=node,
        invalidate_downstreams=False,
        remove_parent_relationships=True,  # Remove relationships for hard delete
    )

    linked_nodes = []
    if node.type == NodeType.DIMENSION:  # type: ignore
        linked_nodes = await get_nodes_with_common_dimensions(
            session=session,
            common_dimensions=[node],  # type: ignore
        )

    teardowns = await collect_materialization_teardowns(session, [name])

    await session.delete(node)
    await session.commit()

    # Straight after the commit that made the deletion durable, and before the
    # downstream revalidation below, which is DB work that could fail and must not
    # be what decides whether the workflows get stopped.
    materialization_failures = stop_materialization_workflows(
        query_service_client,
        teardowns,
        request_headers=request_headers,
    )

    impact = []  # Aggregate all impact of this deletion to include in response

    # Revalidate all downstream nodes in topological order so that parents are
    # revalidated (and marked invalid) before their children are checked.
    downstream_nodes = topological_sort(downstream_nodes)
    for node in downstream_nodes:
        await save_history(  # Capture this in the downstream node's history
            event=History(
                entity_type=EntityType.DEPENDENCY,
                entity_name=name,
                node=node.name,
                activity_type=ActivityType.DELETE,
                user=current_user.username,
            ),
            session=session,
        )
        node_validator = await revalidate_node(
            name=node.name,
            session=session,
            current_user=current_user,
            save_history=save_history,
            update_query_ast=False,
        )
        impact.append(
            {
                "name": node.name,
                "status": node_validator.status if node_validator else "unknown",
                "effect": "downstream node is now invalid",
            },
        )

    # Revalidate all linked nodes
    for node in linked_nodes:
        await save_history(  # Capture this in the downstream node's history
            event=History(
                entity_type=EntityType.LINK,
                entity_name=name,
                node=node.name,
                activity_type=ActivityType.DELETE,
                user=current_user.username,
            ),
            session=session,
        )
        node_validator = await revalidate_node(
            name=node.name,
            session=session,
            current_user=current_user,
            save_history=save_history,
            update_query_ast=False,
        )
        impact.append(
            {
                "name": node.name,
                "status": node_validator.status,
                "effect": "broken link",
            },
        )
    await save_history(  # Capture this in the downstream node's history
        event=History(
            entity_type=EntityType.NODE,
            entity_name=name,
            node=node.name,
            activity_type=ActivityType.DELETE,
            details={
                "impact": impact,
            },
            user=current_user.username,
        ),
        session=session,
    )
    await session.commit()  # Commit the history events

    # Clean up orphaned MissingParents
    await delete_orphaned_missing_parents(session)
    await session.commit()

    return HardDeleteNodeResult(
        impact=impact,
        materialization_failures=materialization_failures,
    )


async def refresh_source(
    name: str,
    session: AsyncSession,
    current_user: User,
    save_history: Callable,
    query_service_client: QueryServiceClient,
    request: Request,
):
    request_headers = dict(request.headers)
    source_node = await Node.get_by_name(
        session,
        name,
        options=NodeOutput.load_options(),
    )
    current_revision = source_node.current  # type: ignore

    # If this is a view-based source node, let's rerun the create view
    new_query = None
    if current_revision.query:
        catalog = await get_catalog_by_name(
            session=session,
            name=current_revision.catalog.name,
        )
        query_create = QueryCreate(
            engine_name=catalog.engines[0].name,
            catalog_name=catalog.name,
            engine_version=catalog.engines[0].version,
            submitted_query=current_revision.query,
            async_=False,
        )
        await query_service_client.create_view(
            view_name=current_revision.table,
            query_create=query_create,
            request_headers=request_headers,
        )
        new_query = current_revision.query

    # Get the latest columns and owner for the source node's table from the query service
    table_metadata = None
    new_columns = []
    try:
        table_metadata = await query_service_client.get_table_metadata(
            current_revision.catalog.name,
            current_revision.schema_,  # type: ignore
            current_revision.table,  # type: ignore
            request_headers,
            current_revision.catalog.engines[0]
            if len(current_revision.catalog.engines) >= 1
            else None,
        )
        new_columns = table_metadata.columns
    except DJDoesNotExistException:
        # continue with the update, if the table was not found
        pass

    # Apply the table's owner before the column comparison below, so that an
    # ownership-only change still takes effect on the two short-circuit paths.
    # ``owner is None`` means "no ownership information", never "no owner", so it
    # leaves the node's existing owners alone.
    if table_metadata is not None and table_metadata.owner is not None:
        await apply_table_owner(
            session,
            source_node,  # type: ignore
            table_metadata.owner,
            save_history,
            current_user,
        )

    # Descriptions are deliberately not recorded in the audit trail: a comment is
    # documentation, not something a reported number can turn on.
    if table_metadata is not None:
        apply_table_descriptions(session, current_revision, table_metadata)
        await apply_table_primary_key(
            session,
            source_node,  # type: ignore
            table_metadata.primary_key,
            current_user,
            save_history,
        )

    refresh_details = {}
    if new_columns:
        # check if any of the columns have changed (only continue with update if they have)
        column_changes = {col.identifier() for col in current_revision.columns} != {
            (col.name, str(parse_rule(str(col.type), "dataType")))
            for col in new_columns
        }

        # if the columns haven't changed and the node has a table, we can skip the update
        if not column_changes:
            if not source_node.missing_table:  # type: ignore
                # No revision to fork. An ownership change is already recorded by
                # apply_table_owner above, and descriptions are deliberately not
                # audited, so there is nothing further to record here.
                await session.commit()
                return source_node  # type: ignore
            # if the columns haven't changed but the node has a missing table, we should fix it
            source_node.missing_table = False  # type: ignore
            refresh_details["missing_table"] = "False"
    else:
        # since we don't see any columns, we assume the table is gone
        if source_node.missing_table:  # type: ignore
            # but if the node already has a missing table, we can skip the update
            await session.commit()
            return source_node  # type: ignore
        source_node.missing_table = True  # type: ignore
        new_columns = current_revision.columns
        refresh_details["missing_table"] = "True"

    # Create a new node revision with the updated columns and bump the version
    old_version = Version.parse(source_node.current_version)  # type: ignore
    new_revision = NodeRevision(
        name=current_revision.name,
        type=current_revision.type,
        node_id=current_revision.node_id,
        display_name=current_revision.display_name,
        description=current_revision.description,
        mode=current_revision.mode,
        catalog_id=current_revision.catalog_id,
        schema_=current_revision.schema_,
        table=current_revision.table,
        status=current_revision.status,
        dimension_links=[
            DimensionLink(
                dimension_id=link.dimension_id,
                join_sql=link.join_sql,
                join_type=link.join_type,
                join_cardinality=link.join_cardinality,
                role=link.role,
                materialization_conf=link.materialization_conf,
                default_value=link.default_value,
                default_values=link.default_values,
                spark_hints=link.spark_hints,
            )
            for link in current_revision.dimension_links
        ],
        created_by_id=current_user.id,
        query=new_query,
    )
    new_revision.version = str(old_version.next_major_version())
    new_revision.columns = [
        Column(
            name=column.name,
            type=column.type,
            node_revision=new_revision,
            order=idx,
        )
        for idx, column in enumerate(new_columns)
    ]

    # Keep the dimension links and attributes on the columns from the node's
    # last revision if any existed
    new_revision.copy_dimension_links_from_revision(current_revision)

    # Point the source node to the new revision
    source_node.current_version = new_revision.version  # type: ignore
    new_revision.extra_validation()

    session.add(new_revision)
    session.add(source_node)

    refresh_details["version"] = new_revision.version
    # Explain the bump the same way `revalidate` does. A source column changing
    # type can change a metric computed from it, so "which columns and how" is
    # the part of a refresh worth auditing.
    refresh_details.update(
        describe_column_changes(current_revision.columns, new_columns),
    )
    await save_history(
        event=History(
            entity_type=EntityType.NODE,
            entity_name=source_node.name,  # type: ignore
            node=source_node.name,  # type: ignore
            activity_type=ActivityType.REFRESH,
            details=refresh_details,
            user=current_user.username,
        ),
        session=session,
    )
    await session.commit()

    source_node = await Node.get_by_name(
        session,
        name,
        options=NodeOutput.load_options(),
    )
    await session.refresh(source_node, ["current"])
    return source_node
