"""
Node resolvers
"""

from collections import OrderedDict
from typing import Any

from sqlalchemy import select as sa_select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer, joinedload, load_only, noload, selectinload
from strawberry.types import Info

from datajunction_server.api.graphql.resolvers.tags import tag_load_options
from datajunction_server.api.graphql.resolvers.users import user_load_options
from datajunction_server.api.graphql.scalars.node import (
    NodeName,
    NodeSortField,
    is_scalar_only,
)
from datajunction_server.api.graphql.scalars.sql import CubeDefinition
from datajunction_server.api.graphql.utils import (
    dedupe_append,
    extract_fields,
    resolver_session,
)
from datajunction_server.database.attributetype import AttributeType, ColumnAttribute
from datajunction_server.database.dimensionlink import DimensionLink
from datajunction_server.database.node import Column, CubeRelationship
from datajunction_server.database.node import Node as DBNode
from datajunction_server.database.node import NodeRevision as DBNodeRevision
from datajunction_server.errors import DJNodeNotFound
from datajunction_server.internal.access.group_membership import (
    get_group_membership_service,
)
from datajunction_server.models.custom_metadata import CustomMetadataFilter
from datajunction_server.models.node import NodeMode, NodeStatus, NodeType


class _RawColumn:
    """Lightweight stand-in for Column ORM objects in the scalar-only path."""

    __slots__ = ("dimension_column", "name", "order", "type")

    def __init__(self, name, dimension_column, col_type, order):
        self.name = name
        self.dimension_column = dimension_column
        self.type = col_type
        self.order = order

    @property
    def cube_element_name(self) -> str:
        """Role-qualified identity matching the ORM Column contract."""
        return self.name + (self.dimension_column or "")


async def _attach_raw_columns(session, nodes):
    """
    Fetch column data and metric names as raw rows and inject into each
    cube node's current revision, bypassing ORM hydration.
    """
    cube_nodes = [
        node
        for node in nodes
        if node.current is not None and node.type == NodeType.CUBE
    ]
    if not cube_nodes:
        return

    rev_ids = [node.current.id for node in cube_nodes]

    # Fetch cube's own columns as raw tuples
    col_result = await session.execute(
        sa_select(
            Column.node_revision_id,
            Column.name,
            Column.dimension_column,
            Column.type,
            Column.order,
        )
        .where(Column.node_revision_id.in_(rev_ids))
        .order_by(Column.node_revision_id, Column.order),
    )
    cols_by_rev: dict[int, list] = {}
    for rev_id, name, dim_col, col_type, order in col_result:
        cols_by_rev.setdefault(rev_id, []).append(
            _RawColumn(name, dim_col, col_type, order),
        )

    # Fetch metric element names per cube via the cube join table, along with
    # the metric NodeRevision's plain scalar fields. The cube element Column's
    # ``node_revision_id`` points at the metric revision, so a single extra join
    # gives us displayName/description/mode without hydrating any ORM objects.
    metric_result = await session.execute(
        sa_select(
            CubeRelationship.cube_id,
            Column.name,
            DBNodeRevision.id,
            DBNodeRevision.display_name,
            DBNodeRevision.description,
            DBNodeRevision.mode,
            DBNodeRevision.version,
            DBNodeRevision.status,
            DBNodeRevision.updated_at,
            DBNodeRevision.custom_metadata,
        )
        .join(Column, Column.id == CubeRelationship.cube_element_id)
        .join(DBNodeRevision, DBNodeRevision.id == Column.node_revision_id)
        .where(
            CubeRelationship.cube_id.in_(rev_ids),
            DBNodeRevision.type == NodeType.METRIC,
        ),
    )
    metric_names_by_rev: dict[int, set[str]] = {}
    metric_scalars_by_rev: dict[int, dict[str, dict]] = {}
    for (
        cube_id,
        elem_name,
        rev_id,
        display_name,
        description,
        mode,
        version,
        status,
        updated_at,
        custom_metadata,
    ) in metric_result:
        metric_name = elem_name.replace("_DOT_", ".")
        metric_names_by_rev.setdefault(cube_id, set()).add(metric_name)
        metric_scalars_by_rev.setdefault(cube_id, {})[metric_name] = {
            "id": rev_id,
            "name": metric_name,
            "display_name": display_name,
            "description": description,
            "mode": mode,
            "version": version,
            "status": status,
            "updated_at": updated_at,
            "custom_metadata": custom_metadata,
            "type": NodeType.METRIC,
        }

    # Inject raw columns, metric names, and metric scalars into each cube
    # revision on *separate* attributes. We must NOT overwrite ``current.columns``
    # (the ORM relationship): ``node.current`` shares identity with the matching
    # entry in ``node.revisions``, so clobbering it with ``_RawColumn`` stubs
    # would break a sibling ``revisions { columns }`` selection. The cube_metrics
    # /cube_dimensions fast paths read ``_cube_raw_columns`` instead.
    for node in cube_nodes:
        rev_id = node.current.id
        node.current._cube_raw_columns = cols_by_rev.get(rev_id, [])
        node.current._cube_metric_names = metric_names_by_rev.get(rev_id, set())
        node.current._cube_metric_scalars = metric_scalars_by_rev.get(rev_id, {})


_RAW_COLUMN_FIELDS = {"name", "type"}


def _is_raw_columns_request(node_fields: dict) -> bool:
    """
    Whether ``current`` only needs each column's name and type (and optionally the
    primary key), which ``_attach_graphql_columns`` serves without ORM Columns.
    """
    current_fields = node_fields.get("current") or {}
    if "revisions" in node_fields:
        return False  # shares revision objects with ``current``; keep the ORM path
    if "columns" not in current_fields and "primary_key" not in current_fields:
        return False
    if "cube_metrics" in current_fields or "cube_dimensions" in current_fields:
        return False
    column_fields = current_fields.get("columns") or {}
    return set(column_fields) <= _RAW_COLUMN_FIELDS


async def _attach_graphql_columns(session, nodes):
    """
    Fetch each current revision's columns as plain rows (name, type, attribute
    names) and attach them for the ``columns`` and ``primaryKey`` resolvers.
    """
    revisions = [node.current for node in nodes if node.current is not None]
    result = await session.execute(
        sa_select(
            Column.node_revision_id,
            Column.id,
            Column.name,
            Column.type,
            AttributeType.name,
        )
        .select_from(Column)
        .outerjoin(ColumnAttribute, ColumnAttribute.column_id == Column.id)
        .outerjoin(
            AttributeType,
            AttributeType.id == ColumnAttribute.attribute_type_id,
        )
        .where(Column.node_revision_id.in_([rev.id for rev in revisions]))
        .order_by(Column.node_revision_id, Column.order, Column.id),
    )
    columns_by_rev: dict[int, dict[int, tuple[str, Any, set[str]]]] = {}
    for rev_id, column_id, name, col_type, attribute in result:
        _, _, attributes = columns_by_rev.setdefault(rev_id, {}).setdefault(
            column_id,
            (name, col_type, set()),
        )
        if attribute is not None:
            attributes.add(attribute)
    for revision in revisions:
        revision._graphql_columns = list(  # type: ignore[attr-defined]
            columns_by_rev.get(revision.id, {}).values(),
        )


async def _attach_git_info(info: Info, nodes: list[DBNode]) -> None:
    """
    Pre-resolve gitInfo for all nodes via the DataLoader and attach the built
    Strawberry object to each node as ``_resolved_git_info``. The per-item
    GraphQL field then reads it synchronously, avoiding 1000+ async coroutines.
    """
    from datajunction_server.api.graphql.scalars.git_info import (
        GitRepositoryInfo,
    )
    from datajunction_server.models.node import (
        GitRepositoryInfo as PydanticGitRepositoryInfo,
    )

    loader = info.context["git_info_loader"]  # type: ignore
    unique_namespaces = list({node.namespace for node in nodes})
    if not unique_namespaces:
        return

    raw_results = await loader.load_many(unique_namespaces)
    by_ns: dict[str, GitRepositoryInfo | None] = {}
    for ns, raw in zip(unique_namespaces, raw_results):
        by_ns[ns] = (
            GitRepositoryInfo.from_pydantic(  # type: ignore
                PydanticGitRepositoryInfo(**raw),
            )
            if raw
            else None
        )

    for node in nodes:
        node._resolved_git_info = by_ns.get(node.namespace)  # type: ignore


def _is_cube_scalar_only_request(current_fields: dict) -> bool:
    """Check if the current revision fields only need cube metric/dimensions scalars.

    The fast path serves cube_metrics/cube_dimensions from raw rows attached by
    ``_attach_raw_columns`` (on ``_cube_raw_columns`` etc.), so it's only useful
    when the client hasn't also asked for ``columns`` or ``primary_key`` — those
    need the full ORM ``Column`` objects, which the raw rows don't carry. (The
    raw rows live on a separate attribute and never touch ``current.columns``,
    so a sibling ``revisions { columns }`` selection is unaffected.)

    ``cubeMetrics`` may request any plain ``noderevision`` scalar (name,
    displayName, description, mode, …): those are pre-fetched as raw rows in
    ``_attach_raw_columns``. ``cubeDimensions`` builds ``DimensionAttribute``
    objects from the cube's own raw columns, so it stays name-derivable only.
    """
    cube_metric_fields = current_fields.get("cube_metrics")
    cube_dimension_fields = current_fields.get("cube_dimensions")
    is_cube = cube_metric_fields is not None or cube_dimension_fields is not None
    if not is_cube:
        return False
    if "columns" in current_fields or "primary_key" in current_fields:
        return False
    return is_scalar_only(cube_metric_fields) and is_scalar_only(
        cube_dimension_fields,
    )


async def find_nodes_by(
    info: Info,
    names: list[str] | None = None,
    fragment: str | None = None,
    node_types: list[NodeType] | None = None,
    tags: list[str] | None = None,
    edited_by: str | None = None,
    namespace: str | None = None,
    limit: int | None = 100,
    before: str | None = None,
    after: str | None = None,
    order_by: NodeSortField = NodeSortField.CREATED_AT,
    ascending: bool = False,
    mode: NodeMode | None = None,
    owned_by: str | None = None,
    include_team: bool = False,
    missing_description: bool = False,
    missing_owner: bool = False,
    dimensions: list[str] | None = None,
    tables: list[str] | None = None,
    statuses: list[NodeStatus] | None = None,
    has_materialization: bool = False,
    orphaned_dimension: bool = False,
    search: str | None = None,
    custom_metadata_filters: list[CustomMetadataFilter] | None = None,
    rank_search: bool = True,
) -> list[DBNode]:
    """
    Finds nodes based on the search parameters. This function also tries to optimize
    the database query by only retrieving joined-in fields if they were requested.
    """
    async with resolver_session(info) as session:
        fields = extract_fields(info)
        node_fields = (
            fields["nodes"]
            if "nodes" in fields
            else fields["edges"]["node"]
            if "edges" in fields
            else fields
        )
        if order_by.column.class_ is DBNodeRevision and "current" not in node_fields:
            # The pagination cursor records each node's sort value, which lives
            # on the current revision.
            node_fields = {**node_fields, "current": {}}
        raw_columns = _is_raw_columns_request(node_fields)
        options = load_node_options(node_fields, raw_columns=raw_columns)

        # Decide whether to attach raw cube scalars to current below. The cube
        # resolvers gate the fast path on the per-revision ``_cube_raw_columns``
        # marker that ``_attach_raw_columns`` sets, NOT on request context: a
        # single operation may have multiple aliased findNodes selections sharing
        # one ``info.context``, so a context flag could be flipped by a sibling
        # selection before this result's nested fields resolve.
        current_fields = node_fields.get("current") or {}
        is_cube_scalar_only = _is_cube_scalar_only_request(current_fields)

        # When include_team is set with an ownedBy filter, expand to the user's
        # groups so nodes owned directly by the user OR by any of their groups
        # are returned. No-op when ownedBy is not set.
        owned_by_list: list[str] | None = None
        if owned_by:
            owned_by_list = [owned_by]
            if include_team:
                groups = await get_group_membership_service().get_user_groups(
                    session,
                    owned_by,
                )
                owned_by_list = list({owned_by, *groups})

        result = await DBNode.find_by(
            session,
            names,
            fragment,
            node_types,
            tags,
            edited_by,
            namespace,
            limit,
            before,
            after,
            order_by=order_by.column,
            ascending=ascending,
            options=options,
            mode=mode,
            owned_by=owned_by_list,
            missing_description=missing_description,
            missing_owner=missing_owner,
            statuses=statuses,
            has_materialization=has_materialization,
            orphaned_dimension=orphaned_dimension,
            dimensions=dimensions,
            tables=tables,
            search=search,
            custom_metadata_filters=custom_metadata_filters,
            rank_search=rank_search,
        )

        # For the scalar-only cube path, fetch column data as raw tuples instead
        # of ORM objects.  This avoids hydrating ~20k Column instances.
        if is_cube_scalar_only and result:
            await _attach_raw_columns(session, result)

        if raw_columns and result:
            await _attach_graphql_columns(session, result)

        # Pre-resolve gitInfo at the parent level when requested. Per-item async
        # resolvers cost ~0.7ms each in asyncio scheduling overhead — at N=1000
        # that's 700ms of pure CPU time blocking the event loop. Resolving here
        # lets the per-item GraphQL field be a sync attribute read.
        if result and "git_info" in node_fields:
            await _attach_git_info(info, result)

        return result


async def count_nodes_by(
    info: Info,
    names: list[str] | None = None,
    fragment: str | None = None,
    node_types: list[NodeType] | None = None,
    tags: list[str] | None = None,
    edited_by: str | None = None,
    namespace: str | None = None,
    mode: NodeMode | None = None,
    owned_by: str | None = None,
    include_team: bool = False,
    missing_description: bool = False,
    missing_owner: bool = False,
    dimensions: list[str] | None = None,
    tables: list[str] | None = None,
    statuses: list[NodeStatus] | None = None,
    has_materialization: bool = False,
    orphaned_dimension: bool = False,
    search: str | None = None,
    custom_metadata_filters: list[CustomMetadataFilter] | None = None,
) -> int:
    """
    Count nodes that match the same filters as ``find_nodes_by``. Used to
    populate ``totalCount`` on paginated connections.
    """
    async with resolver_session(info) as session:
        owned_by_list: list[str] | None = None
        if owned_by:
            owned_by_list = [owned_by]
            if include_team:
                groups = await get_group_membership_service().get_user_groups(
                    session,
                    owned_by,
                )
                owned_by_list = list({owned_by, *groups})

        return await DBNode.count_by(
            session,
            names=names,
            fragment=fragment,
            node_types=node_types,
            tags=tags,
            edited_by=edited_by,
            namespace=namespace,
            mode=mode,
            owned_by=owned_by_list,
            missing_description=missing_description,
            missing_owner=missing_owner,
            dimensions=dimensions,
            tables=tables,
            statuses=statuses,
            has_materialization=has_materialization,
            orphaned_dimension=orphaned_dimension,
            search=search,
            custom_metadata_filters=custom_metadata_filters,
        )


async def count_nodes_grouped(
    info: Info,
    group_by: Any,
    namespace: str | None = None,
) -> dict:
    """
    Count nodes grouped by a column in a single query. Backs the generic
    nodeCounts facet field (e.g. per-type filter counts).
    """
    async with resolver_session(info) as session:
        return await DBNode.count_grouped(session, group_by, namespace=namespace)


async def get_node_by_name(
    session: AsyncSession,
    fields: dict[str, Any] | None,
    name: str,
) -> DBNode | NodeName | None:
    """
    Retrieves a node by name. This function also tries to optimize the database
    query by only retrieving joined-in fields if they were requested.
    """
    if not fields:
        return None  # pragma: no cover
    if "name" in fields and len(fields) == 1:
        return NodeName(name=name)  # type: ignore

    options = load_node_options(
        fields["nodes"]
        if "nodes" in fields
        else fields["edges"]["node"]
        if "edges" in fields
        else fields,
    )
    return await DBNode.get_by_name(
        session,
        name=name,
        options=options,
    )


def load_node_options(fields, raw_columns: bool = False):
    """
    Based on the GraphQL query input fields, builds a list of node load options.
    Uses noload() to prevent lazy loading for unrequested fields.
    """
    options = []

    if "revisions" in fields:
        node_revision_options = load_node_revision_options(
            fields["revisions"],
            is_current=False,
        )
        options.append(joinedload(DBNode.revisions).options(*node_revision_options))
    else:
        options.append(noload(DBNode.revisions))

    if "current" in fields:
        node_revision_options = load_node_revision_options(
            fields["current"] or {},
            raw_columns=raw_columns,
        )
        options.append(joinedload(DBNode.current).options(*node_revision_options))
    else:
        options.append(noload(DBNode.current))

    if "created_by" in fields:
        options.append(
            joinedload(DBNode.created_by).options(
                *user_load_options(fields["created_by"]),
            ),
        )
    else:
        options.append(noload(DBNode.created_by))

    if "owners" in fields:
        options.append(
            selectinload(DBNode.owners).options(
                *user_load_options(fields["owners"]),
            ),
        )
    else:
        options.append(noload(DBNode.owners))

    if "edited_by" in fields:
        options.append(selectinload(DBNode.history))
    else:
        options.append(noload(DBNode.history))

    if "tags" in fields:
        options.append(
            selectinload(DBNode.tags).options(*tag_load_options(fields["tags"])),
        )
    else:
        options.append(noload(DBNode.tags))

    options.append(noload(DBNode.namespace_obj))

    # Always noload children - not exposed in GraphQL
    options.append(noload(DBNode.children))

    return options


def build_cube_metrics_node_revision_options(requested_fields):
    """
    Build loading options for NodeRevision objects returned by cube_metrics.
    cube_metrics returns List[NodeRevision], so Strawberry will serialize them
    based on the requested subfields.
    """
    options = [
        defer(DBNodeRevision.query_ast),
        # Always noload these - not needed for cube_metrics NodeRevision
        noload(DBNodeRevision.node),
        noload(DBNodeRevision.created_by),
        noload(DBNodeRevision.missing_parents),
        noload(DBNodeRevision.cube_elements),
        noload(DBNodeRevision.required_dimensions),
        noload(DBNodeRevision.parents),
        noload(DBNodeRevision.dimension_links),
        noload(DBNodeRevision.availability),
        noload(DBNodeRevision.materializations),
    ]

    # Only load relationships if they're requested
    if requested_fields and "columns" in requested_fields:
        options.append(
            selectinload(DBNodeRevision.columns).options(
                joinedload(Column.attributes).joinedload(
                    ColumnAttribute.attribute_type,
                ),
                joinedload(Column.dimension),
                joinedload(Column.partition),
            ),
        )
    else:
        options.append(noload(DBNodeRevision.columns))

    if requested_fields and "catalog" in requested_fields:
        options.append(joinedload(DBNodeRevision.catalog))
    else:
        options.append(noload(DBNodeRevision.catalog))

    if requested_fields and "metric_metadata" in requested_fields:
        options.append(selectinload(DBNodeRevision.metric_metadata))
    else:
        options.append(noload(DBNodeRevision.metric_metadata))

    return options


def build_cube_dimensions_node_revision_options():
    """
    Build loading options for NodeRevision objects used by cube_dimensions.
    cube_dimensions returns List[DimensionAttribute] which is constructed manually,
    so we only need minimal NodeRevision fields (name, type).
    """
    return [
        # Only load what cube_dimensions needs: name, type
        load_only(DBNodeRevision.id, DBNodeRevision.name, DBNodeRevision.type),
        defer(DBNodeRevision.query_ast),
        # Noload all relationships - cube_dimensions builds DimensionAttribute manually
        noload(DBNodeRevision.node),
        noload(DBNodeRevision.created_by),
        noload(DBNodeRevision.missing_parents),
        noload(DBNodeRevision.cube_elements),
        noload(DBNodeRevision.required_dimensions),
        noload(DBNodeRevision.parents),
        noload(DBNodeRevision.dimension_links),
        noload(DBNodeRevision.availability),
        noload(DBNodeRevision.materializations),
        noload(DBNodeRevision.columns),
        noload(DBNodeRevision.catalog),
        noload(DBNodeRevision.metric_metadata),
    ]


def load_node_revision_options(
    node_revision_fields,
    is_current: bool = True,
    raw_columns: bool = False,
):
    """
    Based on the GraphQL query input fields, builds a list of node revision
    load options. Uses noload() to prevent lazy loading for unrequested fields.

    ``is_current`` gates the cube scalar-only fast path: the raw column/scalar
    attachment (``_attach_raw_columns``) only populates ``node.current``, so for
    the ``revisions`` subtree we must keep loading ``cube_elements`` as ORM
    objects, otherwise cubeMetrics/cubeDimensions resolve empty.

    ``raw_columns`` skips loading ``columns`` as ORM objects; the caller must then
    run ``_attach_graphql_columns``.
    """
    # Defer heavy columns not needed for most GraphQL queries
    options = [
        defer(DBNodeRevision.query_ast),
        defer(DBNodeRevision.lineage),
    ]
    # query is also used by metric_metadata, extracted_measures and is_measure
    needs_query = (
        "query" in node_revision_fields
        or "metric_metadata" in node_revision_fields
        or "extracted_measures" in node_revision_fields
        or "is_measure" in node_revision_fields
    )
    if not needs_query:
        options.append(defer(DBNodeRevision.query))

    is_cube_request = (
        "cube_metrics" in node_revision_fields
        or "cube_dimensions" in node_revision_fields
    )

    # Get the subfields requested for cube_metrics/cube_dimensions
    cube_metric_fields = (
        node_revision_fields.get("cube_metrics") if node_revision_fields else None
    )
    cube_dimension_fields = (
        node_revision_fields.get("cube_dimensions") if node_revision_fields else None
    )

    # When cubeMetrics/cubeDimensions only need plain scalar fields, we can skip
    # loading both cube_elements AND columns as ORM objects — the resolver will
    # use raw column/revision data fetched post-query instead. Must match the
    # fast-path predicate (_is_cube_scalar_only_request) so we don't noload
    # cube_elements while also letting `_attach_raw_columns` be skipped.
    all_scalar_only = (
        is_current
        and is_cube_request
        and is_scalar_only(cube_metric_fields)
        and is_scalar_only(cube_dimension_fields)
        and "columns" not in node_revision_fields
        and "primary_key" not in node_revision_fields
    )

    # Handle columns
    if raw_columns:
        # Served from the rows ``_attach_graphql_columns`` fetches after the query.
        options.append(noload(DBNodeRevision.columns))
    elif "columns" in node_revision_fields or "primary_key" in node_revision_fields:
        columns_sub = node_revision_fields.get("columns")
        requested_col_sub: dict = columns_sub if isinstance(columns_sub, dict) else {}
        needs_attributes = (
            "attributes" in requested_col_sub or "primary_key" in node_revision_fields
        )
        col_opts: list = []
        if needs_attributes:
            col_opts.append(
                selectinload(Column.attributes).selectinload(
                    ColumnAttribute.attribute_type,
                ),
            )
        options.append(selectinload(DBNodeRevision.columns).options(*col_opts))
    elif is_cube_request and not all_scalar_only:
        # Minimal ORM columns for cube element resolution
        options.append(
            selectinload(DBNodeRevision.columns).options(
                load_only(
                    Column.id,
                    Column.name,
                    Column.type,
                    Column.order,
                    Column.dimension_column,
                ),
                noload(Column.attributes),
                noload(Column.dimension),
                noload(Column.partition),
            ),
        )
    else:
        # Scalar-only cube path: columns injected as raw tuples post-query
        # via _attach_raw_columns. No cube request: not needed.
        options.append(noload(DBNodeRevision.columns))

    # Handle catalog - has lazy="joined" by default which we want to prevent
    if "catalog" in node_revision_fields:
        options.append(joinedload(DBNodeRevision.catalog))
    else:
        options.append(noload(DBNodeRevision.catalog))

    # Handle parents (is_measure inspects parents to exclude derived metrics)
    if "parents" in node_revision_fields or "is_measure" in node_revision_fields:
        options.append(selectinload(DBNodeRevision.parents))
    else:
        options.append(noload(DBNodeRevision.parents))

    # Handle materializations
    if "materializations" in node_revision_fields:
        options.append(selectinload(DBNodeRevision.materializations))
    else:
        options.append(noload(DBNodeRevision.materializations))

    # Handle metric_metadata
    if "metric_metadata" in node_revision_fields:
        options.append(selectinload(DBNodeRevision.metric_metadata))
    else:
        options.append(noload(DBNodeRevision.metric_metadata))

    # Handle availability
    if "availability" in node_revision_fields:
        options.append(selectinload(DBNodeRevision.availability))
    else:
        options.append(noload(DBNodeRevision.availability))

    # Handle dimension_links
    if "dimension_links" in node_revision_fields:
        options.append(
            selectinload(DBNodeRevision.dimension_links).options(
                joinedload(DimensionLink.dimension).options(
                    selectinload(DBNode.current),
                ),
            ),
        )
    else:
        options.append(noload(DBNodeRevision.dimension_links))

    # Handle required_dimensions
    if (
        "required_dimensions" in node_revision_fields
        or "required_dimension_refs" in node_revision_fields
    ):
        options.append(
            selectinload(DBNodeRevision.required_dimensions),
        )
    else:
        options.append(noload(DBNodeRevision.required_dimensions))

    # Handle cube_elements (only needed when cubeMetrics/cubeDimensions request
    # fields beyond just "name")
    if is_cube_request:
        if all_scalar_only:
            # Scalar-only: metric names fetched via raw query in
            # _attach_raw_columns; no need to load cube_elements ORM objects.
            options.append(noload(DBNodeRevision.cube_elements))
        else:
            # Build cube element Column options
            cube_col_options = [
                load_only(
                    Column.id,
                    Column.name,
                    Column.type,
                    Column.order,
                    Column.dimension_column,
                    Column.node_revision_id,
                ),
                noload(Column.dimension),
                noload(Column.partition),
                noload(Column.measure),
            ]

            if cube_metric_fields:
                # Metrics requested (scalar-only or with relationships): load the
                # metric NodeRevision's scalar columns without the dimensions-only
                # ``load_only(id, name, type)`` restriction, which would otherwise
                # drop fields like ``description`` on a scalar-only revisions query.
                nested_options = build_cube_metrics_node_revision_options(
                    cube_metric_fields,
                )
            else:
                nested_options = build_cube_dimensions_node_revision_options()
            cube_col_options.append(
                selectinload(Column.node_revision).options(*nested_options),
            )

            options.append(
                selectinload(DBNodeRevision.cube_elements).options(
                    *cube_col_options,
                ),
            )
    else:
        options.append(noload(DBNodeRevision.cube_elements))

    # Noload relationships not exposed in GraphQL
    options.append(noload(DBNodeRevision.created_by))
    options.append(noload(DBNodeRevision.node))
    options.append(noload(DBNodeRevision.missing_parents))
    options.append(noload(DBNodeRevision.frozen_measures))
    return options


async def resolve_metrics_and_dimensions(
    session: AsyncSession,
    cube_def: CubeDefinition,
) -> tuple[list[str], list[str]]:
    """
    Resolves the metrics and dimensions for a given cube definition.
    If a cube is specified, it retrieves the metrics and dimensions from the cube node.
    If no cube is specified, it uses the metrics and dimensions provided in the cube definition.
    """
    metrics = cube_def.metrics or []
    dimensions = cube_def.dimensions or []

    if cube_def.cube:
        cube_node = await DBNode.get_cube_by_name(session, cube_def.cube)
        if not cube_node:
            raise DJNodeNotFound(f"Cube '{cube_def.cube}' not found.")
        metrics = dedupe_append(cube_node.current.cube_node_metrics, metrics)
        dimensions = dedupe_append(cube_node.current.cube_node_dimensions, dimensions)

    metrics = list(OrderedDict.fromkeys(metrics))
    return metrics, dimensions


async def get_metrics(
    session: AsyncSession,
    metrics: list[str],
):
    return await DBNode.get_by_names(
        session,
        metrics,
        options=[
            joinedload(DBNode.current).options(
                selectinload(DBNodeRevision.columns),
                joinedload(DBNodeRevision.catalog),
                selectinload(DBNodeRevision.parents),
            ),
        ],
        include_inactive=False,
    )
