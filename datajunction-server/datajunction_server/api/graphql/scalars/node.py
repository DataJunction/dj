"""Node-related scalars."""

from __future__ import annotations

import datetime
import json
from enum import Enum
from typing import Any

import strawberry
from sqlalchemy.orm.attributes import InstrumentedAttribute, set_committed_value
from strawberry.scalars import JSON
from strawberry.types import Info

from datajunction_server.api.graphql.scalars import BigInt
from datajunction_server.api.graphql.scalars.availabilitystate import (
    AvailabilityState,
    PartitionAvailability,
)
from datajunction_server.api.graphql.scalars.catalog_engine import Catalog
from datajunction_server.api.graphql.scalars.column import (
    Column,
    NodeName,
    NodeNameVersion,
    Partition,
)
from datajunction_server.api.graphql.scalars.git_info import GitRepositoryInfo
from datajunction_server.api.graphql.scalars.materialization import (
    Backfill,
    MaterializationConfig,
    PartitionBackfill,
)
from datajunction_server.api.graphql.scalars.metricmetadata import (
    DecomposedMetric,
    DimensionReaggregateRule,
    MetricMetadata,
    ReaggregateSpec,
)
from datajunction_server.api.graphql.scalars.user import User
from datajunction_server.api.graphql.utils import extract_fields
from datajunction_server.construction.build_v3.dimension_refs import (
    split_dimension_ref,
)
from datajunction_server.database.dimensionlink import (
    JoinCardinality as JoinCardinality_,
)
from datajunction_server.database.dimensionlink import JoinType as JoinType_
from datajunction_server.database.node import Node as DBNode
from datajunction_server.database.node import NodeRevision as DBNodeRevision
from datajunction_server.models.attribute import ColumnAttributes
from datajunction_server.models.engine import Dialect
from datajunction_server.models.node import NodeMode as NodeMode_
from datajunction_server.models.node import NodeStatus as NodeStatus_
from datajunction_server.models.node import NodeType as NodeType_
from datajunction_server.models.reaggregate import parse_reaggregate_spec
from datajunction_server.naming import SEPARATOR
from datajunction_server.sql.decompose import incompatible_functions
from datajunction_server.sql.parsing.backends.antlr4 import parse

NodeType = strawberry.enum(NodeType_)
NodeStatus = strawberry.enum(NodeStatus_)
NodeMode = strawberry.enum(NodeMode_)
JoinType = strawberry.enum(JoinType_)
JoinCardinality = strawberry.enum(JoinCardinality_)


@strawberry.enum
class NodeGroupBy(Enum):
    """Field to group node counts by (for filter facets / summaries)."""

    TYPE = "type"


@strawberry.type
class NodeCount:
    """Number of nodes for one value of a grouped field (e.g. a node type)."""

    value: str
    count: int


_CUBE_SCALAR_ONLY_FIELDS: frozenset = frozenset(
    {
        "name",
        "id",
        "display_name",
        "description",
        "mode",
        "version",
        "status",
        "updated_at",
        "custom_metadata",
        "type",
        "role",  # Derivable from each raw column's `dimension_column`
    },
)


def is_scalar_only(fields: dict[str, Any] | None) -> bool:
    """
    Check if requested cube-metric fields are all plain noderevision scalars.
    Such selections need no relationship loads, so they can be served from the
    scalar fast path instead of hydrating full metric NodeRevision objects.

    ``fields`` is the requested sub-selection map. ``None`` means the cube field
    was not requested at all, which is trivially scalar-only (nothing forces the
    full ORM path), so it returns ``True``.
    """
    return fields is None or set(fields.keys()).issubset(_CUBE_SCALAR_ONLY_FIELDS)


def _raw_columns_ordering(raw_columns: list) -> dict:
    """Column ordering for the cube fast path, mirroring ``NodeRevision.ordering``.

    The fast path doesn't load the ORM ``columns`` relationship, so we derive the
    same ``{dotted_name: order}`` mapping from the pre-fetched raw columns that
    ``_attach_raw_columns`` attaches on ``_cube_raw_columns``.
    """
    return {
        col.cube_element_name.replace("_DOT_", "."): (
            col.order if col.order is not None else idx
        )
        for idx, col in enumerate(raw_columns)
    }


class _ScalarOnlyRevision:
    """
    Minimal stand-in returned by the cube_metrics fast path when only plain
    ``noderevision`` scalar fields are requested.  A plain object is ~100x
    cheaper to construct than a full ``DBNodeRevision`` ORM instance and avoids
    loading each metric's columns and their attributes.

    Carries the scalar fields pre-fetched as raw rows by ``_attach_raw_columns``;
    any field not in that fetch defaults to ``None``.
    """

    __slots__ = (
        "custom_metadata",
        "description",
        "display_name",
        "id",
        "mode",
        "name",
        "status",
        "type",
        "updated_at",
        "version",
    )

    def __init__(
        self,
        name: str,
        id=None,
        display_name=None,
        description=None,
        mode=None,
        version=None,
        status=None,
        updated_at=None,
        custom_metadata=None,
        type=None,
    ):
        self.name = name
        self.id = id
        self.display_name = display_name
        self.description = description
        self.mode = mode
        self.version = version
        self.status = status
        self.updated_at = updated_at
        self.custom_metadata = custom_metadata
        self.type = type


@strawberry.enum
class NodeSortField(Enum):
    """
    Available node sort fields
    """

    NAME = ("name", DBNode.name)
    DISPLAY_NAME = ("display_name", DBNodeRevision.display_name)
    TYPE = ("type", DBNode.type)
    STATUS = ("status", DBNodeRevision.status)
    MODE = ("mode", DBNodeRevision.mode)
    CREATED_AT = ("created_at", DBNode.created_at)
    UPDATED_AT = ("updated_at", DBNodeRevision.updated_at)

    # The database column that this sort field maps to
    column: InstrumentedAttribute

    def __new__(cls, value, column):
        obj = object.__new__(cls)
        obj._value_ = value  # GraphQL will serialize this
        obj.column = column
        return obj


@strawberry.type
class CubeElement:
    """
    An element in a cube, either a metric or dimension
    """

    name: str
    display_name: str
    type: str
    partition: Partition | None


@strawberry.type
class DimensionLink:
    """
    A dimension link between a dimension and a node
    """

    dimension: NodeName
    join_type: JoinType  # type: ignore
    join_sql: str
    join_cardinality: JoinCardinality | None  # type: ignore
    role: str | None
    foreign_keys: JSON
    default_value: JSON | None


@strawberry.type
class DimensionAttribute:
    """
    A dimensional column attribute
    """

    name: str
    attribute: str | None
    role: str | None = None
    properties: list[str]
    type: str

    _dimension_node: Node | None = None

    @strawberry.field(description="The dimension node this attribute belongs to")
    async def dimension_node(self, info: Info) -> Node | None:
        """
        Lazy load the dimension node when queried.
        """
        if self._dimension_node:
            return self._dimension_node

        # Extract dimension node name from the full attribute name
        # e.g., "default.us_state.state_name" -> "default.us_state"
        dimension_node_name = self.name.rsplit(".", 1)[0]

        # Use the DataLoader from context to batch this lookup with other concurrent lookups
        node_loader = info.context["node_fields_loader"]
        fields = json.dumps(extract_fields(info), sort_keys=True)
        return await node_loader.load((dimension_node_name, fields))  # type: ignore


def _required_dimension_name(ref: str) -> str:
    """The column name in a required dimension reference."""
    base, _ = split_dimension_ref(ref)
    return base.rsplit(SEPARATOR, 1)[-1]


def _effective_filters(entries: list) -> list[EffectiveFilterRequirement]:
    """Convert loaded entries to the GraphQL type."""
    return [
        EffectiveFilterRequirement(  # type: ignore
            dimension=list(entry.dimension),
            default=entry.default,
            declared_by=list(entry.declared_by),
        )
        for entry in entries
    ]


@strawberry.type
class FilterRequirement:
    """
    A dimension attribute a metric requires or recommends filtering.
    """

    dimension: list[str]
    default: str | None = None


@strawberry.type
class EffectiveFilterRequirement:
    """
    A filter a metric requires or recommends, with the metrics declaring it.
    """

    dimension: list[str]
    default: str | None = None
    declared_by: list[str]


@strawberry.type
class NodeRevision:
    """
    The base fields of a node revision, which does not include joined in entities.
    """

    id: BigInt
    type: NodeType  # type: ignore
    name: str
    display_name: str | None
    version: str
    status: NodeStatus  # type: ignore
    mode: NodeMode | None  # type: ignore
    description: str = ""
    updated_at: datetime.datetime
    custom_metadata: JSON | None = None

    @strawberry.field
    def catalog(self, root: DBNodeRevision) -> Catalog | None:
        """
        Catalog for the node, if it has one
        """
        if root.catalog is None:
            return None
        return Catalog.from_pydantic(root.catalog)  # type: ignore

    query: str | None = None

    @strawberry.field
    def columns(
        self,
        root: DBNodeRevision,
        attributes: list[str] | None = None,
    ) -> list[Column]:
        """
        The columns of the node
        """
        raw_columns = getattr(root, "_graphql_columns", None)
        if raw_columns is not None:
            # Only name and type were requested; see ``_attach_graphql_columns``.
            return [
                Column(  # type: ignore
                    name=name,
                    display_name=None,
                    description=None,
                    type=col_type,
                    attributes=[],
                    dimension=None,
                    partition=None,
                )
                for name, col_type, attribute_names in raw_columns
                if (
                    any(attr in attribute_names for attr in attributes)
                    if attributes
                    else True
                )
            ]
        # Pre-seed Partition.column back-ref so temporal_expression()'s
        # self.column.type access doesn't trip DetachedInstanceError during
        # post-resolver serialization. The joined-eager load on
        # Column.partition doesn't reliably fill the reverse side.
        for col in root.columns:
            if col.partition is not None:
                set_committed_value(col.partition, "column", col)
        return [
            Column(  # type: ignore
                name=col.name,
                display_name=col.display_name,
                description=col.description,
                type=col.type,
                attributes=col.attributes,
                dimension=(
                    NodeName(name=col.dimension.name)  # type: ignore
                    if col.dimension
                    else None
                ),
                partition=Partition(
                    type_=col.partition.type_,  # type: ignore
                    format=col.partition.format,
                    granularity=col.partition.granularity,
                    expression=col.partition.temporal_expression(),
                )
                if col.partition
                else None,
            )
            for col in root.columns
            if (
                any(col.has_attribute(attr) for attr in attributes)
                if attributes
                else True
            )
        ]

    # Dimensions and data graph-related outputs
    @strawberry.field
    def dimension_links(self) -> list[DimensionLink]:
        """
        Returns the dimension links for this node revision.
        """
        # Pre-seed each link's node rev to short-circuit the lazy load.
        for link in self.dimension_links:
            set_committed_value(link, "node_revision", self)
        return [
            link
            for link in self.dimension_links
            if link.dimension is not None  # handles hard-deleted dimension nodes
            and link.dimension.deactivated_at
            is None  # handles deactivated dimension nodes
        ]

    parents: list[NodeNameVersion]

    # Materialization-related outputs
    @strawberry.field
    def availability(self, root: DBNodeRevision) -> AvailabilityState | None:
        """
        The availability state of materialized data for this node
        """
        if not root.availability:
            return None
        return AvailabilityState(  # type: ignore
            catalog=root.availability.catalog,
            schema_=root.availability.schema_,
            table=root.availability.table,
            valid_through_ts=root.availability.valid_through_ts,
            url=root.availability.url,
            categorical_partitions=root.availability.categorical_partitions,
            temporal_partitions=root.availability.temporal_partitions,
            min_temporal_partition=root.availability.min_temporal_partition,
            max_temporal_partition=root.availability.max_temporal_partition,
            partitions=[
                PartitionAvailability(  # type: ignore
                    min_temporal_partition=p.min_temporal_partition,
                    max_temporal_partition=p.max_temporal_partition,
                    value=p.value,
                    valid_through_ts=p.valid_through_ts,
                )
                for p in (root.availability.partitions or [])
            ]
            if root.availability.partitions
            else None,
        )

    @strawberry.field
    def materializations(
        self,
        root: DBNodeRevision,
    ) -> list[MaterializationConfig] | None:
        """
        The materialization configurations for this node
        """
        if not root.materializations:
            return []
        return [
            MaterializationConfig(  # type: ignore
                name=m.name,
                config=m.config,
                schedule=m.schedule,
                job=m.job,
                strategy=str(m.strategy.value) if m.strategy else None,
                backfills=[
                    Backfill(  # type: ignore
                        spec=[
                            PartitionBackfill(  # type: ignore
                                column_name=p["column_name"],
                                values=p.get("values"),
                                range=p.get("range"),
                            )
                            for p in (b.spec or [])
                        ]
                        if b.spec
                        else None,
                        urls=b.urls,
                    )
                    for b in (m.backfills or [])
                ],
            )
            for m in root.materializations
        ]

    # Only source nodes will have these fields
    schema_: str | None
    table: str | None

    # Only metrics will have these fields.
    @strawberry.field(
        deprecation_reason="Use requiredDimensionRefs, which keeps the node and role.",
    )
    def required_dimensions(self, root: DBNodeRevision) -> list[Column] | None:
        """
        The metric's required dimensions. Only each column's name is filled in.
        """
        if root.type != NodeType_.METRIC:
            return None
        return [
            Column(  # type: ignore
                name=_required_dimension_name(ref),
                display_name=None,
                description=None,
                type="unknown",
                dimension=None,
                partition=None,
            )
            for ref in root.required_dimensions_refs
        ]

    @strawberry.field
    def required_dimension_refs(self, root: DBNodeRevision) -> list[str] | None:
        """
        The metric's required dimension references, including a role if specified.
        """
        if root.type != NodeType_.METRIC:
            return None
        return root.required_dimensions_refs

    @strawberry.field
    def required_filters(self, root: DBNodeRevision) -> list[FilterRequirement] | None:
        """
        Attributes a query for this metric must filter.
        """
        if root.type != NodeType.METRIC or root.required_filters is None:
            return None
        return [
            FilterRequirement(  # type: ignore
                dimension=list(entry["dimension"]),
                default=entry.get("default"),
            )
            for entry in root.required_filters
        ]

    @strawberry.field
    def recommended_filters(
        self,
        root: DBNodeRevision,
    ) -> list[FilterRequirement] | None:
        """
        Attributes a query for this metric should filter.
        """
        if root.type != NodeType.METRIC or root.recommended_filters is None:
            return None
        return [
            FilterRequirement(  # type: ignore
                dimension=list(entry["dimension"]),
                default=entry.get("default"),
            )
            for entry in root.recommended_filters
        ]

    @strawberry.field
    async def effective_required_filters(
        self,
        root: DBNodeRevision,
        info: Info,
    ) -> list[EffectiveFilterRequirement] | None:
        """
        Required filters of this metric and of the metrics it is built from.
        """
        if root.type != NodeType.METRIC:
            return None
        required, _ = await info.context["effective_filters_loader"].load(root.id)
        return _effective_filters(required)

    @strawberry.field
    async def effective_recommended_filters(
        self,
        root: DBNodeRevision,
        info: Info,
    ) -> list[EffectiveFilterRequirement] | None:
        """
        Recommended filters of this metric and of the metrics it is built from.
        """
        if root.type != NodeType.METRIC:
            return None
        _, recommended = await info.context["effective_filters_loader"].load(root.id)
        return _effective_filters(recommended)

    @strawberry.field
    def fixed_grain(self, root: DBNodeRevision) -> list[str] | None:
        """
        The grain this metric's aggregate is computed at.
        """
        if root.type != NodeType.METRIC:
            return None
        return root.fixed_grain

    @strawberry.field
    def reaggregate(self, root: DBNodeRevision) -> ReaggregateSpec | None:
        """
        Metric reaggregation declaration.
        """
        if root.type != NodeType.METRIC:
            return None
        spec = parse_reaggregate_spec(root.reaggregate)
        if not spec:
            return None
        return ReaggregateSpec(
            fn=spec.fn,
            params=spec.params,
            rules=[
                DimensionReaggregateRule(
                    dimension=rule.dimension,
                    fn=rule.fn,  # type: ignore
                )
                for rule in spec.rules
            ],
        )

    @strawberry.field
    def primary_key(self, root: DBNodeRevision) -> list[str]:
        """
        The primary key of the node
        """
        raw_columns = getattr(root, "_graphql_columns", None)
        if raw_columns is not None:
            return [
                name
                for name, _, attribute_names in raw_columns
                if ColumnAttributes.PRIMARY_KEY.value in attribute_names
            ]
        return [col.name for col in root.primary_key()]

    @strawberry.field
    def metric_metadata(
        self,
        root: DBNodeRevision,
        info: Info,
    ) -> MetricMetadata | None:
        """
        Metric metadata
        """
        if root.type != NodeType.METRIC:
            return None

        # Parsing the metric SQL + walking its AST for `expression` and
        # `incompatible_druid_functions` is ANTLR-heavy. Skip it entirely
        # when the client didn't request either sub-field.
        requested = extract_fields(info)
        needs_ast = (
            "expression" in requested or "incompatible_druid_functions" in requested
        )
        expression: str | None = None
        incompatible: set[str] = set()
        if needs_ast:
            query_ast = parse(root.query)
            expression = str(query_ast.select.projection[0])
            incompatible = set(
                incompatible_functions(query_ast, Dialect.DRUID, root.reaggregate),
            )
        return MetricMetadata(  # type: ignore
            direction=root.metric_metadata.direction if root.metric_metadata else None,
            unit=root.metric_metadata.unit.value
            if root.metric_metadata and root.metric_metadata.unit
            else None,
            significant_digits=root.metric_metadata.significant_digits
            if root.metric_metadata
            else None,
            min_decimal_exponent=root.metric_metadata.min_decimal_exponent
            if root.metric_metadata
            else None,
            max_decimal_exponent=root.metric_metadata.max_decimal_exponent
            if root.metric_metadata
            else None,
            expression=expression or "",
            incompatible_druid_functions=incompatible,
        )

    @strawberry.field
    def is_derived_metric(self, root: DBNodeRevision) -> bool:
        """
        Returns True if this metric references other metrics (making it a derived metric).
        A derived metric is a metric whose parent(s) include other metric nodes.
        """
        if root.type != NodeType_.METRIC:
            return False
        return root.is_derived_metric

    @strawberry.field
    def is_measure(self, root: DBNodeRevision) -> bool:
        """
        Returns True if this metric is a "measure": a single top-level aggregation
        call (e.g. SUM(x), COUNT(x), AVG(x)) with no cross-measure arithmetic that
        does not reference other metrics. Only measures map 1:1 to a column in an
        externally-built pre-aggregation table.
        """
        if root.type != NodeType_.METRIC:
            return False
        return root.is_measure

    @strawberry.field
    async def extracted_measures(
        self,
        root: DBNodeRevision,
        info: Info,
    ) -> DecomposedMetric | None:
        """
        A list of metric components for a metric node.

        Uses the request-scoped extracted_measures_loader so that a GraphQL
        query returning N metrics batches all extractions into a single
        session + shared nodes_cache/parent_map (instead of opening N
        independent sessions via resolver_session).
        """
        if root.type != NodeType.METRIC:
            return None

        # Fast path: derive_frozen_measures (internal/nodes.py:291, background
        # task on node create/update) persists `str(derived_sql)` to the
        # NodeRevision.derived_expression column. When the fragment only reads
        # `derivedQuery`, we return the cached scalar and skip extract(). The
        # GQL `derivedExpression` field is an alias for `combiner`, not for
        # the column of the same name — so we have to fall through to the
        # full path whenever it's requested.
        requested = extract_fields(info)
        needs_full_extract = (
            "components" in requested
            or "combiner" in requested
            or "derived_expression" in requested
        )

        if not needs_full_extract and root.derived_expression:
            return DecomposedMetric(  # type: ignore
                components=[],
                combiner="",
                derived_query=root.derived_expression,
            )

        # Full path: DataLoader batch + extract().
        loader = info.context["extracted_measures_loader"]
        result = await loader.load(root.id)
        if result is None:
            return None
        components, derived_ast = result
        # The derived_expression is the combiner (how to combine merged components)
        combiner_expr = str(derived_ast.select.projection[0])
        return DecomposedMetric(  # type: ignore
            components=components,
            combiner=combiner_expr,
            derived_query=str(derived_ast),
        )

    # Only cubes will have these fields
    @strawberry.field
    def cube_metrics(self, root: DBNodeRevision, info: Info) -> list[NodeRevision]:  # type: ignore[return-value]
        """
        Metrics for a cube node
        """
        if root.type != NodeType.CUBE:
            return []

        # Fast path: raw columns + metric names + scalar fields pre-fetched by
        # _attach_raw_columns onto separate attributes (``_cube_raw_columns`` etc.)
        # so the real ``columns`` ORM relationship stays intact. Avoids hydrating
        # each metric's NodeRevision (and its columns + attributes) just to read
        # plain scalar fields.
        if hasattr(root, "_cube_raw_columns") and is_scalar_only(extract_fields(info)):
            metric_names: set[str] = getattr(root, "_cube_metric_names", set())
            metric_scalars: dict = getattr(root, "_cube_metric_scalars", {})
            # Ordering is derived from the raw columns (the ORM ``columns``
            # relationship is intentionally not loaded on the fast path).
            ordering = _raw_columns_ordering(root._cube_raw_columns)
            stubs: list = [
                _ScalarOnlyRevision(**metric_scalars[col.name])
                if col.name in metric_scalars
                else _ScalarOnlyRevision(name=col.name)
                for col in root._cube_raw_columns
                if col.name in metric_names
            ]
            return sorted(stubs, key=lambda x: ordering[x.name])

        # Full path: node_revision loaded on each cube element
        ordering = root.ordering()
        return sorted(
            [
                node_revision
                for _, node_revision in root.cube_elements_with_nodes()
                if node_revision and node_revision.type == NodeType_.METRIC
            ],
            key=lambda x: ordering[x.name],
        )

    @strawberry.field
    def cube_filters(self, root: DBNodeRevision) -> list[str]:
        """
        Filters for a cube node
        """
        if root.type != NodeType.CUBE:
            return []
        return root.cube_filters or []

    @strawberry.field
    def cube_dimensions(
        self,
        root: DBNodeRevision,
        info: Info,
    ) -> list[DimensionAttribute]:
        """
        Dimensions for a cube node
        """
        if root.type != NodeType.CUBE:
            return []

        # Scalar-only path: raw columns + metric names pre-fetched by
        # _attach_raw_columns onto separate attributes (the real ``columns``
        # relationship is left untouched).
        if hasattr(root, "_cube_raw_columns") and is_scalar_only(extract_fields(info)):
            metric_names: set[str] = getattr(root, "_cube_metric_names", set())
            # Ordering derived from the raw columns (ORM ``columns`` not loaded).
            ordering = _raw_columns_ordering(root._cube_raw_columns)
            return sorted(
                [
                    DimensionAttribute(  # type: ignore
                        name=col.cube_element_name,
                        attribute=None,
                        role=col.dimension_column or "",
                        properties=[],
                        type=str(col.type) if col.type else "",
                        _dimension_node=None,
                    )
                    for col in root._cube_raw_columns
                    if col.name not in metric_names
                ],
                key=lambda x: ordering.get(
                    x.name,
                    ordering.get(x.name.split("[")[0], 0),
                ),
            )

        # Full path: cube_elements contains each referenced DB column once,
        # while root.columns contains one ordered entry per role. Join the two
        # views by bare element name, then expand in root.columns order.
        dimensions_by_name = {}
        for element, node_revision in root.cube_elements_with_nodes():
            if node_revision and node_revision.type != NodeType.METRIC:
                dimensions_by_name[f"{node_revision.name}.{element.name}"] = (
                    element,
                    node_revision,
                )

        def make_attr(element, node_revision, role):
            full_name = f"{node_revision.name}.{element.name}"
            return DimensionAttribute(  # type: ignore
                name=full_name + role,
                attribute=element.name,
                role=role,
                _dimension_node=None,
                type=element.type,
                properties=element.attribute_names(),
            )

        return [
            make_attr(*dimensions_by_name[col.name], col.dimension_column or "")
            for col in root.columns
            if col.name in dimensions_by_name
        ]


@strawberry.type
class TagBase:
    """
    A DJ node tag without any referential fields
    """

    name: str
    tag_type: str
    description: str | None
    display_name: str | None
    tag_metadata: JSON | None = strawberry.field(default_factory=dict)


@strawberry.type
class Node:
    """
    A DJ node
    """

    id: BigInt
    name: str
    type: NodeType  # type: ignore
    current_version: str
    created_at: datetime.datetime
    deactivated_at: datetime.datetime | None

    current: NodeRevision
    revisions: list[NodeRevision]

    tags: list[TagBase]
    created_by: User
    owners: list[User]

    @strawberry.field
    def edited_by(self, root: DBNode) -> list[str]:
        """
        The users who edited this node
        """
        return root.edited_by

    @strawberry.field
    def git_info(self, root: DBNode) -> GitRepositoryInfo | None:
        """
        Git repository information for this node's namespace.

        Pre-resolved at the parent (findNodes) level and attached to the node
        as ``_resolved_git_info``. A sync resolver avoids the ~0.7ms-per-item
        asyncio scheduling overhead that dominates for large lists.
        """
        return getattr(root, "_resolved_git_info", None)
