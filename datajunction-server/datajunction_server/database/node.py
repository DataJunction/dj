"""Node database schema."""

from __future__ import annotations

import logging
import pickle
import zlib
from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING, Any

import sqlalchemy as sa
from pydantic import ConfigDict
from sqlalchemy import (
    JSON,
    DateTime,
    Enum,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    String,
    TypeDecorator,
    UniqueConstraint,
    and_,
    case,
    desc,
    exists,
    func,
    select,
)
from sqlalchemy import Column as SqlalchemyColumn
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.hybrid import hybrid_property
from sqlalchemy.orm import (
    Mapped,
    MappedColumn,
    aliased,
    joinedload,
    mapped_column,
    noload,
    relationship,
    selectinload,
    raiseload,
    undefer,
)
from sqlalchemy.sql.base import ExecutableOption
from sqlalchemy.sql.operators import is_, or_

from datajunction_server.constants import DEFAULT_DRUID_CLUSTER
from datajunction_server.database.attributetype import ColumnAttribute
from datajunction_server.database.availabilitystate import AvailabilityState
from datajunction_server.database.base import Base
from datajunction_server.database.catalog import Catalog
from datajunction_server.database.column import Column
from datajunction_server.database.history import History
from datajunction_server.database.materialization import Materialization
from datajunction_server.database.metricmetadata import MetricMetadata
from datajunction_server.database.nodeowner import NodeOwner
from datajunction_server.database.tag import Tag, TagNodeRelationship
from datajunction_server.database.user import User
from datajunction_server.errors import (
    DJInvalidInputException,
    DJNodeNotFound,
)
from datajunction_server.models.base import labelize
from datajunction_server.models.deployment import (
    CubeSpec,
    DimensionSpec,
    MaterializationSpec,
    MetricSpec,
    NodeSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.models.filter_requirements import parse_filter_requirements
from datajunction_server.models.materialization import (
    DEFAULT_CUBE_RETENTION,
    MaterializationJobTypeEnum,
)
from datajunction_server.models.node import (
    DEFAULT_DRAFT_VERSION,
    BuildCriteria,
    MetricUnit,
    NodeCursor,
    NodeMode,
    NodeStatus,
    decode_sort_value,
)
from datajunction_server.internal.custom_metadata import custom_metadata_clause
from datajunction_server.models.custom_metadata import CustomMetadataFilter
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.partition import PartitionType
from datajunction_server.models.reaggregate import parse_reaggregate_spec
from datajunction_server.models.unit import (
    AtomicUnit,
    CompoundUnit,
    _get_unit_adapter,
    structured_to_legacy_unit,
)
from datajunction_server.naming import amenable_name
from datajunction_server.typing import UTCDatetime
from datajunction_server.utils import SEPARATOR, execute_with_retry

if TYPE_CHECKING:
    from datajunction_server.database.dimensionlink import DimensionLink
    from datajunction_server.database.measure import FrozenMeasure
    from datajunction_server.database.namespace import NodeNamespace


_logger = logging.getLogger(__name__)

# The job class behind a cube's Druid materialization. Stored on
# `Materialization.job`, and the stable way to pick a cube's materialization out
# of a revision -- unlike `name`, which encodes the strategy and partition and so
# changes when either does.
CUBE_MATERIALIZATION_JOB = MaterializationJobTypeEnum.DRUID_CUBE.value.job_class

# Weights for the three searchable fields on NodeRevision. `name` is the
# authoritative identifier and gets full weight; `display_name` is almost
# as strong; `description` is a weaker signal and is discounted.
_SEARCH_WEIGHT_NAME = 1.0
_SEARCH_WEIGHT_DISPLAY_NAME = 0.9
_SEARCH_WEIGHT_DESCRIPTION = 0.4

# Main-branch nodes are the authoritative version of a node and get full score;
# feature-branch nodes are halved so they sort below equivalent main matches.
_SEARCH_BOOST_MAIN = 1.0
_SEARCH_BOOST_BRANCH = 0.5

# Popularity factor: nodes with many dependents are more likely what the user
# wants. Score is multiplied by (1 + w * ln(1 + child_count)); with w=0.2 a node
# with 5 children gets ~1.4x, 50 children ~1.8x — firm preference without
# swamping relevance entirely.
_SEARCH_POPULARITY_WEIGHT = 0.2

# Queries shorter than this fall back to prefix matching; trigram similarity is
# meaningless on single characters (every row matches).
_SEARCH_MIN_FUZZY_LENGTH = 2

# Per-token fuzzy-match bar (pg_trgm word_similarity, 0..1). A token matches a
# field if it's a (normalized) substring OR its word-similarity clears this bar,
# giving typo/partial tolerance without flooding results with junk.
_SEARCH_WORD_SIMILARITY_THRESHOLD = 0.6


def _name_in(names: list[str]) -> sa.ColumnElement:
    """
    Build a ``Node.name = ANY(:names)`` predicate from a caller-supplied list of
    names, passed as a single array bind parameter rather than expanding into
    one bind parameter per name via ``IN (...)``. Postgres/psycopg cap a
    statement at 65,535 bind parameters, which a plain ``Node.name.in_(names)``
    can exceed once ``names`` gets large (e.g. all of a user's created nodes).
    """
    return Node.name == sa.any_(sa.literal(names, type_=ARRAY(String)))


def _table_filter_clause(node_revision, tables: list[str]) -> sa.ColumnElement:
    """
    Build a predicate matching node revisions that point at any of the given
    physical tables.

    Each entry may be fully qualified (``catalog.schema.table``), partially
    qualified (``schema.table``) or a bare ``table``; only the parts supplied
    are required to match, and matching is case-insensitive. Parts are read
    from the right, so a source node name (``source.catalog.schema.table``)
    also works as an entry.
    """
    clauses = []
    for table in tables:
        parts = [part for part in table.strip().split(SEPARATOR) if part]
        if not parts:
            continue
        conditions = [func.lower(node_revision.table) == parts[-1].lower()]
        if len(parts) > 1:
            conditions.append(func.lower(node_revision.schema_) == parts[-2].lower())
        if len(parts) > 2:
            conditions.append(
                node_revision.catalog.has(
                    func.lower(Catalog.name) == parts[-3].lower(),
                ),
            )
        clauses.append(and_(*conditions))
    # The false() seed makes an empty clause list match no rows -- no usable
    # entry means the caller asked for nothing, not for everything.
    return sa.or_(sa.false(), *clauses)


def _normalize_for_search(text_col):
    """
    Normalize a text column for search by replacing dots and underscores with spaces.
    This allows queries like "totalrevenue" to match "total_revenue" or "total.revenue".
    """
    return func.regexp_replace(
        func.regexp_replace(text_col, r"[._]", " ", "g"),
        r"\s+",
        " ",
        "g",
    )


def _join_branch_namespaces(statement):
    """
    Join each node to the namespace row holding its git branch, and that row's
    parent. The branch row is the node's namespace or its nearest ancestor with a
    ``git_branch``, since only the branch root carries one. Returns the
    statement and the two aliases ``_on_main_branch`` takes.
    """
    from datajunction_server.database.namespace import NodeNamespace

    ns = aliased(NodeNamespace)
    branch_row = (
        select(ns)
        .where(
            ns.git_branch.is_not(None),
            or_(
                Node.namespace == ns.namespace,
                func.left(Node.namespace, func.length(ns.namespace) + 1)
                == ns.namespace + SEPARATOR,
            ),
        )
        .order_by(func.length(ns.namespace).desc())
        .limit(1)
        .lateral()
    )
    ns_alias = aliased(NodeNamespace, branch_row)
    parent_ns_alias = aliased(NodeNamespace)
    statement = statement.outerjoin(ns_alias, sa.true()).outerjoin(
        parent_ns_alias,
        ns_alias.parent_namespace == parent_ns_alias.namespace,
    )
    return statement, ns_alias, parent_ns_alias


def _on_main_branch(ns_alias, parent_ns_alias):
    """
    SQL expression that is true when a node's namespace tracks its repo's
    default branch, or is not repo-backed at all.
    """
    # A branch with no parent row keeps its own default branch.
    default_branch = func.coalesce(
        parent_ns_alias.default_branch,
        ns_alias.default_branch,
    )
    return case(
        (ns_alias.namespace.is_(None), True),
        (default_branch.is_(None), True),
        (ns_alias.git_branch == default_branch, True),
        else_=False,
    )


def _build_search_score(
    nr_alias,
    ns_alias,
    parent_ns_alias,
    query: str,
    *,
    short_query: bool,
    child_count_col,
):
    """
    Build the relevance score SQL expression used to rank search results.

    For multi-char queries: max weighted pg_trgm similarity across
    name/display_name/description, including normalized versions (dots/underscores
    replaced with spaces). For single-char queries: a flat relevance
    of 1.0 so the prefix filter is ranked purely by branch + popularity.
    Multiplied by a main-branch boost and a log-scaled popularity multiplier.
    """
    if short_query:
        relevance = sa.literal(1.0)
    else:
        # Normalize the query (replace dots/underscores with spaces)
        normalized_query = query.replace(".", " ").replace("_", " ")

        relevance = func.greatest(
            # Original name matching
            func.similarity(nr_alias.name, query) * _SEARCH_WEIGHT_NAME,
            func.similarity(nr_alias.display_name, query) * _SEARCH_WEIGHT_DISPLAY_NAME,
            func.similarity(nr_alias.description, query) * _SEARCH_WEIGHT_DESCRIPTION,
            # Normalized name matching (dots/underscores → spaces)
            func.similarity(_normalize_for_search(nr_alias.name), normalized_query)
            * _SEARCH_WEIGHT_NAME,
            func.similarity(
                _normalize_for_search(nr_alias.display_name),
                normalized_query,
            )
            * _SEARCH_WEIGHT_DISPLAY_NAME,
        )
    branch_boost = case(
        (_on_main_branch(ns_alias, parent_ns_alias), _SEARCH_BOOST_MAIN),
        else_=_SEARCH_BOOST_BRANCH,
    )
    popularity = 1.0 + _SEARCH_POPULARITY_WEIGHT * func.ln(
        1 + func.coalesce(child_count_col, 0),
    )
    return relevance * branch_boost * popularity


def _resolve_metric_unit_for_spec(
    col_unit: AtomicUnit | CompoundUnit | dict | None,
    legacy_from_md: MetricUnit | None,
) -> tuple[MetricUnit | None, AtomicUnit | CompoundUnit | None]:
    """
    Decide which of (legacy enum, structured Unit) to populate on a MetricSpec
    when round-tripping a metric back from the DB.

    Rules (preserves authoring intent on round-trip):
      - No structured `column.unit` → emit only the legacy field (whatever was
        in metric_metadata.unit); structured stays None.
      - Structured `column.unit` is legacy-expressible (USD, percentage, time
        codes, BYTE) → keep the legacy field as authoritative so `unit: dollar`
        round-trips as `unit: dollar`, not the structured shape.
      - Structured `column.unit` is NOT legacy-expressible (EUR, compound,
        count-with-code, other data sizes) → populate structured, null the
        legacy so nothing tries to dual-emit.

    Accepts `col_unit` as either a Unit Pydantic instance (the typed shape
    returned by `UnitTypeDecorator`) or a plain dict (in-memory test paths
    or untyped writes); normalizes via the adapter so the rest of the
    function works on the Unit instance.

    Returns `(legacy_for_spec, structured_for_spec)`:
      - `legacy_for_spec` populates `MetricSpec.unit_enum`.
      - `structured_for_spec` populates `MetricSpec.unit_structured`.
    """
    if col_unit is None:
        return legacy_from_md, None
    normalized: AtomicUnit | CompoundUnit
    if isinstance(col_unit, dict):
        normalized = _get_unit_adapter().validate_python(col_unit)
    else:
        normalized = col_unit
    if structured_to_legacy_unit(normalized) is None:
        return None, normalized
    return legacy_from_md, None


class NodeRelationship(Base):
    """
    Join table for self-referential many-to-many relationships between nodes.
    """

    __tablename__ = "noderelationship"
    __table_args__ = (
        Index("idx_noderelationship_parent_id", "parent_id"),
        Index("idx_noderelationship_child_id", "child_id"),
    )

    parent_id: Mapped[int] = mapped_column(
        ForeignKey(
            "node.id",
            name="fk_noderelationship_parent_id_node",
            ondelete="CASCADE",
        ),
        primary_key=True,
    )

    # This will default to `latest`, which points to the current version of the node,
    # or it can be a specific version.
    parent_version: Mapped[str | None] = mapped_column(default="latest")

    child_id: Mapped[int] = mapped_column(
        ForeignKey(
            "noderevision.id",
            name="fk_noderelationship_child_id_noderevision",
            ondelete="CASCADE",
        ),
        primary_key=True,
    )


class CubeRelationship(Base):
    """
    Join table for many-to-many relationships between cube nodes and metric/dimension nodes.
    """

    __tablename__ = "cube"
    __table_args__ = (
        Index("idx_cube_cube_id", "cube_id"),
        Index("ix_cube_cube_element_id", "cube_element_id"),
    )

    cube_id: Mapped[int] = mapped_column(
        ForeignKey(
            "noderevision.id",
            name="fk_cube_cube_id_noderevision",
            ondelete="CASCADE",
        ),
        primary_key=True,
    )

    cube_element_id: Mapped[int] = mapped_column(
        ForeignKey(
            "column.id",
            name="fk_cube_cube_element_id_column",
            ondelete="CASCADE",
        ),
        primary_key=True,
    )


class RequiredDimension(Base):
    """
    A metric's required-dimension entry.

    Stores the authored reference verbatim in ``ref`` (e.g. a bare parent
    column like ``status``, or a full role-qualified path like
    ``date.dateint[created_date]``) so it round-trips exactly on export,
    plus an indexed ``dimension_id`` FK to the dimension node it points at
    (when it's a full path) for graph visibility -- mirrors the shape of
    ``Column.dimension_id`` / ``DimensionLink.dimension_id``. A bare
    column ref resolves locally against the metric's own parent, so it
    carries no ``dimension_id``.
    """

    __tablename__ = "metric_required_dimensions"
    __table_args__ = (
        Index("ix_metric_required_dimensions_metric_id", "metric_id"),
        Index("ix_metric_required_dimensions_dimension_id", "dimension_id"),
    )

    metric_id: Mapped[int] = mapped_column(
        ForeignKey(
            "noderevision.id",
            name="fk_metric_required_dimensions_metric_id_noderevision",
            ondelete="CASCADE",
        ),
        primary_key=True,
    )

    # The authored reference, verbatim (source of truth for export/diff).
    ref: Mapped[str] = mapped_column(String, primary_key=True)

    # The dimension node this ref points at, when it's a full `node.column`
    # (optionally role-qualified) path. NULL for a bare column ref, which
    # resolves against the metric's own parent rather than a dimension node.
    # SET NULL (not CASCADE) on dimension delete: the row -- and its `ref` --
    # stays around for visibility/audit even though the reference will fail
    # re-validation until the metric's required_dimensions are fixed up.
    dimension_id: Mapped[int | None] = mapped_column(
        ForeignKey(
            "node.id",
            name="fk_metric_required_dimensions_dimension_id_node",
            ondelete="SET NULL",
        ),
    )
    dimension: Mapped[Node | None] = relationship(
        "Node",
        foreign_keys=[dimension_id],
        lazy="joined",
    )
    metric: Mapped[NodeRevision] = relationship(
        "NodeRevision",
        foreign_keys=[metric_id],
        back_populates="required_dimensions",
    )

    def copy(self) -> RequiredDimension:
        """
        Returns a full copy of the required-dimension entry
        """
        return RequiredDimension(ref=self.ref, dimension_id=self.dimension_id)


class MissingParent(Base):
    """
    A missing parent node
    """

    __tablename__ = "missingparent"

    id: Mapped[int] = mapped_column(
        sa.BigInteger().with_variant(sa.Integer, "sqlite"),
        primary_key=True,
    )
    name: Mapped[str] = mapped_column(String)
    created_at: Mapped[UTCDatetime] = mapped_column(
        DateTime(timezone=True),
        default=partial(datetime.now, UTC),
    )


class NodeMissingParents(Base):
    """
    Join table for missing parents
    """

    __tablename__ = "nodemissingparents"
    __table_args__ = (
        Index("ix_nodemissingparents_referencing_node_id", "referencing_node_id"),
    )

    missing_parent_id: Mapped[int] = mapped_column(
        ForeignKey(
            "missingparent.id",
            name="fk_nodemissingparents_missing_parent_id_missingparent",
        ),
        primary_key=True,
    )
    referencing_node_id: Mapped[int] = mapped_column(
        ForeignKey(
            "noderevision.id",
            name="fk_nodemissingparents_referencing_node_id_noderevision",
            ondelete="CASCADE",
        ),
        primary_key=True,
    )


class Node(Base):
    """
    Node that acts as an umbrella for all node revisions
    """

    __tablename__ = "node"
    __table_args__ = (
        UniqueConstraint("name", "namespace", name="unique_node_namespace_name"),
        Index("cursor_index", "created_at", "id", postgresql_using="btree"),
        Index(
            "namespace_index",
            "namespace",
            postgresql_using="btree",
            postgresql_ops={"identifier": "varchar_pattern_ops"},
        ),
        Index("type_index", "type"),
    )

    id: Mapped[int] = mapped_column(
        sa.BigInteger().with_variant(sa.Integer, "sqlite"),
        primary_key=True,
    )
    name: Mapped[str] = mapped_column(String, unique=True)
    type: Mapped[NodeType] = mapped_column(Enum(NodeType))
    display_name: Mapped[str | None]
    created_by_id: int = SqlalchemyColumn(
        Integer,
        ForeignKey("users.id"),
        nullable=False,
    )

    created_by: Mapped[User] = relationship(
        "User",
        back_populates="created_nodes",
        foreign_keys=[created_by_id],
        lazy="selectin",
    )
    namespace: Mapped[str] = mapped_column(String, default="default")
    current_version: Mapped[str] = mapped_column(
        String,
        default=str(DEFAULT_DRAFT_VERSION),
    )
    created_at: Mapped[UTCDatetime] = mapped_column(
        DateTime(timezone=True),
        insert_default=partial(datetime.now, UTC),
    )
    deactivated_at: Mapped[UTCDatetime] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        default=None,
    )

    owner_associations = relationship(
        "NodeOwner",
        back_populates="node",
        cascade="all, delete-orphan",
        overlaps="owners",
    )
    owners: Mapped[list[User]] = relationship(
        "User",
        secondary="node_owners",
        back_populates="owned_nodes",
        overlaps="owner_associations",
    )

    revisions: Mapped[list[NodeRevision]] = relationship(
        "NodeRevision",
        back_populates="node",
        primaryjoin="Node.id==NodeRevision.node_id",
        cascade="all,delete",
        order_by="NodeRevision.updated_at",
    )
    current: Mapped[NodeRevision] = relationship(
        "NodeRevision",
        primaryjoin=(
            "and_(Node.id==NodeRevision.node_id, "
            "Node.current_version == NodeRevision.version)"
        ),
        viewonly=True,
        uselist=False,
    )

    children: Mapped[list[NodeRevision]] = relationship(
        back_populates="parents",
        secondary="noderelationship",
        primaryjoin="Node.id==NodeRelationship.parent_id",
        secondaryjoin="NodeRevision.id==NodeRelationship.child_id",
        order_by="NodeRevision.id",
    )

    tags: Mapped[list[Tag]] = relationship(
        back_populates="nodes",
        secondary="tagnoderelationship",
        primaryjoin="TagNodeRelationship.node_id==Node.id",
        secondaryjoin="TagNodeRelationship.tag_id==Tag.id",
        lazy="selectin",
    )

    namespace_obj: Mapped[NodeNamespace | None] = relationship(
        "NodeNamespace",
        foreign_keys=[namespace],
        primaryjoin="Node.namespace == foreign(NodeNamespace.namespace)",
        viewonly=True,
        lazy="select",  # Use select to avoid conflicts with FOR UPDATE queries
    )

    missing_table: Mapped[bool] = mapped_column(sa.Boolean, default=False)

    history: Mapped[list[History]] = relationship(
        primaryjoin="History.entity_name==Node.name",
        order_by="History.created_at",
        foreign_keys="History.entity_name",
    )

    def __hash__(self) -> int:
        return hash(self.id)

    @hybrid_property
    def edited_by(self) -> list[str]:
        """
        Editors of the node
        """
        return list(  # pragma: no cover
            {entry.user for entry in self.history if entry.user},
        )

    def upstream_cache_key(self, node_type: NodeType | None = None) -> str:
        base = f"upstream:{self.name}@{self.current_version}"
        return f"{base}:{node_type.value}" if node_type is not None else base

    async def to_spec(self, session: AsyncSession) -> NodeSpec:
        """
        Convert the node to a spec
        """
        node_spec_class_map: dict[NodeType, type[NodeSpec]] = {
            NodeType.SOURCE: SourceSpec,
            NodeType.TRANSFORM: TransformSpec,
            NodeType.DIMENSION: DimensionSpec,
            NodeType.METRIC: MetricSpec,
            NodeType.CUBE: CubeSpec,
        }

        from sqlalchemy import inspect as sa_inspect

        if "owners" in sa_inspect(self).unloaded:
            await session.refresh(self, ["owners"])

        # Sort columns by order field once to ensure consistent output everywhere
        # Check for columns without order set
        unordered_columns = [col for col in self.current.columns if col.order is None]
        if unordered_columns:
            _logger.warning(  # pragma: no cover
                "Node '%s' has %d columns without order set: %s",
                self.name,
                len(unordered_columns),
                [col.name for col in unordered_columns],
            )

        sorted_columns = sorted(
            self.current.columns,
            key=lambda col: col.order if col.order is not None else float("inf"),
        )

        # Base kwargs common to all node types
        base_kwargs = {
            "name": self.name,
            "node_type": self.type,
            "owners": [owner.username for owner in self.owners],
            "display_name": self.current.display_name,
            "description": self.current.description,
            "tags": [tag.name for tag in self.tags],
            "mode": self.current.mode,
            "custom_metadata": self.current.custom_metadata,
        }

        # Type-specific extra arguments
        extra_kwargs: dict[str, Any] = {}

        # Nodes with queries
        if self.type in (NodeType.TRANSFORM, NodeType.DIMENSION, NodeType.METRIC):
            extra_kwargs.update(
                query=self.current.query,
            )

        # Export columns for all nodes that have them
        if self.type in (
            NodeType.TRANSFORM,
            NodeType.DIMENSION,
            NodeType.METRIC,
            NodeType.CUBE,
        ):
            cols = [
                col.to_spec(include_cube_role=self.type == NodeType.CUBE)
                for col in sorted_columns
            ]
            extra_kwargs.update(
                columns=cols,
            )

        # Nodes with dimension links
        if self.type in (NodeType.SOURCE, NodeType.DIMENSION, NodeType.TRANSFORM):
            join_link_specs = [
                link.to_spec()
                for link in self.current.dimension_links  # type: ignore
            ]
            ref_link_specs = [
                col.to_reference_link_spec()
                for col in sorted_columns
                if col.dimension_id and col.dimension_column
            ]
            col_specs = [col.to_spec() for col in sorted_columns]
            extra_kwargs.update(
                primary_key=[
                    col.name for col in col_specs if "primary_key" in col.attributes
                ],
                dimension_links=join_link_specs + ref_link_specs,
            )

        # Source-specific
        if self.type == NodeType.SOURCE:
            extra_kwargs.update(
                catalog=self.current.catalog.name,
                schema_=self.current.schema_,
                table=self.current.table,
                columns=[col.to_spec() for col in sorted_columns],
            )

        # Metric-specific
        if self.type == NodeType.METRIC:
            col_unit = (
                self.current.columns[0].unit
                if self.current.columns and self.current.columns[0].unit
                else None
            )
            # `MetricUnit.UNKNOWN` is the DB-column default for any metric
            # that never had a unit authored. Treat it as "no unit" so it
            # doesn't leak as `unit: unknown` on YAML re-export.
            legacy_from_md = (
                self.current.metric_metadata.unit
                if self.current.metric_metadata
                and self.current.metric_metadata.unit
                and self.current.metric_metadata.unit != MetricUnit.UNKNOWN
                else None
            )
            legacy_spec, structured_spec = _resolve_metric_unit_for_spec(
                col_unit,
                legacy_from_md,
            )

            extra_kwargs.update(
                required_dimensions=self.current.required_dimensions_refs,
                reaggregate=parse_reaggregate_spec(self.current.reaggregate),
                fixed_grain=self.current.fixed_grain,
                required_filters=parse_filter_requirements(
                    self.current.required_filters,
                ),
                recommended_filters=parse_filter_requirements(
                    self.current.recommended_filters,
                ),
                direction=self.current.metric_metadata.direction
                if self.current.metric_metadata
                else None,
                unit_enum=legacy_spec,
                unit_structured=structured_spec,
                significant_digits=self.current.metric_metadata.significant_digits
                if self.current.metric_metadata
                else None,
                min_decimal_exponent=self.current.metric_metadata.min_decimal_exponent
                if self.current.metric_metadata
                else None,
                max_decimal_exponent=self.current.metric_metadata.max_decimal_exponent
                if self.current.metric_metadata
                else None,
            )

        # Cube-specific
        if self.type == NodeType.CUBE:
            extra_kwargs.update(
                metrics=self.current.cube_node_metrics,
                dimensions=self.current.cube_node_dimensions,
                filters=self.current.cube_filters or None,
                materialization=await self._materialization_spec(session),
            )

        node_spec_cls = node_spec_class_map[self.type]
        return node_spec_cls(**base_kwargs, **extra_kwargs)

    async def _materialization_spec(
        self,
        session: AsyncSession,
    ) -> MaterializationSpec | list[MaterializationSpec] | None:
        """
        Project this cube's persisted materialization back into the declarative form.

        A cube carrying more than one -- an incremental build for freshness beside a
        periodic full rebuild -- projects as a list, so the export names all of them
        and a push of what was pulled leaves the cube as it found it. One
        materialization still projects as a scalar, which is the shape the vast
        majority of manifests are written in and the shape a round trip should
        preserve.

        Only the authored fields round-trip. Everything else on the stored
        config -- measures queries, combiner SQL, the Druid spec, output tables --
        is derived by DJ on every build, so re-exporting it would put generated
        artifacts into a hand-edited file and make the YAML churn on each rebuild.

        A cube planner materialization is skipped even though it shares the fused
        job class, because the declarative block cannot describe it: exporting one
        would write YAML that, pushed back, replaces the planner's materialization
        with a fused one.

        Loaded lazily rather than through `export_load_options`: cubes are a small
        minority of exported nodes, so paying a SELECT for every source and metric
        to serve them is the wrong trade.
        """
        from sqlalchemy import inspect as sa_inspect

        if "materializations" in sa_inspect(self.current).unloaded:
            await session.refresh(self.current, ["materializations"])

        cube_materializations = sorted(
            (
                materialization
                for materialization in self.current.materializations
                if materialization.job == CUBE_MATERIALIZATION_JOB
                and materialization.deactivated_at is None
                and not materialization.is_cube_planner
            ),
            key=lambda materialization: materialization.name,
        )
        if not cube_materializations:
            return None

        # One entry per strategy. Strategy is what tells declared entries apart, so a
        # cube that somehow carries two rows of the same one -- they differ only by
        # partition suffix -- cannot be described by a block naming both, and
        # exporting one would produce YAML that fails to parse.
        specs = []
        seen_strategies = set()
        for materialization in cube_materializations:
            if materialization.strategy in seen_strategies:
                continue
            seen_strategies.add(materialization.strategy)
            config = (
                materialization.config
                if isinstance(materialization.config, dict)
                else {}
            )
            specs.append(
                MaterializationSpec(
                    schedule=materialization.schedule,
                    strategy=materialization.strategy,
                    lookback_window=config.get("lookback_window"),
                    # Configs persisted before `retention` existed will be built with
                    # the default on their next run, so that is what the export
                    # should show.
                    retention=config.get("retention", DEFAULT_CUBE_RETENTION),
                    coverage=config.get("coverage"),
                    druid=config.get("druid"),
                    spark=config.get("spark"),
                    platform=config.get("platform"),
                ),
            )
        return specs[0] if len(specs) == 1 else specs

    @classmethod
    def cube_load_options(cls) -> list[ExecutableOption]:
        return [
            selectinload(Node.current).options(*NodeRevision.cube_load_options()),
            selectinload(Node.tags),
            selectinload(Node.owners),
        ]

    @classmethod
    def export_load_options(cls) -> list[ExecutableOption]:
        """Slim load options for export/copy paths — skips unused relationships."""
        return [
            selectinload(Node.current).options(*NodeRevision.export_load_options()),
            selectinload(Node.tags),
            selectinload(Node.owners),
        ]

    @classmethod
    async def get_by_name(
        cls,
        session: AsyncSession,
        name: str,
        options: list[ExecutableOption] | None = None,
        raise_if_not_exists: bool = False,
        include_inactive: bool = False,
        for_update: bool = False,
        inherit: bool = False,
    ) -> Node | None:
        """
        Get a node by name.

        With ``inherit``, a name missing from its branch resolves to the
        default branch's node. The node keeps the default branch's name.
        """
        if inherit and for_update:
            raise ValueError("An inherited node cannot be locked for update.")
        statement = select(Node).where(Node.name == name)
        options = options or [
            joinedload(Node.current).options(
                *NodeRevision.default_load_options(),
            ),
        ]
        statement = statement.options(*options)
        if not include_inactive:
            statement = statement.where(is_(Node.deactivated_at, None))
        if for_update:
            statement = statement.with_for_update().execution_options(
                populate_existing=True,
            )
        result = await session.execute(statement)
        node = result.unique().scalar_one_or_none()
        if not node and inherit:
            inherited = await cls._inherited_nodes(
                session,
                [name],
                options,
                include_inactive,
            )
            node = inherited.get(name)
        if not node and raise_if_not_exists:
            raise DJNodeNotFound(
                message=(f"A node with name `{name}` does not exist."),
                http_status_code=404,
            )
        return node

    @classmethod
    async def _inherited_nodes(
        cls,
        session: AsyncSession,
        names: list[str],
        options: list[ExecutableOption],
        include_inactive: bool,
        populate_existing: bool = False,
    ) -> dict[str, Node]:
        """
        Default branch nodes for names missing from their own branch.

        A deactivated row in the branch hides the default branch's node.
        """
        from datajunction_server.internal.branch_scope import inherited_names

        wanted = await inherited_names(session, names)
        if not wanted:
            return {}
        statement = (
            select(Node)
            .where(_name_in(list(wanted.values())))
            .options(*options, undefer(Node.name))
        )
        if not include_inactive:
            statement = statement.where(is_(Node.deactivated_at, None))
        if populate_existing:
            statement = statement.execution_options(populate_existing=True)
        found = {
            node.name: node
            for node in (await session.execute(statement)).unique().scalars().all()
        }
        return {
            name: found[parent] for name, parent in wanted.items() if parent in found
        }

    @classmethod
    async def get_by_names(
        cls,
        session: AsyncSession,
        names: list[str],
        options: list[ExecutableOption] | None = None,
        include_inactive: bool = False,
        inherit: bool = False,
    ) -> list[Node]:
        """
        Get nodes by names.

        With ``inherit``, names missing from their branch resolve to the
        default branch's nodes, which keep the default branch's names.
        """
        # Early return if no names provided to avoid useless query
        if not names:
            return []

        statement = select(Node).where(_name_in(names))

        options = options or [
            joinedload(Node.current).options(
                *NodeRevision.default_load_options(),
            ),
            selectinload(Node.tags),
        ]
        statement = statement.options(*options)
        if not include_inactive:
            statement = statement.where(is_(Node.deactivated_at, None))
        result = await session.execute(statement)
        nodes = result.unique().scalars().all()
        nodes_by_name = {node.name: node for node in nodes}
        if inherit:
            missing = [name for name in names if name not in nodes_by_name]
            nodes_by_name.update(
                await cls._inherited_nodes(session, missing, options, include_inactive),
            )
        ordered_nodes = [nodes_by_name[name] for name in names if name in nodes_by_name]
        return ordered_nodes

    @classmethod
    async def get_cube_by_name(
        cls,
        session: AsyncSession,
        name: str,
        for_measures_sql: bool = False,
        with_metric_current: bool = False,
        inherit: bool = False,
    ) -> Node | None:
        """
        Get a cube by name.

        Args:
            session: DB session
            name: cube node name
            inherit: If True, a name missing from its branch resolves to the
                default branch's cube, which keeps the default branch's name.
            for_measures_sql: If True, load only what the build_v3 measures/metrics
                SQL pipeline needs (cube_filters, cube_elements for metric/dimension
                names, columns with their joined partitions) and suppress selectin
                cascades for availability, materializations, engines, tags, users,
                and column attributes. Use this when the cube is fed directly into
                `build_measures_sql(..., matched_cube=...)`. Default False preserves
                existing callers' behavior.
            with_metric_current: If True, also eager-load Node.current for each
                metric node referenced via cube_elements. Needed when the caller
                accesses metric.current (e.g. for display_name) inside an async
                context. Avoided by default because it adds a selectin query per
                cube.
        """
        options: list[ExecutableOption]
        if for_measures_sql:
            # Lean chain for the build_v3 measures-SQL path. Needed:
            #   - cube_filters (scalar on NodeRevision)
            #   - cube_elements + their node_revision (for cube_node_metrics /
            #     cube_node_dimensions which read node_revision.type and .name)
            #   - self.columns (for extract_temporal_partition_columns;
            #     partitions ride along via Column.partition lazy="joined")
            # Skipped vs the default chain: availability, materializations,
            # backfills, engines selectin — build_measures_sql doesn't use them.
            #
            # Deliberately NOT suppressed via noload (all would poison the
            # session identity map, breaking unrelated callers on shared
            # instances): Catalog.engines, Column.attributes, NodeRevision.node.
            options = [
                noload(Node.created_by),
                noload(Node.tags),
                joinedload(Node.current).options(
                    noload(NodeRevision.created_by),
                    selectinload(NodeRevision.cube_elements).options(
                        selectinload(Column.node_revision).options(
                            noload(NodeRevision.created_by),
                            # Eager-load .node here. ``cube_metrics()`` (called
                            # via the ``cube_node_metrics`` hybrid_property) reads
                            # ``node_revision.node``; without this, that touch
                            # triggers a sync lazy-load inside an async request,
                            # surfacing as ``MissingGreenlet`` on 3.11 when
                            # fixture ordering leaves the cached NodeRevision
                            # without ``.node`` loaded.
                            selectinload(NodeRevision.node),
                        ),
                    ),
                    selectinload(NodeRevision.columns),
                ),
            ]
        else:
            metric_node_options = (
                [selectinload(NodeRevision.node).selectinload(Node.current)]
                if with_metric_current
                else [selectinload(NodeRevision.node)]
            )
            options = [
                joinedload(Node.current).options(
                    selectinload(NodeRevision.availability),
                    selectinload(NodeRevision.columns),
                    selectinload(NodeRevision.catalog).selectinload(Catalog.engines),
                    selectinload(NodeRevision.materializations).joinedload(
                        Materialization.backfills,
                    ),
                    selectinload(NodeRevision.cube_elements)
                    .selectinload(Column.node_revision)
                    .options(*metric_node_options),
                ),
                joinedload(Node.tags),
            ]

        # Force loader options to re-apply to NodeRevisions already in the
        # identity map. Without this, a prior query that hydrated a metric's
        # NodeRevision without eager-loading `.node` leaves the cached
        # instance sticky, and the nested selectinload(Column.node_revision)
        # .selectinload(NodeRevision.node) silently skips it — producing a
        # sync lazy-load when `cube_node_metrics` touches `.node` from a
        # hybrid_property (MissingGreenlet on 3.11, where fixture ordering
        # happens to trigger this).
        statement = (
            select(Node)
            .where(Node.name == name)
            .options(*options)
            .execution_options(populate_existing=True)
        )
        result = await session.execute(statement)
        node = result.unique().scalar_one_or_none()
        if not node and inherit:
            inherited = await cls._inherited_nodes(
                session,
                [name],
                options,
                include_inactive=True,
                populate_existing=True,
            )
            node = inherited.get(name)
        return node

    @classmethod
    def _find_filters(
        cls,
        prefix: str | None = None,
        node_type: NodeType | None = None,
    ) -> list:
        """
        Filters shared by ``find`` and ``find_names``: active nodes, optionally
        narrowed to a name prefix and a node type.
        """
        filters = [is_(Node.deactivated_at, None)]
        if prefix:
            filters.append(Node.name.like(f"{prefix}%"))  # type: ignore
        if node_type:
            filters.append(Node.type == node_type)
        return filters

    @classmethod
    async def find_names(
        cls,
        session: AsyncSession,
        prefix: str | None = None,
        node_type: NodeType | None = None,
    ) -> list[str]:
        """
        Finds node names by prefix and type.

        Selects the name column directly, so no ORM entities are built and the
        session's identity map is left untouched.
        """
        statement = select(Node.name).where(*cls._find_filters(prefix, node_type))
        connection = await session.connection()
        result = await connection.execute(statement)
        return [name for (name,) in result.tuples()]

    @classmethod
    async def main_branch_names(
        cls,
        session: AsyncSession,
        names: list[str],
    ) -> set[str]:
        """
        Of the given node names, returns those whose namespace tracks its repo's
        default branch (or is not repo-backed).
        """
        if not names:
            return set()

        statement, ns_alias, parent_ns_alias = _join_branch_namespaces(
            select(Node.name).select_from(Node),
        )
        statement = statement.where(
            _name_in(names),
            _on_main_branch(ns_alias, parent_ns_alias),
        )
        result = await session.execute(statement)
        return set(result.scalars().all())

    @classmethod
    async def _build_filtered_node_statement(
        cls,
        session: AsyncSession,
        names: list[str] | None = None,
        fragment: str | None = None,
        node_types: list[NodeType] | None = None,
        tags: list[str] | None = None,
        edited_by: str | None = None,
        namespace: str | None = None,
        mode: NodeMode | None = None,
        owned_by: list[str] | None = None,
        missing_description: bool = False,
        missing_owner: bool = False,
        dimensions: list[str] | None = None,
        tables: list[str] | None = None,
        statuses: list[NodeStatus] | None = None,
        has_materialization: bool = False,
        orphaned_dimension: bool = False,
        search: str | None = None,
        order_by: MappedColumn | None = None,
        custom_metadata_filters: list[CustomMetadataFilter] | None = None,
        default_branch_only: bool = False,
    ):
        """
        Build a select statement for Node rows with all listed filters applied.

        Returns ``(statement, NodeRevisionAlias, search_score_expr, order_by)``.
        Returns ``(None, ..., ..., ...)`` when a filter rules out every row up
        front (e.g. a tag with no matching nodes). Callers add order/limit/
        cursor on top of the returned statement.
        """
        if order_by is None:
            order_by = Node.created_at
        NodeRevisionAlias = aliased(NodeRevision)

        # Filter by dimensions (supports node names or attributes)
        nodes_with_dimensions: list[str] | None = None
        if dimensions:
            nodes_with_dimensions = await cls._resolve_dimension_filter(
                session,
                dimensions,
                node_types,
            )
            if nodes_with_dimensions is None:
                return None, NodeRevisionAlias, None, order_by

        statement = select(Node).where(is_(Node.deactivated_at, None))

        # Join NodeRevision if needed for order_by, fragment filtering, or mode filtering
        # Also ensures only nodes with a valid current revision are returned
        order_by_node_revision = (
            order_by and getattr(order_by, "class_", None) is NodeRevision
        )
        join_revision = bool(
            fragment or order_by_node_revision or mode or search,
        )
        if join_revision:
            statement = statement.join(NodeRevisionAlias, Node.current)
            if order_by_node_revision:
                order_by = getattr(NodeRevisionAlias, order_by.key)

        if namespace:
            statement = statement.where(
                (Node.namespace.like(f"{namespace}.%")) | (Node.namespace == namespace),
            )
        if tags:
            statement = statement.where(
                exists(
                    select(TagNodeRelationship.node_id)
                    .join(Tag, Tag.id == TagNodeRelationship.tag_id)
                    .where(
                        TagNodeRelationship.node_id == Node.id,
                        Tag.name.in_(tags),
                    ),
                ),
            )
        if nodes_with_dimensions:
            statement = statement.where(
                Node.name.in_(nodes_with_dimensions),
            )
        if names:
            statement = statement.where(_name_in(names))
        if tables:
            if not join_revision:
                statement = statement.join(NodeRevisionAlias, Node.current)
                join_revision = True
            statement = statement.where(_table_filter_clause(NodeRevisionAlias, tables))
        if fragment:
            statement = statement.where(
                or_(
                    Node.name.ilike(f"%{fragment}%"),
                    NodeRevisionAlias.display_name.ilike(f"%{fragment}%"),
                ),
            )

        search_score_expr = None
        if search or default_branch_only:
            statement, ns_alias, parent_ns_alias = _join_branch_namespaces(
                statement,
            )
            if default_branch_only:
                # Drop copies of nodes that live on non-default git branches.
                # Namespaces that are not repo-backed still pass.
                statement = statement.where(
                    _on_main_branch(ns_alias, parent_ns_alias),
                )

        if search:
            short_query = len(search) < _SEARCH_MIN_FUZZY_LENGTH
            if short_query:
                # Single-char queries fall back to prefix match; trigram
                # similarity would return every row with that character.
                prefix = f"{search}%"
                statement = statement.where(
                    sa.or_(
                        NodeRevisionAlias.name.ilike(prefix),
                        NodeRevisionAlias.display_name.ilike(prefix),
                    ),
                )
            else:
                # Tokenize the query and require EVERY token to match somewhere
                # (AND across tokens), so word order and multi-term queries work
                # ("approval rate" -> "overall_approval_ratio"). Each token matches
                # by normalized substring OR pg_trgm word-similarity (typo/partial
                # tolerance). Columns are normalized (._ -> space) so separators
                # don't block matches.
                norm_name = _normalize_for_search(NodeRevisionAlias.name)
                norm_display = _normalize_for_search(NodeRevisionAlias.display_name)
                tokens = [
                    token
                    for token in search.replace(".", " ").replace("_", " ").split()
                    if token
                ] or [search]
                for token in tokens:
                    like = f"%{token}%"
                    statement = statement.where(
                        sa.or_(
                            norm_name.ilike(like),
                            norm_display.ilike(like),
                            NodeRevisionAlias.description.ilike(like),
                            func.word_similarity(token, norm_name)
                            > _SEARCH_WORD_SIMILARITY_THRESHOLD,
                            func.word_similarity(token, norm_display)
                            > _SEARCH_WORD_SIMILARITY_THRESHOLD,
                        ),
                    )

            # Popularity proxy: number of NodeRelationship rows that reference
            # this node as a parent (parent_id is a node.id, child_id a
            # specific revision). Aggregated once via subquery and LEFT JOINed;
            # absent rows coalesce to 0.
            child_counts = (
                select(
                    NodeRelationship.parent_id.label("parent_id"),
                    func.count().label("child_count"),
                )
                .group_by(NodeRelationship.parent_id)
                .subquery()
            )
            statement = statement.outerjoin(
                child_counts,
                child_counts.c.parent_id == Node.id,
            )
            search_score_expr = _build_search_score(
                NodeRevisionAlias,
                ns_alias,
                parent_ns_alias,
                search,
                short_query=short_query,
                child_count_col=child_counts.c.child_count,
            )

        if node_types:
            statement = statement.where(Node.type.in_(node_types))
        if mode:
            statement = statement.where(NodeRevisionAlias.mode == mode)
        if edited_by:
            edited_node_subquery = (
                select(History.entity_name)
                .where(History.user == edited_by)
                .distinct()
                .subquery()
            )
            # Use WHERE IN instead of JOIN + DISTINCT to avoid ORDER BY conflicts
            statement = statement.where(
                Node.name.in_(select(edited_node_subquery.c.entity_name)),
            )

        # Filter by owner username (accepts one or more usernames; a node matches
        # if any listed user or group is an owner).
        if owned_by:
            owned_node_subquery = (
                select(NodeOwner.node_id)
                .join(User, NodeOwner.user_id == User.id)
                .where(User.username.in_(owned_by))
                .distinct()
                .subquery()
            )
            statement = statement.where(Node.id.in_(select(owned_node_subquery)))

        # Filter nodes missing descriptions (actionable item)
        if missing_description:
            if not join_revision:  # pragma: no branch
                statement = statement.join(NodeRevisionAlias, Node.current)
                join_revision = True
            statement = statement.where(
                or_(
                    NodeRevisionAlias.description.is_(None),
                    NodeRevisionAlias.description == "",
                ),
            )

        # Filter nodes missing owners (actionable item)
        if missing_owner:
            nodes_with_owners_subquery = select(NodeOwner.node_id).distinct().subquery()
            statement = statement.where(
                ~Node.id.in_(select(nodes_with_owners_subquery)),
            )

        # Filter by node statuses
        if statuses:
            if not join_revision:  # pragma: no branch
                statement = statement.join(NodeRevisionAlias, Node.current)
                join_revision = True
            # Strawberry enums need to be converted to their lowercase values for DB comparison
            status_values = [
                s.value.lower() if hasattr(s, "value") else str(s).lower()
                for s in statuses
            ]
            statement = statement.where(NodeRevisionAlias.status.in_(status_values))

        # Filter to nodes with materializations configured
        if has_materialization:
            if not join_revision:  # pragma: no branch
                statement = statement.join(NodeRevisionAlias, Node.current)
                join_revision = True
            nodes_with_mat_subquery = (
                select(Materialization.node_revision_id)
                .where(Materialization.deactivated_at.is_(None))
                .distinct()
                .subquery()
            )
            statement = statement.where(
                NodeRevisionAlias.id.in_(select(nodes_with_mat_subquery)),
            )

        # Filter to orphaned dimensions (dimension nodes not linked to by any other node)
        if orphaned_dimension:
            from datajunction_server.database.dimensionlink import DimensionLink

            # Only dimension nodes can be orphaned
            statement = statement.where(Node.type == NodeType.DIMENSION)
            # Find dimensions that have no DimensionLink pointing to them
            linked_dimension_subquery = (
                select(DimensionLink.dimension_id).distinct().subquery()
            )
            statement = statement.where(
                ~Node.id.in_(select(linked_dimension_subquery)),
            )

        # Filter by custom_metadata predicates (JSONB column on NodeRevision)
        if custom_metadata_filters:
            if not join_revision:
                statement = statement.join(NodeRevisionAlias, Node.current)
                join_revision = True
            for f in custom_metadata_filters:
                statement = statement.where(
                    custom_metadata_clause(NodeRevisionAlias.custom_metadata, f),
                )

        # Always ensure only nodes with valid current revisions are returned
        # This prevents GraphQL errors when current is non-nullable
        if not join_revision:
            statement = statement.join(NodeRevisionAlias, Node.current)
            join_revision = True

        return statement, NodeRevisionAlias, search_score_expr, order_by

    @staticmethod
    def _cursor_filter(
        cursor: NodeCursor,
        order_by: Any,
        ascending: bool,
        backward: bool = False,
    ):
        """
        Keyset filter for rows at or after ``cursor`` (at or before it when
        ``backward``), inclusive of the cursor row, in the order ``order_by`` then
        ``created_at`` DESC, ``id`` DESC. NULLs sort as the largest value: last
        ascending, first descending (Postgres default), matching ``find_by``.
        """
        # A SQL row comparison: a plain Python tuple comparison would only compare
        # ``created_at`` and silently drop the ``id`` tie-break.
        cursor_tie = sa.tuple_(cursor.created_at, cursor.id)
        in_tie_order = (
            sa.tuple_(Node.created_at, Node.id) >= cursor_tie
            if backward
            else sa.tuple_(Node.created_at, Node.id) <= cursor_tie
        )
        if cursor.sort_by is None:
            # Cursor from before sort-aware paging: default created_at DESC order.
            return in_tie_order

        if cursor.sort_by != order_by.key:
            raise DJInvalidInputException(
                f"Cursor was issued for sorting by '{cursor.sort_by}' but the "
                f"request sorts by '{order_by.key}'. Restart from the first page "
                "when changing the sort.",
            )
        value = decode_sort_value(cursor.sort_value, order_by)
        # Moving ascending forward, or descending backward, heads toward larger values.
        toward_larger = ascending != backward
        if value is None:
            # On a NULL (the largest value): nothing is larger; everything else is smaller.
            same = and_(order_by.is_(None), in_tie_order)
            return same if toward_larger else sa.or_(order_by.is_not(None), same)

        same = and_(order_by == value, in_tie_order)
        if toward_larger:
            return sa.or_(order_by > value, order_by.is_(None), same)
        return sa.or_(order_by < value, same)

    @classmethod
    async def find_by(
        cls,
        session: AsyncSession,
        names: list[str] | None = None,
        fragment: str | None = None,
        node_types: list[NodeType] | None = None,
        tags: list[str] | None = None,
        edited_by: str | None = None,
        namespace: str | None = None,
        limit: int | None = 100,
        before: str | None = None,
        after: str | None = None,
        order_by: MappedColumn | None = None,
        ascending: bool = False,
        options: list[ExecutableOption] | None = None,
        mode: NodeMode | None = None,
        owned_by: list[str] | None = None,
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
        default_branch_only: bool = False,
    ) -> list[Node]:
        """
        Finds a list of nodes by prefix. A ``search`` ranks the first page by
        similarity unless ``rank_search`` is False; paginated callers turn it off
        so every page follows ``order_by``.
        """
        if not order_by:
            order_by = Node.created_at

        (
            statement,
            _,
            search_score_expr,
            order_by,
        ) = await cls._build_filtered_node_statement(
            session,
            names=names,
            fragment=fragment,
            node_types=node_types,
            tags=tags,
            edited_by=edited_by,
            namespace=namespace,
            mode=mode,
            owned_by=owned_by,
            missing_description=missing_description,
            missing_owner=missing_owner,
            dimensions=dimensions,
            tables=tables,
            statuses=statuses,
            has_materialization=has_materialization,
            orphaned_dimension=orphaned_dimension,
            search=search,
            order_by=order_by,
            custom_metadata_filters=custom_metadata_filters,
            default_branch_only=default_branch_only,
        )
        if statement is None:
            return []

        if after:
            cursor = NodeCursor.decode(after)
            # Same ordering as the first page, so the cursor's position in the
            # sort is the position the page boundary was cut at.
            statement = statement.where(
                cls._cursor_filter(cursor, order_by, ascending),
            ).order_by(
                order_by.asc() if ascending else order_by.desc(),
                Node.created_at.desc(),
                Node.id.desc(),
            )
        elif before:
            cursor = NodeCursor.decode(before)
            # The first page's order reversed, so the rows nearest the cursor
            # come first; they are flipped back below.
            statement = statement.where(
                cls._cursor_filter(cursor, order_by, ascending, backward=True),
            ).order_by(
                order_by.desc() if ascending else order_by.asc(),
                Node.created_at.asc(),
                Node.id.asc(),
            )
        elif search_score_expr is not None and rank_search:
            statement = statement.order_by(
                search_score_expr.desc(),
                Node.created_at.desc(),
                Node.id.desc(),
            )
        else:
            statement = statement.order_by(
                order_by.asc() if ascending else order_by.desc(),
                Node.created_at.desc(),
                Node.id.desc(),
            )

        limit = limit if limit and limit > 0 else 100
        statement = statement.limit(limit)
        result = await execute_with_retry(session, statement.options(*(options or [])))
        nodes = result.unique().scalars().all()

        # Reverse for backward pagination
        if before:
            nodes.reverse()
        return nodes

    @classmethod
    async def count_by(
        cls,
        session: AsyncSession,
        names: list[str] | None = None,
        fragment: str | None = None,
        node_types: list[NodeType] | None = None,
        tags: list[str] | None = None,
        edited_by: str | None = None,
        namespace: str | None = None,
        mode: NodeMode | None = None,
        owned_by: list[str] | None = None,
        missing_description: bool = False,
        missing_owner: bool = False,
        dimensions: list[str] | None = None,
        tables: list[str] | None = None,
        statuses: list[NodeStatus] | None = None,
        has_materialization: bool = False,
        orphaned_dimension: bool = False,
        search: str | None = None,
        custom_metadata_filters: list[CustomMetadataFilter] | None = None,
        default_branch_only: bool = False,
    ) -> int:
        """
        Count nodes that match the same filters as ``find_by``, ignoring
        pagination / order. Used to populate ``totalCount`` on connections.
        """
        statement, _, _, _ = await cls._build_filtered_node_statement(
            session,
            names=names,
            fragment=fragment,
            node_types=node_types,
            tags=tags,
            edited_by=edited_by,
            namespace=namespace,
            mode=mode,
            owned_by=owned_by,
            missing_description=missing_description,
            missing_owner=missing_owner,
            dimensions=dimensions,
            tables=tables,
            statuses=statuses,
            has_materialization=has_materialization,
            orphaned_dimension=orphaned_dimension,
            search=search,
            custom_metadata_filters=custom_metadata_filters,
            default_branch_only=default_branch_only,
        )
        if statement is None:
            return 0
        # Every filter above uses exists()/IN(subquery)/1:1 joins, so no row is
        # duplicated — COUNT(*) is equivalent to COUNT(DISTINCT id) and avoids the
        # sort/hash the DISTINCT would force (which scales badly on large tables).
        count_stmt = statement.with_only_columns(func.count()).order_by(None)
        result = await session.execute(count_stmt)
        return int(result.scalar() or 0)

    @classmethod
    async def count_grouped(
        cls,
        session: AsyncSession,
        group_by: Any,
        namespace: str | None = None,
        node_types: list[NodeType] | None = None,
        tags: list[str] | None = None,
        edited_by: str | None = None,
        mode: NodeMode | None = None,
        owned_by: list[str] | None = None,
        missing_description: bool = False,
        missing_owner: bool = False,
        dimensions: list[str] | None = None,
        tables: list[str] | None = None,
        statuses: list[NodeStatus] | None = None,
        has_materialization: bool = False,
        orphaned_dimension: bool = False,
        search: str | None = None,
    ) -> dict[Any, int]:
        """
        Count matching nodes grouped by the ``group_by`` column in a single query,
        rather than one count per value. Returns a ``{value: count}`` mapping
        (values with zero matches are omitted).
        """
        statement, _, _, _ = await cls._build_filtered_node_statement(
            session,
            node_types=node_types,
            tags=tags,
            edited_by=edited_by,
            namespace=namespace,
            mode=mode,
            owned_by=owned_by,
            missing_description=missing_description,
            missing_owner=missing_owner,
            dimensions=dimensions,
            tables=tables,
            statuses=statuses,
            has_materialization=has_materialization,
            orphaned_dimension=orphaned_dimension,
            search=search,
        )
        if statement is None:  # pragma: no cover - only when a filter excludes all
            return {}
        grouped_stmt = (
            statement.with_only_columns(group_by, func.count())
            .order_by(None)
            .group_by(group_by)
        )
        result = await session.execute(grouped_stmt)
        return {row[0]: int(row[1]) for row in result.all()}

    @classmethod
    async def _resolve_dimension_filter(
        cls,
        session: AsyncSession,
        dimensions: list[str],
        node_types: list[NodeType] | None,
    ) -> list[str] | None:
        """
        Resolve dimension inputs to matching node names.

        Accepts both dimension node names (e.g., "default.hard_hat") and
        dimension attributes (e.g., "default.hard_hat.city").

        Returns None if any dimension input cannot be resolved (no matches possible).
        """
        from datajunction_server.sql.dag import get_nodes_with_common_dimensions

        # Build candidates: each input + its parent (before last dot)
        candidates = set()
        input_to_candidates = {d: [d] for d in dimensions}
        for dim in dimensions:
            candidates.add(dim)
            if SEPARATOR in dim:  # pragma: no branch
                parent = dim.rsplit(SEPARATOR, 1)[0]
                input_to_candidates[dim].append(parent)
                candidates.add(parent)

        # Find existing nodes among candidates
        result = await session.execute(
            select(Node.name).where(
                Node.name.in_(candidates),
                is_(Node.deactivated_at, None),
            ),
        )
        existing_names = {row[0] for row in result.all()}

        # Resolve each input to first matching candidate
        resolved_names = []
        for dim in dimensions:
            resolved = next(
                (c for c in input_to_candidates[dim] if c in existing_names),
                None,
            )
            if not resolved:
                return None  # Dimension not found, no matches possible
            if resolved not in resolved_names:  # pragma: no cover
                resolved_names.append(resolved)

        dim_nodes = await cls.get_by_names(
            session,
            resolved_names,
            include_inactive=False,
        )
        result = await get_nodes_with_common_dimensions(session, dim_nodes, node_types)
        return [n.name for n in result]


class CompressedPickleType(TypeDecorator):
    """
    A SQLAlchemy type for storing zlib-compressed pickled objects.
    """

    impl = LargeBinary
    python_type = object

    def __init__(self, *args, protocol=pickle.HIGHEST_PROTOCOL, **kwargs):
        super().__init__(*args, **kwargs)
        self.protocol = protocol

    def process_bind_param(self, value, dialect):
        """
        Serialize and compress the Python object before storing it in the database.
        """
        if value is None:
            return None
        return zlib.compress(  # pragma: no cover
            pickle.dumps(value, protocol=self.protocol),
        )

    def process_result_value(self, value, dialect):
        """
        Decompress and deserialize the stored value into a Python object.
        """
        if value is None:
            return None
        try:  # pragma: no cover
            return pickle.loads(zlib.decompress(value))  # pragma: no cover
        except TypeError:  # pragma: no cover
            return None

    def process_literal_param(self, value, dialect):
        """Convert the value to a literal for SQL statements."""
        if value is not None:  # pragma: no cover
            # Convert the value to a compressed and pickled representation
            compressed_value = zlib.compress(pickle.dumps(value))
            return compressed_value.hex()  # Convert binary to a safe literal format
        return None  # pragma: no cover


class NodeRevision(
    Base,
):
    """
    A node revision.
    """

    __tablename__ = "noderevision"
    __table_args__ = (
        UniqueConstraint("version", "node_id"),
        Index("ix_noderevision_node_id", "node_id"),
        # Backs the ``tables`` filter, which matches on lower(table) and
        # lower(schema_); ``table`` leads so bare-table lookups use it too.
        Index(
            "ix_noderevision_table",
            sa.text('lower("table")'),
            sa.text("lower(schema_)"),
            "catalog_id",
        ),
        Index(
            "ix_noderevision_display_name",
            "display_name",
            postgresql_using="gin",
            postgresql_ops={"display_name": "gin_trgm_ops"},
        ),
        Index(
            "ix_noderevision_name_trgm",
            "name",
            postgresql_using="gin",
            postgresql_ops={"name": "gin_trgm_ops"},
        ),
        Index(
            "ix_noderevision_description_trgm",
            "description",
            postgresql_using="gin",
            postgresql_ops={"description": "gin_trgm_ops"},
        ),
        Index(
            "ix_noderevision_custom_metadata_gin",
            "custom_metadata",
            postgresql_using="gin",
            postgresql_ops={"custom_metadata": "jsonb_path_ops"},
        ),
    )

    id: Mapped[int] = mapped_column(
        sa.BigInteger().with_variant(sa.Integer, "sqlite"),
        primary_key=True,
    )

    name: Mapped[str] = mapped_column(unique=False)

    display_name: Mapped[str | None] = mapped_column(
        String,
        insert_default=lambda context: labelize(context.current_parameters.get("name")),
    )
    type: Mapped[NodeType] = mapped_column(Enum(NodeType))
    description: Mapped[str] = mapped_column(String, default="")
    created_by_id: int = SqlalchemyColumn(
        Integer,
        ForeignKey("users.id"),
        nullable=False,
    )
    created_by: Mapped[User] = relationship(
        "User",
        back_populates="created_node_revisions",
        foreign_keys=[created_by_id],
        lazy="selectin",
    )
    query: Mapped[str | None] = mapped_column(String)
    mode: Mapped[NodeMode] = mapped_column(
        Enum(NodeMode),
        default=NodeMode.PUBLISHED,
    )

    version: Mapped[str | None] = mapped_column(
        String,
        default=str(DEFAULT_DRAFT_VERSION),
    )
    node_id: Mapped[int] = mapped_column(
        ForeignKey("node.id", name="fk_noderevision_node_id_node", ondelete="CASCADE"),
    )
    node: Mapped[Node] = relationship(
        "Node",
        back_populates="revisions",
        foreign_keys=[node_id],
        lazy="selectin",
    )
    catalog_id: Mapped[int | None] = mapped_column(
        ForeignKey("catalog.id", name="fk_noderevision_catalog_id_catalog"),
    )
    catalog: Mapped[Catalog | None] = relationship(
        "Catalog",
        back_populates="node_revisions",
        lazy="joined",
    )
    schema_: Mapped[str | None] = mapped_column(String, default=None)
    table: Mapped[str | None] = mapped_column(String, default=None)

    # Dimensions (or parent columns) that are required for grouping when
    # using the metric. An owned association-object list (not a plain
    # many-to-many): each row stores the authored reference verbatim, see
    # `RequiredDimension`.
    required_dimensions: Mapped[list[RequiredDimension]] = relationship(
        back_populates="metric",
        foreign_keys="RequiredDimension.metric_id",
        cascade="all, delete-orphan",
    )

    @property
    def required_dimensions_refs(self) -> list[str]:
        """
        Authored `required_dimensions` references, verbatim and sorted.
        Shared by export (`to_spec`) and the metric API response so both
        read the same source of truth instead of reconstructing the string.
        """
        return sorted(rd.ref for rd in self.required_dimensions)

    metric_metadata_id: Mapped[int | None] = mapped_column(
        ForeignKey(
            "metricmetadata.id",
            name="fk_noderevision_metric_metadata_id_metricmetadata",
        ),
    )
    metric_metadata: Mapped[MetricMetadata | None] = relationship(
        primaryjoin="NodeRevision.metric_metadata_id==MetricMetadata.id",
        cascade="all, delete",
        uselist=False,
    )

    # Omitted means the query grain; `[]` means the global grain.
    fixed_grain: Mapped[list[str] | None] = mapped_column(
        JSON,
        nullable=True,
        default=None,
    )

    # Declares how a metric should roll up across dimensions.
    # Stored as JSON here and validated at the API/deployment boundaries.
    reaggregate: Mapped[dict[str, Any] | None] = mapped_column(
        JSON,
        nullable=True,
        default=None,
    )

    # Dimension attributes a query must filter. Entries are validated by
    # FilterRequirement at the API and deployment boundaries.
    required_filters: Mapped[list[dict[str, Any]] | None] = mapped_column(
        JSON,
        nullable=True,
        default=None,
    )

    # Same shape as required_filters; a missing filter only warns.
    recommended_filters: Mapped[list[dict[str, Any]] | None] = mapped_column(
        JSON,
        nullable=True,
        default=None,
    )

    # Filters that are always applied when generating SQL for a cube node
    cube_filters: Mapped[list[str] | None] = mapped_column(
        JSON,
        nullable=True,
        default=None,
    )

    # A list of metric columns and dimension columns, only used by cube nodes
    cube_elements: Mapped[list[Column]] = relationship(
        secondary="cube",
        primaryjoin="NodeRevision.id==CubeRelationship.cube_id",
        secondaryjoin="Column.id==CubeRelationship.cube_element_id",
        # No lazy strategy - control via options (selectinload or noload)
        order_by="Column.order",
    )

    status: Mapped[NodeStatus] = mapped_column(
        Enum(NodeStatus),
        default=NodeStatus.INVALID,
    )
    updated_at: Mapped[UTCDatetime] = mapped_column(
        DateTime(timezone=True),
        insert_default=partial(datetime.now, UTC),
    )

    parents: Mapped[list[Node]] = relationship(
        back_populates="children",
        secondary="noderelationship",
        primaryjoin="NodeRevision.id==NodeRelationship.child_id",
        secondaryjoin="Node.id==NodeRelationship.parent_id",
    )

    missing_parents: Mapped[list[MissingParent]] = relationship(
        secondary="nodemissingparents",
        primaryjoin="NodeRevision.id==NodeMissingParents.referencing_node_id",
        secondaryjoin="MissingParent.id==NodeMissingParents.missing_parent_id",
        # Don't cascade delete MissingParents - they may be referenced by other nodes
        # Only delete the association (join table entry) when NodeRevision is deleted
    )

    columns: Mapped[list[Column]] = relationship(
        "Column",
        back_populates="node_revision",
        cascade="all, delete-orphan",
        order_by="Column.order",
    )

    dimension_links: Mapped[list[DimensionLink]] = relationship(
        back_populates="node_revision",
        cascade="all, delete",
        order_by="DimensionLink.id",
    )

    # The availability of materialized data needs to be stored on the NodeRevision
    # level in order to support pinned versions, where a node owner wants to pin
    # to a particular upstream node version.
    availability: Mapped[AvailabilityState | None] = relationship(
        secondary="nodeavailabilitystate",
        primaryjoin="NodeRevision.id==NodeAvailabilityState.node_id",
        secondaryjoin="AvailabilityState.id==NodeAvailabilityState.availability_id",
        cascade="all, delete",
        uselist=False,
    )

    # Nodes of type SOURCE will not have this property as their materialization
    # is not managed as a part of this service
    materializations: Mapped[list[Materialization]] = relationship(
        back_populates="node_revision",
        cascade="all, delete-orphan",
        order_by="Materialization.name",
    )

    @property
    def druid_cluster(self) -> str:
        """Cluster configured on an active materialization of this revision."""
        for materialization in sorted(
            self.materializations or [],
            key=lambda mat: mat.name,
        ):
            if materialization.deactivated_at is not None:
                continue
            platform = (materialization.config or {}).get("platform") or {}
            if platform.get("druid_cluster"):
                return platform["druid_cluster"]
        return DEFAULT_DRUID_CLUSTER

    lineage: Mapped[list[dict] | None] = mapped_column(
        JSON,
        default=[],
    )

    query_ast: Mapped[CompressedPickleType | None] = mapped_column(
        CompressedPickleType,
        default=None,
    )

    custom_metadata: Mapped[dict | None] = mapped_column(
        JSON().with_variant(JSONB(), "postgresql"),
        default=None,
    )

    # Measures
    frozen_measures: Mapped[list[FrozenMeasure]] = relationship(
        secondary="node_revision_frozen_measures",
        back_populates="used_by_node_revisions",
        passive_deletes=True,
    )
    derived_expression: Mapped[str | None]

    def __hash__(self) -> int:
        return hash(self.id)

    def primary_key(self) -> list[Column]:
        """
        Returns the primary key columns of this node.
        """
        primary_key_columns = []
        for col in self.columns:
            if col.has_primary_key_attribute():
                primary_key_columns.append(col)
        return primary_key_columns

    @classmethod
    def default_load_options(cls):
        """
        Default options when loading a node
        """
        from datajunction_server.database.dimensionlink import DimensionLink

        return (
            selectinload(NodeRevision.columns).options(
                joinedload(Column.attributes).joinedload(
                    ColumnAttribute.attribute_type,
                ),
                joinedload(Column.dimension).options(
                    noload(Node.created_by),
                ),
                joinedload(Column.partition),
            ),
            joinedload(NodeRevision.catalog),
            selectinload(NodeRevision.parents).options(
                selectinload(Node.current).options(
                    noload(NodeRevision.created_by),
                ),
                noload(Node.created_by),
            ),
            selectinload(NodeRevision.materializations),
            selectinload(NodeRevision.metric_metadata),
            selectinload(NodeRevision.availability),
            selectinload(NodeRevision.dimension_links).options(
                joinedload(DimensionLink.dimension).options(
                    selectinload(Node.current).options(
                        noload(NodeRevision.created_by),
                    ),
                    noload(Node.created_by),
                ),
                joinedload(DimensionLink.node_revision),
            ),
            # `.dimension` is a `lazy="joined"` relationship on RequiredDimension,
            # so it's already eager-loaded as part of this selectinload.
            selectinload(NodeRevision.required_dimensions),
            selectinload(NodeRevision.availability),
            # Load created_by for API responses (but noload in /sql/ endpoint's custom options)
            selectinload(NodeRevision.created_by),
        )

    @classmethod
    def output_load_options(cls):
        """
        Options for loading a revision only to serialize it as ``NodeOutput``.

        Loads what the output reads and nothing else. Parents and dimension-link
        targets are read by name only, so their current revisions and tags are not
        loaded and raise if touched; required dimensions are not part of the
        output. ``created_by`` is joined into the revision query, so this profile
        must not be used on a locking (``FOR UPDATE``) read.
        """
        from datajunction_server.database.dimensionlink import DimensionLink

        name_only = (
            raiseload(Node.current),
            raiseload(Node.tags),
            noload(Node.created_by),
        )
        return (
            selectinload(NodeRevision.columns).options(
                joinedload(Column.attributes).joinedload(
                    ColumnAttribute.attribute_type,
                ),
                joinedload(Column.dimension).options(*name_only),
                joinedload(Column.partition),
            ),
            joinedload(NodeRevision.catalog),
            selectinload(NodeRevision.parents).options(*name_only),
            selectinload(NodeRevision.materializations),
            selectinload(NodeRevision.metric_metadata),
            selectinload(NodeRevision.availability),
            selectinload(NodeRevision.dimension_links).options(
                joinedload(DimensionLink.dimension).options(*name_only),
                joinedload(DimensionLink.node_revision),
            ),
            joinedload(NodeRevision.created_by),
        )

    @classmethod
    def cube_load_options(cls):
        """
        Default options when loading a cube node
        """
        return (
            *cls.default_load_options(),
            selectinload(NodeRevision.cube_elements)
            .selectinload(Column.node_revision)
            .options(
                selectinload(NodeRevision.node),
            ),
        )

    @classmethod
    def export_load_options(cls):
        """
        Slim load options for export/copy paths (to_spec only).

        Omits materializations, availability, and created_by — none are used by
        to_spec — saving ~4 SELECT round-trips vs default_load_options.
        Also includes cube_elements for cube node specs.
        """
        from datajunction_server.database.dimensionlink import DimensionLink

        return (
            selectinload(NodeRevision.columns).options(
                joinedload(Column.attributes).joinedload(
                    ColumnAttribute.attribute_type,
                ),
                joinedload(Column.dimension).options(
                    noload(Node.created_by),
                ),
                joinedload(Column.partition),
            ),
            joinedload(NodeRevision.catalog),
            selectinload(NodeRevision.parents).options(
                selectinload(Node.current).options(
                    noload(NodeRevision.created_by),
                ),
                noload(Node.created_by),
            ),
            selectinload(NodeRevision.metric_metadata),
            selectinload(NodeRevision.dimension_links).options(
                joinedload(DimensionLink.dimension).options(
                    selectinload(Node.current).options(
                        noload(NodeRevision.created_by),
                    ),
                    noload(Node.created_by),
                ),
                joinedload(DimensionLink.node_revision),
            ),
            # to_spec reads `.required_dimensions_refs`, which only needs `.ref`;
            # `.dimension` is `lazy="joined"` so it's eager-loaded here too.
            selectinload(NodeRevision.required_dimensions),
            selectinload(NodeRevision.cube_elements)
            .selectinload(Column.node_revision)
            .options(
                selectinload(NodeRevision.node),
            ),
        )

    @staticmethod
    def metric_alias_ast(query: str, name: str):
        """
        Parse a metric query and reassign its projection alias to the
        node's name. Callers that only need the AST (not re-serialized
        SQL text) should use this directly to skip a redundant re-parse.
        """
        from datajunction_server.sql.parsing.cache import parse_cached

        return NodeRevision.alias_metric_tree(parse_cached(query), name)

    @staticmethod
    def alias_metric_tree(tree, name: str):
        """Reassigns the first projection's alias to the node's name, in place."""
        from datajunction_server.sql.parsing import ast

        projection_0 = tree.select.projection[0]
        tree.select.projection[0] = projection_0.set_alias(
            ast.Name(amenable_name(name)),
        )
        return tree

    @staticmethod
    def format_metric_alias(query: str, name: str) -> str:
        """
        Return a metric query with the metric aliases reassigned to
        have the same name as the node, if they aren't already matching.
        """
        return str(NodeRevision.metric_alias_ast(query, name))

    @classmethod
    async def get_by_id(
        cls,
        session: AsyncSession,
        node_revision_id: int,
        options: list[ExecutableOption] | None = None,
    ) -> NodeRevision | None:
        """
        Get a node revision by id
        """
        statement = select(NodeRevision).where(NodeRevision.id == node_revision_id)
        if options:  # pragma: no cover
            statement = statement.options(*options)
        result = await session.execute(statement)
        node_revision = result.unique().scalar_one_or_none()
        return node_revision

    def check_metric(self):
        """
        Check if the Node defines a metric.

        The Node SQL query should have a single expression in its
        projections and it should be an aggregation function.
        """
        from datajunction_server.internal.validation import validate_metric_query
        from datajunction_server.sql.parsing.backends.antlr4 import parse

        tree = parse(self.query)
        return validate_metric_query(tree, self.name)

    @property
    def is_derived_metric(self) -> bool:
        """
        Check if this metric references other metrics (making it a derived metric).
        A derived metric is a metric whose parent(s) include other metric nodes.
        """
        if self.type != NodeType.METRIC:
            return False
        return any(parent.type == NodeType.METRIC for parent in self.parents)

    @property
    def is_measure(self) -> bool:
        """
        Whether this metric is a "measure": its query is a single aggregation
        that decomposes into exactly one storable, re-aggregatable component
        (e.g. ``SUM(x)``, ``COUNT(x)``, ``MIN(x)``, ``COUNT(DISTINCT x)``), and
        it does not reference other metrics.

        Aggregations that decompose into multiple components are NOT measures:
        ``AVG(x)`` is stored as separate ``SUM`` and ``COUNT`` components (and
        recombined as ``SUM(sum)/SUM(count)``), so it cannot map to a single
        column — it must be modelled as a derived metric over its own ``SUM``
        and ``COUNT`` measures. Cross-measure arithmetic (``SUM(x)/COUNT(y)``,
        ``1.5 * SUM(x)``) and non-decomposable aggregations (``MAX_BY``) are not
        measures either.

        Only measures can be mapped 1:1 to a column in an externally-built
        pre-aggregation table.
        """
        if self.type != NodeType.METRIC:
            return False
        if self.is_derived_metric:
            return False
        from datajunction_server.sql.decompose import get_decomposition
        from datajunction_server.sql.parsing import ast
        from datajunction_server.sql.parsing.backends.antlr4 import parse

        projections = parse(self.query).select.projection
        if len(projections) != 1:
            return False
        # Strip a trailing ``AS name`` alias to reach the underlying expression.
        projection = projections[0]
        expression = (
            projection.child if isinstance(projection, ast.Alias) else projection
        )
        if not (isinstance(expression, ast.Function) and expression.is_aggregation()):
            return False
        # A measure maps 1:1 to a single stored column, so its aggregation must
        # decompose into exactly one component (SUM/COUNT/MIN/MAX/COUNT DISTINCT).
        decomposition = get_decomposition(expression.function())
        return decomposition is not None and len(decomposition.components) == 1

    @property
    def metric_parents(self) -> list[Node]:
        """
        Get the list of parent nodes that are metrics.
        """
        return [parent for parent in self.parents if parent.type == NodeType.METRIC]

    @property
    def non_metric_parents(self) -> list[Node]:
        """
        Get the list of parent nodes that are not metrics.
        """
        return [parent for parent in self.parents if parent.type != NodeType.METRIC]

    def extra_validation(self) -> None:
        """
        Extra validation for node data.
        """
        if self.type in {NodeType.TRANSFORM, NodeType.METRIC, NodeType.DIMENSION}:
            if not self.query:
                raise DJInvalidInputException(
                    f"Node {self.name} of type {self.type} needs a query",
                )

        if self.type != NodeType.METRIC and self.required_dimensions:
            raise DJInvalidInputException(
                f"Node {self.name} of type {self.type} cannot have "
                "bound dimensions which are only for metrics.",
            )

        if self.type != NodeType.METRIC and self.fixed_grain is not None:
            raise DJInvalidInputException(
                f"Node {self.name} of type {self.type} cannot have "
                "a fixed_grain, which is only for metrics.",
            )

        if self.type != NodeType.METRIC and self.reaggregate:
            raise DJInvalidInputException(
                f"Node {self.name} of type {self.type} cannot have "
                "reaggregate settings which are only for metrics.",
            )

        if self.type != NodeType.METRIC and (
            self.required_filters is not None or self.recommended_filters is not None
        ):
            raise DJInvalidInputException(
                f"Node {self.name} of type {self.type} cannot have "
                "filter requirements, which are only for metrics.",
            )

        if self.type == NodeType.METRIC:
            self.check_metric()

        if self.type == NodeType.CUBE and not self.cube_elements:
            raise DJInvalidInputException(
                f"Node {self.name} of type cube node needs cube elements",
            )

    def copy_dimension_links_from_revision(self, old_revision: NodeRevision):
        """
        Copy dimension links and attributes from another node revision if the column names match
        """
        old_columns_mapping = {col.name: col for col in old_revision.columns}
        for col in self.columns:
            if col.name in old_columns_mapping:
                col.dimension_id = old_columns_mapping[col.name].dimension_id
                col.attributes = old_columns_mapping[col.name].attributes or []
        return self

    model_config = ConfigDict(extra="allow")

    def has_available_materialization(self, build_criteria: BuildCriteria) -> bool:
        """
        Has a materialization available
        """
        return (
            self.availability is not None  # pragma: no cover
            and self.availability.is_available(
                criteria=build_criteria,
            )
        )

    def ordering(self) -> dict[str, int]:
        """
        Column ordering
        """
        return {
            (
                col.cube_element_name
                if self.type == NodeType.CUBE
                else col.name.replace("_DOT_", SEPARATOR)
            ): (col.order or idx)
            for idx, col in enumerate(self.columns)
        }

    def cube_elements_with_nodes(self) -> list[tuple[Column, NodeRevision | None]]:
        """
        Cube elements along with their nodes
        """
        return [(element, element.node_revision) for element in self.cube_elements]

    def metric_node_revisions(self) -> list[NodeRevision | None]:
        """
        Cube elements along with their nodes
        """
        node_revisions = [element.node_revision for element in self.cube_elements]
        return [rev for rev in node_revisions if rev.type == NodeType.METRIC]

    def cube_metrics(self) -> list[Node]:
        """
        Cube node's metrics
        """
        if self.type != NodeType.CUBE:
            return []  # pragma: no cover
        ordering = {
            col.cube_element_name: (col.order or idx)
            for idx, col in enumerate(self.columns)
        }
        return sorted(
            [
                node_revision.node  # type: ignore
                for element, node_revision in self.cube_elements_with_nodes()
                if node_revision
                and node_revision.node
                and node_revision.type == NodeType.METRIC
            ],
            key=lambda x: ordering[x.name],
        )

    def cube_dimensions(self) -> list[str]:
        """
        Cube node's dimension attributes
        """
        if self.type != NodeType.CUBE:
            return []  # pragma: no cover
        # Build set of metric node names to exclude from dimensions
        # For metrics, cube columns use the full node name (e.g., "demo.metrics.total_thumbs")
        cube_metrics = {
            node.name: node
            for elem, node in self.cube_elements_with_nodes()
            if node and node.type == NodeType.METRIC  # type: ignore
        }
        res = [
            element.cube_element_name
            for element in self.columns
            if not cube_metrics.get(element.name)
        ]
        return res

    @hybrid_property
    def cube_node_metrics(self) -> list[str]:
        """
        Cube node's metrics
        """
        return [metric.name for metric in self.cube_metrics()]

    @hybrid_property
    def cube_node_dimensions(self) -> list[str]:
        """
        Cube node's dimension attributes
        """
        return self.cube_dimensions()

    def temporal_partition_columns(self) -> list[Column]:
        """
        The node's temporal partition columns, if any
        """
        return [
            col
            for col in self.columns
            if col.partition and col.partition.type_ == PartitionType.TEMPORAL
        ]

    def categorical_partition_columns(self) -> list[Column]:
        """
        The node's categorical partition columns, if any
        """
        return [
            col
            for col in self.columns
            if col.partition and col.partition.type_ == PartitionType.CATEGORICAL
        ]

    def dimensions_to_columns_map(self):
        """
        A mapping between each of the dimension attributes linked to this node to the columns
        that they're linked to.
        """
        return {  # pragma: no cover
            left.identifier(): right
            for link in self.dimension_links
            for left, right in link.foreign_key_mapping().items()
        }

    def __deepcopy__(self, memo):
        """
        Note: We should not use copy or deepcopy to copy any SQLAlchemy objects.
        This is implemented here to make copying of AST structures easier, but does
        not actually copy anything
        """
        return

    def _find_cube_by_statement(
        name: str | None = None,
        version: str | None = None,
        catalog: str | None = None,
        page: int = 1,
        page_size: int = 10,
    ):
        from datajunction_server.database.measure import FrozenMeasure

        if not version or version == "latest":
            version_condition = NodeRevision.version == Node.current_version
        else:
            version_condition = NodeRevision.version == version

        statement = (
            select(NodeRevision)
            .select_from(Node)
            .where(and_(is_(Node.deactivated_at, None), Node.type == NodeType.CUBE))
            .join(
                NodeRevision,
                (NodeRevision.name == Node.name) & (version_condition),
            )
            .options(
                selectinload(NodeRevision.columns),
                selectinload(  # Ensure availability is loaded for filtering
                    NodeRevision.availability,
                ),
                selectinload(NodeRevision.materializations).selectinload(
                    Materialization.backfills,
                ),
                selectinload(NodeRevision.cube_elements)
                .selectinload(Column.node_revision)
                .options(
                    joinedload(NodeRevision.node),
                    selectinload(NodeRevision.frozen_measures).options(
                        selectinload(FrozenMeasure.upstream_revision),
                    ),
                ),
                selectinload(NodeRevision.node).options(selectinload(Node.tags)),
            )
        )
        if name:
            statement = statement.where(Node.name == name)
        else:
            statement = statement.order_by(desc(NodeRevision.updated_at))
        if catalog:
            statement = statement.join(
                AvailabilityState,
                NodeRevision.availability,
            ).where(
                AvailabilityState.catalog == catalog,
            )
        offset = (page - 1) * page_size
        statement = statement.offset(offset).limit(page_size)
        return statement

    @classmethod
    async def get_cube_revision(
        cls,
        session: AsyncSession,
        name: str,
        version: str | None = None,
    ) -> NodeRevision | None:
        """
        Get a cube by name
        """
        statement = NodeRevision._find_cube_by_statement(name=name, version=version)
        result = await session.execute(statement)
        return result.unique().scalar_one_or_none()

    @classmethod
    async def get_cube_revisions(
        cls,
        session: AsyncSession,
        catalog: str | None = None,
        page: int = 1,
        page_size: int = 10,
    ) -> list[NodeRevision]:
        """
        Returns cube revision metadata for the latest version of all cubes, with pagination.
        Optionally filters by the catalog in which the cube is available.
        """
        statement = NodeRevision._find_cube_by_statement(
            catalog=catalog,
            page=page,
            page_size=page_size,
        )
        result = await session.execute(statement)
        return result.unique().scalars().all()
