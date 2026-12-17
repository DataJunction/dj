"""
A selection-set-driven SQL planner for ``findNodesPaginated``.

The SQL issued is a pure function of the selection set: one main statement that
selects only the requested columns (to-one fields are joins), plus one keyed
statement per to-many field (``WHERE parent_key = ANY(:page_ids)``), nested
recursively. Rows are returned as plain objects, never ORM entities, so lazy
loads and shared-session partial loads cannot happen.

The SQL planner declines (returns ``None``) for anything it does not declare, and
the caller falls back to the existing ORM path unchanged.
"""

import logging
import time
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any
from collections.abc import Callable

import sqlalchemy as sa
from sqlalchemy import BigInteger
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.sql import Select
from strawberry.types import Info
from strawberry.types.nodes import FragmentSpread, InlineFragment

from datajunction_server.api.graphql.flags import count, sql_planner_enabled, timer
from datajunction_server.api.graphql.utils import (
    _merge_fields,
    convert_camel_case,
    resolver_session,
)
from datajunction_server.database.attributetype import AttributeType
from datajunction_server.database.availabilitystate import (
    AvailabilityState,
    NodeAvailabilityState,
)
from datajunction_server.database.catalog import Catalog
from datajunction_server.database.dimensionlink import DimensionLink
from datajunction_server.database.node import (
    Column,
    ColumnAttribute,
    CubeRelationship,
    Node,
    NodeRevision,
    _name_in,
)
from datajunction_server.database.nodeowner import NodeOwner
from datajunction_server.database.tag import Tag, TagNodeRelationship
from datajunction_server.database.user import User
from datajunction_server.models.node import NodeCursor, NodeType
from datajunction_server.utils import execute_with_retry

logger = logging.getLogger(__name__)


class Decline(Exception):
    """
    Raised when a request is not supported. ``reason`` is a small fixed set of
    codes safe to use as a metric tag; ``detail`` is for logs.
    """

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason


class PlannedRow(SimpleNamespace):
    """A plain row object handed to the existing resolvers instead of an ORM entity."""


# --- Declarations: how each GraphQL field is fetched ---------------------------


@dataclass(frozen=True)
class ToOne:
    """Fetched by joining ``target`` into the parent statement."""

    target: Any
    on: Any
    type: "FieldType"
    outer: bool = True
    where: tuple = ()
    # Joined whenever the parent is selected: it filters rows, not only fills a field.
    required: bool = False


@dataclass(frozen=True)
class ToMany:
    """Fetched by a separate query keyed on the parent's id."""

    type: "FieldType"
    root: Any
    child_key: Any
    joins: tuple = ()
    order_by: tuple = ()


@dataclass(frozen=True)
class Loaded:
    """Filled in by ``load(session, rows)`` rather than a declarative query."""

    type: "FieldType"
    load: Callable


@dataclass(frozen=True)
class Derived:
    """A field computed from other fields (``needs`` is a sub-selection)."""

    needs: dict


@dataclass(frozen=True)
class FieldType:
    """The fetch declarations for one GraphQL object type."""

    key: Any
    scalars: dict[str, Any]
    to_one: dict[str, ToOne] = field(default_factory=dict)
    to_many: dict[str, ToMany] = field(default_factory=dict)
    derived: dict[str, Derived] = field(default_factory=dict)
    loaded: dict[str, Loaded] = field(default_factory=dict)
    # Attributes the existing resolvers read that the SQL planner never fetches.
    defaults: dict[str, Any] = field(default_factory=dict)
    # Per derived field, run on each row once its sub-selection is loaded.
    finish: dict[str, Callable[[PlannedRow], None]] = field(default_factory=dict)
    # Scalars selected whenever the type is, for ``check``.
    always: tuple[str, ...] = ()
    # Scalars that may carry a sub-selection: one column the existing resolver
    # turns into objects, so the sub-selection needs no fetching of its own.
    structured: frozenset[str] = frozenset()
    # Run on each row's values as it is hydrated; may raise ``Decline``.
    check: Callable[[dict[str, Any]], None] | None = None


USER = FieldType(
    key=User.id,
    scalars={
        "id": User.id,
        "username": User.username,
        "email": User.email,
        "name": User.name,
    },
)

TAG = FieldType(
    key=Tag.id,
    scalars={
        "name": Tag.name,
        "tag_type": Tag.tag_type,
        "description": Tag.description,
        "display_name": Tag.display_name,
        "tag_metadata": Tag.tag_metadata,
    },
)

CATALOG = FieldType(
    key=Catalog.id,
    scalars={"name": Catalog.name},
    defaults={"engines": []},
)

# Joined only when ``primaryKey`` is selected: a column's primary_key attribute, if any.
PRIMARY_KEY_ATTRIBUTE = ToOne(
    ColumnAttribute,
    sa.and_(
        ColumnAttribute.column_id == Column.id,
        ColumnAttribute.attribute_type_id.in_(
            sa.select(AttributeType.id).where(AttributeType.name == "primary_key"),
        ),
    ),
    FieldType(key=ColumnAttribute.id, scalars={"id": ColumnAttribute.id}),
)

COLUMN = FieldType(
    key=Column.id,
    scalars={
        "name": Column.name,
        "display_name": Column.display_name,
        "description": Column.description,
        "type": Column.type,
    },
    to_one={"_primary_key_attribute": PRIMARY_KEY_ATTRIBUTE},
    # The columns resolver reads every attribute while building its output.
    defaults={
        "name": None,
        "display_name": None,
        "description": None,
        "type": None,
        "attributes": [],
        "dimension": None,
        "partition": None,
    },
)

DIMENSION_NODE = FieldType(key=Node.id, scalars={"name": Node.name})

DIMENSION_LINK = FieldType(
    key=DimensionLink.id,
    scalars={
        "role": DimensionLink.role,
        "join_type": DimensionLink.join_type,
        "join_cardinality": DimensionLink.join_cardinality,
        "join_sql": DimensionLink.join_sql,
    },
    to_one={
        # Inner join: links to deleted or deactivated dimensions are dropped.
        "dimension": ToOne(
            Node,
            DimensionLink.dimension_id == Node.id,
            DIMENSION_NODE,
            outer=False,
            where=(Node.deactivated_at.is_(None),),
            required=True,
        ),
    },
)


# One association row per revision is the norm. The ORM relationship is a
# scalar (``uselist=False``) but nothing prevents several rows, and then it picks
# one in no defined order; so the join also counts the rows and the planner
# declines for a revision that has more than one. It is lateral, so it looks up
# only the rows of each requested revision by ``node_id`` instead of grouping the
# whole table.
_AVAILABILITY_PICK = (
    sa.select(
        sa.func.min(NodeAvailabilityState.availability_id).label("availability_id"),
        sa.func.count().label("matches"),
    )
    .where(NodeAvailabilityState.node_id == NodeRevision.id)
    .lateral("availability_pick")
)

# The ``AvailabilityState`` fields the existing resolver reads.
AVAILABILITY_FIELDS = (
    "catalog",
    "schema_",
    "table",
    "valid_through_ts",
    "url",
    "categorical_partitions",
    "temporal_partitions",
    "min_temporal_partition",
    "max_temporal_partition",
    "partitions",
)


def _check_one_availability(values: dict[str, Any]) -> None:
    if values["_matches"] != 1:
        raise Decline("ambiguous_availability")
    # The resolver reads ``partitions`` whatever is selected, and the stored JSON
    # dicts are not what it expects, so it fails on any partition. Leave that to
    # the ORM path rather than answer differently.
    if values["partitions"]:
        raise Decline("availability_partitions")


AVAILABILITY = FieldType(
    key=AvailabilityState.id,
    scalars={
        **{name: getattr(AvailabilityState, name) for name in AVAILABILITY_FIELDS},
        "_matches": _AVAILABILITY_PICK.c.matches,
    },
    # Fields the resolver reads that were not selected.
    defaults={name: None for name in AVAILABILITY_FIELDS},
    always=("_matches", "partitions"),
    check=_check_one_availability,
)


def _cube_element_name(name: str, role: str | None) -> str:
    """A cube column's role-qualified name, as the ORM ``Column`` property builds it."""
    return name + (role or "")


async def _load_cube_elements(session, revisions: list[PlannedRow]) -> None:
    """
    ``cubeMetrics`` and ``cubeDimensions`` names for cube revisions: the cube's
    own columns split by whether each is a metric, ordered as the ORM path's
    scalar-only cube fast path orders them.
    """
    for revision in revisions:
        revision.cube_metrics = []
        revision.cube_dimensions = []
    cubes = {r._key: r for r in revisions if r.type == NodeType.CUBE}
    if not cubes:
        return
    ids = sa.bindparam("page_ids", list(cubes), type_=ARRAY(BigInteger))
    columns: dict[int, list] = {}
    stmt = (
        sa.select(
            Column.node_revision_id,
            Column.name,
            Column.dimension_column,
            Column.order,
        )
        .where(Column.node_revision_id == sa.any_(ids))
        .order_by(Column.node_revision_id, Column.order, Column.id)
    )
    for rev_id, name, role, order in (await session.execute(stmt)).all():
        columns.setdefault(rev_id, []).append((name, role, order))
    # An element is identified by its node, as the ORM full path does: a metric
    # element by the metric node's name, a dimension element by
    # ``<node name>.<element column name>``. Element column names of metrics can
    # be stale (branch or node copies), so they are not used for metrics.
    metric_names: dict[int, set[str]] = {}
    dimension_names: dict[int, set[str]] = {}
    stmt = (
        sa.select(
            CubeRelationship.cube_id,
            Column.name,
            NodeRevision.name,
            NodeRevision.type,
        )
        .select_from(CubeRelationship)
        .join(Column, Column.id == CubeRelationship.cube_element_id)
        .join(NodeRevision, NodeRevision.id == Column.node_revision_id)
        .where(CubeRelationship.cube_id == sa.any_(ids))
    )
    for cube_id, column_name, node_name, node_type in (
        await session.execute(stmt)
    ).all():
        if node_type == NodeType.METRIC:
            metric_names.setdefault(cube_id, set()).add(node_name)
        else:
            dimension_names.setdefault(cube_id, set()).add(f"{node_name}.{column_name}")
    for rev_id, cube in cubes.items():
        own = columns.get(rev_id, [])
        metrics = metric_names.get(rev_id, set())
        dimensions = dimension_names.get(rev_id, set())
        ordering = {
            _cube_element_name(name, role).replace("_DOT_", "."): (
                order if order is not None else index
            )
            for index, (name, role, order) in enumerate(own)
        }
        cube.cube_metrics = [
            PlannedRow(name=name)
            for name in sorted(
                (name for name, _, _ in own if name in metrics),
                key=lambda name: ordering[name],
            )
        ]
        cube.cube_dimensions = [
            PlannedRow(name=name)
            for name in sorted(
                (_cube_element_name(n, r) for n, r, _ in own if n in dimensions),
                key=lambda name: ordering.get(
                    name,
                    ordering.get(name.split("[")[0], 0),
                ),
            )
        ]


CUBE_ELEMENT = FieldType(key=None, scalars={"name": None})


def _set_primary_key(revision: PlannedRow) -> None:
    """The existing ``primaryKey`` resolver calls ``primary_key()`` on its root."""
    pk_columns = [c for c in revision.columns if c._primary_key_attribute]
    revision.primary_key = lambda: pk_columns


REVISION = FieldType(
    key=NodeRevision.id,
    scalars={
        "id": NodeRevision.id,
        "type": NodeRevision.type,
        "name": NodeRevision.name,
        "display_name": NodeRevision.display_name,
        "version": NodeRevision.version,
        "status": NodeRevision.status,
        "mode": NodeRevision.mode,
        "description": NodeRevision.description,
        "updated_at": NodeRevision.updated_at,
        "custom_metadata": NodeRevision.custom_metadata,
        "schema_": NodeRevision.schema_,
        "table": NodeRevision.table,
        "required_filters": NodeRevision.required_filters,
    },
    structured=frozenset({"required_filters"}),
    to_one={
        "catalog": ToOne(Catalog, Catalog.id == NodeRevision.catalog_id, CATALOG),
        # Through the association table, as the ORM relationship does.
        "availability": ToOne(
            sa.join(
                _AVAILABILITY_PICK,
                AvailabilityState,
                AvailabilityState.id == _AVAILABILITY_PICK.c.availability_id,
            ),
            sa.true(),
            AVAILABILITY,
        ),
    },
    to_many={
        "columns": ToMany(
            COLUMN,
            root=Column,
            child_key=Column.node_revision_id,
            order_by=(Column.order, Column.id),
        ),
        "dimension_links": ToMany(
            DIMENSION_LINK,
            root=DimensionLink,
            child_key=DimensionLink.node_revision_id,
            order_by=(DimensionLink.id,),
        ),
    },
    loaded={
        "cube_metrics": Loaded(CUBE_ELEMENT, _load_cube_elements),
        "cube_dimensions": Loaded(CUBE_ELEMENT, _load_cube_elements),
    },
    derived={
        # Cube elements are only listed for cube revisions, so ``type`` is needed.
        "cube_metrics": Derived(needs={"type": None}),
        "cube_dimensions": Derived(needs={"type": None}),
        # Only metrics have required filters, so ``type`` is needed.
        "required_filters": Derived(needs={"type": None}),
        "primary_key": Derived(
            needs={"columns": {"name": None, "_primary_key_attribute": {"id": None}}},
        ),
    },
    finish={"primary_key": _set_primary_key},
)

# The same join the ORM's ``Node.current`` relationship uses.
CURRENT_REVISION = sa.and_(
    NodeRevision.node_id == Node.id,
    NodeRevision.version == Node.current_version,
)

NODE = FieldType(
    key=Node.id,
    scalars={
        "id": Node.id,
        "name": Node.name,
        "type": Node.type,
        "current_version": Node.current_version,
        "created_at": Node.created_at,
        "deactivated_at": Node.deactivated_at,
        "namespace": Node.namespace,
    },
    to_one={
        "created_by": ToOne(User, User.id == Node.created_by_id, USER),
        "current": ToOne(
            NodeRevision,
            CURRENT_REVISION,
            REVISION,
            outer=False,  # like the ORM path, nodes without a current revision are skipped
        ),
    },
    to_many={
        # No ORM ordering exists for owners and tags. Selecting from ``node``, as the
        # ORM's loader does, gives the same plan and so the same incidental order.
        "owners": ToMany(
            USER,
            root=Node,
            child_key=Node.id,
            joins=(
                (NodeOwner, NodeOwner.node_id == Node.id),
                (User, User.id == NodeOwner.user_id),
            ),
        ),
        "tags": ToMany(
            TAG,
            root=Node,
            child_key=Node.id,
            joins=(
                (TagNodeRelationship, TagNodeRelationship.node_id == Node.id),
                (Tag, Tag.id == TagNodeRelationship.tag_id),
            ),
        ),
    },
    # Resolved at the list level by the existing git-info loader.
    derived={"git_info": Derived(needs={"namespace": None})},
)


# --- Selection set -> plan -----------------------------------------------------


def selection_tree(selections) -> dict[str, Any]:
    """
    Flatten selections into ``{snake_name: subtree or None}``. Unlike
    ``extract_fields`` this refuses arguments and directives on nested fields,
    since the plan cannot honour them.
    """
    out: dict[str, Any] = {}
    for sel in selections:
        if sel.directives:
            raise Decline("directive")
        if isinstance(sel, (FragmentSpread, InlineFragment)):
            _merge_fields(out, selection_tree(sel.selections))
            continue
        if sel.arguments:
            raise Decline("nested_argument", sel.name)
        sub = selection_tree(sel.selections) if sel.selections else None
        _merge_fields(out, {convert_camel_case(sel.name): sub})
    return out


@dataclass
class Level:
    """A compiled selection for one object type."""

    type: FieldType
    scalars: list[tuple[str, Any]] = field(default_factory=list)
    ones: list[tuple[str, ToOne, "Level"]] = field(default_factory=list)
    many: list[tuple[str, ToMany, "Level"]] = field(default_factory=list)
    loaded: list[Loaded] = field(default_factory=list)
    derived: list[str] = field(default_factory=list)
    # Column positions in the statement, filled in by ``_layout``.
    scalar_pos: list[tuple[str, int]] = field(default_factory=list)
    one_pos: list[tuple[str, int, "Level"]] = field(default_factory=list)
    key_pos: int | None = None


def _compile(ftype: FieldType, selection: dict[str, Any]) -> Level:
    """Match a selection against the declarations, or raise ``Decline``."""
    selection = dict(selection)
    for name in list(selection):
        derived = ftype.derived.get(name)
        if derived:
            _merge_fields(selection, derived.needs)

    for name, to_one in ftype.to_one.items():
        if to_one.required and name not in selection:
            selection[name] = {next(iter(to_one.type.scalars)): None}

    for name in ftype.always:
        selection.setdefault(name, None)

    level = Level(ftype)
    for name, sub in selection.items():
        if name in ftype.scalars and (sub is None or name in ftype.structured):
            level.scalars.append((name, ftype.scalars[name]))
        elif name in ftype.to_one and sub:
            level.ones.append(
                (name, ftype.to_one[name], _compile(ftype.to_one[name].type, sub)),
            )
        elif name in ftype.to_many and sub:
            level.many.append(
                (name, ftype.to_many[name], _compile(ftype.to_many[name].type, sub)),
            )
        elif name in ftype.loaded and sub:
            _compile(ftype.loaded[name].type, sub)  # only declared fields are allowed
            level.loaded.append(ftype.loaded[name])
        elif name in ftype.derived:
            level.derived.append(name)
        else:
            raise Decline("unsupported_field", name)
    return level


def _layout(
    level: Level,
    cols: list,
    prefix: str = "",
    key_pos: int | None = None,
) -> None:
    """
    Append this level's labelled columns to ``cols`` and record their positions.
    ``key_pos`` is where the level's key is already selected (a joined to-one's
    presence column), so it is not selected twice.
    """
    if level.many or level.loaded:
        if key_pos is None:
            key_pos = len(cols)
            cols.append(level.type.key.label(f"{prefix}_key"))
        level.key_pos = key_pos
    for name, expr in level.scalars:
        level.scalar_pos.append((name, len(cols)))
        cols.append(expr.label(f"{prefix}{name}"))
    for name, _, sub in level.ones:
        presence = len(cols)
        cols.append(sub.type.key.label(f"{prefix}{name}__key"))
        level.one_pos.append((name, presence, sub))
        _layout(sub, cols, f"{prefix}{name}__", key_pos=presence)


def _join_ones(stmt: Select, level: Level) -> Select:
    for _, to_one, sub in level.ones:
        stmt = stmt.join(to_one.target, to_one.on, isouter=to_one.outer)
        if to_one.where:
            stmt = stmt.where(*to_one.where)
        stmt = _join_ones(stmt, sub)
    return stmt


def _hydrate(level: Level, row) -> PlannedRow:
    values = dict(level.type.defaults)
    for name, pos in level.scalar_pos:
        values[name] = row[pos]
    if level.type.check:
        level.type.check(values)
    for name, presence, sub in level.one_pos:
        values[name] = None if row[presence] is None else _hydrate(sub, row)
    if level.key_pos is not None:
        values["_key"] = row[level.key_pos]
    return PlannedRow(**values)


async def _load_level(session, level: Level, rows: list[PlannedRow]) -> None:
    """
    Load everything below ``rows``: one keyed query per to-many field (nested
    to-many fields recurse), then per-type post-processing.
    """
    for name, _, sub in level.ones:
        joined = [getattr(r, name) for r in rows if getattr(r, name) is not None]
        if joined:
            await _load_level(session, sub, joined)

    for name, to_many, sub in level.many:
        cols = [to_many.child_key.label("_parent")]
        _layout(sub, cols)
        stmt = sa.select(*cols).select_from(to_many.root)
        for target, on in to_many.joins:
            stmt = stmt.join(target, on)
        stmt = _join_ones(stmt, sub)
        ids = sa.bindparam("page_ids", [r._key for r in rows], type_=ARRAY(BigInteger))
        stmt = stmt.where(to_many.child_key == sa.any_(ids)).order_by(*to_many.order_by)

        grouped: dict[int, list[PlannedRow]] = {}
        children: list[PlannedRow] = []
        for row in (await session.execute(stmt)).all():
            child = _hydrate(sub, row)
            grouped.setdefault(row[0], []).append(child)
            children.append(child)
        if children:
            await _load_level(session, sub, children)
        for parent in rows:
            setattr(parent, name, grouped.get(parent._key, []))

    for load in {loaded.load for loaded in level.loaded}:
        await load(session, rows)

    for name in level.derived:
        if name in level.type.finish:
            for row in rows:
                level.type.finish[name](row)


@dataclass
class PagePlan:
    """A plan for one page of nodes."""

    node: Level
    wants_git_info: bool

    def main_statement(
        self,
        limit: int,
        cursor: NodeCursor | None = None,
        names: list[str] | None = None,
        node_types: list | None = None,
        namespace: str | None = None,
        tags: list[str] | None = None,
    ) -> Select:
        """The single statement for the page (default order: created_at DESC, id DESC)."""
        cols: list = []
        _layout(self.node, cols)
        stmt = sa.select(*cols).select_from(Node)
        stmt = _join_ones(stmt, self.node)
        if not any(name == "current" for name, _, _ in self.node.ones):
            stmt = stmt.join(NodeRevision, CURRENT_REVISION)  # skip nodes without one
        stmt = stmt.where(Node.deactivated_at.is_(None))
        if namespace:
            stmt = stmt.where(
                (Node.namespace.like(f"{namespace}.%")) | (Node.namespace == namespace),
            )
        if names:
            stmt = stmt.where(_name_in(names))
        if node_types:
            stmt = stmt.where(Node.type.in_(node_types))
        if tags:  # any of the tags, by exact name, as the ORM path does
            stmt = stmt.where(
                sa.exists(
                    sa.select(TagNodeRelationship.node_id)
                    .join(Tag, Tag.id == TagNodeRelationship.tag_id)
                    .where(
                        TagNodeRelationship.node_id == Node.id,
                        Tag.name.in_(tags),
                    ),
                ),
            )
        if cursor is not None:
            # Inclusive of the cursor row, as the existing path's cursor is.
            stmt = stmt.where(
                sa.tuple_(Node.created_at, Node.id)
                <= sa.tuple_(cursor.created_at, cursor.id),
            )
        return stmt.order_by(Node.created_at.desc(), Node.id.desc()).limit(limit)


_TOP_LEVEL_FIELDS = {"page_info", "edges", "total_count"}


def plan_page(info: Info, connection: bool = True) -> PagePlan:
    """
    Plan the selection of ``findNodesPaginated`` (a connection) or, with
    ``connection=False``, of ``findNodes`` (the node fields directly), or raise ``Decline``.
    """
    tree: dict[str, Any] = {}
    for selected in info.selected_fields:
        _merge_fields(tree, selection_tree(selected.selections))
    if connection:
        if not set(tree) <= _TOP_LEVEL_FIELDS:
            raise Decline("connection_field")
        node_selection = ((tree.get("edges") or {}).get("node")) or None
        if node_selection is None or set(tree["edges"]) != {"node"}:
            raise Decline("no_node_selection")
        # The cursor of each node is built from its id and created_at.
        node_selection = {**node_selection, "id": None, "created_at": None}
    else:
        node_selection = tree
        if not node_selection:
            raise Decline("no_node_selection")
    return PagePlan(
        node=_compile(NODE, node_selection),
        wants_git_info="git_info" in node_selection,
    )


def precheck_page(
    info: Info,
    after: str | None,
    unsupported: dict[str, Any],
    connection: bool = True,
) -> tuple[PagePlan, NodeCursor | None]:
    """
    Everything that can make the SQL planner decline, decided before any query runs:
    unsupported arguments, a cursor it cannot use, and the selection set.
    """
    if any(unsupported.values()):
        raise Decline("unsupported_argument")
    cursor = None
    if after:
        try:
            cursor = NodeCursor.decode(after)
        except Exception:  # let the ORM path report the bad cursor
            raise Decline("bad_cursor") from None
        if cursor.sort_by not in (None, "created_at"):
            raise Decline("cursor_other_sort")
    return plan_page(info, connection), cursor


async def find_nodes_planned(
    info: Info,
    *,
    limit: int,
    after: str | None,
    names: list[str] | None,
    node_types: list | None,
    namespace: str | None,
    unsupported: dict[str, Any],
    tags: list[str] | None = None,
    connection: bool = True,
) -> list[PlannedRow] | None:
    """
    Fetch a page of nodes via the SQL planner, or return ``None`` to decline so the
    caller uses the ORM path. ``unsupported`` holds the arguments the SQL planner
    cannot honour; any truthy value declines. ``connection=False`` is for
    ``findNodes``, whose selection is the node fields themselves.
    """
    if not sql_planner_enabled(info.context):
        return None
    try:
        plan, cursor = precheck_page(info, after, unsupported, connection)
    except Decline as reason:
        logger.debug("graphql SQL planner declined: %s", reason)
        count("dj.graphql.sql_planner", result="declined", reason=reason.reason)
        return None

    start = time.monotonic()
    stmt = plan.main_statement(
        limit,
        cursor,
        names,
        node_types,
        namespace,
        tags,
    )
    try:
        async with resolver_session(info) as session:
            result = await execute_with_retry(session, stmt)
            nodes = [_hydrate(plan.node, row) for row in result.all()]
            if nodes:
                await _load_level(session, plan.node, nodes)
            if nodes and plan.wants_git_info:
                from datajunction_server.api.graphql.resolvers.nodes import (
                    _attach_git_info,
                )

                await _attach_git_info(info, nodes)  # type: ignore[arg-type]
    except Decline as reason:  # only known once the rows are read
        logger.debug("graphql SQL planner declined: %s", reason)
        count("dj.graphql.sql_planner", result="declined", reason=reason.reason)
        return None
    except Exception:
        count("dj.graphql.sql_planner", result="errored")
        raise
    count("dj.graphql.sql_planner", result="served")
    timer("dj.graphql.sql_planner_ms", (time.monotonic() - start) * 1000)
    return nodes
