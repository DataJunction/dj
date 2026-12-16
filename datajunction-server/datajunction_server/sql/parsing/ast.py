# mypy: ignore-errors

from __future__ import annotations

import asyncio
import collections
import decimal
import logging
import time as _time
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass, field, fields
import difflib
from enum import Enum
from functools import lru_cache, reduce
from itertools import chain, zip_longest
import re
from sqlglot import Dialect as SQLGlotDialect
from sqlglot import exp as sqlglot_exp
from sqlglot import parse_one as sqlglot_parse_one
from sqlglot.errors import SqlglotError as SQLGlotError
from typing import (
    ClassVar,
    TYPE_CHECKING,
    Any,
    Dict,
    Generic,
    List,
    Optional,
    Set,
    Tuple,
    Type,
    TypeVar,
    Union,
    cast,
)
from collections.abc import Callable, Iterator

if TYPE_CHECKING:
    from datajunction_server.models.dialect import Dialect

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload, selectinload

from datajunction_server.utils import refresh_if_needed
from datajunction_server.construction.utils import get_dj_node, to_namespaced_name
from datajunction_server.instrumentation.provider import get_metrics_provider
from datajunction_server.database.attributetype import ColumnAttribute
from datajunction_server.database.column import Column as DBColumn
from datajunction_server.database.dimensionlink import DimensionLink
from datajunction_server.database.node import Node as DJNodeRef
from datajunction_server.database.node import NodeRevision
from datajunction_server.database.node import NodeRevision as DJNode
from datajunction_server.errors import (
    DJError,
    DJErrorException,
    DJException,
    DJQueryBuildException,
    ErrorCode,
)
from datajunction_server.models.column import SemanticType
from datajunction_server.models.node import BuildCriteria
from datajunction_server.models.node_type import NodeType as DJNodeType
from datajunction_server.sql.functions import function_registry, table_function_registry
from datajunction_server.sql.parsing.backends.exceptions import DJParseException
from datajunction_server.sql.parsing.types import (
    BigIntType,
    BinaryType,
    BooleanType,
    ColumnType,
    DateTimeBase,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    IntegerBase,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    NullType,
    SmallIntType,
    StringBase,
    StringType,
    StructType,
    TimeType,
    TinyIntType,
    TimestampType,
    TimestamptzType,
    UUIDType,
    UnknownType,
    VarcharType,
    WildcardType,
    YearMonthIntervalType,
)
from datajunction_server.utils import SEPARATOR, refresh_if_needed

PRIMITIVES = {int, float, str, bool, type(None)}
logger = logging.getLogger(__name__)

# =============================================================================
# Dialect-Aware Rendering
# =============================================================================
# Thread-safe context variable for rendering SQL to a specific dialect.
# When set, Function.__str__ will use dialect-specific function names.
# Default is None (use canonical/Spark names).

_render_dialect: ContextVar[Dialect | None] = ContextVar(
    "_render_dialect",
    default=None,
)
_render_identifier_dialect: ContextVar[Dialect | None] = ContextVar(
    "_render_identifier_dialect",
    default=None,
)


def get_render_dialect() -> Dialect | None:
    """Get the current render dialect from context."""
    return _render_dialect.get()


def _trino_only_call_for_spark(name: str, call_sql: str) -> str:
    """
    Write a call to a function that DJ knows only in Trino for Spark.

    DJ accepts these functions in node queries, but Spark does not have
    them, so a Spark materialization of the node fails on every run (DJ-9).
    SQLGlot reads the call as Trino SQL and writes the Spark form, for
    example ``to_utf8(x)`` as ``ENCODE(x, 'utf-8')``. A call that SQLGlot
    can't read stays as it is.
    """
    func_class = function_registry.get(name.upper())
    dialects = {str(dialect) for dialect in getattr(func_class, "dialects", [])}
    if "trino" not in dialects or "spark" in dialects:
        return call_sql
    try:
        return sqlglot_parse_one(call_sql, read="trino").sql(dialect="spark")
    except SQLGlotError:
        return call_sql


def _sqlglot_type(column_type: ColumnType) -> sqlglot_exp.DataType:
    """Convert a DJ column type to a sqlglot type."""
    type_ = sqlglot_exp.DataType.Type

    if isinstance(column_type, NullType):
        return sqlglot_exp.DataType.build(type_.NULL)
    if isinstance(column_type, FixedType):
        return sqlglot_exp.DataType.build(f"BINARY({column_type.length})")
    if isinstance(column_type, DecimalType):
        return sqlglot_exp.DataType.build(
            f"DECIMAL({column_type.precision}, {column_type.scale})",
        )
    if isinstance(column_type, StructType):
        fields = []
        for nested_field in column_type.fields:
            constraints = (
                [
                    sqlglot_exp.ColumnConstraint(
                        kind=sqlglot_exp.NotNullColumnConstraint(),
                    ),
                ]
                if nested_field.is_required
                else None
            )
            fields.append(
                sqlglot_exp.ColumnDef(
                    this=sqlglot_exp.to_identifier(nested_field.name.name),
                    kind=_sqlglot_type(nested_field.type),
                    constraints=constraints,
                ),
            )
        return sqlglot_exp.DataType(this=type_.STRUCT, expressions=fields, nested=True)
    if isinstance(column_type, ListType):
        return sqlglot_exp.DataType(
            this=type_.ARRAY,
            expressions=[_sqlglot_type(column_type.element.type)],
            nested=True,
        )
    if isinstance(column_type, MapType):
        return sqlglot_exp.DataType(
            this=type_.MAP,
            expressions=[
                _sqlglot_type(column_type.key.type),
                _sqlglot_type(column_type.value.type),
            ],
            nested=True,
        )

    primitive_types = (
        (BooleanType, type_.BOOLEAN),
        (TinyIntType, type_.TINYINT),
        (SmallIntType, type_.SMALLINT),
        (IntegerType, type_.INT),
        (LongType, type_.BIGINT),
        (BigIntType, type_.BIGINT),
        (FloatType, type_.FLOAT),
        (DoubleType, type_.DOUBLE),
        (DateType, type_.DATE),
        (TimeType, type_.TIME),
        (TimestampType, type_.TIMESTAMP),
        (TimestamptzType, type_.TIMESTAMPTZ),
        (StringType, type_.TEXT),
        (UUIDType, type_.UUID),
        (BinaryType, type_.BINARY),
    )
    for dj_type, sqlglot_type in primitive_types:
        if isinstance(column_type, dj_type):
            return sqlglot_exp.DataType.build(sqlglot_type)

    if isinstance(column_type, VarcharType):
        return sqlglot_exp.DataType.build(str(column_type))
    if isinstance(column_type, (DayTimeIntervalType, YearMonthIntervalType)):
        return sqlglot_exp.DataType.build(str(column_type))
    if isinstance(column_type, (UnknownType, WildcardType)):
        return sqlglot_exp.DataType.build(type_.UNKNOWN)

    return sqlglot_exp.DataType.build(type_.UNKNOWN)


def _sqlglot_schema(query: Query) -> dict[str, Any]:
    """Build sqlglot schema from DJ metadata attached to compiled tables."""
    schema: dict[str, Any] = {}
    for table in query.find_all(Table):
        if not table.dj_node:
            continue

        table_schema: dict[str, sqlglot_exp.DataType] = {
            column.name: _sqlglot_type(column.type)
            for column in table.dj_node.columns
            if column.type is not None
        }
        if not table_schema:
            continue

        current = schema
        table_parts = table.identifier(quotes=False).split(".")
        for part in table_parts[:-1]:
            current = current.setdefault(part, {})
        current[table_parts[-1]] = table_schema
    return schema


@contextmanager
def render_for_dialect(dialect: Dialect):
    """
    Context manager to render AST for a specific dialect.

    Usage:
        with render_for_dialect(Dialect.DRUID):
            druid_sql = str(query)
    """
    token = _render_dialect.set(dialect)
    try:
        yield
    finally:
        _render_dialect.reset(token)


@contextmanager
def render_identifiers_for_dialect(dialect: Dialect):
    """Render quoted identifiers using a dialect's native quote character."""
    token = _render_identifier_dialect.set(dialect)
    try:
        yield
    finally:
        _render_identifier_dialect.reset(token)


def to_sql(query: Query, dialect: Dialect | None = None) -> str:
    """
    Render a query AST to SQL for a specific dialect.

    Args:
        query: The Query AST to render
        dialect: Target dialect (None = use canonical/Spark names)

    Returns:
        SQL string for the target dialect
    """
    if dialect is None:
        return str(query)

    # Two passes: render_for_dialect applies DJ's AST-level dialect rules, then the
    # generic transpiler handles the function-name translation it doesn't cover.
    from datajunction_server.transpilation import (
        transpile_sql,
    )  # local: avoids import cycle

    with render_for_dialect(dialect):
        rendered = str(query)

    def native_render() -> str:
        with render_for_dialect(dialect), render_identifiers_for_dialect(dialect):
            return str(query)

    try:
        transpiled = transpile_sql(rendered, dialect, schema=_sqlglot_schema(query))
        return native_render() if transpiled == rendered else transpiled
    except Exception:  # pragma: no cover - fall back to native render
        logger.warning(
            "Transpilation to %s failed; falling back to native render",
            dialect,
            exc_info=True,
        )
        return native_render()


# When True, skip parent-pointer wiring in __post_init__ and __setattr__.
# Set via fast_parse_mode() context manager for bulk parsing where parent
# pointers aren't needed (graph extraction, type inference).
_fast_parse = False


@contextmanager
def fast_parse_mode():
    """Context manager that disables parent-pointer wiring during AST construction.

    Parent pointers (Node.parent, Node.parent_key) are needed for AST mutation
    (swap, compile) but not for read-only operations like extracting table names
    or resolving column types. Skipping the wiring avoids O(n) fields() walks
    and flatten() calls per node, giving ~2-3x speedup on parse-heavy paths.
    """
    global _fast_parse
    _fast_parse = True
    try:
        yield
    finally:
        _fast_parse = False


def flatten(maybe_iterables: Any) -> Iterator:
    """
    Flattens `maybe_iterables` by descending into items that are Iterable
    """

    if not isinstance(maybe_iterables, (list, tuple, set, Iterator)):
        return iter([maybe_iterables])
    return chain.from_iterable(
        flatten(maybe_iterable) for maybe_iterable in maybe_iterables
    )


@dataclass
class CompileContext:
    session: AsyncSession
    exception: DJException
    dependencies_cache: dict[str, DJNodeRef] = field(default_factory=dict)
    # Maps node name → proposed column list.  When set, Table.compile uses these
    # columns instead of loading from DB — enabling dry-run/impact-preview validation
    # against a proposed (not-yet-committed) upstream column state.
    column_overrides: dict[str, list] = field(default_factory=dict)


# typevar used for node methods that return self
# so the typesystem can correlate the self type with the return type
TNode = TypeVar("TNode", bound="Node")


@lru_cache(maxsize=None)
def field_names(node_type: type) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """
    Field names of a node class as (all, public).

    Dataclass fields are fixed once the class exists, but ``dataclasses.fields``
    rebuilds its tuple on every call, so resolve the names one time per class.
    """
    all_names = tuple(node_field.name for node_field in fields(node_type))
    public = tuple(name for name in all_names if not name.startswith("_"))
    return all_names, public


_ATOMIC_FIELD_TYPES = frozenset({type(None), bool, int, float, str, bytes})


def _copy_field(value: Any, memo: dict) -> Any:
    """
    ``copy.deepcopy`` for one AST field, skipping its dispatch for common cases.
    """
    cls = type(value)
    if cls in _ATOMIC_FIELD_TYPES:
        return value
    copied = memo.get(id(value))
    if copied is not None:
        return copied
    if cls is list:
        copied = memo[id(value)] = []
        copied.extend([_copy_field(item, memo) for item in value])
        return copied
    if cls is tuple:
        items = [_copy_field(item, memo) for item in value]
        if all(new is old for new, old in zip(items, value)):
            return value
        return tuple(items)
    if isinstance(value, Node):
        return value.__deepcopy__(memo)
    return deepcopy(value, memo)


class Node(ABC):
    """Base class for all DJ AST nodes.

    DJ nodes are python dataclasses with the following patterns:
        - Attributes are either
            - PRIMITIVES (int, float, str, bool, None)
            - iterable from (list, tuple, set)
            - Enum
            - descendant of `Node`
        - Attributes starting with '_' are "obfuscated" and are not included in `children`

    """

    parent: Node | None = None
    parent_key: str | None = None

    _is_compiled: bool = False

    def __post_init__(self):
        if not _fast_parse:
            self.add_self_as_parent()

    def __deepcopy__(self, memodict):
        # Bypass __new__, whose required arguments include children with parent
        # links back to this node. Register the clone before copying those
        # cycles, and preserve all compiled state without rebinding parents.
        copied = object.__new__(type(self))
        memodict[id(self)] = copied
        for name, value in self.__dict__.items():
            object.__setattr__(copied, name, _copy_field(value, memodict))
        return copied

    @property
    def depth(self) -> int:
        if self.parent is None:
            return 0
        return self.parent.depth + 1

    def clear_parent(self: TNode) -> TNode:
        """
        Remove parent from the node
        """
        self.parent = None
        return self

    def set_parent(self: TNode, parent: Node, parent_key: str) -> TNode:
        """
        Add parent to the node
        """
        self.parent = parent
        self.parent_key = parent_key
        return self

    def add_self_as_parent(self: TNode) -> TNode:
        """
        Adds self as a parent to all children
        """
        for name, child in self.fields(
            flat=True,
            nodes_only=True,
            obfuscated=False,
            nones=False,
            named=True,
        ):
            child.set_parent(self, name)
        return self

    def __setattr__(self, key: str, value: Any):
        """
        Facilitates setting children using `.` syntax ensuring parent is attributed
        """
        if _fast_parse or key == "parent":
            object.__setattr__(self, key, value)
            return

        object.__setattr__(self, key, value)
        for child in flatten(value):
            if isinstance(child, Node) and not key.startswith("_"):
                child.set_parent(self, key)

    def swap(self: TNode, other: Node) -> TNode:
        """
        Swap the Node for another
        """
        if not (self.parent and self.parent_key):
            return self
        parent_attr = getattr(self.parent, self.parent_key)
        if parent_attr is self:
            setattr(self.parent, self.parent_key, other)
            return self.clear_parent()

        new = []
        for iterable_type in (list, tuple, set):
            if isinstance(parent_attr, iterable_type):
                for element in parent_attr:
                    if self is element:
                        new.append(other)
                    else:
                        new.append(element)
                new = iterable_type(new)
                break

        setattr(self.parent, self.parent_key, new)
        return self.clear_parent()

    def copy(self: TNode) -> TNode:
        """
        Create a deep copy of the `self`
        """
        return deepcopy(self)

    def get_nearest_parent_of_type(
        self: Node,
        node_type: type[TNode],
    ) -> TNode | None:
        """
        Traverse up the tree until you find a node of `node_type` or hit the root
        """
        if isinstance(self.parent, node_type):
            return self.parent
        if self.parent is None:
            return None
        return self.parent.get_nearest_parent_of_type(node_type)

    def get_furthest_parent(
        self: Node,
    ) -> TNode | None:
        """
        Traverse up the tree until you find a node of `node_type` or hit the root
        """
        if self.parent is None:
            return None
        curr_parent = self.parent
        while True:
            if curr_parent.parent is None:
                return curr_parent
            curr_parent = curr_parent.parent

    def flatten(self) -> Iterator[Node]:
        """
        Flatten the sub-ast of the node as an iterator
        """
        return self.filter(lambda _: True)

    def fields(
        self,
        flat: bool = True,
        nodes_only: bool = True,
        obfuscated: bool = False,
        nones: bool = False,
        named: bool = False,
    ) -> Iterator:
        """
        Returns an iterator over fields of a node with particular filters

        Args:
            flat: return a flattened iterator (if children are iterable)
            nodes_only: do not yield children that are not Nodes (trumped by `obfuscated`)
            obfuscated: yield fields that have leading underscores
                (typically accessed via a property)
            nones: yield values that are None
                (optional fields without a value); trumped by `nodes_only`
            named: yield pairs `(field name: str, field value)`
        Returns:
            Iterator: returns all children of a node given filters
                and optional flattening (by default Iterator[Node])
        """

        all_names, public_names = field_names(type(self))
        names = all_names if obfuscated else public_names
        attributes = self.__dict__

        def make_child_generator():
            """
            Makes a generator enclosing self to return
            not obfuscated fields (fields without starting `_`)
            """
            for name in names:
                if name in attributes:
                    value = attributes[name]
                    values = flatten(value) if flat else [value]
                    for value in values:
                        if named:
                            yield (name, value)
                        else:
                            yield value

        # `iter`s used to satisfy mypy (`child_generator` type changes between generator, filter)
        child_generator = iter(make_child_generator())

        if nodes_only:
            child_generator = iter(
                filter(
                    lambda child: (
                        isinstance(child, Node)
                        if not named
                        else isinstance(child[1], Node)
                    ),
                    child_generator,
                ),
            )

        if not nones:
            child_generator = iter(
                filter(
                    lambda child: (
                        (child is not None) if not named else (child[1] is not None)
                    ),
                    child_generator,
                ),
            )

        return child_generator

    # Fields that can hold child nodes, in field order. Declared per class so
    # traversal does not rederive it.
    __child_fields__: ClassVar[tuple[str, ...]] = ()

    @property
    def children(self) -> Iterator[Node]:
        """
        Returns an iterator of all nodes that are one
        step from the current node down including through iterables
        """
        attributes = self.__dict__
        for name in self.__child_fields__:
            value = attributes.get(name)
            if value is None:
                continue
            if type(value) in (list, tuple, set):
                for item in value:
                    if isinstance(item, Node):
                        yield item
            elif isinstance(value, Node):
                yield value

    def replace(
        self,
        from_: Node,
        to: Node,
        compare: Callable[[Any, Any], bool] | None = None,
        times: int = -1,
        copy: bool = True,
    ):
        """
        Replace a node `from_` with a node `to` in the subtree
        """
        replacements = 0
        compare_ = (lambda a, b: a is b) if compare is None else compare
        for node in self.flatten():
            if compare_(node, from_):
                other = to.copy() if copy else to
                if isinstance(from_, Table) and from_.parent == to:
                    continue
                if isinstance(from_, Table):
                    for ref in from_.ref_columns:
                        ref.add_table(other)
                node.swap(other)
                replacements += 1
            if replacements == times:
                return

    def filter(self, func: Callable[[Node], bool]) -> Iterator[Node]:
        """
        Find all nodes that `func` returns `True` for
        """
        if func(self):
            yield self

        yield from chain.from_iterable(child.filter(func) for child in self.children)

    def contains(self, other: Node) -> bool:
        """
        Checks if the subtree of `self` contains the node.
        Optimized to walk up parent pointers instead of traversing the entire subtree.
        """
        # Walk up from `other` to see if we reach `self`
        current: Node | None = other
        while current is not None:
            if current is self:
                return True
            current = current.parent
        return False

    def has_ancestor(self, other: Node | None) -> bool:
        """
        Checks if `other` is an ancestor of `self` (i.e., `self` is in `other`'s subtree).
        """
        return bool(other) and other.contains(self)

    def find_all(self, node_type: type[TNode]) -> Iterator[TNode]:
        """
        Find all nodes of a particular type in the node's sub-ast
        """
        return self.filter(lambda n: isinstance(n, node_type))  # type: ignore

    def apply(self, func: Callable[[Node], None]):
        """
        Traverse ast and apply func to each Node
        """
        func(self)
        for child in self.children:
            child.apply(func)

    def compare(
        self,
        other: Node,
    ) -> bool:
        """
        Compare two ASTs for deep equality
        """
        if type(self) != type(other):
            return False
        if id(self) == id(other):
            return True
        return hash(self) == hash(other)

    def diff(self, other: Node) -> list[tuple[Node, Node]]:
        """
        Compare two ASTs for differences and return the pairs of differences
        """

        def _diff(self, other: Node):
            if self != other:
                diffs.append((self, other))
            else:
                for child, other_child in zip_longest(self.children, other.children):
                    _diff(child, other_child)

        diffs: list[tuple[Node, Node]] = []
        _diff(self, other)
        return diffs

    def similarity_score(self, other: Node) -> float:
        """
        Determine how similar two nodes are with a float score
        """
        self_nodes = list(self.flatten())
        other_nodes = list(other.flatten())
        intersection = [
            self_node for self_node in self_nodes if self_node in other_nodes
        ]
        union = (
            [self_node for self_node in self_nodes if self_node not in intersection]
            + [
                other_node
                for other_node in other_nodes
                if other_node not in intersection
            ]
            + intersection
        )
        return len(intersection) / len(union)

    def __eq__(self, other) -> bool:
        """
        Compares two nodes for "top level" equality.

        Checks for type equality and primitive field types for full equality.
        Compares all others for type equality only. No recursing.
        Note: Does not check (sub)AST. See `Node.compare` for comparing (sub)ASTs.
        """
        return type(self) == type(other) and all(
            s == o if type(s) in PRIMITIVES else type(s) == type(o)
            for s, o in zip(
                (self.fields(False, False, False, True)),
                (other.fields(False, False, False, True)),
            )
        )

    def __hash__(self) -> int:
        """
        Hash a node
        """
        return hash(
            tuple(
                chain(
                    (type(self),),
                    self.fields(
                        flat=True,
                        nodes_only=False,
                        obfuscated=False,
                        nones=True,
                        named=False,
                    ),
                ),
            ),
        )

    @abstractmethod
    def __str__(self) -> str:
        """
        Get the string of a node
        """

    async def compile(self, ctx: CompileContext):
        """
        Compile a DJ Node. By default, we call compile on all immediate children of this node.
        """
        if self._is_compiled:
            return
        for child in self.children:
            if not child.is_compiled():
                await child.compile(ctx)
                child._is_compiled = True
        self._is_compiled = True

    def is_compiled(self) -> bool:
        """
        Checks whether a DJ AST Node is compiled
        """
        return self._is_compiled


class DJEnum(Enum):
    """
    A DJ AST enum
    """

    def __repr__(self) -> str:
        return str(self)


@dataclass(eq=False)
class Aliasable(Node):
    """
    A mixin for Nodes that are aliasable
    """

    __child_fields__ = ("alias",)

    alias: Name | None = None
    as_: bool | None = None
    semantic_entity: str | None = None
    semantic_type: SemanticType | None = None

    def set_alias(self: TNode, alias: Name | None) -> TNode:
        self.alias = alias
        return self

    def set_as(self: TNode, as_: bool) -> TNode:
        self.as_ = as_
        return self

    def set_semantic_entity(self: TNode, semantic_entity: str) -> TNode:
        self.semantic_entity = semantic_entity
        return self

    def set_semantic_type(self: TNode, semantic_type: SemanticType) -> TNode:
        self.semantic_type = semantic_type
        return self

    @property
    def columns(self):
        """
        Returns a list of self if aliased or named else an empty list
        """
        return [self]

    @property
    def alias_or_name(self) -> Name:
        if self.alias is not None:
            return self.alias
        elif isinstance(self, Named):
            return self.name
        else:
            raise DJParseException("Node has no alias or name.")


AliasedType = TypeVar("AliasedType", bound=Node)


@dataclass(eq=False)
class Alias(Aliasable, Generic[AliasedType]):
    """
    Wraps node types with an alias
    """

    __child_fields__ = (
        "alias",
        "child",
    )

    child: AliasedType = field(default_factory=Node)

    def __str__(self) -> str:
        as_ = " AS " if self.as_ else " "
        return f"{self.child}{as_}{self.alias}"

    def is_aggregation(self) -> bool:
        return isinstance(self.child, Expression) and self.child.is_aggregation()

    @property
    def type(self) -> ColumnType:
        return self.child.type

    @property
    def columns(self):
        """
        Returns a list of self if aliased or named else an empty list
        """
        return [self]


TExpression = TypeVar("TExpression", bound="Expression")


@dataclass(eq=False)
class Expression(Node):
    """
    An expression type simply for type checking
    """

    __child_fields__ = ()

    parenthesized: bool | None = field(init=False, default=None)

    @property
    def type(self) -> ColumnType | list[ColumnType]:
        """
        Return the type of the expression
        """

    @property
    def columns(self):
        """
        Returns a list of self if aliased or named else an empty list
        """
        return []

    def is_aggregation(self) -> bool:
        """
        Determines whether an Expression is an aggregation or not
        """
        return any(
            hasattr(child, "is_aggregation") and child.is_aggregation()
            for child in self.children
        )

    def set_alias(self: TExpression, alias: Name) -> Alias[TExpression]:
        return Alias(child=self).set_alias(alias)

    def without_aliases(self) -> TExpression:
        exp = self
        while hasattr(exp, "alias") or isinstance(exp, Alias) or hasattr(exp, "child"):
            if hasattr(exp, "child"):
                exp = exp.child
            elif hasattr(exp, "expression"):
                exp = exp.expression
        return exp


@dataclass(eq=False)
class Name(Node):
    """
    The string name specified in sql with quote style
    """

    __child_fields__ = ("namespace",)

    name: str
    quote_style: str = ""
    namespace: Name | None = None

    def __post_init__(self):
        if isinstance(self.name, Name):
            self.quote_style = self.quote_style or self.name.quote_style
            self.namespace = self.namespace or self.name.namespace
            self.name = self.name.name

    def __str__(self) -> str:
        return self.identifier(True)

    @property
    def names(self) -> list[Name]:
        namespace = [self]
        name = self
        while name.namespace:
            namespace.append(name.namespace)
            name = name.namespace
        return namespace[::-1]

    def identifier(self, quotes: bool = True) -> str:
        """
        Yield a string of all the names making up
        the name with or without quotes
        """
        quote_style = "" if not quotes else self.quote_style
        if quote_style and (dialect := _render_identifier_dialect.get()):
            dialect_class = SQLGlotDialect.classes.get(
                str(dialect),
                SQLGlotDialect.classes["spark"],
            )
            quote_style = dialect_class().tokenizer_class.IDENTIFIERS[0]
        namespace = str(self.namespace) + "." if self.namespace else ""
        return f"{namespace}{quote_style}{self.name}{quote_style}"


TNamed = TypeVar("TNamed", bound="Named")


@dataclass(eq=False)  # type: ignore
class Named(Node):
    """
    An Expression that has a name
    """

    __child_fields__ = ("name",)

    name: Name

    @staticmethod
    def namespaces_intersect(
        namespace_a: list[Name],
        namespace_b: list[Name],
        quotes: bool = False,
    ):
        return all(
            na.name == nb.name if not quotes else str(na) == str(nb)
            for na, nb in zip(reversed(namespace_a), reversed(namespace_b))
        )

    @property
    def names(self) -> list[Name]:
        return self.name.names

    @property
    def namespace(self) -> list[Name]:
        return self.names[:-1]

    @property
    def columns(self):
        """
        Returns a list of self if aliased or named else an empty list
        """
        return [self]

    def identifier(self, quotes: bool = True) -> str:
        if quotes:
            return str(self.name)

        return ".".join(
            (
                *(name.name for name in self.namespace),
                self.name.name,
            ),
        )

    @property
    def alias_or_name(self) -> Name:
        return self.name


@dataclass(eq=False)
class DefaultName(Name):
    __child_fields__ = ("namespace",)
    name: str = ""

    def __bool__(self) -> bool:
        return False


@dataclass(eq=False)
class UnNamed(Named):
    __child_fields__ = ("name",)
    name: Name = field(default_factory=DefaultName)


@dataclass(eq=False)
class Column(Aliasable, Named, Expression):
    """
    Column used in statements
    """

    __child_fields__ = (
        "name",
        "alias",
    )

    _table: Aliasable | TableExpression | None = field(
        repr=False,
        default=None,
    )
    _is_struct_ref: bool = False
    _struct_col_name: str | None = field(repr=False, default=None)
    _type: ColumnType | None = field(repr=False, default=None)
    _expression: Expression | None = field(repr=False, default=None)
    _is_compiled: bool = False
    _struct_hint: str | None = field(repr=False, default=None)
    role: str | None = None
    dimension_ref: str | None = None

    @property
    def type(self):
        if self._type:
            return self._type
        # Column was derived from some other expression we can get the type of
        if self.expression:
            self.add_type(self.expression.type)
            return self.expression.type

        if self._struct_hint:
            raise DJParseException(self._struct_hint)
        parent_expr = f"in {self.parent}" if self.parent else "that has no parent"
        raise DJParseException(f"Cannot resolve type of column `{self}` {parent_expr}")

    def add_type(self, type_: ColumnType) -> Column:
        """
        Add a referenced type
        """
        self._type = type_
        return self

    def copy(self):
        return Column(
            name=self.name,
            alias=self.alias,
            _table=self.table,
            _type=self.type,
            _is_compiled=self.is_compiled(),
        )

    @property
    def expression(self) -> Expression | None:
        """
        Return the Expression this node points to in a subquery
        """
        return self._expression

    def namespace_table(self):
        """
        Turns the column's namespace into a table.
        """
        if self.name.namespace:
            self._table = Table(name=self.name.namespace)
            self.name.namespace = None
            self._table.parent = self
            self._table.parent_key = "_table"

    def add_expression(self, expression: Expression) -> Column:
        """
        Add a referenced expression where the column came from
        """
        self._expression = expression
        return self

    def set_struct_ref(self, struct_col_name: str | None = None):
        """
        Marks this column as a struct dereference. This implies that we treat the name
        and namespace values on this object as struct column and struct subscript values.

        struct_col_name: the full dotted struct field path up to (but not including) the
        leaf subscript, e.g. "device_health.network" for `device_health.network.rtt_ms`.
        When provided, this is used verbatim by struct_column_name instead of being
        re-derived from the namespace at render time.
        """
        self._is_struct_ref = True
        if struct_col_name is not None:
            self._struct_col_name = struct_col_name

    def add_table(self, table: TableExpression):
        self._table = table

    @property
    def table(self) -> TableExpression | None:
        """
        Return the table the column was referenced from
        """
        return self._table

    @property
    def children(self) -> Iterator[Node]:
        if self.table and self.table.parent is self:
            return chain(super().children, (self.table,))
        return super().children

    @property
    def is_api_column(self) -> bool:
        """
        Is the column added from the api?
        """
        return self._api_column

    def set_api_column(self, api_column: bool = False) -> Column:
        """
        Set the api column flag
        """
        self._api_column = api_column
        return self

    def use_alias_as_name(self) -> Column:
        """Use the column's alias as its name"""
        self.name = self.alias
        self.alias = None
        return self

    def is_compiled(self):
        return self._is_compiled or (self.table and self._type)

    def column_names(self) -> tuple[str | None, str, str | None]:
        """
        Returns the column namespace (if any), column name, and subscript name (if any)
        """
        subscript_name = None
        column_name = self.name.name
        column_namespace = None
        if len(self.namespace) == 2:  # struct
            column_namespace, column_name = self.namespace
            column_namespace = column_namespace.name  # extract string from Name object
            column_name = column_name.name
            subscript_name = self.name.name
        elif len(self.namespace) == 1:  # non-struct
            column_namespace = self.namespace[0].name
        return column_namespace, column_name, subscript_name

    @classmethod
    def from_existing(
        cls,
        col: Aliasable | Expression | Column,
        table: TableExpression,
    ):
        """
        Build a selectable column from an existing one
        """
        return Column(
            col.alias_or_name,
            _type=col.type,
            semantic_entity=col.semantic_entity,
            semantic_type=col.semantic_type,
            _table=table,
        )

    async def find_table_sources(
        self,
        ctx: CompileContext,
    ) -> list[TableExpression]:
        # flake8: noqa
        """
        Find all tables that this column could have originated from.
        """
        query = cast(
            Query,
            self.get_nearest_parent_of_type(Query),
        )

        # Use cached table expressions to avoid repeated AST traversals
        all_table_expressions = query.get_table_expressions()
        direct_tables = [
            tbl
            for tbl in all_table_expressions
            if tbl.in_from_or_lateral()
            and tbl.get_nearest_parent_of_type(Query) is query
        ]

        if hasattr(self, "child"):
            self.add_type(self.child.type)

        for table in direct_tables:
            if not table.is_compiled():
                await table.compile(ctx)

        namespace = (
            self.name.namespace.identifier(False) if self.name.namespace else ""
        )  # a.x -> a

        # Determine if the column is referencing a struct
        column_namespace, column_name, subscript_name = self.column_names()
        is_struct = column_namespace and column_name and subscript_name

        found = []

        # Go through TableExpressions directly on the AST first and collect all
        # possible origins for this column. There may be more than one if the column
        # is not namespaced.
        for table in direct_tables:
            if (
                # This column may be namespaced, in which case we'll search for an origin table
                # that has the namespace as an alias or name. If this column has no namespace,
                # it should be sourced from the immediate table
                not namespace or namespace == table.alias_or_name.identifier(False)
            ):
                result = await table.add_ref_column(self, ctx)
                if result:
                    found.append(table)

        # This column may be a struct, meaning it'll have an optional namespace,
        # a column name, and a subscript
        if not found:
            for table in direct_tables:
                namespace = namespace.split(SEPARATOR)[0]
                if table.column_mapping.get(namespace) or (
                    table.column_mapping.get(column_name)
                    and is_struct
                    and (
                        not namespace
                        or table.alias_or_name.namespace
                        and table.alias_or_name.namespace.identifier() == namespace
                    )
                ):
                    if await table.add_ref_column(self, ctx):
                        found.append(table)

        if found:
            return found

        if not query.in_from_or_lateral():
            correlation_tables = [
                tbl
                for tbl in all_table_expressions
                if tbl.in_from_or_lateral()
                and query.has_ancestor(tbl.get_nearest_parent_of_type(Query))
            ]
            for table in correlation_tables:
                if not namespace or table.alias_or_name.identifier(False) == namespace:
                    if await table.add_ref_column(self, ctx):
                        found.append(table)

        if found:
            return found

        # Check for ctes
        alpha_query = self.get_furthest_parent()
        direct_table_names = {
            direct_table.alias_or_name.identifier() for direct_table in direct_tables
        }
        if isinstance(alpha_query, Query) and alpha_query.ctes:
            # Get the column name we're looking for
            column_name = self.name.name
            for cte in alpha_query.ctes:
                cte_name = cte.alias_or_name.identifier(False)
                if cte_name == namespace or (
                    not namespace and cte_name in direct_table_names
                ):
                    # Quick check: see if CTE projection has a column with this name
                    # before triggering expensive compilation
                    if cte._columns:
                        # CTE already compiled, use fast path
                        if await cte.add_ref_column(self, ctx):
                            found.append(cte)
                    else:
                        # Check if the CTE's projection might have this column
                        # by looking at alias names in the projection
                        might_have_column = False
                        for proj_expr in cte.select.projection:
                            if hasattr(proj_expr, "alias_or_name"):
                                if proj_expr.alias_or_name.name == column_name:
                                    might_have_column = True
                                    break
                            elif hasattr(proj_expr, "name") and hasattr(
                                proj_expr.name,
                                "name",
                            ):
                                if proj_expr.name.name == column_name:
                                    might_have_column = True
                                    break
                        if might_have_column:
                            if await cte.add_ref_column(self, ctx):
                                found.append(cte)

        # If nothing was found in the initial AST, traverse through dimensions graph
        # to find another table in DJ that could be its origin
        to_process = collections.deque([(table, []) for table in direct_tables])
        processed = set()
        while to_process:
            current_table, path = to_process.pop()
            if current_table in processed:
                continue
            processed.add(current_table)
            if (
                not namespace
                or current_table.alias_or_name.identifier(False) == namespace
            ):
                if await current_table.add_ref_column(self, ctx):
                    found.append(current_table)
                    return found

            # If the table has a DJ node, check to see if the DJ node has dimensions,
            # which would link us to new nodes to search for this column in
            if isinstance(current_table, Table) and current_table.dj_node:
                if not isinstance(current_table.dj_node, NodeRevision):
                    current_table.set_dj_node(current_table.dj_node.current)
                for dj_col in current_table.dj_node.columns:
                    if dj_col.dimension:
                        if not ctx.dependencies_cache.get(dj_col.dimension.name):
                            ctx.dependencies_cache[
                                dj_col.dimension.name
                            ] = await DJNodeRef.get_by_name(
                                ctx.session,
                                dj_col.dimension.name,
                                options=[
                                    joinedload(DJNodeRef.current).options(
                                        selectinload(DJNode.columns),
                                    ),
                                ],
                            )
                        col_dimension = ctx.dependencies_cache.get(
                            dj_col.dimension.name,
                        )
                        if col_dimension:
                            new_table = Table(
                                name=to_namespaced_name(col_dimension.name),
                                _dj_node=col_dimension.current,
                                path=path,
                            )
                            new_table._columns = [
                                Column(
                                    name=Name(col.name),
                                    _type=col.type,
                                    _table=new_table,
                                )
                                for col in col_dimension.current.columns
                            ]
                            to_process.append((new_table, path))
                await ctx.session.refresh(current_table.dj_node, ["dimension_links"])
                for link in current_table.dj_node.dimension_links:
                    all_roles = []
                    if self.role:
                        all_roles = self.role.split(" -> ")
                    if (not link.role and not all_roles) or (link.role in all_roles):
                        await ctx.session.refresh(link, ["dimension"])
                        if link.dimension:
                            await ctx.session.refresh(link.dimension, ["current"])
                            new_table = Table(
                                name=to_namespaced_name(link.dimension.name),
                                _dj_node=link.dimension.current,
                                dimension_link=link,
                                path=path + [link],
                            )
                            await ctx.session.refresh(
                                link.dimension.current,
                                ["columns"],
                            )
                            new_table._columns = [
                                Column(
                                    name=Name(col.name),
                                    _type=col.type,
                                    _table=new_table,
                                )
                                for col in link.dimension.current.columns
                            ]
                            to_process.append((new_table, path + [link]))
        return found

    def _get_parent_query(self) -> Query | None:
        """Find the parent Query node for this column."""
        node = self.parent
        while node is not None:
            if isinstance(node, Query):
                return node
            node = getattr(node, "parent", None)
        return None

    async def compile(self, ctx: CompileContext):
        """
        Compile a column.
        Determines the table from which a column is from.
        For metric references (columns with namespace but no table source),
        resolves the type from the metric's output.
        """
        if self.is_compiled():
            return

        _start = _time.monotonic()
        try:
            return await self._compile_inner(ctx)
        finally:
            get_metrics_provider().timer(
                "dj.compile.column_compile_ms",
                (_time.monotonic() - _start) * 1000,
            )

    async def _compile_inner(self, ctx: CompileContext):
        # check if the column was already given a table
        if self.table and isinstance(self.table.parent, Column):
            await self.table.add_ref_column(self, ctx)
        else:
            found_sources = list(set(await self.find_table_sources(ctx)))
            if len(found_sources) < 1:
                # No table sources found - check if this is a metric reference
                # Only try metric resolution if:
                # 1. Column has a namespace (e.g., default.total_repair_cost)
                # 2. The parent query has NO FROM clause (derived metric pattern)
                parent_query = self._get_parent_query()
                has_from_clause = (
                    parent_query is not None and parent_query.select.from_ is not None
                )

                # Column with any namespace and no FROM clause could be:
                # 1. A metric reference: default.metric_a or ns.subns.metric_b
                # 2. A dimension attribute reference: default.dim.column
                if self.namespace and not has_from_clause:
                    # First, try to resolve as a metric node reference
                    node_name = self.identifier()
                    try:
                        dj_node = await get_dj_node(
                            ctx.session,
                            node_name,
                            {DJNodeType.METRIC},
                        )
                        if dj_node:
                            # Found a metric - get its output type
                            # Metrics have a single projection column
                            # Need to refresh to ensure columns are loaded
                            await refresh_if_needed(ctx.session, dj_node, ["columns"])
                            if dj_node.columns:
                                self._type = dj_node.columns[0].type
                                self._is_compiled = True
                                return
                            else:
                                # Metric found but no columns - this shouldn't happen
                                # Fall through to try as dimension attribute
                                pass
                    except DJErrorException:
                        pass  # Not a metric, try as dimension attribute

                    # If not a metric, try as a dimension attribute reference
                    # e.g., dimensions.date.week -> dimension node is dimensions.date,
                    # column is week
                    if len(self.namespace) >= 1:
                        namespace_parts = [n.name for n in self.namespace]
                        column_name = self.alias_or_name.name
                        potential_dim_name = ".".join(namespace_parts)

                        try:
                            dim_node = await get_dj_node(
                                ctx.session,
                                potential_dim_name,
                                {DJNodeType.DIMENSION},
                            )
                            if dim_node:
                                # Found a dimension - get the column type
                                await refresh_if_needed(
                                    ctx.session,
                                    dim_node,
                                    ["columns"],
                                )
                                for dim_col in dim_node.columns:
                                    if dim_col.name == column_name:
                                        self._type = dim_col.type
                                        self._is_compiled = True
                                        return
                        except DJErrorException:
                            pass  # Not a dimension either, fall through to error

                ctx.exception.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_COLUMN,
                        message=f"Column `{self}` does not exist on any valid table.",
                        debug={
                            "namespace": SEPARATOR.join(n.name for n in self.namespace),
                        },
                    ),
                )
                return

            if len(found_sources) > 1:
                ctx.exception.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_COLUMN,
                        message=f"Column `{self.name.name}` found in multiple tables. Consider using fully qualified name.",
                    ),
                )
                return

            source_table = cast(TableExpression, found_sources[0])
            added = await source_table.add_ref_column(self, ctx)
            if not added:
                ctx.exception.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_COLUMN,
                        message=f"Column `{self}` does not exist on any valid table.",
                        debug={
                            "namespace": SEPARATOR.join(n.name for n in self.namespace),
                        },
                    ),
                )
                return
        self._is_compiled = True

    @property
    def struct_column_name(self) -> str:
        """If this is a struct reference, the struct type's column name"""
        if self._struct_col_name is not None:
            return self._struct_col_name
        # Fallback for columns where set_struct_ref() was called without a name
        if len(self.namespace) == 1:
            return self.namespace[0].name
        return ".".join(n.name for n in self.namespace[1:])

    @property
    def struct_subscript(self) -> str:
        """If this is a struct reference, the struct type's field name"""
        return self.name.name

    def __str__(self) -> str:
        as_ = " AS " if self.as_ else " "
        alias = "" if not self.alias else f"{as_}{self.alias}"
        if self.table is not None and not isinstance(self.table, FunctionTable):
            name = (
                self.struct_column_name + "." + self.struct_subscript
                if self._is_struct_ref
                else self.name.name
            )
            ret = f"{self.name.quote_style}{name}{self.name.quote_style}"
            if table_name := self.table.alias_or_name:
                ret = (
                    (
                        table_name
                        if isinstance(table_name, str)
                        else table_name.identifier()
                    )
                    + "."
                    + ret
                )
        else:
            ret = str(self.name)
        if self.parenthesized:
            ret = f"({ret})"
        return ret + alias

    @property
    def is_struct_ref(self):
        return self._is_struct_ref


@dataclass(eq=False)
class Wildcard(Named, Expression):
    """
    Wildcard or '*' expression
    """

    __child_fields__ = ("name",)

    name: Name = field(init=False, repr=False, default_factory=lambda: Name("*"))
    _table: Table | None = field(repr=False, default=None)

    @property
    def table(self) -> Table | None:
        """
        Return the table the column was referenced from if there's one
        """
        return self._table

    def add_table(self, table: Table) -> Wildcard:
        """
        Add a referenced table
        """
        if self._table is None:
            self._table = table
        return self

    def __str__(self) -> str:
        return "*"

    @property
    def type(self) -> ColumnType:
        return WildcardType()


@dataclass(eq=False)
class TableExpression(Aliasable, Expression):
    """
    A type for table expressions
    """

    __child_fields__ = (
        "alias",
        "column_list",
    )

    column_list: list[Column] = field(default_factory=list)
    _columns: list[Expression] = field(
        default_factory=list,
    )  # all those expressions that can be had from the table; usually derived from dj node metadata for Table
    # ref (referenced) columns are columns used elsewhere from this table
    _ref_columns: list[Column] = field(init=False, repr=False, default_factory=list)

    @property
    def columns(self) -> list[Expression]:
        """
        Return the columns named in this table
        """
        col_list_names = {col.name.name for col in self.column_list}
        return [
            col
            for col in self._columns
            if isinstance(col, (Aliasable, Named))
            and (col.alias_or_name.name in col_list_names if col_list_names else True)
        ]

    @property
    def column_mapping(self) -> dict[str, Column]:
        """
        Return the columns named in this table
        """
        return {
            col.alias_or_name.name: col
            for col in self._columns
            if isinstance(col, (Aliasable, Named))
        }

    @property
    def ref_columns(self) -> set[Column]:
        """
        Return the columns referenced from this table
        """
        return self._ref_columns

    @staticmethod
    def _resolve_struct_field_path(
        struct_type: StructType,
        field_path: list[str],
    ) -> ColumnType | None:
        """
        Walk a sequence of field names through nested StructTypes.
        Returns the leaf ColumnType, or None if the path doesn't resolve.
        """
        current: ColumnType = struct_type
        for field_name in field_path:
            if not isinstance(current, StructType):
                return None
            fields_map = {f.name.name: f for f in current.fields}
            nested = fields_map.get(field_name)
            if nested is None:
                return None
            current = nested.type
        return current

    async def add_ref_column(
        self,
        column: Column,
        ctx: CompileContext | None = None,
    ) -> bool:
        """
        Add column referenced from this table. Returns True if the table has the column
        and False otherwise.

        This function handles the following cases:

        Regular columns. For example:
        (1) non-aliased columns
          `SELECT country_id AS country1 FROM countries` should match the `country_id`
          column in the table `countries`
        (2) aliased columns
          `SELECT C.country_id AS country1 FROM countries C` should match the `country_id`
          column in the table `countries` with the column namespace/table alias `C`

        Struct columns. For example:
        (1) non-aliased struct columns
          `countries` has column `identifiers` with type:
                STRUCT<country_name STR, country_code STR>
          `SELECT identifiers.country_name AS name FROM countries` should match the
          `identifier` -> `country_name` column in the table `countries`
        (2) aliased struct columns
          `countries` has column `identifiers` with type:
                STRUCT<country_name STR, country_code STR>
          `SELECT C.identifiers.country_name AS name FROM countries C` should match the
          `identifier` -> `country_name` column in the table `countries` with the column namespace/
          table alias `C`
        """
        if not self._columns:
            if ctx is None:
                raise DJErrorException(
                    "Uncompiled Table expression requested to "
                    "add Column ref without a compilation context.",
                )
            await self.compile(ctx)
        return self.add_column_reference(column)

    def add_column_reference(
        self,
        column: Column,
    ) -> bool:
        """
        Add column referenced from this table. Returns True if the table has the column
        and False otherwise.
        """
        if not isinstance(column, Alias):
            ref_col_name = column.name.name
            if matching_column := self.column_mapping.get(ref_col_name):
                self._ref_columns.append(column)
                column.add_table(self)
                column.add_expression(matching_column)
                column.add_type(matching_column.type)
                # Fast path: if we found it in column_mapping, we're done
                # (unless it's a struct type that needs special handling)
                if not (
                    hasattr(matching_column, "_type")
                    and matching_column._type
                    and isinstance(matching_column.type, StructType)
                ):
                    return True

        # For table-valued functions, add the list of columns that gets
        # returned as reference columns and compile them
        if isinstance(self, FunctionTable):
            if (
                not self.alias
                and not column.name.namespace
                or (
                    self.alias
                    and column.name.namespace
                    and self.alias == column.name.namespace
                )
            ):
                for col in self.column_list:
                    if column.name.name == col.alias_or_name.name:
                        self._ref_columns.append(column)
                        column.add_table(self)
                        column.add_expression(col)
                        column.add_type(col.type)
                        return True

        for col in self.columns:
            if isinstance(col, (Aliasable, Named)):
                if (
                    not column.alias
                    and not hasattr(column, "child")
                    and column.name.name == col.alias_or_name.name
                ):
                    self._ref_columns.append(column)
                    column.add_table(self)
                    column.add_expression(col)
                    column.add_type(col.type)
                    return True

                # For struct types we can additionally check if there's a column that matches
                # the search column's namespace and if there's a nested field that matches the
                # search column's name
                if (
                    hasattr(col, "_type")
                    and col._type
                    and isinstance(col.type, StructType)
                ) or (not hasattr(col, "_type") and isinstance(col.type, StructType)):
                    # struct column name
                    column_namespace = ".".join(
                        [name.name for name in column.namespace],
                    )
                    subscript_name = column.name.name
                    column_name = column.name.name
                    if len(column.namespace) == 2:
                        column_namespace, column_name, _ = column.column_names()

                    _col_id = col.alias_or_name.identifier(False)
                    if _col_id in (
                        column_namespace,
                        column_name,
                    ):
                        # One-level check: find subscript_name as a direct struct field.
                        # Skip when len(namespace)==2 and col_id==column_namespace —
                        # the user explicitly wrote a deeper path (e.g.
                        # struct_col.intermediate.leaf) so we must use the two-level
                        # check below to honour the full path and not short-circuit on
                        # a same-named field at the wrong depth.
                        if not (
                            len(column.namespace) == 2 and _col_id == column_namespace
                        ):
                            for type_field in col.type.fields:
                                if type_field.name.name == subscript_name:
                                    self._ref_columns.append(column)
                                    column.set_struct_ref(_col_id)
                                    column.add_table(self)
                                    column.add_expression(col)
                                    column.add_type(type_field.type)
                                    return True
                        # Two-level struct access: col is viewing_secs (StructType),
                        # column_name is wall_clock (intermediate field), and
                        # subscript_name is total (leaf field).
                        # Find column_name in col.type.fields, then subscript_name in that.
                        if _col_id == column_namespace:
                            for mid_field in col.type.fields:
                                if mid_field.name.name == column_name and isinstance(
                                    mid_field.type,
                                    StructType,
                                ):
                                    for leaf_field in mid_field.type.fields:
                                        if leaf_field.name.name == subscript_name:
                                            self._ref_columns.append(column)
                                            column.set_struct_ref(
                                                f"{column_namespace}.{column_name}",
                                            )
                                            column.add_table(self)
                                            column.add_expression(col)
                                            column.add_type(leaf_field.type)
                                            return True

                    # General deep struct access: handles any namespace depth
                    # e.g. table.a.b.c.d → find col named 'a', follow path [b, c, d]
                    # Try each position in the full name parts as the struct column pivot
                    all_parts = [n.name for n in column.namespace] + [column.name.name]
                    col_id = col.alias_or_name.identifier(False)
                    for pivot, part in enumerate(all_parts[:-1]):
                        if col_id == part and isinstance(col.type, StructType):
                            field_path = all_parts[pivot + 1 :]
                            resolved = self._resolve_struct_field_path(
                                col.type,
                                field_path,
                            )
                            if resolved is not None:
                                self._ref_columns.append(column)
                                struct_col_name = (
                                    col_id
                                    if len(field_path) == 1
                                    else col_id + "." + ".".join(field_path[:-1])
                                )
                                column.set_struct_ref(struct_col_name)
                                column.add_table(self)
                                column.add_expression(col)
                                column.add_type(resolved)
                                return True
                            # Field path not found in the struct — store a hint so the
                            # error message can list the available fields instead of the
                            # generic "Cannot resolve type" message.
                            available = [f.name.name for f in col.type.fields]
                            close = difflib.get_close_matches(
                                field_path[0],
                                available,
                                n=3,
                                cutoff=0.6,
                            )
                            if close:
                                suggestion = ", ".join(f"`{c}`" for c in close)
                                hint = f"Did you mean {suggestion}?"
                            else:
                                hint = (
                                    f"Available top-level fields: "
                                    f"{', '.join(f'`{f}`' for f in available)}"
                                )
                            column._struct_hint = (
                                f"Field path '{'.'.join(field_path)}' not found in struct"
                                f" '{col_id}'. {hint}"
                            )
        return False

    def is_compiled(self) -> bool:
        return bool(self._columns) or self._is_compiled

    def in_from_or_lateral(self) -> bool:
        """
        Determines if the table expression is referenced in a From clause
        """

        if from_ := self.get_nearest_parent_of_type(From):
            return from_.get_nearest_parent_of_type(
                Select,
            ) is self.get_nearest_parent_of_type(Select)
        if lateral := self.get_nearest_parent_of_type(LateralView):
            return lateral.get_nearest_parent_of_type(
                Select,
            ) is self.get_nearest_parent_of_type(Select)
        return False


@dataclass(eq=False)
class Table(TableExpression, Named):
    """
    A type for tables
    """

    __child_fields__ = (
        "name",
        "alias",
        "column_list",
        "path",
    )

    _dj_node: DJNode | None = field(repr=False, default=None)
    dimension_link: DimensionLink | None = field(repr=False, default=None)
    path: list[Table] | None = field(repr=False, default=None)

    @property
    def dj_node(self) -> DJNode | None:
        """
        Return the dj_node referenced by this table
        """
        return self._dj_node

    def set_dj_node(self, dj_node: DJNode) -> Table:
        """
        Set dj_node referenced by this table
        """
        self._dj_node = dj_node
        return self

    def __str__(self) -> str:
        table_str = str(self.name)
        if self.alias:
            as_ = " AS " if self.as_ else " "
            table_str += f"{as_}{self.alias}"
        return table_str

    def is_compiled(self) -> bool:
        return super().is_compiled() and (self.dj_node is not None)

    def set_alias(self: TNode, alias: Name) -> TNode:
        self.alias = alias
        for col in self._columns:
            if col.table:
                col.table.alias = self.alias
        return self

    async def compile(self, ctx: CompileContext):
        # things we can validate here:
        # - if the node is a dimension in a groupby, is it joinable?
        if self.is_compiled():
            return

        _start = _time.monotonic()
        self._is_compiled = True

        table_name = self.identifier(quotes=False)

        # Skip DB lookup for names that don't look like DJ nodes
        if SEPARATOR not in table_name:
            return

        try:
            if not self.dj_node:
                db_node = ctx.dependencies_cache.get(table_name)
                if db_node:
                    # Cache may contain either Node objects (with .current →
                    # NodeRevision) or bare NodeRevision objects (stored by
                    # get_dj_node which returns .current by default).
                    if not isinstance(db_node, NodeRevision) and hasattr(
                        db_node,
                        "current",
                    ):
                        await refresh_if_needed(ctx.session, db_node, ["current"])
                        dj_node = db_node.current
                    else:
                        dj_node = db_node
                    await refresh_if_needed(ctx.session, dj_node, ["columns"])
                else:
                    # Include METRIC nodes to support derived metrics (metrics that reference
                    # other metrics). This allows metric references in FROM clauses.
                    dj_node = await get_dj_node(
                        ctx.session,
                        table_name,
                        {
                            DJNodeType.SOURCE,
                            DJNodeType.TRANSFORM,
                            DJNodeType.DIMENSION,
                            DJNodeType.METRIC,
                        },
                    )
                    # Cache successful lookups in context
                    ctx.dependencies_cache[table_name] = dj_node
                self.set_dj_node(dj_node)
            # Use proposed column overrides when available (impact preview / dryrun).
            # Applied after dj_node is set so is_compiled() stays consistent.
            if (
                table_name in ctx.column_overrides
                and ctx.column_overrides[table_name] is not None
            ):
                self._columns = [
                    Column(Name(col.name), _type=col.type, _table=self)
                    for col in ctx.column_overrides[table_name]
                ]
            else:
                self._columns = [
                    Column(Name(col.name), _type=col.type, _table=self)
                    for col in self.dj_node.columns
                ]
        except DJErrorException as exc:
            # Don't cache failed lookups - the node might be created later
            # Only the pattern-based checks above should add to the cache
            ctx.exception.errors.append(exc.dj_error)
        finally:
            get_metrics_provider().timer(
                "dj.compile.table_compile_ms",
                (_time.monotonic() - _start) * 1000,
            )


class Operation(Expression):
    """
    A type to overarch types that operate on other expressions
    """

    __child_fields__ = ()


class UnaryOpKind(DJEnum):
    """
    The accepted unary operations
    """

    Exists = "EXISTS"
    Not = "NOT"

    def __str__(self):
        return self.value


@dataclass(eq=False)
class UnaryOp(Operation):
    """
    An operation that operates on a single expression
    """

    __child_fields__ = ("expr",)

    op: UnaryOpKind
    expr: Expression

    def __str__(self) -> str:
        ret = f"{self.op} {self.expr}"
        if self.parenthesized:
            return f"({ret})"
        return ret

    @property
    def type(self) -> ColumnType:
        type_ = self.expr.type

        def raise_unop_exception():
            raise DJParseException(
                f"Incompatible type in unary operation {self}. Got {type} in {self}.",
            )

        if self.op == UnaryOpKind.Not:
            if isinstance(type_, BooleanType):
                return type_
            raise_unop_exception()
        if self.op == UnaryOpKind.Exists:
            if isinstance(type_, BooleanType):
                return type_
            raise_unop_exception()

        raise DJParseException(f"Unary operation {self.op} not supported!")


class ArithmeticUnaryOpKind(DJEnum):
    """
    Arithmetic unary operations
    """

    Minus = "-"
    Plus = "+"
    BitwiseNot = "~"

    def __str__(self):
        return self.value


@dataclass(eq=False)
class ArithmeticUnaryOp(Operation):
    """
    An operation that operates on a single expression
    """

    __child_fields__ = ("expr",)

    op: ArithmeticUnaryOpKind
    expr: Expression

    def __str__(self) -> str:
        ret = f"{self.op}{self.expr}"
        if self.parenthesized:
            return f"({ret})"
        return ret

    @property
    def type(self) -> ColumnType:
        return self.expr.type


class BinaryOpKind(DJEnum):
    """
    The DJ AST accepted binary operations
    """

    And = "AND"
    LogicalAnd = "&&"
    Or = "OR"
    LogicalOr = "||"
    Is = "IS"
    Eq = "="
    NotEq = "<>"
    NotEquals = "!="
    Gt = ">"
    Lt = "<"
    GtEq = ">="
    LtEq = "<="
    BitwiseOr = "|"
    BitwiseAnd = "&"
    BitwiseXor = "^"
    Multiply = "*"
    Divide = "/"
    Plus = "+"
    Minus = "-"
    Modulo = "%"
    NullSafeEq = "<=>"


@dataclass(eq=False)
class BinaryOp(Operation):
    """
    Represents an operation that operates on two expressions
    """

    __child_fields__ = (
        "left",
        "right",
    )

    op: BinaryOpKind
    left: Expression
    right: Expression
    use_alias_as_name: bool | None = False

    @classmethod
    def And(
        cls,
        left: Expression | None = None,
        right: Expression | None = None,
        *rest: Expression,
    ) -> BinaryOp | Expression | None:
        """
        Create a BinaryOp of kind BinaryOpKind.And rolling up all expressions.
        Tolerates 0/1 args so that callers may safely `.And(*conditions)` an empty list.

        An OR operand is parenthesized, since AND binds tighter than OR.
        """
        if left is None:
            return None
        if right is None:
            return left

        def group(expr: Expression) -> Expression:
            if (
                isinstance(expr, BinaryOp)
                and expr.op == BinaryOpKind.Or
                and not expr.parenthesized
            ):
                expr = deepcopy(expr)
                expr.parenthesized = True
            return expr

        return reduce(
            lambda left, right: BinaryOp(
                BinaryOpKind.And,
                group(left),
                group(right),
            ),
            (left, right, *rest),
        )

    @classmethod
    def Eq(
        cls,
        left: Expression,
        right: Expression | None,
        use_alias_as_name: bool | None = False,
    ) -> BinaryOp | Expression:
        """
        Create a BinaryOp of kind BinaryOpKind.Eq
        """
        if right is None:  # pragma: no cover
            return left
        return BinaryOp(
            BinaryOpKind.Eq,
            left,
            right,
            use_alias_as_name=use_alias_as_name,
        )

    def __str__(self) -> str:
        left, right = self.left, self.right
        if self.use_alias_as_name:
            if isinstance(self.right, Column) and self.right.alias:
                right = self.right.copy().use_alias_as_name()
            if isinstance(self.left, Column) and self.left.alias:
                left = self.left.copy().use_alias_as_name()

        # For Druid dialect, convert division to SAFE_DIVIDE to avoid
        # runtime division-by-zero errors (Druid's NULLIF doesn't always
        # protect against this due to vectorized execution)
        dialect = get_render_dialect()
        if (
            dialect is not None
            and str(dialect) == "druid"
            and self.op == BinaryOpKind.Divide
        ):
            ret = f"SAFE_DIVIDE({left}, {right})"
        else:
            ret = f"{left} {self.op.value} {right}"

        if self.parenthesized:
            return f"({ret})"
        return ret

    # Module-level constant for numeric type ordering (avoids repeated instantiation)
    _NUMERIC_TYPES_ORDER = {
        "double": 0,
        "float": 1,
        "bigint": 2,
        "int": 3,
    }

    @property
    def type(self) -> ColumnType:
        kind = self.op
        left_type = self.left.type
        right_type = self.right.type

        def raise_binop_exception():
            raise DJParseException(
                "Incompatible types in binary operation "
                f"{self}. Got left {left_type}, right {right_type}.",
            )

        numeric_types = self._NUMERIC_TYPES_ORDER

        def resolve_numeric_types_binary_operations(
            left: ColumnType,
            right: ColumnType,
        ):
            if not left.is_compatible(right):
                raise_binop_exception()
            if str(left) in numeric_types and str(right) in numeric_types:
                if str(left) == str(right):
                    return left
                if numeric_types[str(left)] > numeric_types[str(right)]:
                    return right
                return left
            return left

        def check_integer_types(left, right):
            if str(left) == "int" and str(right) == "int":
                return IntegerType()
            return raise_binop_exception()

        def handle_logical_or_operator(
            left: ColumnType,
            right: ColumnType,
        ) -> ColumnType:
            """
            Handle || operator which means string concatenation in Spark/PostgreSQL
            when used with strings, or logical OR when used with booleans.
            """
            if isinstance(left, StringBase) and isinstance(right, StringBase):
                return left
            return BooleanType()

        BINOP_TYPE_COMBO_LOOKUP: dict[
            BinaryOpKind,
            Callable[[ColumnType, ColumnType], ColumnType],
        ] = {
            BinaryOpKind.And: lambda left, right: BooleanType(),
            BinaryOpKind.Or: lambda left, right: BooleanType(),
            BinaryOpKind.LogicalAnd: lambda left, right: BooleanType(),
            BinaryOpKind.LogicalOr: handle_logical_or_operator,
            BinaryOpKind.Is: lambda left, right: BooleanType(),
            BinaryOpKind.Eq: lambda left, right: BooleanType(),
            BinaryOpKind.NotEq: lambda left, right: BooleanType(),
            BinaryOpKind.NotEquals: lambda left, right: BooleanType(),
            BinaryOpKind.Gt: lambda left, right: BooleanType(),
            BinaryOpKind.Lt: lambda left, right: BooleanType(),
            BinaryOpKind.GtEq: lambda left, right: BooleanType(),
            BinaryOpKind.LtEq: lambda left, right: BooleanType(),
            BinaryOpKind.BitwiseOr: check_integer_types,
            BinaryOpKind.BitwiseAnd: check_integer_types,
            BinaryOpKind.BitwiseXor: check_integer_types,
            BinaryOpKind.Multiply: resolve_numeric_types_binary_operations,
            BinaryOpKind.Divide: resolve_numeric_types_binary_operations,
            BinaryOpKind.Plus: resolve_numeric_types_binary_operations,
            BinaryOpKind.Minus: resolve_numeric_types_binary_operations,
            BinaryOpKind.Modulo: check_integer_types,
        }
        return BINOP_TYPE_COMBO_LOOKUP[kind](left_type, right_type)

    async def compile(self, ctx: CompileContext):
        """
        Compile a DJ Node. By default, we call compile on all immediate children of this node.
        """
        if self._is_compiled:
            return
        for child in self.children:
            if not child.is_compiled():
                await child.compile(ctx)
                child._is_compiled = True
        self._is_compiled = True


@dataclass(eq=False)
class FrameBound(Expression):
    """
    Represents frame bound in a window function
    """

    __child_fields__ = ()

    start: str
    stop: str

    def __str__(self) -> str:
        return f"{self.start} {self.stop}"


@dataclass(eq=False)
class Frame(Expression):
    """
    Represents frame in window function
    """

    __child_fields__ = (
        "start",
        "end",
    )

    frame_type: str
    start: FrameBound
    end: FrameBound | None = None

    def __str__(self) -> str:
        end = f" AND {self.end}" if self.end else ""
        between = " BETWEEN" if self.end else ""
        return f"{self.frame_type}{between} {self.start}{end}"


@dataclass(eq=False)
class Over(Expression):
    """
    Represents a function used in a statement
    """

    __child_fields__ = (
        "partition_by",
        "order_by",
        "window_frame",
    )

    partition_by: list[Expression] = field(default_factory=list)
    order_by: list[SortItem] = field(default_factory=list)
    window_frame: Frame | None = None

    def __str__(self) -> str:
        partition_by = (  # pragma: no cover
            " PARTITION BY " + ", ".join(str(exp) for exp in self.partition_by)
            if self.partition_by
            else ""
        )
        order_by = (
            " ORDER BY " + ", ".join(str(exp) for exp in self.order_by)
            if self.order_by
            else ""
        )
        consolidated_by = "\n".join(
            po_by for po_by in (partition_by, order_by) if po_by
        )
        window_frame = f" {self.window_frame}" if self.window_frame else ""
        return f"OVER ({consolidated_by}{window_frame})"


class SetQuantifier(DJEnum):
    """
    The accepted set quantifiers
    """

    All = "ALL"
    Distinct = "DISTINCT"

    def __str__(self):
        return self.value


@dataclass(eq=False)
class Function(Named, Operation):
    """
    Represents a function used in a statement
    """

    __child_fields__ = (
        "name",
        "args",
        "over",
    )

    args: list[Expression] = field(default_factory=list)
    quantifier: SetQuantifier | None = None
    over: Over | None = None
    args_compiled: bool = False

    def __new__(
        cls,
        name: Name,
        args: list[Expression],
        quantifier: str = "",
        over: Over | None = None,
    ):
        # Check if function is a table-valued function
        if (
            hasattr(name, "name")
            and not quantifier
            and over is None
            and name.name.upper() in table_function_registry
        ):
            return FunctionTable(name, args=args)

        # If not, create a new Function object
        return super().__new__(cls)

    def __getnewargs__(self):
        return self.name, self.args

    def __str__(self) -> str:
        if self.name.name.upper() in function_registry and self.is_runtime():
            return self.function().substitute()

        # Get dialect-specific function name if rendering for a specific dialect
        func_name = str(self.name)
        dialect = get_render_dialect()
        if dialect is not None and self.name.name.upper() in function_registry:
            func_class = function_registry[self.name.name.upper()]
            if (
                hasattr(func_class, "dialect_names")
                and dialect in func_class.dialect_names
            ):
                func_name = func_class.dialect_names[dialect]

        over = f" {self.over} " if self.over else ""
        quantifier = f" {self.quantifier} " if self.quantifier else ""
        ret = (
            f"{func_name}({quantifier}{', '.join(str(arg) for arg in self.args)}){over}"
        )
        if dialect is not None and str(dialect) == "spark":
            ret = _trino_only_call_for_spark(self.name.name, ret)
        if self.parenthesized:
            ret = f"({ret})"
        return ret

    def function(self):
        return function_registry[self.name.name.upper()]

    def is_aggregation(self) -> bool:
        if self.function().is_aggregation:
            return True
        return super().is_aggregation()

    def is_runtime(self) -> bool:
        return self.function().is_runtime

    @property
    def type(self) -> ColumnType:
        # Set by deployment type inference when the registry can't type the call
        if (override := getattr(self, "_type_override", None)) is not None:
            return override
        return self.function().infer_type(*self.args)

    async def compile(self, ctx: CompileContext):
        """
        Compile a function
        """
        self._is_compiled = True
        for arg in self.args:
            if not arg.is_compiled():
                await arg.compile(ctx)
                arg._is_compiled = True

        # FIXME: We currently catch this exception because we are unable
        # to infer types for nested lambda functions. For the time being, an easy workaround is to
        # add a CAST(...) wrapper around the nested lambda function so that the type hard-coded by
        # the argument to CAST
        try:
            self.function().compile_lambda(*self.args)
        except DJParseException as parse_exc:
            if "Cannot resolve type of column" in parse_exc.message:
                logger.warning(parse_exc)
            else:
                raise parse_exc

        for child in self.children:
            if not child.is_compiled():
                await child.compile(ctx)
                child._is_compiled = True


class Value(Expression):
    """
    Base class for all values number, string, boolean
    """

    __child_fields__ = ()

    def is_aggregation(self) -> bool:
        return False


@dataclass(eq=False)
class Null(Value):
    """
    Null value
    """

    __child_fields__ = ()

    def __str__(self) -> str:
        return "NULL"

    @property
    def type(self) -> ColumnType:
        return NullType()


@dataclass(eq=False)
class Number(Value):
    """
    Number value
    """

    __child_fields__ = ()

    value: float | int | decimal.Decimal
    _type: IntegerBase | None = None

    def __post_init__(self):
        super().__post_init__()

        if (
            not isinstance(self.value, float)
            and not isinstance(self.value, int)
            and not isinstance(self.value, decimal.Decimal)
        ):
            cast_exceptions = []
            numeric_types = [int, float, decimal.Decimal]
            for cast_type in numeric_types:
                try:
                    self.value = cast_type(self.value)
                    break
                except (ValueError, OverflowError) as exception:
                    cast_exceptions.append(exception)
            if len(cast_exceptions) >= len(numeric_types):
                raise DJParseException(message="Not a valid number!")

    def __str__(self) -> str:
        return str(self.value)

    @property
    def type(self) -> ColumnType:
        """
        Determine the type of the numeric expression.
        """
        # We won't assume that anyone wants SHORT by default
        if isinstance(self.value, int):
            check_types = (self._type,) if self._type else (IntegerType(), BigIntType())
            for integer_type in check_types:
                if integer_type.check_bounds(self.value):
                    return integer_type

            raise DJParseException(
                f"No Integer type of {check_types} can hold the value {self.value}.",
            )
        #
        # # Arbitrary-precision floating point
        # if isinstance(self.value, decimal.Decimal):
        #     return DecimalType.parse(self.value)

        # Double-precision floating point
        if not (1.18e-38 <= abs(self.value) <= 3.4e38):
            return DoubleType()

        # Single-precision floating point
        return FloatType()


@dataclass(eq=False)
class String(Value):
    """
    String value
    """

    __child_fields__ = ()

    value: str

    def __str__(self) -> str:
        return self.value

    @property
    def type(self) -> ColumnType:
        return StringType()


@dataclass(eq=False)
class Boolean(Value):
    """
    Boolean True/False value
    """

    __child_fields__ = ()

    value: bool

    def __str__(self) -> str:
        return str(self.value)

    @property
    def type(self) -> ColumnType:
        return BooleanType()


@dataclass(eq=False)
class IntervalUnit(Value):
    """
    Interval unit value
    """

    __child_fields__ = ("value",)

    unit: str
    value: Number | None = None

    def __str__(self) -> str:
        return f"{self.value or ''} {self.unit}"


@dataclass(eq=False)
class Interval(Value):
    """
    Interval value
    """

    __child_fields__ = (
        "from_",
        "to",
    )

    from_: list[IntervalUnit]
    to: IntervalUnit | None = None

    def __str__(self) -> str:
        to = f"TO {self.to}" if self.to else ""
        return f"INTERVAL {' '.join(str(interval) for interval in self.from_)} {to}"

    @property
    def type(self) -> ColumnType:
        """
        Determine the type of the interval expression.
        """
        units = ["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"]
        years_months_units = {"YEAR", "MONTH"}
        days_seconds_units = {"DAY", "HOUR", "MINUTE", "SECOND"}
        from_ = [DateTimeBase.Unit(f.unit) for f in self.from_]
        if all(unit.unit in years_months_units for unit in self.from_):
            if (
                self.to is None
                or self.to.unit is None
                or self.to.unit in years_months_units
            ):
                # If all the units in the from_ list are YEAR or MONTH, the interval
                # is a YearMonthInterval
                return YearMonthIntervalType(
                    sorted(from_, key=lambda u: units.index(u))[0],
                    self.to,
                )
        elif all(unit.unit in days_seconds_units for unit in self.from_):
            if (
                self.to is None
                or self.to.unit is None
                or self.to.unit in days_seconds_units
            ):
                # If the to_ attribute is None or its unit is DAY, HOUR, MINUTE, or
                # SECOND, the interval is a DayTimeInterval
                return DayTimeIntervalType(
                    sorted(from_, key=lambda u: units.index(u))[0],
                    self.to,
                )
        raise DJParseException(f"Invalid interval type specified in {self}.")


@dataclass(eq=False)
class Struct(Value):
    """
    Struct value
    """

    __child_fields__ = ("values",)

    values: list[Aliasable]

    def __str__(self):
        inner = ", ".join(str(value) for value in self.values)
        return f"STRUCT({inner})"


@dataclass(eq=False)
class Predicate(Operation):
    """
    Represents a predicate
    """

    __child_fields__ = ()

    negated: bool = False

    @property
    def type(self) -> ColumnType:
        return BooleanType()


@dataclass(eq=False)
class Between(Predicate):
    """
    A between statement
    """

    __child_fields__ = (
        "expr",
        "low",
        "high",
    )

    expr: Expression = field(default_factory=Expression)
    low: Expression = field(default_factory=Expression)
    high: Expression = field(default_factory=Expression)

    def __str__(self) -> str:
        not_ = "NOT " if self.negated else ""
        between = f"{not_}{self.expr} BETWEEN {self.low} AND {self.high}"
        if self.parenthesized:
            between = f"({between})"
        return between

    @property
    def type(self) -> ColumnType:
        expr_type = self.expr.type
        low_type = self.low.type
        high_type = self.high.type
        if expr_type == low_type == high_type:
            return BooleanType()
        raise DJParseException(
            f"BETWEEN expects all elements to have the same type got "
            f"{expr_type} BETWEEN {low_type} AND {high_type} in {self}.",
        )


@dataclass(eq=False)
class In(Predicate):
    """
    An in expression
    """

    __child_fields__ = (
        "expr",
        "source",
    )

    expr: Expression = field(default_factory=Expression)
    source: list[Expression] | Select = field(default_factory=Expression)

    def __str__(self) -> str:
        not_ = "NOT " if self.negated else ""
        source = (
            str(self.source)
            if isinstance(self.source, Select)
            else "(" + ", ".join(str(exp) for exp in self.source) + ")"
        )
        return f"{self.expr} {not_}IN {source}"


@dataclass(eq=False)
class Rlike(Predicate):
    """
    A regular expression match statement
    """

    __child_fields__ = (
        "expr",
        "pattern",
    )

    expr: Expression = field(default_factory=Expression)
    pattern: Expression = field(default_factory=Expression)

    def __str__(self) -> str:
        not_ = "NOT " if self.negated else ""
        return f"{not_}{self.expr} RLIKE {self.pattern}"


@dataclass(eq=False)
class Like(Predicate):
    """
    A string pattern matching statement
    """

    __child_fields__ = (
        "expr",
        "patterns",
    )

    expr: Expression = field(default_factory=Expression)
    quantifier: str = ""
    patterns: list[Expression] = field(default_factory=list)
    escape_char: str | None = None
    case_sensitive: bool | None = True

    def __str__(self) -> str:
        not_ = "NOT " if self.negated else ""
        if self.quantifier:  # quantifier means a pattern with multiple elements
            pattern = f"({', '.join(str(p) for p in self.patterns)})"
        else:
            pattern = self.patterns
        escape_char = f" ESCAPE '{self.escape_char}'" if self.escape_char else ""
        quantifier = f"{self.quantifier} " if self.quantifier else ""
        like_type = "LIKE" if self.case_sensitive else "ILIKE"
        return f"{not_}{self.expr} {like_type} {quantifier}{pattern}{escape_char}"

    @property
    def type(self) -> ColumnType:
        expr_type = self.expr.type
        if expr_type == StringType():
            return BooleanType()
        raise DJParseException(
            f"Incompatible type for {self}: {expr_type}. Expected STR",
        )


@dataclass(eq=False)
class IsNull(Predicate):
    """
    A null check statement
    """

    __child_fields__ = ("expr",)

    expr: Expression = field(default_factory=Expression)

    def __str__(self) -> str:
        not_ = "NOT " if self.negated else ""
        return f"{self.expr} IS {not_}NULL"

    @property
    def type(self) -> ColumnType:
        return BooleanType()


@dataclass(eq=False)
class IsBoolean(Predicate):
    """
    A boolean check statement
    """

    __child_fields__ = ("expr",)

    expr: Expression = field(default_factory=Expression)
    value: str = "UNKNOWN"

    def __str__(self) -> str:
        not_ = "NOT " if self.negated else ""
        return f"{self.expr} IS {not_}{self.value}"

    @property
    def type(self) -> ColumnType:
        return BooleanType()


@dataclass(eq=False)
class IsDistinctFrom(Predicate):
    """
    A distinct from check statement
    """

    __child_fields__ = (
        "expr",
        "right",
    )

    expr: Expression = field(default_factory=Expression)
    right: Expression = field(default_factory=Expression)

    def __str__(self) -> str:
        not_ = "NOT " if self.negated else ""
        return f"{self.expr} IS {not_}DISTINCT FROM {self.right}"

    @property
    def type(self) -> ColumnType:
        return BooleanType()


@dataclass(eq=False)
class Case(Expression):
    """
    A case statement of branches
    """

    __child_fields__ = (
        "expr",
        "conditions",
        "else_result",
        "operand",
        "results",
    )

    expr: Expression | None = None
    conditions: list[Expression] = field(default_factory=list)
    else_result: Expression | None = None
    operand: Expression | None = None
    results: list[Expression] = field(default_factory=list)

    def __str__(self) -> str:
        branches = "\n\tWHEN ".join(
            f"{(cond)} THEN {(result)}"
            for cond, result in zip(self.conditions, self.results)
        )
        else_ = f"ELSE {(self.else_result)}" if self.else_result else ""
        expr = "" if self.expr is None else f" {self.expr} "
        ret = f"""CASE {expr}
        WHEN {branches}
        {else_}
    END"""
        if self.parenthesized:
            return f"({ret})"
        return ret

    @property
    def type(self) -> ColumnType:
        result_types = [
            res.type
            for res in self.results + ([self.else_result] if self.else_result else [])
            if res.type
        ]
        if not all(result_types[0].is_compatible(res) for res in result_types):
            raise DJParseException(
                f"Not all the same type in CASE! Found: {', '.join([str(type_) for type_ in result_types])}",
            )
        return result_types[0]


@dataclass(eq=False)
class Subscript(Expression):
    """
    Represents a subscript expression
    """

    __child_fields__ = (
        "expr",
        "index",
    )

    expr: Expression
    index: Expression

    def __str__(self) -> str:
        return f"{self.expr}[{self.index}]"

    @property
    def type(self) -> ColumnType:
        if isinstance(self.expr.type, MapType):
            type_ = cast(MapType, self.expr.type)
            return type_.value.type
        if isinstance(self.expr.type, StructType):
            key = self.index.value.replace("'", "")
            nested_field = self.expr.type.fields_mapping.get(key)
            if nested_field is None:
                raise DJParseException(f"Field '{key}' not found in '{self.expr}'")
            return nested_field.type
        return cast(ListType, self.expr.type).element.type


@dataclass(eq=False)
class Lambda(Expression):
    """
    Represents a lambda expression
    """

    __child_fields__ = (
        "identifiers",
        "expr",
    )

    identifiers: list[Name]
    expr: Expression

    def __str__(self) -> str:
        if len(self.identifiers) == 1:
            id_str = self.identifiers[0]
        else:
            id_str = "(" + ", ".join(str(iden) for iden in self.identifiers) + ")"
        return f"{id_str}->{self.expr}"

    @property
    def type(self) -> ColumnType | list[ColumnType]:
        """
        The return type of the lambda function
        """
        return self.expr.type


@dataclass(eq=False)
class JoinCriteria(Node):
    """
    Represents the criteria for a join relation in a FROM clause
    """

    __child_fields__ = (
        "on",
        "using",
    )

    on: Expression | None = None
    using: list[Named] | None = None

    def __str__(self) -> str:
        if self.on:
            return f"ON {self.on}"
        else:
            id_list = ", ".join(str(iden) for iden in self.using)
            return f"USING ({id_list})"


@dataclass(eq=False)
class Join(Node):
    """
    Represents a join relation in a FROM clause
    """

    __child_fields__ = (
        "right",
        "criteria",
    )

    join_type: str
    right: Expression
    criteria: JoinCriteria | None = None
    lateral: bool = False
    natural: bool = False

    def __str__(self) -> str:
        parts = []
        if self.natural:
            parts.append("NATURAL")
        if self.join_type:
            parts.append(f"{str(self.join_type).upper().strip()}")
        parts.append("JOIN")
        if self.lateral:
            parts.append("LATERAL")
        parts.append(str(self.right))
        if self.criteria:
            parts.append(f"{self.criteria}")
        return " ".join(parts)


@dataclass(eq=False)
class InlineTable(TableExpression, Named):
    """
    An inline table
    """

    __child_fields__ = (
        "name",
        "alias",
        "column_list",
        "values",
    )

    values: list[Expression] = field(default_factory=list)
    explicit_columns: bool = False

    def __str__(self) -> str:
        values = "VALUES " + ",\n\t".join(
            [f"({', '.join([str(col) for col in row])})" for row in self.values],
        )
        inline_alias = self.alias_or_name.name if self.alias_or_name else ""
        alias = inline_alias + (
            f"({', '.join([col.alias_or_name.name for col in self.columns])})"
            if self.explicit_columns
            else ""
        )
        return f"{values} AS {alias}" if alias else values


@dataclass(eq=False)
class FunctionTableExpression(TableExpression, Named, Operation):
    """
    An uninitializable Type for FunctionTable for use as a
    default where a FunctionTable is required but succeeds optional fields
    """

    __child_fields__ = (
        "name",
        "alias",
        "column_list",
        "args",
    )

    args: list[Expression] = field(default_factory=list)


class FunctionTable(FunctionTableExpression):
    """
    Represents a table-valued function used in a statement
    """

    __child_fields__ = (
        "name",
        "alias",
        "column_list",
        "args",
    )

    def __str__(self) -> str:
        cols = (
            f" {', '.join(col.name.name for col in self.column_list)}"
            if self.column_list
            else ""
        )
        args_str = f"({', '.join(str(col) for col in self.args)})" if self.args else ""

        # UNNEST / EXPLODE outside a lateral view need their column list wrapped
        # in parens (e.g. `UNNEST(arr) AS t(x)`). With no column list — common
        # when EXPLODE is used as a scalar inside CAST(...) — we must NOT emit
        # an empty `()`, which would render as `explode(arr)()` and fail to parse.
        wraps_column_list = bool(cols) and (
            self.name.name.upper() == "UNNEST"
            or (
                self.name.name.upper() == "EXPLODE"
                and not isinstance(self.parent, LateralView)
            )
        )
        column_list_str = f"({cols})" if wraps_column_list else f"{cols}"

        # AS placement depends on whether there's a column list:
        #   With cols (LATERAL VIEW shape): ``EXPLODE(arr) tab AS (c1, c2)``
        #     — alias names a table, AS sits between alias and the column list.
        #   Without cols (scalar/expression usage): ``EXPLODE(arr) AS hour``
        #     — alias names the single output column, AS goes before it.
        if cols:
            alias = f" {self.alias}" if self.alias else ""
            as_ = " AS " if self.as_ else ""
            return f"{self.name}{args_str}{alias}{as_}{column_list_str}"
        if self.alias:
            as_keyword = "AS " if self.as_ else ""
            return f"{self.name}{args_str} {as_keyword}{self.alias}"
        return f"{self.name}{args_str}"

    def set_alias(self: TNode, alias: Name) -> TNode:
        self.alias = alias
        return self

    async def _type(self, ctx: CompileContext | None = None) -> list[NestedField]:
        name = self.name.name.upper()
        dj_func = table_function_registry[name]
        arg_types = []
        for arg in self.args:
            if ctx:
                await arg.compile(ctx)
            arg_types.append(arg.type)
        return dj_func.infer_type(*arg_types)

    async def compile(self, ctx):
        if self.is_compiled():
            return
        self._is_compiled = True
        types = await self._type(ctx)
        for type, col in zip_longest(types, self.column_list):
            if self.column_list:
                if (type is None) or (col is None):
                    ctx.exception.errors.append(
                        DJError(
                            code=ErrorCode.INVALID_SQL_QUERY,
                            message=(
                                "Found different number of columns than types"
                                f" in {self}."
                            ),
                            context=str(self),
                        ),
                    )
                    break
            else:
                col = Column(type.name)

            col.add_type(type.type)
            self._columns.append(col)


@dataclass(eq=False)
class LateralView(Node):
    """
    Represents a lateral view expression
    """

    __child_fields__ = ("func",)

    outer: bool = False
    func: FunctionTableExpression = field(default_factory=FunctionTableExpression)

    def __str__(self) -> str:
        parts = ["LATERAL VIEW"]
        if self.outer:
            parts.append(" OUTER")
        parts.append(f" {self.func}")
        return "".join(parts)


@dataclass(eq=False)
class Relation(Node):
    """
    Represents a relation
    """

    __child_fields__ = (
        "primary",
        "extensions",
    )

    primary: Expression
    extensions: list[Join] = field(default_factory=list)

    def __str__(self) -> str:
        if self.extensions:
            extensions = " " + "\n".join([str(ext) for ext in self.extensions])
        else:
            extensions = ""
        return f"{self.primary}{extensions}"


@dataclass(eq=False)
class From(Node):
    """
    Represents the FROM clause of a SELECT statement
    """

    __child_fields__ = ("relations",)

    relations: list[Relation] = field(default_factory=list)

    def __str__(self) -> str:
        parts = ["FROM "]
        parts += ",\n".join([str(r) for r in self.relations])

        return "".join(parts)

    @classmethod
    def Table(cls, table_name: str):
        """
        Create a FROM clause sourcing from this table name
        """
        return From(
            relations=[
                Relation(
                    primary=Table(
                        Name(table_name),
                    ),
                ),
            ],
        )


@dataclass(eq=False)
class SetOp(Node):
    """
    A set operation
    """

    __child_fields__ = ("right",)

    kind: str = ""  # Union, intersect, ...
    right: SelectExpression | None = None

    def __str__(self) -> str:
        return f"\n{self.kind}\n{self.right}"


@dataclass(eq=False)
class Cast(Expression):
    """
    A cast to a specified type
    """

    __child_fields__ = ("expression",)

    data_type: ColumnType
    expression: Expression

    def __str__(self) -> str:
        return f"CAST({self.expression} AS {str(self.data_type).upper()})"

    @property
    def type(self) -> ColumnType:
        """
        Return the type of the expression
        """
        return self.data_type

    async def compile(self, ctx: CompileContext):
        """
        In most cases we can short-circuit the CAST expression's compilation, since the output
        type is determined directly by `data_type`, so evaluating the expression is unnecessary.
        """
        for child in self.find_all(Column):
            await child.compile(ctx)

        if self.data_type:
            return


@dataclass(eq=False)
class SortItem(Node):
    """
    Defines a sort item of an expression
    """

    __child_fields__ = ("expr",)

    expr: Expression
    asc: str
    nulls: str

    def __str__(self) -> str:
        return f"{self.expr} {self.asc} {self.nulls}".strip()


@dataclass(eq=False)
class Organization(Node):
    """
    Sets up organization for the query
    """

    __child_fields__ = (
        "order",
        "sort",
    )

    order: list[SortItem] = field(default_factory=list)
    sort: list[SortItem] = field(default_factory=list)

    def __str__(self) -> str:
        ret = ""
        ret += f"ORDER BY {', '.join(str(i) for i in self.order)}" if self.order else ""
        if ret:
            ret += "\n"
        ret += f"SORT BY {', '.join(str(i) for i in self.sort)}" if self.sort else ""
        return ret


@dataclass(eq=False)
class Hint(Node):
    """
    An Spark SQL hint statement
    """

    __child_fields__ = (
        "name",
        "parameters",
    )

    name: Name
    parameters: list[Column] = field(default_factory=list)

    def __str__(self) -> str:
        params = (
            f"({', '.join(str(param) for param in self.parameters)})"
            if self.parameters
            else ""
        )
        return f"{self.name}{params}"


@dataclass(eq=False)
class SelectExpression(Aliasable, Expression):
    """
    An uninitializable Type for Select for use as a default where
    a Select is required.
    """

    __child_fields__ = (
        "alias",
        "projection",
        "from_",
        "group_by",
        "having",
        "where",
        "lateral_views",
        "set_op",
        "limit",
        "offset",
        "organization",
        "hints",
    )

    quantifier: str = ""  # Distinct, All
    projection: list[Aliasable | Expression | Column] = field(default_factory=list)
    from_: From | None = None
    group_by: list[Expression] = field(default_factory=list)
    having: Expression | None = None
    where: Expression | None = None
    lateral_views: list[LateralView] = field(default_factory=list)
    set_op: SetOp | None = None
    limit: Expression | None = None
    offset: Expression | None = None
    organization: Organization | None = None
    hints: list[Hint] | None = None

    def add_set_op(self, set_op: SetOp):
        if self.set_op:
            self.set_op.right.add_set_op(set_op)
        else:
            self.set_op = set_op

    def add_aliases_to_unnamed_columns(self) -> None:
        """
        Add an alias to any unnamed columns in the projection (`col{n}`)
        """
        projection = []
        for i, expression in enumerate(self.projection):
            if not isinstance(expression, Aliasable):
                name = f"col{i}"
                projection.append(expression.set_alias(Name(name)))
            else:
                projection.append(expression)
        self.projection = projection

    def where_clause_expressions_list(self) -> list[Expression] | None:
        """
        Converts the WHERE clause to a list of expressions separated by AND operators
        """
        if not self.where:
            return self.where

        filters = []
        processing = collections.deque([self.where])
        while processing:
            current_clause = processing.pop()
            if current_clause:
                if (
                    isinstance(current_clause, BinaryOp)
                    and current_clause.op == BinaryOpKind.And
                ):
                    processing.append(current_clause.left)
                    processing.append(current_clause.right)
                else:
                    filters.append(current_clause)
        return filters

    @property
    def column_mapping(self) -> dict[str, Column]:
        """
        Returns a dictionary with the output column names mapped to the columns
        """
        return {col.alias_or_name.name: col for col in self.projection}

    @property
    def semantic_column_mapping(self) -> dict[str, Column]:
        """
        Returns a dictionary with the semantic entity names mapped to the output columns
        """
        return {col.semantic_entity: col for col in self.projection}


@dataclass(eq=False)
class QueryParameter(Expression):
    """
    Represents a query parameter that can be substituted in a query
    """

    __child_fields__ = ()

    name: str
    prefix: str = ":"
    quote_style: str = ""
    _type: ColumnType | None = field(repr=False, default=None)

    def __str__(self) -> str:
        return self.identifier(quotes=True)

    def identifier(self, quotes: bool = True) -> str:
        """
        The full parameter name, including the prefix and quotes
        """
        quote_style = "" if not quotes else self.quote_style
        return f"{self.prefix}{quote_style}{self.name}{quote_style}"

    @property
    def type(self) -> ColumnType:
        """
        The type of the parameter
        """
        return self._type if self._type else StringType()


class Select(SelectExpression):
    """
    A single select statement type
    """

    __child_fields__ = (
        "alias",
        "projection",
        "from_",
        "group_by",
        "having",
        "where",
        "lateral_views",
        "set_op",
        "limit",
        "offset",
        "organization",
        "hints",
    )

    def __str__(self) -> str:
        parts = ["SELECT "]
        if self.hints:
            parts.append(f"/*+ {', '.join(str(hint) for hint in self.hints)} */\n")
        if self.quantifier:
            parts.append(f"{self.quantifier}\n")
        parts.append(",\n\t".join(str(exp) for exp in self.projection))
        if self.from_ is not None:
            parts.extend(("\n", str(self.from_), "\n"))
        for view in self.lateral_views:
            parts.append(f"\n{view}")
        if self.where is not None:
            parts.extend(("WHERE ", str(self.where), "\n"))
        if self.group_by:
            parts.extend(("GROUP BY ", ", ".join(str(exp) for exp in self.group_by)))
        if self.having is not None:
            parts.extend(("HAVING ", str(self.having), "\n"))
        select = " ".join(parts).strip()
        if self.parenthesized:
            select = f"({select})"
        if self.set_op:
            select += f"\n{self.set_op}"

        if self.organization:
            select += f"\n{self.organization}"
        # Trino requires OFFSET before LIMIT. Other supported dialects use
        # LIMIT before OFFSET when native rendering is needed.
        dialect = get_render_dialect()
        if dialect is not None and dialect.value == "trino":
            if self.offset:
                select += f"\nOFFSET {self.offset}"
            if self.limit:
                select += f"\nLIMIT {self.limit}"
        else:
            if self.limit:
                select += f"\nLIMIT {self.limit}"
            if self.offset:
                select += f"\nOFFSET {self.offset}"

        if self.alias:
            as_ = " AS " if self.as_ else " "
            return f"{select}{as_}{self.alias}"
        if isinstance(self.parent, Alias):
            if self.set_op:
                return f"({select})"
        return select

    @property
    def type(self) -> ColumnType:
        if len(self.projection) != 1:
            raise DJParseException(
                "Can only infer type of a SELECT when it "
                f"has a single expression in its projection. In {self}.",
            )
        return self.projection[0].type

    async def compile(self, ctx: CompileContext):
        if not self.group_by and self.having:
            ctx.exception.errors.append(
                DJError(
                    code=ErrorCode.INVALID_SQL_QUERY,
                    message=(
                        "HAVING without a GROUP BY is not allowed. "
                        "Did you want to use a WHERE clause instead?"
                    ),
                    context=str(self),
                ),
            )
        await super().compile(ctx)


@dataclass(eq=False)
class Query(TableExpression, UnNamed):
    """
    Overarching query type
    """

    __child_fields__ = (
        "name",
        "alias",
        "column_list",
        "select",
        "ctes",
    )

    select: SelectExpression = field(default_factory=SelectExpression)
    ctes: list[Query] = field(default_factory=list)
    # Cache for find_all(TableExpression) to avoid repeated traversals
    _table_expr_cache: list[TableExpression] | None = field(
        default=None,
        repr=False,
    )

    def get_table_expressions(self) -> list[TableExpression]:
        """
        Get all TableExpression nodes in this query's subtree.
        Results are cached for performance.
        """
        if self._table_expr_cache is None:
            self._table_expr_cache = list(self.find_all(TableExpression))
        return self._table_expr_cache

    def invalidate_table_expr_cache(self):
        """Clear the table expression cache (call after AST modifications)."""
        self._table_expr_cache = None

    def is_compiled(self) -> bool:
        return not any(
            self.filter(lambda node: node is not self and not node.is_compiled()),
        )

    async def compile(self, ctx: CompileContext):
        if self._is_compiled:
            return

        _start = _time.monotonic()
        try:
            return await self._compile_query_inner(ctx)
        finally:
            get_metrics_provider().timer(
                "dj.compile.query_compile_ms",
                (_time.monotonic() - _start) * 1000,
            )

    async def _compile_query_inner(self, ctx: CompileContext):
        # A Query whose select is an InlineTable arises from (VALUES ...) AS alias(cols).
        # Its columns are already set on the InlineTable; just expose them and return.
        if isinstance(self.select, InlineTable):
            self._columns = list(self.select._columns)
            self._is_compiled = True
            return

        def _compile(info: tuple[Column, list[TableExpression]]):
            """
            Given a list of table sources, find a matching origin table for the column.
            """
            col, table_options = info
            matching_origin_tables = 0
            for option in table_options:
                namespace = col.namespace[0].name if col.namespace else None
                table_alias = option.alias.name if option.alias else None
                if namespace is None or namespace == table_alias:
                    result = option.add_column_reference(col)
                    if result:
                        matching_origin_tables += 1
                        col._is_compiled = True
                elif SEPARATOR in col.identifier():
                    dimension_node = col.identifier().rsplit(SEPARATOR, 1)[0]
                    if (
                        SEPARATOR in dimension_node
                        and dimension_node == option.identifier()
                    ):
                        result = option.add_column_reference(col)
                        if result:
                            matching_origin_tables += 1
                            col._is_compiled = True
            # Fallback: for single-namespace columns not resolved by table alias or
            # dimension reference, try struct-field resolution. This handles cases like
            # `struct_col.field` where `struct_col` is a column in a source table (not
            # a table alias). We only try tables that have a column named after the
            # namespace to avoid incorrect matches.
            if (
                matching_origin_tables == 0
                and col.namespace
                and len(col.namespace) == 1
            ):
                struct_col_name = col.namespace[0].name
                for option in table_options:
                    if struct_col_name in option.column_mapping:
                        result = option.add_column_reference(col)
                        if result:
                            matching_origin_tables += 1
                            col._is_compiled = True
                            break

            if matching_origin_tables > 1:
                ctx.exception.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_COLUMN,
                        message=f"Column `{col.name.name}` found in multiple tables."
                        " Consider using fully qualified name.",
                    ),
                )

        # Work backwards from the table expressions on the query's SELECT clause
        # and assign references between the columns and the tables
        nearest_query = self.get_nearest_parent_of_type(Query)
        cte_mapping = {
            cte.alias_or_name.name: cte
            for cte in (nearest_query.ctes if nearest_query else [])
        }
        # Get tables from FROM clause first
        from_tables = (
            [
                tbl
                for tbl in self.select.from_.find_all(TableExpression)
                if tbl.get_nearest_parent_of_type(Query) is self
            ]
            if self.select.from_
            else []
        )
        # Get the identifiers of tables already in FROM clause to avoid duplicates
        from_table_identifiers = {
            tbl.identifier() for tbl in from_tables if isinstance(tbl, Table)
        }
        # Only add referenced_dimension_options for tables NOT already in FROM clause
        referenced_dimension_options = [
            Table(Name(col.identifier().rsplit(SEPARATOR, 1)[0]))
            for col in self.select.find_all(Column)
            if SEPARATOR in col.identifier().rsplit(SEPARATOR, 1)[0]
            and col.identifier().rsplit(SEPARATOR, 1)[0] not in from_table_identifiers
        ]
        table_options = from_tables + referenced_dimension_options

        if table_options:
            # Only look up tables not already in the cache
            table_names_to_lookup = {
                option.identifier()
                for option in table_options
                if isinstance(option, Table)
                and option.identifier() not in ctx.dependencies_cache
            }
            if table_names_to_lookup:
                # Load options for AST compilation
                # Includes parents/materializations for Pydantic serialization in validation
                eager_options = [
                    joinedload(DJNodeRef.current).options(
                        # Columns with attributes for proper type resolution
                        selectinload(NodeRevision.columns).options(
                            joinedload(DBColumn.attributes).joinedload(
                                ColumnAttribute.attribute_type,
                            ),
                            joinedload(DBColumn.dimension),
                        ),
                        # Catalog needed for get_table_for_node (SOURCE nodes)
                        joinedload(NodeRevision.catalog),
                        # Availability needed for get_table_for_node (materialized nodes)
                        selectinload(NodeRevision.availability),
                        # Dimension links for dimension graph traversal
                        selectinload(NodeRevision.dimension_links).options(
                            joinedload(DimensionLink.dimension).options(
                                joinedload(DJNodeRef.current).options(
                                    selectinload(NodeRevision.columns),
                                ),
                            ),
                        ),
                        # Parents and materializations needed for Pydantic serialization
                        selectinload(NodeRevision.parents),
                        selectinload(NodeRevision.materializations),
                    ),
                ]
                referenced_nodes = await DJNodeRef.get_by_names(
                    ctx.session,
                    table_names_to_lookup,
                    options=eager_options,
                )
                ctx.dependencies_cache.update(
                    {node.name: node for node in referenced_nodes},
                )

            for idx, option in enumerate(table_options):
                if isinstance(option, Table) and option.name.name in cte_mapping:
                    option = cte_mapping[option.name.name]
                    table_options[idx] = option
                await option.compile(ctx)

            expressions_to_compile = [
                self.select.projection,
                self.select.from_,
                self.select.group_by,
                self.select.having,
                self.select.where,
                self.select.organization,
            ]
            columns_to_compile = []
            for expression in expressions_to_compile:
                if expression and not isinstance(expression, list):
                    columns_to_compile += list(expression.find_all(Column))
                if isinstance(expression, list):
                    columns_to_compile += [
                        col for expr in expression for col in expr.find_all(Column)
                    ]

            # Filter to only columns that are directly in THIS query's scope.
            # Columns in nested subqueries should be compiled when those
            # subqueries are compiled, not with the outer query's table_options.
            # This prevents columns in inner subqueries from incorrectly
            # referencing tables that are only available in the outer scope.
            columns_to_compile = [
                col
                for col in columns_to_compile
                if col.get_nearest_parent_of_type(Query) is self
            ]

            if columns_to_compile:
                with ThreadPoolExecutor() as executor:
                    list(
                        executor.map(
                            _compile,
                            [(col, table_options) for col in columns_to_compile],
                        ),
                    )

        for child in self.children:
            if child is not self and not child.is_compiled():
                await child.compile(ctx)

        for expr in self.select.projection:
            self._columns += expr.columns
        self._is_compiled = True

    def bake_ctes(self) -> Query:
        """
        Add ctes into the select and return the select

        Note: This destroys the structure of the query which cannot be undone
        you may want to deepcopy it first
        """

        for cte in self.ctes:
            tables = list(
                self.filter(
                    lambda node: (
                        isinstance(node, Table)
                        and node.identifier(False)
                        == cte.alias_or_name.identifier(False)
                    ),
                ),
            )
            for i, tbl in enumerate(tables):
                # Use the original CTE for the first reference to preserve
                # compiled state. Only deepcopy for subsequent references
                # that need independent copies with different aliases.
                if i == 0:
                    cte_to_swap = cte
                else:
                    cte_to_swap = deepcopy(cte)
                if tbl.alias:
                    cte_to_swap.set_alias(tbl.alias)
                tbl.swap(cte_to_swap)
        self.ctes = []
        return self

    def to_cte(self, cte_name: Name, parent_ast: Query | None = None) -> Query:
        """
        Prepares the query to be a CTE
        """
        self.alias = cte_name
        self.parenthesized = True
        self.as_ = True
        if parent_ast:
            self.set_parent(parent_ast, "ctes")
        return self

    def __str__(self) -> str:
        is_cte = self.parent is not None and self.parent_key == "ctes"
        ctes = ",\n".join(str(cte) for cte in self.ctes)
        if ctes:
            ctes += "\n\n"
        with_ = f"WITH\n{ctes}" if ctes else ""

        parts = [f"{with_}{self.select}\n"]
        query = "".join(parts)
        newline = "\n" if is_cte else ""
        if self.parenthesized:
            query = f"({newline}{query.strip()}{newline})"
        if self.alias:
            as_ = " AS " if self.as_ else " "
            if is_cte:
                query = f"{self.alias}{as_}{query}"
            else:
                query = f"{query}{as_}{self.alias}"
        return query

    def set_alias(self: TNode, alias: Name) -> TNode:
        self.alias = alias
        for col in self._columns:
            if isinstance(col, Column) and col.table is not None:
                col.table.alias = self.alias
        return self

    async def extract_dependencies(
        self,
        context: CompileContext | None = None,
    ) -> tuple[dict[NodeRevision, list[Table]], dict[str, list[Table]]]:
        """
        Find all dependencies in a compiled query.

        For queries with FROM clauses: finds Table references.
        For queries without FROM (e.g., derived metrics): finds Column references
        with namespaces that point to node names (e.g., default.metric_a).
        """
        deps: dict[NodeRevision, list[Table]] = {}
        danglers: dict[str, list[Table]] = {}

        # Check if this is a query without FROM (e.g., derived metric)
        has_from = self.select.from_ is not None

        if has_from:
            # Standard case: compile and extract Table references
            if not self.is_compiled():
                if not context:
                    raise DJQueryBuildException(
                        "Context not provided for query compilation!",
                    )
                await self.compile(context)

            for table in self.find_all(Table):
                if node := table.dj_node:
                    deps[node] = deps.get(node, [])
                    deps[node].append(table)
                else:
                    name = table.identifier(quotes=False)
                    danglers[name] = danglers.get(name, [])
                    danglers[name].append(table)
        else:
            # No FROM clause (derived metric): look for Column references with namespaces
            # These are node references like default.metric_a, default.metric_b
            if not context:
                raise DJQueryBuildException(
                    "Context not provided for dependency extraction!",
                )

            for col in self.find_all(Column):
                # No FROM clause means this is a derived metric query
                # Column references with namespaces could be:
                # 1. Metric references: default.metric_a, ns.subns.metric_b
                # 2. Dimension attribute refs: default.dim.column, ns.subns.dim.column
                #
                # IMPORTANT: Only METRIC references should be added as dependencies/parents.
                # Dimension attribute references are just for ordering/filtering and should
                # NOT be treated as parents (which would incorrectly limit available dimensions).
                if col.namespace:
                    node_name = col.identifier()
                    if node_name in [d.name for d in deps.keys()]:
                        continue  # Already found this dependency

                    # First, try looking up the full identifier as a METRIC node
                    # Only metrics should be added as parents for derived metrics
                    try:
                        dj_node = await get_dj_node(
                            context.session,
                            node_name,
                            {DJNodeType.METRIC},
                        )
                        if dj_node:
                            deps[dj_node] = deps.get(dj_node, [])
                            continue  # Found as a metric, move to next column
                    except DJErrorException:
                        pass  # Not a metric, check if it's a valid dimension attribute

                    # If not a metric, check if it's a dimension attribute reference
                    # We validate these exist but do not add them as dependencies
                    if len(col.namespace) >= 1:
                        namespace_parts = [n.name for n in col.namespace]
                        column_name = col.alias_or_name.name
                        potential_dim_name = ".".join(namespace_parts)

                        try:
                            dim_node = await get_dj_node(
                                context.session,
                                potential_dim_name,
                                {DJNodeType.DIMENSION},
                            )
                            if dim_node:
                                # Dimension attribute reference is valid, but don't add
                                # as a dependency - it's just used for ordering/filtering
                                continue
                        except DJErrorException:
                            pass  # Not a dimension either

                    # Neither a metric nor a valid dimension attribute - add to danglers
                    danglers[node_name] = danglers.get(node_name, [])

            # Also compile the query to resolve column types for derived metrics
            # This triggers Column.compile which handles metric reference type resolution
            if not self.is_compiled():
                await self.compile(context)

        return deps, danglers

    @property
    def type(self) -> ColumnType:
        return self.select.type
