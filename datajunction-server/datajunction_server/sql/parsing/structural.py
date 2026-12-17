"""Versioned structural serialization for parsed SQL."""

import math
from collections.abc import Callable
from decimal import Decimal
from enum import Enum
from typing import Any

from datajunction_server.sql.parsing.ast import Node
from datajunction_server.sql.parsing.types import ColumnType

_AST_NODE_TAGS_V1 = frozenset(
    {
        "Alias",
        "ArithmeticUnaryOp",
        "Between",
        "BinaryOp",
        "Boolean",
        "Case",
        "Cast",
        "Column",
        "DefaultName",
        "Frame",
        "FrameBound",
        "From",
        "Function",
        "FunctionTable",
        "FunctionTableExpression",
        "Hint",
        "In",
        "InlineTable",
        "Interval",
        "IntervalUnit",
        "IsBoolean",
        "IsDistinctFrom",
        "IsNull",
        "Join",
        "JoinCriteria",
        "Lambda",
        "LateralView",
        "Like",
        "Name",
        "Null",
        "Number",
        "Organization",
        "Over",
        "Query",
        "QueryParameter",
        "Relation",
        "Rlike",
        "Select",
        "SelectExpression",
        "SetOp",
        "SortItem",
        "String",
        "Struct",
        "Subscript",
        "Table",
        "UnaryOp",
        "UnNamed",
        "Wildcard",
    },
)


def _serialize_number_v1(value: float | Decimal) -> int | float | dict[str, str]:
    if isinstance(value, bool):
        raise TypeError("Boolean values are not SQL numbers")
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Structural SQL numbers must be finite")
        if value.is_integer():
            return int(value)
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Structural SQL numbers must be finite")
        if value == value.to_integral_value():
            return int(value)
        return {"decimal": format(value.normalize(), "f")}
    return value


def _serialize_number_v2(value: float | Decimal) -> int | dict[str, str]:
    """
    Keep the kind of a number literal: `1` differs from `1.0` and `1e0`.

    Integer and decimal arithmetic can give different results (`SUM(x) * 1 /
    COUNT(*)` divides integers on some engines), so a change of kind is a
    change of the query. Equal values of one kind (`1.5`, `1.50`) stay equal.
    """
    if isinstance(value, bool):
        raise TypeError("Boolean values are not SQL numbers")
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Structural SQL numbers must be finite")
        return {"float": repr(value + 0.0)}
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Structural SQL numbers must be finite")
        return {"decimal": format(value.normalize(), "f")}
    return value


def _serialize_ast_v1(
    query_ast: Node,
    serialize_number: Callable[[float | Decimal], Any] = _serialize_number_v1,
) -> Any:
    """Serialize an AST without SQL rendering or Python module-qualified names."""

    def serialize(value: Any) -> Any:
        if isinstance(value, Node):
            tag = type(value).__name__
            if tag not in _AST_NODE_TAGS_V1:
                raise TypeError(f"Unsupported structural SQL node: {tag}")
            return {
                "type": tag,
                "fields": {
                    name: serialize(field_value)
                    for name, field_value in value.fields(
                        flat=False,
                        nodes_only=False,
                        obfuscated=False,
                        nones=True,
                        named=True,
                    )
                    # OFFSET was added after version 1 was published. Keep
                    # fingerprints for existing queries stable while including
                    # an OFFSET when it changes the query's meaning.
                    if name != "offset" or field_value is not None
                },
            }
        if isinstance(value, ColumnType):
            return {"type": "column_type", "value": str(value)}
        if isinstance(value, Enum):
            return serialize(value.value)
        if isinstance(value, (Decimal, float)):
            return serialize_number(value)
        if isinstance(value, (list, tuple)):
            return [serialize(item) for item in value]
        if value is None or isinstance(value, (str, int, bool)):
            return value
        raise TypeError(f"Unsupported structural SQL value: {type(value).__name__}")

    return serialize(query_ast)


def _serialize_ast_v2(query_ast: Node) -> Any:
    """Version 1, but a number literal keeps its kind (`_serialize_number_v2`)."""
    return _serialize_ast_v1(query_ast, _serialize_number_v2)


# Frozen fingerprints pin version 1. The latest version is for live comparisons
# only (the deployment semantic diff), so it can see more changes.
_LATEST_VERSION = 2
_SERIALIZERS: dict[int, Callable[[Node], Any]] = {
    1: _serialize_ast_v1,
    2: _serialize_ast_v2,
}


def serialize_ast(query_ast: Node, *, version: int | None = None) -> Any:
    """Serialize an AST using a stable structural format."""
    selected_version = _LATEST_VERSION if version is None else version
    serializer = _SERIALIZERS.get(selected_version)
    if serializer is None:
        raise ValueError(
            f"Unsupported structural SQL serialization version: {selected_version}",
        )
    return serializer(query_ast)
