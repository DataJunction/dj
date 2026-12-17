from dataclasses import dataclass
from decimal import Decimal

import pytest

from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.antlr4 import parse
from datajunction_server.sql.parsing.structural import (
    _serialize_number_v1,
    _serialize_number_v2,
    serialize_ast,
)


def test_serialize_ast_is_structural_and_numeric():
    integer = serialize_ast(parse("SELECT 1"), version=1)
    integral_float = serialize_ast(parse("SELECT 1.0"), version=1)
    typed = serialize_ast(
        parse("SELECT CAST(value AS DECIMAL(10, 2)) FROM source"),
    )
    decimal = serialize_ast(ast.Number(Decimal("1.50")), version=1)

    assert integer == integral_float
    assert integer["type"] == "Query"
    assert "datajunction_server." not in str(integer)
    assert typed["type"] == "Query"
    assert decimal["fields"]["value"] == {"decimal": "1.5"}


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1, 1),
        (1.5, 1.5),
        (Decimal("1.0"), 1),
        (Decimal("1.50"), {"decimal": "1.5"}),
    ],
)
def test_serialize_number_v1(value, expected):
    assert _serialize_number_v1(value) == expected


def test_serialize_ast_v2_keeps_the_kind_of_numbers():
    """A deploy must see `1` -> `1.0` and `1e2` -> `100` as query changes."""

    def latest(sql: str):
        return serialize_ast(parse(sql))

    assert latest("SELECT SUM(x) * 1 FROM t") != latest("SELECT SUM(x) * 1.0 FROM t")
    assert latest("SELECT SUM(x) * 1e2 FROM t") != latest("SELECT SUM(x) * 100 FROM t")
    assert latest("SELECT SUM(x) * 1.5 FROM t") == latest("SELECT SUM(x) * 1.50 FROM t")
    assert latest("SELECT 1") == serialize_ast(parse("SELECT 1"), version=2)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1, 1),
        (1.5, {"float": "1.5"}),
        (100.0, {"float": "100.0"}),
        (-0.0, {"float": "0.0"}),
        (Decimal("1.0"), {"decimal": "1"}),
        (Decimal("1.50"), {"decimal": "1.5"}),
    ],
)
def test_serialize_number_v2(value, expected):
    assert _serialize_number_v2(value) == expected


def test_serialize_number_v2_rejects_booleans_and_nonfinite_values():
    with pytest.raises(TypeError, match="Boolean values are not SQL numbers"):
        _serialize_number_v2(True)
    for value in (float("inf"), Decimal("NaN")):
        with pytest.raises(ValueError, match="must be finite"):
            _serialize_number_v2(value)


def test_serialize_number_v1_rejects_booleans_and_nonfinite_values():
    with pytest.raises(TypeError, match="Boolean values are not SQL numbers"):
        _serialize_number_v1(True)
    for value in (float("inf"), Decimal("NaN")):
        with pytest.raises(ValueError, match="must be finite"):
            _serialize_number_v1(value)


def test_serialize_ast_rejects_unclassified_nodes_and_versions():
    @dataclass(eq=False)
    class FutureNode(ast.Node):
        def __str__(self) -> str:
            return "future"

    with pytest.raises(TypeError, match="Unsupported structural SQL node: FutureNode"):
        serialize_ast(FutureNode())
    with pytest.raises(TypeError, match="Unsupported structural SQL value: object"):
        serialize_ast(ast.Name(name=object()))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="Unsupported structural SQL serialization"):
        serialize_ast(parse("SELECT 1"), version=3)
