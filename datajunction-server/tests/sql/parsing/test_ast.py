"""
testing ast Nodes and their methods
"""

from copy import deepcopy
from typing import cast

import pytest
from sqlglot import exp as sqlglot_exp
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.errors import DJException
from datajunction_server.models.dialect import Dialect
from datajunction_server.sql.parsing import ast, types
from datajunction_server.sql.parsing.backends.antlr4 import parse
from datajunction_server.sql.parsing.backends.exceptions import DJParseException
from tests.sql.utils import compare_query_strings


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT SUM(t.amount) AS revenue FROM t",
        "SELECT ABS(SUM(t.amount)) FROM t",
        "SELECT SUM(t.amount) OVER (ORDER BY t.day) FROM t",
    ],
)
def test_deepcopy_owns_function_subtrees(sql):
    original = parse(sql)
    original_sql = str(original)
    copied = deepcopy(original)
    assert {id(fn) for fn in original.find_all(ast.Function)}.isdisjoint(
        {id(fn) for fn in copied.find_all(ast.Function)},
    )
    for fn in copied.find_all(ast.Function):
        assert all(arg.parent is fn for arg in fn.args)
    next(copied.find_all(ast.Column)).name = ast.Name("changed")
    assert str(original) == original_sql


@pytest.mark.asyncio
async def test_ast_compile_table(
    session: AsyncSession,
    client_with_roads: AsyncClient,
):
    """
    Test compiling the primary table from a query

    Includes client_with_roads fixture so that roads examples are loaded into session
    """
    query = parse("SELECT hard_hat_id, last_name, first_name FROM default.hard_hats")
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.select.from_.relations[0].primary.compile(ctx)  # type: ignore
    assert not exc.errors

    node = query.select.from_.relations[  # type: ignore
        0
    ].primary._dj_node
    assert node
    assert node.name == "default.hard_hats"


@pytest.mark.asyncio
async def test_ast_compile_table_missing_node(session: AsyncSession):
    """
    Test compiling a table when the node is missing.
    """
    query = parse("SELECT a FROM default.foo")
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.select.from_.relations[0].primary.compile(ctx)  # type: ignore
    assert "No node `default.foo` exists of kind" in exc.errors[0].message

    query = parse("SELECT a FROM default.foo, default.bar, default.baz")
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.select.from_.relations[0].primary.compile(ctx)  # type: ignore
    assert "No node `default.foo` exists of kind" in exc.errors[0].message
    await query.select.from_.relations[1].primary.compile(ctx)  # type: ignore
    assert "No node `default.bar` exists of kind" in exc.errors[1].message
    await query.select.from_.relations[2].primary.compile(ctx)  # type: ignore
    assert "No node `default.baz` exists of kind" in exc.errors[2].message

    query = parse("SELECT a FROM default.foo LEFT JOIN default.bar")
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.select.from_.relations[0].primary.compile(ctx)  # type: ignore
    assert "No node `default.foo` exists of kind" in exc.errors[0].message
    await query.select.from_.relations[0].extensions[0].right.compile(ctx)  # type: ignore
    assert "No node `default.bar` exists of kind" in exc.errors[1].message

    query = parse("SELECT a FROM default.foo LEFT JOIN (SELECT b FROM default.bar) b")
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.select.from_.relations[0].primary.compile(ctx)  # type: ignore
    assert "No node `default.foo` exists of kind" in exc.errors[0].message
    await (
        query.select.from_.relations[0].extensions[0].right.select.from_.relations  # type: ignore
    )[0].primary.compile(
        ctx,
    )
    assert "No node `default.bar` exists of kind" in exc.errors[1].message


@pytest.mark.asyncio
async def test_ast_compile_query(
    session: AsyncSession,
    client_with_roads: AsyncClient,
):
    """
    Test compiling an entire query
    """
    query = parse("SELECT hard_hat_id, last_name, first_name FROM default.hard_hats")
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)
    assert not exc.errors

    node = query.select.from_.relations[  # type: ignore
        0
    ].primary._dj_node
    assert node
    assert node.name == "default.hard_hats"


@pytest.mark.asyncio
async def test_ast_compile_query_missing_columns(
    session: AsyncSession,
    client_with_roads: AsyncClient,
):
    """
    Test compiling a query with missing columns
    """
    query = parse("SELECT hard_hat_id, column_foo, column_bar FROM default.hard_hats")
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)
    assert (
        "Column `column_foo` does not exist on any valid table."
        in exc.errors[0].message
    )
    assert (
        "Column `column_bar` does not exist on any valid table."
        in exc.errors[1].message
    )

    node = query.select.from_.relations[  # type: ignore
        0
    ].primary._dj_node
    assert node
    assert node.name == "default.hard_hats"


@pytest.mark.asyncio
async def test_ast_compile_missing_references(session: AsyncSession):
    """
    Test getting dependencies from a query that has dangling references when set not to raise
    """
    query = parse("select a, b, c from does_not_exist")
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)
    _, danglers = await query.extract_dependencies(ctx)
    assert "does_not_exist" in danglers


@pytest.mark.asyncio
async def test_ast_compile_raise_on_ambiguous_column(
    session: AsyncSession,
    client_with_basic: AsyncClient,
):
    """
    Test raising on ambiguous column
    """
    query = parse(
        "SELECT country FROM basic.transform.country_agg a "
        "LEFT JOIN basic.dimension.countries b on a.country = b.country",
    )
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)
    assert (
        "Column `country` found in multiple tables. Consider using fully qualified name."
        in exc.errors[0].message
    )


@pytest.mark.asyncio
async def test_ast_compile_having(
    session: AsyncSession,
    client_with_dbt: AsyncClient,
):
    """
    Test using having
    """
    query = parse(
        "SELECT order_date, status FROM dbt.source.jaffle_shop.orders "
        "GROUP BY dbt.dimension.customers.id "
        "HAVING dbt.dimension.customers.id=1",
    )
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)

    node = query.select.from_.relations[0].primary._dj_node  # type: ignore
    assert node
    assert node.name == "dbt.source.jaffle_shop.orders"


@pytest.mark.asyncio
async def test_ast_compile_explode(session: AsyncSession):
    """
    Test explode
    """
    query_str = """
        SELECT EXPLODE(foo.my_map) AS (col1, col2)
        FROM (SELECT MAP(1.0, '2', 3.0, '4') AS my_map) AS foo
    """
    query = parse(query_str)
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)
    assert not exc.errors

    assert query.columns[0].name == ast.Name(  # type: ignore
        name="col1",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].name == ast.Name(  # type: ignore
        name="col2",
        quote_style="",
        namespace=None,
    )
    assert isinstance(query.columns[0].type, types.FloatType)
    assert isinstance(query.columns[1].type, types.StringType)

    assert compare_query_strings(str(query), query_str)


@pytest.mark.asyncio
async def test_ast_compile_explode_scalar_context(session: AsyncSession):
    """
    EXPLODE used as a scalar (e.g. inside CAST) must NOT render with a trailing
    empty () — that produced ``explode(arr)()`` and crashed sqlglot. Repro of a
    real cube view DDL bug.
    """
    query_str = "SELECT CAST(EXPLODE(SEQUENCE(0, 23)) AS INT) AS hour"
    query = parse(query_str)
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)
    assert not exc.errors

    rendered = str(query)
    assert "explode(sequence(0, 23))()" not in rendered.lower()
    assert compare_query_strings(rendered, query_str)


@pytest.mark.asyncio
async def test_ast_compile_lateral_view_explode1(session: AsyncSession):
    """
    Test lateral view explode
    """

    query = parse(
        """SELECT a, b, c, c_age.col, d_age.col
    FROM (SELECT 1 as a, 2 as b, 3 as c, ARRAY(30,60) as d, ARRAY(40,80) as e) AS foo
    LATERAL VIEW EXPLODE(d) c_age
    LATERAL VIEW EXPLODE(e) d_age;
    """,
    )
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)

    assert not exc.errors

    assert query.columns[0].is_compiled()
    assert query.columns[1].is_compiled()
    assert query.columns[2].is_compiled()
    assert query.columns[3].is_compiled()
    assert query.columns[4].is_compiled()
    assert query.columns[0].name == ast.Name(  # type: ignore
        name="a",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].name == ast.Name(  # type: ignore
        name="b",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].name == ast.Name(  # type: ignore
        name="c",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].name == ast.Name(  # type: ignore
        name="col",
        quote_style="",
        namespace=ast.Name(name="c_age", quote_style="", namespace=None),
    )
    assert query.columns[4].name == ast.Name(  # type: ignore
        name="col",
        quote_style="",
        namespace=ast.Name(name="d_age", quote_style="", namespace=None),
    )
    assert isinstance(query.columns[0].type, types.IntegerType)
    assert isinstance(query.columns[1].type, types.IntegerType)
    assert isinstance(query.columns[2].type, types.IntegerType)
    assert isinstance(query.columns[3].type, types.IntegerType)
    assert isinstance(query.columns[4].type, types.IntegerType)
    assert query.columns[0].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].table.alias_or_name == ast.Name(  # type: ignore
        name="c_age",
        quote_style="",
        namespace=None,
    )
    assert query.columns[4].table.alias_or_name == ast.Name(  # type: ignore
        name="d_age",
        quote_style="",
        namespace=None,
    )


@pytest.mark.asyncio
async def test_ast_compile_lateral_view_explode2(session: AsyncSession):
    """
    Test lateral view explode
    """

    query = parse(
        """SELECT a, b, c, c_age, d_age
    FROM (SELECT 1 as a, 2 as b, 3 as c, ARRAY(30,60) as d, ARRAY(40,80) as e) AS foo
    LATERAL VIEW EXPLODE(d) AS c_age
    LATERAL VIEW EXPLODE(e) AS d_age;""",
    )
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)

    assert query.columns[0].is_compiled()
    assert query.columns[1].is_compiled()
    assert query.columns[2].is_compiled()
    assert query.columns[3].is_compiled()
    assert query.columns[4].is_compiled()
    assert query.columns[0].name == ast.Name(  # type: ignore
        name="a",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].name == ast.Name(  # type: ignore
        name="b",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].name == ast.Name(  # type: ignore
        name="c",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].name == ast.Name(  # type: ignore
        name="c_age",
        quote_style="",
        namespace=None,
    )
    assert query.columns[4].name == ast.Name(  # type: ignore
        name="d_age",
        quote_style="",
        namespace=None,
    )
    assert isinstance(query.columns[0].type, types.IntegerType)
    assert isinstance(query.columns[1].type, types.IntegerType)
    assert isinstance(query.columns[2].type, types.IntegerType)
    assert isinstance(query.columns[3].type, types.IntegerType)
    assert isinstance(query.columns[4].type, types.IntegerType)
    assert query.columns[0].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].table.alias_or_name == ast.Name(  # type: ignore
        name="EXPLODE",
        quote_style="",
        namespace=None,
    )
    assert query.columns[4].table.alias_or_name == ast.Name(  # type: ignore
        name="EXPLODE",
        quote_style="",
        namespace=None,
    )


@pytest.mark.asyncio
async def test_ast_compile_lateral_view_explode3(session: AsyncSession):
    """
    Test lateral view explode of array constant
    """

    query = parse(
        """SELECT a, b, c, d, e, v.en
    FROM (SELECT 1 as a, 2 as b, 3 as c) AS foo
    LATERAL VIEW EXPLODE(ARRAY(30, 60)) AS d
    LATERAL VIEW EXPLODE(ARRAY(40, 80)) AS e
    LATERAL VIEW EXPLODE(ARRAY(100, 200)) v AS en;""",
    )
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)
    assert parse(str(query)) == query
    assert "LATERAL VIEW EXPLODE(ARRAY(100, 200)) v AS  en" in str(query)

    assert query.columns[0].is_compiled()
    assert query.columns[1].is_compiled()
    assert query.columns[2].is_compiled()
    assert query.columns[3].is_compiled()
    assert query.columns[4].is_compiled()
    assert query.columns[5].is_compiled()
    assert query.columns[0].name == ast.Name(  # type: ignore
        name="a",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].name == ast.Name(  # type: ignore
        name="b",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].name == ast.Name(  # type: ignore
        name="c",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].name == ast.Name(  # type: ignore
        name="d",
        quote_style="",
        namespace=None,
    )
    assert query.columns[4].name == ast.Name(  # type: ignore
        name="e",
        quote_style="",
        namespace=None,
    )
    assert query.columns[5].name == ast.Name(  # type: ignore
        name="en",
        quote_style="",
        namespace=ast.Name(name="v"),
    )
    assert isinstance(query.columns[0].type, types.IntegerType)
    assert isinstance(query.columns[1].type, types.IntegerType)
    assert isinstance(query.columns[2].type, types.IntegerType)
    assert isinstance(query.columns[3].type, types.IntegerType)
    assert isinstance(query.columns[4].type, types.IntegerType)
    assert isinstance(query.columns[5].type, types.IntegerType)
    assert query.columns[0].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].table.alias_or_name == ast.Name(  # type: ignore
        name="EXPLODE",
        quote_style="",
        namespace=None,
    )
    assert query.columns[4].table.alias_or_name == ast.Name(  # type: ignore
        name="EXPLODE",
        quote_style="",
        namespace=None,
    )
    assert query.columns[5].table.alias_or_name == ast.Name(  # type: ignore
        name="v",
        quote_style="",
        namespace=None,
    )


@pytest.mark.asyncio
async def test_ast_compile_lateral_view_explode4(
    session: AsyncSession,
    client: AsyncClient,
):
    """
    Test lateral view explode of an upstream column
    """
    await client.post("/namespaces/default/")
    response = await client.post(
        "/nodes/source/",
        json={
            "columns": [
                {"name": "a", "type": "int"},
            ],
            "description": "Placeholder source node",
            "mode": "published",
            "name": "default.a",
            "catalog": "default",
            "schema_": "a",
            "table": "a",
        },
    )
    assert response.status_code in (200, 201)
    response = await client.post(
        "/nodes/transform/",
        json={
            "description": "A projection with an array",
            "query": "SELECT ARRAY(30, 60) as foo_array FROM default.a",
            "mode": "published",
            "name": "default.foo_array_example",
        },
    )
    assert response.status_code in (200, 201)

    query = parse(
        """
        SELECT foo_array, a, b
        FROM default.foo_array_example
        LATERAL VIEW EXPLODE(foo_array) AS a
        LATERAL VIEW EXPLODE(foo_array) AS b;
    """,
    )
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)

    assert query.columns[0].is_compiled()
    assert query.columns[1].is_compiled()
    assert query.columns[2].is_compiled()
    assert query.columns[0].name == ast.Name(  # type: ignore
        name="foo_array",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].name == ast.Name(  # type: ignore
        name="a",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].name == ast.Name(  # type: ignore
        name="b",
        quote_style="",
        namespace=None,
    )
    assert isinstance(query.columns[0].type, types.ListType)
    assert isinstance(query.columns[1].type, types.IntegerType)
    assert isinstance(query.columns[2].type, types.IntegerType)
    assert query.columns[0].table.alias_or_name == ast.Name(  # type: ignore
        name="foo_array_example",
        quote_style="",
        namespace=ast.Name(name="default", quote_style="", namespace=None),
    )
    assert query.columns[1].table.alias_or_name == ast.Name(  # type: ignore
        name="EXPLODE",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].table.alias_or_name == ast.Name(  # type: ignore
        name="EXPLODE",
        quote_style="",
        namespace=None,
    )


@pytest.mark.asyncio
async def test_ast_compile_lateral_view_explode5(session: AsyncSession):
    """
    Test both a lateral and horizontal explode
    """

    query = parse(
        """SELECT a, b, c, d.col, e.col, EXPLODE(ARRAY(30, 60))
    FROM (SELECT 1 as a, 2 as b, 3 as c) AS foo
    LATERAL VIEW EXPLODE(ARRAY(30, 60)) d
    LATERAL VIEW EXPLODE(ARRAY(40, 80)) e;
    """,
    )
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)

    assert not exc.errors

    assert query.columns[0].is_compiled()
    assert query.columns[1].is_compiled()
    assert query.columns[2].is_compiled()
    assert query.columns[3].is_compiled()
    assert query.columns[4].is_compiled()
    assert query.columns[0].name == ast.Name(  # type: ignore
        name="a",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].name == ast.Name(  # type: ignore
        name="b",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].name == ast.Name(  # type: ignore
        name="c",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].name == ast.Name(  # type: ignore
        name="col",
        quote_style="",
        namespace=ast.Name(name="d", quote_style="", namespace=None),
    )
    assert query.columns[4].name == ast.Name(  # type: ignore
        name="col",
        quote_style="",
        namespace=ast.Name(name="e", quote_style="", namespace=None),
    )
    assert query.columns[5].name == ast.Name(  # type: ignore
        name="col",
        quote_style="",
        namespace=None,
    )
    assert isinstance(query.columns[0].type, types.IntegerType)
    assert isinstance(query.columns[1].type, types.IntegerType)
    assert isinstance(query.columns[2].type, types.IntegerType)
    assert isinstance(query.columns[3].type, types.IntegerType)
    assert isinstance(query.columns[4].type, types.IntegerType)
    assert isinstance(query.columns[5].type, types.IntegerType)
    assert query.columns[0].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].table.alias_or_name == ast.Name(  # type: ignore
        name="d",
        quote_style="",
        namespace=None,
    )
    assert query.columns[4].table.alias_or_name == ast.Name(  # type: ignore
        name="e",
        quote_style="",
        namespace=None,
    )
    assert query.columns[5].table is None  # type: ignore


@pytest.mark.asyncio
async def test_ast_compile_lateral_view_explode6(session: AsyncSession):
    """
    Test lateral view explode of a map (table aliased)
    """

    query = parse(
        """SELECT a, b, c, c_age.key, c_age.value, d_age.key, d_age.value
    FROM (
      SELECT 1 as a, 2 as b, 3 as c, MAP('a',1,'b',2) as d, MAP('c',1,'d',2) as e
    ) AS foo
    LATERAL VIEW EXPLODE(d) c_age
    LATERAL VIEW EXPLODE(e) d_age;
    """,
    )
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)

    assert not exc.errors

    assert query.columns[0].is_compiled()
    assert query.columns[1].is_compiled()
    assert query.columns[2].is_compiled()
    assert query.columns[3].is_compiled()
    assert query.columns[4].is_compiled()
    assert query.columns[5].is_compiled()
    assert query.columns[6].is_compiled()
    assert query.columns[0].name == ast.Name(  # type: ignore
        name="a",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].name == ast.Name(  # type: ignore
        name="b",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].name == ast.Name(  # type: ignore
        name="c",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].name == ast.Name(  # type: ignore
        name="key",
        quote_style="",
        namespace=ast.Name("c_age"),
    )
    assert query.columns[4].name == ast.Name(  # type: ignore
        name="value",
        quote_style="",
        namespace=ast.Name("c_age"),
    )
    assert query.columns[5].name == ast.Name(  # type: ignore
        name="key",
        quote_style="",
        namespace=ast.Name("d_age"),
    )
    assert query.columns[6].name == ast.Name(  # type: ignore
        name="value",
        quote_style="",
        namespace=ast.Name("d_age"),
    )
    assert isinstance(query.columns[0].type, types.IntegerType)
    assert isinstance(query.columns[1].type, types.IntegerType)
    assert isinstance(query.columns[2].type, types.IntegerType)
    assert isinstance(query.columns[3].type, types.StringType)
    assert isinstance(query.columns[4].type, types.IntegerType)
    assert isinstance(query.columns[5].type, types.StringType)
    assert isinstance(query.columns[6].type, types.IntegerType)
    assert query.columns[0].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].table.alias_or_name == ast.Name(  # type: ignore
        name="c_age",
        quote_style="",
        namespace=None,
    )
    assert query.columns[4].table.alias_or_name == ast.Name(  # type: ignore
        name="c_age",
        quote_style="",
        namespace=None,
    )
    assert query.columns[5].table.alias_or_name == ast.Name(  # type: ignore
        name="d_age",
        quote_style="",
        namespace=None,
    )
    assert query.columns[6].table.alias_or_name == ast.Name(  # type: ignore
        name="d_age",
        quote_style="",
        namespace=None,
    )


@pytest.mark.asyncio
async def test_ast_compile_lateral_view_explode7(session: AsyncSession):
    """
    Test lateral view explode of a map (column aliased)
    """

    query = parse(
        """SELECT a, b, c, k1, v1, k2, v2
    FROM (
      SELECT 1 as a, 2 as b, 3 as c, MAP('a',1,'b',2) as d, MAP('c',1,'d',2) as e
    ) AS foo
    LATERAL VIEW EXPLODE(d) AS k1, v1
    LATERAL VIEW EXPLODE(e) AS k2, v2;
    """,
    )
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)

    assert not exc.errors

    assert query.columns[0].is_compiled()
    assert query.columns[1].is_compiled()
    assert query.columns[2].is_compiled()
    assert query.columns[3].is_compiled()
    assert query.columns[4].is_compiled()
    assert query.columns[5].is_compiled()
    assert query.columns[6].is_compiled()
    assert query.columns[0].name == ast.Name(  # type: ignore
        name="a",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].name == ast.Name(  # type: ignore
        name="b",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].name == ast.Name(  # type: ignore
        name="c",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].name == ast.Name(  # type: ignore
        name="k1",
        quote_style="",
        namespace=None,
    )
    assert query.columns[4].name == ast.Name(  # type: ignore
        name="v1",
        quote_style="",
        namespace=None,
    )
    assert query.columns[5].name == ast.Name(  # type: ignore
        name="k2",
        quote_style="",
        namespace=None,
    )
    assert query.columns[6].name == ast.Name(  # type: ignore
        name="v2",
        quote_style="",
        namespace=None,
    )
    assert isinstance(query.columns[0].type, types.IntegerType)
    assert isinstance(query.columns[1].type, types.IntegerType)
    assert isinstance(query.columns[2].type, types.IntegerType)
    assert isinstance(query.columns[3].type, types.StringType)
    assert isinstance(query.columns[4].type, types.IntegerType)
    assert isinstance(query.columns[5].type, types.StringType)
    assert isinstance(query.columns[6].type, types.IntegerType)
    assert query.columns[0].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].table.alias_or_name == ast.Name(  # type: ignore
        name="EXPLODE",
        quote_style="",
        namespace=None,
    )
    assert query.columns[4].table.alias_or_name == ast.Name(  # type: ignore
        name="EXPLODE",
        quote_style="",
        namespace=None,
    )
    assert query.columns[5].table.alias_or_name == ast.Name(  # type: ignore
        name="EXPLODE",
        quote_style="",
        namespace=None,
    )
    assert query.columns[6].table.alias_or_name == ast.Name(  # type: ignore
        name="EXPLODE",
        quote_style="",
        namespace=None,
    )


@pytest.mark.asyncio
async def test_ast_compile_lateral_view_explode8(session: AsyncSession):
    """
    Test lateral view explode of a map (both table and column aliased)
    """

    query = parse(
        """SELECT a, b, c, c_age.k1, c_age.v1, d_age.k2, d_age.v2
    FROM (
      SELECT 1 as a, 2 as b, 3 as c, MAP('a',1,'b',2) as d, MAP('c',1,'d',2) as e
    ) AS foo
    LATERAL VIEW EXPLODE(d) c_age AS k1, v1
    LATERAL VIEW EXPLODE(e) d_age AS k2, v2;
    """,
    )
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)

    assert not exc.errors

    assert query.columns[0].is_compiled()
    assert query.columns[1].is_compiled()
    assert query.columns[2].is_compiled()
    assert query.columns[3].is_compiled()
    assert query.columns[4].is_compiled()
    assert query.columns[5].is_compiled()
    assert query.columns[6].is_compiled()
    assert query.columns[0].name == ast.Name(  # type: ignore
        name="a",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].name == ast.Name(  # type: ignore
        name="b",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].name == ast.Name(  # type: ignore
        name="c",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].name == ast.Name(  # type: ignore
        name="k1",
        quote_style="",
        namespace=ast.Name("c_age"),
    )
    assert query.columns[4].name == ast.Name(  # type: ignore
        name="v1",
        quote_style="",
        namespace=ast.Name("c_age"),
    )
    assert query.columns[5].name == ast.Name(  # type: ignore
        name="k2",
        quote_style="",
        namespace=ast.Name("d_age"),
    )
    assert query.columns[6].name == ast.Name(  # type: ignore
        name="v2",
        quote_style="",
        namespace=ast.Name("d_age"),
    )
    assert isinstance(query.columns[0].type, types.IntegerType)
    assert isinstance(query.columns[1].type, types.IntegerType)
    assert isinstance(query.columns[2].type, types.IntegerType)
    assert isinstance(query.columns[3].type, types.StringType)
    assert isinstance(query.columns[4].type, types.IntegerType)
    assert isinstance(query.columns[5].type, types.StringType)
    assert isinstance(query.columns[6].type, types.IntegerType)
    assert query.columns[0].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[1].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[2].table.alias_or_name == ast.Name(  # type: ignore
        name="foo",
        quote_style="",
        namespace=None,
    )
    assert query.columns[3].table.alias_or_name == ast.Name(  # type: ignore
        name="c_age",
        quote_style="",
        namespace=None,
    )
    assert query.columns[4].table.alias_or_name == ast.Name(  # type: ignore
        name="c_age",
        quote_style="",
        namespace=None,
    )
    assert query.columns[5].table.alias_or_name == ast.Name(  # type: ignore
        name="d_age",
        quote_style="",
        namespace=None,
    )
    assert query.columns[6].table.alias_or_name == ast.Name(  # type: ignore
        name="d_age",
        quote_style="",
        namespace=None,
    )


@pytest.mark.asyncio
async def test_ast_compile_inline_table(session: AsyncSession):
    """
    Test parsing and compiling an inline table with VALUES (...)
    """
    query_str_explicit_columns = """SELECT
  w.a AS one,
  w.b AS two,
  w.c AS three,
  w.d AS four
FROM VALUES
  ('1', 1, 2, 1),
  ('11', 1, 3, 1),
  ('111', 1, 2, 1),
  ('1111', 1, 3, 1),
  ('11111', 1, 4, 1),
  ('111111', 1, 5, 1) AS w(a, b, c, d)"""
    expected_columns = [
        ("one", types.StringType()),
        ("two", types.IntegerType()),
        ("three", types.IntegerType()),
        ("four", types.IntegerType()),
    ]
    expected_values = [
        [
            ast.String(value="'1'"),
            ast.Number(value=1, _type=None),
            ast.Number(value=2, _type=None),
            ast.Number(value=1, _type=None),
        ],
        [
            ast.String(value="'11'"),
            ast.Number(value=1, _type=None),
            ast.Number(value=3, _type=None),
            ast.Number(value=1, _type=None),
        ],
        [
            ast.String(value="'111'"),
            ast.Number(value=1, _type=None),
            ast.Number(value=2, _type=None),
            ast.Number(value=1, _type=None),
        ],
        [
            ast.String(value="'1111'"),
            ast.Number(value=1, _type=None),
            ast.Number(value=3, _type=None),
            ast.Number(value=1, _type=None),
        ],
        [
            ast.String(value="'11111'"),
            ast.Number(value=1, _type=None),
            ast.Number(value=4, _type=None),
            ast.Number(value=1, _type=None),
        ],
        [
            ast.String(value="'111111'"),
            ast.Number(value=1, _type=None),
            ast.Number(value=5, _type=None),
            ast.Number(value=1, _type=None),
        ],
    ]
    expected_table_name = ast.Name(  # type: ignore
        name="w",
        quote_style="",
        namespace=None,
    )
    query = parse(query_str_explicit_columns)
    exc = DJException()
    assert not exc.errors

    ctx = ast.CompileContext(session=session, exception=exc)
    assert parse(str(query)) == query
    assert compare_query_strings(str(query), query_str_explicit_columns)

    await query.compile(ctx)
    assert [
        (col.alias_or_name.name, col.type)  # type: ignore
        for col in query.select.projection
    ] == expected_columns
    assert query.select.from_.relations[0].primary.values == expected_values  # type: ignore
    assert query.columns[0].table.alias_or_name == expected_table_name  # type: ignore

    query_str_implicit_columns = """SELECT
  w.col1 AS one,
  w.col2 AS two,
  w.col3 AS three,
  w.col4 AS four
FROM VALUES
  ('1', 1, 2, 1),
  ('11', 1, 3, 1),
  ('111', 1, 2, 1),
  ('1111', 1, 3, 1),
  ('11111', 1, 4, 1),
  ('111111', 1, 5, 1) AS w"""
    query = parse(query_str_implicit_columns)
    exc = DJException()
    assert not exc.errors

    ctx = ast.CompileContext(session=session, exception=exc)
    assert parse(str(query)) == query
    assert compare_query_strings(str(query), query_str_implicit_columns)

    await query.compile(ctx)
    assert [
        (col.alias_or_name.name, col.type)  # type: ignore
        for col in query.select.projection
    ] == expected_columns
    assert query.select.from_.relations[0].primary.values == expected_values  # type: ignore
    assert query.columns[0].table.alias_or_name == expected_table_name  # type: ignore

    query_str = """SELECT tab.source FROM VALUES ('a'), ('b'), ('c') AS tab(source)"""
    query = parse(query_str)
    exc = DJException()
    assert not exc.errors
    assert str(parse(str(query))) == str(parse(query_str))

    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)
    assert [
        (col.alias_or_name.name, col.type)  # type: ignore
        for col in query.select.projection
    ] == [("source", types.StringType())]
    assert [
        val[0].value
        for val in query.select.from_.relations[0].primary.values  # type: ignore
    ] == ["'a'", "'b'", "'c'"]
    assert query.columns[0].table.alias_or_name == ast.Name(  # type: ignore
        name="tab",
        quote_style="",
        namespace=None,
    )

    query_str = """SELECT tab.col1 FROM VALUES ('a'), ('b'), ('c') AS tab"""
    query = parse(query_str)
    exc = DJException()
    assert not exc.errors
    assert str(parse(str(query))) == str(parse(query_str))

    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)
    assert [
        (col.alias_or_name.name, col.type)  # type: ignore
        for col in query.select.projection
    ] == [("col1", types.StringType())]
    assert [
        val[0].value
        for val in query.select.from_.relations[0].primary.values  # type: ignore
    ] == ["'a'", "'b'", "'c'"]
    assert query.columns[0].table.alias_or_name == ast.Name(  # type: ignore
        name="tab",
        quote_style="",
        namespace=None,
    )


@pytest.mark.asyncio
async def test_ast_subscript_handling(session: AsyncSession):
    """
    Test parsing a query with subscripts
    """
    query_str = """SELECT
  w.a[1]['a'] as a_,
  w.a[1]['b'] as b_
FROM VALUES
  (array(named_struct('a', 1, 'b', 2), named_struct('a', 300, 'b', 20))) AS w(a)"""
    query = parse(str(query_str))
    assert str(parse(str(query))) == str(parse(str(query_str)))
    exc = DJException()
    ctx = ast.CompileContext(session=session, exception=exc)
    await query.compile(ctx)
    assert not exc.errors
    assert [
        (col.alias_or_name.name, col.type)  # type: ignore
        for col in query.select.projection
    ] == [("a_", types.IntegerType()), ("b_", types.IntegerType())]


@pytest.mark.asyncio
async def test_ast_hints():
    """
    Test that parsing a query with hints will yield an AST that includes the hints
    """
    # Test join hints for broadcast joins
    query_str = (
        """SELECT /*+ BROADCAST(t1) */ * FROM t1 INNER JOIN t2 ON t1.key = t2.key"""
    )
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "BROADCAST"
    assert [col.name.name for col in query.select.hints[0].parameters] == ["t1"]
    assert "/*+ BROADCAST(t1) */" in str(query)

    query_str = (
        """SELECT /*+ BROADCASTJOIN(t1) */ * FROM t1 INNER JOIN t2 ON t1.key = t2.key"""
    )
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "BROADCASTJOIN"
    assert [col.name.name for col in query.select.hints[0].parameters] == ["t1"]
    assert "/*+ BROADCASTJOIN(t1) */" in str(query)

    query_str = (
        """SELECT /*+ MAPJOIN(t2) */ * FROM t1 right JOIN t2 ON t1.key = t2.key"""
    )
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "MAPJOIN"
    assert [col.name.name for col in query.select.hints[0].parameters] == ["t2"]
    assert "/*+ MAPJOIN(t2) */" in str(query)

    # Test join hints for shuffle sort merge join
    query_str = (
        """SELECT /*+ SHUFFLE_MERGE(t1) */ * FROM t1 INNER JOIN t2 ON t1.key = t2.key"""
    )
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "SHUFFLE_MERGE"
    assert [col.name.name for col in query.select.hints[0].parameters] == ["t1"]
    assert "/*+ SHUFFLE_MERGE(t1) */" in str(query)

    query_str = (
        """SELECT /*+ MERGEJOIN(t2) */ * FROM t1 INNER JOIN t2 ON t1.key = t2.key"""
    )
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "MERGEJOIN"
    assert [col.name.name for col in query.select.hints[0].parameters] == ["t2"]
    assert "/*+ MERGEJOIN(t2) */" in str(query)

    query_str = """SELECT /*+ MERGE(t1) */ * FROM t1 INNER JOIN t2 ON t1.key = t2.key"""
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "MERGE"
    assert [col.name.name for col in query.select.hints[0].parameters] == ["t1"]
    assert "/*+ MERGE(t1) */" in str(query)

    # Test join hints for shuffle hash join
    query_str = (
        """SELECT /*+ SHUFFLE_HASH(t1) */ * FROM t1 INNER JOIN t2 ON t1.key = t2.key"""
    )
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "SHUFFLE_HASH"
    assert [col.name.name for col in query.select.hints[0].parameters] == ["t1"]
    assert "/*+ SHUFFLE_HASH(t1) */" in str(query)

    # Test join hints for shuffle-and-replicate nested loop join
    query_str = "SELECT /*+ SHUFFLE_REPLICATE_NL(t1) */ * FROM t1 INNER JOIN t2 ON t1.key = t2.key"
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "SHUFFLE_REPLICATE_NL"
    assert [col.name.name for col in query.select.hints[0].parameters] == ["t1"]
    assert "/*+ SHUFFLE_REPLICATE_NL(t1) */" in str(query)

    # Test multiple join hints
    query_str = (
        "SELECT /*+ BROADCAST(t1), MERGE(t1, t2) */ * FROM t1 "
        "INNER JOIN t2 ON t1.key = t2.key"
    )
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "BROADCAST"
    assert [col.name.name for col in query.select.hints[0].parameters] == ["t1"]
    assert cast(ast.Hint, query.select.hints[1]).name.name == "MERGE"
    assert [col.name.name for col in query.select.hints[1].parameters] == ["t1", "t2"]
    assert "/*+ BROADCAST(t1), MERGE(t1, t2) */" in str(query)

    # Test partitioning hints
    query_str = """SELECT /*+ REPARTITION(c) */ c, b, a FROM t"""
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "REPARTITION"
    assert [str(col) for col in query.select.hints[0].parameters] == ["c"]
    assert "/*+ REPARTITION(c) */" in str(query)

    query_str = """SELECT /*+ COALESCE(3) */ * FROM t"""
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "COALESCE"
    assert [str(col) for col in query.select.hints[0].parameters] == ["3"]
    assert "/*+ COALESCE(3) */" in str(query)

    query_str = """SELECT /*+ REPARTITION(3) */ * FROM t"""
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "REPARTITION"
    assert [str(col) for col in query.select.hints[0].parameters] == ["3"]
    assert "/*+ REPARTITION(3) */" in str(query)

    query_str = """SELECT /*+ REPARTITION(3, c) */ * FROM t"""
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "REPARTITION"
    assert [str(col) for col in query.select.hints[0].parameters] == ["3", "c"]
    assert "/*+ REPARTITION(3, c) */" in str(query)

    query_str = """SELECT /*+ REPARTITION_BY_RANGE(c) */ * FROM t"""
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "REPARTITION_BY_RANGE"
    assert [str(col) for col in query.select.hints[0].parameters] == ["c"]
    assert "/*+ REPARTITION_BY_RANGE(c) */" in str(query)

    query_str = """SELECT /*+ REPARTITION_BY_RANGE(3, c) */ * FROM t"""
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "REPARTITION_BY_RANGE"
    assert [str(col) for col in query.select.hints[0].parameters] == ["3", "c"]
    assert "/*+ REPARTITION_BY_RANGE(3, c) */" in str(query)

    query_str = """SELECT /*+ REBALANCE */ * FROM t"""
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "REBALANCE"
    assert [str(col) for col in query.select.hints[0].parameters] == []
    assert "/*+ REBALANCE */" in str(query)

    query_str = """SELECT /*+ REBALANCE(3) */ * FROM t"""
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "REBALANCE"
    assert [str(col) for col in query.select.hints[0].parameters] == ["3"]
    assert "/*+ REBALANCE(3) */" in str(query)

    query_str = """SELECT /*+ REBALANCE(c) */ * FROM t"""
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "REBALANCE"
    assert [str(col) for col in query.select.hints[0].parameters] == ["c"]
    assert "/*+ REBALANCE(c) */" in str(query)

    query_str = """SELECT /*+ REBALANCE(3, c) */ * FROM t"""
    query = parse(str(query_str))
    assert cast(ast.Hint, query.select.hints[0]).name.name == "REBALANCE"
    assert [str(col) for col in query.select.hints[0].parameters] == ["3", "c"]
    assert "/*+ REBALANCE(3, c) */" in str(query)


def test_bake_ctes_preserves_table_alias():
    """
    Test that bake_ctes preserves the table alias when inlining CTEs.

    When a CTE is referenced with an alias (e.g., FROM my_cte AS t),
    the alias should be preserved after inlining so that column
    references like t.column_name still resolve correctly.
    """
    query_str = """
    WITH monthly_totals AS (
        SELECT region, SUM(amount) AS total
        FROM orders
        GROUP BY region
    )
    SELECT
        m.region,
        m.total
    FROM monthly_totals m
    """
    query = parse(query_str)
    baked = query.bake_ctes()

    # The inlined CTE should use alias 'm', not 'monthly_totals'
    result_sql = str(baked)
    assert "m.region" in result_sql or "AS m" in result_sql
    # Should not have dangling reference to 'monthly_totals' as table name
    # when columns are prefixed with 'm'
    assert "monthly_totals.region" not in result_sql


def test_bake_ctes_multiple_references_different_aliases():
    """
    Test that bake_ctes handles multiple references to the same CTE
    with different aliases, including CTE-referencing-CTE patterns.

    Each reference should get its own copy with the correct alias.
    """
    query_str = """
    WITH base_data AS (
        SELECT id, category, value FROM source_table
    ),
    aggregated AS (
        SELECT category, SUM(value) AS total
        FROM base_data
        GROUP BY category
    )
    SELECT
        b.id,
        b.category,
        b.value,
        a.total
    FROM base_data b
    JOIN aggregated a ON b.category = a.category
    """
    query = parse(query_str)
    baked = query.bake_ctes()

    result_sql = str(baked)
    # Main query should have aliases 'b' and 'a'
    assert "b.id" in result_sql or "AS b" in result_sql
    assert "a.total" in result_sql or "AS a" in result_sql
    # Should not have CTE names as table references in column prefixes
    assert "base_data.id" not in result_sql
    assert "aggregated.total" not in result_sql


def test_struct_column_name_deep_namespace():
    """
    struct_column_name must preserve the full intermediate struct path for namespaces
    deeper than 2 levels.  Before the fix, only namespace[1] was returned, stripping
    everything between the table alias and the leaf field.

    Regression test for: alias.struct_col.level1.level2.field_leaf
    """
    # Use parse() so the AST column is built with the correct linked-Name structure
    query = parse(
        "SELECT alias.struct_col.level1.level2.field_leaf FROM table",
    )
    col = list(query.find_all(ast.Column))[0]

    # Simulate what set_struct_ref() + add_table() do during compilation
    col.set_struct_ref()
    col._table = ast.Table(name=ast.Name("alias"))

    assert col.struct_column_name == "struct_col.level1.level2", (
        "struct_column_name must include all namespace elements after the table alias"
    )
    assert col.struct_subscript == "field_leaf"
    assert str(col) == ("alias.struct_col.level1.level2.field_leaf"), (
        "Column.__str__ must render the full struct path without dropping intermediate levels"
    )


def test_values_clause_explicit_column_aliases():
    """(VALUES (1, 2)) AS v(a, b) — inner Query._columns should use 'a'/'b', not 'col1'/'col2'."""
    query_ast = parse("SELECT v.a, v.b FROM (VALUES (1, 2)) AS v(a, b)")
    all_queries = list(query_ast.find_all(ast.Query))
    inner_q = [q for q in all_queries if q.alias is not None][0]
    assert inner_q.alias.name == "v"
    col_names = [col.name.name for col in inner_q.select._columns]
    assert col_names == ["a", "b"], f"Expected ['a', 'b'], got {col_names}"


def test_values_clause_trailing_comma_rejected():
    """
    A stray trailing comma in a VALUES list used to slip through because `AS` is
    a nonReserved keyword and got parsed as a phantom single-column row. The
    InlineTable visitor now rejects row-width mismatches.
    """
    sql = """SELECT
      CAST(country_id AS BIGINT) AS country_id
      , country_name
    FROM VALUES
      (1, 'US'),
      (2, 'CA'),
      (3, 'MX'),
      (4, 'BR'),
    AS t(country_id, country_name)"""
    with pytest.raises(
        DJParseException,
        match=r"All rows in a VALUES clause must have the same number of columns",
    ):
        parse(sql)


def test_values_clause_alias_arity_mismatch_rejected():
    """Explicit column alias count must match the VALUES row width — Spark
    rejects this and DJ used to silently truncate, masking author typos."""
    with pytest.raises(
        DJParseException,
        match=r"VALUES clause has 2 column\(s\) but alias `t` declares 1",
    ):
        parse("SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(only_one)")


def test_struct_column_name_two_level():
    """
    The original 2-level struct case must continue to work after the deep-namespace fix.
    """
    query = parse("SELECT tbl.struct_col.field_leaf FROM tbl")
    col = list(query.find_all(ast.Column))[0]

    col.set_struct_ref()
    col._table = ast.Table(name=ast.Name("tbl"))

    assert col.struct_column_name == "struct_col"
    assert col.struct_subscript == "field_leaf"
    assert str(col) == "tbl.struct_col.field_leaf"


def test_binaryop_and_with_no_args_returns_none():
    """
    `BinaryOp.And(*[])` (i.e. spreading an empty filter list) must not raise.
    Callers should be able to safely no-op when there are no conditions.
    """
    assert ast.BinaryOp.And() is None


def test_binaryop_and_with_single_arg_returns_it_unchanged():
    """
    A single condition collapses to itself (no AND wrapping).
    """
    col = ast.Column(name=ast.Name("x"))
    assert ast.BinaryOp.And(col) is col


def test_binaryop_and_chains_multiple_conditions():
    """
    Multiple conditions roll up into nested BinaryOp(AND, ...) expressions.
    """
    a = ast.Column(name=ast.Name("a"))
    b = ast.Column(name=ast.Name("b"))
    c = ast.Column(name=ast.Name("c"))
    result = ast.BinaryOp.And(a, b, c)
    assert isinstance(result, ast.BinaryOp)
    assert result.op == ast.BinaryOpKind.And
    # Right-most is c, left side is (a AND b)
    assert result.right is c
    assert isinstance(result.left, ast.BinaryOp)
    assert result.left.left is a
    assert result.left.right is b


def test_binaryop_and_with_empty_spread_does_not_raise():
    """
    Regression test for production crash: BinaryOp.And() missing required arg 'left'.
    Triggered when a caller unpacks an empty filter list, e.g.
        ast.BinaryOp.And(*conditions)  # conditions == []
    """
    conditions = []
    # Should not raise TypeError
    assert ast.BinaryOp.And(*conditions) is None


def test_to_sql_transpiles_functions_for_dialect(monkeypatch):
    """
    ``to_sql`` should run the rendered SQL through the generic transpiler, not just
    DJ's native dialect rendering. ``collect_list`` is a Spark-only function with no
    entry in ``render_for_dialect``'s function map, so it only becomes Trino's
    ``array_agg`` if real transpilation happens.
    """
    # The dialect->plugin registry is process-global and other tests/fixtures mutate
    # it; pin the dialects under test to the real sqlglot plugin (auto-restored).
    from datajunction_server.models.dialect import DialectRegistry
    from datajunction_server.transpilation import SQLGlotTranspilationPlugin

    for name in ("spark", "trino"):
        monkeypatch.setitem(
            DialectRegistry._registry,
            name,
            SQLGlotTranspilationPlugin,
        )

    query = parse("SELECT collect_list(x) AS c FROM t")

    trino = ast.to_sql(query, Dialect.TRINO)
    assert "ARRAY_AGG" in trino.upper()
    assert "COLLECT_LIST" not in trino.upper()

    # Spark is the canonical dialect, so the Spark-native function is preserved.
    spark = ast.to_sql(query, Dialect.SPARK)
    assert "COLLECT_LIST" in spark.upper()

    # No dialect => no transpilation, canonical names returned verbatim.
    assert "COLLECT_LIST" in ast.to_sql(query, None).upper()


def test_to_sql_writes_trino_only_functions_for_spark(monkeypatch):
    """
    DJ accepts ``to_utf8``, which only Trino has. Spark SQL from DJ must use
    the Spark form, or the Spark materialization of the node fails (DJ-9).
    """
    from datajunction_server.models.dialect import DialectRegistry
    from datajunction_server.transpilation import SQLGlotTranspilationPlugin

    monkeypatch.setitem(
        DialectRegistry._registry,
        "spark",
        SQLGlotTranspilationPlugin,
    )
    query = parse("SELECT CAST(to_utf8(country) AS STRING) AS c, upper(x) FROM t")

    spark = ast.to_sql(query, Dialect.SPARK)
    assert "ENCODE(country, 'utf-8')" in spark
    assert "TO_UTF8" not in spark.upper()
    # Functions that Spark has stay as they are
    assert "UPPER(x)" in spark

    # Other dialects and the canonical form keep the call
    assert "to_utf8(country)" in str(query)
    with ast.render_for_dialect(Dialect.TRINO):
        assert "to_utf8(country)" in str(query)


def test_trino_only_call_for_spark_keeps_sql_it_cannot_read():
    """A call that SQLGlot can't read as Trino SQL stays as it is."""
    assert ast._trino_only_call_for_spark("to_utf8", "to_utf8(`x`") == "to_utf8(`x`"


def test_to_sql_passes_dj_table_schema_to_sqlglot(monkeypatch):
    """Compiled DJ table metadata is retained for SQLGlot type annotation."""
    from types import SimpleNamespace

    from datajunction_server.models.dialect import DialectRegistry
    from datajunction_server.transpilation import SQLGlotTranspilationPlugin

    monkeypatch.setitem(
        DialectRegistry._registry,
        "bigquery",
        SQLGlotTranspilationPlugin,
    )
    query = parse(
        "SELECT events.payload['name'] FROM catalog.schema.events AS events",
    )
    table = query.select.from_.relations[0].primary
    table.set_dj_node(
        SimpleNamespace(
            columns=[
                SimpleNamespace(
                    name="payload",
                    type=types.StructType(
                        types.NestedField("name", types.StringType()),
                    ),
                ),
            ],
        ),
    )

    assert "`events`.`payload`.name" in ast.to_sql(query, Dialect.BIGQUERY)


@pytest.mark.parametrize(
    ("dj_type", "expected"),
    [
        (types.NullType(), "NULL"),
        (types.FixedType(8), "BINARY(8)"),
        (types.DecimalType(12, 3), "DECIMAL(12, 3)"),
        (types.BooleanType(), "BOOLEAN"),
        (types.TinyIntType(), "TINYINT"),
        (types.SmallIntType(), "SMALLINT"),
        (types.IntegerType(), "INT"),
        (types.LongType(), "BIGINT"),
        (types.BigIntType(), "BIGINT"),
        (types.FloatType(), "FLOAT"),
        (types.DoubleType(), "DOUBLE"),
        (types.DateType(), "DATE"),
        (types.TimeType(), "TIME"),
        (types.TimestampType(), "TIMESTAMP"),
        (types.TimestamptzType(), "TIMESTAMPTZ"),
        (types.StringType(), "TEXT"),
        (types.VarcharType(20), "VARCHAR(20)"),
        (types.UUIDType(), "UUID"),
        (types.BinaryType(), "BINARY"),
        (types.DayTimeIntervalType(), "INTERVAL DAY TO SECOND"),
        (types.YearMonthIntervalType(), "INTERVAL YEAR TO MONTH"),
        (types.UnknownType(), "UNKNOWN"),
        (types.WildcardType(), "UNKNOWN"),
    ],
)
def test_sqlglot_type_maps_dj_types(dj_type, expected):
    assert ast._sqlglot_type(dj_type).sql() == expected


def test_sqlglot_type_maps_nested_types():
    dj_type = types.StructType(
        types.NestedField("id", types.IntegerType(), is_optional=False),
        types.NestedField(
            "attributes",
            types.MapType(
                types.StringType(),
                types.ListType(types.TimestampType()),
            ),
        ),
    )

    result = ast._sqlglot_type(dj_type)

    assert result.this == sqlglot_exp.DataType.Type.STRUCT
    assert result.sql() == (
        "STRUCT<id INT NOT NULL, attributes MAP<TEXT, ARRAY<TIMESTAMP>>>"
    )
