"""Tests the transpilation plugins."""

from unittest import mock

import pytest
import sqlglot

from datajunction_server.models.dialect import Dialect, DialectRegistry
from datajunction_server.models.engine import Dialect
from datajunction_server.models.metric import TranslatedSQL
from datajunction_server.models.sql import GeneratedSQL, NodeNameVersion
from datajunction_server.transpilation import (
    SQLGlotTranspilationPlugin,
    SQLTranspilationPlugin,
    transpile_sql,
)


def test_get_transpilation_plugin(regular_settings) -> None:
    """
    Test ``get_transpilation_plugin``
    """
    plugin = DialectRegistry.get_plugin(Dialect.SPARK.value)
    assert plugin == SQLGlotTranspilationPlugin
    assert plugin.package_name == "sqlglot"

    plugin = DialectRegistry.get_plugin(Dialect.TRINO.value)
    assert plugin == SQLGlotTranspilationPlugin

    plugin = DialectRegistry.get_plugin(Dialect.DRUID.value)
    assert plugin == SQLGlotTranspilationPlugin


def test_get_transpilation_plugin_unknown() -> None:
    """
    Test ``get_transpilation_plugin`` with an unknown plugin
    """
    plugin = DialectRegistry.get_plugin("random")
    assert not plugin


def test_translated_sql() -> None:
    """
    Verify that the TranslatedSQL object will call the configured transpilation plugin
    """
    translated_sql = TranslatedSQL.create(
        sql="1",
        columns=[],
        dialect=Dialect.SPARK,
    )
    assert translated_sql.sql == "1"
    generated_sql = GeneratedSQL.create(
        node=NodeNameVersion(name="a", version="v1.0"),
        sql="1",
        columns=[],
        dialect=Dialect.SPARK,
    )
    assert generated_sql.sql == "1"


def test_druid_sql(regular_settings) -> None:
    """
    Verify that the TranslatedSQL object will call the configured transpilation plugin
    """
    translated_sql = TranslatedSQL.create(
        sql="SELECT 1",
        columns=[],
        dialect=Dialect.DRUID,
    )
    assert translated_sql.sql == "SELECT\n  1"
    generated_sql = GeneratedSQL.create(
        node=NodeNameVersion(name="a", version="v1.0"),
        sql="SELECT 1",
        columns=[],
        dialect=Dialect.DRUID,
    )
    assert generated_sql.sql == "SELECT\n  1"


def test_sqlglot_transpile_success():
    with mock.patch(
        "datajunction_server.transpilation.settings.transpilation_plugins",
        return_value=["sqlglot"],
    ):
        plugin = SQLGlotTranspilationPlugin()
        DialectRegistry.register("custom123", SQLGlotTranspilationPlugin)
        result = plugin.transpile_sql(
            "SELECT * FROM bar",
            input_dialect=Dialect.TRINO,
            output_dialect=Dialect.SPARK,
        )
        assert result == "SELECT\n  *\nFROM bar"

        result = plugin.transpile_sql(
            "SELECT * FROM bar",
            input_dialect=Dialect.TRINO,
            output_dialect=Dialect("custom123"),
        )
        assert result == "SELECT * FROM bar"


def test_sqlglot_transpile_uses_schema_to_annotate_types():
    """Schema types are attached before dialect-specific SQL generation."""
    plugin = SQLGlotTranspilationPlugin()
    result = plugin.transpile_sql(
        "SELECT t.payload['name'] FROM catalog.schema.events AS t",
        input_dialect=Dialect.SPARK,
        output_dialect=Dialect.BIGQUERY,
        schema={
            "catalog": {
                "schema": {
                    "events": {"payload": "struct<name string>"},
                },
            },
        },
    )

    assert result == (
        "SELECT\n  `t`.`payload`.name AS `name`\n"
        "FROM `catalog`.`schema`.`events` AS `t`"
    )


@pytest.mark.parametrize(
    "date_column",
    ["batch_market_launch_region_date", "season_market_launch_region_date"],
)
@pytest.mark.parametrize(
    "timestamp",
    ["current_timestamp()", "CAST(current_timestamp() AS TIMESTAMP)"],
)
def test_druid_content_cube_timezone_filter(date_column, timestamp):
    """Content cube date cutoffs must use executable, timezone-aware Druid SQL."""
    result = SQLGlotTranspilationPlugin().transpile_sql(
        f"""SELECT * FROM cube
WHERE {date_column} IS NOT NULL
  AND {date_column} <= CAST(
    date_format(from_utc_timestamp({timestamp}, 'America/Los_Angeles'),
                'yyyyMMdd') AS INT)""",
        input_dialect=Dialect.SPARK,
        output_dialect=Dialect.DRUID,
    )

    expected = f"""SELECT * FROM cube
WHERE NOT {date_column} IS NULL
  AND {date_column} <= CAST(TIME_FORMAT(
    CAST(TIME_PARSE(
      TIME_FORMAT(CAST(CURRENT_TIMESTAMP AS TIMESTAMP),
                  'yyyy-MM-dd HH:mm:ss.SSS', 'America/Los_Angeles'),
      'yyyy-MM-dd HH:mm:ss.SSS', 'UTC') AS TIMESTAMP), 'yyyyMMdd') AS INT)"""
    assert sqlglot.parse_one(result, read="druid") == sqlglot.parse_one(
        expected,
        read="druid",
    )


@pytest.mark.parametrize(
    ("timestamp", "expected"),
    [
        ("event_time", "CAST(event_time AS TIMESTAMP)"),
        (
            "from_utc_timestamp(event_time, 'Asia/Tokyo')",
            (
                "CAST(TIME_PARSE(TIME_FORMAT(CAST(event_time AS TIMESTAMP), "
                "'yyyy-MM-dd HH:mm:ss.SSS', 'Asia/Tokyo'), "
                "'yyyy-MM-dd HH:mm:ss.SSS', 'UTC') AS TIMESTAMP)"
            ),
        ),
        (
            "from_utc_timestamp('2026-03-08 09:59:59', 'America/Los_Angeles')",
            (
                "CAST(TIME_PARSE(TIME_FORMAT(CAST('2026-03-08 09:59:59' AS TIMESTAMP), "
                "'yyyy-MM-dd HH:mm:ss.SSS', 'America/Los_Angeles'), "
                "'yyyy-MM-dd HH:mm:ss.SSS', 'UTC') AS TIMESTAMP)"
            ),
        ),
    ],
)
@pytest.mark.parametrize("pattern", ["yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd HH:mm:ss z"])
def test_druid_date_format(timestamp, expected, pattern):
    """Preserve timestamp conversions and translate Java date/time format tokens."""
    result = SQLGlotTranspilationPlugin().transpile_sql(
        f"SELECT date_format({timestamp}, '{pattern}') FROM events",
        input_dialect=Dialect.SPARK,
        output_dialect=Dialect.DRUID,
    )
    assert sqlglot.parse_one(result, read="druid").sql() == (
        f"SELECT TIME_FORMAT({expected}, '{pattern}') FROM events"
    )


def test_druid_from_utc_timestamp():
    """Timezone conversion works independently of date formatting."""
    result = SQLGlotTranspilationPlugin().transpile_sql(
        "SELECT from_utc_timestamp(event_time, 'Asia/Tokyo') FROM events",
        input_dialect=Dialect.SPARK,
        output_dialect=Dialect.DRUID,
    )
    assert sqlglot.parse_one(result, read="druid").sql() == (
        "SELECT TIME_PARSE(TIME_FORMAT(CAST(event_time AS TIMESTAMP), "
        "'yyyy-MM-dd HH:mm:ss.SSS', 'Asia/Tokyo'), "
        "'yyyy-MM-dd HH:mm:ss.SSS', 'UTC') FROM events"
    )


def test_druid_try_cast():
    """Druid uses CAST for nullable conversions; TRY_CAST is unsupported."""
    result = SQLGlotTranspilationPlugin().transpile_sql(
        "SELECT TRY_CAST(value AS INT) FROM events",
        input_dialect=Dialect.SPARK,
        output_dialect=Dialect.DRUID,
    )
    assert result == "SELECT\n  CAST(value AS INT)\nFROM events"


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        # Integer operands: cast, so Druid does not truncate (5 / 2 = 2.5)
        (
            "SELECT SUM(qty) * 1 / COUNT(*) FROM t",
            "SELECT CAST(SUM(qty) * 1 AS DOUBLE) / NULLIF(COUNT(*), 0) FROM t",
        ),
        ("SELECT 5 / 2", "SELECT CAST(5 AS DOUBLE) / NULLIF(2, 0)"),
        # A floating-point operand already divides as a fraction
        (
            "SELECT CAST(a AS DOUBLE) / b FROM t",
            "SELECT CAST(a AS DOUBLE) / NULLIF(b, 0) FROM t",
        ),
        ("SELECT a / 2.5E0 FROM t", "SELECT a / NULLIF(2.5E0, 0) FROM t"),
    ],
)
def test_druid_division_is_typed(query, expected):
    """A Spark "/" divides as a fraction in Druid too (DJ-41)."""
    result = SQLGlotTranspilationPlugin().transpile_sql(
        query,
        input_dialect=Dialect.SPARK,
        output_dialect=Dialect.DRUID,
    )
    assert sqlglot.parse_one(result, read="druid").sql(dialect="druid") == expected


def test_druid_division_uses_schema_types():
    """A DOUBLE column from the schema is not cast again."""
    result = SQLGlotTranspilationPlugin().transpile_sql(
        "SELECT amount / qty FROM db.t",
        input_dialect=Dialect.SPARK,
        output_dialect=Dialect.DRUID,
        schema={"db": {"t": {"amount": "double", "qty": "bigint"}}},
    )
    assert "CAST" not in result


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        (
            Dialect.SPARK,
            (
                "SELECT\n  CAST(DATE_FORMAT(\n"
                "    FROM_UTC_TIMESTAMP(CAST(CURRENT_TIMESTAMP() AS TIMESTAMP), "
                "'America/Los_Angeles'),\n    'yyyyMMdd'\n  ) AS INT)"
            ),
        ),
        (
            Dialect.TRINO,
            (
                "SELECT\n  TRY_CAST(DATE_FORMAT(\n"
                "    CAST(AT_TIMEZONE(CAST(CURRENT_TIMESTAMP AS TIMESTAMP), "
                "'America/Los_Angeles') AS TIMESTAMP),\n    '%Y%m%d'\n  ) AS INTEGER)"
            ),
        ),
    ],
)
def test_other_dialects_timezone_format_unchanged(dialect, expected):
    """Druid-specific generation must leave other dialects' expressions intact."""
    result = SQLGlotTranspilationPlugin().transpile_sql(
        "SELECT CAST(date_format(from_utc_timestamp(current_timestamp(), "
        "'America/Los_Angeles'), 'yyyyMMdd') AS INT)",
        input_dialect=Dialect.SPARK,
        output_dialect=dialect,
    )
    assert result == expected


# TODO: Remove this skip after upgrading to a SQLGlot release containing the
# map EXPLODE type-annotation fix.
@pytest.mark.skip(reason="Requires the unreleased SQLGlot map EXPLODE fix")
def test_sqlglot_transpile_map_explode_with_schema():
    """A typed Spark map EXPLODE becomes a two-column Trino UNNEST."""
    plugin = SQLGlotTranspilationPlugin()
    result = plugin.transpile_sql(
        """SELECT
  CAST(test_id AS BIGINT) AS test_id,
  key,
  value
FROM (
  SELECT
    test_id,
    explode(map_column) AS (key, value)
  FROM some_table T
)""",
        input_dialect=Dialect.SPARK,
        output_dialect=Dialect.TRINO,
        schema={
            "some_table": {
                "test_id": "INT",
                "map_column": "MAP<INT, VARCHAR>",
            },
        },
    )

    assert (
        result
        == '''SELECT
  TRY_CAST("_0"."test_id" AS BIGINT) AS "test_id",
  "_0"."key" AS "key",
  "_0"."value" AS "value"
FROM (
  SELECT
    "t"."test_id" AS "test_id",
    _u_2."key" AS "key",
    _u_2."value" AS "value"
  FROM "some_table" AS "t"
  CROSS JOIN UNNEST("t"."map_column") AS _u_2("key", "value")
) AS "_0"'''
    )


def test_default_transpile_success():
    with mock.patch(
        "datajunction_server.transpilation.settings.transpilation_plugins",
        return_value=["default"],
    ):
        plugin = SQLTranspilationPlugin()
        DialectRegistry.register("custom123", SQLTranspilationPlugin)
        result = plugin.transpile_sql(
            "SELECT * FROM bar",
            input_dialect=Dialect.TRINO,
            output_dialect=Dialect.SPARK,
        )
        assert result == "SELECT * FROM bar"

        result = plugin.transpile_sql(
            "SELECT * FROM bar",
            input_dialect=Dialect.TRINO,
            output_dialect=Dialect("custom123"),
        )
        assert result == "SELECT * FROM bar"


def test_transpile_sql():
    with mock.patch(
        "datajunction_server.transpilation.settings.transpilation_plugins",
        return_value=["default"],
    ):
        assert transpile_sql("1", dialect=Dialect.SPARK) == "1"
        assert transpile_sql("SELECT 1", dialect=None) == "SELECT 1"


def test_translated_sql_no_dialect() -> None:
    """
    Verify that the TranslatedSQL object will call the configured transpilation plugin
    """
    translated_sql = TranslatedSQL.create(
        sql="1",
        columns=[],
        dialect=None,
    )
    assert translated_sql.sql == "1"
    assert TranslatedSQL.validate_dialect(translated_sql.dialect) is None
