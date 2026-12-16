"""Druid SQL generation for functions missing from SQLGlot's Druid dialect."""

from collections.abc import Callable
from typing import ClassVar

from sqlglot import expressions as exp
from sqlglot.dialects.druid import Druid
from sqlglot.dialects.hive import Hive


class DJDruid(Druid):
    """Extend SQLGlot's Druid dialect with native timestamp formatting."""

    # Druid TIME_FORMAT uses Java/Joda patterns, like Spark DATE_FORMAT.
    TIME_MAPPING = Hive.TIME_MAPPING

    # Druid divides two integers as integers (5 / 2 = 2). Spark, the input
    # dialect, always divides as a fraction (2.5). With typed division,
    # SQLGlot casts the left side of a Spark "/" to DOUBLE unless one side
    # is already a floating-point type.
    TYPED_DIVISION = True

    class Generator(Druid.Generator):
        """Generate native Druid functions rather than generic SQL functions."""

        # Druid stores timestamps as epoch milliseconds, without a timezone type.
        TYPE_MAPPING: ClassVar[dict[exp.DataType.Type, str]] = {
            **Druid.Generator.TYPE_MAPPING,
            exp.DataType.Type.TIMESTAMPTZ: "TIMESTAMP",
        }

        TRANSFORMS: ClassVar[dict[type[exp.Expression], Callable[..., str]]] = {
            **Druid.Generator.TRANSFORMS,
            exp.TimeToStr: lambda self, expression: self.func(
                "TIME_FORMAT",
                expression.this,
                self.format_time(expression),
            ),
            exp.TimeStrToTime: lambda self, expression: self.cast_sql(
                exp.cast(expression.this, "TIMESTAMP"),
            ),
            exp.AtTimeZone: lambda self, expression: self.at_time_zone_sql(expression),
        }

        def at_time_zone_sql(self, expression: exp.AtTimeZone) -> str:
            """Represent Spark's shifted timestamp using Druid's UTC timestamp type.

            Keep conversion separate from formatting so FROM_UTC_TIMESTAMP also
            works on its own and DATE_FORMAT can use any supported pattern.
            Druid timestamps have millisecond precision.
            """
            pattern = "'yyyy-MM-dd HH:mm:ss.SSS'"
            return self.func(
                "TIME_PARSE",
                self.func(
                    "TIME_FORMAT",
                    expression.this,
                    pattern,
                    expression.args.get("zone"),
                ),
                pattern,
                "'UTC'",
            )

        def trycast_sql(self, expression: exp.TryCast) -> str:
            """Druid CAST already returns NULL for failed conversions."""
            return self.cast_sql(expression)
