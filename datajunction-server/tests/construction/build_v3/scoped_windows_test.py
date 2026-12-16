"""Window boundaries that must stay with the existing window-stage planner."""

from types import SimpleNamespace
from typing import cast

from datajunction_server.construction.build_v3.filter_requirements import (
    MetricFilterScope,
)
from datajunction_server.construction.build_v3.scoped_windows import (
    build_scoped_window_query,
)
from datajunction_server.construction.build_v3.types import BuildContext
from datajunction_server.database.node import Node


async def test_outer_window_is_not_split_into_independently_finished_parents():
    definitions = {
        "base": "SELECT SUM(amount) FROM fact",
        "rolling": "SELECT SUM(base) OVER (ORDER BY test.date.day ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
        "other": "SELECT SUM(amount) FROM fact",
        "outer": "SELECT LAG(rolling) OVER (ORDER BY test.date.day) + other",
    }
    base = MetricFilterScope("base", ("test.date.day = 30",))
    rolling = MetricFilterScope("rolling", (), (base,))
    outer = MetricFilterScope("outer", (), (rolling, MetricFilterScope("other", ())))
    ctx = BuildContext(
        session=None,
        metrics=["outer"],
        dimensions=["test.date.day"],
        nodes={
            name: cast(Node, SimpleNamespace(current=SimpleNamespace(query=query)))
            for name, query in definitions.items()
        },
    )

    assert await build_scoped_window_query(ctx, {"outer": outer}) is None
    assert ctx.filters == []
    assert base.filters == ("test.date.day = 30",)
