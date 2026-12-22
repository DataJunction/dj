"""
Tests for the SQL planner kill switch and its metrics.
"""

from types import SimpleNamespace
from unittest import mock

import pytest
from httpx import AsyncClient

from datajunction_server.api.graphql.flags import (
    sql_planner_enabled,
)
from datajunction_server.config import Settings
from datajunction_server.instrumentation import provider as provider_module
from datajunction_server.instrumentation.provider import MetricsProvider

from .sql_planner_test import (  # noqa: F401
    INDEXER_QUERY,
    graphql,
    seeded,
    sql_planner,
)


class Recorder(MetricsProvider):
    """Collects metrics so tests can assert on them."""

    def __init__(self):
        self.counters: list[tuple[str, dict]] = []
        self.timers: list[tuple[str, dict]] = []

    def counter(self, name, value=1, tags=None):
        self.counters.append((name, tags or {}))

    def gauge(self, name, value, tags=None):  # pragma: no cover
        pass

    def timer(self, name, value_ms, tags=None):
        self.timers.append((name, tags or {}))

    def seen(self, name: str, **tags: str) -> int:
        return sum(
            1
            for n, t in self.counters
            if n == name and all(t.get(k) == v for k, v in tags.items())
        )


@pytest.fixture
def metrics():
    recorder = Recorder()
    previous = provider_module.get_metrics_provider()
    provider_module.set_metrics_provider(recorder)
    yield recorder
    provider_module.set_metrics_provider(previous)


def test_default_is_on() -> None:
    """The SQL planner is on by default."""
    assert Settings.model_fields["graphql_sql_planner"].default is True


def test_setting_is_set_by_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """The kill switch can be set purely through an environment variable."""
    monkeypatch.setenv("GRAPHQL_SQL_PLANNER", "false")
    assert Settings().graphql_sql_planner is False


def test_sql_planner_enabled_follows_the_setting() -> None:
    assert sql_planner_enabled({"settings": SimpleNamespace(graphql_sql_planner=True)})
    assert not sql_planner_enabled(
        {"settings": SimpleNamespace(graphql_sql_planner=False)},
    )


@pytest.mark.asyncio
async def test_metrics_for_served_and_declined(
    seeded: AsyncClient,  # noqa: F811
    metrics: Recorder,
) -> None:
    """The SQL planner counts served and declined requests, with a reason tag."""
    await graphql(seeded, INDEXER_QUERY, {"limit": 3})
    await graphql(
        seeded,
        "{ findNodesPaginated(limit: 3) { edges { node { name @include(if: true) } } } }",
    )
    await graphql(seeded, INDEXER_QUERY, {"after": "not-a-cursor"})
    assert metrics.seen("dj.graphql.sql_planner", result="served") == 1
    assert (
        metrics.seen("dj.graphql.sql_planner", result="declined", reason="directive")
        == 1
    )
    assert (
        metrics.seen("dj.graphql.sql_planner", result="declined", reason="bad_cursor")
        == 1
    )
    assert any(name == "dj.graphql.sql_planner_ms" for name, _ in metrics.timers)


@pytest.mark.asyncio
async def test_kill_switch_counts_nothing(
    seeded: AsyncClient,  # noqa: F811
    metrics: Recorder,
) -> None:
    """With the SQL planner off, requests use the ORM path and emit no planner metrics."""
    with sql_planner(False):
        data = await graphql(seeded, INDEXER_QUERY, {"limit": 3})
    assert data["data"]["findNodesPaginated"]["edges"]
    assert not [c for c in metrics.counters if c[0] == "dj.graphql.sql_planner"]


@pytest.mark.asyncio
async def test_planner_error_is_counted_and_raised(
    seeded: AsyncClient,  # noqa: F811
    metrics: Recorder,
) -> None:
    """A database error in the SQL planner is counted, then surfaces as usual."""
    with mock.patch(
        "datajunction_server.api.graphql.sql_planner.execute_with_retry",
        side_effect=RuntimeError("db down"),
    ):
        data = await graphql(seeded, INDEXER_QUERY, {"limit": 3})
    assert "errors" in data
    assert metrics.seen("dj.graphql.sql_planner", result="errored") == 1
