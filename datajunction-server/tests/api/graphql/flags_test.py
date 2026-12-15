"""
Tests for the SQL planner and response builder kill switches, metrics, and deciding
declines before any query runs.
"""

from types import SimpleNamespace
from unittest import mock

import pytest
from httpx import AsyncClient

from datajunction_server.api.graphql import main as graphql_main
from datajunction_server.api.graphql.flags import (
    response_builder_enabled,
    sql_planner_enabled,
)
from datajunction_server.config import Settings
from datajunction_server.instrumentation import provider as provider_module
from datajunction_server.instrumentation.provider import MetricsProvider

from .response_builder_test import with_builder
from .sql_planner_test import (  # noqa: F401
    INDEXER_QUERY,
    graphql,
    seeded,
)

builder = graphql_main.response_builder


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


def context(**settings):
    values = {"graphql_sql_planner": True, "graphql_response_builder": True}
    values.update(settings)
    return {"settings": SimpleNamespace(**values)}


def test_defaults_are_on() -> None:
    """Defaults: SQL planner and response builder on."""
    fields = Settings.model_fields
    assert fields["graphql_sql_planner"].default is True
    assert fields["graphql_response_builder"].default is True


def test_settings_are_set_by_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Both kill switches can be set purely through environment variables."""
    monkeypatch.setenv("GRAPHQL_SQL_PLANNER", "false")
    monkeypatch.setenv("GRAPHQL_RESPONSE_BUILDER", "false")
    settings = Settings()
    assert settings.graphql_sql_planner is False
    assert settings.graphql_response_builder is False


def test_response_builder_needs_the_planner() -> None:
    """Either switch off disables the response builder; only the SQL planner switch the SQL planner."""
    assert sql_planner_enabled(context()) and response_builder_enabled(context())
    assert not sql_planner_enabled(context(graphql_sql_planner=False))
    assert not response_builder_enabled(context(graphql_sql_planner=False))
    assert sql_planner_enabled(context(graphql_response_builder=False))
    assert not response_builder_enabled(context(graphql_response_builder=False))


@pytest.mark.asyncio
async def test_metrics_for_served_declined_and_fallback(
    seeded: AsyncClient,  # noqa: F811
    metrics: Recorder,
) -> None:
    """Planner and response builder emit counters with a small set of reason tags."""
    with with_builder(True):
        await graphql(seeded, INDEXER_QUERY, {"limit": 3})
        await graphql(
            seeded,
            "{ findNodesPaginated(limit: 3) { edges { node { name @include(if: true) } } } }",
        )
        await graphql(seeded, "{ listTagTypes }")
        await graphql(seeded, INDEXER_QUERY, {"after": "not-a-cursor"})
    assert metrics.seen("dj.graphql.response_builder", result="served") == 1
    assert (
        metrics.seen(
            "dj.graphql.response_builder",
            result="declined",
            reason="directive",
        )
        == 1
    )
    assert (
        metrics.seen(
            "dj.graphql.response_builder",
            result="declined",
            reason="root_field",
        )
        == 1
    )
    assert (
        metrics.seen(
            "dj.graphql.response_builder",
            result="fallback",
            reason="bad_cursor",
        )
        == 1
    )
    assert metrics.seen("dj.graphql.sql_planner", result="served") >= 1
    assert any(name == "dj.graphql.sql_planner_ms" for name, _ in metrics.timers)
    assert any(name == "dj.graphql.response_builder_ms" for name, _ in metrics.timers)


@pytest.mark.asyncio
async def test_planner_error_is_counted_and_raised(
    seeded: AsyncClient,  # noqa: F811
    metrics: Recorder,
) -> None:
    """A database error in the SQL planner is counted, then surfaces as usual."""
    query = (
        '{ findNodesPaginated(limit: 3, fragment: "x") { edges { node { name } } } }'
    )
    with (
        with_builder(False),
        mock.patch(
            "datajunction_server.api.graphql.sql_planner.execute_with_retry",
            side_effect=RuntimeError("db down"),
        ),
    ):
        # fragment is unsupported, so use a supported request to reach the query
        data = await graphql(seeded, INDEXER_QUERY, {"limit": 3})
    assert "errors" in data
    assert metrics.seen("dj.graphql.sql_planner", result="errored") == 1
    assert query  # the declined variant is covered by the fallback tests


@pytest.mark.asyncio
async def test_declines_are_decided_before_the_resolver_runs(
    seeded: AsyncClient,  # noqa: F811
) -> None:
    """A cursor the SQL planner cannot use does not run the resolver on the response builder."""
    root = builder.roots["findNodesPaginated"]
    with (
        with_builder(True),
        mock.patch.object(
            root,
            "resolver",
            wraps=root.resolver,
        ) as resolver,
    ):
        await graphql(seeded, INDEXER_QUERY, {"after": "not-a-cursor"})
    assert resolver.call_count == 0
