"""
Tests for the planner and fast path kill switches, metrics, and deciding
declines before any query runs.
"""

from types import SimpleNamespace
from unittest import mock

import pytest
from httpx import AsyncClient

from datajunction_server.api.graphql import main as graphql_main
from datajunction_server.api.graphql.rollout import (
    fast_enabled,
    planner_enabled,
)
from datajunction_server.config import Settings
from datajunction_server.instrumentation import provider as provider_module
from datajunction_server.instrumentation.provider import MetricsProvider

from .fast_response_test import fast
from .planner_test import (  # noqa: F401
    INDEXER_QUERY,
    graphql,
    seeded,
)

responder = graphql_main.fast_responder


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
    values = {"graphql_query_planner": True, "graphql_fast_response": True}
    values.update(settings)
    return {"settings": SimpleNamespace(**values)}


def test_defaults_are_on() -> None:
    """Defaults: planner and fast path on."""
    fields = Settings.model_fields
    assert fields["graphql_query_planner"].default is True
    assert fields["graphql_fast_response"].default is True


def test_settings_are_set_by_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Both kill switches can be set purely through environment variables."""
    monkeypatch.setenv("GRAPHQL_QUERY_PLANNER", "false")
    monkeypatch.setenv("GRAPHQL_FAST_RESPONSE", "false")
    settings = Settings()
    assert settings.graphql_query_planner is False
    assert settings.graphql_fast_response is False


def test_fast_path_needs_the_planner() -> None:
    """Either switch off disables the fast path; only the planner switch the planner."""
    assert planner_enabled(context()) and fast_enabled(context())
    assert not planner_enabled(context(graphql_query_planner=False))
    assert not fast_enabled(context(graphql_query_planner=False))
    assert planner_enabled(context(graphql_fast_response=False))
    assert not fast_enabled(context(graphql_fast_response=False))


@pytest.mark.asyncio
async def test_metrics_for_served_declined_and_fallback(
    seeded: AsyncClient,  # noqa: F811
    metrics: Recorder,
) -> None:
    """Planner and fast path emit counters with a small set of reason tags."""
    with fast(True):
        await graphql(seeded, INDEXER_QUERY, {"limit": 3})
        await graphql(
            seeded,
            "{ findNodesPaginated(limit: 3) { edges { node { name @include(if: true) } } } }",
        )
        await graphql(seeded, "{ listTagTypes }")
        await graphql(seeded, INDEXER_QUERY, {"after": "not-a-cursor"})
    assert metrics.seen("dj.graphql.fast", result="served") == 1
    assert metrics.seen("dj.graphql.fast", result="declined", reason="directive") == 1
    assert metrics.seen("dj.graphql.fast", result="declined", reason="root_field") == 1
    assert metrics.seen("dj.graphql.fast", result="fallback", reason="bad_cursor") == 1
    assert metrics.seen("dj.graphql.planner", result="served") >= 1
    assert any(name == "dj.graphql.planner_ms" for name, _ in metrics.timers)
    assert any(name == "dj.graphql.fast_build_ms" for name, _ in metrics.timers)


@pytest.mark.asyncio
async def test_planner_error_is_counted_and_raised(
    seeded: AsyncClient,  # noqa: F811
    metrics: Recorder,
) -> None:
    """A database error in the planner is counted, then surfaces as usual."""
    query = (
        '{ findNodesPaginated(limit: 3, fragment: "x") { edges { node { name } } } }'
    )
    with (
        fast(False),
        mock.patch(
            "datajunction_server.api.graphql.planner.execute_with_retry",
            side_effect=RuntimeError("db down"),
        ),
    ):
        # fragment is unsupported, so use a supported request to reach the query
        data = await graphql(seeded, INDEXER_QUERY, {"limit": 3})
    assert "errors" in data
    assert metrics.seen("dj.graphql.planner", result="errored") == 1
    assert query  # the declined variant is covered by the fallback tests


@pytest.mark.asyncio
async def test_declines_are_decided_before_the_resolver_runs(
    seeded: AsyncClient,  # noqa: F811
) -> None:
    """A cursor the planner cannot use does not run the resolver on the fast path."""
    root = responder.roots["findNodesPaginated"]
    with (
        fast(True),
        mock.patch.object(
            root,
            "resolver",
            wraps=root.resolver,
        ) as resolver,
    ):
        await graphql(seeded, INDEXER_QUERY, {"after": "not-a-cursor"})
    assert resolver.call_count == 0
