"""
Tests for the rollout controls: defaults, the caller allow-list, shadow mode,
metrics, and deciding declines before any query runs.
"""

import logging
from types import SimpleNamespace
from unittest import mock

import pytest
from httpx import AsyncClient

from datajunction_server.api.graphql import main as graphql_main
from datajunction_server.api.graphql.fast_response import Compiled, first_difference
from datajunction_server.api.graphql.rollout import (
    UNKNOWN_CALLER,
    caller_allowed,
    caller_name,
    fast_enabled,
    planner_enabled,
)
from datajunction_server.config import Settings
from datajunction_server.instrumentation import provider as provider_module
from datajunction_server.instrumentation.provider import MetricsProvider

from .fast_response_test import canonical, fast
from .planner_test import (  # noqa: F401
    INDEXER_QUERY,
    graphql,
    seeded,
    settings_override,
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


def context(clients: str, headers: dict | None = None, **settings):
    values = {
        "graphql_query_planner": True,
        "graphql_fast_response": True,
        "graphql_fast_path_clients": clients,
        "graphql_caller_headers": "x-client-name, x-other-name",
    }
    values.update(settings)
    return {
        "settings": SimpleNamespace(**values),
        "request": SimpleNamespace(headers=headers or {}),
    }


def test_defaults_are_on_for_everyone_with_shadow_off() -> None:
    """Defaults: planner and fast path on, every caller allowed, no shadowing."""
    fields = Settings.model_fields
    assert fields["graphql_query_planner"].default is True
    assert fields["graphql_fast_response"].default is True
    assert fields["graphql_fast_path_clients"].default == "*"
    assert fields["graphql_fast_response_shadow_rate"].default == 0.0


def test_settings_are_set_by_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every rollout flag can be set purely through environment variables."""
    monkeypatch.setenv("GRAPHQL_QUERY_PLANNER", "false")
    monkeypatch.setenv("GRAPHQL_FAST_RESPONSE", "false")
    monkeypatch.setenv("GRAPHQL_FAST_PATH_CLIENTS", "indexer,other")
    monkeypatch.setenv("GRAPHQL_CALLER_HEADERS", "x-who")
    monkeypatch.setenv("GRAPHQL_FAST_RESPONSE_SHADOW_RATE", "0.25")
    settings = Settings()
    assert settings.graphql_query_planner is False
    assert settings.graphql_fast_response is False
    assert settings.graphql_fast_path_clients == "indexer,other"
    assert settings.graphql_caller_headers == "x-who"
    assert settings.graphql_fast_response_shadow_rate == 0.25


@pytest.mark.parametrize(
    "clients,headers,allowed",
    [
        ("*", {}, True),
        ("*", {"x-client-name": "indexer"}, True),
        ("", {"x-client-name": "indexer"}, False),
        ("  ", {}, False),
        ("indexer", {"x-client-name": "indexer"}, True),
        ("other, indexer", {"x-client-name": "indexer"}, True),
        ("indexer", {"x-client-name": "someone-else"}, False),
        ("indexer", {}, False),
        ("indexer", {"x-other-name": "indexer"}, True),  # second header listed
        ("indexer", {"x-client-name": "someone", "x-other-name": "indexer"}, False),
        ("unknown", {}, True),  # the fallback name can be listed
    ],
)
def test_caller_allow_list(clients: str, headers: dict, allowed: bool) -> None:
    """``*`` is everyone, empty is nobody, otherwise the caller must be listed."""
    assert caller_allowed(context(clients, headers)) is allowed


def test_caller_name_is_bounded_and_defaults() -> None:
    """The name comes from the first set header, truncated, else ``unknown``."""
    assert caller_name(context("*")) == UNKNOWN_CALLER
    assert len(caller_name(context("*", {"x-client-name": "x" * 1000}))) == 128


def test_enabled_requires_flags_and_caller() -> None:
    """The fast path needs the planner; both need an allowed caller."""
    assert planner_enabled(context("*")) and fast_enabled(context("*"))
    assert not planner_enabled(context("*", graphql_query_planner=False))
    assert not fast_enabled(context("*", graphql_query_planner=False))
    assert planner_enabled(context("*", graphql_fast_response=False))
    assert not fast_enabled(context("*", graphql_fast_response=False))
    assert not planner_enabled(context("indexer", {"x-client-name": "other"}))
    forced = context("indexer", {"x-client-name": "other"})
    forced["planner_forced"] = True
    assert planner_enabled(forced)


@pytest.mark.asyncio
async def test_allow_list_applies_per_request(seeded: AsyncClient) -> None:  # noqa: F811
    """Only the listed caller is served by the planner and fast path."""
    before = responder.served
    with settings_override(graphql_fast_path_clients="indexer"):
        other = await seeded.post(
            "/graphql",
            json={"query": INDEXER_QUERY, "variables": {"limit": 3}},
            headers={"x-client-name": "other"},
        )
        assert responder.served == before
        listed = await seeded.post(
            "/graphql",
            json={"query": INDEXER_QUERY, "variables": {"limit": 3}},
            headers={"x-client-name": "indexer"},
        )
        assert responder.served == before + 1
    assert canonical(other) == canonical(listed)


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
    assert metrics.seen("dj.graphql.planner", result="served", shadow="False") >= 1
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


@pytest.mark.asyncio
async def test_shadow_match_does_not_change_the_response(
    seeded: AsyncClient,  # noqa: F811
    metrics: Recorder,
) -> None:
    """A sampled request is served by the executor and checked in the background."""
    with fast(False):
        expected = await seeded.post(
            "/graphql",
            json={"query": INDEXER_QUERY, "variables": {"limit": 20}},
        )
    served = responder.served
    with (
        fast(True),
        settings_override(
            graphql_fast_response=False,
            graphql_fast_response_shadow_rate=1.0,
        ),
    ):
        actual = await seeded.post(
            "/graphql",
            json={"query": INDEXER_QUERY, "variables": {"limit": 20}},
        )
        await responder.drain_shadows()
    assert canonical(actual) == canonical(expected)
    assert responder.served == served  # the shadow result is never served
    assert metrics.seen("dj.graphql.fast_shadow", result="match") == 1
    assert metrics.seen("dj.graphql.planner", result="served", shadow="True") == 1


@pytest.mark.asyncio
async def test_shadow_mismatch_logs_path_and_hash_only(
    seeded: AsyncClient,  # noqa: F811
    metrics: Recorder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A difference is counted and logged with the operation hash and first path."""
    compiled = responder.compiled(INDEXER_QUERY, None)
    assert isinstance(compiled, Compiled)
    real_build = compiled.build

    def corrupt(connection):
        data = real_build(connection)
        data["edges"][0]["node"]["name"] = "tampered"
        return data

    with (
        settings_override(
            graphql_query_planner=True,
            graphql_fast_response=False,
            graphql_fast_path_clients="*",
            graphql_fast_response_shadow_rate=1.0,
        ),
        mock.patch.object(compiled, "build", corrupt),
        caplog.at_level(logging.WARNING),
    ):
        response = await seeded.post(
            "/graphql",
            json={"query": INDEXER_QUERY, "variables": {"limit": 5}},
            headers={"x-client-name": "indexer"},
        )
        await responder.drain_shadows()
    assert response.status_code == 200
    assert "tampered" not in response.text
    assert metrics.seen("dj.graphql.fast_shadow", result="mismatch") == 1
    line = next(
        r.message for r in caplog.records if "fast_shadow_mismatch" in r.message
    )
    assert "caller=indexer" in line
    assert "path=$.findNodesPaginated.edges[0].node.name" in line
    assert "tampered" not in line


@pytest.mark.asyncio
async def test_shadow_never_raises_or_delays(
    seeded: AsyncClient,  # noqa: F811
    metrics: Recorder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Failures inside the shadow are counted and swallowed; it is bounded."""
    settings = dict(
        graphql_query_planner=True,
        graphql_fast_response=False,
        graphql_fast_path_clients="*",
        graphql_fast_response_shadow_rate=1.0,
    )
    with (
        settings_override(**settings),
        mock.patch.object(
            responder,
            "shadow_context",
            side_effect=RuntimeError("boom"),
        ),
        caplog.at_level(logging.WARNING),
    ):
        response = await seeded.post(
            "/graphql",
            json={"query": INDEXER_QUERY, "variables": {"limit": 3}},
        )
        await responder.drain_shadows()
    assert response.status_code == 200 and "errors" not in response.json()
    assert metrics.seen("dj.graphql.fast_shadow", result="error") == 1
    assert "shadow failed" in caplog.text

    # A query the fast path declines is skipped, not an error.
    with settings_override(**settings):
        await graphql(seeded, "{ listTagTypes }")
        await responder.drain_shadows()
    assert metrics.seen("dj.graphql.fast_shadow", result="error") == 1

    # At most ``max_shadows`` run at once.
    with settings_override(**settings), mock.patch.object(responder, "max_shadows", 0):
        await graphql(seeded, INDEXER_QUERY, {"limit": 3})
    assert metrics.seen("dj.graphql.fast_shadow", result="skipped", reason="busy") == 1


@pytest.mark.asyncio
async def test_shadow_is_skipped_at_rate_zero_unlisted_callers_and_errors(
    seeded: AsyncClient,  # noqa: F811
    metrics: Recorder,
) -> None:
    """No shadow work for rate 0, callers outside the list, or failed results."""
    with fast(False):
        await graphql(seeded, INDEXER_QUERY, {"limit": 3})
    assert not responder._shadows
    with settings_override(
        graphql_fast_response_shadow_rate=1.0,
        graphql_fast_path_clients="indexer",
    ):
        await graphql(seeded, INDEXER_QUERY, {"limit": 3})
        await graphql(
            seeded, "{ findNodesPaginated(limit: 3) { edges { node { nope } } } }",
        )
        await responder.drain_shadows()
    assert not [c for c in metrics.counters if c[0] == "dj.graphql.fast_shadow"]


def test_first_difference_reports_path_and_key_order() -> None:
    """Differences are found by JSON path, including key order and types."""
    assert first_difference({"a": [1, {"b": 2}]}, {"a": [1, {"b": 2}]}) is None
    assert first_difference({"a": 1}, {"a": 2}) == "$.a"
    assert first_difference({"a": [1, 2]}, {"a": [1, 3]}) == "$.a[1]"
    assert first_difference({"a": [1]}, {"a": [1, 2]}) == "$.a#length"
    assert first_difference({"a": 1, "b": 2}, {"b": 2, "a": 1}) == "$.a#key"
    assert first_difference({"a": 1}, {"a": 1, "b": 2}) == "$.b#key"
    assert first_difference({"a": 1}, {"a": True}) == "$.a"
    assert first_difference({"a": 1}, {"a": 1.0}) == "$.a"
