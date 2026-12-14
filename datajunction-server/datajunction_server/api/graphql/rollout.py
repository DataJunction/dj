"""
Rollout controls for the GraphQL query planner and fast response path: which
callers they apply to, and the metrics they emit.
"""

from functools import lru_cache
from typing import Any

from datajunction_server.instrumentation.provider import get_metrics_provider

UNKNOWN_CALLER = "unknown"
_MAX_CALLER_CHARS = 128


@lru_cache(maxsize=32)
def _names(csv: str) -> tuple[str, ...]:
    return tuple(part.strip() for part in csv.split(",") if part.strip())


def caller_name(context: dict[str, Any]) -> str:
    """The caller's name from the first configured header that is set."""
    headers = context["request"].headers
    for header in _names(context["settings"].graphql_caller_headers):
        value = headers.get(header)
        if value:
            return value[:_MAX_CALLER_CHARS]
    return UNKNOWN_CALLER


def caller_allowed(context: dict[str, Any]) -> bool:
    """``*`` allows everyone, an empty list nobody, otherwise listed callers."""
    allowed = _names(context["settings"].graphql_fast_path_clients)
    return "*" in allowed or caller_name(context) in allowed


def planner_enabled(context: dict[str, Any]) -> bool:
    """The planner is on and the caller is allowed (shadow runs force it)."""
    if context.get("planner_forced"):
        return True
    return context["settings"].graphql_query_planner and caller_allowed(context)


def fast_enabled(context: dict[str, Any]) -> bool:
    """The fast path needs the planner too."""
    return context["settings"].graphql_fast_response and planner_enabled(context)


def count(name: str, **tags: str) -> None:
    get_metrics_provider().counter(name, tags=tags)


def timer(name: str, value_ms: float, **tags: str) -> None:
    get_metrics_provider().timer(name, value_ms, tags)
