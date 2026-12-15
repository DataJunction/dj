"""
Kill switches for the GraphQL query planner and fast response path, and the
metrics they emit.
"""

from typing import Any

from datajunction_server.instrumentation.provider import get_metrics_provider


def planner_enabled(context: dict[str, Any]) -> bool:
    """The planner is switched on."""
    return context["settings"].graphql_query_planner


def fast_enabled(context: dict[str, Any]) -> bool:
    """The fast path is switched on; it needs the planner too."""
    return context["settings"].graphql_fast_response and planner_enabled(context)


def count(name: str, **tags: str) -> None:
    get_metrics_provider().counter(name, tags=tags)


def timer(name: str, value_ms: float, **tags: str) -> None:
    get_metrics_provider().timer(name, value_ms, tags)
