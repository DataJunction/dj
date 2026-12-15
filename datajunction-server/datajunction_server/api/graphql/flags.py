"""
Kill switch for the GraphQL SQL planner, and the metrics it emits.
"""

from typing import Any

from datajunction_server.instrumentation.provider import get_metrics_provider


def sql_planner_enabled(context: dict[str, Any]) -> bool:
    """The SQL planner is switched on."""
    return context["settings"].graphql_sql_planner


def count(name: str, **tags: str) -> None:
    get_metrics_provider().counter(name, tags=tags)


def timer(name: str, value_ms: float, **tags: str) -> None:
    get_metrics_provider().timer(name, value_ms, tags)
