"""
Kill switches for the GraphQL SQL planner and response builder, and the
metrics they emit.
"""

from typing import Any

from datajunction_server.instrumentation.provider import get_metrics_provider


def sql_planner_enabled(context: dict[str, Any]) -> bool:
    """The SQL planner is switched on."""
    return context["settings"].graphql_sql_planner


def response_builder_enabled(context: dict[str, Any]) -> bool:
    """The response builder is switched on; it needs the SQL planner too."""
    return context["settings"].graphql_response_builder and sql_planner_enabled(context)


def count(name: str, **tags: str) -> None:
    get_metrics_provider().counter(name, tags=tags)


def timer(name: str, value_ms: float, **tags: str) -> None:
    get_metrics_provider().timer(name, value_ms, tags)
