"""
Models for queries.
"""

from datetime import datetime
from typing import Any

import msgpack
from pydantic import (
    AliasChoices,
    AnyHttpUrl,
    ConfigDict,
    Field,
    RootModel,
    field_serializer,
    model_serializer,
)
from pydantic.main import BaseModel

from datajunction_server.enum import IntEnum
from datajunction_server.errors import DJWarning
from datajunction_server.typing import QueryState, Row


class BaseQuery(BaseModel):
    """
    Base class for query models.
    """

    catalog_name: str | None
    engine_name: str | None = None
    engine_version: str | None = None

    model_config = ConfigDict(populate_by_name=True)


class QueryCreate(BaseQuery):
    """
    Model for submitted queries.
    """

    engine_name: str
    engine_version: str
    catalog_name: str
    submitted_query: str
    async_: bool = False
    # Druid cluster the cube was materialized to; unset for other engines.
    druid_cluster: str | None = None
    # Execution metadata for direct clients; never send the URI to DJQS.
    engine_uri: str | None = Field(default=None, exclude=True, repr=False)


class ColumnMetadata(BaseModel):
    """
    A simple model for column metadata.
    """

    name: str
    type: str
    column: str | None = None
    node: str | None = None
    semantic_entity: str | None = None
    semantic_type: str | None = None

    def __hash__(self):
        return hash((self.name, self.type))  # pragma: no cover


class V3ColumnMetadata(BaseModel):
    """
    Simplified column metadata for V3 SQL endpoints.

    This is a cleaner version without legacy fields (column, node) that
    V3 doesn't use. Provides clear semantic identification of output columns.
    """

    name: str  # SQL alias in output (e.g., "category", "total_revenue")
    type: str  # SQL type (e.g., "string", "number", "int")
    # Internal field name is semantic_name (matches build_v3)
    # Serializes to 'semantic_entity' for API backwards compatibility
    # Accepts both 'semantic_name' and 'semantic_entity' on deserialization
    semantic_name: str = Field(
        validation_alias=AliasChoices("semantic_name", "semantic_entity"),
        serialization_alias="semantic_entity",
    )
    semantic_type: str  # "dimension" or "metric"
    # Physical column backing this element when it differs from name (external
    # pre-aggs); None means it matches name. Mirrors PreAggMeasure.source_column.
    source_column: str | None = None

    model_config = ConfigDict(populate_by_name=True)

    @model_serializer(mode="wrap")
    def _omit_null_source_column(self, handler):
        # Keep output backward-compatible: only surface source_column when set.
        data = handler(self)
        if isinstance(data, dict) and data.get("source_column") is None:
            data.pop("source_column", None)
        return data

    def __hash__(self):
        return hash((self.name, self.type, self.semantic_name))  # pragma: no cover


class StatementResults(BaseModel):
    """
    Results for a given statement.

    This contains the SQL, column names and types, and rows
    """

    sql: str
    columns: list[ColumnMetadata | V3ColumnMetadata]
    rows: list[Row]

    # this indicates the total number of rows, and is useful for paginated requests
    row_count: int = 0


class QueryResults(RootModel):
    """
    Results for a given query.
    """

    root: list[StatementResults]


class TableRef(BaseModel):
    """
    Table reference
    """

    catalog: str
    schema_: str = Field(alias="schema")
    table: str


class QueryWithResults(BaseModel):
    """
    Model for query with results.
    """

    id: str
    engine_name: str | None = None
    engine_version: str | None = None
    submitted_query: str
    executed_query: str | None = None

    scheduled: datetime | None = None
    started: datetime | None = None
    finished: datetime | None = None

    state: QueryState = QueryState.UNKNOWN
    progress: float = 0.0

    output_table: TableRef | None = None
    results: QueryResults
    next: AnyHttpUrl | None = None
    previous: AnyHttpUrl | None = None
    errors: list[str] = []
    links: list[AnyHttpUrl] | None = None
    warnings: list[DJWarning] = []

    @field_serializer("next", "previous")
    def serialize_single_url(self, url: AnyHttpUrl | None) -> str | None:
        return str(url) if url else None

    @field_serializer("links")
    def serialize_links(self, links: list[AnyHttpUrl] | None) -> list[str] | None:
        return [str(url) for url in links] if links else None


class QueryExtType(IntEnum):
    """
    Custom ext type for msgpack.
    """

    UUID = 1
    TIMESTAMP = 2


def encode_results(obj: Any) -> Any:
    """
    Custom msgpack encoder for ``QueryWithResults``.
    """
    if isinstance(obj, datetime):
        return msgpack.ExtType(QueryExtType.TIMESTAMP, obj.isoformat().encode("utf-8"))

    return obj


def decode_results(code: int, data: bytes) -> Any:
    """
    Custom msgpack decoder for ``QueryWithResults``.
    """
    if code == QueryExtType.TIMESTAMP:
        return datetime.fromisoformat(data.decode())

    return msgpack.ExtType(code, data)
