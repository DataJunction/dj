"""
Semantic-layer REST API implementing the sl-db-engine-spec over DataJunction
cubes and scoped, graph-backed ``@explore`` views.

Spec: https://github.com/betodealmeida/sl-db-engine-spec/blob/main/server/SPEC.md

``/views/{view}/sql`` returns physical SQL + dialect for external clients;
the spec's data endpoints execute that SQL through the configured query client.
Mounted at ``/semantic``.
"""

import logging
import math
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
from decimal import Decimal
from http import HTTPStatus
from typing import Any, Literal, TypeAlias, cast
from urllib.parse import quote, unquote

from fastapi import Body, Depends, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from fastapi.responses import JSONResponse
from pydantic import (  # pylint: disable=no-name-in-module
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    TypeAdapter,
    ValidationError,
)
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import raiseload, joinedload, selectinload
from starlette.exceptions import HTTPException
from starlette.requests import ClientDisconnect

from datajunction_server.construction.build_v3.types import (
    ColumnMetadata as GeneratedColumnMetadata,
)
from datajunction_server.database.column import Column
from datajunction_server.database.catalog import Catalog
from datajunction_server.database.attributetype import ColumnAttribute
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.database.namespace import NodeNamespace
from datajunction_server.database.user import User
from datajunction_server.construction.build_v3.prepare import prepare_metrics_query
from datajunction_server.construction.build_v3.cube_matcher import (
    ResolvedExecutionContext,
    preferred_live_engine,
    resolve_dialect_and_engine_for_metrics,
)
from datajunction_server.errors import DJException, DJInvalidMetricQueryException
from datajunction_server.enum import StrEnum
from datajunction_server.constants import (
    AUTH_COOKIE,
    LOGGED_IN_FLAG_COOKIE,
)
from datajunction_server.internal.access.authentication.http import SecureAPIRouter
from datajunction_server.internal.access.authorization import (
    AccessChecker,
    get_access_checker,
)
from datajunction_server.internal.namespaces import (
    get_git_info_for_namespace,
    get_parent_namespaces,
    resolve_git_info_from_map,
)
from datajunction_server.internal.deployment.dimension_reachability import (
    DimensionReachability,
)
from datajunction_server.internal.sql import (
    build_row_count_sql,
    generate_dimensions_sql,
    generate_metrics_sql,
)
from datajunction_server.construction.build_v3.builder import apply_orderby_limit
from datajunction_server.construction.build_v3.group_others import (
    GroupOthers,
    bucket_dimension_rows,
)
from datajunction_server.construction.build_v3.ranked_groups import (
    ranked_tuple_join,
)
from datajunction_server.construction.build_v3.types import (
    GeneratedSQL as V3GeneratedSQL,
)
from datajunction_server.construction.build_v3.utils import (
    as_subquery,
    make_column_ref,
)
from datajunction_server.models.sql import SQLExecutionInfo
from datajunction_server.models.dialect import Dialect
from datajunction_server.models.access import ResourceAction, ResourceType
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.node import NodeStatus
from datajunction_server.models.query import QueryCreate, QueryWithResults
from datajunction_server.models.semantic_layer_metadata import (
    MAX_FORMAT_PRECISION,
    SEMANTIC_LAYER_METADATA_KEY,
)
from datajunction_server.service_clients import QueryServiceClient
from datajunction_server.query_clients.catalog import catalog_from_engine_uri
from datajunction_server.models.unit import Unit, unit_to_dict
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.dag import get_metric_parents_map
from datajunction_server.sql.parsing.ast import to_sql
from datajunction_server.sql.parsing.types import ColumnType
from datajunction_server.typing import QueryState
from datajunction_server.utils import (
    get_current_user,
    get_query_service_client,
    get_session,
)

logger = logging.getLogger(__name__)


class SemanticErrorCode(StrEnum):
    """Machine-readable problem codes returned by the semantic API."""

    VALIDATION_ERROR = "VALIDATION_ERROR"
    VIEW_NOT_FOUND = "VIEW_NOT_FOUND"
    UNKNOWN_METRIC = "UNKNOWN_METRIC"
    UNKNOWN_DIMENSION = "UNKNOWN_DIMENSION"
    UNKNOWN_COLUMN = "UNKNOWN_COLUMN"
    INCOMPATIBLE_SELECTION = "INCOMPATIBLE_SELECTION"
    QUERY_EXECUTION_FAILED = "QUERY_EXECUTION_FAILED"
    INVALID_QUERY_RESULT = "INVALID_QUERY_RESULT"
    TOO_MANY_VALUES = "TOO_MANY_VALUES"


# SecureAPIRouter (vs a plain APIRouter) attaches the DJHTTPBearer dependency,
# which validates the JWT/cookie and populates ``request.state.user`` so that
# ``get_current_user`` resolves — matching every other secured router
# (cubes, nodes, …).
class SemanticAPIRoute(APIRoute):
    """Format semantic route request validation as problem details."""

    def get_route_handler(self):
        handler = super().get_route_handler()

        async def with_problem_details(request: Request):
            try:
                return await handler(request)
            except RequestValidationError as exc:
                invalid_params = []
                for error in exc.errors():
                    location = error["loc"]
                    parts = (
                        location[1:] if location and location[0] == "body" else location
                    )
                    pointer = "/" + "/".join(
                        str(part).replace("~", "~0").replace("/", "~1")
                        for part in parts
                    )
                    invalid_params.append({"name": pointer, "reason": error["msg"]})
                return _problem(
                    422,
                    "Request failed schema validation.",
                    invalid_params=invalid_params,
                    code=SemanticErrorCode.VALIDATION_ERROR,
                )
            except ClientDisconnect:
                raise
            except HTTPException as exc:
                response = _problem(exc.status_code, str(exc.detail))
                response.headers.update(exc.headers or {})
                if exc.status_code == HTTPStatus.UNAUTHORIZED:
                    response.delete_cookie(AUTH_COOKIE, httponly=True)
                    response.delete_cookie(LOGGED_IN_FLAG_COOKIE)
                return response
            except DJException as exc:
                logger.exception("Semantic API request failed")
                response = _problem(
                    exc.http_status_code or 500,
                    "Query execution failed."
                    if (exc.http_status_code or 500) >= 500
                    else exc.message,
                )
                if exc.http_status_code == HTTPStatus.UNAUTHORIZED:
                    response.delete_cookie(AUTH_COOKIE, httponly=True)
                    response.delete_cookie(LOGGED_IN_FLAG_COOKIE)
                return response
            except Exception:
                logger.exception("Unhandled semantic API error")
                return _problem(500, "Internal server error.")

        return with_problem_details


router = SecureAPIRouter(
    prefix="/semantic",
    tags=["semantic-layer"],
    route_class=SemanticAPIRoute,
)

# Default row limit applied when the caller doesn't specify one, to bound result size.
DEFAULT_ROW_LIMIT = 10000
# An explicit limit above this is rejected (400).
MAX_ROW_LIMIT = 100000
SEMANTIC_VIEW_FEATURES = ["GROUP_LIMIT", "GROUP_OTHERS"]
EXPLORE_VIEW_NAME = "@explore"

DIMENSION_FALLBACK_ARROW_TYPE_NAME = "utf8"
METRIC_FALLBACK_ARROW_TYPE_NAME = "floating"

DJ_TO_ARROW_TYPE_NAMES = {
    "array": "list",
    "bigint": "int",
    "binary": "binary",
    "boolean": "bool",
    "char": "utf8",
    "date": "date",
    "decimal": "decimal",
    "double": "floating",
    "float": "floating",
    "int": "int",
    "integer": "int",
    "list": "list",
    "long": "int",
    "map": "map",
    "smallint": "int",
    "string": "utf8",
    "struct": "struct",
    "time": "time",
    "timestamp": "timestamp",
    "timestamptz": "timestamp",
    "tinyint": "int",
    "varchar": "utf8",
}

_UNIT_ADAPTER = TypeAdapter(Unit)
JSONObject: TypeAlias = dict[str, JsonValue]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _problem(
    status_code: int,
    detail: str,
    *,
    invalid_params: list[dict[str, str]] | None = None,
    code: SemanticErrorCode | None = None,
) -> JSONResponse:
    """Build an RFC 9457 problem response for this adapter."""
    try:
        title = HTTPStatus(status_code).phrase
    except ValueError:
        title = "Error"
    # Python 3.13 renamed this phrase to "Unprocessable Content". Keep the
    # public problem title stable across supported Python versions.
    if status_code == 422:
        title = "Unprocessable Entity"
    content: dict[str, Any] = {
        "type": "about:blank",
        "title": title,
        "status": status_code,
        "detail": detail,
    }
    if invalid_params is not None:
        content["invalid_params"] = invalid_params
    if code is not None:
        content["code"] = code
    return JSONResponse(
        status_code=status_code,
        media_type="application/problem+json",
        content=content,
    )


def _view_not_found(view_name: str) -> JSONResponse:
    return _problem(
        404,
        f"View `{view_name}` does not exist.",
        code=SemanticErrorCode.VIEW_NOT_FOUND,
    )


def _arrow_type_name(dj_type: ColumnType | str | None) -> str | None:
    """Map a DJ column type to the Arrow JSON type object's ``name`` value."""
    if not dj_type:
        return None

    type_name = str(dj_type).lower().split("(", maxsplit=1)[0].strip()
    type_name = type_name.split("<", maxsplit=1)[0].strip()

    return DJ_TO_ARROW_TYPE_NAMES.get(type_name)


def _cube_column_type_map(cube: NodeRevision) -> dict[str, str | None]:
    """Return Arrow type names for the metric/dimension ids exposed by a cube."""
    return {
        column.cube_element_name: _arrow_type_name(column.type)
        for column in cube.columns
    }


def _semantic_type(
    column: Column,
    arrow_type: str,
    *,
    is_metric: bool,
    unit: Unit | None = None,
) -> str:
    """Derive the portable business type from DJ's structured column fields."""
    if getattr(column, "name", "").rsplit(".", 1)[-1] == "dateint":
        return "date"

    unit_data = unit_to_dict(unit or column.unit)
    if unit_data and "kind" in unit_data:
        unit_kind = unit_data["kind"]
        if unit_kind == "time":
            return "duration"
        if unit_kind in {
            "currency",
            "percentage",
            "proportion",
            "count",
            "data_size",
        }:
            return unit_kind

    attributes = set(column.attribute_names())
    if "primary_key" in attributes:
        return "identifier"
    if arrow_type == "date":
        return "date"
    if arrow_type == "timestamp":
        return "timestamp"
    if arrow_type == "bool":
        return "boolean"
    if arrow_type in {"int", "floating", "decimal"} or is_metric:
        return "number"
    return "category"


def _format_metadata(unit: Unit | None) -> "FormatMetadata | None":
    """Translate units with unambiguous display semantics to portable hints."""
    unit_data = unit_to_dict(unit)
    if not unit_data or "kind" not in unit_data:
        return None
    preset_by_kind = {
        "currency": "currency",
        "time": "duration",
        "data_size": "data_size",
    }
    preset = preset_by_kind.get(unit_data["kind"])
    return FormatMetadata(preset=preset) if preset else None


def _validated_unit(raw_unit: JsonValue) -> Unit | None:
    """Validate custom metadata units without letting bad annotations fail a view."""
    if raw_unit is None:
        return None
    try:
        return _UNIT_ADAPTER.validate_python(raw_unit)
    except ValidationError:
        return None


def _inferred_filter_metadata(arrow_type: str | None) -> "FilterMetadata | None":
    """Infer conservative filter hints supported by DJ query translation."""
    if arrow_type in {"utf8", "bool"}:
        operators = ["=", "!=", "IS NULL", "IS NOT NULL"]
        kind = "text" if arrow_type == "utf8" else "boolean"
    elif arrow_type in {"int", "floating", "decimal", "date", "timestamp"}:
        operators = [
            "=",
            "!=",
            ">",
            ">=",
            "<",
            "<=",
            "IS NULL",
            "IS NOT NULL",
        ]
        kind = {
            "date": "date",
            "timestamp": "datetime",
        }.get(arrow_type, "number")
    else:
        return None
    return FilterMetadata(
        kind=kind,
        operators=operators,
        default_operator="=",
    )


def _decimal_places_pattern(precision: int) -> str:
    """Build the decimal-place portion of a number format pattern."""
    return f".{''.join('0' for _ in range(precision))}" if precision else ""


def _fixed_decimal_pattern(prefix: str, precision: int) -> str:
    """Build a Google Sheets fixed-decimal pattern."""
    return f"{prefix}#,##0{_decimal_places_pattern(precision)}"


def _client_format_extensions(
    extensions: dict[str, JSONObject],
    unit: Unit | None,
    format_metadata: "FormatMetadata | None",
    *,
    format_is_explicit: bool,
) -> dict[str, JSONObject]:
    """Fill missing client formats when portable semantics are unambiguous."""
    if format_metadata is None or format_metadata.preset is None:
        return extensions
    # Native format strings describe presentation only and cannot apply the
    # portable scale multiplier. Keep any explicitly authored extensions.
    if format_metadata.scale is not None and format_metadata.scale != 1:
        return extensions

    preset = format_metadata.preset
    precision = format_metadata.precision
    if precision is None:
        precision = 2

    unit_data = unit_to_dict(unit)
    is_usd = bool(
        unit_data
        and unit_data.get("kind") == "currency"
        and unit_data.get("code") == "USD",
    )

    d3format: str | None = None
    number_format: dict[str, str] | None = None
    if preset == "currency" and is_usd:
        d3format = f"$,.{precision}f"
        number_format = {
            "type": "CURRENCY",
            "pattern": _fixed_decimal_pattern("$", precision),
        }
    elif format_is_explicit and preset == "number":
        d3format = f",.{precision}f"
        number_format = {
            "type": "NUMBER",
            "pattern": _fixed_decimal_pattern("", precision),
        }
    elif format_is_explicit and preset == "percentage":
        d3format = f".{precision}%"
        number_format = {
            "type": "PERCENT",
            "pattern": f"0{_decimal_places_pattern(precision)}%",
        }
    elif format_is_explicit and preset == "smart_number":
        d3format = "SMART_NUMBER"

    if d3format is not None:
        extensions.setdefault("superset", {}).setdefault("d3format", d3format)
    if number_format is not None:
        extensions.setdefault("google_sheets", {}).setdefault(
            "numberFormat",
            number_format,
        )
    return extensions


_METADATA_KEYS = {
    "display_name",
    "semantic_type",
    "unit",
    "attributes",
    "format",
    "filter",
    "extensions",
}


def _raw_column_metadata(cube: NodeRevision, column_id: str) -> JSONObject:
    """Find semantic metadata declared in an element node's custom metadata.

    Metric nodes describe one value, so their metadata may be declared directly.
    Dimension nodes can expose several values and use a ``columns`` mapping.
    The reserved ``semantic_layer`` key keeps this contract separate from other DJ
    custom metadata.
    """
    for element in getattr(cube, "cube_elements", []):
        revision = element.node_revision
        if revision is None:
            continue
        if revision.type == NodeType.METRIC and revision.name != column_id:
            continue
        if revision.type != NodeType.METRIC:
            base_id = f"{revision.name}.{element.name}"
            if column_id != base_id and not column_id.startswith(f"{base_id}["):
                continue

        return _revision_column_metadata(
            revision,
            column_id if revision.type == NodeType.METRIC else element.name,
        )
    return {}


def _revision_column_metadata(revision: NodeRevision, column_name: str) -> JSONObject:
    custom_metadata = revision.custom_metadata or {}
    if not isinstance(custom_metadata, Mapping):
        return {}
    raw = custom_metadata.get(SEMANTIC_LAYER_METADATA_KEY, {})
    if revision.type != NodeType.METRIC and isinstance(raw, Mapping):
        columns = raw.get("columns", {})
        raw = columns.get(column_name, {}) if isinstance(columns, Mapping) else {}
    return cast(JSONObject, dict(raw)) if isinstance(raw, Mapping) else {}


def _column_metadata(
    column: Column,
    *,
    is_metric: bool,
    raw_metadata: Mapping[str, JsonValue] | None = None,
) -> "ColumnMetadata | None":
    """Build strict portable metadata from a DJ cube column."""
    raw_metadata = raw_metadata or {}
    mapped_arrow_type = _arrow_type_name(column.type)
    arrow_type = mapped_arrow_type or (
        METRIC_FALLBACK_ARROW_TYPE_NAME
        if is_metric
        else DIMENSION_FALLBACK_ARROW_TYPE_NAME
    )
    attributes = column.attribute_names()
    extensions = (
        {
            str(namespace): cast(JSONObject, dict(values))
            for namespace, values in raw_metadata.get("extensions", {}).items()
            if isinstance(values, Mapping)
        }
        if isinstance(raw_metadata.get("extensions"), Mapping)
        else {}
    )
    producer_metadata = {
        key: value for key, value in raw_metadata.items() if key not in _METADATA_KEYS
    }
    if producer_metadata:
        extensions["datajunction"] = {
            **producer_metadata,
            **extensions.get("datajunction", {}),
        }

    raw_format = raw_metadata.get("format")
    format_metadata = None
    if isinstance(raw_format, Mapping):
        raw_preset = raw_format.get("preset")
        format_metadata = FormatMetadata(
            preset=(
                raw_preset
                if isinstance(raw_preset, str)
                and raw_preset in FormatMetadata.allowed_presets()
                else None
            ),
            precision=(
                raw_format.get("precision")
                if isinstance(raw_format.get("precision"), int)
                and not isinstance(raw_format.get("precision"), bool)
                and 0 <= raw_format["precision"] <= MAX_FORMAT_PRECISION
                else None
            ),
            scale=(
                raw_format.get("scale")
                if isinstance(raw_format.get("scale"), (int, float))
                and not isinstance(raw_format.get("scale"), bool)
                else None
            ),
        )
        if not format_metadata.model_dump(exclude_none=True):
            format_metadata = None

    raw_unit = raw_metadata.get("unit", unit_to_dict(column.unit))
    unit = _validated_unit(raw_unit)
    resolved_format = format_metadata or _format_metadata(unit)
    extensions = _client_format_extensions(
        extensions,
        unit,
        resolved_format,
        format_is_explicit=isinstance(raw_format, Mapping),
    )
    raw_semantic_type = raw_metadata.get("semantic_type")
    if "filter" in raw_metadata:
        filter_metadata = (
            FilterMetadata.from_mapping(raw_metadata["filter"])
            if isinstance(raw_metadata.get("filter"), Mapping)
            else None
        )
    else:
        filter_metadata = _inferred_filter_metadata(mapped_arrow_type)
    metadata = ColumnMetadata(
        display_name=(
            raw_metadata.get("display_name")
            if isinstance(raw_metadata.get("display_name"), str)
            else column.display_name
        ),
        semantic_type=(
            raw_semantic_type
            if isinstance(raw_semantic_type, str)
            and raw_semantic_type in ColumnMetadata.allowed_semantic_types()
            else _semantic_type(
                column,
                arrow_type,
                is_metric=is_metric,
                unit=unit,
            )
        ),
        unit=unit,
        attributes=(
            list(dict.fromkeys(raw_metadata["attributes"]))
            if isinstance(raw_metadata.get("attributes"), list)
            and all(isinstance(value, str) for value in raw_metadata["attributes"])
            else attributes or None
        ),
        format=resolved_format,
        filter=filter_metadata,
        extensions=extensions or None,
    )
    return metadata if metadata.model_dump(exclude_none=True) else None


def _cube_column_map(cube: NodeRevision) -> dict[str, Column]:
    """Return role-aware cube columns keyed by semantic-layer id."""
    return {column.cube_element_name: column for column in cube.columns}


def _generated_column_arrow_type_name(column: GeneratedColumnMetadata) -> str:
    """Return the semantic-layer Arrow type name for a generated SQL column."""
    arrow_type = _arrow_type_name(column.type)
    if arrow_type:
        return arrow_type

    semantic_type = column.semantic_type.lower()
    if semantic_type == "dimension":
        return DIMENSION_FALLBACK_ARROW_TYPE_NAME
    return METRIC_FALLBACK_ARROW_TYPE_NAME


def _metrics_payload(cube: NodeRevision) -> list["MetricInfo"]:
    """Spec ``metrics`` list. ``definition`` is display-only."""
    type_by_name = _cube_column_type_map(cube)
    columns_by_name = _cube_column_map(cube)
    return [
        MetricInfo(
            id=metric_name,
            name=metric_name.split(".")[-1],
            type=type_by_name.get(metric_name) or METRIC_FALLBACK_ARROW_TYPE_NAME,
            definition=metric_name,
            description=getattr(columns_by_name.get(metric_name), "description", None),
            aggregation="OTHER",
            metadata=(
                _column_metadata(
                    columns_by_name[metric_name],
                    is_metric=True,
                    raw_metadata=_raw_column_metadata(cube, metric_name),
                )
                if metric_name in columns_by_name
                else None
            ),
        )
        for metric_name in cube.cube_node_metrics
    ]


def _dimensions_payload(cube: NodeRevision) -> list["DimensionInfo"]:
    """Spec ``dimensions`` list. Grain detection is deferred."""
    type_by_name = _cube_column_type_map(cube)
    columns_by_name = _cube_column_map(cube)
    return [
        DimensionInfo(
            id=dim_ref,
            name=dim_ref.split(".")[-1],
            type=type_by_name.get(dim_ref) or DIMENSION_FALLBACK_ARROW_TYPE_NAME,
            definition=dim_ref,
            description=getattr(columns_by_name.get(dim_ref), "description", None),
            grain=None,
            metadata=(
                _column_metadata(
                    columns_by_name[dim_ref],
                    is_metric=False,
                    raw_metadata=_raw_column_metadata(cube, dim_ref),
                )
                if dim_ref in columns_by_name
                else None
            ),
        )
        for dim_ref in cube.cube_node_dimensions
    ]


def _view_payload(cube: NodeRevision) -> "ViewDetail":
    """Serialize a cube as a full semantic view (spec ``/views/{view}`` detail).

    Reads ``cube_node_metrics``/``cube_node_dimensions`` (metric names + dimension
    refs) off the cube's current revision — the only cube data the spec payload
    needs. Everything else is a coarse default filled in above.
    """
    return ViewDetail(
        name=cube.name,
        display_name=cube.display_name or None,
        uid=cube.name,
        features=SEMANTIC_VIEW_FEATURES,
        dimensions=_dimensions_payload(cube),
        metrics=_metrics_payload(cube),
    )


def _column_json(column: "MetricInfo | DimensionInfo") -> JSONObject:
    """Keep nullable column fields while omitting empty optional metadata."""
    payload = column.model_dump(mode="json")
    if column.metadata is None:
        payload.pop("metadata", None)
    else:
        payload["metadata"] = column.metadata.model_dump(
            mode="json",
            exclude_none=True,
        )
    return cast(JSONObject, payload)


def _view_detail_json(view: "ViewDetail") -> JSONObject:
    """Serialize view details with the same column shape as compatibility lists."""
    payload = view.model_dump(mode="json")
    payload["metrics"] = [_column_json(column) for column in view.metrics]
    payload["dimensions"] = [_column_json(column) for column in view.dimensions]
    return cast(JSONObject, payload)


# ---------------------------------------------------------------------------
# Filter / order translation (spec QueryPayload -> DJ build_metrics_sql args)
# ---------------------------------------------------------------------------

# Comparison operators accepted for filters. These cover the portable operators
# used by the semantic-layer spec; pattern matching remains unsupported.
_ALLOWED_OPERATORS = frozenset(
    {
        "=",
        "!=",
        ">",
        "<",
        ">=",
        "<=",
        "IN",
        "NOT IN",
        "BETWEEN",
        "IS NULL",
        "IS NOT NULL",
    },
)
_NULLARY_OPERATORS = frozenset({"IS NULL", "IS NOT NULL"})
_COLLECTION_OPERATORS = frozenset({"IN", "NOT IN"})


def _quote_value(value: JsonValue) -> str:
    """Render a scalar Python value as a SQL literal via sqlglot, which handles
    quote-escaping and numeric/bool/NULL rendering for the scalars the client
    sends (strings, numbers, bools, null)."""
    # Imported lazily so the optional ``sqlglot`` extra isn't required at app
    # import time — the rest of the codebase keeps sqlglot off the eager import
    # path (e.g. transpilation.py imports it inside functions).
    import sqlglot

    return sqlglot.exp.convert(value).sql(dialect="spark")


def _filter_to_sql(flt: "FilterPayload") -> str:
    """Spec FilterPayload -> ``<id> <op> <literal>``. Column is validated against
    the cube by the caller; value is quoted. No arbitrary SQL reaches DJ."""
    op = flt.operator.upper()
    if op not in _ALLOWED_OPERATORS:
        raise DJException(
            message=f"Unsupported filter operator: {flt.operator}",
            http_status_code=400,
        )
    if not flt.column:
        raise DJException(
            message=f"Filter with operator {flt.operator} requires a column",
            http_status_code=400,
        )
    if op in _NULLARY_OPERATORS:
        return f"{flt.column} {op}"
    if op in _COLLECTION_OPERATORS:
        if not isinstance(flt.value, (list, tuple, set, frozenset)) or not flt.value:
            raise DJException(
                message=f"Filter operator {flt.operator} requires a non-empty list",
                http_status_code=400,
            )
        values = ", ".join(_quote_value(value) for value in flt.value)
        return f"{flt.column} {op} ({values})"
    if op == "BETWEEN":
        if not isinstance(flt.value, (list, tuple)) or len(flt.value) != 2:
            raise DJException(
                message="Filter operator BETWEEN requires exactly two values",
                http_status_code=400,
            )
        start, end = (_quote_value(value) for value in flt.value)
        return f"{flt.column} BETWEEN {start} AND {end}"
    return f"{flt.column} {op} {_quote_value(flt.value)}"


# ---------------------------------------------------------------------------
# Request schemas
# ---------------------------------------------------------------------------


class RequestModel(BaseModel):
    """Reject unknown spec fields instead of silently dropping them."""

    model_config = ConfigDict(extra="forbid")


class OrderPayload(RequestModel):
    """A single ORDER BY clause."""

    by: str
    direction: str = "ASC"


class FilterPayload(RequestModel):
    """A WHERE/HAVING filter."""

    type: str = "WHERE"
    column: str | None = None
    operator: str = "="
    value: JsonValue = None


class GroupLimitPayload(RequestModel):
    """Top or bottom groups selected independently of the displayed rows.

    GROUP_OTHERS currently uses the fixed label ``Others``. A real ranked value
    with that label can merge with the synthetic bucket in the displayed result.
    """

    dimensions: list[str]
    top: int
    metric: str | None = None
    direction: str = "DESC"
    group_others: bool = False
    # None inherits the outer filters; [] deliberately ranks without them.
    filters: list[FilterPayload] | None = None


class QueryPayload(RequestModel):
    """The query specification."""

    metrics: list[str] = Field(default_factory=list)
    dimensions: list[str] = Field(default_factory=list)
    filters: list[FilterPayload] = Field(default_factory=list)
    order: list[OrderPayload] = Field(default_factory=list)
    limit: int | None = None
    offset: int | None = None
    group_limit: GroupLimitPayload | None = None


class QueryRequest(RequestModel):
    """Body for POST /views/{view_name}/sql (backs the spec's /query)."""

    additional_configuration: dict[str, Any] = Field(default_factory=dict)
    query: QueryPayload


class ViewRequest(RequestModel):
    """Optional view settings; an Explore name already carries its scope."""

    additional_configuration: dict[str, Any] = Field(default_factory=dict)


class ListViewsRequest(BaseModel):
    """Legacy flat-list options; hierarchy paths belong to /views."""

    runtime_configuration: dict[str, Any] = Field(default_factory=dict)

    model_config = ConfigDict(extra="forbid")


class BrowseViewsRequest(ListViewsRequest):
    """Select a discovery location explicitly, including the root with []."""

    path: list[str | None]


class DiscoverLevel(BaseModel):
    id: str
    display_name: str


class ViewHierarchy(BaseModel):
    next: DiscoverLevel | None
    values: list[str | None] | None = None


class ValuesRequest(RequestModel):
    """Body for POST /views/{view_name}/values."""

    additional_configuration: dict[str, Any] = Field(default_factory=dict)
    dimension: str
    filters: list[FilterPayload] = Field(default_factory=list)


class CompatibilityRequest(RequestModel):
    """Selected semantic element ids from the current view."""

    additional_configuration: dict[str, Any] = Field(default_factory=dict)
    selected_metrics: list[str] = Field(default_factory=list)
    selected_dimensions: list[str] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Response schemas
# ---------------------------------------------------------------------------


class FormatMetadata(BaseModel):
    """Portable presentation hints from the semantic-layer specification."""

    preset: (
        Literal[
            "smart_number",
            "number",
            "currency",
            "percentage",
            "duration",
            "data_size",
        ]
        | None
    ) = None
    precision: int | None = Field(default=None, ge=0, le=MAX_FORMAT_PRECISION)
    scale: float | None = None

    model_config = ConfigDict(extra="forbid")

    @staticmethod
    def allowed_presets() -> set[str]:
        """Values accepted by the portable metadata contract."""
        return {
            "smart_number",
            "number",
            "currency",
            "percentage",
            "duration",
            "data_size",
        }


class FilterMetadata(BaseModel):
    """Portable query-builder hints from the semantic-layer specification."""

    kind: (
        Literal[
            "text",
            "number",
            "range",
            "date",
            "datetime",
            "boolean",
            "select",
        ]
        | None
    ) = None
    operators: list[str] | None = None
    default_operator: str | None = None
    multi: bool | None = None

    model_config = ConfigDict(extra="forbid")

    @classmethod
    def from_mapping(cls, raw: Mapping[str, JsonValue]) -> "FilterMetadata | None":
        """Sanitize free-form DJ custom metadata into the strict contract."""
        allowed_operators = {
            "=",
            "!=",
            ">",
            ">=",
            "<",
            "<=",
            "IS NULL",
            "IS NOT NULL",
        }
        operators = raw.get("operators")
        clean_operators = (
            list(dict.fromkeys(operators))
            if isinstance(operators, list)
            and all(
                isinstance(operator, str) and operator in allowed_operators
                for operator in operators
            )
            else None
        )
        default_operator = raw.get("default_operator")
        if (
            not isinstance(default_operator, str)
            or default_operator not in allowed_operators
            or clean_operators is None
            or default_operator not in clean_operators
        ):
            default_operator = None
        metadata = cls(
            kind=(
                raw.get("kind")
                if raw.get("kind")
                in {"text", "number", "range", "date", "datetime", "boolean", "select"}
                else None
            ),
            operators=clean_operators,
            default_operator=default_operator,
            multi=False if raw.get("multi") is False else None,
        )
        return metadata if metadata.model_dump(exclude_none=True) else None


class ColumnMetadata(BaseModel):
    """Portable metadata shared by semantic dimensions and metrics."""

    display_name: str | None = None
    semantic_type: (
        Literal[
            "currency",
            "percentage",
            "proportion",
            "count",
            "duration",
            "data_size",
            "date",
            "timestamp",
            "identifier",
            "category",
            "url",
            "boolean",
            "number",
            "string",
        ]
        | None
    ) = None
    unit: Unit | None = None
    attributes: list[str] | None = None
    format: FormatMetadata | None = None
    filter: FilterMetadata | None = None
    extensions: dict[str, JSONObject] | None = None

    model_config = ConfigDict(extra="forbid")

    @staticmethod
    def allowed_semantic_types() -> set[str]:
        """Values accepted by the portable metadata contract."""
        return {
            "currency",
            "percentage",
            "proportion",
            "count",
            "duration",
            "data_size",
            "date",
            "timestamp",
            "identifier",
            "category",
            "url",
            "boolean",
            "number",
            "string",
        }


class MetricInfo(BaseModel):
    """A metric exposed by a semantic view."""

    id: str
    name: str
    type: str
    definition: str
    description: str | None
    aggregation: str
    metadata: ColumnMetadata | None = None


class DimensionInfo(BaseModel):
    """A dimension exposed by a semantic view."""

    id: str
    name: str
    type: str
    definition: str
    description: str | None
    grain: str | None
    metadata: ColumnMetadata | None = None


class ViewSummary(BaseModel):
    """Summary entry returned by ``/views/`` and ``/views/list``."""

    name: str
    display_name: str | None = None
    uid: str
    features: list[str]
    namespace: str | None = None
    branch: str | None = None


class BrowseViewsResponse(BaseModel):
    hierarchy: ViewHierarchy
    views: list[ViewSummary]


class ViewDetail(ViewSummary):
    """Full semantic view returned by ``/views/{view}``."""

    dimensions: list[DimensionInfo]
    metrics: list[MetricInfo]


class ColumnInfo(BaseModel):
    """A single output column of the generated SQL."""

    name: str
    type: str


class GeneratedSQLResponse(SQLExecutionInfo):
    """Physical SQL + metadata returned by ``/views/{view}/sql``."""

    sql: str
    dialect: str
    columns: list[ColumnInfo]
    cube_name: str | None


@dataclass
class PreparedSemanticQuery:
    """SQL and the exact execution target selected for this request."""

    generated: GeneratedSQLResponse
    execution: ResolvedExecutionContext


class RequestInfo(BaseModel):
    """A backend request made to produce a semantic result."""

    type: str
    definition: str


class TableResult(BaseModel):
    """Tabular output using the spec's Arrow JSON type names."""

    schema_: list[ColumnInfo] = Field(alias="schema")
    rows: list[dict[str, Any]]


class SemanticResult(BaseModel):
    """Executed SQL and its tabular result."""

    requests: list[RequestInfo]
    results: TableResult


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


async def _active_git_namespaces(
    session: AsyncSession,
    root: str | None = None,
) -> dict[str, NodeNamespace]:
    """Load location metadata, following Git links outside a root's name prefix."""
    active = NodeNamespace.deactivated_at.is_(None)
    if root is None:
        rows = await session.execute(select(NodeNamespace).where(active))
        return {namespace.namespace: namespace for namespace in rows.scalars()}

    namespaces: dict[str, NodeNamespace] = {}
    pending_prefixes = {root}
    pending_parents = {root}
    checked_prefixes: set[str] = set()
    checked_parents: set[str] = set()
    while pending_prefixes or pending_parents:
        predicates = [
            condition
            for prefix in pending_prefixes
            for condition in (
                NodeNamespace.namespace == prefix,
                NodeNamespace.namespace.startswith(f"{prefix}.", autoescape=True),
            )
        ]
        if pending_parents:
            predicates.append(NodeNamespace.parent_namespace.in_(pending_parents))
        rows = await session.execute(
            select(NodeNamespace).where(active, or_(*predicates)),
        )
        checked_prefixes.update(pending_prefixes)
        checked_parents.update(pending_parents)
        new_rows = [row for row in rows.scalars() if row.namespace not in namespaces]
        namespaces.update({row.namespace: row for row in new_rows})
        pending_parents = {
            row.namespace
            for row in new_rows
            if (row.git_branch or row.github_repo_path)
            and row.namespace not in checked_parents
        }
        pending_prefixes = {
            row.namespace
            for row in new_rows
            if row.namespace != root
            and not row.namespace.startswith(f"{root}.")
            and row.namespace not in checked_prefixes
        }

    # Git resolution also reads string ancestors and the direct FK parent of a
    # branch namespace. Load these as metadata after traversal so they cannot
    # expand the selected subtree or pull in unrelated cubes.
    ancestor_names = {
        ancestor for name in namespaces for ancestor in get_parent_namespaces(name)
    } - namespaces.keys()
    if ancestor_names:
        rows = await session.execute(
            select(NodeNamespace).where(
                active,
                NodeNamespace.namespace.in_(ancestor_names),
            ),
        )
        namespaces.update({row.namespace: row for row in rows.scalars()})

    parent_names = {
        row.parent_namespace
        for row in namespaces.values()
        if row.git_branch and row.parent_namespace
    } - namespaces.keys()
    if parent_names:
        rows = await session.execute(
            select(NodeNamespace).where(
                active,
                NodeNamespace.namespace.in_(parent_names),
            ),
        )
        namespaces.update({row.namespace: row for row in rows.scalars()})
    return namespaces


def _git_location(
    node_namespace: str,
    namespaces: dict[str, NodeNamespace],
) -> tuple[str, str, str | None] | None:
    """Resolve a cube's Git root, effective branch, and branch namespace."""
    info = resolve_git_info_from_map(node_namespace, namespaces)
    if not info:
        return None
    root = info["git_root_namespace"]
    branch = info["branch"] or info["default_branch"]
    if not root or not branch:
        return None
    return root, branch, info["branch_namespace"]


def _discovery_filter(configuration: dict[str, Any]) -> tuple[str | None, str | None]:
    """Validate the selectors while leaving unrelated runtime options alone."""
    namespace = configuration.get("namespace")
    branch = configuration.get("branch")
    for key, value in (("namespace", namespace), ("branch", branch)):
        if value is not None and (not isinstance(value, str) or not value):
            raise DJException(
                message=f"runtime_configuration.{key} must be a non-empty string",
                http_status_code=400,
            )
    if branch is not None and namespace is None:
        raise DJException(
            message="runtime_configuration.branch requires namespace",
            http_status_code=400,
        )
    return namespace, branch


def _path_filter(path: list[str | None]) -> tuple[str | None, str | None]:
    if (
        len(path) > 2
        or (path and (not isinstance(path[0], str) or not path[0]))
        or (
            len(path) == 2
            and path[1] is not None
            and (not isinstance(path[1], str) or not path[1])
        )
    ):
        raise DJException(message="Invalid view discovery path", http_status_code=400)
    return (path[0] if path else None, path[1] if len(path) == 2 else None)


async def _cube_summaries(
    session: AsyncSession,
    scopes: set[str] | None,
    exact_namespace: str | None = None,
    exact_namespaces: set[str] | None = None,
) -> list[tuple[str, str | None, str]]:
    """Select only the columns needed for discovery, scoped in SQL when possible."""
    if (scopes is not None and not scopes) or (
        exact_namespaces is not None and not exact_namespaces
    ):
        return []
    statement = (
        select(Node.name, NodeRevision.display_name, Node.namespace)
        .join(
            NodeRevision,
            and_(
                NodeRevision.node_id == Node.id,
                NodeRevision.version == Node.current_version,
            ),
        )
        .where(Node.deactivated_at.is_(None), Node.type == NodeType.CUBE)
    )
    if exact_namespace is not None:
        statement = statement.where(Node.namespace == exact_namespace)
    elif exact_namespaces is not None:
        statement = statement.where(Node.namespace.in_(exact_namespaces))
    elif scopes is not None:
        statement = statement.where(
            or_(
                *(
                    condition
                    for scope in scopes
                    for condition in (
                        Node.namespace == scope,
                        Node.namespace.startswith(f"{scope}.", autoescape=True),
                    )
                ),
            ),
        )
    return list((await session.execute(statement)).all())


def _view_scopes(
    root: str | None,
    branch: str | None,
    namespaces: dict[str, NodeNamespace],
) -> set[str] | None:
    """Limit the cube query to the root and matching branch namespace trees."""
    if root is None:
        return None
    scopes = set()
    root_location = _git_location(root, namespaces)
    if branch is None or (root_location and root_location[:2] == (root, branch)):
        scopes.add(root)
    for candidate in namespaces.values():
        if candidate.namespace == root:
            continue
        location = _git_location(candidate.namespace, namespaces)
        if location is None or location[0] != root:
            continue
        if branch is not None and location[1] != branch:
            continue
        if (
            branch is not None and candidate.git_branch
        ) or not candidate.namespace.startswith(f"{root}."):
            scopes.add(candidate.namespace)
    return scopes


async def _discoverable_namespaces(
    session: AsyncSession,
    access_checker: AccessChecker,
) -> list[str]:
    """List readable Git roots and plain namespaces, including empty ones."""
    namespaces = await _active_git_namespaces(session)
    git_info = {
        name: resolve_git_info_from_map(name, namespaces) for name in namespaces
    }
    roots_with_branches = {
        info["git_root_namespace"]
        for name, row in namespaces.items()
        if row.git_branch
        if (info := git_info[name]) is not None
        if info["branch"] or info["default_branch"]
    }
    values = sorted(
        name
        for name, info in git_info.items()
        if info is None
        or (
            info["git_root_namespace"] == name
            and (
                info["branch"] or info["default_branch"] or name in roots_with_branches
            )
        )
    )
    access_checker.add_namespaces(values, ResourceAction.READ)
    approved = await access_checker.approved_resource_keys()
    return [name for name in values if (ResourceType.NAMESPACE, name) in approved]


def _branch_namespaces(
    root: str,
    namespaces: dict[str, NodeNamespace],
) -> list[tuple[str, str]]:
    """Return branch namespace names and branch values for one Git root."""
    branches = []
    for candidate in namespaces.values():
        if candidate.namespace == root or not candidate.git_branch:
            continue
        location = _git_location(candidate.namespace, namespaces)
        if location is not None and location[0] == root:
            branches.append((candidate.namespace, location[1]))
    return branches


async def _list_semantic_branches(
    namespace: str,
    session: AsyncSession,
    access_checker: AccessChecker,
) -> list[str] | JSONResponse:
    """List actual Git branch names for one repository root."""
    namespaces = await _active_git_namespaces(session, namespace)
    root = namespaces.get(namespace)
    root_info = resolve_git_info_from_map(namespace, namespaces)
    if not root or not root_info or root_info["git_root_namespace"] != namespace:
        return _problem(404, f"Git namespace `{namespace}` does not exist.")

    root_location = _git_location(namespace, namespaces)
    branch_namespaces = _branch_namespaces(namespace, namespaces)

    access_checker.add_namespace(namespace, ResourceAction.READ)
    access_checker.add_namespaces(
        [name for name, _ in branch_namespaces],
        ResourceAction.READ,
    )
    approved = await access_checker.approved_resource_keys()
    if (ResourceType.NAMESPACE, namespace) not in approved:
        return _problem(404, f"Git namespace `{namespace}` does not exist.")

    branches = {root_location[1]} if root_location else set()
    branches.update(
        branch
        for name, branch in branch_namespaces
        if (ResourceType.NAMESPACE, name) in approved
    )
    if not branches:
        return _problem(404, f"Git namespace `{namespace}` does not exist.")
    return sorted(branches)


def _is_explore_view(view_name: str) -> bool:
    return view_name == EXPLORE_VIEW_NAME or view_name.startswith(
        f"{EXPLORE_VIEW_NAME}:",
    )


def _explore_name(namespace: str | None, branch: str | None) -> str:
    """Carry scope in a name that clients can safely interpolate into a URL path."""
    if namespace is None and branch is None:
        return EXPLORE_VIEW_NAME
    parts = [EXPLORE_VIEW_NAME]
    for value in (namespace, branch):
        if value is not None:
            # Use ~HH instead of %HH so URL decoding cannot turn an escaped
            # slash into a route separator before FastAPI matches the path.
            parts.append(quote(value, safe="").replace("~", "%7E").replace("%", "~"))
    return ":".join(parts)


def _explore_configuration(
    view_name: str,
    configuration: dict[str, Any],
) -> dict[str, Any]:
    """Decode a canonical identity; body options cannot change its scope."""
    namespace = branch = None
    if view_name != EXPLORE_VIEW_NAME:
        try:
            parts = view_name.split(":")
            if len(parts) not in (2, 3) or parts[0] != EXPLORE_VIEW_NAME:
                raise ValueError("Invalid scope")
            scope = [
                unquote(part.replace("~", "%"), errors="strict") for part in parts[1:]
            ]
            namespace, branch = _discovery_filter(
                dict(zip(("namespace", "branch"), scope)),
            )
            if _explore_name(namespace, branch) != view_name:
                raise ValueError("Non-canonical scope")
        except (ValueError, UnicodeError, DJException) as exc:
            raise DJException(
                message="Invalid Explore view name",
                http_status_code=404,
            ) from exc
    selectors = {"namespace": namespace, "branch": branch}
    if any(
        key in configuration and configuration[key] != value
        for key, value in selectors.items()
    ):
        raise DJException(
            message="Additional configuration conflicts with the Explore view scope",
            http_status_code=400,
        )
    return {**configuration, **selectors}


def _explore_summary(
    namespace: str | None = None,
    branch: str | None = None,
) -> ViewSummary:
    """Return a self-contained identity and label for this discovery scope."""
    name = _explore_name(namespace, branch)
    location = " / ".join(value for value in (namespace, branch) if value is not None)
    return ViewSummary(
        name=name,
        display_name=f"Explore ( {location} )" if location else "Explore",
        uid=name,
        features=SEMANTIC_VIEW_FEATURES,
        namespace=namespace,
        branch=branch,
    )


ExecutionTarget: TypeAlias = tuple[str, str, str | None]


def _explore_execution_target(catalog: Catalog | None) -> ExecutionTarget | None:
    """Identify an execution target without exposing connection details."""
    if catalog is None:
        return None
    engine = preferred_live_engine(catalog.engines)
    if engine is None:
        return None
    # PostgreSQL cannot reference another database, even through the same engine.
    return (
        engine.name,
        engine.version,
        catalog.name if engine.dialect == Dialect.POSTGRES else None,
    )


@dataclass
class ExploreView:
    detail: ViewDetail
    metric_dimensions: dict[str, set[str]]
    metric_targets: dict[str, ExecutionTarget | None]
    metric_parents: dict[str, set[int]]

    def execution_error(self, metrics: set[str]) -> str | None:
        targets = {self.metric_targets[metric] for metric in metrics}
        if None in targets or len(targets) > 1:
            return "Selected metrics do not share a compatible execution target."
        return None

    def selection_error(
        self,
        metrics: set[str],
        dimensions: set[str],
        join_dimensions: set[str],
    ) -> str | None:
        """Validate operands, using only output dimensions as cross-fact join keys."""
        if error := self.execution_error(metrics):
            return error
        if not metrics:
            return None
        common_dims = set.intersection(
            *(self.metric_dimensions[metric] for metric in metrics),
        )
        if not dimensions.issubset(common_dims):
            return "Selected metrics and dimensions are not compatible."
        parents = set.union(*(self.metric_parents[metric] for metric in metrics))
        if len(parents) > 1 and not common_dims.intersection(join_dimensions):
            return "Metrics from different facts require a selected shared dimension."
        return None

    def compatible(
        self,
        metrics: list[str],
        dimensions: list[str],
    ) -> tuple[set[str], set[str]]:
        """Intersect selected metrics; expand dimension selections via common facts."""
        selected_dims = set(dimensions)
        selected_metrics = set(metrics)
        if self.execution_error(selected_metrics):
            return set(), set()
        all_dims = {dim.id for dim in self.detail.dimensions}
        common_dims = (
            set.intersection(
                *(self.metric_dimensions[metric] for metric in metrics),
            )
            if metrics
            else all_dims
        )
        if not selected_dims.issubset(common_dims):
            return set(), set()
        compatible_metrics = {
            metric
            for metric, dims in self.metric_dimensions.items()
            if selected_dims.issubset(dims)
            and (
                not metrics
                and not dimensions
                or self.selection_error(
                    selected_metrics | {metric},
                    selected_dims,
                    selected_dims,
                )
                is None
            )
        }
        if dimensions and not metrics:
            # Without a metric, a user can still select attributes from one
            # dimension domain. Metrics can connect additional domains.
            selected_nodes = {
                dim.split("[", 1)[0].rsplit(".", 1)[0] for dim in dimensions
            }
            common_dims = {
                dim
                for metric in compatible_metrics
                for dim in self.metric_dimensions[metric]
            } | {
                dim
                for dim in all_dims
                if len(selected_nodes) == 1
                and dim.split("[", 1)[0].rsplit(".", 1)[0] in selected_nodes
            }
        return compatible_metrics, common_dims


async def _load_explore_view(
    view_name: str,
    configuration: dict[str, Any],
    session: AsyncSession,
    access_checker: AccessChecker,
) -> ExploreView | JSONResponse:
    """Load valid, readable elements within a discovery scope, without a cube."""
    namespace, branch = _discovery_filter(
        _explore_configuration(view_name, configuration),
    )
    namespaces = await _active_git_namespaces(session, namespace)
    if namespace is not None:
        row = namespaces.get(namespace)
        info = resolve_git_info_from_map(namespace, namespaces) if row else None
        if row is None or (info and info["git_root_namespace"] != namespace):
            return _problem(404, "Invalid view discovery path")
        access_checker.add_namespace(namespace, ResourceAction.READ)
        approved = await access_checker.approved_resource_keys()
        if (ResourceType.NAMESPACE, namespace) not in approved:
            return _problem(404, "Invalid view discovery path")
        if info is not None:
            branches = await _list_semantic_branches(namespace, session, access_checker)
            if isinstance(branches, JSONResponse) or (
                branch is not None and branch not in branches
            ):
                return _problem(404, "Invalid view discovery path")
        elif branch is not None:
            return _problem(404, "Invalid view discovery path")
    else:
        info = None

    statement = (
        select(Node)
        .join(Node.current)
        .join(NodeNamespace, NodeNamespace.namespace == Node.namespace)
        .where(
            Node.deactivated_at.is_(None),
            NodeNamespace.deactivated_at.is_(None),
            Node.type.in_(
                [
                    NodeType.METRIC,
                    NodeType.DIMENSION,
                    NodeType.SOURCE,
                    NodeType.TRANSFORM,
                ],
            ),
            NodeRevision.status == NodeStatus.VALID,
        )
        .options(
            # Discovery shares the session identity map with SQL generation.
            # Leave unused metadata unloaded so the builder can fetch it;
            # noload would cache empty relationships such as required_dimensions.
            raiseload("*"),
            joinedload(Node.current).options(
                raiseload("*"),
                joinedload(NodeRevision.catalog).selectinload(Catalog.engines),
                selectinload(NodeRevision.columns).options(
                    raiseload("*"),
                    selectinload(Column.attributes).joinedload(
                        ColumnAttribute.attribute_type,
                    ),
                ),
            ),
        )
        .order_by(Node.name)
    )
    if namespace is None:
        # A global Explore keeps plain namespaces, but includes only literal
        # main from each Git repository, regardless of its configured default.
        matching_namespaces = {
            name
            for name in namespaces
            if (git_info := resolve_git_info_from_map(name, namespaces)) is None
            or (git_info["branch"] or git_info["default_branch"]) == "main"
        }
    else:
        matching_namespaces = (
            {
                name
                for name in namespaces
                if (location := _git_location(name, namespaces)) is not None
                and location[0] == namespace
                and location[1] == (branch or "main")
            }
            if info
            else {namespace}
        )
    statement = statement.where(Node.namespace.in_(matching_namespaces))
    nodes = list((await session.execute(statement)).unique().scalars())
    needed_by_node = {}
    for node in nodes:
        location = _git_location(node.namespace, namespaces)
        needed = {location[0]} if location else {node.namespace}
        if location and location[2]:
            needed.add(location[2])
        needed_by_node[node.name] = needed
        access_checker.add_namespaces(sorted(needed), ResourceAction.READ)
        access_checker.add_request_by_node_name(node.name, ResourceAction.READ)
    approved = await access_checker.approved_resource_keys()
    nodes = [
        node
        for node in nodes
        if (ResourceType.NODE, node.name) in approved
        and all(
            (ResourceType.NAMESPACE, name) in approved
            for name in needed_by_node[node.name]
        )
    ]

    metrics = []
    dimensions: dict[str, DimensionInfo] = {}
    columns: dict[str, tuple[NodeRevision, Column]] = {}
    for node in nodes:
        revision = node.current
        for column in revision.columns:
            if node.type == NodeType.METRIC:
                metrics.append(
                    MetricInfo(
                        id=node.name,
                        name=node.name,
                        type=_arrow_type_name(column.type)
                        or METRIC_FALLBACK_ARROW_TYPE_NAME,
                        definition=node.name,
                        description=revision.description or column.description,
                        aggregation="OTHER",
                        metadata=_column_metadata(
                            column,
                            is_metric=True,
                            raw_metadata=_revision_column_metadata(
                                revision,
                                column.name,
                            ),
                        ),
                    ),
                )
                break
            columns[f"{node.name}.{column.name}"] = (revision, column)
            if node.type == NodeType.DIMENSION or set(column.attribute_names()) & {
                "dimension",
                "primary_key",
            }:
                dimensions[f"{node.name}.{column.name}"] = _explore_dimension(
                    f"{node.name}.{column.name}",
                    revision,
                    column,
                )

    # Resolve all ultimate facts together using the same role-aware graph as
    # cube validation. No graph traversal or SQL compilation per metric.
    metric_nodes = [node for node in nodes if node.type == NodeType.METRIC]
    parents = await get_metric_parents_map(session, metric_nodes)
    parent_ids = {
        parent.id for parent_nodes in parents.values() for parent in parent_nodes
    }
    parent_revisions = (
        list(
            (
                await session.execute(
                    select(Node.id, NodeRevision.id, Node.name)
                    .join(Node.current)
                    .where(
                        Node.id.in_(parent_ids),
                        Node.deactivated_at.is_(None),
                        NodeRevision.status == NodeStatus.VALID,
                    ),
                )
            ).all(),
        )
        if parent_ids
        else []
    )
    dimension_columns: dict[str, list[tuple[NodeRevision, Column]]] = {}
    for revision, column in columns.values():
        dimension_columns.setdefault(revision.name, []).append((revision, column))
    reachability = await DimensionReachability.build(
        session,
        {revision_id for _, revision_id, _ in parent_revisions},
        set(dimension_columns),
        local_names={revision_id: name for _, revision_id, name in parent_revisions},
    )
    parent_dimensions: dict[int, set[str]] = {}
    for parent_id, revision_id, parent_name in parent_revisions:
        refs = set()
        for dimension_name, role in reachability.reachable_roles_from(revision_id):
            for revision, column in dimension_columns.get(dimension_name, []):
                if not reachability.is_column_reachable_under_role(
                    revision_id,
                    dimension_name,
                    column.name,
                    role,
                ):
                    continue
                base = f"{dimension_name}.{column.name}"
                # Local fact attributes need an explicit dimension/PK tag.
                if dimension_name == parent_name and base not in dimensions:
                    continue
                ref = base + (f"[{role}]" if role else "")
                dimensions[ref] = _explore_dimension(ref, revision, column)
                refs.add(ref)
        parent_dimensions[parent_id] = refs
    metric_dimensions = {
        node.name: set.intersection(
            *(parent_dimensions.get(parent.id, set()) for parent in parents[node.name]),
        )
        if parents.get(node.name)
        else set()
        for node in metric_nodes
    }
    return ExploreView(
        detail=ViewDetail(
            **_explore_summary(namespace, branch).model_dump(),
            metrics=metrics,
            dimensions=[dimensions[key] for key in sorted(dimensions)],
        ),
        metric_dimensions=metric_dimensions,
        metric_targets={
            node.name: _explore_execution_target(node.current.catalog)
            for node in metric_nodes
        },
        metric_parents={
            node.name: {parent.id for parent in parents.get(node.name, [])}
            for node in metric_nodes
        },
    )


def _explore_dimension(
    ref: str,
    revision: NodeRevision,
    column: Column,
) -> DimensionInfo:
    return DimensionInfo(
        id=ref,
        name=ref,
        type=_arrow_type_name(column.type) or DIMENSION_FALLBACK_ARROW_TYPE_NAME,
        definition=ref,
        description=column.description,
        grain=None,
        metadata=_column_metadata(
            column,
            is_metric=False,
            raw_metadata=_revision_column_metadata(revision, column.name),
        ),
    )


@router.post(
    "/views",
    response_model=BrowseViewsResponse,
    response_model_exclude_unset=True,
)
async def browse_views(
    request: BrowseViewsRequest,
    session: AsyncSession = Depends(get_session),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> BrowseViewsResponse | JSONResponse:
    """Return child choices, cube views and Explore at a discovery location."""
    path = request.path
    try:
        if (
            "namespace" in request.runtime_configuration
            or "branch" in request.runtime_configuration
        ):
            raise DJException(
                message="Use path or runtime_configuration selectors",
                http_status_code=400,
            )
        namespace, branch = _path_filter(path)
        if namespace is None:
            return BrowseViewsResponse(
                hierarchy=ViewHierarchy(
                    next=DiscoverLevel(id="namespace", display_name="Namespace"),
                    values=await _discoverable_namespaces(session, access_checker),
                ),
                views=[_explore_summary()],
            )

        if branch is None:
            info = await get_git_info_for_namespace(
                session,
                namespace,
                active_only=True,
            )
            if info is not None:
                if len(path) == 2:
                    return _problem(404, "Invalid view discovery path")
                branch_values = await _list_semantic_branches(
                    namespace,
                    session,
                    access_checker,
                )
                if isinstance(branch_values, JSONResponse):
                    return branch_values
                return BrowseViewsResponse(
                    hierarchy=ViewHierarchy(
                        next=DiscoverLevel(id="branch", display_name="Branch"),
                        values=branch_values,
                    ),
                    views=[_explore_summary(namespace)],
                )
    except DJException as exc:
        return _problem(exc.http_status_code or 400, exc.message)

    summaries = await _list_view_summaries(namespace, branch, session, access_checker)
    if isinstance(summaries, JSONResponse):
        return summaries
    hierarchy = (
        ViewHierarchy(
            next=DiscoverLevel(id="branch", display_name="Branch"),
            values=[None],
        )
        if len(path) == 1
        else ViewHierarchy(next=None)
    )
    return BrowseViewsResponse(
        hierarchy=hierarchy,
        views=[_explore_summary(namespace, branch), *summaries],
    )


@router.post(
    "/views/list",
    response_model=list[ViewSummary],
    response_model_exclude_unset=True,
    deprecated=True,
)
async def list_views(
    request: ListViewsRequest | None = Body(default=None),
    session: AsyncSession = Depends(get_session),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> list[ViewSummary] | JSONResponse:
    """Return all matching cube views as a legacy flat list."""
    try:
        namespace, branch = _discovery_filter(
            request.runtime_configuration if request else {},
        )
    except DJException as exc:
        return _problem(exc.http_status_code or 400, exc.message)
    return await _list_view_summaries(namespace, branch, session, access_checker)


async def _list_view_summaries(
    namespace: str | None,
    branch: str | None,
    session: AsyncSession,
    access_checker: AccessChecker,
) -> list[ViewSummary] | JSONResponse:
    """Resolve and authorize the shared cube discovery scopes."""
    try:
        is_git_root = False
        if namespace is not None:
            row = await NodeNamespace.get(
                session,
                namespace,
                raise_if_not_exists=False,
            )
            if row is None or row.deactivated_at is not None:
                return _problem(404, "Invalid view discovery path")
            info = await get_git_info_for_namespace(
                session,
                namespace,
                active_only=True,
            )
            if info is not None and info["git_root_namespace"] != namespace:
                return _problem(404, "Invalid view discovery path")
            is_git_root = info is not None

        branch_namespaces: list[tuple[str, str]] = []
        if namespace is not None and not is_git_root:
            if branch is not None:
                return _problem(404, "Invalid view discovery path")
            namespaces = {}
            cubes = await _cube_summaries(session, None, exact_namespace=namespace)
        else:
            namespaces = await _active_git_namespaces(session, namespace)
            if namespace:
                branch_namespaces = _branch_namespaces(namespace, namespaces)
                root_location = _git_location(namespace, namespaces)
                valid_branches = {value for _, value in branch_namespaces}
                if root_location:
                    valid_branches.add(root_location[1])
                if not valid_branches:
                    return _problem(404, "Invalid view discovery path")
                if branch is not None and branch not in valid_branches:
                    return _problem(404, "Invalid view discovery path")
            if namespace and branch is not None:
                matching_namespaces = {
                    name
                    for name in namespaces
                    if (location := _git_location(name, namespaces)) is not None
                    and location[:2] == (namespace, branch)
                }
                cubes = await _cube_summaries(
                    session,
                    None,
                    exact_namespaces=matching_namespaces,
                )
            else:
                cubes = await _cube_summaries(
                    session,
                    _view_scopes(namespace, branch, namespaces),
                )
    except DJException as exc:
        return _problem(exc.http_status_code or 400, exc.message)
    required_namespaces: set[str] = set()
    if namespace:
        required_namespaces.add(namespace)
    if branch is not None:
        required_namespaces.update(
            name for name, value in branch_namespaces if value == branch
        )
    candidates = []
    for cube_name, display_name, node_namespace in cubes:
        location = _git_location(node_namespace, namespaces)
        if is_git_root:
            if location is None or location[0] != namespace:
                continue
        needed = {location[0]} if location else {node_namespace}
        if location and location[2]:
            needed.add(location[2])
        required_namespaces.update(needed)
        candidates.append((cube_name, display_name, location, needed))
        access_checker.add_request_by_node_name(cube_name, ResourceAction.READ)

    access_checker.add_namespaces(sorted(required_namespaces), ResourceAction.READ)
    approved = await access_checker.approved_resource_keys()
    if namespace and (ResourceType.NAMESPACE, namespace) not in approved:
        return _problem(404, "Invalid view discovery path")
    if namespace is not None and branch is not None and branch_namespaces:
        root_branch = _git_location(namespace, namespaces)
        if (root_branch is None or root_branch[:2] != (namespace, branch)) and not any(
            value == branch and (ResourceType.NAMESPACE, name) in approved
            for name, value in branch_namespaces
        ):
            return _problem(404, "Invalid view discovery path")

    summaries = []
    for cube_name, display_name, location, needed in candidates:
        if (ResourceType.NODE, cube_name) not in approved or any(
            (ResourceType.NAMESPACE, name) not in approved for name in needed
        ):
            continue
        summary = ViewSummary(
            name=cube_name,
            display_name=display_name or None,
            uid=cube_name,
            features=SEMANTIC_VIEW_FEATURES,
        )
        if location:
            summary.namespace, summary.branch = location[:2]
        summaries.append(summary)
    return summaries


@router.post(
    "/views/{view_name}",
    response_model=ViewDetail,
    response_model_exclude_unset=True,
)
async def get_view(
    view_name: str,
    body: ViewRequest | None = Body(default=None),
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> ViewDetail | JSONResponse:
    """Describe a single semantic view: its metrics and dimensions."""
    if _is_explore_view(view_name):
        explore = await _load_explore_view(
            view_name,
            body.additional_configuration if body else {},
            session,
            access_checker,
        )
        return (
            explore
            if isinstance(explore, JSONResponse)
            else JSONResponse(
                content=_view_detail_json(explore.detail),
            )
        )
    if not await _can_read_view(view_name, access_checker):
        return _view_not_found(view_name)
    try:
        cube_node = await Node.get_cube_by_name(
            session,
            view_name,
            for_measures_sql=True,  # load only what we need to build the metrics
        )
    except DJException as exc:
        return _problem(exc.http_status_code or 404, exc.message)
    if cube_node is None or cube_node.current is None:
        return _view_not_found(view_name)
    return JSONResponse(content=_view_detail_json(_view_payload(cube_node.current)))


async def _can_read_view(view_name: str, access_checker: AccessChecker) -> bool:
    """Authorize cube views; Explore authorizes its scope and elements on load."""
    if _is_explore_view(view_name):
        # Explore has no node grant: its scope and every exposed element are
        # authorized by _load_explore_view before any metadata or SQL is returned.
        return True
    access_checker.add_request_by_node_name(view_name, ResourceAction.READ)
    approved = await access_checker.approved_resource_keys()
    return (ResourceType.NODE, view_name) in approved


def _limit_to_ranked_groups(
    main: V3GeneratedSQL,
    ranked: V3GeneratedSQL,
    dimensions: list[str],
    orderby: list[str] | None,
    limit: int | None,
) -> V3GeneratedSQL:
    """Keep main-query rows whose dimension tuple occurs in the top-N query."""
    main_columns = {column.semantic_name: column.name for column in main.columns}
    ranked_columns = {column.semantic_name: column.name for column in ranked.columns}
    main_alias = "semantic_query"
    ranked_alias = "ranked_groups"

    pairs = [
        (
            make_column_ref(main_columns[dimension], main_alias),
            make_column_ref(ranked_columns[dimension], ranked_alias),
        )
        for dimension in dimensions
    ]

    main_query = as_subquery(main.query, main_alias)
    ranked_query = as_subquery(ranked.query, ranked_alias)

    query = ast.Query(
        select=ast.Select(
            projection=[
                make_column_ref(col.name, main_alias)
                .set_alias(ast.Name(col.name))
                .set_as(True)
                for col in main.columns
            ],
            from_=ast.From(
                relations=[
                    ast.Relation(
                        primary=main_query,
                        extensions=[
                            ranked_tuple_join(ranked_query, pairs, "INNER"),
                        ],
                    ),
                ],
            ),
        ),
    )
    result = V3GeneratedSQL(
        query=query,
        columns=main.columns,
        dialect=main.dialect,
        cube_name=main.cube_name,
        druid_cluster=main.druid_cluster,
        scan_estimate=main.scan_estimate,
        warnings=main.warnings + ranked.warnings,
    )
    return apply_orderby_limit(result, orderby, limit)


async def _build_ranked_groups_sql(
    session: AsyncSession,
    cube_rev: NodeRevision | None,
    payload: QueryPayload,
    group_limit: GroupLimitPayload,
    dialect: Dialect,
) -> V3GeneratedSQL:
    """Build the top or bottom group tuples with the chosen filter override."""
    ranking_metric = group_limit.metric or payload.metrics[0]
    ranking_filters = (
        payload.filters if group_limit.filters is None else group_limit.filters
    )
    # HAVING predicates can refer to metrics other than the sort metric. Build
    # those metrics too so the ranking query can evaluate its own filters.
    filter_metrics = [
        flt.column
        for flt in ranking_filters
        if flt.column is not None
        and flt.type.upper() == "HAVING"
        and flt.column != ranking_metric
    ]
    ranked = await generate_metrics_sql(
        session,
        metrics=list(dict.fromkeys([ranking_metric, *filter_metrics])),
        dimensions=group_limit.dimensions,
        filters=[_filter_to_sql(f) for f in ranking_filters],
        matched_cube=cube_rev,
        use_materialized=False,
        dialect=dialect,
        orderby=[f"{ranking_metric} {group_limit.direction.upper()}"]
        + [f"{dim} ASC" for dim in group_limit.dimensions],
        limit=group_limit.top,
        endpoint="/semantic-layer/views/sql/group-limit",
    )
    ranked_dimensions = [
        col.semantic_name for col in ranked.columns if col.semantic_type == "dimension"
    ]
    if len(ranked_dimensions) != len(group_limit.dimensions) or set(
        ranked_dimensions,
    ) != set(group_limit.dimensions):
        raise DJInvalidMetricQueryException(
            "GROUP_LIMIT ranking must produce one row per requested dimension "
            "tuple; its output dimensions differ from group_limit.dimensions. "
            "Required dimensions and window keys cannot be dropped. Use "
            "group_limit.metric to select a metric defined at the ranking grain.",
        )
    return ranked


async def _generate_sql(
    session: AsyncSession,
    payload: QueryPayload,
    cube_rev: NodeRevision | None,
    row_count: bool = False,
) -> tuple[GeneratedSQLResponse, set[str], ResolvedExecutionContext]:
    """Generate physical SQL for a pinned cube or a live Explore query.

    Cube views cannot use a different/differently-filtered materialization.
    Explore uses live definitions without applying any cube's stored filters.
    """
    orderby = (
        [f"{o.by} {o.direction.upper()}" for o in payload.order]
        if payload.order
        else None
    )
    # An unpaginated row count must include every matching row.
    limit = payload.limit
    if limit is None and not row_count:
        limit = DEFAULT_ROW_LIMIT

    request_filters = [_filter_to_sql(f) for f in payload.filters]
    group_limit = payload.group_limit
    prepared = None
    if payload.metrics:
        prepared = await prepare_metrics_query(
            session,
            payload.metrics,
            payload.dimensions,
            (list(cube_rev.cube_filters or []) if cube_rev else [])
            + request_filters,
            matched_cube=cube_rev,
            use_materialized=cube_rev is not None and group_limit is None,
            resolve_execution=True,
        )
        assert prepared.execution is not None
        execution = prepared.execution
    else:
        execution = await resolve_dialect_and_engine_for_metrics(
            session=session,
            metrics=payload.metrics or (cube_rev.cube_node_metrics if cube_rev else []),
            dimensions=payload.dimensions,
            filters=request_filters,
            matched_cube=cube_rev,
            use_materialized=cube_rev is not None and group_limit is None,
        )
    ranked_sql: V3GeneratedSQL | None = None
    if group_limit and group_limit.group_others and payload.metrics:
        ranked_sql = await _build_ranked_groups_sql(
            session,
            cube_rev,
            payload,
            group_limit,
            execution.dialect,
        )

    if payload.metrics:
        generated_sql = await generate_metrics_sql(
            session,
            metrics=payload.metrics,
            dimensions=payload.dimensions,
            filters=request_filters,
            prepared=prepared,
            matched_cube=cube_rev,
            # A group limit adds a subquery join with null-safe tuple matching.
            # Build both sides from live sources so an available Druid cube
            # cannot route this SQL to Druid's restricted join planner.
            use_materialized=cube_rev is not None and payload.group_limit is None,
            dialect=execution.dialect,
            orderby=None if payload.group_limit else orderby,
            limit=None if payload.group_limit else limit,
            group_others=(
                GroupOthers(tuple(group_limit.dimensions), ranked_sql)
                if group_limit and group_limit.group_others and ranked_sql
                else None
            ),
            endpoint="/semantic-layer/views/sql",
        )
    else:
        generated_sql = await generate_dimensions_sql(
            session,
            dimensions=payload.dimensions,
            filters=request_filters,
            matched_cube=cube_rev,
            use_materialized=cube_rev is not None and payload.group_limit is None,
            dialect=execution.dialect,
            orderby=None if payload.group_limit else orderby,
            limit=None if payload.group_limit else limit,
            endpoint="/semantic-layer/views/sql",
        )
    if group_limit:
        if ranked_sql is None:
            ranked_sql = await _build_ranked_groups_sql(
                session,
                cube_rev,
                payload,
                group_limit,
                generated_sql.dialect,
            )
        if group_limit.group_others:
            if not payload.metrics:
                generated_sql = bucket_dimension_rows(
                    generated_sql,
                    ranked_sql,
                    tuple(group_limit.dimensions),
                )
            generated_sql = apply_orderby_limit(generated_sql, orderby, limit)
        else:
            generated_sql = _limit_to_ranked_groups(
                generated_sql,
                ranked_sql,
                group_limit.dimensions,
                orderby,
                limit,
            )
    if (
        row_count
        and payload.offset
        and payload.limit is None
        and execution.dialect == Dialect.BIGQUERY
    ):
        # BigQuery requires LIMIT with OFFSET. INT64's maximum preserves the
        # unbounded page-count behavior for any representable row count.
        generated_sql.query.select.limit = ast.Number(2**63 - 1)
    if payload.offset:
        generated_sql.query.select.offset = ast.Number(payload.offset)
    if row_count:
        generated_sql = build_row_count_sql(generated_sql)
    # Render with DJ's dialect rules and remove catalog qualifiers when the
    # target is PostgreSQL. Return the dialect so callers know which engine to run.
    columns = generated_sql.columns or []
    physical_catalogs = _physical_catalogs(generated_sql)
    return (
        GeneratedSQLResponse(
            sql=_executable_sql(
                generated_sql,
                execution.catalog_name,
                catalog_from_engine_uri(execution.engine.uri, execution.dialect),
            ),
            dialect=generated_sql.dialect.value,
            columns=[
                ColumnInfo(
                    # Explore names are fully qualified and independent of the
                    # SQL builder's query-local aliases. Rows are mapped to
                    # these protocol names by position in _execute_sql.
                    name=(
                        col.semantic_name
                        if cube_rev is None
                        and col.semantic_name in {*payload.metrics, *payload.dimensions}
                        else col.name
                    ),
                    type=_generated_column_arrow_type_name(col),
                )
                for col in columns
            ],
            cube_name=generated_sql.cube_name,
            druid_cluster=generated_sql.druid_cluster,
        ),
        physical_catalogs,
        execution,
    )


def _physical_catalogs(generated_sql: V3GeneratedSQL) -> set[str]:
    """Catalog qualifiers on physical tables, excluding local CTE references."""
    return {
        identifier.split(".", 1)[0]
        for table in generated_sql.query.find_all(ast.Table)
        if (identifier := table.identifier(quotes=False)).count(".") == 2
    }


def _catalog_error(
    generated: GeneratedSQLResponse,
    physical_catalogs: set[str],
    execution: ResolvedExecutionContext,
) -> JSONResponse | None:
    if generated.dialect == Dialect.POSTGRES.value and physical_catalogs - {
        execution.catalog_name,
    }:
        return _problem(
            400,
            "PostgreSQL query references a catalog outside its execution database: "
            + ", ".join(sorted(physical_catalogs - {execution.catalog_name})),
        )
    return None


async def _prepare_execution(
    session: AsyncSession,
    cube_rev: NodeRevision | None,
    payload: QueryPayload,
    *,
    row_count: bool = False,
) -> PreparedSemanticQuery | JSONResponse:
    """Generate SQL, choose its execution target, and validate catalog scope."""
    generated, physical_catalogs, execution = await _generate_sql(
        session,
        payload,
        cube_rev,
        row_count=row_count,
    )
    if error := _catalog_error(generated, physical_catalogs, execution):
        return error
    return PreparedSemanticQuery(generated, execution)


def _executable_sql(
    generated_sql: V3GeneratedSQL,
    catalog_name: str | None = None,
    physical_catalog: str | None = None,
) -> str:
    """Render physical SQL with the execution engine's catalog name."""
    query = deepcopy(generated_sql.query)
    if generated_sql.dialect == Dialect.POSTGRES:
        for table in query.find_all(ast.Table):
            parts = table.name.names
            if len(parts) == 3:
                # PostgreSQL connects to one database at a time. DJ catalogs
                # describe that connection, but cannot prefix its table names.
                parts[1].namespace = None
            elif len(parts) == 1 and parts[0].name.count(".") == 2:
                # The v3 builder also stores physical names as one dotted Name.
                parts[0].name = parts[0].name.split(".", 1)[1]
    elif catalog_name and physical_catalog and catalog_name != physical_catalog:
        for table in query.find_all(ast.Table):
            parts = table.name.names
            if len(parts) == 3 and parts[0].name == catalog_name:
                parts[0].name = physical_catalog
            elif len(parts) == 1 and parts[0].name.startswith(f"{catalog_name}."):
                suffix = parts[0].name[len(catalog_name) + 1 :]
                if suffix.count(".") == 1:
                    parts[0].name = f"{physical_catalog}.{suffix}"
    return to_sql(query, generated_sql.dialect)


def _result_value(value: Any, arrow_type: str) -> Any:
    """Keep JSON values consistent with the declared Arrow type."""
    if value is None:
        return None
    if arrow_type == "floating":
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("Non-finite floating result")
        return number
    if arrow_type == "decimal":
        if isinstance(value, Decimal) and not value.is_finite():
            raise ValueError("Non-finite decimal result")
        return str(value)
    if arrow_type == "int":
        decimal_value = Decimal(str(value))
        if (
            not decimal_value.is_finite()
            or decimal_value != decimal_value.to_integral_value()
        ):
            raise ValueError("Non-integral integer result")
        return int(decimal_value)
    return value


async def _prepare_view_sql(
    view_name: str,
    payload: QueryPayload,
    session: AsyncSession,
    row_count: bool = False,
    configuration: dict[str, Any] | None = None,
    access_checker: AccessChecker | None = None,
) -> PreparedSemanticQuery | JSONResponse:
    """Validate and generate SQL for a semantic view query."""
    if payload.offset is not None and payload.offset < 0:
        return _problem(
            400,
            "`offset` must be non-negative.",
        )
    if payload.offset and not payload.order:
        return _problem(400, "Positive `offset` requires an explicit `order`.")
    if payload.limit is not None and payload.limit < 0:
        return _problem(400, "`limit` must be non-negative.")
    if payload.limit is not None and payload.limit > MAX_ROW_LIMIT:
        return _problem(
            400,
            f"`limit` {payload.limit} exceeds the maximum of {MAX_ROW_LIMIT}.",
        )
    if not payload.metrics and not payload.dimensions:
        return _problem(400, "A query must request at least one metric or dimension.")
    try:
        explore = None
        if _is_explore_view(view_name):
            assert access_checker is not None
            explore = await _load_explore_view(
                view_name,
                configuration or {},
                session,
                access_checker,
            )
            if isinstance(explore, JSONResponse):
                return explore
            cube_rev = None
            allowed_metrics = {metric.id for metric in explore.detail.metrics}
            allowed_dims = {dim.id for dim in explore.detail.dimensions}
        else:
            cube_node = await Node.get_cube_by_name(session, view_name)
            if cube_node is None or cube_node.current is None:
                return _view_not_found(view_name)
            cube_rev = cube_node.current
            allowed_metrics = set(cube_rev.cube_node_metrics)
            allowed_dims = set(cube_rev.cube_node_dimensions)
        # Everything referenced must belong to this view's scope, including
        # full dimension references with their role suffixes.
        bad_metrics = [m for m in payload.metrics if m not in allowed_metrics]
        bad_dims = [d for d in payload.dimensions if d not in allowed_dims]
        bad_filters = [
            f.column
            for f in payload.filters
            if f.column
            and f.column
            not in (allowed_metrics if f.type.upper() == "HAVING" else allowed_dims)
        ]
        bad_order = [
            item.by
            for item in payload.order
            if item.by not in allowed_metrics | allowed_dims
        ]
        if bad_metrics or bad_dims or bad_filters or bad_order:
            return _problem(
                400,
                f"View `{view_name}` does not contain: "
                f"metrics={bad_metrics} dimensions={bad_dims} "
                f"filter_columns={bad_filters} order_columns={bad_order}",
                code=(
                    SemanticErrorCode.UNKNOWN_METRIC
                    if bad_metrics
                    else SemanticErrorCode.UNKNOWN_DIMENSION
                    if bad_dims
                    else SemanticErrorCode.UNKNOWN_COLUMN
                ),
            )
        if group_limit := payload.group_limit:
            if not payload.metrics and not group_limit.metric:
                return _problem(400, "`group_limit` requires a ranking metric.")
            if not group_limit.dimensions or len(set(group_limit.dimensions)) != len(
                group_limit.dimensions,
            ):
                return _problem(
                    400,
                    "`group_limit.dimensions` must be non-empty and unique.",
                )
            if not set(group_limit.dimensions).issubset(payload.dimensions):
                return _problem(
                    400,
                    "`group_limit.dimensions` must be selected dimensions.",
                )
            if group_limit.metric and group_limit.metric not in allowed_metrics:
                return _problem(400, "`group_limit.metric` must belong to the view.")
            if group_limit.top < 1 or group_limit.top > MAX_ROW_LIMIT:
                return _problem(
                    400,
                    f"`group_limit.top` must be between 1 and {MAX_ROW_LIMIT}.",
                )
            if group_limit.direction.upper() not in {"ASC", "DESC"}:
                return _problem(400, "`group_limit.direction` must be ASC or DESC.")
            bad_group_filters = [
                f.column
                for f in group_limit.filters or []
                if f.column not in allowed_metrics | allowed_dims
            ]
            if bad_group_filters:
                return _problem(
                    400,
                    f"View `{view_name}` does not contain group-limit filter columns: "
                    f"{bad_group_filters}",
                )
            for flt in group_limit.filters or []:
                filter_type = flt.type.upper()
                if filter_type not in {"WHERE", "HAVING"}:
                    return _problem(
                        400,
                        "`group_limit.filters.type` must be WHERE or HAVING.",
                    )
                valid_columns = (
                    allowed_dims if filter_type == "WHERE" else allowed_metrics
                )
                if flt.column not in valid_columns:
                    return _problem(
                        400,
                        f"`group_limit.filters` {filter_type} columns must be "
                        f"{'dimensions' if filter_type == 'WHERE' else 'metrics'}.",
                    )
        if any(f.type.upper() not in {"WHERE", "HAVING"} for f in payload.filters):
            return _problem(400, "Filter `type` must be WHERE or HAVING.")
        if any(o.direction.upper() not in {"ASC", "DESC"} for o in payload.order):
            return _problem(400, "Order `direction` must be ASC or DESC.")
        if explore is not None:
            # Filters, ordering and ranking also introduce semantic elements.
            query_metrics = set(payload.metrics)
            query_dims = set(payload.dimensions)
            for flt in payload.filters:
                if flt.column:
                    (query_metrics if flt.type.upper() == "HAVING" else query_dims).add(
                        flt.column,
                    )
            for item in payload.order:
                (query_metrics if item.by in allowed_metrics else query_dims).add(
                    item.by,
                )
            error = explore.selection_error(
                query_metrics,
                query_dims,
                set(payload.dimensions),
            )
            if error:
                return _problem(
                    400,
                    error,
                    code=SemanticErrorCode.INCOMPATIBLE_SELECTION,
                )
            if group_limit := payload.group_limit:
                ranking_metrics = {group_limit.metric or payload.metrics[0]}
                ranking_dims = set(group_limit.dimensions)
                ranking_filters = (
                    payload.filters
                    if group_limit.filters is None
                    else group_limit.filters
                )
                for flt in ranking_filters:
                    if flt.column:
                        (
                            ranking_metrics
                            if flt.type.upper() == "HAVING"
                            else ranking_dims
                        ).add(flt.column)
                error = explore.execution_error(query_metrics | ranking_metrics)
                error = error or explore.selection_error(
                    ranking_metrics,
                    ranking_dims,
                    set(group_limit.dimensions),
                )
                if error:
                    return _problem(
                        400,
                        error,
                        code=SemanticErrorCode.INCOMPATIBLE_SELECTION,
                    )
        return await _prepare_execution(
            session,
            cube_rev,
            payload,
            row_count=row_count,
        )
    except DJException as exc:
        return _problem(exc.http_status_code or 400, exc.message)


async def _generate_view_sql(
    view_name: str,
    payload: QueryPayload,
    session: AsyncSession,
    row_count: bool = False,
    configuration: dict[str, Any] | None = None,
    access_checker: AccessChecker | None = None,
) -> GeneratedSQLResponse | JSONResponse:
    """Expose the prepared SQL for the DJ-specific /sql endpoint."""
    prepared = await _prepare_view_sql(
        view_name,
        payload,
        session,
        row_count,
        configuration,
        access_checker,
    )
    return prepared if isinstance(prepared, JSONResponse) else prepared.generated


async def _execute_sql(
    prepared: PreparedSemanticQuery,
    request: Request,
    query_service_client: QueryServiceClient,
) -> SemanticResult | JSONResponse:
    """Execute prepared SQL on its resolved engine and convert result rows."""
    if query_service_client is None:
        return _problem(503, "No query service is configured.")
    generated = prepared.generated
    context = prepared.execution
    try:
        query = QueryCreate(
            engine_name=context.engine.name,
            engine_version=context.engine.version,
            catalog_name=context.catalog_name,
            submitted_query=generated.sql,
            async_=False,
            engine_uri=context.engine.uri,
        )
        request_headers = (
            {"cache-control": request.headers["cache-control"]}
            if "cache-control" in request.headers
            else None
        )
        result: QueryWithResults = await query_service_client.submit_query(
            query,
            request_headers=request_headers,
        )
    except DJException:
        logger.exception("Semantic query execution failed")
        return _problem(
            502,
            "Query execution failed.",
            code=SemanticErrorCode.QUERY_EXECUTION_FAILED,
        )
    except NotImplementedError:
        return _problem(501, "The configured query client cannot execute queries.")
    except Exception:
        logger.exception("Unexpected semantic query execution failure")
        return _problem(
            502,
            "Query execution failed.",
            code=SemanticErrorCode.QUERY_EXECUTION_FAILED,
        )

    if result.state != QueryState.FINISHED or result.errors:
        logger.error("Semantic query did not finish: %s", result.errors)
        return _problem(
            502,
            "Query execution failed.",
            code=SemanticErrorCode.QUERY_EXECUTION_FAILED,
        )
    if len(result.results.root) != 1:
        return _problem(500, "Query returned an unexpected number of statements.")
    statement = result.results.root[0]
    names = [column.name for column in generated.columns]
    if any(len(row) != len(names) for row in statement.rows):
        return _problem(500, "Query returned a row with unexpected columns.")
    try:
        rows = [
            {
                column.name: _result_value(value, column.type)
                for column, value in zip(generated.columns, row)
            }
            for row in statement.rows
        ]
    except (ValueError, TypeError, OverflowError, ArithmeticError):
        logger.exception("Query returned invalid typed values")
        return _problem(
            502,
            "Query returned invalid values.",
            code=SemanticErrorCode.INVALID_QUERY_RESULT,
        )
    return SemanticResult(
        requests=[RequestInfo(type="sql", definition=generated.sql)],
        results=TableResult(
            schema=generated.columns,
            rows=rows,
        ),
    )


@router.post("/views/{view_name}/sql", response_model=GeneratedSQLResponse)
async def generate_query_sql(
    view_name: str,
    body: QueryRequest,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> GeneratedSQLResponse | JSONResponse:
    """Generate physical SQL for a view query."""
    if not await _can_read_view(view_name, access_checker):
        return _view_not_found(view_name)
    return await _generate_view_sql(
        view_name,
        body.query,
        session,
        configuration=body.additional_configuration,
        access_checker=access_checker,
    )


@router.post("/views/{view_name}/query", response_model=SemanticResult)
async def execute_query(
    view_name: str,
    body: QueryRequest,
    request: Request,
    response: Response,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
    query_service_client: QueryServiceClient = Depends(get_query_service_client),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> SemanticResult | JSONResponse:
    """Run a semantic query and return its data.

    ``X-SL-Result-Truncated`` is a DJ extension to the spec for implicit limits.
    """
    if not await _can_read_view(view_name, access_checker):
        return _view_not_found(view_name)
    probe = body.query.limit is None
    payload = (
        body.query.model_copy(update={"limit": DEFAULT_ROW_LIMIT + 1})
        if probe
        else body.query
    )
    prepared = await _prepare_view_sql(
        view_name,
        payload,
        session,
        configuration=body.additional_configuration,
        access_checker=access_checker,
    )
    if isinstance(prepared, JSONResponse):
        return prepared
    result = await _execute_sql(prepared, request, query_service_client)
    if (
        probe
        and isinstance(result, SemanticResult)
        and len(result.results.rows) > DEFAULT_ROW_LIMIT
    ):
        result.results.rows = result.results.rows[:DEFAULT_ROW_LIMIT]
        response.headers["X-SL-Result-Truncated"] = "true"
    return result


@router.post("/views/{view_name}/row-count", response_model=SemanticResult)
async def get_row_count(
    view_name: str,
    body: QueryRequest,
    request: Request,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
    query_service_client: QueryServiceClient = Depends(get_query_service_client),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> SemanticResult | JSONResponse:
    """Count rows in the semantic query's result."""
    if not await _can_read_view(view_name, access_checker):
        return _view_not_found(view_name)
    prepared = await _prepare_view_sql(
        view_name,
        body.query,
        session,
        row_count=True,
        configuration=body.additional_configuration,
        access_checker=access_checker,
    )
    if isinstance(prepared, JSONResponse):
        return prepared
    return await _execute_sql(prepared, request, query_service_client)


@router.post("/views/{view_name}/values", response_model=SemanticResult)
async def get_values(
    view_name: str,
    body: ValuesRequest,
    request: Request,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
    query_service_client: QueryServiceClient = Depends(get_query_service_client),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> SemanticResult | JSONResponse:
    """Return a dimension's distinct values, optionally filtered."""
    if not await _can_read_view(view_name, access_checker):
        return _view_not_found(view_name)
    if _is_explore_view(view_name):
        if any(flt.type.upper() != "WHERE" for flt in body.filters):
            return _problem(400, "Values filters must use WHERE dimensions.")
        prepared = await _prepare_view_sql(
            view_name,
            QueryPayload(
                dimensions=[body.dimension],
                filters=body.filters,
                order=[OrderPayload(by=body.dimension)],
                limit=DEFAULT_ROW_LIMIT + 1,
            ),
            session,
            configuration=body.additional_configuration,
            access_checker=access_checker,
        )
        if isinstance(prepared, JSONResponse):
            return prepared
        result = await _execute_sql(prepared, request, query_service_client)
        return _values_result(result)
    try:
        cube_node = await Node.get_cube_by_name(session, view_name)
    except DJException as exc:
        return _problem(exc.http_status_code or 400, exc.message)
    if cube_node is None or cube_node.current is None:
        return _view_not_found(view_name)

    cube_rev = cube_node.current
    if body.dimension not in cube_rev.cube_node_dimensions:
        return _problem(
            400,
            f"View `{view_name}` does not contain dimension `{body.dimension}`.",
            code=SemanticErrorCode.UNKNOWN_DIMENSION,
        )

    bad_filters = [
        flt.column
        for flt in body.filters
        if flt.column and flt.column not in cube_rev.cube_node_dimensions
    ]
    if bad_filters:
        return _problem(
            400,
            f"View `{view_name}` does not contain filter dimensions: {bad_filters}",
        )
    if any(flt.type.upper() != "WHERE" for flt in body.filters):
        return _problem(400, "Values filters must use WHERE dimensions.")

    query = QueryPayload(
        dimensions=[body.dimension],
        filters=body.filters,
        order=[OrderPayload(by=body.dimension)],
        limit=DEFAULT_ROW_LIMIT + 1,
    )
    try:
        prepared = await _prepare_execution(session, cube_rev, query)
    except DJException as exc:
        return _problem(exc.http_status_code or 400, exc.message)
    if isinstance(prepared, JSONResponse):
        return prepared
    result = await _execute_sql(prepared, request, query_service_client)
    return _values_result(result)


def _values_result(
    result: SemanticResult | JSONResponse,
) -> SemanticResult | JSONResponse:
    if (
        isinstance(result, SemanticResult)
        and len(result.results.rows) > DEFAULT_ROW_LIMIT
    ):
        return _problem(
            413,
            "Dimension has more than 10000 values.",
            code=SemanticErrorCode.TOO_MANY_VALUES,
        )
    return result


async def _compatible_elements(
    view_name: str,
    body: CompatibilityRequest,
    session: AsyncSession,
    *,
    metrics: bool,
    access_checker: AccessChecker | None = None,
) -> JSONResponse:
    """Return graph-compatible Explore elements or a cube's fixed element set."""
    if _is_explore_view(view_name):
        assert access_checker is not None
        explore = await _load_explore_view(
            view_name,
            body.additional_configuration,
            session,
            access_checker,
        )
        if isinstance(explore, JSONResponse):
            return explore
        unknown_explore_metrics = set(body.selected_metrics) - set(
            explore.metric_dimensions,
        )
        unknown_explore_dims = set(body.selected_dimensions) - {
            dim.id for dim in explore.detail.dimensions
        }
        if unknown_explore_metrics or unknown_explore_dims:
            return _problem(
                400,
                f"View `{view_name}` does not contain: metrics={sorted(unknown_explore_metrics)} dimensions={sorted(unknown_explore_dims)}",
                code=SemanticErrorCode.UNKNOWN_METRIC
                if unknown_explore_metrics
                else SemanticErrorCode.UNKNOWN_DIMENSION,
            )
        metric_ids, dimension_ids = explore.compatible(
            body.selected_metrics,
            body.selected_dimensions,
        )
        columns = (
            [metric for metric in explore.detail.metrics if metric.id in metric_ids]
            if metrics
            else [dim for dim in explore.detail.dimensions if dim.id in dimension_ids]
        )
        return JSONResponse(content=[_column_json(column) for column in columns])
    try:
        cube_node = await Node.get_cube_by_name(
            session,
            view_name,
            for_measures_sql=True,
        )
    except DJException as exc:
        return _problem(exc.http_status_code or 400, exc.message)
    if cube_node is None or cube_node.current is None:
        return _view_not_found(view_name)
    cube_rev = cube_node.current
    unknown_metrics = sorted(
        set(body.selected_metrics) - set(cube_rev.cube_node_metrics),
    )
    unknown_dims = sorted(
        set(body.selected_dimensions) - set(cube_rev.cube_node_dimensions),
    )
    if unknown_metrics or unknown_dims:
        return _problem(
            400,
            f"View `{view_name}` does not contain: "
            f"metrics={unknown_metrics} dimensions={unknown_dims}",
            code=(
                SemanticErrorCode.UNKNOWN_METRIC
                if unknown_metrics
                else SemanticErrorCode.UNKNOWN_DIMENSION
            ),
        )
    columns = _metrics_payload(cube_rev) if metrics else _dimensions_payload(cube_rev)
    return JSONResponse(content=[_column_json(column) for column in columns])


@router.post("/views/{view_name}/compatible-metrics", response_model=list[MetricInfo])
async def compatible_metrics(
    view_name: str,
    body: CompatibilityRequest,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> JSONResponse:
    """Return metrics compatible with the selection within this view."""
    if not await _can_read_view(view_name, access_checker):
        return _view_not_found(view_name)
    return await _compatible_elements(
        view_name,
        body,
        session,
        metrics=True,
        access_checker=access_checker,
    )


@router.post(
    "/views/{view_name}/compatible-dimensions",
    response_model=list[DimensionInfo],
)
async def compatible_dimensions(
    view_name: str,
    body: CompatibilityRequest,
    session: AsyncSession = Depends(get_session),
    current_user: User = Depends(get_current_user),
    access_checker: AccessChecker = Depends(get_access_checker),
) -> JSONResponse:
    """Return dimensions compatible with the selection within this view."""
    if not await _can_read_view(view_name, access_checker):
        return _view_not_found(view_name)
    return await _compatible_elements(
        view_name,
        body,
        session,
        metrics=False,
        access_checker=access_checker,
    )
