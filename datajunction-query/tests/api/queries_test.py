"""
Tests for the queries API.
"""

import datetime
import json
import os
from dataclasses import asdict
from http import HTTPStatus
from unittest import mock

import msgpack
import pytest
from fastapi import BackgroundTasks, Request, Response
from fastapi.testclient import TestClient
from freezegun import freeze_time
from pytest_mock import MockerFixture

from djqs.api import queries as queries_api
from djqs.config import Settings
from djqs.engine import process_query
from djqs.models.query import (
    Query,
    QueryCreate,
    QueryResults,
    QueryState,
    StatementResults,
    decode_results,
    encode_results,
)
from djqs.utils import get_settings


def test_submit_query_default_engine(client: TestClient) -> None:
    """
    Test ``POST /queries/``.
    """
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        submitted_query="SELECT 1 AS col",
    )
    payload = json.dumps(asdict(query_create))
    assert payload == json.dumps(
        {
            "catalog_name": "warehouse_inmemory",
            "engine_name": None,
            "engine_version": None,
            "submitted_query": "SELECT 1 AS col",
            "async_": False,
            "druid_cluster": None,
        },
    )

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
    data = response.json()

    assert response.status_code == 200
    assert data["catalog_name"] == "warehouse_inmemory"
    assert data["engine_name"] == "duckdb_inmemory"
    assert data["engine_version"] == "0.7.1"
    assert data["submitted_query"] == "SELECT 1 AS col"
    assert data["executed_query"] == "SELECT 1 AS col"
    assert data["scheduled"] == "2021-01-01 00:00:00+00:00"
    assert data["started"] == "2021-01-01 00:00:00+00:00"
    assert data["finished"] == "2021-01-01 00:00:00+00:00"
    assert data["state"] == QueryState.FINISHED.value
    assert data["progress"] == 1.0
    assert len(data["results"]) == 1
    assert data["results"][0]["sql"] == "SELECT 1 AS col"
    assert data["results"][0]["rows"] == [[1]]
    assert data["errors"] == []


@pytest.mark.parametrize("druid_cluster", [None, "prod"])
def test_submit_query_with_druid_cluster(
    client: TestClient,
    druid_cluster: str | None,
) -> None:
    """
    Test ``POST /queries/`` accepts ``druid_cluster``.
    """
    payload = {
        "catalog_name": "warehouse_inmemory",
        "engine_name": "duckdb_inmemory",
        "engine_version": "0.7.1",
        "submitted_query": "SELECT 1 AS col",
        "async_": False,
        "druid_cluster": druid_cluster,
    }
    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=json.dumps(payload),
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )

    assert response.status_code == 200
    data = response.json()
    assert data == {
        "catalog_name": "warehouse_inmemory",
        "engine_name": "duckdb_inmemory",
        "engine_version": "0.7.1",
        "id": data["id"],
        "submitted_query": "SELECT 1 AS col",
        "async_": False,
        "executed_query": "SELECT 1 AS col",
        "scheduled": "2021-01-01 00:00:00+00:00",
        "started": "2021-01-01 00:00:00+00:00",
        "finished": "2021-01-01 00:00:00+00:00",
        "state": "FINISHED",
        "progress": 1.0,
        "results": [
            {
                "sql": "SELECT 1 AS col",
                "columns": [],
                "rows": [[1]],
                "row_count": 1,
            },
        ],
        "next": None,
        "previous": None,
        "errors": [],
    }


def test_submit_query(client: TestClient) -> None:
    """
    Test ``POST /queries/``.
    """
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 1 AS col",
    )
    payload = json.dumps(asdict(query_create))
    assert payload == json.dumps(
        {
            "catalog_name": "warehouse_inmemory",
            "engine_name": "duckdb_inmemory",
            "engine_version": "0.7.1",
            "submitted_query": "SELECT 1 AS col",
            "async_": False,
            "druid_cluster": None,
        },
    )

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
    data = response.json()

    assert response.status_code == 200
    assert data["catalog_name"] == "warehouse_inmemory"
    assert data["engine_name"] == "duckdb_inmemory"
    assert data["engine_version"] == "0.7.1"
    assert data["submitted_query"] == "SELECT 1 AS col"
    assert data["executed_query"] == "SELECT 1 AS col"
    assert data["scheduled"] == "2021-01-01 00:00:00+00:00"
    assert data["started"] == "2021-01-01 00:00:00+00:00"
    assert data["finished"] == "2021-01-01 00:00:00+00:00"
    assert data["state"] == QueryState.FINISHED.value
    assert data["progress"] == 1.0
    assert len(data["results"]) == 1
    assert data["results"][0]["sql"] == "SELECT 1 AS col"
    assert data["results"][0]["rows"] == [[1]]
    assert data["errors"] == []


def test_submit_query_generic_sqlalchemy(client: TestClient) -> None:
    """
    Test ``POST /queries/``.
    """
    query_create = QueryCreate(
        catalog_name="sqlite_warehouse",
        engine_name="sqlite_inmemory",
        engine_version="1.0",
        submitted_query="SELECT 1 AS col",
    )
    payload = json.dumps(asdict(query_create))
    assert payload == json.dumps(
        {
            "catalog_name": "sqlite_warehouse",
            "engine_name": "sqlite_inmemory",
            "engine_version": "1.0",
            "submitted_query": "SELECT 1 AS col",
            "async_": False,
            "druid_cluster": None,
        },
    )

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
    data = response.json()

    assert response.status_code == 200
    assert data["catalog_name"] == "sqlite_warehouse"
    assert data["engine_name"] == "sqlite_inmemory"
    assert data["engine_version"] == "1.0"
    assert data["submitted_query"] == "SELECT 1 AS col"
    assert data["executed_query"] == "SELECT 1 AS col"
    assert data["scheduled"] == "2021-01-01 00:00:00+00:00"
    assert data["started"] == "2021-01-01 00:00:00+00:00"
    assert data["finished"] == "2021-01-01 00:00:00+00:00"
    assert data["state"] == QueryState.FINISHED.value
    assert data["progress"] == 1.0
    assert len(data["results"]) == 1
    assert data["results"][0]["sql"] == "SELECT 1 AS col"
    assert data["results"][0]["rows"] == [[1]]
    assert data["errors"] == []


def test_submit_query_with_sqlalchemy_uri_header(
    client: TestClient,
) -> None:
    """
    Test ``POST /queries/`` with the SQLALCHEMY_URI defined in the header.
    """
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 1 AS col",
    )
    payload = json.dumps(asdict(query_create))
    assert payload == json.dumps(
        {
            "catalog_name": "warehouse_inmemory",
            "engine_name": "duckdb_inmemory",
            "engine_version": "0.7.1",
            "submitted_query": "SELECT 1 AS col",
            "async_": False,
            "druid_cluster": None,
        },
    )

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "SQLALCHEMY_URI": "trino://example@foo.bar/catalog/schema",
            },
        )
    data = response.json()

    assert response.status_code == 200
    assert data["catalog_name"] == "warehouse_inmemory"
    assert data["engine_name"] == "duckdb_inmemory"
    assert data["engine_version"] == "0.7.1"
    assert data["submitted_query"] == "SELECT 1 AS col"
    assert data["executed_query"] == "SELECT 1 AS col"
    assert data["scheduled"] == "2021-01-01 00:00:00+00:00"
    assert data["started"] == "2021-01-01 00:00:00+00:00"
    assert data["finished"] == "2021-01-01 00:00:00+00:00"
    assert data["state"] == QueryState.FINISHED.value
    assert data["progress"] == 1.0
    assert len(data["results"]) == 1
    assert data["results"][0]["sql"] == "SELECT 1 AS col"
    assert data["results"][0]["rows"] == [[1]]
    assert data["errors"] == []


def test_submit_query_msgpack(client: TestClient) -> None:
    """
    Test ``POST /queries/`` using msgpack.
    """
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 1 AS col",
    )
    payload = json.dumps(asdict(query_create))
    data = msgpack.packb(payload, default=encode_results)

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=data,
            headers={
                "Content-Type": "application/msgpack",
                "Accept": "application/msgpack; q=1.0, application/json; q=0.5",
            },
        )
    data = msgpack.unpackb(response.content, ext_hook=decode_results)

    assert response.headers.get("content-type") == "application/msgpack"
    assert response.status_code == 200
    assert data["catalog_name"] == "warehouse_inmemory"
    assert data["engine_name"] == "duckdb_inmemory"
    assert data["engine_version"] == "0.7.1"
    assert data["submitted_query"] == "SELECT 1 AS col"
    assert data["executed_query"] == "SELECT 1 AS col"
    assert data["scheduled"] == datetime.datetime(
        2021,
        1,
        1,
        tzinfo=datetime.UTC,
    )
    assert data["started"] == datetime.datetime(
        2021,
        1,
        1,
        tzinfo=datetime.UTC,
    )
    assert data["finished"] == datetime.datetime(
        2021,
        1,
        1,
        tzinfo=datetime.UTC,
    )
    assert data["state"] == QueryState.FINISHED.value
    assert data["progress"] == 1.0
    assert len(data["results"]) == 1
    assert data["results"][0]["sql"] == "SELECT 1 AS col"
    assert data["results"][0]["rows"] == [[1]]
    assert data["errors"] == []


def test_submit_query_errors(
    client: TestClient,
) -> None:
    """
    Test ``POST /queries/`` with missing/invalid content type.
    """
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 1 AS col",
    )
    payload = json.dumps(asdict(query_create))

    response = client.post(
        "/queries/",
        data=payload,
        headers={"Accept": "application/json"},
    )
    assert response.status_code == 400
    assert response.json() == {"detail": "Content type must be specified"}

    response = client.post(
        "/queries/",
        data=payload,
        headers={
            "Content-Type": "application/protobuf",
            "Accept": "application/json",
        },
    )
    assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
    assert response.json() == {
        "detail": "Content type not accepted: application/protobuf",
    }

    response = client.post(
        "/queries/",
        data=payload,
        headers={"Content-Type": "application/json", "Accept": "application/protobuf"},
    )
    assert response.status_code == 406
    assert response.json() == {
        "detail": "Client MUST accept: application/json, application/msgpack",
    }


def test_submit_query_multiple_statements(
    client: TestClient,
) -> None:
    """
    Test ``POST /queries/``.
    """
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 1 AS col; SELECT 2 AS another_col",
    )

    payload = json.dumps(asdict(query_create))
    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
    data = response.json()

    assert response.status_code == 200
    assert data["catalog_name"] == "warehouse_inmemory"
    assert data["engine_name"] == "duckdb_inmemory"
    assert data["engine_version"] == "0.7.1"
    assert data["submitted_query"] == "SELECT 1 AS col; SELECT 2 AS another_col"
    assert data["executed_query"] == "SELECT 1 AS col; SELECT 2 AS another_col"
    assert data["scheduled"] == "2021-01-01 00:00:00+00:00"
    assert data["started"] == "2021-01-01 00:00:00+00:00"
    assert data["finished"] == "2021-01-01 00:00:00+00:00"
    assert data["state"] == QueryState.FINISHED.value
    assert data["progress"] == 1.0
    assert len(data["results"]) == 1
    assert data["results"][0]["sql"] == "SELECT 1 AS col; SELECT 2 AS another_col"
    assert data["results"][0]["rows"] == [[2]]
    assert data["errors"] == []


def test_submit_query_results_backend(
    client: TestClient,
) -> None:
    """
    Test that ``POST /queries/`` stores results.
    """
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 1 AS col",
    )
    payload = json.dumps(asdict(query_create))
    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
    data = response.json()
    assert data == {
        "catalog_name": "warehouse_inmemory",
        "engine_name": "duckdb_inmemory",
        "engine_version": "0.7.1",
        "id": mock.ANY,
        "submitted_query": "SELECT 1 AS col",
        "executed_query": "SELECT 1 AS col",
        "scheduled": "2021-01-01 00:00:00+00:00",
        "started": "2021-01-01 00:00:00+00:00",
        "finished": "2021-01-01 00:00:00+00:00",
        "state": QueryState.FINISHED.value,
        "progress": 1.0,
        "results": [
            {
                "sql": "SELECT 1 AS col",
                "columns": mock.ANY,
                "rows": [[1]],
                "row_count": 1,
            },
        ],
        "next": None,
        "previous": None,
        "errors": [],
        "async_": False,
    }
    settings = get_settings()
    cached = settings.results_backend.get(data["id"])
    assert json.loads(cached) == [
        {
            "sql": "SELECT 1 AS col",
            "columns": mock.ANY,
            "rows": [[1]],
            "row_count": 1,
        },
    ]


def test_submit_query_async(
    mocker: MockerFixture,
    client: TestClient,
) -> None:
    """
    Test ``POST /queries/`` on an async database.
    """
    add_task = mocker.patch("fastapi.BackgroundTasks.add_task")
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 1 AS col",
        async_=True,
    )
    payload = json.dumps(asdict(query_create))
    response = client.post(
        "/queries/",
        data=payload,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    data = response.json()

    assert response.status_code == 201
    assert data["catalog_name"] == "warehouse_inmemory"
    assert data["engine_name"] == "duckdb_inmemory"
    assert data["engine_version"] == "0.7.1"
    assert data["submitted_query"] == "SELECT 1 AS col"
    assert data["executed_query"] is None
    assert data["scheduled"] is None
    assert data["started"] is None
    assert data["finished"] is None
    assert data["state"] == QueryState.SCHEDULED.value
    assert data["progress"] == 0.0
    assert data["results"] == []
    assert data["errors"] == []

    # check that ``BackgroundTasks.add_task`` was called
    add_task.assert_called()
    arguments = add_task.mock_calls[0].args
    assert arguments[0] == process_query  # pylint: disable=comparison-with-callable
    assert isinstance(arguments[1], Settings)
    assert isinstance(arguments[3], Query)


def test_stale_swr_forces_async_refresh(
    mocker: MockerFixture,
    client: TestClient,
) -> None:
    """A stale SWR hit returns immediately and refreshes asynchronously."""
    stale_result = QueryResults(
        submitted_query="SELECT 1 AS col",
        state=QueryState.FINISHED,
    )
    add_task = mocker.patch("fastapi.BackgroundTasks.add_task")
    mocker.patch(
        "djqs.api.queries.get_cached_result",
        return_value=(stale_result, False),
    )
    mocker.patch(
        "djqs.api.queries.build_result_cache_key",
        return_value="cache-key",
    )
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 1 AS col",
    )

    try:
        response = client.post(
            "/queries/",
            data=json.dumps(asdict(query_create)),
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Cache-Control": "stale-while-revalidate",
            },
        )
        assert response.status_code == HTTPStatus.OK
        assert response.json()["id"] == str(stale_result.id)
        arguments = add_task.call_args.args
        assert arguments[0] is queries_api._process_refresh
        assert arguments[3].async_ is True
        assert arguments[5] == "cache-key"
        assert arguments[7] == "cache-key"
    finally:
        queries_api._pending_refresh_keys.discard("cache-key")


def test_swr_cache_miss_stores_result(client: TestClient) -> None:
    """An SWR cache miss writes the completed result for a later request."""
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 2 AS col",
    )
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "Cache-Control": "stale-while-revalidate",
    }
    cache_key = queries_api.build_result_cache_key(query_create, headers)
    settings = get_settings()
    settings.results_backend.delete(cache_key)

    response = client.post(
        "/queries/",
        data=json.dumps(asdict(query_create)),
        headers=headers,
    )

    assert response.status_code == HTTPStatus.OK
    cached_result, is_fresh = queries_api.get_cached_result(
        settings.results_backend,
        cache_key,
    )
    assert cached_result is not None
    assert str(cached_result.id) == response.json()["id"]
    assert is_fresh is True


@pytest.mark.asyncio
async def test_failed_refresh_releases_its_lease(mocker: MockerFixture) -> None:
    """A failed refresh does not prevent a later refresh attempt."""
    queries_api._pending_refresh_keys.add("cache-key")
    mocker.patch(
        "djqs.api.queries.process_query",
        side_effect=RuntimeError("refresh failed"),
    )
    try:
        with pytest.raises(RuntimeError, match="refresh failed"):
            await queries_api._process_refresh(
                settings=mocker.MagicMock(),
                postgres_pool=mocker.MagicMock(),
                query=Query(),
                headers=None,
                result_cache_key="cache-key",
                result_cache_timeout=60,
                refresh_key="cache-key",
            )
        assert "cache-key" not in queries_api._pending_refresh_keys
    finally:
        queries_api._pending_refresh_keys.discard("cache-key")


@pytest.mark.asyncio
async def test_no_cache_skips_swr_lookup(mocker: MockerFixture) -> None:
    """A no-cache request bypasses reading and refreshing result-cache entries."""
    request = Request(
        {
            "type": "http",
            "headers": [
                (b"cache-control", b"stale-while-revalidate, no-cache"),
            ],
        },
    )
    get_cached_result = mocker.patch("djqs.api.queries.get_cached_result")

    result = await queries_api.get_cached_or_schedule_refresh(
        create_query=QueryCreate(
            catalog_name="warehouse_inmemory",
            engine_name="duckdb_inmemory",
            engine_version="0.7.1",
            submitted_query="SELECT 1",
        ),
        settings=mocker.MagicMock(),
        response=Response(),
        background_tasks=BackgroundTasks(),
        postgres_pool=mocker.MagicMock(),
        request=request,
    )

    assert result is None
    get_cached_result.assert_not_called()


@pytest.mark.asyncio
async def test_cache_miss_does_not_schedule_refresh(mocker: MockerFixture) -> None:
    """A cache miss leaves execution to the normal query submission path."""
    request = Request(
        {
            "type": "http",
            "headers": [
                (b"cache-control", b"stale-while-revalidate"),
            ],
        },
    )
    mocker.patch(
        "djqs.api.queries.build_result_cache_key",
        return_value="cache-key",
    )
    mocker.patch(
        "djqs.api.queries.get_cached_result",
        return_value=(None, False),
    )
    save_query_and_run = mocker.patch("djqs.api.queries.save_query_and_run")

    result = await queries_api.get_cached_or_schedule_refresh(
        create_query=QueryCreate(
            catalog_name="warehouse_inmemory",
            engine_name="duckdb_inmemory",
            engine_version="0.7.1",
            submitted_query="SELECT 1",
        ),
        settings=mocker.MagicMock(),
        response=Response(),
        background_tasks=BackgroundTasks(),
        postgres_pool=mocker.MagicMock(),
        request=request,
    )

    assert result is None
    save_query_and_run.assert_not_awaited()


@pytest.mark.asyncio
async def test_refresh_scheduling_failure_releases_its_lease(
    mocker: MockerFixture,
) -> None:
    """A scheduling failure releases the lease before propagating the error."""
    request = Request(
        {
            "type": "http",
            "headers": [
                (b"cache-control", b"stale-while-revalidate"),
            ],
        },
    )
    query = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 1",
    )
    mocker.patch(
        "djqs.api.queries.get_cached_result",
        return_value=(QueryResults(submitted_query="SELECT 1"), False),
    )
    mocker.patch(
        "djqs.api.queries.build_result_cache_key",
        return_value="cache-key",
    )
    mocker.patch(
        "djqs.api.queries.save_query_and_run",
        side_effect=RuntimeError("could not schedule refresh"),
    )

    with pytest.raises(RuntimeError, match="could not schedule refresh"):
        await queries_api.get_cached_or_schedule_refresh(
            create_query=query,
            settings=mocker.MagicMock(),
            response=Response(),
            background_tasks=BackgroundTasks(),
            postgres_pool=mocker.MagicMock(),
            request=request,
        )

    assert "cache-key" not in queries_api._pending_refresh_keys


@pytest.mark.asyncio
async def test_submit_query_cache_miss_uses_result_cache(mocker: MockerFixture) -> None:
    """An SWR cache miss executes and caches the query using its retention policy."""
    request = Request(
        {
            "type": "http",
            "headers": [
                (b"content-type", b"application/json"),
                (b"cache-control", b"stale-while-revalidate, max-age=60"),
            ],
        },
    )
    result = QueryResults(submitted_query="SELECT 1", state=QueryState.FINISHED)
    mocker.patch(
        "djqs.api.queries.get_cached_or_schedule_refresh",
        return_value=None,
    )
    mocker.patch(
        "djqs.api.queries.build_result_cache_key",
        return_value="cache-key",
    )
    save_query_and_run = mocker.patch(
        "djqs.api.queries.save_query_and_run",
        return_value=result,
    )

    response = await queries_api.submit_query(
        accept="application/json",
        settings=mocker.MagicMock(),
        request=request,
        response=Response(),
        postgres_pool=mocker.MagicMock(),
        background_tasks=BackgroundTasks(),
        body={
            "catalog_name": "warehouse_inmemory",
            "engine_name": "duckdb_inmemory",
            "engine_version": "0.7.1",
            "submitted_query": "SELECT 1",
        },
    )

    assert response.status_code == HTTPStatus.OK
    assert json.loads(response.body) == json.loads(
        json.dumps(asdict(result), default=str),
    )
    assert save_query_and_run.await_args.kwargs["result_cache_key"] == "cache-key"
    assert save_query_and_run.await_args.kwargs["result_cache_timeout"] == 60


def test_submit_query_error(client: TestClient) -> None:
    """
    Test submitting invalid query to ``POST /queries/``.
    """
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT FROM",
        async_=False,
    )

    payload = json.dumps(asdict(query_create))
    response = client.post(
        "/queries/",
        data=payload,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    data = response.json()

    assert response.status_code == 200
    assert data["catalog_name"] == "warehouse_inmemory"
    assert data["engine_name"] == "duckdb_inmemory"
    assert data["engine_version"] == "0.7.1"
    assert data["submitted_query"] == "SELECT FROM"
    assert data["executed_query"] == "SELECT FROM"
    assert data["state"] == QueryState.FAILED.value
    assert data["progress"] == 0.0
    assert data["results"] == []
    assert "Parser Error: syntax error at end of input" in data["errors"][0]


def test_read_query(client: TestClient) -> None:
    """
    Test ``GET /queries/{query_id}``.
    """
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 1 AS col",
    )
    payload = json.dumps(asdict(query_create))
    assert payload == json.dumps(
        {
            "catalog_name": "warehouse_inmemory",
            "engine_name": "duckdb_inmemory",
            "engine_version": "0.7.1",
            "submitted_query": "SELECT 1 AS col",
            "async_": False,
            "druid_cluster": None,
        },
    )

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
    data = response.json()

    results = [
        StatementResults(
            sql="SELECT 2 as foo",
            columns=[{"name": "foo", "type": "STR"}],  # type: ignore
            rows=[[2]],  # type: ignore
        ),
    ]
    settings = get_settings()
    settings.results_backend.set(
        str(data["id"]),
        json.dumps([asdict(result) for result in results]),
    )
    response = client.get(f"/queries/{data['id']}")
    data = response.json()

    assert response.status_code == 200

    # Make sure the results are pulling from the cache, evidenced by the fact that it pulled
    # the data that was manually set in the cache for this query ID
    assert len(data["results"]) == 1
    assert data["results"][0]["sql"] == "SELECT 2 as foo"
    assert data["results"][0]["columns"] == [{"name": "foo", "type": "STR"}]
    assert data["results"][0]["rows"] == [[2]]
    assert data["errors"] == []

    response = client.get("/queries/27289db6-a75c-47fc-b451-da59a743a168")
    assert response.status_code == 404

    response = client.get("/queries/123")
    assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY


def test_submit_duckdb_query(client: TestClient) -> None:
    """
    Test submitting a duckdb query
    """
    query_create = QueryCreate(
        catalog_name="warehouse_inmemory",
        engine_name="duckdb_inmemory",
        engine_version="0.7.1",
        submitted_query="SELECT 1 AS col",
    )
    payload = json.dumps(asdict(query_create))
    assert payload == json.dumps(
        {
            "catalog_name": "warehouse_inmemory",
            "engine_name": "duckdb_inmemory",
            "engine_version": "0.7.1",
            "submitted_query": "SELECT 1 AS col",
            "async_": False,
            "druid_cluster": None,
        },
    )

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
    data = response.json()

    assert response.status_code == 200
    assert data["catalog_name"] == "warehouse_inmemory"
    assert data["engine_name"] == "duckdb_inmemory"
    assert data["engine_version"] == "0.7.1"
    assert data["submitted_query"] == "SELECT 1 AS col"
    assert data["executed_query"] == "SELECT 1 AS col"
    assert data["scheduled"] == "2021-01-01 00:00:00+00:00"
    assert data["started"] == "2021-01-01 00:00:00+00:00"
    assert data["finished"] == "2021-01-01 00:00:00+00:00"
    assert data["state"] == QueryState.FINISHED.value
    assert data["progress"] == 1.0
    assert len(data["results"]) == 1
    assert data["results"][0]["sql"] == "SELECT 1 AS col"
    assert data["results"][0]["rows"] == [[1]]
    assert data["errors"] == []


@mock.patch("djqs.engine.snowflake.connector")
def test_submit_snowflake_query(
    mock_snowflake_connect,
    client: TestClient,
) -> None:
    """
    Test submitting a Snowflake query
    """
    mock_exec = mock.MagicMock()
    mock_exec.fetchall.return_value = [[1, "a"]]
    mock_cur = mock.MagicMock()
    mock_cur.execute.return_value = mock_exec
    mock_conn = mock.MagicMock()
    mock_conn.cursor.return_value = mock_cur
    mock_snowflake_connect.connect.return_value = mock_conn

    query_create = QueryCreate(
        catalog_name="snowflake_warehouse",
        engine_name="snowflake_test",
        engine_version="7.37",
        submitted_query="SELECT 1 AS int_col, 'a' as str_col",
    )
    payload = json.dumps(asdict(query_create))
    assert payload == json.dumps(
        {
            "catalog_name": "snowflake_warehouse",
            "engine_name": "snowflake_test",
            "engine_version": "7.37",
            "submitted_query": "SELECT 1 AS int_col, 'a' as str_col",
            "async_": False,
            "druid_cluster": None,
        },
    )

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
    data = response.json()

    assert response.status_code == 200
    assert data["catalog_name"] == "snowflake_warehouse"
    assert data["engine_name"] == "snowflake_test"
    assert data["engine_version"] == "7.37"
    assert data["submitted_query"] == "SELECT 1 AS int_col, 'a' as str_col"
    assert data["executed_query"] == "SELECT 1 AS int_col, 'a' as str_col"
    assert data["scheduled"] == "2021-01-01 00:00:00+00:00"
    assert data["started"] == "2021-01-01 00:00:00+00:00"
    assert data["finished"] == "2021-01-01 00:00:00+00:00"
    assert data["state"] == QueryState.FINISHED.value
    assert data["progress"] == 1.0
    assert data["errors"] == []


@mock.patch("djqs.engine.bigquery")
def test_submit_bigquery_query(
    mock_bigquery_module,
    client: TestClient,
) -> None:
    """
    Test submitting a BigQuery query
    """
    mock_row = mock.MagicMock()
    mock_row.values.return_value = (1, "a")

    mock_result = mock.MagicMock()
    mock_result.__iter__ = mock.MagicMock(return_value=iter([mock_row]))

    mock_query_job = mock.MagicMock()
    mock_query_job.result.return_value = mock_result

    mock_bq_client = mock.MagicMock()
    mock_bq_client.query.return_value = mock_query_job

    mock_bigquery_module.Client.return_value = mock_bq_client

    query_create = QueryCreate(
        catalog_name="bigquery_warehouse",
        engine_name="bigquery_test",
        engine_version="2.0",
        submitted_query="SELECT 1 AS int_col, 'a' as str_col",
    )
    payload = json.dumps(asdict(query_create))
    assert payload == json.dumps(
        {
            "catalog_name": "bigquery_warehouse",
            "engine_name": "bigquery_test",
            "engine_version": "2.0",
            "submitted_query": "SELECT 1 AS int_col, 'a' as str_col",
            "async_": False,
            "druid_cluster": None,
        },
    )

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
    data = response.json()

    assert response.status_code == 200
    assert data["catalog_name"] == "bigquery_warehouse"
    assert data["engine_name"] == "bigquery_test"
    assert data["engine_version"] == "2.0"
    assert data["submitted_query"] == "SELECT 1 AS int_col, 'a' as str_col"
    assert data["executed_query"] == "SELECT 1 AS int_col, 'a' as str_col"
    assert data["scheduled"] == "2021-01-01 00:00:00+00:00"
    assert data["started"] == "2021-01-01 00:00:00+00:00"
    assert data["finished"] == "2021-01-01 00:00:00+00:00"
    assert data["state"] == QueryState.FINISHED.value
    assert data["progress"] == 1.0
    assert data["errors"] == []

    # Verify BigQuery client was created with correct project from extra_params
    mock_bigquery_module.Client.assert_called_once_with(project="test-project")
    mock_bq_client.query.assert_called_once_with(
        "SELECT 1 AS int_col, 'a' as str_col",
    )


@mock.patch("djqs.engine.bigquery")
def test_submit_bigquery_query_with_credentials_path(
    mock_bigquery_module,
    client: TestClient,
) -> None:
    """
    Test BigQuery query using credentials_path from extra_params.
    """
    mock_row = mock.MagicMock()
    mock_row.values.return_value = (42,)

    mock_result = mock.MagicMock()
    mock_result.__iter__ = mock.MagicMock(return_value=iter([mock_row]))

    mock_query_job = mock.MagicMock()
    mock_query_job.result.return_value = mock_result

    mock_bq_client = mock.MagicMock()
    mock_bq_client.query.return_value = mock_query_job

    mock_bigquery_module.Client.return_value = mock_bq_client

    mock_credentials = mock.MagicMock()

    settings = get_settings()
    bq_engine = settings.find_engine("bigquery_test", "2.0")
    original_extra_params = bq_engine.extra_params.copy()
    bq_engine.extra_params["credentials_path"] = "/path/to/creds.json"

    try:
        mock_sa_module = mock.MagicMock()
        mock_sa_module.Credentials.from_service_account_file.return_value = (
            mock_credentials
        )

        with mock.patch.dict(
            "sys.modules",
            {
                "google.oauth2": mock.MagicMock(service_account=mock_sa_module),
                "google.oauth2.service_account": mock_sa_module,
            },
        ):
            query_create = QueryCreate(
                catalog_name="bigquery_warehouse",
                engine_name="bigquery_test",
                engine_version="2.0",
                submitted_query="SELECT 42",
            )
            payload = json.dumps(asdict(query_create))

            with freeze_time("2021-01-01T00:00:00Z"):
                response = client.post(
                    "/queries/",
                    data=payload,
                    headers={
                        "Content-Type": "application/json",
                        "Accept": "application/json",
                    },
                )
            data = response.json()

            assert response.status_code == 200
            assert data["state"] == QueryState.FINISHED.value
            assert data["results"][0]["rows"] == [[42]]

            mock_sa_module.Credentials.from_service_account_file.assert_called_once_with(
                "/path/to/creds.json",
            )
            mock_bigquery_module.Client.assert_called_once_with(
                project="test-project",
                credentials=mock_credentials,
            )
    finally:
        bq_engine.extra_params = original_extra_params


@mock.patch("djqs.engine.bigquery")
def test_submit_bigquery_query_with_location(
    mock_bigquery_module,
    client: TestClient,
) -> None:
    """
    Test BigQuery query passes location to client when configured.
    """
    mock_row = mock.MagicMock()
    mock_row.values.return_value = (1,)

    mock_result = mock.MagicMock()
    mock_result.__iter__ = mock.MagicMock(return_value=iter([mock_row]))

    mock_query_job = mock.MagicMock()
    mock_query_job.result.return_value = mock_result

    mock_bq_client = mock.MagicMock()
    mock_bq_client.query.return_value = mock_query_job

    mock_bigquery_module.Client.return_value = mock_bq_client

    settings = get_settings()
    bq_engine = settings.find_engine("bigquery_test", "2.0")
    original_extra_params = bq_engine.extra_params.copy()
    bq_engine.extra_params["location"] = "EU"

    try:
        query_create = QueryCreate(
            catalog_name="bigquery_warehouse",
            engine_name="bigquery_test",
            engine_version="2.0",
            submitted_query="SELECT 1",
        )
        payload = json.dumps(asdict(query_create))

        with freeze_time("2021-01-01T00:00:00Z"):
            response = client.post(
                "/queries/",
                data=payload,
                headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
            )
        data = response.json()

        assert response.status_code == 200
        assert data["state"] == QueryState.FINISHED.value

        mock_bigquery_module.Client.assert_called_once_with(
            project="test-project",
            location="EU",
        )
    finally:
        bq_engine.extra_params = original_extra_params


@mock.patch("djqs.engine.bigquery")
def test_submit_bigquery_query_with_env_credentials(
    mock_bigquery_module,
    client: TestClient,
) -> None:
    """
    Test BigQuery query uses ADC when no credentials_path in extra_params.

    When GOOGLE_APPLICATION_CREDENTIALS is set but credentials_path is not in
    extra_params, bigquery.Client() picks up ADC automatically — no explicit
    service_account loading.
    """
    mock_row = mock.MagicMock()
    mock_row.values.return_value = (1,)

    mock_result = mock.MagicMock()
    mock_result.__iter__ = mock.MagicMock(return_value=iter([mock_row]))

    mock_query_job = mock.MagicMock()
    mock_query_job.result.return_value = mock_result

    mock_bq_client = mock.MagicMock()
    mock_bq_client.query.return_value = mock_query_job

    mock_bigquery_module.Client.return_value = mock_bq_client

    with mock.patch.dict(
        os.environ,
        {"GOOGLE_APPLICATION_CREDENTIALS": "/env/path/creds.json"},
    ):
        query_create = QueryCreate(
            catalog_name="bigquery_warehouse",
            engine_name="bigquery_test",
            engine_version="2.0",
            submitted_query="SELECT 1",
        )
        payload = json.dumps(asdict(query_create))

        with freeze_time("2021-01-01T00:00:00Z"):
            response = client.post(
                "/queries/",
                data=payload,
                headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
            )
        data = response.json()

        assert response.status_code == 200
        assert data["state"] == QueryState.FINISHED.value

        # No explicit credentials passed — ADC handles it via env var
        mock_bigquery_module.Client.assert_called_once_with(
            project="test-project",
        )


@mock.patch("djqs.engine.bigquery")
def test_submit_bigquery_query_error(
    mock_bigquery_module,
    client: TestClient,
) -> None:
    """
    Test BigQuery query that raises an exception returns FAILED state.
    """
    mock_bq_client = mock.MagicMock()
    mock_bq_client.query.side_effect = Exception("BigQuery error: table not found")

    mock_bigquery_module.Client.return_value = mock_bq_client

    query_create = QueryCreate(
        catalog_name="bigquery_warehouse",
        engine_name="bigquery_test",
        engine_version="2.0",
        submitted_query="SELECT * FROM nonexistent_table",
    )
    payload = json.dumps(asdict(query_create))

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )
    data = response.json()

    assert response.status_code == 200
    assert data["state"] == QueryState.FAILED.value
    assert data["results"] == []
    assert "BigQuery error: table not found" in data["errors"][0]


@mock.patch("djqs.engine.bigquery")
def test_submit_bigquery_query_multiple_rows(
    mock_bigquery_module,
    client: TestClient,
) -> None:
    """
    Test BigQuery query returning multiple rows.
    """
    mock_rows = []
    for val in [(1, "alice"), (2, "bob"), (3, "charlie")]:
        row = mock.MagicMock()
        row.values.return_value = val
        mock_rows.append(row)

    mock_result = mock.MagicMock()
    mock_result.__iter__ = mock.MagicMock(return_value=iter(mock_rows))

    mock_query_job = mock.MagicMock()
    mock_query_job.result.return_value = mock_result

    mock_bq_client = mock.MagicMock()
    mock_bq_client.query.return_value = mock_query_job

    mock_bigquery_module.Client.return_value = mock_bq_client

    query_create = QueryCreate(
        catalog_name="bigquery_warehouse",
        engine_name="bigquery_test",
        engine_version="2.0",
        submitted_query="SELECT id, name FROM users",
    )
    payload = json.dumps(asdict(query_create))

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )
    data = response.json()

    assert response.status_code == 200
    assert data["state"] == QueryState.FINISHED.value
    assert len(data["results"]) == 1
    assert data["results"][0]["rows"] == [[1, "alice"], [2, "bob"], [3, "charlie"]]
    assert data["results"][0]["row_count"] == 3


@mock.patch("djqs.engine.bigquery")
def test_submit_bigquery_query_strips_catalog_prefix(
    mock_bigquery_module,
    client: TestClient,
) -> None:
    """
    Test that BigQuery queries strip the catalog name prefix from table references.

    DJ generates SQL like ``catalog.dataset.table`` but BigQuery interprets that as
    ``project.dataset.table``. Since the client already has the project configured,
    we strip the catalog prefix so BigQuery receives ``dataset.table``.
    """
    mock_row = mock.MagicMock()
    mock_row.values.return_value = (100,)

    mock_result = mock.MagicMock()
    mock_result.__iter__ = mock.MagicMock(return_value=iter([mock_row]))

    mock_query_job = mock.MagicMock()
    mock_query_job.result.return_value = mock_result

    mock_bq_client = mock.MagicMock()
    mock_bq_client.query.return_value = mock_query_job

    mock_bigquery_module.Client.return_value = mock_bq_client

    query_create = QueryCreate(
        catalog_name="bigquery_warehouse",
        engine_name="bigquery_test",
        engine_version="2.0",
        submitted_query=(
            "SELECT COUNT(*) FROM bigquery_warehouse.serving.sales_bookings t1"
        ),
    )
    payload = json.dumps(asdict(query_create))

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )
    data = response.json()

    assert response.status_code == 200
    assert data["state"] == QueryState.FINISHED.value
    assert data["results"][0]["rows"] == [[100]]

    # Verify the catalog prefix was stripped before sending to BigQuery
    mock_bq_client.query.assert_called_once_with(
        "SELECT COUNT(*) FROM serving.sales_bookings t1",
    )


@mock.patch("djqs.engine.bigquery")
def test_submit_bigquery_query_no_catalog_name(
    mock_bigquery_module,
    client: TestClient,
) -> None:
    """
    Test BigQuery query without a catalog name skips prefix stripping.
    """
    mock_row = mock.MagicMock()
    mock_row.values.return_value = (1,)

    mock_result = mock.MagicMock()
    mock_result.__iter__ = mock.MagicMock(return_value=iter([mock_row]))

    mock_query_job = mock.MagicMock()
    mock_query_job.result.return_value = mock_result

    mock_bq_client = mock.MagicMock()
    mock_bq_client.query.return_value = mock_query_job

    mock_bigquery_module.Client.return_value = mock_bq_client

    from djqs.engine import run_bigquery_query

    query_obj = Query(
        catalog_name="",
        engine_name="bigquery_test",
        engine_version="2.0",
        submitted_query="SELECT 1 FROM serving.table",
    )
    result = run_bigquery_query(query_obj, mock_bq_client)

    # SQL should be unchanged since catalog_name is empty
    mock_bq_client.query.assert_called_with("SELECT 1 FROM serving.table")
    assert len(result) == 1


@mock.patch("djqs.engine.bigquery")
def test_submit_bigquery_query_empty_result(
    mock_bigquery_module,
    client: TestClient,
) -> None:
    """
    Test BigQuery query returning no rows.
    """
    mock_result = mock.MagicMock()
    mock_result.__iter__ = mock.MagicMock(return_value=iter([]))

    mock_query_job = mock.MagicMock()
    mock_query_job.result.return_value = mock_result

    mock_bq_client = mock.MagicMock()
    mock_bq_client.query.return_value = mock_query_job

    mock_bigquery_module.Client.return_value = mock_bq_client

    query_create = QueryCreate(
        catalog_name="bigquery_warehouse",
        engine_name="bigquery_test",
        engine_version="2.0",
        submitted_query="SELECT * FROM empty_table WHERE 1=0",
    )
    payload = json.dumps(asdict(query_create))

    with freeze_time("2021-01-01T00:00:00Z"):
        response = client.post(
            "/queries/",
            data=payload,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )
    data = response.json()

    assert response.status_code == 200
    assert data["state"] == QueryState.FINISHED.value
    assert data["results"][0]["rows"] == []
    assert data["results"][0]["row_count"] == 0
