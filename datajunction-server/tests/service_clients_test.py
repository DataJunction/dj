"""
Tests for ``datajunction_server.service_clients``.
"""

from datetime import date
from unittest.mock import ANY, AsyncMock, MagicMock

import httpx
import pytest
from pytest_mock import MockerFixture
from requests import Request

from datajunction_server.database.engine import Engine
from datajunction_server.errors import (
    DJDoesNotExistException,
    DJQueryServiceClientEntityNotFound,
    DJQueryServiceClientException,
)
from datajunction_server.models.cube_materialization import (
    CubeMaterializationV2Input,
    CubeMetric,
    DruidCubeMaterializationInput,
    MeasureKey,
    NodeNameVersion,
)
from datajunction_server.models.materialization import (
    GenericMaterializationInput,
    MaterializationInfo,
    MaterializationStrategy,
)
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.partition import PartitionBackfill
from datajunction_server.models.preaggregation import CubeBackfillInput
from datajunction_server.models.query import QueryCreate
from datajunction_server.service_clients import (
    QueryServiceClient,
    RequestsSessionWithEndpoint,
)


class TestRequestsSessionWithEndpoint:
    """
    Test using requests session with endpoint.
    """

    example_endpoint = "http://pieservice:7020"

    @pytest.fixture
    def requests_session(self) -> RequestsSessionWithEndpoint:
        """
        Create a requests session.
        """
        return RequestsSessionWithEndpoint(endpoint=self.example_endpoint)

    def test_prepare_request(
        self,
        requests_session: RequestsSessionWithEndpoint,
    ) -> None:
        """
        Test preparing request
        """
        req = Request(
            "GET",
            f"{self.example_endpoint}/pies/?flavor=blueberry",
            data=None,
        )
        prepped = requests_session.prepare_request(req)
        assert prepped.headers["Connection"] == "keep-alive"

    def test_make_requests(
        self,
        mocker: MockerFixture,
        requests_session: RequestsSessionWithEndpoint,
    ):
        """
        Test making requests.
        """
        mock_request = mocker.patch("requests.Session.request")

        requests_session.get("/pies/")
        mock_request.assert_called_with(
            "GET",
            f"{self.example_endpoint}/pies/",
            allow_redirects=True,
        )

        requests_session.post("/pies/", json={"flavor": "blueberry", "diameter": 10})
        mock_request.assert_called_with(
            "POST",
            f"{self.example_endpoint}/pies/",
            data=None,
            json={"flavor": "blueberry", "diameter": 10},
        )


class TestQueryServiceClient:
    """
    Test using the query service client.
    """

    endpoint = "http://queryservice:8001"

    @pytest.mark.asyncio
    async def test_query_service_client_get_columns_for_table(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test the query service client.
        """

        mock_response = MagicMock(status_code=200, text="Unknown")
        mock_request = mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )
        query_service_client = QueryServiceClient(uri=self.endpoint)
        await query_service_client.get_columns_for_table("hive", "test", "pies")
        mock_request.assert_called_with(
            "GET",
            "/table/hive.test.pies/columns/",
            params=None,
        )

        await query_service_client.get_columns_for_table(
            "hive",
            "test",
            "pies",
            engine=Engine(name="spark", version="2.4.4"),
        )
        mock_request.assert_called_with(
            "GET",
            "/table/hive.test.pies/columns/",
            params={"engine": "spark", "engine_version": "2.4.4"},
        )

        # failed request with unknown reason
        mock_response = MagicMock(status_code=400, text="Unknown")
        mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )
        query_service_client = QueryServiceClient(uri=self.endpoint)
        with pytest.raises(DJQueryServiceClientException) as exc_info:
            await query_service_client.get_columns_for_table("hive", "test", "pies")
        assert "Error response from query service" in str(exc_info.value)

        # failed request with table not found
        mock_response = MagicMock(status_code=404, text="Table not found")
        mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )
        with pytest.raises(DJDoesNotExistException) as exc_info:
            await query_service_client.get_columns_for_table("hive", "test", "pies")
        assert "Table not found" in str(exc_info.value)

        # no columns returned
        mock_response = MagicMock(
            status_code=200,
            json=MagicMock(return_value={"columns": []}),
        )
        mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )
        with pytest.raises(DJDoesNotExistException) as exc_info:
            await query_service_client.get_columns_for_table("hive", "test", "pies")
        assert "No columns found" in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_query_service_client_create_view(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Successful DDL submission goes to /ddl/execute and returns when status=SUCCESS.
        """

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "status": "SUCCESS",
            "message": "View foo created",
            "errors": [],
        }

        mock_request = mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        query_create = QueryCreate(
            catalog_name="default",
            engine_name="postgres",
            engine_version="15.2",
            submitted_query="CREATE OR REPLACE VIEW foo SELECT 1 as num",
            async_=False,
        )
        await query_service_client.create_view(
            view_name="foo",
            query_create=query_create,
        )

        mock_request.assert_called_with(
            "POST",
            "/ddl/execute",
            json={
                "submitted_query": "CREATE OR REPLACE VIEW foo SELECT 1 as num",
                "catalog_name": "default",
                "engine_name": "postgres",
                "engine_version": "15.2",
            },
        )

    @pytest.mark.asyncio
    async def test_query_service_client_create_view_http_error(
        self,
        mocker: MockerFixture,
    ) -> None:
        """A non-200 HTTP response raises DJQueryServiceClientException."""

        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal server error"
        mock_request = mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        query_create = QueryCreate(
            catalog_name="default",
            engine_name="postgres",
            engine_version="15.2",
            submitted_query="CREATE OR REPLACE VIEW foo SELECT 1 as num",
            async_=False,
        )

        with pytest.raises(DJQueryServiceClientException) as exc_info:
            await query_service_client.create_view(
                view_name="foo",
                query_create=query_create,
            )
        assert "Error response from query service: Internal server error" in str(
            exc_info.value,
        )

        mock_request.assert_called_with(
            "POST",
            "/ddl/execute",
            json={
                "submitted_query": "CREATE OR REPLACE VIEW foo SELECT 1 as num",
                "catalog_name": "default",
                "engine_name": "postgres",
                "engine_version": "15.2",
            },
        )

    @pytest.mark.asyncio
    async def test_query_service_client_create_view_ddl_failure_status(
        self,
        mocker: MockerFixture,
    ) -> None:
        """A 200 response with status!=SUCCESS raises with the upstream error list."""

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "status": "FAILED",
            "message": "Schema does not exist",
            "errors": ["dj_views.foo not found", "permission denied"],
        }
        mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        query_create = QueryCreate(
            catalog_name="default",
            engine_name="postgres",
            engine_version="15.2",
            submitted_query="CREATE OR REPLACE VIEW foo SELECT 1 as num",
            async_=False,
        )

        with pytest.raises(DJQueryServiceClientException) as exc_info:
            await query_service_client.create_view(
                view_name="foo",
                query_create=query_create,
            )
        assert (
            "View 'foo' creation failed: dj_views.foo not found; permission denied"
            in str(exc_info.value)
        )

    @pytest.mark.asyncio
    async def test_query_service_client_submit_query(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test submitting a query to a query service client.
        """

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "catalog_name": "public",
            "engine_name": "postgres",
            "engine_version": "15.2",
            "id": "ef209eef-c31a-4089-aae6-833259a08e22",
            "submitted_query": "SELECT 1 as num",
            "executed_query": "SELECT 1 as num",
            "scheduled": "2023-01-01T00:00:00.000000",
            "started": "2023-01-01T00:00:00.000000",
            "finished": "2023-01-01T00:00:00.000001",
            "state": "FINISHED",
            "progress": 1,
            "results": [
                {
                    "sql": "SELECT 1 as num",
                    "columns": [{"name": "num", "type": "STR"}],
                    "rows": [[1]],
                    "row_count": 1,
                },
            ],
            "next": None,
            "previous": None,
            "errors": [],
        }

        mock_request = mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        query_create = QueryCreate(
            catalog_name="default",
            engine_name="postgres",
            engine_version="15.2",
            submitted_query="SELECT 1",
            async_=False,
        )
        await query_service_client.submit_query(
            query_create,
        )

        mock_request.assert_called_with(
            "POST",
            "/queries/",
            headers={"accept": "application/json"},
            json={
                "catalog_name": "default",
                "engine_name": "postgres",
                "engine_version": "15.2",
                "submitted_query": "SELECT 1",
                "async_": False,
                "druid_cluster": None,
            },
        )

    @pytest.mark.asyncio
    async def test_submit_query_forwards_full_cache_policy(
        self,
        mocker: MockerFixture,
    ) -> None:
        """Only Cache-Control is propagated; request credentials stay local."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "catalog_name": "public",
            "engine_name": "postgres",
            "engine_version": "15.2",
            "id": "ef209eef-c31a-4089-aae6-833259a08e22",
            "submitted_query": "SELECT 1",
            "executed_query": "SELECT 1",
            "scheduled": "2023-01-01T00:00:00.000000",
            "started": "2023-01-01T00:00:00.000000",
            "finished": "2023-01-01T00:00:00.000001",
            "state": "FINISHED",
            "progress": 1,
            "results": [],
            "next": None,
            "previous": None,
            "errors": [],
        }
        mock_request = mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )

        client = QueryServiceClient(uri=self.endpoint)
        await client.submit_query(
            QueryCreate(
                catalog_name="default",
                engine_name="postgres",
                engine_version="15.2",
                submitted_query="SELECT 1",
                async_=False,
            ),
            request_headers={
                "X-DJ-User": "alice",
                "Accept-Encoding": "zstd",
                "Cache-Control": "max-age=86400, stale-while-revalidate",
            },
        )
        mock_request.assert_called_with(
            "POST",
            "/queries/",
            headers={
                "accept": "application/json",
                "cache-control": "max-age=86400, stale-while-revalidate",
            },
            json=ANY,
        )

    @pytest.mark.asyncio
    async def test_arequest_retries_retryable_status_codes(
        self,
        mocker: MockerFixture,
    ) -> None:
        """``_arequest`` retries on 429/5xx until success or retries exhausted."""
        flaky = MagicMock(status_code=503, text="busy")
        ok = MagicMock(status_code=200, json=MagicMock(return_value={"columns": []}))
        # Skip the backoff sleep so the test is fast.
        mocker.patch(
            "datajunction_server.service_clients.asyncio.sleep",
            AsyncMock(),
        )
        mock_request = mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(side_effect=[flaky, flaky, ok]),
        )

        client = QueryServiceClient(uri=self.endpoint, retries=3)
        # 200 with an empty columns list raises DJDoesNotExistException —
        # we just want to confirm the retry path was taken.
        with pytest.raises(DJDoesNotExistException):
            await client.get_columns_for_table("hive", "test", "pies")
        assert mock_request.call_count == 3

    @pytest.mark.asyncio
    async def test_aclose_releases_async_client(
        self,
        mocker: MockerFixture,
    ) -> None:
        """``aclose`` closes the underlying httpx client and clears the handle."""
        mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(
                return_value=MagicMock(
                    status_code=200,
                    json=MagicMock(
                        return_value={
                            "columns": [{"name": "x", "type": "INT"}],
                        },
                    ),
                ),
            ),
        )
        aclose_mock = mocker.patch.object(httpx.AsyncClient, "aclose", AsyncMock())

        client = QueryServiceClient(uri=self.endpoint)
        # Force lazy creation of the underlying httpx.AsyncClient.
        await client.get_columns_for_table("hive", "test", "pies")
        assert client._async_client is not None

        await client.aclose()
        aclose_mock.assert_awaited_once()
        assert client._async_client is None

        # Idempotent: a second call is a no-op.
        await client.aclose()
        aclose_mock.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_init_accepts_default_headers_auth_and_transport(
        self,
        mocker: MockerFixture,
    ) -> None:
        """``QueryServiceClient.__init__`` exposes ``default_headers``,
        ``auth``, and ``transport`` for subclasses (e.g. internal forks that
        inject service-to-service auth via mTLS + a session-level token)."""
        sentinel_transport = httpx.AsyncHTTPTransport()
        sentinel_auth = httpx.BasicAuth("user", "pass")

        client = QueryServiceClient(
            uri=self.endpoint,
            default_headers={"x-forwarded-authentication": "tok"},
            auth=sentinel_auth,
            transport=sentinel_transport,
        )
        async_client = client._get_async_client()

        # The kwargs were threaded through to the underlying httpx.AsyncClient.
        assert async_client.headers["x-forwarded-authentication"] == "tok"
        assert async_client.auth is sentinel_auth
        assert async_client._transport is sentinel_transport
        assert str(async_client.base_url) == self.endpoint

    @pytest.mark.asyncio
    async def test_query_service_client_get_query(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test getting a previously submitted query from a query service client.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "catalog_name": "public",
            "engine_name": "postgres",
            "engine_version": "15.2",
            "id": "ef209eef-c31a-4089-aae6-833259a08e22",
            "submitted_query": "SELECT 1 as num",
            "executed_query": "SELECT 1 as num",
            "scheduled": "2023-01-01T00:00:00.000000",
            "started": "2023-01-01T00:00:00.000000",
            "finished": "2023-01-01T00:00:00.000001",
            "state": "FINISHED",
            "progress": 1,
            "results": [
                {
                    "sql": "SELECT 1 as num",
                    "columns": [{"name": "num", "type": "STR"}],
                    "rows": [[1]],
                    "row_count": 1,
                },
            ],
            "next": None,
            "previous": None,
            "errors": [],
            "database_id": 1,  # Will be deprecated soon in favor of catalog
        }

        mock_request = mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        await query_service_client.get_query(
            "ef209eef-c31a-4089-aae6-833259a08e22",
        )

        mock_request.assert_called_with(
            "GET",
            "/queries/ef209eef-c31a-4089-aae6-833259a08e22/",
        )

    def test_query_service_client_materialize(self, mocker: MockerFixture) -> None:
        """
        Test materialize from a query service client.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "urls": ["http://fake.url/job"],
            "output_tables": ["common.a", "common.b"],
        }

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        query_service_client.materialize(
            GenericMaterializationInput(
                name="default",
                job="SparkSqlMaterializationJob",
                strategy=MaterializationStrategy.FULL,
                node_name="default.hard_hat",
                node_version="v1",
                node_type=NodeType.DIMENSION,
                schedule="0 * * * *",
                query="",
                spark_conf={},
                upstream_tables=["default.hard_hats"],
                partitions=[],
                columns=[],
            ),
        )

        mock_request.assert_called_with(
            "/materialization/",
            json={
                "name": "default",
                "job": "SparkSqlMaterializationJob",
                "strategy": "full",
                "node_name": "default.hard_hat",
                "node_version": "v1",
                "node_type": "dimension",
                "partitions": [],
                "query": "",
                "schedule": "0 * * * *",
                "spark_conf": {},
                "upstream_tables": ["default.hard_hats"],
                "columns": [],
                "lookback_window": "1 DAY",
            },
            headers=ANY,
        )

    def test_query_service_client_deactivate_materialization(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test deactivate materialization from a query service client.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "urls": ["http://fake.url/job"],
            "output_tables": ["common.a", "common.b"],
        }

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.delete",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        query_service_client.deactivate_materialization(
            node_name="default.hard_hat",
            materialization_name="default",
        )

        mock_request.assert_called_with(
            "/materialization/default.hard_hat/default/",
            headers=ANY,
            json={},
        )

    @pytest.mark.asyncio
    async def test_query_service_client_raising_error(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test handling an error response from the query service client
        """
        mock_400_response = MagicMock()
        mock_400_response.status_code = 400
        mock_400_response.text = "Bad request error"

        mock_404_response = MagicMock()
        mock_404_response.status_code = 404
        mock_404_response.text = "Query not found"

        query_service_client = QueryServiceClient(uri=self.endpoint)

        mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_400_response),
        )
        with pytest.raises(DJQueryServiceClientException) as exc_info:
            await query_service_client.get_query(
                "ef209eef-c31a-4089-aae6-833259a08e22",
            )
        assert "Bad request error" in str(exc_info.value)

        mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_404_response),
        )
        with pytest.raises(DJQueryServiceClientEntityNotFound) as exc_info:
            await query_service_client.get_query(
                "ef209eef-c31a-4089-aae6-833259a08e22",
            )
        assert "Query not found" in str(exc_info.value)

        query_create = QueryCreate(
            catalog_name="hive",
            engine_name="postgres",
            engine_version="15.2",
            submitted_query="SELECT 1",
            async_=False,
        )

        mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_400_response),
        )
        with pytest.raises(DJQueryServiceClientException) as exc_info:
            await query_service_client.submit_query(
                query_create,
            )
        assert "Bad request error" in str(exc_info.value)

    def test_materialize(self, mocker: MockerFixture) -> None:
        """
        Test get materialization urls for a given node materialization
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "urls": ["http://fake.url/job"],
            "output_tables": ["common.a", "common.b"],
        }

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        response = query_service_client.materialize(
            GenericMaterializationInput(
                name="default",
                job="SparkSqlMaterializationJob",
                strategy=MaterializationStrategy.FULL,
                node_name="default.hard_hat",
                node_version="v1",
                node_type=NodeType.DIMENSION,
                schedule="0 * * * *",
                query="",
                spark_conf={},
                upstream_tables=["default.hard_hats"],
                partitions=[],
                columns=[],
            ),
        )
        mock_request.assert_called_with(
            "/materialization/",
            json={
                "name": "default",
                "job": "SparkSqlMaterializationJob",
                "lookback_window": "1 DAY",
                "strategy": "full",
                "node_name": "default.hard_hat",
                "node_version": "v1",
                "node_type": "dimension",
                "schedule": "0 * * * *",
                "query": "",
                "upstream_tables": ["default.hard_hats"],
                "spark_conf": {},
                "partitions": [],
                "columns": [],
            },
            headers=ANY,
        )
        assert response == MaterializationInfo(
            urls=["http://fake.url/job"],
            output_tables=["common.a", "common.b"],
        )

    def test_get_materialization_info(self, mocker: MockerFixture) -> None:
        """
        Test get materialization urls for a given node materialization
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "urls": ["http://fake.url/job"],
            "output_tables": ["common.a", "common.b"],
        }

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.get",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        response = query_service_client.get_materialization_info(
            node_name="default.hard_hat",
            node_version="v3.1",
            node_type=NodeType.DIMENSION,
            materialization_name="default",
        )
        mock_request.assert_called_with(
            "/materialization/default.hard_hat/v3.1/default/?node_type=dimension",
            timeout=3,
            headers=ANY,
        )
        assert response == MaterializationInfo(
            urls=["http://fake.url/job"],
            output_tables=["common.a", "common.b"],
        )

    def test_get_materialization_info_error(self, mocker: MockerFixture) -> None:
        """
        Test get materialization info with errors
        """
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.json.return_value = {"message": "An error has occurred"}

        mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.get",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        response = query_service_client.get_materialization_info(
            node_name="default.hard_hat",
            node_version="v3.1",
            node_type=NodeType.DIMENSION,
            materialization_name="default",
        )
        assert response == MaterializationInfo(
            urls=[],
            output_tables=[],
        )

    def test_run_backfill(self, mocker: MockerFixture) -> None:
        """
        Test running backfill on temporal partitions and categorical partitions
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "urls": ["http://fake.url/job"],
            "output_tables": [],
        }

        mocked_call = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        response = query_service_client.run_backfill(
            node_name="default.hard_hat",
            node_version="v1",
            node_type=NodeType.DIMENSION,
            partitions=[
                PartitionBackfill(
                    column_name="hire_date",
                    range=["20230101", "20230201"],
                ),
            ],
            materialization_name="default",
        )
        assert response == MaterializationInfo(
            urls=["http://fake.url/job"],
            output_tables=[],
        )
        mocked_call.assert_called_with(
            "/materialization/run/default.hard_hat/default/?node_version=v1&node_type=dimension",
            json=[
                {
                    "column_name": "hire_date",
                    "range": ["20230101", "20230201"],
                    "values": None,
                },
            ],
            timeout=20,
            headers=ANY,
        )

        mocked_call.reset_mock()

        query_service_client = QueryServiceClient(uri=self.endpoint)
        response = query_service_client.run_backfill(
            node_name="default.hard_hat",
            node_version="v1",
            node_type=NodeType.DIMENSION,
            partitions=[
                PartitionBackfill(
                    column_name="hire_date",
                    range=["20230101", "20230201"],
                ),
                PartitionBackfill(
                    column_name="state",
                    values=["CA", "DE"],
                ),
            ],
            materialization_name="default",
        )
        assert response == MaterializationInfo(
            urls=["http://fake.url/job"],
            output_tables=[],
        )
        mocked_call.assert_called_with(
            "/materialization/run/default.hard_hat/default/?node_version=v1&node_type=dimension",
            json=[
                {
                    "column_name": "hire_date",
                    "range": ["20230101", "20230201"],
                    "values": None,
                },
                {
                    "column_name": "state",
                    "range": None,
                    "values": ["CA", "DE"],
                },
            ],
            timeout=20,
            headers=ANY,
        )

    def test_materialize_cube(self, mocker: MockerFixture) -> None:
        """
        Test materialize cube via query service client
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "urls": ["http://fake.url/job"],
            "output_tables": ["common.a", "common.b"],
        }

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        materialization_input = DruidCubeMaterializationInput(
            name="default",
            strategy=MaterializationStrategy.INCREMENTAL_TIME,
            schedule="@daily",
            job="DruidCubeMaterialization",
            cube=NodeNameVersion(name="default.repairs_cube", version="v1.0"),
            dimensions=["default.hard_hat.first_name", "default.hard_hat.last_name"],
            metrics=[
                CubeMetric(
                    metric=NodeNameVersion(
                        name="default.num_repair_orders",
                        version="v1.0",
                        display_name=None,
                    ),
                    required_measures=[
                        MeasureKey(
                            node=NodeNameVersion(
                                name="default.repair_orders",
                                version="v1.0",
                            ),
                            measure_name="count",
                        ),
                    ],
                    derived_expression="SELECT SUM(count) FROM default.repair_orders",
                    metric_expression="SUM(count)",
                ),
                CubeMetric(
                    metric=NodeNameVersion(
                        name="default.avg_repair_price",
                        version="v1.0",
                        display_name=None,
                    ),
                    required_measures=[
                        MeasureKey(
                            node=NodeNameVersion(
                                name="default.repair_orders",
                                version="v1.0",
                            ),
                            measure_name="sum_price_123abc",
                        ),
                    ],
                    derived_expression="SELECT SUM(sum_price_123abc) FROM default.repair_orders",
                    metric_expression="SUM(sum_price_123abc)",
                ),
            ],
            measures_materializations=[],
            combiners=[],
        )
        response = query_service_client.materialize_cube(materialization_input)
        mock_request.assert_called_with(
            "/cubes/materialize",
            json=materialization_input.model_dump(),
            timeout=20,
            headers=ANY,
        )
        assert response == MaterializationInfo(
            urls=["http://fake.url/job"],
            output_tables=["common.a", "common.b"],
        )

    def test_materialize_cube_rejected(self, mocker: MockerFixture) -> None:
        """
        A refused cube materialization push raises with the status and body.
        """
        mock_response = MagicMock()
        mock_response.status_code = 403
        mock_response.text = "Run `scheduler auth allow-jenkins-push-as-me` first"
        mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        materialization_input = DruidCubeMaterializationInput(
            name="default",
            strategy=MaterializationStrategy.INCREMENTAL_TIME,
            schedule="@daily",
            job="DruidCubeMaterialization",
            cube=NodeNameVersion(name="default.repairs_cube", version="v1.0"),
            dimensions=[],
            metrics=[],
            measures_materializations=[],
            combiners=[],
        )
        with pytest.raises(DJQueryServiceClientException) as exc_info:
            query_service_client.materialize_cube(materialization_input)
        assert exc_info.value.message == (
            "Query service rejected cube materialization for "
            "'default.repairs_cube' (status=403): "
            "Run `scheduler auth allow-jenkins-push-as-me` first"
        )
        assert exc_info.value.http_status_code == 502

    def test_materialize_preagg(self, mocker: MockerFixture) -> None:
        """
        Test materialize_preagg via query service client.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "workflow_url": "http://fake.url/workflow/123",
            "status": "SCHEDULED",
            "output_tables": ["common.preagg_table"],
        }

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        # Create a mock materialization input
        mock_input = MagicMock()
        mock_input.preagg_id = 123
        mock_input.output_table = "common.preagg_table"
        mock_input.model_dump.return_value = {
            "preagg_id": 123,
            "output_table": "common.preagg_table",
            "query": "SELECT * FROM test",
            "schedule": "0 * * * *",
        }

        query_service_client = QueryServiceClient(uri=self.endpoint)
        response = query_service_client.materialize_preagg(mock_input)

        mock_request.assert_called_with(
            "/preaggs/materialize",
            json={
                "preagg_id": 123,
                "output_table": "common.preagg_table",
                "query": "SELECT * FROM test",
                "schedule": "0 * * * *",
            },
            headers=ANY,
            timeout=30,
        )
        assert response == {
            "workflow_url": "http://fake.url/workflow/123",
            "status": "SCHEDULED",
            "output_tables": ["common.preagg_table"],
        }

    def test_materialize_preagg_with_error(self, mocker: MockerFixture) -> None:
        """
        Test materialize_preagg error handling.
        """
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal server error"

        mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        mock_input = MagicMock()
        mock_input.preagg_id = 123
        mock_input.output_table = "common.preagg_table"
        mock_input.model_dump.return_value = {"preagg_id": 123}

        query_service_client = QueryServiceClient(uri=self.endpoint)
        with pytest.raises(DJQueryServiceClientException) as exc_info:
            query_service_client.materialize_preagg(mock_input)
        assert "Query service rejected pre-agg materialization" in str(exc_info.value)
        assert "Internal server error" in str(exc_info.value)

    def test_deactivate_preagg_workflow(self, mocker: MockerFixture) -> None:
        """
        Test deactivate_preagg_workflow via query service client.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.text = '{"status": "DEACTIVATED"}'
        mock_response.json.return_value = {"status": "DEACTIVATED"}

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.delete",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        response = query_service_client.deactivate_preagg_workflow(
            output_table="test_preagg_table",
        )

        mock_request.assert_called_with(
            "/preaggs/test_preagg_table/workflow",
            headers=ANY,
            timeout=20,
        )
        assert response == {"status": "DEACTIVATED"}

    def test_deactivate_preagg_workflow_empty_response(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test deactivate_preagg_workflow with empty response body (204).
        """
        mock_response = MagicMock()
        mock_response.status_code = 204
        mock_response.text = ""

        mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.delete",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        response = query_service_client.deactivate_preagg_workflow(
            output_table="another_preagg_table",
        )

        assert response == {}

    def test_deactivate_preagg_workflow_with_error(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test deactivate_preagg_workflow error handling.
        """
        mock_response = MagicMock()
        mock_response.status_code = 404
        mock_response.text = "Workflow not found"

        mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.delete",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        with pytest.raises(Exception) as exc_info:
            query_service_client.deactivate_preagg_workflow(
                output_table="nonexistent_preagg",
            )
        assert "Query service error" in str(exc_info.value)

    def test_deactivate_workflows_success(self, mocker: MockerFixture) -> None:
        """Test deactivate_workflows sends POST with workflow names."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.text = '{"deactivated": 2}'
        mock_response.json.return_value = {"deactivated": 2}

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        response = query_service_client.deactivate_workflows(
            workflow_names=["wf_one", "wf_two"],
        )

        mock_request.assert_called_with(
            "/workflows/deactivate",
            json={"workflow_names": ["wf_one", "wf_two"]},
            headers=ANY,
            timeout=20,
        )
        assert response == {"deactivated": 2}

    def test_deactivate_workflows_failure(self, mocker: MockerFixture) -> None:
        """Test deactivate_workflows returns failure on non-200 status."""
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal Server Error"

        mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        response = query_service_client.deactivate_workflows(
            workflow_names=["bad_wf"],
        )

        assert response["status"] == "failed"
        assert "Internal Server Error" in response["message"]

    def test_run_preagg_backfill(self, mocker: MockerFixture) -> None:
        """
        Test run_preagg_backfill via query service client.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "job_url": "http://fake.url/job/backfill/123",
            "status": "RUNNING",
        }

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        mock_input = MagicMock()
        mock_input.preagg_id = 123
        mock_input.model_dump.return_value = {
            "preagg_id": 123,
            "partitions": [{"column_name": "date", "range": ["20230101", "20230201"]}],
        }

        query_service_client = QueryServiceClient(uri=self.endpoint)
        response = query_service_client.run_preagg_backfill(mock_input)

        mock_request.assert_called_with(
            "/preaggs/backfill",
            json={
                "preagg_id": 123,
                "partitions": [
                    {"column_name": "date", "range": ["20230101", "20230201"]},
                ],
            },
            headers=ANY,
            timeout=30,
        )
        assert response == {
            "job_url": "http://fake.url/job/backfill/123",
            "status": "RUNNING",
        }

    def test_run_preagg_backfill_with_error(self, mocker: MockerFixture) -> None:
        """
        Test run_preagg_backfill error handling.
        """
        mock_response = MagicMock()
        mock_response.status_code = 400
        mock_response.text = "Invalid partition range"

        mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        mock_input = MagicMock()
        mock_input.preagg_id = 123
        mock_input.model_dump.return_value = {"preagg_id": 123}

        query_service_client = QueryServiceClient(uri=self.endpoint)
        with pytest.raises(Exception) as exc_info:
            query_service_client.run_preagg_backfill(mock_input)
        assert "Query service error" in str(exc_info.value)

    def test_materialize_cube_v2_success(self, mocker: MockerFixture) -> None:
        """
        Test successful v2 cube materialization.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "urls": ["http://workflow1"],
            "output_tables": ["druid_ds"],
            "status": "created",
        }

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        input_data = CubeMaterializationV2Input(
            cube_name="test.cube",
            cube_version="v1",
            preagg_tables=[],
            combined_sql="SELECT 1",
            combined_columns=[],
            combined_grain=[],
            druid_datasource="test_ds",
            druid_spec={},
            timestamp_column="date_id",
            timestamp_format="yyyyMMdd",
            strategy=MaterializationStrategy.FULL,
            schedule="0 0 * * *",
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        result = query_service_client.materialize_cube_v2(input_data)

        mock_request.assert_called_once()
        assert result.urls == ["http://workflow1"]

    def test_materialize_cube_v2_failure(self, mocker: MockerFixture) -> None:
        """
        Test v2 cube materialization failure raises exception.
        """
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal Server Error"

        mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        input_data = CubeMaterializationV2Input(
            cube_name="test.cube",
            cube_version="v1",
            preagg_tables=[],
            combined_sql="SELECT 1",
            combined_columns=[],
            combined_grain=[],
            druid_datasource="test_ds",
            druid_spec={},
            timestamp_column="date_id",
            timestamp_format="yyyyMMdd",
            strategy=MaterializationStrategy.FULL,
            schedule="0 0 * * *",
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        with pytest.raises(DJQueryServiceClientException) as exc_info:
            query_service_client.materialize_cube_v2(input_data)
        assert "Query service rejected cube materialization" in str(exc_info.value)
        assert "Internal Server Error" in str(exc_info.value)

    def test_deactivate_cube_workflow_success(self, mocker: MockerFixture) -> None:
        """
        Test successful cube workflow deactivation.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.text = '{"status": "deactivated"}'
        mock_response.json.return_value = {"status": "deactivated"}

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.delete",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        result = query_service_client.deactivate_cube_workflow("test.cube")

        mock_request.assert_called_once()
        # Verify URL doesn't have version parameter
        assert mock_request.call_args[0][0] == "/cubes/test.cube/workflow"
        assert result["status"] == "deactivated"

    def test_deactivate_cube_workflow_with_version(self, mocker: MockerFixture) -> None:
        """
        Test cube workflow deactivation with version parameter.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.text = '{"status": "deactivated"}'
        mock_response.json.return_value = {"status": "deactivated"}

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.delete",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        result = query_service_client.deactivate_cube_workflow(
            "test.cube",
            version="v3",
        )

        mock_request.assert_called_once()
        # Verify URL has version parameter
        assert mock_request.call_args[0][0] == "/cubes/test.cube/workflow?version=v3"
        assert result["status"] == "deactivated"

    def test_deactivate_cube_workflow_with_strategy(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        A strategy narrows the deactivation to that strategy's workflows.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.text = '{"status": "paused"}'
        mock_response.json.return_value = {"status": "paused"}
        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.delete",
            return_value=mock_response,
        )

        QueryServiceClient(uri=self.endpoint).deactivate_cube_workflow(
            "test.cube",
            version="v3",
            strategy="full",
        )

        assert (
            mock_request.call_args[0][0]
            == "/cubes/test.cube/workflow?version=v3&strategy=full"
        )

    def test_deactivate_cube_workflow_failure_returns_failed_status(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test cube workflow deactivation failure returns failed status (doesn't raise).
        """
        mock_response = MagicMock()
        mock_response.status_code = 404
        mock_response.text = "Not Found"

        mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.delete",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        result = query_service_client.deactivate_cube_workflow("test.cube")
        # Should NOT raise, should return failed status
        assert result["status"] == "failed"

    def test_run_cube_backfill_success(self, mocker: MockerFixture) -> None:
        """
        Test successful cube backfill.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"job_url": "http://backfill-job"}

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        backfill_input = CubeBackfillInput(
            cube_name="test.cube",
            cube_version="v1.0",
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 31),
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        result = query_service_client.run_cube_backfill(backfill_input)

        mock_request.assert_called_once()
        assert result["job_url"] == "http://backfill-job"

    def test_run_cube_backfill_failure(self, mocker: MockerFixture) -> None:
        """
        Test cube backfill failure raises exception.
        """
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal Server Error"

        mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        backfill_input = CubeBackfillInput(
            cube_name="test.cube",
            cube_version="v1.0",
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 31),
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        with pytest.raises(Exception) as exc_info:
            query_service_client.run_cube_backfill(backfill_input)
        assert "Query service error" in str(exc_info.value)

    def test_refresh_cube_materialization_success(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test successful refresh of cube materializations.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "urls": ["http://workflow1"],
            "output_tables": [],
        }

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        materializations = [
            {
                "name": "druid_cube__incremental_time__date",
                "job": "DruidCubeMaterializationJob",
                "strategy": "incremental_time",
                "schedule": "@daily",
                "cube": {"name": "test.cube", "version": "v1.0"},
            },
        ]

        query_service_client = QueryServiceClient(uri=self.endpoint)
        result = query_service_client.refresh_cube_materialization(
            cube_name="test.cube",
            cube_version="v1.0",
            materializations=materializations,
            request_headers={"Cookie": "session=abc123"},
        )

        mock_request.assert_called_once_with(
            "/cubes/test.cube/refresh-materialization",
            headers=ANY,
            params={"cube_version": "v1.0"},
            json={"materializations": materializations},
        )
        assert result == MaterializationInfo(
            urls=["http://workflow1"],
            output_tables=[],
        )

    def test_refresh_cube_materialization_no_version(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test refresh without specifying a version sends no params.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "urls": [],
            "output_tables": [],
        }

        mock_request = mocker.patch(
            "datajunction_server.service_clients.RequestsSessionWithEndpoint.post",
            return_value=mock_response,
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        query_service_client.refresh_cube_materialization(
            cube_name="test.cube",
        )

        mock_request.assert_called_once_with(
            "/cubes/test.cube/refresh-materialization",
            headers=ANY,
            params={},
            json={},
        )

    @pytest.mark.asyncio
    async def test_get_columns_for_tables_batch_success(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test batch column retrieval for multiple tables.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "catalog1.schema1.table1": {
                "columns": [
                    {"name": "col1", "type": "INT"},
                    {"name": "col2", "type": "STRING"},
                ],
            },
            "catalog1.schema1.table2": {
                "columns": [
                    {"name": "col3", "type": "BIGINT"},
                ],
            },
        }

        mock_request = mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        result = await query_service_client.get_columns_for_tables_batch(
            tables=[
                ("catalog1", "schema1", "table1"),
                ("catalog1", "schema1", "table2"),
            ],
        )

        mock_request.assert_called_once_with(
            "POST",
            "/tables/columns/",
            json=[
                "catalog1.schema1.table1",
                "catalog1.schema1.table2",
            ],
        )

        # Verify results are correctly parsed
        assert len(result) == 2
        assert len(result[("catalog1", "schema1", "table1")]) == 2
        assert result[("catalog1", "schema1", "table1")][0].name == "col1"
        assert len(result[("catalog1", "schema1", "table2")]) == 1

    @pytest.mark.asyncio
    async def test_get_columns_for_tables_batch_with_empty_columns(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test batch column retrieval when some tables have no columns.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "catalog1.schema1.table1": {
                "columns": [
                    {"name": "col1", "type": "INT"},
                ],
            },
            "catalog1.schema1.table2": {
                "columns": [],  # Empty columns
            },
            "catalog1.schema1.table3": {},  # Missing columns key
        }

        mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        result = await query_service_client.get_columns_for_tables_batch(
            tables=[
                ("catalog1", "schema1", "table1"),
                ("catalog1", "schema1", "table2"),
                ("catalog1", "schema1", "table3"),
            ],
        )

        # Table1 should have columns
        assert len(result[("catalog1", "schema1", "table1")]) == 1

        # Table2 and table3 should have empty list and warning should be logged
        assert result[("catalog1", "schema1", "table2")] == []
        assert result[("catalog1", "schema1", "table3")] == []

    @pytest.mark.asyncio
    async def test_get_columns_for_tables_batch_with_error(
        self,
        mocker: MockerFixture,
    ) -> None:
        """
        Test batch column retrieval with error response.
        """
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal server error"

        mocker.patch.object(
            httpx.AsyncClient,
            "request",
            AsyncMock(return_value=mock_response),
        )

        query_service_client = QueryServiceClient(uri=self.endpoint)
        with pytest.raises(DJQueryServiceClientException) as exc_info:
            await query_service_client.get_columns_for_tables_batch(
                tables=[
                    ("catalog1", "schema1", "table1"),
                ],
            )
        assert "Error response from query service" in str(exc_info.value)
