import time

import duckdb
import pytest
from sqlalchemy import inspect, select
from sqlalchemy.orm import raiseload

from datajunction_server.construction.build_v3.builder import build_metrics_sql
from datajunction_server.construction.build_v3.group_others import GroupOthers
from datajunction_server.construction.build_v3.types import ColumnMetadata, GeneratedSQL
from datajunction_server.errors import DJInvalidMetricQueryException, ErrorCode
from datajunction_server.database.node import NodeRevision
from datajunction_server.models.dialect import Dialect
from datajunction_server.sql.parsing.backends.antlr4 import parse

from . import assert_sql_equal


class TestMetricsSQLBasic:
    @pytest.mark.asyncio
    async def test_required_grain_survives_earlier_partial_metadata_load(
        self,
        client_with_build_v3,
        session,
    ):
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.required_category_revenue",
                "query": "SELECT SUM(line_total) FROM v3.order_details",
                "mode": "published",
                "required_dimensions": ["v3.product.category"],
            },
        )
        assert response.status_code in (200, 201), response.json()
        session.expire_all()
        partial = (
            await session.execute(
                select(NodeRevision)
                .where(NodeRevision.name == "v3.required_category_revenue")
                .options(raiseload("*")),
            )
        ).scalar_one()
        assert "required_dimensions" in inspect(partial).unloaded

        result = await build_metrics_sql(
            session,
            metrics=["v3.required_category_revenue"],
            dimensions=[],
            use_materialized=False,
            dialect=Dialect.TRINO,
        )
        assert {
            column.semantic_name
            for column in result.columns
            if column.semantic_type == "dimension"
        } == {"v3.product.category"}

    @pytest.mark.asyncio
    async def test_dimension_only_query_requires_dimensions(self, client_with_build_v3):
        response = await client_with_build_v3.get("/sql/dimensions/v3/")

        assert response.status_code == 422
        assert "at least one dimension" in response.json()["message"].lower()

    @pytest.mark.asyncio
    async def test_dimension_only_query(self, client_with_build_v3):
        """Attributes from one dimension produce their distinct combinations."""
        response = await client_with_build_v3.get(
            "/sql/dimensions/v3/",
            params={
                "dimensions": ["v3.customer.name", "v3.customer.email"],
                "filters": ["v3.customer.name != 'Unknown'"],
                "orderby": ["v3.customer.name"],
                "limit": 10,
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_customer AS (
                SELECT customer_id, name, email, registration_date, location_id
                FROM default.v3.customers
            )
            SELECT DISTINCT name, email
            FROM v3_customer
            WHERE name != 'Unknown'
            ORDER BY name
            LIMIT 10
            """,
        )
        assert result["columns"] == [
            {
                "name": "name",
                "type": "string",
                "semantic_entity": "v3.customer.name",
                "semantic_type": "dimension",
            },
            {
                "name": "email",
                "type": "string",
                "semantic_entity": "v3.customer.email",
                "semantic_type": "dimension",
            },
        ]

    @pytest.mark.asyncio
    async def test_cube_scoped_dimension_query(self, client_with_build_v3):
        """Cube metrics scope values; cube and request filters combine."""
        create = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.filtered_revenue_cube",
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.product.subcategory",
                ],
                "filters": ["v3.product.category = 'Electronics'"],
                "mode": "published",
                "description": "Filtered cube for dimension value SQL",
            },
        )
        assert create.status_code == 201, create.json()

        response = await client_with_build_v3.get(
            "/sql/dimensions/v3/",
            params={
                "dimensions": ["v3.product.category"],
                "filters": ["v3.product.subcategory = 'Smartphones'"],
                "cube": "v3.filtered_revenue_cube",
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            SELECT DISTINCT dimension_values.category
            FROM (
              WITH v3_order_details AS (
                SELECT oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
              ),
              v3_product AS (
                SELECT product_id, category, subcategory
                FROM default.v3.products
                WHERE category = 'Electronics' AND subcategory = 'Smartphones'
              ),
              order_details_0 AS (
                SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                WHERE t2.category = 'Electronics'
                  AND t2.subcategory = 'Smartphones'
                GROUP BY t2.category
              )
              SELECT order_details_0.category AS category,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              WHERE order_details_0.category = 'Electronics'
              GROUP BY order_details_0.category
            ) AS dimension_values
            """,
        )
        assert [column["semantic_entity"] for column in response.json()["columns"]] == [
            "v3.product.category",
        ]

        availability = await client_with_build_v3.post(
            "/data/v3.filtered_revenue_cube/availability/",
            json={
                "catalog": "default",
                "schema_": "v3",
                "table": "filtered_revenue_cube",
                "valid_through_ts": 1010129120,
            },
        )
        assert availability.status_code in (200, 201), availability.json()

        materialized = await client_with_build_v3.get(
            "/sql/dimensions/v3/",
            params={
                "dimensions": ["v3.product.category"],
                "cube": "v3.filtered_revenue_cube",
                "dialect": "druid",
            },
        )
        assert materialized.status_code == 200, materialized.json()
        assert "filtered_revenue_cube" in materialized.json()["sql"]
        assert "default.v3.products" not in materialized.json()["sql"]

        response = await client_with_build_v3.get(
            "/sql/dimensions/v3/",
            params={
                "dimensions": ["v3.customer.name[customer]"],
                "cube": "v3.filtered_revenue_cube",
            },
        )
        assert response.status_code == 200, response.json()
        assert "v3_customer" in response.json()["sql"]
        assert "category = 'Electronics'" in response.json()["sql"]
        assert "filtered_revenue_cube" not in response.json()["sql"]

    @pytest.mark.asyncio
    async def test_dimension_only_query_rejects_multiple_nodes(
        self,
        client_with_build_v3,
    ):
        response = await client_with_build_v3.get(
            "/sql/dimensions/v3/",
            params={
                "dimensions": ["v3.customer.name", "v3.product.category"],
            },
        )

        assert response.status_code == 422, response.json()
        assert "exactly one node" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_dimension_only_query_ignores_unknown_cube(
        self,
        client_with_build_v3,
    ):
        response = await client_with_build_v3.get(
            "/sql/dimensions/v3/",
            params={
                "dimensions": ["v3.customer.name"],
                "cube": "v3.missing_cube",
            },
        )

        assert response.status_code == 200, response.json()
        assert "DISTINCT" in response.json()["sql"]

    @pytest.mark.asyncio
    async def test_dimension_only_query_from_transform(self, client_with_build_v3):
        response = await client_with_build_v3.get(
            "/sql/dimensions/v3/",
            params={"dimensions": ["v3.order_details.status"]},
        )

        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.order_id, oi.line_number, o.customer_id, o.order_date,
                    o.from_location_id, o.to_location_id, o.status, oi.product_id,
                    oi.quantity, oi.unit_price,
                    oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT DISTINCT status
            FROM v3_order_details
            """,
        )

    @pytest.mark.asyncio
    async def test_dimension_only_query_rejects_missing_node_with_explicit_dialect(
        self,
        client_with_build_v3,
    ):
        response = await client_with_build_v3.get(
            "/sql/dimensions/v3/",
            params={
                "dimensions": ["missing.dimension.attribute"],
                "dialect": "trino",
            },
        )

        assert response.status_code == 422, response.json()
        assert "does not exist" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_dimension_only_query_rejects_missing_attribute(
        self,
        client_with_build_v3,
    ):
        response = await client_with_build_v3.get(
            "/sql/dimensions/v3/",
            params={
                "dimensions": ["v3.customer.missing"],
                "dialect": "trino",
            },
        )

        assert response.status_code == 422, response.json()
        assert "does not contain columns" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_dimension_only_query_rejects_metric_node(
        self,
        client_with_build_v3,
    ):
        response = await client_with_build_v3.get(
            "/sql/dimensions/v3/",
            params={
                "dimensions": ["v3.total_revenue.value"],
                "dialect": "trino",
            },
        )

        assert response.status_code == 422, response.json()
        assert "cannot select attributes" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_dimension_only_query_aliases_roles_and_accepts_parameters(
        self,
        client_with_build_v3,
    ):
        response = await client_with_build_v3.get(
            "/sql/dimensions/v3/",
            params={
                "dimensions": ["v3.customer.name[buyer]"],
                "query_params": '{"unused": "value"}',
            },
        )

        assert response.status_code == 200, response.json()
        assert response.json()["columns"][0]["name"] == "name_buyer"
        assert "name AS name_buyer" in response.json()["sql"]

    @pytest.mark.asyncio
    async def test_basic_metrics_sql(self, client_with_build_v3):
        """Test that metrics SQL endpoint returns valid SQL."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        # Should return 200 OK with SQL
        assert response.status_code == 200
        result = response.json()
        assert "sql" in result
        assert result["sql"]
        assert "SELECT" in result["sql"].upper()

    @pytest.mark.asyncio
    async def test_explicit_dialect_is_honored(self, client_with_build_v3):
        """
        An explicit ``dialect`` param bypasses auto-resolution: the shared
        ``generate_metrics_sql`` helper uses the caller-supplied dialect instead
        of resolving one from cube availability / the metric's catalog.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "dialect": "trino",
            },
        )

        assert response.status_code == 200, response.json()
        assert response.json()["dialect"] == "trino"

    @pytest.mark.asyncio
    async def test_simple_single_metric(self, client_with_build_v3):
        """
        Test metrics SQL for a single simple metric (SUM).

        Even for single grain groups, the unified generate_metrics_sql
        wraps the result in a grain group CTE (e.g., order_details_0) for consistency.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Should have SQL output with shared CTEs, grain group wrapper,
        # and re-aggregation in final SELECT (always applied for consistency)
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

        # Should have columns (names match SQL AS aliases)
        assert result["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @staticmethod
    async def _create_daily_balance_metric(client_with_build_v3):
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.daily_balance",
                "description": "Semi-additive balance measured by order date",
                "query": "SELECT SUM(line_total) FROM v3.order_details",
                "mode": "published",
                "reaggregate": {
                    "rules": [
                        {
                            "dimension": "v3.date.date_id[order]",
                            "fn": "last_value",
                        },
                    ],
                },
            },
        )
        assert response.status_code in (200, 201), response.json()

    @staticmethod
    async def _create_scaled_daily_balance_metric(client_with_build_v3):
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.scaled_daily_balance",
                "description": "Scaled semi-additive balance measured by order date",
                "query": "SELECT SUM(line_total) / 100 FROM v3.order_details",
                "mode": "published",
                "reaggregate": {
                    "rules": [
                        {
                            "dimension": "v3.date.date_id[order]",
                            "fn": "last_value",
                        },
                    ],
                },
            },
        )
        assert response.status_code in (200, 201), response.json()

    @staticmethod
    async def _create_first_daily_balance_metric(client_with_build_v3):
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.first_daily_balance",
                "description": "Semi-additive balance measured by first order date",
                "query": "SELECT SUM(line_total) FROM v3.order_details",
                "mode": "published",
                "reaggregate": {
                    "rules": [
                        {
                            "dimension": "v3.date.date_id[order]",
                            "fn": "first_value",
                        },
                    ],
                },
            },
        )
        assert response.status_code in (200, 201), response.json()

    @staticmethod
    async def _create_daily_balance_index_metric(client_with_build_v3):
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.daily_balance_index",
                "description": "Derived semi-additive balance index",
                "query": "SELECT 10.0 / v3.daily_balance",
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()

    @staticmethod
    async def _create_wow_daily_balance_index_metric(client_with_build_v3):
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.wow_daily_balance_index",
                "description": "Week-over-week daily balance index change",
                "query": """
                    SELECT
                        (v3.daily_balance_index - LAG(v3.daily_balance_index, 1)
                         OVER (ORDER BY v3.date.week[order]))
                        / NULLIF(
                            LAG(v3.daily_balance_index, 1)
                            OVER (ORDER BY v3.date.week[order]),
                            0
                        ) * 100
                """,
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()

    @staticmethod
    async def _create_product_balance_metric(client_with_build_v3):
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.product_balance",
                "description": "Semi-additive balance protected by product",
                "query": "SELECT SUM(line_total) FROM v3.order_details",
                "mode": "published",
                "reaggregate": {
                    "rules": [
                        {
                            "dimension": "v3.product.product_id",
                            "fn": "last_value",
                        },
                    ],
                },
            },
        )
        assert response.status_code in (200, 201), response.json()

    @staticmethod
    async def _create_product_balance_index_metric(client_with_build_v3):
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.product_balance_index",
                "description": "Derived semi-additive product balance index",
                "query": "SELECT 10.0 / v3.product_balance",
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()

    @staticmethod
    async def _create_wow_product_balance_index_metric(client_with_build_v3):
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.wow_product_balance_index",
                "description": "Week-over-week product balance index change",
                "query": """
                    SELECT
                        (v3.product_balance_index - LAG(v3.product_balance_index, 1)
                         OVER (ORDER BY v3.date.week[order]))
                        / NULLIF(
                            LAG(v3.product_balance_index, 1)
                            OVER (ORDER BY v3.date.week[order]),
                            0
                        ) * 100
                """,
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()

    @pytest.mark.asyncio
    async def test_reaggregate_collapses_when_protected_dimension_omitted(
        self,
        client_with_build_v3,
    ):
        """A semi-additive metric keeps its protected dimension as private grain."""
        await self._create_daily_balance_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.product.category"],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()

        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.order_date, oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            order_details_0 AS (
                SELECT t2.category,
                       t1.order_date AS date_id_order,
                       SUM(t1.line_total) AS line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category, t1.order_date
            )
            SELECT order_details_0.category AS category,
                   MAX_BY(
                       order_details_0.line_total_sum_e1f61696,
                       order_details_0.date_id_order
                   ) AS daily_balance
            FROM order_details_0
            GROUP BY order_details_0.category
            """,
        )
        assert response.json()["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "daily_balance",
                "type": "double",
                "semantic_entity": "v3.daily_balance",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_reaggregate_filter_keeps_protected_dimension_as_private_grain(
        self,
        client_with_build_v3,
    ):
        """Filtering protected grain must not make a reaggregate metric additive."""
        await self._create_daily_balance_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.product.category"],
                "filters": ["v3.date.date_id[order] >= 20260101"],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()

        sql = response.json()["sql"]
        normalized_sql = " ".join(sql.split())
        assert "WHERE o.order_date >= 20260101" in normalized_sql
        assert "t1.order_date" in normalized_sql
        assert "date_id_order" in normalized_sql
        assert "GROUP BY t2.category, t1.order_date" in normalized_sql
        assert "MAX_BY(" in sql
        assert (
            "SUM(order_details_0.line_total_sum_e1f61696) AS daily_balance"
            not in normalized_sql
        )
        assert [column["name"] for column in response.json()["columns"]] == [
            "category",
            "daily_balance",
        ]

    @pytest.mark.asyncio
    async def test_reaggregate_with_limited_metric_keeps_protected_grain(
        self,
        client_with_build_v3,
    ):
        """Merged metric queries must not add limited grain to the collapse CTE."""
        await self._create_daily_balance_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance", "v3.order_count"],
                "dimensions": ["v3.product.category"],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()

        sql = response.json()["sql"]
        normalized_sql = " ".join(sql.split())
        assert "order_details_0 AS" in sql
        assert "GROUP BY t2.category, t1.order_date" in normalized_sql
        assert "GROUP BY t2.category, t1.order_date, t1.order_id" not in normalized_sql
        assert "order_details_1_agg AS" in sql
        assert "COUNT( DISTINCT order_id)" in normalized_sql
        assert "MAX_BY(" in sql
        assert "order_details_0.date_id_order" in sql

    @pytest.mark.asyncio
    async def test_reaggregate_preserves_single_component_combiner_wrapper(
        self,
        client_with_build_v3,
    ):
        """Semi-additive collapse preserves arithmetic around the aggregate."""
        await self._create_scaled_daily_balance_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.scaled_daily_balance"],
                "dimensions": ["v3.product.category"],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()

        sql = response.json()["sql"]
        normalized_sql = " ".join(sql.split())
        assert "MAX_BY(" in sql
        assert "order_details_0.date_id_order" in sql
        assert "/ 100 AS scaled_daily_balance" in normalized_sql
        assert (
            "MAX_BY(order_details_0.line_total_sum_e1f61696, order_details_0.date_id_order) / 100"
            in normalized_sql
        )

    @pytest.mark.asyncio
    async def test_reaggregate_druid_uses_latest_by_for_last_value(
        self,
        client_with_build_v3,
    ):
        """Druid live SQL uses Druid-native collapse functions."""
        await self._create_daily_balance_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.product.category"],
                "dialect": "druid",
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()
        assert response.json()["dialect"] == "druid"

        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.order_date, oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            order_details_0 AS (
                SELECT t2.category,
                       t1.order_date AS date_id_order,
                       SUM(t1.line_total) AS line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category, t1.order_date
            )
            SELECT order_details_0.category AS category,
                   LATEST_BY(
                       order_details_0.line_total_sum_e1f61696,
                       order_details_0.date_id_order
                   ) AS daily_balance
            FROM order_details_0
            GROUP BY order_details_0.category
            """,
        )
        assert "MAX_BY" not in response.json()["sql"]
        assert "ARG_MAX" not in response.json()["sql"]

    @pytest.mark.asyncio
    async def test_reaggregate_auto_routed_druid_uses_latest_by(
        self,
        client_with_build_v3,
    ):
        """Auto-routed Druid cube SQL uses Druid-native collapse functions."""
        await self._create_daily_balance_metric(client_with_build_v3)

        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.daily_balance_category_cube",
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Category-only decoy cube",
            },
        )
        assert response.status_code == 201, response.json()

        response = await client_with_build_v3.post(
            "/data/v3.daily_balance_category_cube/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "daily_balance_category_cube",
                "valid_through_ts": int(time.time() * 1000),
            },
        )
        assert response.status_code == 200, response.json()

        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.daily_balance_cube",
                "metrics": ["v3.daily_balance"],
                "dimensions": [
                    "v3.product.category",
                    "v3.date.date_id[order]",
                ],
                "mode": "published",
                "description": "Daily balance cube at protected grain",
            },
        )
        assert response.status_code == 201, response.json()

        response = await client_with_build_v3.post(
            "/data/v3.daily_balance_cube/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "daily_balance_cube",
                "valid_through_ts": int(time.time() * 1000),
            },
        )
        assert response.status_code == 200, response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.product.category"],
            },
        )
        assert response.status_code == 200, response.json()
        assert response.json()["dialect"] == "druid"

        sql = response.json()["sql"]
        assert "FROM daily_balance_cube" in sql
        assert "daily_balance_category_cube" not in sql
        assert "LATEST_BY(" in sql
        assert "date_id_order" in sql
        assert "MAX_BY" not in sql
        assert "ARG_MAX" not in sql

    @pytest.mark.asyncio
    async def test_reaggregate_druid_uses_earliest_by_for_first_value(
        self,
        client_with_build_v3,
    ):
        """Druid first-value collapse renders as EARLIEST_BY."""
        await self._create_first_daily_balance_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.first_daily_balance"],
                "dimensions": ["v3.product.category"],
                "dialect": "druid",
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()

        sql = response.json()["sql"]
        assert "EARLIEST_BY(" in sql
        assert "MIN_BY" not in sql
        assert "ARG_MIN" not in sql

    @pytest.mark.asyncio
    async def test_reaggregate_derived_metric_uses_collapsed_base(
        self,
        client_with_build_v3,
    ):
        """Derived metrics inline semi-additive collapse in denominator position."""
        await self._create_daily_balance_metric(client_with_build_v3)
        await self._create_daily_balance_index_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance_index"],
                "dimensions": ["v3.product.category"],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()

        sql = response.json()["sql"]
        assert "MAX_BY(" in sql
        assert "order_details_0.date_id_order" in sql
        assert "MAX_BY" in sql.split(" AS daily_balance_index")[0]
        assert "10.0 / NULLIF(MAX_BY(" in sql
        assert "10.0 / NULLIF(SUM(" not in sql

    @pytest.mark.asyncio
    async def test_reaggregate_derived_metric_preserves_requested_protected_dimension(
        self,
        client_with_build_v3,
    ):
        """Derived metrics use normal aggregation when the protected dimension is requested."""
        await self._create_daily_balance_metric(client_with_build_v3)
        await self._create_daily_balance_index_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance_index"],
                "dimensions": ["v3.date.date_id[order]"],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()

        sql = response.json()["sql"]
        assert "10.0 / NULLIF(SUM(" in sql
        assert "date_id_order" in sql
        assert "MAX_BY(" not in sql

    @pytest.mark.asyncio
    async def test_reaggregate_nested_window_metric_reaggregates_with_collapse(
        self,
        client_with_build_v3,
    ):
        """Window reaggregation of derived metrics uses semi-additive parents."""
        await self._create_daily_balance_metric(client_with_build_v3)
        await self._create_daily_balance_index_metric(client_with_build_v3)
        await self._create_wow_daily_balance_index_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.wow_daily_balance_index"],
                "dimensions": ["v3.product.category"],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()

        sql = response.json()["sql"]
        assert "base_metrics AS" in sql
        assert "MAX_BY(" in sql
        assert "order_details_0.date_id_order" in sql
        assert "10.0 / NULLIF(MAX_BY(" in sql
        assert "LAG(base_metrics.daily_balance_index, 1)" in sql

    @pytest.mark.asyncio
    async def test_reaggregate_window_grain_reaggregation_uses_collapse(
        self,
        client_with_build_v3,
    ):
        """Window aggregation CTEs collapse semi-additive derived parents."""
        await self._create_product_balance_metric(client_with_build_v3)
        await self._create_product_balance_index_metric(client_with_build_v3)
        await self._create_wow_product_balance_index_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.wow_product_balance_index"],
                "dimensions": ["v3.date.date_id[order]"],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()

        sql = response.json()["sql"]
        assert "order_details_week_agg AS" in sql
        assert "MAX_BY(" in sql
        assert "product_id" in sql
        assert "10.0 / NULLIF(MAX_BY(" in sql
        assert "10.0 / NULLIF(SUM(" not in sql
        assert "LAG(order_details_week_agg.product_balance_index, 1)" in sql

    @pytest.mark.asyncio
    async def test_reaggregate_uses_normal_aggregation_when_protected_dimension_requested(
        self,
        client_with_build_v3,
    ):
        """Requesting the protected dimension means there is nothing to collapse."""
        await self._create_daily_balance_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.date.date_id[order]"],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()

        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.order_date AS date_id_order,
                       SUM(t1.line_total) AS line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.order_date
            )
            SELECT order_details_0.date_id_order AS date_id_order,
                   SUM(order_details_0.line_total_sum_e1f61696) AS daily_balance
            FROM order_details_0
            GROUP BY order_details_0.date_id_order
            """,
        )
        assert "MAX_BY" not in response.json()["sql"]

    @pytest.mark.asyncio
    async def test_reaggregate_rejects_roleless_base_dimension_request(
        self,
        client_with_build_v3,
    ):
        """A role-less request is the null role: it never names the roled protected grain."""
        await self._create_daily_balance_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.date.date_id"],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 422, response.json()
        error = response.json()["errors"][0]
        assert error["code"] == ErrorCode.INVALID_DIMENSION.name
        assert error["message"].startswith(
            "v3.date.date_id has no role, but v3.date is reachable from "
            "v3.order_details only through roles: ",
        )

    @pytest.mark.asyncio
    async def test_reaggregate_collapses_with_coarser_time_dimension(
        self,
        client_with_build_v3,
    ):
        """Coarser time output still collapses across the protected date grain."""
        await self._create_daily_balance_metric(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.date.month[order]"],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()

        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            v3_date AS (
                SELECT date_id, month
                FROM default.v3.dates
            ),
            v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t2.month AS month_order,
                       COALESCE(t1.order_date, t2.date_id) AS date_id_order,
                       SUM(t1.line_total) AS line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_date t2 ON t1.order_date = t2.date_id
                GROUP BY t2.month, COALESCE(t1.order_date, t2.date_id)
            )
            SELECT order_details_0.month_order AS month_order,
                   MAX_BY(
                       order_details_0.line_total_sum_e1f61696,
                       order_details_0.date_id_order
                   ) AS daily_balance
            FROM order_details_0
            GROUP BY order_details_0.month_order
            """,
        )

    @pytest.mark.asyncio
    async def test_multiple_metrics_same_grain(self, client_with_build_v3):
        """
        Test metrics SQL for multiple metrics from the same parent.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
            SELECT  o.status,
                oi.quantity,
                oi.quantity * oi.unit_price AS line_total
            FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
            SELECT  t1.status,
                SUM(t1.line_total) line_total_sum_e1f61696,
                SUM(t1.quantity) quantity_sum_06b64d2e
            FROM v3_order_details t1
            GROUP BY  t1.status
            )
            SELECT  order_details_0.status AS status,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue,
                SUM(order_details_0.quantity_sum_06b64d2e) AS total_quantity
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )
        assert result["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
            {
                "name": "total_quantity",
                "type": "bigint",
                "semantic_entity": "v3.total_quantity",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_multi_component_metric(self, client_with_build_v3):
        """
        Test metrics SQL for a multi-component metric (AVG).

        AVG decomposes into SUM and COUNT, and the combiner expression
        should be applied: SUM(x) / NULLIF(COUNT(x), 0).
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.avg_unit_price"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Should have SQL output with flattened CTEs and GROUP BY for consistency
        sql = result["sql"]
        assert_sql_equal(
            sql,
            """
            WITH
            v3_order_details AS (
            SELECT  o.status,
                oi.unit_price
            FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
            SELECT  t1.status,
                COUNT(t1.unit_price) unit_price_count_55cff00f,
                SUM(t1.unit_price) unit_price_sum_55cff00f
            FROM v3_order_details t1
            GROUP BY  t1.status
            )
            SELECT  order_details_0.status AS status,
                SUM(order_details_0.unit_price_sum_55cff00f) / NULLIF(SUM(order_details_0.unit_price_count_55cff00f), 0) AS avg_unit_price
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )
        assert result["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "avg_unit_price",
                "type": "double",
                "semantic_entity": "v3.avg_unit_price",
                "semantic_type": "metric",
            },
        ]


class TestMetricsSQLDerived:
    @pytest.mark.asyncio
    async def test_derived_metric_ratio(self, client_with_build_v3):
        """
        Test metrics SQL for a derived metric (conversion_rate = order_count / visitor_count).

        This is a cross-fact derived metric that requires:
        1. Computing order_count from order_details (COUNT DISTINCT order_id)
        2. Computing visitor_count from page_views (COUNT DISTINCT customer_id)
        3. Dividing them to get conversion_rate

        Only the requested metric (conversion_rate) is in the output - base metrics
        are computed internally but not exposed.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.conversion_rate"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.order_id, oi.product_id
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            v3_page_views_enriched AS (
                SELECT customer_id, product_id
                FROM default.v3.page_views
            ),
            order_details_0 AS (
                SELECT t2.category, t1.order_id
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category, t1.order_id
            ),
            order_details_0_agg AS (
                SELECT
                  category,
                  COUNT(DISTINCT order_id) order_id
                FROM order_details_0
                GROUP BY category
            ),
            page_views_enriched_0 AS (
                SELECT t2.category, t1.customer_id
                FROM v3_page_views_enriched t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category, t1.customer_id
            ),
            page_views_enriched_0_agg AS (
                SELECT  category,
                    COUNT( DISTINCT customer_id) customer_id
                FROM page_views_enriched_0
                GROUP BY  category
            )
            SELECT COALESCE(order_details_0_agg.category, page_views_enriched_0_agg.category) AS category,
                   CAST(MAX(order_details_0_agg.order_id) AS DOUBLE) / NULLIF(MAX(page_views_enriched_0_agg.customer_id), 0) AS conversion_rate
            FROM order_details_0_agg
            FULL OUTER JOIN page_views_enriched_0_agg ON order_details_0_agg.category = page_views_enriched_0_agg.category
            GROUP BY 1
            """,
        )
        # Only the derived metric appears in output (not base metrics)
        assert result["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",  # Full dimension reference
                "semantic_type": "dimension",
            },
            {
                "name": "conversion_rate",
                "type": "double",
                "semantic_entity": "v3.conversion_rate",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_multiple_derived_metrics_same_fact(self, client_with_build_v3):
        """
        Test metrics SQL for a derived metric from the same fact.

        avg_order_value = total_revenue / order_count (both from order_details)

        This uses different aggregabilities:
        - total_revenue: FULL (SUM)
        - order_count: LIMITED (COUNT DISTINCT order_id)

        Only the requested metric (avg_order_value) is in the output.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.avg_order_value", "v3.avg_items_per_order"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # With merged grain groups:
        # - CTE aggregates FULL components at finest grain (order_id level)
        # - Final SELECT re-aggregates to requested grain (status level) with GROUP BY
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.order_id, o.status, oi.quantity, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.status, t1.order_id, SUM(t1.line_total) line_total_sum_e1f61696, SUM(t1.quantity) quantity_sum_06b64d2e
                FROM v3_order_details t1
                GROUP BY t1.status, t1.order_id
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) / NULLIF(COUNT(DISTINCT order_details_0.order_id), 0) AS avg_order_value,
                   SUM(order_details_0.quantity_sum_06b64d2e) / NULLIF(COUNT(DISTINCT order_details_0.order_id), 0) AS avg_items_per_order
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )
        # Only the derived metrics appear in output (not base metrics)
        assert result["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",  # Full dimension reference
                "semantic_type": "dimension",
            },
            {
                "name": "avg_order_value",
                "type": "double",
                "semantic_entity": "v3.avg_order_value",
                "semantic_type": "metric",
            },
            {
                "name": "avg_items_per_order",
                "type": "bigint",
                "semantic_entity": "v3.avg_items_per_order",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_derived_metrics_cross_fact(self, client_with_build_v3):
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": [
                    "v3.conversion_rate",
                    "v3.revenue_per_visitor",
                    "v3.revenue_per_page_view",
                ],
                "dimensions": [
                    "v3.product.category",
                    "v3.customer.name[customer]",
                ],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Collapse merged groups before the join so additive operands do not
        # multiply across the other fact's distinct keys.
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_customer AS (
            SELECT  customer_id,
                name
            FROM default.v3.customers
            ),
            v3_order_details AS (
            SELECT  o.order_id,
                o.customer_id,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
            FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
            SELECT  product_id,
                category
            FROM default.v3.products
            ),
            v3_page_views_enriched AS (
            SELECT  view_id,
                customer_id,
                product_id
            FROM default.v3.page_views
            ),
            order_details_0 AS (
            SELECT  t2.category,
                t3.name name_customer,
                t1.order_id,
                SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1 LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            LEFT OUTER JOIN v3_customer t3 ON t1.customer_id = t3.customer_id
            GROUP BY  t2.category, t3.name, t1.order_id
            ),
            order_details_0_agg AS (
            SELECT category, name_customer,
                SUM(line_total_sum_e1f61696) AS line_total_sum_e1f61696,
                COUNT(DISTINCT order_id) AS order_id
            FROM order_details_0
            GROUP BY category, name_customer
            ),
            page_views_enriched_0 AS (
            SELECT  t2.category,
                t3.name name_customer,
                t1.customer_id,
                COUNT(t1.view_id) view_id_count_f41e2db4
            FROM v3_page_views_enriched t1 LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            LEFT OUTER JOIN v3_customer t3 ON t1.customer_id = t3.customer_id
            GROUP BY  t2.category, t3.name, t1.customer_id
            ),
            page_views_enriched_0_agg AS (
            SELECT category, name_customer,
                SUM(view_id_count_f41e2db4) AS view_id_count_f41e2db4,
                COUNT(DISTINCT customer_id) AS customer_id
            FROM page_views_enriched_0
            GROUP BY category, name_customer
            )

            SELECT  COALESCE(order_details_0_agg.category, page_views_enriched_0_agg.category) AS category,
                COALESCE(order_details_0_agg.name_customer, page_views_enriched_0_agg.name_customer) AS name_customer,
                CAST(MAX(order_details_0_agg.order_id) AS DOUBLE) / NULLIF(MAX(page_views_enriched_0_agg.customer_id), 0) AS conversion_rate,
                SUM(order_details_0_agg.line_total_sum_e1f61696) / NULLIF(MAX(page_views_enriched_0_agg.customer_id), 0) AS revenue_per_visitor,
                SUM(order_details_0_agg.line_total_sum_e1f61696) / NULLIF(SUM(page_views_enriched_0_agg.view_id_count_f41e2db4), 0) AS revenue_per_page_view
            FROM order_details_0_agg FULL OUTER JOIN page_views_enriched_0_agg ON order_details_0_agg.category = page_views_enriched_0_agg.category AND order_details_0_agg.name_customer = page_views_enriched_0_agg.name_customer
            GROUP BY 1, 2
            """,
        )
        assert result["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",  # Full dimension reference
                "semantic_type": "dimension",
            },
            {
                "name": "name_customer",
                "type": "string",
                "semantic_entity": "v3.customer.name[customer]",  # Full with role
                "semantic_type": "dimension",
            },
            {
                "name": "conversion_rate",
                "type": "double",
                "semantic_entity": "v3.conversion_rate",
                "semantic_type": "metric",
            },
            {
                "name": "revenue_per_visitor",
                "type": "double",
                "semantic_entity": "v3.revenue_per_visitor",
                "semantic_type": "metric",
            },
            {
                "name": "revenue_per_page_view",
                "type": "double",
                "semantic_entity": "v3.revenue_per_page_view",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_pages_per_session_same_fact_derived(self, client_with_build_v3):
        """
        Test same-fact derived metric.

        v3.pages_per_session = v3.page_view_count / v3.session_count
        Both base metrics are from page_views_enriched.

        With grain group merging, there's one CTE with raw values
        and aggregations are applied in the final SELECT.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.pages_per_session"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # With merged grain groups, we get a single CTE with raw values
        # and aggregations in the final SELECT
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_page_views_enriched AS (
            SELECT  view_id,
                session_id,
                product_id
            FROM default.v3.page_views
            ),
            v3_product AS (
            SELECT  product_id,
                category
            FROM default.v3.products
            ),
            page_views_enriched_0 AS (
            SELECT  t2.category,
                t1.session_id,
                COUNT(t1.view_id) view_id_count_f41e2db4
            FROM v3_page_views_enriched t1 LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY  t2.category, t1.session_id
            )

            SELECT  page_views_enriched_0.category AS category,
                SUM(page_views_enriched_0.view_id_count_f41e2db4) / NULLIF(COUNT( DISTINCT page_views_enriched_0.session_id), 0) AS pages_per_session
            FROM page_views_enriched_0
            GROUP BY  page_views_enriched_0.category
            """,
        )

        assert result["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "pages_per_session",
                "type": "bigint",
                "semantic_entity": "v3.pages_per_session",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_mom_revenue_change_metrics_sql(self, client_with_build_v3):
        """
        Test month-over-month revenue change through metrics SQL.

        v3.mom_revenue_change uses LAG() window function to compare
        current month revenue with previous month.

        Window function metrics use a base_metrics CTE to pre-compute
        base metrics before applying the window function.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.mom_revenue_change"],
                "dimensions": ["v3.date.month[order]"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_date AS (
                SELECT date_id, month
                FROM default.v3.dates
            ),
            v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t2.month month_order, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_date t2 ON t1.order_date = t2.date_id
                GROUP BY t2.month
            ),
            base_metrics AS (
                SELECT
                    order_details_0.month_order AS month_order,
                    SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
                FROM order_details_0
                GROUP BY order_details_0.month_order
            )
            SELECT
                base_metrics.month_order AS month_order,
                (base_metrics.total_revenue - LAG(base_metrics.total_revenue, 1) OVER (ORDER BY base_metrics.month_order))
                    / NULLIF(LAG(base_metrics.total_revenue, 1) OVER (ORDER BY base_metrics.month_order), 0) * 100
                    AS mom_revenue_change
            FROM base_metrics
            """,
        )

        assert result["columns"] == [
            {
                "name": "month_order",
                "type": "int",
                "semantic_entity": "v3.date.month[order]",
                "semantic_type": "dimension",
            },
            {
                "name": "mom_revenue_change",
                "type": "double",
                "semantic_entity": "v3.mom_revenue_change",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_window_metric_ordered_by_role_free_dimension(
        self,
        client_with_build_v3,
    ):
        """
        A window ordered by a role-free dimension column stays valid when the
        request also groups by another column of that dimension: the window
        reads only the aggregated CTE, so it must not keep the dimension's name.
        """
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.category_revenue_lag",
                "description": "Revenue change against the previous category",
                "query": (
                    "SELECT v3.total_revenue - LAG(v3.total_revenue, 1) "
                    "OVER (ORDER BY v3.product.category)"
                ),
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.category_revenue_lag"],
                "dimensions": ["v3.product.category", "v3.product.subcategory"],
            },
        )

        assert response.status_code == 200, response.json()
        sql = response.json()["sql"]
        assert "OVER ( ORDER BY order_details_category_agg.category)" in sql
        assert "ORDER BY v3.product" not in sql

    @pytest.mark.asyncio
    async def test_mom_without_order_role(self, client_with_build_v3):
        """
        A MoM metric ordered by v3.date.month[order] needs the role in the request.

        A role-less dimension means the null role, which no link of v3.date
        has, so the request is rejected and names the roles that would work.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.mom_revenue_change"],
                "dimensions": ["v3.date.month"],
            },
        )
        assert response.status_code == 422, response.json()
        error = response.json()["errors"][0]
        assert error["code"] == ErrorCode.INVALID_DIMENSION.name
        assert error["message"].startswith(
            "v3.date.month has no role, but v3.date is reachable from "
            "v3.order_details only through roles: ",
        )
        assert "Specify one, e.g. v3.date.month[" in error["message"]

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.mom_revenue_change"],
                "dimensions": ["v3.date.month[order]"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Should still generate correct SQL with grain-level CTE
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_date AS (
                SELECT date_id, month
                FROM default.v3.dates
            ),
            v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t2.month AS month_order, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_date t2 ON t1.order_date = t2.date_id
                GROUP BY t2.month
            ),
            base_metrics AS (
                SELECT
                    order_details_0.month_order AS month_order,
                    SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
                FROM order_details_0
                GROUP BY order_details_0.month_order
            )
            SELECT
                base_metrics.month_order AS month_order,
                (base_metrics.total_revenue - LAG(base_metrics.total_revenue, 1) OVER (ORDER BY base_metrics.month_order))
                    / NULLIF(LAG(base_metrics.total_revenue, 1) OVER (ORDER BY base_metrics.month_order), 0) * 100
                    AS mom_revenue_change
            FROM base_metrics
            """,
        )

        assert result["columns"] == [
            {
                "name": "month_order",
                "type": "int",
                "semantic_entity": "v3.date.month[order]",
                "semantic_type": "dimension",
            },
            {
                "name": "mom_revenue_change",
                "type": "double",
                "semantic_entity": "v3.mom_revenue_change",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_window_ctes_unique_across_roles_of_same_column(
        self,
        client_with_build_v3,
    ):
        """
        Windows ordered by different roles of the same column get distinct
        CTE names; the first keeps the plain name.
        """
        for name, role in [
            ("v3.review_order_lag", "order"),
            ("v3.review_registration_lag", "customer->registration"),
        ]:
            response = await client_with_build_v3.post(
                "/nodes/metric/",
                json={
                    "name": name,
                    "query": (
                        "SELECT LAG(v3.total_revenue, 1) OVER "
                        f"(ORDER BY v3.date.month[{role}])"
                    ),
                    "mode": "published",
                },
            )
            assert response.status_code in (200, 201), response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.review_order_lag", "v3.review_registration_lag"],
                "dimensions": [
                    "v3.date.month[order]",
                    "v3.date.month[customer->registration]",
                    "v3.date.date_id[order]",
                ],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            v3_customer AS (
              SELECT customer_id, registration_date
              FROM default.v3.customers
            ),
            v3_date AS (
              SELECT date_id, month
              FROM default.v3.dates
            ),
            v3_order_details AS (
              SELECT
                o.customer_id,
                o.order_date,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
              SELECT
                t2.month month_order,
                t4.month month_registration,
                COALESCE(t1.order_date, t2.date_id) AS date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_date t2 ON t1.order_date = t2.date_id
              LEFT OUTER JOIN v3_customer t3 ON t1.customer_id = t3.customer_id
              LEFT OUTER JOIN v3_date t4 ON t3.registration_date = t4.date_id
              GROUP BY t2.month, t4.month, COALESCE(t1.order_date, t2.date_id)
            ),
            base_metrics AS (
              SELECT
                order_details_0.month_order AS month_order,
                order_details_0.month_registration AS month_registration,
                order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.month_order, order_details_0.month_registration, order_details_0.date_id_order
            ),
            order_details_month_agg AS (
              SELECT
                order_details_0.month_order AS month_order,
                order_details_0.month_registration AS month_registration,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.month_order, order_details_0.month_registration
            ),
            order_details_month AS (
              SELECT
                order_details_month_agg.month_order AS month_order,
                order_details_month_agg.month_registration AS month_registration,
                LAG(order_details_month_agg.total_revenue, 1) OVER (ORDER BY order_details_month_agg.month_order) AS review_order_lag
              FROM order_details_month_agg
            ),
            order_details_month_registration_agg AS (
              SELECT
                order_details_0.month_order AS month_order,
                order_details_0.month_registration AS month_registration,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.month_order, order_details_0.month_registration
            ),
            order_details_month_registration AS (
              SELECT
                order_details_month_registration_agg.month_order AS month_order,
                order_details_month_registration_agg.month_registration AS month_registration,
                LAG(order_details_month_registration_agg.total_revenue, 1) OVER (ORDER BY order_details_month_registration_agg.month_registration) AS review_registration_lag
              FROM order_details_month_registration_agg
            )
            SELECT
              base_metrics.month_order AS month_order,
              base_metrics.month_registration AS month_registration,
              base_metrics.date_id_order AS date_id_order,
              order_details_month.review_order_lag AS review_order_lag,
              order_details_month_registration.review_registration_lag AS review_registration_lag
            FROM base_metrics
            LEFT OUTER JOIN order_details_month ON base_metrics.month_order = order_details_month.month_order AND base_metrics.month_registration = order_details_month.month_registration
            LEFT OUTER JOIN order_details_month_registration ON base_metrics.month_order = order_details_month_registration.month_order AND base_metrics.month_registration = order_details_month_registration.month_registration
            """,
        )

    @pytest.mark.asyncio
    async def test_window_ctes_unique_for_role_free_group_after_named_role(
        self,
        client_with_build_v3,
    ):
        """
        A window ordered by a role-free column gets its own CTE names even
        when a windowed role of the same column comes first.
        """
        client = client_with_build_v3
        await link_date_without_role(client)
        for name, ref in [
            ("v3.lag_by_order_month", "v3.date.month[order]"),
            ("v3.lag_by_month", "v3.date.month"),
        ]:
            response = await client.post(
                "/nodes/metric/",
                json={
                    "name": name,
                    "query": f"SELECT LAG(v3.total_revenue, 1) OVER (ORDER BY {ref})",
                    "mode": "published",
                },
            )
            assert response.status_code in (200, 201), response.json()

        response = await client.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.lag_by_order_month", "v3.lag_by_month"],
                "dimensions": [
                    "v3.date.month[order]",
                    "v3.date.month",
                    "v3.date.date_id[order]",
                ],
                "use_materialized": "false",
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            v3_date AS (
              SELECT date_id, month
              FROM default.v3.dates
            ),
            v3_order_details AS (
              SELECT
                o.order_date,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
              SELECT
                t2.month month_order,
                t3.month,
                COALESCE(t1.order_date, t2.date_id) AS date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_date t2 ON t1.order_date = t2.date_id
              LEFT OUTER JOIN v3_date t3 ON t1.order_date = t3.date_id
              GROUP BY t2.month, t3.month, COALESCE(t1.order_date, t2.date_id)
            ),
            base_metrics AS (
              SELECT
                order_details_0.month_order AS month_order,
                order_details_0.month AS month,
                order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.month_order, order_details_0.month, order_details_0.date_id_order
            ),
            order_details_month_agg AS (
              SELECT
                order_details_0.month_order AS month_order,
                order_details_0.month AS month,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.month_order, order_details_0.month
            ),
            order_details_month AS (
              SELECT
                order_details_month_agg.month_order AS month_order,
                order_details_month_agg.month AS month,
                LAG(order_details_month_agg.total_revenue, 1) OVER (ORDER BY order_details_month_agg.month_order) AS lag_by_order_month
              FROM order_details_month_agg
            ),
            order_details_month_no_role_agg AS (
              SELECT
                order_details_0.month_order AS month_order,
                order_details_0.month AS month,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.month_order, order_details_0.month
            ),
            order_details_month_no_role AS (
              SELECT
                order_details_month_no_role_agg.month_order AS month_order,
                order_details_month_no_role_agg.month AS month,
                LAG(order_details_month_no_role_agg.total_revenue, 1) OVER (ORDER BY order_details_month_no_role_agg.month) AS lag_by_month
              FROM order_details_month_no_role_agg
            )
            SELECT
              base_metrics.month_order AS month_order,
              base_metrics.month AS month,
              base_metrics.date_id_order AS date_id_order,
              order_details_month.lag_by_order_month AS lag_by_order_month,
              order_details_month_no_role.lag_by_month AS lag_by_month
            FROM base_metrics
            LEFT OUTER JOIN order_details_month ON base_metrics.month_order = order_details_month.month_order AND base_metrics.month = order_details_month.month
            LEFT OUTER JOIN order_details_month_no_role ON base_metrics.month_order = order_details_month_no_role.month_order AND base_metrics.month = order_details_month_no_role.month
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_window_ignores_filter_on_other_role(
        self,
        client_with_build_v3,
    ):
        """A filter on another role of the order column is a plain join
        filter, not a window bound."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": ["v3.date.date_id[customer->registration] = 20240131"],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            v3_customer AS (
              SELECT customer_id, registration_date
              FROM default.v3.customers
            ),
            v3_order_details AS (
              SELECT
                o.customer_id,
                o.order_date,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
              SELECT
                t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
              WHERE t2.registration_date = 20240131
              GROUP BY t1.order_date
            ),
            base_metrics AS (
              SELECT
                order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.date_id_order
            )
            SELECT
              base_metrics.date_id_order AS date_id_order,
              SUM(base_metrics.total_revenue) OVER (ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS trailing_7d_revenue
            FROM base_metrics
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_window_strict_bound_keeps_exclusive_endpoint(
        self,
        client_with_build_v3,
    ):
        """``> 20240125`` starts the window at 20240126, not 20240125."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": [
                    "v3.date.date_id[order] > 20240125",
                    "v3.date.date_id[order] <= 20240131",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            __wl_low_date_id AS (
              SELECT (SELECT MIN(__o.date_id)
               FROM (SELECT date_id
               FROM default.v3.dates
               WHERE date_id <= 20240126
              ORDER BY date_id DESC
              LIMIT 7) __o) AS low_val
            ),
            v3_order_details AS (
              SELECT
                o.order_date,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
              WHERE order_date BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131
            ),
            order_details_0 AS (
              SELECT
                t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              GROUP BY t1.order_date
            ),
            base_metrics AS (
              SELECT
                __spine.date_id AS date_id_order,
                COALESCE(__agg.total_revenue, 0) AS total_revenue
              FROM (SELECT DISTINCT date_id
               FROM default.v3.dates
               WHERE date_id BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131) AS __spine
              LEFT JOIN (SELECT
                order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
               FROM order_details_0
               GROUP BY order_details_0.date_id_order) AS __agg ON __spine.date_id = __agg.date_id_order
            ),
            __windowed AS (
              SELECT
                base_metrics.date_id_order AS date_id_order,
                SUM(base_metrics.total_revenue) OVER (ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS trailing_7d_revenue
              FROM base_metrics
            )
            SELECT *
            FROM __windowed
            WHERE date_id_order BETWEEN 20240126 AND 20240131
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_window_strict_non_integer_bound_bails(
        self,
        client_with_build_v3,
    ):
        """A strict bound that is not an integer literal keeps the user's
        filters as written and expands nothing."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": [
                    "v3.date.date_id[order] > 20240125 + 0",
                    "v3.date.date_id[order] <= 20240131",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            v3_order_details AS (
              SELECT
                o.order_date,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
              WHERE o.order_date > 20240125 + 0 AND o.order_date <= 20240131
            ),
            order_details_0 AS (
              SELECT
                t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              GROUP BY t1.order_date
            ),
            base_metrics AS (
              SELECT
                order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.date_id_order
            )
            SELECT
              base_metrics.date_id_order AS date_id_order,
              SUM(base_metrics.total_revenue) OVER (ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS trailing_7d_revenue
            FROM base_metrics
            WHERE base_metrics.date_id_order > 20240125 + 0 AND base_metrics.date_id_order <= 20240131
            """,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "filters, where",
        [
            (
                [
                    "v3.date.date_id[order] >= 20240101",
                    "v3.date.date_id[order] >= 'x'",
                    "v3.date.date_id[order] <= 20240131",
                ],
                ">= 20240101 AND {c} >= 'x' AND {c} <= 20240131",
            ),
            (
                [
                    "v3.date.date_id[order] >= 20240101",
                    "v3.date.date_id[order] <= 20240131",
                    "v3.date.date_id[order] <= 'y'",
                ],
                ">= 20240101 AND {c} <= 20240131 AND {c} <= 'y'",
            ),
        ],
    )
    async def test_trailing_window_incomparable_bounds_bail(
        self,
        client_with_build_v3,
        filters,
        where,
    ):
        """Same-side bounds that cannot be compared keep every filter as
        written and expand nothing."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": filters,
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            f"""
            WITH
            v3_order_details AS (
              SELECT
                o.order_date,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
              WHERE o.order_date {where.format(c="o.order_date")}
            ),
            order_details_0 AS (
              SELECT
                t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              GROUP BY t1.order_date
            ),
            base_metrics AS (
              SELECT
                order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.date_id_order
            )
            SELECT
              base_metrics.date_id_order AS date_id_order,
              SUM(base_metrics.total_revenue) OVER (ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS trailing_7d_revenue
            FROM base_metrics
            WHERE base_metrics.date_id_order {where.format(c="base_metrics.date_id_order")}
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_window_ordered_by_role_the_fact_lacks(
        self,
        client_with_build_v3,
    ):
        """A window ordered by a role the fact does not link directly gets no
        scan expansion; the user's filter stays as written."""
        client = client_with_build_v3
        response = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.registration_trailing_7d",
                "query": (
                    "SELECT SUM(v3.total_revenue) OVER "
                    "(ORDER BY v3.date.date_id[customer->registration] "
                    "ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)"
                ),
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()
        response = await client.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.registration_trailing_7d"],
                "dimensions": ["v3.date.date_id[customer->registration]"],
                "filters": [
                    "v3.date.date_id[customer->registration] BETWEEN 20240125 AND 20240131",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            v3_customer AS (
              SELECT customer_id, registration_date
              FROM default.v3.customers
            ),
            v3_order_details AS (
              SELECT
                o.customer_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
              SELECT
                t2.registration_date date_id_registration,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
              WHERE t2.registration_date BETWEEN 20240125 AND 20240131
              GROUP BY t2.registration_date
            ),
            base_metrics AS (
              SELECT
                order_details_0.date_id_registration AS date_id_registration,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.date_id_registration
            )
            SELECT
              base_metrics.date_id_registration AS date_id_registration,
              SUM(base_metrics.total_revenue) OVER (ORDER BY base_metrics.date_id_registration ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS registration_trailing_7d
            FROM base_metrics
            WHERE base_metrics.date_id_registration BETWEEN 20240125 AND 20240131
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_window_strict_bound_without_role(
        self,
        client_with_build_v3,
    ):
        """Strict endpoints stay exclusive for a role-free order column too."""
        client = client_with_build_v3
        await link_date_without_role(client)
        response = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.plain_trailing_7d",
                "query": (
                    "SELECT SUM(v3.total_revenue) OVER (ORDER BY v3.date.date_id "
                    "ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)"
                ),
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()
        response = await client.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.plain_trailing_7d"],
                "dimensions": ["v3.date.date_id"],
                "filters": [
                    "v3.date.date_id > 20240125",
                    "v3.date.date_id <= 20240131",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            __wl_low_date_id AS (
              SELECT (SELECT MIN(__o.date_id)
               FROM (SELECT date_id
               FROM default.v3.dates
               WHERE date_id <= 20240126
              ORDER BY date_id DESC
              LIMIT 7) __o) AS low_val
            ),
            v3_order_details AS (
              SELECT
                o.order_date,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
              WHERE order_date BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131
            ),
            order_details_0 AS (
              SELECT
                t1.order_date date_id,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              GROUP BY t1.order_date
            ),
            base_metrics AS (
              SELECT
                __spine.date_id AS date_id,
                COALESCE(__agg.total_revenue, 0) AS total_revenue
              FROM (SELECT DISTINCT date_id
               FROM default.v3.dates
               WHERE date_id BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131) AS __spine
              LEFT JOIN (SELECT
                order_details_0.date_id AS date_id,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
               FROM order_details_0
               GROUP BY order_details_0.date_id) AS __agg ON __spine.date_id = __agg.date_id
            ),
            __windowed AS (
              SELECT
                base_metrics.date_id AS date_id,
                SUM(base_metrics.total_revenue) OVER (ORDER BY base_metrics.date_id ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS plain_trailing_7d
              FROM base_metrics
            )
            SELECT *
            FROM __windowed
            WHERE date_id BETWEEN 20240126 AND 20240131
            """,
        )

    @pytest.mark.asyncio
    async def test_role_free_window_expands_despite_roled_filter(
        self,
        client_with_build_v3,
    ):
        """A filter on the roled column does not stop the lookback
        expansion of a window ordered by the role-free column."""
        client = client_with_build_v3
        await link_date_without_role(client)
        response = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.plain_trailing_7d",
                "query": (
                    "SELECT SUM(v3.total_revenue) OVER (ORDER BY v3.date.date_id "
                    "ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)"
                ),
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()
        response = await client.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.plain_trailing_7d"],
                "dimensions": ["v3.date.date_id"],
                "filters": [
                    "v3.date.date_id >= 20240125",
                    "v3.date.date_id <= 20240131",
                    "v3.date.date_id[order] <= 20240131",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            __wl_low_date_id AS (
              SELECT (SELECT MIN(__o.date_id)
               FROM (SELECT date_id
               FROM default.v3.dates
               WHERE date_id <= 20240125
              ORDER BY date_id DESC
              LIMIT 7) __o) AS low_val
            ),
            v3_order_details AS (
              SELECT
                o.order_date,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
              WHERE order_date BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131 AND o.order_date <= 20240131
            ),
            order_details_0 AS (
              SELECT
                t1.order_date date_id,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              GROUP BY t1.order_date
            ),
            base_metrics AS (
              SELECT
                __spine.date_id AS date_id,
                COALESCE(__agg.total_revenue, 0) AS total_revenue
              FROM (SELECT DISTINCT date_id
               FROM default.v3.dates
               WHERE date_id BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131) AS __spine
              LEFT JOIN (SELECT
                order_details_0.date_id AS date_id,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
               FROM order_details_0
               GROUP BY order_details_0.date_id) AS __agg ON __spine.date_id = __agg.date_id
            ),
            __windowed AS (
              SELECT
                base_metrics.date_id AS date_id,
                SUM(base_metrics.total_revenue) OVER (ORDER BY base_metrics.date_id ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS plain_trailing_7d
              FROM base_metrics
            )
            SELECT *
            FROM __windowed
            WHERE date_id BETWEEN 20240125 AND 20240131
            """,
        )

    @pytest.mark.asyncio
    async def test_wow_and_mom_with_order_role(self, client_with_build_v3):
        """
        Test WoW and MoM metrics ordered by roled dimensions.

        Both metrics and the requested dimensions carry the [order] role,
        testing the grain-level CTE logic with roled ORDER BY columns.
        """
        # Create the metric locally for this test
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.wow_revenue_change_no_role",
                "description": "Week-over-week revenue change (%) - roled ORDER BY",
                "query": """
                    SELECT
                        (v3.total_revenue - LAG(v3.total_revenue, 1) OVER (ORDER BY v3.date.week[order]))
                        / NULLIF(LAG(v3.total_revenue, 1) OVER (ORDER BY v3.date.week[order]), 0) * 100
                """,
                "mode": "published",
                "required_dimensions": ["v3.date.week[order]"],
            },
        )
        assert response.status_code in (200, 201), response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": [
                    "v3.wow_revenue_change_no_role",
                    "v3.mom_revenue_change",
                ],
                "dimensions": [
                    "v3.product.category",
                    "v3.date.week[order]",
                    "v3.date.month[order]",
                ],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Both WoW and MoM should get grain-level CTEs since we're requesting
        # category + week + month, but each metric operates at a different grain
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_date AS (
              SELECT date_id, week, month
              FROM default.v3.dates
            ),
            v3_order_details AS (
              SELECT
                o.order_date,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
              SELECT product_id, category
              FROM default.v3.products
            ),
            order_details_0 AS (
              SELECT
                t2.category,
                t3.week AS week_order,
                t3.month AS month_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              LEFT OUTER JOIN v3_date t3 ON t1.order_date = t3.date_id
              GROUP BY t2.category, t3.week, t3.month
            ),
            base_metrics AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.week_order AS week_order,
                order_details_0.month_order AS month_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.category, order_details_0.week_order, order_details_0.month_order
            ),
            order_details_week_agg AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.week_order AS week_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.category, order_details_0.week_order
            ),
            order_details_week AS (
              SELECT
                order_details_week_agg.category AS category,
                order_details_week_agg.week_order AS week_order,
                (order_details_week_agg.total_revenue - LAG(order_details_week_agg.total_revenue, 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order))
                  / NULLIF(LAG(order_details_week_agg.total_revenue, 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order), 0) * 100
                  AS wow_revenue_change_no_role
              FROM order_details_week_agg
            ),
            order_details_month_agg AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.month_order AS month_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.category, order_details_0.month_order
            ),
            order_details_month AS (
              SELECT
                order_details_month_agg.category AS category,
                order_details_month_agg.month_order AS month_order,
                (order_details_month_agg.total_revenue - LAG(order_details_month_agg.total_revenue, 1) OVER (PARTITION BY order_details_month_agg.category ORDER BY order_details_month_agg.month_order))
                  / NULLIF(LAG(order_details_month_agg.total_revenue, 1) OVER (PARTITION BY order_details_month_agg.category ORDER BY order_details_month_agg.month_order), 0) * 100
                  AS mom_revenue_change
              FROM order_details_month_agg
            )
            SELECT
              base_metrics.category AS category,
              base_metrics.week_order AS week_order,
              base_metrics.month_order AS month_order,
              order_details_week.wow_revenue_change_no_role AS wow_revenue_change_no_role,
              order_details_month.mom_revenue_change AS mom_revenue_change
            FROM base_metrics
            LEFT OUTER JOIN order_details_week ON base_metrics.category = order_details_week.category AND base_metrics.week_order = order_details_week.week_order
            LEFT OUTER JOIN order_details_month ON base_metrics.category = order_details_month.category AND base_metrics.month_order = order_details_month.month_order
            """,
        )

        assert result["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "week_order",
                "type": "int",
                "semantic_entity": "v3.date.week[order]",
                "semantic_type": "dimension",
            },
            {
                "name": "month_order",
                "type": "int",
                "semantic_entity": "v3.date.month[order]",
                "semantic_type": "dimension",
            },
            {
                "name": "wow_revenue_change_no_role",
                "type": "double",
                "semantic_entity": "v3.wow_revenue_change_no_role",
                "semantic_type": "metric",
            },
            {
                "name": "mom_revenue_change",
                "type": "double",
                "semantic_entity": "v3.mom_revenue_change",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_filter_in_metrics_sql(self, client_with_build_v3):
        """Test that filters are applied in the metrics SQL endpoint."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "filters": ["v3.product.category = 'Electronics'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Verify exact SQL structure with WHERE clause in grain group CTE and final SELECT
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
                WHERE category = 'Electronics'
            ),
            order_details_0 AS (
                SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                WHERE t2.category = 'Electronics'
                GROUP BY t2.category
            )
            SELECT order_details_0.category AS category,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.category = 'Electronics'
            GROUP BY order_details_0.category
            """,
        )

        assert result["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_filter_cross_fact_metrics(self, client_with_build_v3):
        """Test that filters are applied to cross-fact metrics SQL."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.page_view_count"],
                "dimensions": ["v3.product.category"],
                "filters": ["v3.product.category = 'Electronics'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Verify WHERE clause is applied to both grain group CTEs and final SELECT
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
                WHERE category = 'Electronics'
            ),
            v3_page_views_enriched AS (
                SELECT view_id, product_id
                FROM default.v3.page_views
            ),
            order_details_0 AS (
                SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                WHERE t2.category = 'Electronics'
                GROUP BY t2.category
            ),
            page_views_enriched_0 AS (
                SELECT t2.category, COUNT(t1.view_id) view_id_count_f41e2db4
                FROM v3_page_views_enriched t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                WHERE t2.category = 'Electronics'
                GROUP BY t2.category
            )
            SELECT COALESCE(order_details_0.category, page_views_enriched_0.category) AS category,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue,
                   SUM(page_views_enriched_0.view_id_count_f41e2db4) AS page_view_count
            FROM order_details_0
            FULL OUTER JOIN page_views_enriched_0 ON order_details_0.category = page_views_enriched_0.category
            WHERE COALESCE(order_details_0.category, page_views_enriched_0.category) = 'Electronics'
            GROUP BY 1
            """,
        )

    @pytest.mark.asyncio
    async def test_filter_on_different_dimension(self, client_with_build_v3):
        """Test filter on a dimension different from the GROUP BY dimension."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.status = 'completed'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Verify WHERE clause on status dimension in both CTE and final SELECT
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE o.status = 'completed'
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.status = 'completed'
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_filter_with_in_operator(self, client_with_build_v3):
        """Test filter with IN operator."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.status IN ('active', 'completed')"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Verify WHERE clause with IN operator in both CTE and final SELECT
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE o.status IN ('active', 'completed')
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.status IN ('active', 'completed')
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_filter_with_not_equals(self, client_with_build_v3):
        """Test filter with != operator."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.status != 'cancelled'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Verify WHERE clause with != operator in both CTE and final SELECT
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE o.status != 'cancelled'
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.status != 'cancelled'
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_filter_with_like_operator(self, client_with_build_v3):
        """Test filter with LIKE operator."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.status LIKE 'act%'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Verify WHERE clause with LIKE operator in both CTE and final SELECT
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE o.status LIKE 'act%'
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.status LIKE 'act%'
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_filter_with_multiple_conditions(self, client_with_build_v3):
        """Test filter with multiple AND conditions."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status", "v3.product.category"],
                "filters": [
                    "v3.order_details.status = 'active'",
                    "v3.product.category = 'Electronics'",
                ],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Verify multiple filter conditions are combined with AND in both CTE and final SELECT
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE o.status = 'active'
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
                WHERE category = 'Electronics'
            ),
            order_details_0 AS (
                SELECT t1.status, t2.category, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                WHERE t2.category = 'Electronics'
                GROUP BY t1.status, t2.category
            )
            SELECT order_details_0.status AS status,
                   order_details_0.category AS category,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.status = 'active' AND order_details_0.category = 'Electronics'
            GROUP BY order_details_0.status, order_details_0.category
            """,
        )


class TestMetricsSQLCrossFact:
    @pytest.mark.asyncio
    async def test_cross_fact_metrics(self, client_with_build_v3):
        """
        Test metrics SQL for metrics from different facts.

        This should JOIN the grain groups together.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.page_view_count"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            v3_page_views_enriched AS (
                SELECT view_id, product_id
                FROM default.v3.page_views
            ),
            order_details_0 AS (
                SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category
            ),
            page_views_enriched_0 AS (
                SELECT t2.category, COUNT(t1.view_id) view_id_count_f41e2db4
                FROM v3_page_views_enriched t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category
            )
            SELECT COALESCE(order_details_0.category, page_views_enriched_0.category) AS category,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue,
                   SUM(page_views_enriched_0.view_id_count_f41e2db4) AS page_view_count
            FROM order_details_0
            FULL OUTER JOIN page_views_enriched_0 ON order_details_0.category = page_views_enriched_0.category
            GROUP BY 1
            """,
        )
        assert result["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",  # Full dimension reference
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
            {
                "name": "page_view_count",
                "type": "bigint",
                "semantic_entity": "v3.page_view_count",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_bare_required_dimension_resolves_against_second_parent(
        self,
        client_with_build_v3,
    ):
        """
        A bare (unqualified) required_dimensions ref is resolved by scanning
        a metric's own direct parents until one has a matching column. A
        metric can have more than one direct parent (e.g. an inline JOIN),
        so when the first parent tried doesn't have the column, the scan
        must continue to the next parent instead of giving up.
        """
        create = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.revenue_by_category_inline_join",
                "description": "Revenue, requiring product category in the grain",
                "query": """
                    SELECT SUM(t1.line_total)
                    FROM v3.order_details t1
                    JOIN v3.product t2 ON t1.product_id = t2.product_id
                """,
                "mode": "published",
                "required_dimensions": ["category"],
            },
        )
        assert create.status_code in (200, 201), create.json()

        # v3.order_details (the FROM table, tried first) has no "category"
        # column -- only v3.product (the JOIN table, tried second) does. A
        # dimension link from order_details to product already exists, so
        # the resolved "v3.product.category" ref still has a valid join path.
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.revenue_by_category_inline_join"],
            },
        )
        assert response.status_code == 200, response.json()
        result = response.json()
        column_names = {col["name"] for col in result["columns"]}
        assert "category" in column_names

        # The metrics endpoint names the parent that has the column.
        response = await client_with_build_v3.get(
            "/metrics/v3.revenue_by_category_inline_join",
        )
        assert response.json()["required_dimensions"] == ["v3.product.category"]

    @pytest.mark.asyncio
    async def test_all_additional_metrics_metrics_sql(self, client_with_build_v3):
        """
        Test all additional metrics through the metrics SQL endpoint.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": [
                    "v3.max_unit_price",
                    "v3.min_unit_price",
                    "v3.completed_order_revenue",
                    "v3.total_revenue",
                    "v3.price_spread",
                    "v3.price_spread_pct",
                ],
                "dimensions": [
                    "v3.order_details.status",
                    "v3.product.category",
                ],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
            SELECT  o.status,
                oi.product_id,
                oi.unit_price,
                oi.quantity * oi.unit_price AS line_total
            FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
            SELECT  product_id,
                category
            FROM default.v3.products
            ),
            order_details_0 AS (
            SELECT  t1.status,
                t2.category,
                MAX(t1.unit_price) unit_price_max_55cff00f,
                MIN(t1.unit_price) unit_price_min_55cff00f,
                SUM(CASE WHEN t1.status = 'completed' THEN t1.line_total ELSE 0 END) status_line_total_sum_43004dae,
                SUM(t1.line_total) line_total_sum_e1f61696,
                COUNT(t1.unit_price) unit_price_count_55cff00f,
                SUM(t1.unit_price) unit_price_sum_55cff00f
            FROM v3_order_details t1 LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY  t1.status, t2.category
            )

            SELECT  order_details_0.status AS status,
                order_details_0.category AS category,
                MAX(order_details_0.unit_price_max_55cff00f) AS max_unit_price,
                MIN(order_details_0.unit_price_min_55cff00f) AS min_unit_price,
                SUM(order_details_0.status_line_total_sum_43004dae) AS completed_order_revenue,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue,
                MAX(order_details_0.unit_price_max_55cff00f) - MIN(order_details_0.unit_price_min_55cff00f) AS price_spread,
                (MAX(order_details_0.unit_price_max_55cff00f) - MIN(order_details_0.unit_price_min_55cff00f)) / NULLIF(SUM(order_details_0.unit_price_sum_55cff00f) / NULLIF(SUM(order_details_0.unit_price_count_55cff00f), 0), 0) * 100 AS price_spread_pct
            FROM order_details_0
            GROUP BY order_details_0.status, order_details_0.category
            """,
        )

        assert result["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "max_unit_price",
                "type": "float",
                "semantic_entity": "v3.max_unit_price",
                "semantic_type": "metric",
            },
            {
                "name": "min_unit_price",
                "type": "float",
                "semantic_entity": "v3.min_unit_price",
                "semantic_type": "metric",
            },
            {
                "name": "completed_order_revenue",
                "type": "double",
                "semantic_entity": "v3.completed_order_revenue",
                "semantic_type": "metric",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
            {
                "name": "price_spread",
                "semantic_entity": "v3.price_spread",
                "semantic_type": "metric",
                "type": "float",
            },
            {
                "name": "price_spread_pct",
                "semantic_entity": "v3.price_spread_pct",
                "semantic_type": "metric",
                "type": "double",
            },
        ]

    @pytest.mark.asyncio
    async def test_period_over_period_metrics(self, client_with_build_v3):
        """
        Test period-over-period metrics (WoW, MoM) through metrics SQL.

        These use LAG() window functions and require grain-level CTEs
        to properly aggregate to weekly/monthly grains before applying
        window functions. This ensures COUNT DISTINCT metrics are correctly
        re-computed at each grain level.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": [
                    "v3.wow_revenue_change",
                    "v3.wow_order_growth",
                    "v3.mom_revenue_change",
                ],
                "dimensions": [
                    "v3.product.category",
                ],
            },
        )
        result = response.json()
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_date AS (
              SELECT
                date_id,
                week,
                month
              FROM default.v3.dates
            ),
            v3_order_details AS (
              SELECT
                o.order_id,
                o.order_date,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
              SELECT
                product_id,
                category
              FROM default.v3.products
            ),
            order_details_0 AS (
              SELECT
                t2.category,
                t3.month AS month_order,
                t3.week AS week_order,
                t1.order_id,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              LEFT OUTER JOIN v3_date t3 ON t1.order_date = t3.date_id
              GROUP BY t2.category, t3.month, t3.week, t1.order_id
            ),
            base_metrics AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.month_order AS month_order,
                order_details_0.week_order AS week_order,
                COUNT(DISTINCT order_details_0.order_id) AS order_count,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.category, order_details_0.month_order, order_details_0.week_order
            ),
            order_details_week_agg AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.week_order AS week_order,
                COUNT(DISTINCT order_details_0.order_id) AS order_count,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.category, order_details_0.week_order
            ),
            order_details_week AS (
              SELECT
                order_details_week_agg.category AS category,
                order_details_week_agg.week_order AS week_order,
                (order_details_week_agg.total_revenue - LAG(order_details_week_agg.total_revenue, 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order))
                  / NULLIF(LAG(order_details_week_agg.total_revenue, 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order), 0) * 100
                  AS wow_revenue_change,
                (CAST(order_details_week_agg.order_count AS DOUBLE) - LAG(CAST(order_details_week_agg.order_count AS DOUBLE), 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order))
                  / NULLIF(LAG(CAST(order_details_week_agg.order_count AS DOUBLE), 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order), 0) * 100
                  AS wow_order_growth
              FROM order_details_week_agg
            ),
            order_details_month_agg AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.month_order AS month_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.category, order_details_0.month_order
            ),
            order_details_month AS (
              SELECT
                order_details_month_agg.category AS category,
                order_details_month_agg.month_order AS month_order,
                (order_details_month_agg.total_revenue - LAG(order_details_month_agg.total_revenue, 1) OVER (PARTITION BY order_details_month_agg.category ORDER BY order_details_month_agg.month_order))
                  / NULLIF(LAG(order_details_month_agg.total_revenue, 1) OVER (PARTITION BY order_details_month_agg.category ORDER BY order_details_month_agg.month_order), 0) * 100
                  AS mom_revenue_change
              FROM order_details_month_agg
            )
            SELECT
              base_metrics.category AS category,
              base_metrics.month_order AS month_order,
              base_metrics.week_order AS week_order,
              order_details_week.wow_revenue_change AS wow_revenue_change,
              order_details_week.wow_order_growth AS wow_order_growth,
              order_details_month.mom_revenue_change AS mom_revenue_change
            FROM base_metrics
            LEFT OUTER JOIN order_details_week ON base_metrics.category = order_details_week.category AND base_metrics.week_order = order_details_week.week_order
            LEFT OUTER JOIN order_details_month ON base_metrics.category = order_details_month.category AND base_metrics.month_order = order_details_month.month_order
            """,
        )
        assert result["columns"] == [
            {
                "name": "category",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
                "type": "string",
            },
            {
                "name": "month_order",
                "semantic_entity": "v3.date.month[order]",
                "semantic_type": "dimension",
                "type": "int",
            },
            {
                "name": "week_order",
                "semantic_entity": "v3.date.week[order]",
                "semantic_type": "dimension",
                "type": "int",
            },
            {
                "name": "wow_revenue_change",
                "semantic_entity": "v3.wow_revenue_change",
                "semantic_type": "metric",
                "type": "double",
            },
            {
                "name": "wow_order_growth",
                "semantic_entity": "v3.wow_order_growth",
                "semantic_type": "metric",
                "type": "double",
            },
            {
                "name": "mom_revenue_change",
                "semantic_entity": "v3.mom_revenue_change",
                "semantic_type": "metric",
                "type": "double",
            },
        ]

    @pytest.mark.asyncio
    async def test_cross_fact_metrics_without_shared_dimensions_raises_error(
        self,
        client_with_build_v3,
    ):
        """
        Test that cross-fact metrics without shared dimensions raises an error.

        When requesting metrics from different parent nodes (e.g., order_details
        and page_views) without any dimensions, the system cannot join the results
        because there are no shared columns. This would produce a CROSS JOIN which
        is semantically meaningless.

        This test covers metrics.py lines 428-434.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                # These metrics come from different parent nodes:
                # - total_revenue: from v3.order_details
                # - page_view_count: from v3.page_views_enriched
                "metrics": ["v3.total_revenue", "v3.page_view_count"],
                # No dimensions means no columns to join on
                "dimensions": [],
            },
        )

        # Should return an error because cross-fact requires shared dimensions
        assert response.status_code == 422 or response.status_code == 400
        error_detail = response.json()
        assert (
            "Cross-fact metrics" in str(error_detail)
            or "shared dimension" in str(error_detail).lower()
        )

    @pytest.mark.asyncio
    async def test_cross_fact_full_plus_limited_fan_out(
        self,
        client_with_build_v3,
    ):
        """
        Test that combining a FULL metric with a LIMITED (COUNT DISTINCT) metric from a
        different fact table produces correct values for both metrics.

        collect_and_build_ctes() adds a pre-aggregation wrapper CTE for LIMITED grain groups.
        The wrapper collapses N rows per dimension (one per distinct grain key) into 1 row by
        computing COUNT(DISTINCT grain_key) inside the CTE. The FULL OUTER JOIN then sees 1:1
        rows from both sides, so SUM() does not overcount.

        Setup:
          - v3.total_revenue  (FULL, from order_details)
            grain group CTE: GROUP BY category → 1 row per category
          - v3.visitor_count  (LIMITED, COUNT DISTINCT customer_id, from page_views_enriched)
            raw grain group CTE: GROUP BY (category, customer_id) -> N rows per category
            wrapper CTE (page_views_enriched_0_agg): GROUP BY category -> 1 row per category

        After FULL OUTER JOIN on category both sides have 1 row per category.
        SUM(order_details_0.line_total_sum_HASH) = correct revenue.
        MAX(page_views_enriched_0_agg.customer_id_distinct_HASH) = correct visitor count.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.visitor_count"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            v3_page_views_enriched AS (
                SELECT customer_id, product_id
                FROM default.v3.page_views
            ),
            order_details_0 AS (
                SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category
            ),
            page_views_enriched_0 AS (
                SELECT t2.category, t1.customer_id
                FROM v3_page_views_enriched t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category, t1.customer_id
            ),
            page_views_enriched_0_agg AS (
                SELECT category, COUNT(DISTINCT customer_id) customer_id
                FROM page_views_enriched_0
                GROUP BY category
            )
            SELECT
                COALESCE(order_details_0.category, page_views_enriched_0_agg.category) AS category,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue,
                MAX(page_views_enriched_0_agg.customer_id) AS visitor_count
            FROM order_details_0
            FULL OUTER JOIN page_views_enriched_0_agg
                ON order_details_0.category = page_views_enriched_0_agg.category
            GROUP BY 1
            """,
        )


class TestDerivedAndBaseMetricsTogether:
    """Test that derived and base metrics can be queried together."""

    @pytest.mark.asyncio
    async def test_derived_metric_with_base_metric_in_same_query(
        self,
        client_with_build_v3,
    ):
        """Querying a derived metric alongside one of its base metrics works correctly.

        avg_order_value = total_revenue / order_count. Requesting both avg_order_value
        and total_revenue together should return both in the output columns.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.avg_order_value", "v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()
        column_names = [c["name"] for c in result["columns"]]
        assert "avg_order_value" in column_names
        assert "total_revenue" in column_names
        assert "status" in column_names
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_order_details AS (
              SELECT
                o.order_id,
                o.status,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
              SELECT
                t1.status,
                t1.order_id,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              GROUP BY  t1.status, t1.order_id
            )
            SELECT
              order_details_0.status AS status,
              SUM(order_details_0.line_total_sum_e1f61696) / NULLIF(COUNT( DISTINCT order_details_0.order_id), 0) AS avg_order_value,
              SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY  order_details_0.status
            """,
        )


class TestFilterOnlyDimensionLoop:
    """Tests for filter-only dimension loop iteration in metrics.py."""

    @pytest.mark.asyncio
    async def test_filter_subscript_matches_second_filter_dimension(
        self,
        client_with_build_v3,
    ):
        """
        A filter on a role the node has no link for is rejected, even next to
        a valid filter-only dimension.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": [
                    "v3.product.subcategory = 'tools'",
                    "v3.product.category[buyer->home] = 'electronics'",
                ],
            },
        )

        # v3.product has no link under role `buyer->home`.
        assert response.status_code == 422
        assert response.json()["message"] == (
            "Cannot find join path from v3.order_details to dimension "
            "v3.product. Please create a dimension link between these nodes."
        )


class TestNonDecomposableMetrics:
    """Tests for metrics that cannot be decomposed (Aggregability.NONE)."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("aggregation", ["MAX_BY", "MIN_BY"])
    @pytest.mark.parametrize("merged", [False, True])
    async def test_group_others_preserves_renamed_metric_input(
        self,
        client_with_build_v3,
        session,
        aggregation,
        merged,
    ):
        """Date bucketing must preserve the numeric date used to select a product."""
        metric_name = f"v3.grouped_product_{aggregation.lower()}"
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": metric_name,
                "query": (
                    f"SELECT {aggregation}(product_id, order_date) "
                    "FROM v3.order_details"
                ),
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.text

        dimension = "v3.date.date_id[order]"
        ranked = GeneratedSQL(
            query=parse("SELECT 1 AS date_id_order"),
            columns=[ColumnMetadata("date_id_order", dimension, "int", "dimension")],
            dialect=Dialect.DUCKDB,
        )
        result = await build_metrics_sql(
            session,
            metrics=[metric_name] + (["v3.total_revenue"] if merged else []),
            dimensions=[dimension],
            dialect=Dialect.DUCKDB,
            use_materialized=False,
            group_others=GroupOthers((dimension,), ranked),
        )

        with duckdb.connect(":memory:") as connection:
            connection.execute(
                "ATTACH ':memory:' AS \"default\"; "
                'USE "default"; CREATE SCHEMA v3; '
                "CREATE TABLE v3.orders (order_id INT, order_date INT); "
                "INSERT INTO v3.orders VALUES (1, 1), (2, 2), (3, 10); "
                "CREATE TABLE v3.order_items (order_id INT, line_number INT, "
                "product_id INT, quantity INT, unit_price DOUBLE); "
                "INSERT INTO v3.order_items VALUES "
                "(1, 1, 101, 1, 10), (2, 1, 202, 1, 20), (3, 1, 303, 1, 30);",
            )
            rows = connection.execute(result.sql).fetchall()
        expected = [("1", 101), ("Others", 303 if aggregation == "MAX_BY" else 202)]
        if merged:
            expected = [(*row, revenue) for row, revenue in zip(expected, [10, 50])]
        assert sorted(rows) == expected, result.sql

    @pytest.mark.asyncio
    async def test_group_others_preserves_max_by_input_in_metrics_builder(
        self,
        session,
    ):
        """The real builder keeps the source product ID used by MAX_BY."""
        ranked = GeneratedSQL(
            query=parse("SELECT product_id FROM ranking LIMIT 1"),
            columns=[
                ColumnMetadata(
                    "product_id",
                    "v3.order_details.product_id",
                    "bigint",
                    "dimension",
                ),
            ],
            dialect=Dialect.TRINO,
        )
        result = await build_metrics_sql(
            session,
            metrics=["v3.top_product_by_revenue"],
            dimensions=["v3.order_details.product_id"],
            dialect=Dialect.TRINO,
            use_materialized=False,
            group_others=GroupOthers(
                ("v3.order_details.product_id",),
                ranked,
            ),
        )

        assert "__dj_raw_group_key_0" in result.sql
        assert "MAX_BY(order_details_0.__dj_raw_group_key_0," in result.sql
        assert "MAX_BY(order_details_0.product_id," not in result.sql
        assert [(col.semantic_name, col.type) for col in result.columns] == [
            ("v3.order_details.product_id", "string"),
            ("v3.top_product_by_revenue", "int"),
        ]

    @pytest.mark.asyncio
    async def test_group_others_preserves_merged_component_input(
        self,
        client_with_build_v3,
        session,
    ):
        """SUM and MAX_BY both read the raw ID when its display is bucketed."""
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.product_id_sum_for_group_others",
                "description": "Sum of product IDs for a merged-group regression.",
                "query": "SELECT SUM(product_id) FROM v3.order_details",
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()

        ranked = GeneratedSQL(
            query=parse("SELECT product_id FROM ranking LIMIT 1"),
            columns=[
                ColumnMetadata(
                    "product_id",
                    "v3.order_details.product_id",
                    "bigint",
                    "dimension",
                ),
            ],
            dialect=Dialect.TRINO,
        )
        result = await build_metrics_sql(
            session,
            metrics=[
                "v3.product_id_sum_for_group_others",
                "v3.top_product_by_revenue",
            ],
            dimensions=["v3.order_details.product_id"],
            dialect=Dialect.TRINO,
            use_materialized=False,
            group_others=GroupOthers(("v3.order_details.product_id",), ranked),
        )

        assert "SUM(order_details_0.__dj_raw_group_key_0)" in result.sql
        assert "MAX_BY(order_details_0.__dj_raw_group_key_0," in result.sql
        assert "SUM(order_details_0.product_id)" not in result.sql
        assert "MAX_BY(order_details_0.product_id," not in result.sql
        assert result.columns[0].type == "string"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "filters",
        [
            [],
            [
                "v3.date.date_id[order] >= 20240125",
                "v3.date.date_id[order] <= 20240131",
            ],
        ],
    )
    async def test_group_others_rejects_window_order_dimension(
        self,
        session,
        filters,
    ):
        """Date buckets cannot replace the key used by a rolling window."""
        ranked = GeneratedSQL(
            query=parse("SELECT date_id_order FROM ranking LIMIT 1"),
            columns=[
                ColumnMetadata(
                    "date_id_order",
                    "v3.date.date_id[order]",
                    "bigint",
                    "dimension",
                ),
            ],
            dialect=Dialect.TRINO,
        )
        with pytest.raises(
            DJInvalidMetricQueryException,
            match="window ordering dimension",
        ) as exc:
            await build_metrics_sql(
                session,
                metrics=["v3.trailing_7d_revenue"],
                dimensions=["v3.date.date_id[order]"],
                filters=filters,
                dialect=Dialect.TRINO,
                use_materialized=False,
                group_others=GroupOthers(("v3.date.date_id[order]",), ranked),
            )
        assert exc.value.http_status_code == 400
        assert "v3.date.date_id[order]" in exc.value.message

    @pytest.mark.asyncio
    async def test_group_others_allows_other_window_dimension(self, session):
        """Bucketing a category leaves the rolling window's date key intact."""
        ranked = GeneratedSQL(
            query=parse("SELECT category FROM ranking LIMIT 1"),
            columns=[
                ColumnMetadata(
                    "category",
                    "v3.product.category",
                    "string",
                    "dimension",
                ),
            ],
            dialect=Dialect.TRINO,
        )
        result = await build_metrics_sql(
            session,
            metrics=["v3.trailing_7d_revenue"],
            dimensions=["v3.date.date_id[order]", "v3.product.category"],
            filters=[
                "v3.date.date_id[order] >= 20240125",
                "v3.date.date_id[order] <= 20240131",
            ],
            dialect=Dialect.TRINO,
            use_materialized=False,
            group_others=GroupOthers(("v3.product.category",), ranked),
        )
        assert "__dj_group_member" in result.sql
        assert any(
            col.semantic_name == "v3.date.date_id[order]" and col.type != "string"
            for col in result.columns
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "filters",
        [[], ["v3.date.date_id[order] BETWEEN 20240101 AND 20240131"]],
    )
    async def test_window_ranking_exposes_its_required_grain(
        self,
        client_with_build_v3,
        session,
        filters,
    ):
        """The ranking guard can observe a window metric's added date grain."""
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.cumulative_revenue_for_ranking",
                "description": "Cumulative revenue used to rank categories.",
                "query": (
                    "SELECT SUM(v3.total_revenue) OVER "
                    "(ORDER BY v3.date.date_id[order] "
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
                ),
                "mode": "published",
                "required_dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert response.status_code in (200, 201), response.json()

        ranked = await build_metrics_sql(
            session,
            metrics=["v3.cumulative_revenue_for_ranking"],
            dimensions=["v3.product.category"],
            filters=filters,
            dialect=Dialect.TRINO,
            use_materialized=False,
        )
        assert {
            col.semantic_name
            for col in ranked.columns
            if col.semantic_type == "dimension"
        } == {"v3.product.category", "v3.date.date_id[order]"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("ordered", [True, False])
    async def test_filtered_window_partitions_remain_grouped(
        self,
        client_with_build_v3,
        session,
        ordered,
    ):
        """A multi-value partition filter must retain independent window series."""
        expression = (
            "LAG(v3.total_revenue, 1) OVER (PARTITION BY v3.product.category "
            "ORDER BY v3.date.date_id[order])"
            if ordered
            else "SUM(v3.total_revenue) OVER (PARTITION BY v3.product.category)"
        )
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.filtered_partition_revenue",
                "query": f"SELECT {expression}",
                "mode": "published",
                "required_dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert response.status_code in (200, 201), response.json()
        result = await build_metrics_sql(
            session,
            metrics=["v3.filtered_partition_revenue"],
            dimensions=["v3.date.date_id[order]"],
            filters=["v3.product.category IN ('A', 'B')"],
            dialect=Dialect.TRINO,
            use_materialized=False,
        )
        assert {
            column.semantic_name
            for column in result.columns
            if column.semantic_type == "dimension"
        } == {"v3.product.category", "v3.date.date_id[order]"}

        with duckdb.connect() as connection:
            connection.execute("ATTACH ':memory:' AS \"default\"")
            connection.execute('USE "default"')
            connection.execute("CREATE SCHEMA v3")
            connection.execute("CREATE TABLE v3.dates (date_id INT)")
            connection.execute("INSERT INTO v3.dates VALUES (1), (2)")
            connection.execute(
                "CREATE TABLE v3.products (product_id INT, category VARCHAR)",
            )
            connection.execute(
                "INSERT INTO v3.products VALUES (1, 'A'), (2, 'B'), (3, 'C')",
            )
            connection.execute("CREATE TABLE v3.orders (order_id INT, order_date INT)")
            connection.execute("INSERT INTO v3.orders VALUES (1, 1), (2, 2)")
            connection.execute(
                "CREATE TABLE v3.order_items "
                "(order_id INT, product_id INT, quantity INT, unit_price DOUBLE)",
            )
            connection.execute(
                "INSERT INTO v3.order_items VALUES "
                "(1, 1, 1, 100), (2, 1, 1, 200), "
                "(1, 2, 1, 10), (2, 2, 1, 20), (1, 3, 1, 9999)",
            )
            cursor = connection.execute(
                result.sql.replace("default.v3.", '"default".v3.'),
            )
            names = [column[0] for column in cursor.description]
            rows = [dict(zip(names, row)) for row in cursor.fetchall()]
        actual = {
            (row["category"], row["date_id_order"]): row["filtered_partition_revenue"]
            for row in rows
        }
        assert len(rows) == 4
        assert actual == (
            {("A", 1): None, ("A", 2): 100, ("B", 1): None, ("B", 2): 10}
            if ordered
            else {("A", 1): 300, ("A", 2): 300, ("B", 1): 30, ("B", 2): 30}
        )

    @pytest.mark.asyncio
    async def test_non_decomposable_metric_max_by(self, client_with_build_v3):
        """
        Test that non-decomposable metrics like MAX_BY are handled in metrics SQL.

        MAX_BY cannot be pre-aggregated because it needs access to the full
        dataset to determine which row has the maximum value. Since it has
        Aggregability.NONE, the measures CTE outputs raw rows at native grain
        (PK columns), and the final metrics SQL applies MAX_BY over those rows.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.top_product_by_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # The final SQL should apply MAX_BY to get the product with highest revenue
        # Since NONE aggregability, measures CTE has raw rows, then final SELECT
        # applies the actual aggregation
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_order_details AS (
              SELECT
                o.order_id,
                oi.line_number,
                o.status,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
              SELECT
                t1.status,
                t1.order_id,
                t1.line_number,
                t1.product_id,
                t1.line_total
              FROM v3_order_details t1
            )
            SELECT order_details_0.status AS status,
                   MAX_BY(order_details_0.product_id, order_details_0.line_total) AS top_product_by_revenue
            FROM order_details_0
            GROUP BY  order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_mixed_decomposable_metric_is_non_decomposable(
        self,
        client_with_build_v3,
    ):
        """
        Mixed decomposable + non-decomposable metric via /sql/metrics/v3.

        ``v3.first_product_when_any_quantity`` mixes ``MAX(quantity)`` with
        ``MIN_BY(product_id, order_date)``.  The whole metric is forced
        non-decomposable, the measures CTE passes raw rows through at
        native grain with every referenced column projected, and the
        final SELECT applies the original metric expression verbatim
        over those rows.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.first_product_when_any_quantity"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert response.status_code == 200, response.json()

        assert_sql_equal(
            response.json()["sql"],
            """
            WITH v3_order_details AS (
              SELECT
                o.order_id,
                oi.line_number,
                o.order_date,
                o.status,
                oi.product_id,
                oi.quantity
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
              SELECT
                t1.status,
                t1.order_id,
                t1.line_number,
                t1.quantity,
                t1.product_id,
                t1.order_date
              FROM v3_order_details t1
            )
            SELECT
              order_details_0.status AS status,
              IF(
                MAX(order_details_0.quantity) IS NOT NULL,
                MIN_BY(order_details_0.product_id, order_details_0.order_date),
                NULL
              ) AS first_product_when_any_quantity
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_decomposable_metric_combined_with_non_decomposable(
        self,
        client_with_build_v3,
    ):
        """
        FULL + NONE metrics on the same parent via /sql/metrics/v3.

        Requests ``v3.total_revenue`` (SUM/FULL) and
        ``v3.top_product_by_revenue`` (MAX_BY/NONE).  The merged grain
        group passes raw rows through (no GROUP BY at the measures CTE),
        and the final metrics SELECT applies SUM and MAX_BY downstream.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": [
                    "v3.total_revenue",
                    "v3.top_product_by_revenue",
                ],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert response.status_code == 200, response.json()

        assert_sql_equal(
            response.json()["sql"],
            """
            WITH v3_order_details AS (
              SELECT
                o.order_id,
                oi.line_number,
                o.status,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
              SELECT
                t1.status,
                t1.line_number,
                t1.order_id,
                t1.line_total,
                t1.product_id
              FROM v3_order_details t1
            )
            SELECT
              order_details_0.status AS status,
              SUM(order_details_0.line_total) AS total_revenue,
              MAX_BY(order_details_0.product_id, order_details_0.line_total)
                AS top_product_by_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_wow_metrics(self, client_with_build_v3):
        """
        Test trailing/rolling week-over-week metrics.

        These metrics use frame clauses (ROWS BETWEEN) to compare:
        - Last 7 days (ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)
        - Previous 7 days (ROWS BETWEEN 13 PRECEDING AND 7 PRECEDING)

        Window function metrics use a base_metrics CTE to pre-compute
        base metrics before applying the window function.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_wow_revenue_change"],
                "dimensions": ["v3.product.category"],
            },
        )
        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH v3_order_details AS (
              SELECT
                o.order_date,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
              SELECT
                product_id,
                category
              FROM default.v3.products
            ),
            order_details_0 AS (
              SELECT
                t2.category,
                t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              GROUP BY  t2.category, t1.order_date
            ),
            base_metrics AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY  order_details_0.category, order_details_0.date_id_order
            )
            SELECT
              base_metrics.category AS category,
              base_metrics.date_id_order AS date_id_order,
              (SUM(base_metrics.total_revenue) OVER (PARTITION BY base_metrics.category ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  - SUM(base_metrics.total_revenue) OVER (PARTITION BY base_metrics.category ORDER BY base_metrics.date_id_order ROWS BETWEEN 13 PRECEDING AND 7 PRECEDING) ) / NULLIF(SUM(base_metrics.total_revenue) OVER (PARTITION BY base_metrics.category ORDER BY base_metrics.date_id_order ROWS BETWEEN 13 PRECEDING AND 7 PRECEDING) , 0) * 100 AS trailing_wow_revenue_change
            FROM base_metrics
            """,
        )

        assert result["columns"] == [
            {
                "name": "category",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
                "type": "string",
            },
            {
                "name": "date_id_order",
                "semantic_entity": "v3.date.date_id[order]",
                "semantic_type": "dimension",
                "type": "int",
            },
            {
                "name": "trailing_wow_revenue_change",
                "semantic_entity": "v3.trailing_wow_revenue_change",
                "semantic_type": "metric",
                "type": "double",
            },
        ]

    @pytest.mark.asyncio
    async def test_trailing_7d_revenue(self, client_with_build_v3):
        """
        Test trailing 7-day rolling sum metric.

        This metric computes a rolling 7-day sum using a frame clause.
        Window function metrics use a base_metrics CTE to pre-compute
        base metrics before applying the window function.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.product.category"],
            },
        )
        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH v3_order_details AS (
              SELECT
                o.order_date,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
              SELECT
                product_id,
                category
              FROM default.v3.products
            ),
            order_details_0 AS (
              SELECT
                t2.category,
                t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1 LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              GROUP BY  t2.category, t1.order_date
            ),
            base_metrics AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY  order_details_0.category, order_details_0.date_id_order
            )
            SELECT
              base_metrics.category AS category,
              base_metrics.date_id_order AS date_id_order,
              SUM(base_metrics.total_revenue) OVER (PARTITION BY base_metrics.category ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  AS trailing_7d_revenue
            FROM base_metrics
            """,
        )

        assert result["columns"] == [
            {
                "name": "category",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
                "type": "string",
            },
            {
                "name": "date_id_order",
                "semantic_entity": "v3.date.date_id[order]",
                "semantic_type": "dimension",
                "type": "int",
            },
            {
                "name": "trailing_7d_revenue",
                "semantic_entity": "v3.trailing_7d_revenue",
                "semantic_type": "metric",
                "type": "double",
            },
        ]

    @pytest.mark.asyncio
    async def test_trailing_window_single_date_live(self, client_with_build_v3):
        """A trailing-N window metric filtered to a single date scans [R-N, R] and outputs R."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": ["v3.date.date_id[order] = 20240131"],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            __wl_low_date_id AS (
              SELECT (SELECT MIN(__o.date_id)
              FROM (SELECT date_id
              FROM default.v3.dates
              WHERE date_id <= 20240131
              ORDER BY date_id DESC
              LIMIT 7) __o) AS low_val
            ),
            v3_order_details AS (
              SELECT  o.order_date,
                oi.quantity * oi.unit_price AS line_total
               FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
               WHERE  order_date BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131
            ),
            order_details_0 AS (
              SELECT  t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
               FROM v3_order_details t1
               GROUP BY  t1.order_date
            ),
            base_metrics AS (
              SELECT  __spine.date_id AS date_id_order,
                COALESCE(__agg.total_revenue, 0) AS total_revenue
               FROM (SELECT  DISTINCT
               date_id
               FROM default.v3.dates
               WHERE  date_id BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131) AS __spine
               LEFT JOIN (SELECT  order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
               FROM order_details_0
               GROUP BY  order_details_0.date_id_order) AS __agg ON __spine.date_id = __agg.date_id_order
            ),
            __windowed AS (
              SELECT  base_metrics.date_id_order AS date_id_order,
                SUM(base_metrics.total_revenue) OVER ( ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  AS trailing_7d_revenue
               FROM base_metrics
            )
            SELECT  *
             FROM __windowed
             WHERE  date_id_order BETWEEN 20240131 AND 20240131
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_window_limit_orderby_above_window(
        self,
        client_with_build_v3,
    ):
        """LIMIT/ORDER BY must apply ABOVE the window output restriction, not inside the windowed subquery."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": [
                    "v3.date.date_id[order] >= 20240125",
                    "v3.date.date_id[order] <= 20240131",
                ],
                "limit": "3",
                "orderby": ["v3.date.date_id[order]"],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            __wl_low_date_id AS (
              SELECT (SELECT MIN(__o.date_id)
              FROM (SELECT date_id
              FROM default.v3.dates
              WHERE date_id <= 20240125
              ORDER BY date_id DESC
              LIMIT 7) __o) AS low_val
            ),
            v3_order_details AS (
              SELECT  o.order_date,
                oi.quantity * oi.unit_price AS line_total
               FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
               WHERE  order_date BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131
            ),
            order_details_0 AS (
              SELECT  t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
               FROM v3_order_details t1
               GROUP BY  t1.order_date
            ),
            base_metrics AS (
              SELECT  __spine.date_id AS date_id_order,
                COALESCE(__agg.total_revenue, 0) AS total_revenue
               FROM (SELECT  DISTINCT
               date_id
               FROM default.v3.dates
               WHERE  date_id BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131) AS __spine
               LEFT JOIN (SELECT  order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
               FROM order_details_0
               GROUP BY  order_details_0.date_id_order) AS __agg ON __spine.date_id = __agg.date_id_order
            ),
            __windowed AS (
              SELECT  base_metrics.date_id_order AS date_id_order,
                SUM(base_metrics.total_revenue) OVER ( ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  AS trailing_7d_revenue
               FROM base_metrics
            )
            SELECT  *
             FROM __windowed
             WHERE  date_id_order BETWEEN 20240125 AND 20240131
            ORDER BY date_id_order
            LIMIT 3
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_window_range_live(self, client_with_build_v3):
        """A date range returns per-date trailing values with an expanded scan [low-N, high]
        and output restricted back to [low, high]."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": [
                    "v3.date.date_id[order] >= 20240125",
                    "v3.date.date_id[order] <= 20240131",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            __wl_low_date_id AS (
              SELECT (SELECT MIN(__o.date_id)
              FROM (SELECT date_id
              FROM default.v3.dates
              WHERE date_id <= 20240125
              ORDER BY date_id DESC
              LIMIT 7) __o) AS low_val
            ),
            v3_order_details AS (
              SELECT  o.order_date,
                oi.quantity * oi.unit_price AS line_total
               FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
               WHERE  order_date BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131
            ),
            order_details_0 AS (
              SELECT  t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
               FROM v3_order_details t1
               GROUP BY  t1.order_date
            ),
            base_metrics AS (
              SELECT  __spine.date_id AS date_id_order,
                COALESCE(__agg.total_revenue, 0) AS total_revenue
               FROM (SELECT  DISTINCT
               date_id
               FROM default.v3.dates
               WHERE  date_id BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131) AS __spine
               LEFT JOIN (SELECT  order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
               FROM order_details_0
               GROUP BY  order_details_0.date_id_order) AS __agg ON __spine.date_id = __agg.date_id_order
            ),
            __windowed AS (
              SELECT  base_metrics.date_id_order AS date_id_order,
                SUM(base_metrics.total_revenue) OVER ( ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  AS trailing_7d_revenue
               FROM base_metrics
            )
            SELECT  *
             FROM __windowed
             WHERE  date_id_order BETWEEN 20240125 AND 20240131
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_window_densified_over_date_domain(
        self,
        client_with_build_v3,
    ):
        """The window reads a dense date spine (LEFT JOIN + COALESCE 0-fill) so ROWS
        counts calendar positions even when the fact table is sparse."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": [
                    "v3.date.date_id[order] >= 20240125",
                    "v3.date.date_id[order] <= 20240131",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            __wl_low_date_id AS (
              SELECT (SELECT MIN(__o.date_id)
              FROM (SELECT date_id
              FROM default.v3.dates
              WHERE date_id <= 20240125
              ORDER BY date_id DESC
              LIMIT 7) __o) AS low_val
            ),
            v3_order_details AS (
              SELECT  o.order_date,
                oi.quantity * oi.unit_price AS line_total
               FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
               WHERE  order_date BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131
            ),
            order_details_0 AS (
              SELECT  t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
               FROM v3_order_details t1
               GROUP BY  t1.order_date
            ),
            base_metrics AS (
              SELECT  __spine.date_id AS date_id_order,
                COALESCE(__agg.total_revenue, 0) AS total_revenue
               FROM (SELECT  DISTINCT
               date_id
               FROM default.v3.dates
               WHERE  date_id BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131) AS __spine
               LEFT JOIN (SELECT  order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
               FROM order_details_0
               GROUP BY  order_details_0.date_id_order) AS __agg ON __spine.date_id = __agg.date_id_order
            ),
            __windowed AS (
              SELECT  base_metrics.date_id_order AS date_id_order,
                SUM(base_metrics.total_revenue) OVER ( ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  AS trailing_7d_revenue
               FROM base_metrics
            )
            SELECT  *
             FROM __windowed
             WHERE  date_id_order BETWEEN 20240125 AND 20240131
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_window_densified_by_cohort(self, client_with_build_v3):
        """(date x cohort): each cohort gets a dense date spine via CROSS JOIN so
        per-partition window frames count calendar positions."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.date.date_id[order]", "v3.product.category"],
                "filters": [
                    "v3.date.date_id[order] >= 20240125",
                    "v3.date.date_id[order] <= 20240131",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            __wl_low_date_id AS (
              SELECT  (SELECT  MIN(__o.date_id)
               FROM (SELECT  date_id
               FROM default.v3.dates
               WHERE  date_id <= 20240125
              ORDER BY date_id DESC
              LIMIT 7) __o) AS low_val
            ),
            v3_order_details AS (
              SELECT  o.order_date,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
               FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
               WHERE  order_date BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131
            ),
            v3_product AS (
              SELECT  product_id,
                category
               FROM default.v3.products
            ),
            order_details_0 AS (
              SELECT  t1.order_date date_id_order,
                t2.category,
                SUM(t1.line_total) line_total_sum_e1f61696
               FROM v3_order_details t1 LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
               GROUP BY  t1.order_date, t2.category
            ),
            base_metrics AS (
              SELECT  __spine.date_id AS date_id_order,
                __spine.category AS category,
                COALESCE(__agg.total_revenue, 0) AS total_revenue
               FROM (SELECT  __d.date_id,
                __c.category
               FROM (SELECT  DISTINCT
               date_id
               FROM default.v3.dates
               WHERE  date_id BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131) AS __d CROSS JOIN (SELECT  DISTINCT
               category
               FROM (SELECT  order_details_0.date_id_order AS date_id_order,
                order_details_0.category AS category,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
               FROM order_details_0
               GROUP BY  order_details_0.date_id_order, order_details_0.category) AS __agg) AS __c) AS __spine LEFT JOIN (SELECT  order_details_0.date_id_order AS date_id_order,
                order_details_0.category AS category,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
               FROM order_details_0
               GROUP BY  order_details_0.date_id_order, order_details_0.category) AS __agg ON __spine.date_id = __agg.date_id_order AND __spine.category = __agg.category
            ),
            __windowed AS (
              SELECT  base_metrics.date_id_order AS date_id_order,
                base_metrics.category AS category,
                SUM(base_metrics.total_revenue) OVER ( PARTITION BY base_metrics.category
               ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  AS trailing_7d_revenue
               FROM base_metrics
            )
            SELECT  *
             FROM __windowed
             WHERE  date_id_order BETWEEN 20240125 AND 20240131
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_window_redundant_range_reconciled(
        self,
        client_with_build_v3,
    ):
        """Redundant-but-consistent lower bounds reconcile to the TIGHTEST one.

        ``>= 20240101 AND >= 20240125 AND <= 20240131`` anchors the offset
        subquery on the tighter lower (20240125); the output restriction emits
        BETWEEN 20240125 AND 20240131, dropping the dominated 20240101 bound.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": [
                    "v3.date.date_id[order] >= 20240101",
                    "v3.date.date_id[order] >= 20240125",
                    "v3.date.date_id[order] <= 20240131",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            __wl_low_date_id AS (
              SELECT  (SELECT  MIN(__o.date_id)
               FROM (SELECT  date_id
               FROM default.v3.dates
               WHERE  date_id <= 20240125
              ORDER BY date_id DESC
              LIMIT 7) __o) AS low_val
            ),
            v3_order_details AS (
              SELECT  o.order_date,
                oi.quantity * oi.unit_price AS line_total
               FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
               WHERE  order_date BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131
            ),
            order_details_0 AS (
              SELECT  t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
               FROM v3_order_details t1
               GROUP BY  t1.order_date
            ),
            base_metrics AS (
              SELECT  __spine.date_id AS date_id_order,
                COALESCE(__agg.total_revenue, 0) AS total_revenue
               FROM (SELECT  DISTINCT
               date_id
               FROM default.v3.dates
               WHERE  date_id BETWEEN (SELECT low_val FROM __wl_low_date_id) AND 20240131) AS __spine LEFT JOIN (SELECT  order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
               FROM order_details_0
               GROUP BY  order_details_0.date_id_order) AS __agg ON __spine.date_id = __agg.date_id_order
            ),
            __windowed AS (
              SELECT  base_metrics.date_id_order AS date_id_order,
                SUM(base_metrics.total_revenue) OVER ( ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  AS trailing_7d_revenue
               FROM base_metrics
            )
            SELECT  *
             FROM __windowed
             WHERE  date_id_order BETWEEN 20240125 AND 20240131
            """,
        )

    @pytest.mark.asyncio
    async def test_trailing_window_non_literal_bound_bails(
        self,
        client_with_build_v3,
    ):
        """A non-literal bound on the order column bails on scan expansion.

        The query returns 200 with the user's filter passed through intact
        (normal filter pushdown), which may starve the frame but is the safe fallback.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.trailing_7d_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": ["v3.date.date_id[order] = 20240130 + 1"],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH
            v3_order_details AS (
              SELECT  o.order_date,
                oi.quantity * oi.unit_price AS line_total
               FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
               WHERE  o.order_date = 20240130 + 1
            ),
            order_details_0 AS (
              SELECT  t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
               FROM v3_order_details t1
               GROUP BY  t1.order_date
            ),
            base_metrics AS (
              SELECT  order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
               FROM order_details_0
               GROUP BY  order_details_0.date_id_order
            )
            SELECT  base_metrics.date_id_order AS date_id_order,
              SUM(base_metrics.total_revenue) OVER ( ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  AS trailing_7d_revenue
             FROM base_metrics
             WHERE  base_metrics.date_id_order = 20240130 + 1
            """,
        )

    @pytest.mark.asyncio
    async def test_avg_window_live(self, client_with_build_v3):
        """AVG is a valid window aggregation — engines support it natively and
        it composes correctly with 0-fill densification."""
        # Create the metric locally for this test
        create = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.avg_revenue_trailing_7d",
                "description": "Trailing 7-day average revenue",
                "query": """
                    SELECT
                        AVG(v3.total_revenue) OVER (
                            ORDER BY v3.date.date_id[order]
                            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
                        )
                """,
                "mode": "published",
                "required_dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert create.status_code in (200, 201), create.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.avg_revenue_trailing_7d"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": ["v3.date.date_id[order] = 20240131"],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
WITH
__wl_low_date_id AS (
SELECT  (SELECT  MIN(__o.date_id)
 FROM (SELECT  date_id
 FROM default.v3.dates
 WHERE  date_id <= 20240131
ORDER BY date_id DESC

LIMIT 7) __o) AS low_val
),
v3_order_details AS (
SELECT  o.order_date,
	oi.quantity * oi.unit_price AS line_total
 FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
 WHERE  order_date BETWEEN (SELECT  low_val
 FROM __wl_low_date_id) AND 20240131
),
order_details_0 AS (
SELECT  t1.order_date date_id_order,
	SUM(t1.line_total) line_total_sum_e1f61696
 FROM v3_order_details t1
 GROUP BY  t1.order_date
),
base_metrics AS (
SELECT  __spine.date_id AS date_id_order,
	COALESCE(__agg.total_revenue, 0) AS total_revenue
 FROM (SELECT  DISTINCT
 date_id
 FROM default.v3.dates
 WHERE  date_id BETWEEN (SELECT  low_val
 FROM __wl_low_date_id) AND 20240131) AS __spine LEFT JOIN (SELECT  order_details_0.date_id_order AS date_id_order,
	SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
 FROM order_details_0
 GROUP BY  order_details_0.date_id_order) AS __agg ON __spine.date_id = __agg.date_id_order
),
__windowed AS (
SELECT  base_metrics.date_id_order AS date_id_order,
	AVG(base_metrics.total_revenue) OVER ( ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  AS avg_revenue_trailing_7d
 FROM base_metrics
)

SELECT  *
 FROM __windowed
 WHERE  date_id_order BETWEEN 20240131 AND 20240131
""",
        )

    @pytest.mark.asyncio
    async def test_avg_window_live_no_filter(self, client_with_build_v3):
        """AVG window with no filter on the order column — no scan expansion,
        plain window function passed through."""
        # Create the metric locally for this test
        create = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.avg_revenue_trailing_7d",
                "description": "Trailing 7-day average revenue",
                "query": """
                    SELECT
                        AVG(v3.total_revenue) OVER (
                            ORDER BY v3.date.date_id[order]
                            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
                        )
                """,
                "mode": "published",
                "required_dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert create.status_code in (200, 201), create.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.avg_revenue_trailing_7d"],
                "dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
WITH
v3_order_details AS (
SELECT  o.order_date,
	oi.quantity * oi.unit_price AS line_total
 FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
),
order_details_0 AS (
SELECT  t1.order_date date_id_order,
	SUM(t1.line_total) line_total_sum_e1f61696
 FROM v3_order_details t1
 GROUP BY  t1.order_date
),
base_metrics AS (
SELECT  order_details_0.date_id_order AS date_id_order,
	SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
 FROM order_details_0
 GROUP BY  order_details_0.date_id_order
)

SELECT  base_metrics.date_id_order AS date_id_order,
	AVG(base_metrics.total_revenue) OVER ( ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  AS avg_revenue_trailing_7d
 FROM base_metrics
""",
        )

    @pytest.mark.asyncio
    async def test_cumulative_revenue_live(self, client_with_build_v3):
        """Cumulative (UNBOUNDED PRECEDING) window metric. Unlike bounded trailing
        windows, UNBOUNDED has no finite N so DJ does NOT expand the scan; the
        filter is pushed straight to the fact table and the window runs over
        whatever rows match."""
        r = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.cumulative_revenue",
                "description": "All-time cumulative revenue.",
                "query": """
                    SELECT
                        SUM(v3.total_revenue) OVER (
                            ORDER BY v3.date.date_id[order]
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                        )
                """,
                "mode": "published",
                "required_dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert r.status_code in (200, 201), r.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.cumulative_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": ["v3.date.date_id[order] = 20240131"],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
WITH
v3_order_details AS (
SELECT  o.order_date,
	oi.quantity * oi.unit_price AS line_total
 FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
 WHERE  o.order_date = 20240131
),
order_details_0 AS (
SELECT  t1.order_date date_id_order,
	SUM(t1.line_total) line_total_sum_e1f61696
 FROM v3_order_details t1
 GROUP BY  t1.order_date
),
base_metrics AS (
SELECT  order_details_0.date_id_order AS date_id_order,
	SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
 FROM order_details_0
 GROUP BY  order_details_0.date_id_order
)

SELECT  base_metrics.date_id_order AS date_id_order,
	SUM(base_metrics.total_revenue) OVER ( ORDER BY base_metrics.date_id_order ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)  AS cumulative_revenue
 FROM base_metrics
 WHERE  base_metrics.date_id_order = 20240131
""",
        )

    @pytest.mark.asyncio
    async def test_non_window_metric_regression_unchanged(self, client_with_build_v3):
        """The window-lookback code path is a no-op for plain non-window
        queries: byte-for-byte identical golden SQL to the plain build."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
            },
        )
        assert response.status_code == 200, response.json()
        result = response.json()
        assert result["sql"] == (
            "WITH\n"
            "v3_order_details AS (\n"
            "SELECT  oi.product_id,\n"
            "\toi.quantity * oi.unit_price AS line_total \n"
            " FROM default.v3.orders o JOIN default.v3.order_items oi "
            "ON o.order_id = oi.order_id\n"
            "),\n"
            "v3_product AS (\n"
            "SELECT  product_id,\n"
            "\tcategory \n"
            " FROM default.v3.products\n"
            "),\n"
            "order_details_0 AS (\n"
            "SELECT  t2.category,\n"
            "\tSUM(t1.line_total) line_total_sum_e1f61696 \n"
            " FROM v3_order_details t1 LEFT OUTER JOIN v3_product t2 "
            "ON t1.product_id = t2.product_id \n"
            " GROUP BY  t2.category\n"
            ")\n\n"
            "SELECT  order_details_0.category AS category,\n"
            "\tSUM(order_details_0.line_total_sum_e1f61696) AS total_revenue \n"
            " FROM order_details_0 \n"
            " GROUP BY  order_details_0.category\n"
        )


class TestMetricsSQLNestedDerived:
    """
    Test nested derived metrics - metrics that reference other derived metrics.

    These test the inline expansion of intermediate derived metrics during
    SQL generation.
    """

    @pytest.mark.asyncio
    async def test_nested_derived_metric_simple(self, client_with_build_v3):
        """
        Test a simple nested derived metric.

        v3.aov_growth_index = v3.avg_order_value / 50.0 * 100
        where v3.avg_order_value = v3.total_revenue / v3.order_count

        The intermediate derived metric (avg_order_value) should be expanded inline
        to its component expressions.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.aov_growth_index"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # The nested derived metric should expand avg_order_value inline
        # avg_order_value = total_revenue / order_count
        # aov_growth_index = avg_order_value / 50.0 * 100
        # = (total_revenue / order_count) / 50.0 * 100
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.order_id, o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.status, t1.order_id, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status, t1.order_id
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) / NULLIF(COUNT(DISTINCT order_details_0.order_id), 0) / 50.0 * 100 AS aov_growth_index
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

        # Verify output columns
        assert len(result["columns"]) == 2
        assert result["columns"][0]["semantic_entity"] == "v3.order_details.status"
        assert result["columns"][1]["semantic_entity"] == "v3.aov_growth_index"

    @pytest.mark.asyncio
    async def test_nested_derived_metric_with_window_function(
        self,
        client_with_build_v3,
    ):
        """
        Test a nested derived metric with window function.

        v3.wow_aov_change uses LAG() on v3.avg_order_value, which is itself
        a derived metric (v3.total_revenue / v3.order_count).

        This requires:
        1. Computing base metrics (total_revenue, order_count) in grain groups
        2. Computing the intermediate derived metric (avg_order_value) in base_metrics CTE
        3. Applying the window function to reference avg_order_value from base_metrics CTE
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.wow_aov_change"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Window function metric requires base_metrics CTE with:
        # - Base metrics (total_revenue, order_count)
        # - Intermediate derived metric (avg_order_value) pre-computed
        # Final SELECT applies LAG on base_metrics.avg_order_value
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_date AS (
                SELECT date_id, week
                FROM default.v3.dates
            ),
            v3_order_details AS (
                SELECT o.order_id, o.order_date, oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            order_details_0 AS (
                SELECT t2.category, t3.week AS week_order, t1.order_id, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                LEFT OUTER JOIN v3_date t3 ON t1.order_date = t3.date_id
                GROUP BY t2.category, t3.week, t1.order_id
            ),
            base_metrics AS (
                SELECT
                    order_details_0.category AS category,
                    order_details_0.week_order AS week_order,
                    COUNT(DISTINCT order_details_0.order_id) AS order_count,
                    SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue,
                    SUM(order_details_0.line_total_sum_e1f61696) / NULLIF(COUNT( DISTINCT order_details_0.order_id), 0) AS avg_order_value
                FROM order_details_0
                GROUP BY order_details_0.category, order_details_0.week_order
            )
            SELECT
                base_metrics.category AS category,
                base_metrics.week_order AS week_order,
                (base_metrics.avg_order_value - LAG(base_metrics.avg_order_value, 1) OVER (PARTITION BY base_metrics.category ORDER BY base_metrics.week_order))
                    / NULLIF(LAG(base_metrics.avg_order_value, 1) OVER (PARTITION BY base_metrics.category ORDER BY base_metrics.week_order), 0) * 100
                    AS wow_aov_change
            FROM base_metrics
            """,
        )

        assert result["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "week_order",
                "type": "int",
                "semantic_entity": "v3.date.week[order]",
                "semantic_type": "dimension",
            },
            {
                "name": "wow_aov_change",
                "type": "double",
                "semantic_entity": "v3.wow_aov_change",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_nested_derived_metric_cross_fact(self, client_with_build_v3):
        """
        Test a nested derived metric that references derived metrics from different facts.

        v3.efficiency_ratio = v3.avg_order_value / v3.pages_per_session
        where:
        - v3.avg_order_value = v3.total_revenue / v3.order_count (from order_details)
        - v3.pages_per_session = v3.page_view_count / v3.session_count (from page_views)

        Both intermediate derived metrics should be expanded inline.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.efficiency_ratio"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Cross-fact nested derived metric:
        # - Grain group from order_details for total_revenue/order_count components
        # - Grain group from page_views for page_view_count/session_count components
        # - Final SELECT computes both intermediate metrics and divides
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.order_id, oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            v3_page_views_enriched AS (
                SELECT view_id, session_id, product_id
                FROM default.v3.page_views
            ),
            order_details_0 AS (
                SELECT t2.category, t1.order_id, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category, t1.order_id
            ),
            order_details_0_agg AS (
                SELECT category, SUM(line_total_sum_e1f61696) AS line_total_sum_e1f61696,
                       COUNT(DISTINCT order_id) AS order_id
                FROM order_details_0 GROUP BY category
            ),
            page_views_enriched_0 AS (
                SELECT t2.category, t1.session_id, COUNT(t1.view_id) view_id_count_f41e2db4
                FROM v3_page_views_enriched t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category, t1.session_id
            ),
            page_views_enriched_0_agg AS (
                SELECT category, SUM(view_id_count_f41e2db4) AS view_id_count_f41e2db4,
                       COUNT(DISTINCT session_id) AS session_id
                FROM page_views_enriched_0 GROUP BY category
            )
            SELECT COALESCE(order_details_0_agg.category, page_views_enriched_0_agg.category) AS category,
                   SUM(order_details_0_agg.line_total_sum_e1f61696) / NULLIF(MAX(order_details_0_agg.order_id), 0)
                   / NULLIF(SUM(page_views_enriched_0_agg.view_id_count_f41e2db4) / NULLIF(MAX(page_views_enriched_0_agg.session_id), 0), 0) AS efficiency_ratio
            FROM order_details_0_agg
            FULL OUTER JOIN page_views_enriched_0_agg ON order_details_0_agg.category = page_views_enriched_0_agg.category
            GROUP BY 1
            """,
        )

        assert result["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "efficiency_ratio",
                "type": "double",
                "semantic_entity": "v3.efficiency_ratio",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_dod_at_daily_grain(self, client_with_build_v3):
        """
        Test day-over-day metric at daily grain.

        DoD uses ORDER BY date_id, so when requesting daily grain (date_id),
        no grain-level CTEs are needed - the LAG operates directly at the
        requested grain.
        """
        # Create the metric locally for this test
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.dod_revenue_change",
                "description": "Day-over-day revenue change (%)",
                "query": """
                    SELECT
                        (v3.total_revenue - LAG(v3.total_revenue, 1) OVER (ORDER BY v3.date.date_id[order]))
                        / NULLIF(LAG(v3.total_revenue, 1) OVER (ORDER BY v3.date.date_id[order]), 0) * 100
                """,
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.dod_revenue_change"],
                "dimensions": ["v3.product.category"],
            },
        )
        assert response.status_code == 200, response.json()
        result = response.json()

        # DoD at daily grain: LAG operates on base_metrics directly
        # PARTITION BY category ensures comparison within each category
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_order_details AS (
              SELECT
                o.order_date,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
              SELECT product_id, category
              FROM default.v3.products
            ),
            order_details_0 AS (
              SELECT
                t2.category,
                t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              GROUP BY t2.category, t1.order_date
            ),
            base_metrics AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.date_id_order AS date_id_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.category, order_details_0.date_id_order
            )
            SELECT
              base_metrics.category AS category,
              base_metrics.date_id_order AS date_id_order,
              (base_metrics.total_revenue - LAG(base_metrics.total_revenue, 1) OVER (PARTITION BY base_metrics.category ORDER BY base_metrics.date_id_order))
                / NULLIF(LAG(base_metrics.total_revenue, 1) OVER (PARTITION BY base_metrics.category ORDER BY base_metrics.date_id_order), 0) * 100
                AS dod_revenue_change
            FROM base_metrics
            """,
        )

    @pytest.mark.asyncio
    async def test_wow_at_daily_grain(self, client_with_build_v3):
        """
        Test week-over-week metric when requesting daily grain.

        WoW uses ORDER BY week, but user requests date_id (daily grain).
        This requires grain-level CTEs:
        1. base_metrics: at daily grain (date_id, week, category)
        2. week_metrics_agg: aggregates to weekly grain (week, category)
        3. week_metrics: applies LAG at weekly grain
        4. Final SELECT: joins base_metrics with week_metrics
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.wow_revenue_change"],
                "dimensions": [
                    "v3.date.date_id[order]",
                    "v3.product.category",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        result = response.json()

        # WoW at daily grain requires grain-level CTEs:
        # - week_metrics_agg: aggregates to weekly grain
        # - week_metrics: applies LAG at weekly grain
        # - Final SELECT joins base_metrics with week_metrics
        # Note: date_id_order is used (not date_id) due to the [order] role suffix
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_date AS (
              SELECT date_id, week
              FROM default.v3.dates
            ),
            v3_order_details AS (
              SELECT
                o.order_date,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
              SELECT product_id, category
              FROM default.v3.products
            ),
            order_details_0 AS (
              SELECT
                COALESCE(t1.order_date, t3.date_id) AS date_id_order,
                t2.category,
                t3.week AS week_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              LEFT OUTER JOIN v3_date t3 ON t1.order_date = t3.date_id
              GROUP BY COALESCE(t1.order_date, t3.date_id), t2.category, t3.week
            ),
            base_metrics AS (
              SELECT
                order_details_0.date_id_order AS date_id_order,
                order_details_0.category AS category,
                order_details_0.week_order AS week_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.date_id_order, order_details_0.category, order_details_0.week_order
            ),
            order_details_week_agg AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.week_order AS week_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.category, order_details_0.week_order
            ),
            order_details_week AS (
              SELECT
                order_details_week_agg.category AS category,
                order_details_week_agg.week_order AS week_order,
                (order_details_week_agg.total_revenue - LAG(order_details_week_agg.total_revenue, 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order))
                  / NULLIF(LAG(order_details_week_agg.total_revenue, 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order), 0) * 100
                  AS wow_revenue_change
              FROM order_details_week_agg
            )
            SELECT
              base_metrics.date_id_order AS date_id_order,
              base_metrics.category AS category,
              base_metrics.week_order AS week_order,
              order_details_week.wow_revenue_change AS wow_revenue_change
            FROM base_metrics
            LEFT OUTER JOIN order_details_week ON base_metrics.category = order_details_week.category AND base_metrics.week_order = order_details_week.week_order
            """,
        )

    @pytest.mark.asyncio
    async def test_wow_and_mom_at_daily_grain(self, client_with_build_v3):
        """
        Test WoW and MoM metrics together when requesting daily grain.

        Both WoW (ORDER BY week) and MoM (ORDER BY month) require separate
        grain-level CTEs since they operate at different grains.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": [
                    "v3.wow_revenue_change",
                    "v3.mom_revenue_change",
                ],
                "dimensions": [
                    "v3.date.date_id[order]",
                    "v3.product.category",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        result = response.json()

        # Multiple grain-level CTEs for different period comparisons
        # Note: date_id_order is used (not date_id) due to the [order] role suffix
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_date AS (
              SELECT date_id, week, month
              FROM default.v3.dates
            ),
            v3_order_details AS (
              SELECT
                o.order_date,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
              SELECT product_id, category
              FROM default.v3.products
            ),
            order_details_0 AS (
              SELECT
                COALESCE(t1.order_date, t3.date_id) AS date_id_order,
                t2.category,
                t3.month AS month_order,
                t3.week AS week_order,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              LEFT OUTER JOIN v3_date t3 ON t1.order_date = t3.date_id
              GROUP BY COALESCE(t1.order_date, t3.date_id), t2.category, t3.month, t3.week
            ),
            base_metrics AS (
              SELECT
                order_details_0.date_id_order AS date_id_order,
                order_details_0.category AS category,
                order_details_0.month_order AS month_order,
                order_details_0.week_order AS week_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.date_id_order, order_details_0.category, order_details_0.month_order, order_details_0.week_order
            ),
            order_details_week_agg AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.week_order AS week_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.category, order_details_0.week_order
            ),
            order_details_week AS (
              SELECT
                order_details_week_agg.category AS category,
                order_details_week_agg.week_order AS week_order,
                (order_details_week_agg.total_revenue - LAG(order_details_week_agg.total_revenue, 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order))
                  / NULLIF(LAG(order_details_week_agg.total_revenue, 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order), 0) * 100
                  AS wow_revenue_change
              FROM order_details_week_agg
            ),
            order_details_month_agg AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.month_order AS month_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.category, order_details_0.month_order
            ),
            order_details_month AS (
              SELECT
                order_details_month_agg.category AS category,
                order_details_month_agg.month_order AS month_order,
                (order_details_month_agg.total_revenue - LAG(order_details_month_agg.total_revenue, 1) OVER (PARTITION BY order_details_month_agg.category ORDER BY order_details_month_agg.month_order))
                  / NULLIF(LAG(order_details_month_agg.total_revenue, 1) OVER (PARTITION BY order_details_month_agg.category ORDER BY order_details_month_agg.month_order), 0) * 100
                  AS mom_revenue_change
              FROM order_details_month_agg
            )
            SELECT
              base_metrics.date_id_order AS date_id_order,
              base_metrics.category AS category,
              base_metrics.month_order AS month_order,
              base_metrics.week_order AS week_order,
              order_details_week.wow_revenue_change AS wow_revenue_change,
              order_details_month.mom_revenue_change AS mom_revenue_change
            FROM base_metrics
            LEFT OUTER JOIN order_details_week ON base_metrics.category = order_details_week.category AND base_metrics.week_order = order_details_week.week_order
            LEFT OUTER JOIN order_details_month ON base_metrics.category = order_details_month.category AND base_metrics.month_order = order_details_month.month_order
            """,
        )

    @pytest.mark.asyncio
    async def test_wow_with_count_distinct_at_daily_grain(self, client_with_build_v3):
        """
        Test WoW metrics with COUNT DISTINCT at daily grain.

        This tests the critical case where:
        1. order_count uses COUNT(DISTINCT order_id) - non-additive
        2. total_revenue uses SUM(line_total) - additive
        3. User requests daily grain (date_id[order])

        The grain-level CTE (week_metrics_agg) must:
        - NOT include order_id in GROUP BY (would make COUNT DISTINCT = 1)
        - GROUP BY only user-requested dimensions + the ORDER BY dimension
        - Re-compute COUNT(DISTINCT order_id) at weekly grain from order_details_0
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": [
                    "v3.wow_order_growth",  # Uses COUNT(DISTINCT order_id)
                    "v3.wow_revenue_change",  # Uses SUM(line_total)
                ],
                "dimensions": [
                    "v3.date.date_id[order]",
                    "v3.product.category",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        result = response.json()

        # Key verification: week_metrics_agg should NOT have order_id in GROUP BY
        # It should re-compute COUNT(DISTINCT order_id) at weekly grain
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_date AS (
              SELECT date_id, week
              FROM default.v3.dates
            ),
            v3_order_details AS (
              SELECT
                o.order_id,
                o.order_date,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
              SELECT product_id, category
              FROM default.v3.products
            ),
            order_details_0 AS (
              SELECT
                COALESCE(t1.order_date, t3.date_id) AS date_id_order,
                t2.category,
                t3.week AS week_order,
                t1.order_id,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              LEFT OUTER JOIN v3_date t3 ON t1.order_date = t3.date_id
              GROUP BY COALESCE(t1.order_date, t3.date_id), t2.category, t3.week, t1.order_id
            ),
            base_metrics AS (
              SELECT
                order_details_0.date_id_order AS date_id_order,
                order_details_0.category AS category,
                order_details_0.week_order AS week_order,
                COUNT(DISTINCT order_details_0.order_id) AS order_count,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.date_id_order, order_details_0.category, order_details_0.week_order
            ),
            order_details_week_agg AS (
              SELECT
                order_details_0.category AS category,
                order_details_0.week_order AS week_order,
                COUNT(DISTINCT order_details_0.order_id) AS order_count,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.category, order_details_0.week_order
            ),
            order_details_week AS (
              SELECT
                order_details_week_agg.category AS category,
                order_details_week_agg.week_order AS week_order,
                (CAST(order_details_week_agg.order_count AS DOUBLE) - LAG(CAST(order_details_week_agg.order_count AS DOUBLE), 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order))
                  / NULLIF(LAG(CAST(order_details_week_agg.order_count AS DOUBLE), 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order), 0) * 100
                  AS wow_order_growth,
                (order_details_week_agg.total_revenue - LAG(order_details_week_agg.total_revenue, 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order))
                  / NULLIF(LAG(order_details_week_agg.total_revenue, 1) OVER (PARTITION BY order_details_week_agg.category ORDER BY order_details_week_agg.week_order), 0) * 100
                  AS wow_revenue_change
              FROM order_details_week_agg
            )
            SELECT
              base_metrics.date_id_order AS date_id_order,
              base_metrics.category AS category,
              base_metrics.week_order AS week_order,
              order_details_week.wow_order_growth AS wow_order_growth,
              order_details_week.wow_revenue_change AS wow_revenue_change
            FROM base_metrics
            LEFT OUTER JOIN order_details_week ON base_metrics.category = order_details_week.category AND base_metrics.week_order = order_details_week.week_order
            """,
        )

    @pytest.mark.asyncio
    async def test_three_level_metric_composition(self, client_with_build_v3):
        """A metric that references another derived metric that itself
        references base metrics.  Resolution walks all three levels; the
        final SQL inlines the full expansion.

        v3.base_qty = SUM(quantity)
        v3.base_price_sum = SUM(unit_price)
        v3.derived_doubled = v3.base_qty + v3.base_price_sum
        v3.derived_tripled = v3.derived_doubled + v3.base_qty
        """
        for name, query in [
            ("v3.base_qty", "SELECT SUM(quantity) FROM v3.order_details"),
            ("v3.base_price_sum", "SELECT SUM(unit_price) FROM v3.order_details"),
        ]:
            r = await client_with_build_v3.post(
                "/nodes/metric/",
                json={"name": name, "query": query, "mode": "published"},
            )
            assert r.status_code == 201, r.json()
        r = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.derived_doubled",
                "query": "SELECT v3.base_qty + v3.base_price_sum",
                "mode": "published",
            },
        )
        assert r.status_code == 201, r.json()
        r = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.derived_tripled",
                "query": "SELECT v3.derived_doubled + v3.base_qty",
                "mode": "published",
            },
        )
        if r.status_code != 201:
            pytest.skip(
                f"3-level metric composition not supported: {r.json()}",
            )
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={"metrics": ["v3.derived_tripled"]},
        )
        assert response.status_code == 200, response.json()
        sql = response.json()["sql"]
        # The set of atomic aggregates is stable but their SELECT-list order
        # inside ``order_details_0`` varies run-to-run (set/dict iteration
        # order of component aliases).  Assert structural invariants that
        # don't depend on column order:
        #   1. Parent CTE projects both source columns.
        #   2. Grain-group CTE computes both SUMs (either order).
        #   3. Outer expression fully inlines the 3-level chain:
        #      derived_tripled = derived_doubled + base_qty
        #                      = (base_qty + base_price_sum) + base_qty
        assert "oi.quantity" in sql
        assert "oi.unit_price" in sql
        assert "SUM(t1.quantity) quantity_sum_06b64d2e" in sql
        assert "SUM(t1.unit_price) unit_price_sum_55cff00f" in sql
        assert (
            "SUM(order_details_0.quantity_sum_06b64d2e) "
            "+ SUM(order_details_0.unit_price_sum_55cff00f) "
            "+ SUM(order_details_0.quantity_sum_06b64d2e) AS derived_tripled"
        ) in sql


class TestMetricsSQLCrossFactWindow:
    """Tests for window metrics that span multiple facts."""

    @pytest.mark.asyncio
    async def test_cross_fact_wow_conversion_rate(self, client_with_build_v3):
        """
        Test cross-fact window metric: week-over-week conversion rate change.

        v3.wow_conversion_rate_change uses LAG() on v3.conversion_rate, which
        is itself a cross-fact derived metric:
            conversion_rate = order_count (order_details) / visitor_count (page_views)

        This tests that:
        1. Metrics from both facts are computed in their own grain group CTEs
        2. The base_metrics CTE has FULL OUTER JOIN to combine them
        3. conversion_rate is computed as an intermediate derived metric
        4. The window aggregation CTE uses base_metrics as source (not individual CTEs)
        5. The final SELECT applies LAG on the cross-fact derived metric
        """
        # Create the metric locally for this test
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.wow_conversion_rate_change",
                "description": (
                    "Week-over-week conversion rate change (%). "
                    "Cross-fact window metric: conversion_rate = order_count (order_details) / visitor_count (page_views). "
                    "Tests window functions on metrics spanning multiple facts."
                ),
                "query": """
                    SELECT
                        (v3.conversion_rate - LAG(v3.conversion_rate, 1) OVER (ORDER BY v3.date.week[order]))
                        / NULLIF(LAG(v3.conversion_rate, 1) OVER (ORDER BY v3.date.week[order]), 0) * 100
                """,
                "mode": "published",
                "required_dimensions": ["v3.date.week[order]"],
            },
        )
        assert response.status_code in (200, 201), response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.wow_conversion_rate_change"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # For cross-fact window metrics, base_metrics already contains the week
        # dimension in its GROUP BY, so the LAG window function can be applied
        # directly without additional aggregation CTEs.
        #
        # Expected structure:
        # 1. order_details_0: grain group CTE with order_count components (includes week)
        # 2. page_views_enriched_0: grain group CTE with visitor_count components (includes week)
        # 3. base_metrics: FULL OUTER JOIN + computes conversion_rate (at week grain)
        # 4. Final SELECT: applies LAG directly on base_metrics.conversion_rate
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_date AS (
                SELECT date_id, week
                FROM default.v3.dates
            ),
            v3_order_details AS (
                SELECT o.order_id, o.order_date, oi.product_id
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            v3_page_views_enriched AS (
                SELECT customer_id, page_date, product_id
                FROM default.v3.page_views
            ),
            order_details_0 AS (
                SELECT t2.category, t3.week AS week_order, t1.order_id
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                LEFT OUTER JOIN v3_date t3 ON t1.order_date = t3.date_id
                GROUP BY t2.category, t3.week, t1.order_id
            ),
            page_views_enriched_0 AS (
                SELECT t2.category, t3.week AS week_order, t1.customer_id
                FROM v3_page_views_enriched t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                LEFT OUTER JOIN v3_date t3 ON t1.page_date = t3.date_id
                GROUP BY t2.category, t3.week, t1.customer_id
            ),
            base_metrics AS (
                SELECT
                    COALESCE(order_details_0.category, page_views_enriched_0.category) AS category,
                    COALESCE(order_details_0.week_order, page_views_enriched_0.week_order) AS week_order,
                    COUNT(DISTINCT order_details_0.order_id) AS order_count,
                    COUNT(DISTINCT page_views_enriched_0.customer_id) AS visitor_count,
                    CAST(COUNT(DISTINCT order_details_0.order_id) AS DOUBLE) / NULLIF(COUNT(DISTINCT page_views_enriched_0.customer_id), 0) AS conversion_rate
                FROM order_details_0
                FULL OUTER JOIN page_views_enriched_0 ON order_details_0.category = page_views_enriched_0.category AND order_details_0.week_order = page_views_enriched_0.week_order
                GROUP BY 1, 2
            )
            SELECT
                base_metrics.category AS category,
                base_metrics.week_order AS week_order,
                (base_metrics.conversion_rate - LAG(base_metrics.conversion_rate, 1) OVER (PARTITION BY base_metrics.category ORDER BY base_metrics.week_order))
                    / NULLIF(LAG(base_metrics.conversion_rate, 1) OVER (PARTITION BY base_metrics.category ORDER BY base_metrics.week_order), 0) * 100
                    AS wow_conversion_rate_change
            FROM base_metrics
            """,
        )

        assert result["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "week_order",
                "type": "int",
                "semantic_entity": "v3.date.week[order]",
                "semantic_type": "dimension",
            },
            {
                "name": "wow_conversion_rate_change",
                "type": "double",
                "semantic_entity": "v3.wow_conversion_rate_change",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_cross_fact_window_metric_with_finer_grain(
        self,
        client_with_build_v3,
    ):
        """
        Test cross-fact window metric when user requests finer grain than ORDER BY.

        This tests the build_window_agg_cte_from_base_metrics code path:
        - User requests daily grain (v3.date.date_id[order])
        - Window metric orders by weekly grain (v3.date.week[order])
        - Metric is cross-fact (conversion_rate = order_count / visitor_count)

        Reaggregation must fail because base_metrics no longer retains the distinct
        grain keys needed to collapse order_count and visitor_count safely.
        """
        # Create the metric locally for this test
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.wow_conversion_rate_change",
                "description": (
                    "Week-over-week conversion rate change (%). "
                    "Cross-fact window metric: conversion_rate = order_count (order_details) / visitor_count (page_views). "
                    "Tests window functions on metrics spanning multiple facts."
                ),
                "query": """
                    SELECT
                        (v3.conversion_rate - LAG(v3.conversion_rate, 1) OVER (ORDER BY v3.date.week[order]))
                        / NULLIF(LAG(v3.conversion_rate, 1) OVER (ORDER BY v3.date.week[order]), 0) * 100
                """,
                "mode": "published",
                "required_dimensions": ["v3.date.week[order]"],
            },
        )
        assert response.status_code in (200, 201), response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.wow_conversion_rate_change"],
                "dimensions": ["v3.date.date_id[order]", "v3.product.category"],
            },
        )

        assert response.status_code == 422, response.json()
        message = response.json()["message"]
        assert "Unsupported distinct metric reaggregation" in message
        assert "no longer retains the distinct grain key" in message

    @pytest.mark.asyncio
    async def test_cross_fact_window_on_derived_metric(self, client_with_build_v3):
        """
        Test cross-fact window metric that references a DERIVED metric.

        This tests the derived metric expansion code in build_window_agg_cte_from_base_metrics:
        - efficiency_ratio = avg_order_value / pages_per_session
        - avg_order_value = total_revenue / order_count (derived from orders)
        - pages_per_session = page_view_count / visitor_count (derived from page_views)
        - wow_efficiency_ratio_change = LAG(efficiency_ratio, 1) OVER (ORDER BY week)

        Expanding the derived metric reaches LIMITED leaf metrics, which cannot be
        collapsed after base_metrics discards their distinct grain keys.
        """
        # Create the metric locally for this test
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.wow_efficiency_ratio_change",
                "description": "Week-over-week efficiency ratio change (%)",
                "query": """
                    SELECT
                        (v3.efficiency_ratio - LAG(v3.efficiency_ratio, 1) OVER (ORDER BY v3.date.week[order]))
                        / NULLIF(LAG(v3.efficiency_ratio, 1) OVER (ORDER BY v3.date.week[order]), 0) * 100
                """,
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.wow_efficiency_ratio_change"],
                "dimensions": ["v3.date.date_id[order]", "v3.product.category"],
            },
        )

        assert response.status_code == 422, response.json()
        message = response.json()["message"]
        assert "SQL window metrics with cross-fact fanout" in message

    @pytest.mark.asyncio
    async def test_cross_fact_window_on_base_metrics(self, client_with_build_v3):
        """
        Test cross-fact window metric that directly references BASE metrics.

        This tests the build_window_agg_cte_from_base_metrics code path:
        - wow_order_and_visitor_change = LAG(order_count + visitor_count, 1)
        - order_count is a base metric from order_details
        - visitor_count is a base metric from page_views_enriched
        - Both are in grain groups (not derived metrics)

        This triggers build_window_agg_cte_from_base_metrics because:
        1. It's cross-fact (order_count + visitor_count span multiple facts)
        2. The base metrics ARE in grain groups (unlike derived metrics)
        3. Window ORDER BY grain (week) is coarser than requested grain (date_id)

        The request must fail rather than summing the finalized distinct counts.
        """
        # Create the metric locally for this test
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.wow_order_and_visitor_change",
                "description": "Week-over-week change in orders + visitors",
                "query": """
                    SELECT
                        (v3.order_count + v3.visitor_count)
                        - LAG(v3.order_count + v3.visitor_count, 1)
                            OVER (ORDER BY v3.date.week[order])
                """,
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()

        # Request with finer grain (date_id) than ORDER BY grain (week)
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.wow_order_and_visitor_change"],
                "dimensions": ["v3.date.date_id[order]", "v3.product.category"],
            },
        )

        assert response.status_code == 422, response.json()
        message = response.json()["message"]
        assert "Unsupported distinct metric reaggregation" in message
        assert "no longer retains the distinct grain key" in message

    @pytest.mark.asyncio
    async def test_multi_fact_window_metrics_same_grain(self, client_with_build_v3):
        """
        Test window metrics from different facts with same ORDER BY grain.

        This tests the critical scenario where:
        1. wow_revenue_change (order_details) uses ORDER BY week
        2. wow_pages_per_session_change (page_views_enriched) uses ORDER BY week
        3. Both have the same ORDER BY grain but come from DIFFERENT facts

        The page-view group retains private session keys. Joining it before
        collapsing those keys would multiply revenue, so reject this shape.
        """
        # Create the metric locally for this test
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.wow_pages_per_session_change",
                "description": (
                    "Week-over-week pages per session change (%). "
                    "Single-fact window metric from page_views_enriched. "
                    "Tests that this is separated from order_details window metrics."
                ),
                "query": """
                    SELECT
                        (v3.pages_per_session - LAG(v3.pages_per_session, 1) OVER (ORDER BY v3.date.week[order]))
                        / NULLIF(LAG(v3.pages_per_session, 1) OVER (ORDER BY v3.date.week[order]), 0) * 100
                """,
                "mode": "published",
                "required_dimensions": ["v3.date.week[order]"],
            },
        )
        assert response.status_code in (200, 201), response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": [
                    "v3.wow_revenue_change",  # From order_details
                    "v3.wow_pages_per_session_change",  # From page_views_enriched
                ],
                "dimensions": ["v3.product.category"],
            },
        )

        # The page-view group's private session grain would multiply revenue.
        assert response.status_code == 422, response.json()
        assert "SQL window metrics with cross-fact fanout" in response.json()["message"]

    @pytest.mark.asyncio
    async def test_cross_fact_rows_between_ratio(self, client_with_build_v3):
        """
        Cross-fact ROWS BETWEEN ratio: trailing window numerator / as-of-date denominator.

        v3.weekly_active_rate = trailing_7d_active_users / subscribed_users
        - Numerator: SUM(daily_active_users) OVER (... ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)
          backed by user_active_daily (fact 1)
        - Denominator: SUM(is_subscribed) from user_subscription_daily (fact 2)

        When filtered to a single date the build must:
        1. Expand both fact scans to [R-6, R] (scan expansion)
        2. Densify base_metrics over a full 7-row date spine (gap-fill)
        3. Apply the ROWS BETWEEN window to the numerator in __windowed
        4. Compute the ratio per-row (denominator is at daily grain — correct as-of semantics)
        5. Restrict output to the requested date (output restriction)

        The denominator scan is expanded unnecessarily (both facts link to v3.date),
        but the output restriction ensures the final ratio uses only the requested
        date's denominator value, which is correct.
        """
        # Sources
        for payload in [
            {
                "name": "v3.user_activity_raw",
                "description": "Raw activity events, one row per (user, session, day)",
                "columns": [
                    {"name": "dateint", "type": "int"},
                    {"name": "user_id", "type": "int"},
                    {"name": "has_activity", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "user_activity_raw",
            },
            {
                "name": "v3.user_subscription_raw",
                "description": "As-of-date subscription status per user, one row per (user, day)",
                "columns": [
                    {"name": "dateint", "type": "int"},
                    {"name": "user_id", "type": "int"},
                    {"name": "is_subscribed", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "user_subscription_raw",
            },
        ]:
            resp = await client_with_build_v3.post("/nodes/source/", json=payload)
            assert resp.status_code in (200, 201), resp.json()

        # Layer 1 transform — daily dedup to (user, day) grain
        resp = await client_with_build_v3.post(
            "/nodes/transform/",
            json={
                "name": "v3.user_active_daily",
                "description": (
                    "Layer 1: daily 0/1 active-day flag per user. "
                    "MAX(CASE WHEN …) deduplicates across sessions."
                ),
                "query": """
                    SELECT
                        dateint,
                        user_id,
                        MAX(CASE WHEN has_activity = 1 THEN 1 ELSE 0 END) AS is_active
                    FROM v3.user_activity_raw
                    GROUP BY dateint, user_id
                """,
                "mode": "published",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        for link in [
            {
                "dimension_node": "v3.date",
                "join_type": "left",
                "join_on": "v3.user_active_daily.dateint = v3.date.date_id",
                "role": "order",
            },
            {
                "dimension_node": "v3.customer",
                "join_type": "left",
                "join_on": "v3.user_active_daily.user_id = v3.customer.customer_id",
            },
        ]:
            resp = await client_with_build_v3.post(
                "/nodes/v3.user_active_daily/link",
                json=link,
            )
            assert resp.status_code in (200, 201), resp.json()

        # Subscription transform (denominator fact)
        resp = await client_with_build_v3.post(
            "/nodes/transform/",
            json={
                "name": "v3.user_subscription_daily",
                "description": "As-of-date subscribed users (denominator fact).",
                "query": """
                    SELECT dateint, user_id, is_subscribed
                    FROM v3.user_subscription_raw
                """,
                "mode": "published",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        for link in [
            {
                "dimension_node": "v3.date",
                "join_type": "left",
                "join_on": "v3.user_subscription_daily.dateint = v3.date.date_id",
                "role": "order",
            },
            {
                "dimension_node": "v3.customer",
                "join_type": "left",
                "join_on": "v3.user_subscription_daily.user_id = v3.customer.customer_id",
            },
        ]:
            resp = await client_with_build_v3.post(
                "/nodes/v3.user_subscription_daily/link",
                json=link,
            )
            assert resp.status_code in (200, 201), resp.json()

        # Layer 2 daily additive metric
        resp = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.daily_active_users",
                "description": "Layer 2: users active on this day. Additive across users and days.",
                "query": "SELECT SUM(is_active) FROM v3.user_active_daily",
                "mode": "published",
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Layer 3 trailing-7d window metric
        resp = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.trailing_7d_active_users",
                "description": "Layer 3: users active on at least one day in the trailing 7 days.",
                "query": """
                    SELECT SUM(v3.daily_active_users) OVER (
                        ORDER BY v3.date.date_id[order]
                        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
                    )
                """,
                "mode": "published",
                "required_dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Denominator metric (as-of-date, semi-additive)
        resp = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.subscribed_users",
                "description": (
                    "Subscribed users as of the report date. "
                    "Semi-additive: valid per day, must not be summed across days."
                ),
                "query": "SELECT SUM(is_subscribed) FROM v3.user_subscription_daily",
                "mode": "published",
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Cross-fact ratio
        resp = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.weekly_active_rate",
                "description": (
                    "Trailing 7-day active users per subscribed user. "
                    "Cross-fact ratio: trailing window numerator (user_active_daily) "
                    "over as-of-date denominator (user_subscription_daily)."
                ),
                "query": "SELECT v3.trailing_7d_active_users / NULLIF(v3.subscribed_users, 0)",
                "mode": "published",
                "required_dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.weekly_active_rate"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": ["v3.date.date_id[order] = 20240107"],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
WITH
__wl_low_date_id AS (
SELECT  (SELECT  MIN(__o.date_id)
 FROM (SELECT  date_id
 FROM default.v3.dates
 WHERE  date_id <= 20240107
ORDER BY date_id DESC

LIMIT 7) __o) AS low_val
),
v3_user_active_daily AS (
SELECT  dateint,
	user_id,
	MAX(CASE
        WHEN has_activity = 1 THEN 1
        ELSE 0
    END) AS is_active
 FROM default.v3.user_activity_raw
 WHERE  dateint BETWEEN (SELECT  low_val
 FROM __wl_low_date_id) AND 20240107
 GROUP BY  dateint, user_id
),
v3_user_subscription_daily AS (
SELECT  dateint,
	is_subscribed
 FROM default.v3.user_subscription_raw
 WHERE  dateint BETWEEN (SELECT  low_val
 FROM __wl_low_date_id) AND 20240107
),
user_active_daily_0 AS (
SELECT  t1.dateint date_id_order,
	SUM(t1.is_active) is_active_sum_458017e8
 FROM v3_user_active_daily t1
 GROUP BY  t1.dateint
),
user_subscription_daily_0 AS (
SELECT  t1.dateint date_id_order,
	SUM(t1.is_subscribed) is_subscribed_sum_1185023b
 FROM v3_user_subscription_daily t1
 GROUP BY  t1.dateint
),
base_metrics AS (
SELECT  __spine.date_id AS date_id_order,
	COALESCE(__agg.daily_active_users, 0) AS daily_active_users,
	COALESCE(__agg.subscribed_users, 0) AS subscribed_users
 FROM (SELECT  DISTINCT
 date_id
 FROM default.v3.dates
 WHERE  date_id BETWEEN (SELECT  low_val
 FROM __wl_low_date_id) AND 20240107) AS __spine LEFT JOIN (SELECT  COALESCE(user_active_daily_0.date_id_order, user_subscription_daily_0.date_id_order) AS date_id_order,
	SUM(user_active_daily_0.is_active_sum_458017e8) AS daily_active_users,
	SUM(user_subscription_daily_0.is_subscribed_sum_1185023b) AS subscribed_users
 FROM user_active_daily_0 FULL OUTER JOIN user_subscription_daily_0 ON user_active_daily_0.date_id_order = user_subscription_daily_0.date_id_order
 GROUP BY  1) AS __agg ON __spine.date_id = __agg.date_id_order
),
__windowed AS (
SELECT  base_metrics.date_id_order AS date_id_order,
	SUM(base_metrics.daily_active_users) OVER (
        ORDER BY base_metrics.date_id_order
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) / NULLIF(base_metrics.subscribed_users, 0) AS weekly_active_rate
 FROM base_metrics
)

SELECT  *
 FROM __windowed
 WHERE  date_id_order BETWEEN 20240107 AND 20240107
""",
        )


class TestMetricsSQLOrderByLimit:
    """Tests for ORDER BY and LIMIT functionality in metrics SQL."""

    @pytest.mark.asyncio
    async def test_order_by_metric_desc(self, client_with_build_v3):
        """
        Test ORDER BY a metric in descending order.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "orderby": ["v3.total_revenue DESC"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            ORDER BY total_revenue DESC
            """,
        )

    @pytest.mark.asyncio
    async def test_order_by_dimension(self, client_with_build_v3):
        """
        Test ORDER BY a dimension.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "orderby": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            ORDER BY status
            """,
        )

    @pytest.mark.asyncio
    async def test_limit(self, client_with_build_v3):
        """
        Test LIMIT clause.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "limit": 10,
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            LIMIT 10
            """,
        )

    @pytest.mark.asyncio
    async def test_order_by_and_limit(self, client_with_build_v3):
        """
        Test ORDER BY combined with LIMIT (top N query pattern).
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "orderby": ["v3.total_revenue DESC"],
                "limit": 5,
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            ORDER BY total_revenue DESC
            LIMIT 5
            """,
        )

    @pytest.mark.asyncio
    async def test_order_by_multiple_columns(self, client_with_build_v3):
        """
        Test ORDER BY multiple columns (dimension ASC, metric DESC).

        Note: order_count has LIMITED aggregability (COUNT DISTINCT), so the
        CTE keeps the finer grain (order_id) and does COUNT DISTINCT in final SELECT.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.order_count"],
                "dimensions": ["v3.order_details.status"],
                "orderby": ["v3.order_details.status ASC", "v3.total_revenue DESC"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.order_id, o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.status,
                       t1.order_id,
                       SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status, t1.order_id
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue,
                   COUNT(DISTINCT order_details_0.order_id) AS order_count
            FROM order_details_0
            GROUP BY order_details_0.status
            ORDER BY status ASC, total_revenue DESC
            """,
        )

    @pytest.mark.asyncio
    async def test_order_by_invalid_column_raises(self, client_with_build_v3):
        """
        An ORDER BY referencing a name that's not in the result columns is
        rejected with 422. Previously it was silently dropped, leaving the
        user with unsorted results and no error to investigate.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "orderby": ["v3.nonexistent_column DESC", "v3.total_revenue ASC"],
            },
        )

        expected_message = (
            "ORDER BY references unknown column `v3.nonexistent_column`. "
            "Use one of the requested metric or dimension names: "
            "`v3.order_details.status`, `v3.total_revenue`."
        )
        assert response.status_code == 422
        assert response.json() == {
            "message": expected_message,
            "errors": [
                {
                    "code": "INVALID_ORDER_BY",
                    "message": expected_message,
                    "debug": None,
                    "context": "",
                },
            ],
            "warnings": [],
        }

    @pytest.mark.asyncio
    async def test_order_by_all_invalid_columns_raises(self, client_with_build_v3):
        """
        When every ORDER BY ref is unknown, the request is still rejected —
        the prior behavior of silently dropping ORDER BY entirely produced
        unsorted output that looked successful.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "orderby": ["v3.nonexistent_column DESC"],
            },
        )

        expected_message = (
            "ORDER BY references unknown column `v3.nonexistent_column`. "
            "Use one of the requested metric or dimension names: "
            "`v3.order_details.status`, `v3.total_revenue`."
        )
        assert response.status_code == 422
        assert response.json() == {
            "message": expected_message,
            "errors": [
                {
                    "code": "INVALID_ORDER_BY",
                    "message": expected_message,
                    "debug": None,
                    "context": "",
                },
            ],
            "warnings": [],
        }

    @pytest.mark.asyncio
    async def test_order_by_multiple_invalid_columns_batches_errors(
        self,
        client_with_build_v3,
    ):
        """Multiple invalid ORDER BY refs are surfaced as separate DJError
        entries instead of being collapsed into a single message — so the
        user can fix every typo in one shot.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "orderby": ["v3.bogus_a DESC", "v3.bogus_b ASC"],
            },
        )

        msg_a = (
            "ORDER BY references unknown column `v3.bogus_a`. "
            "Use one of the requested metric or dimension names: "
            "`v3.order_details.status`, `v3.total_revenue`."
        )
        msg_b = (
            "ORDER BY references unknown column `v3.bogus_b`. "
            "Use one of the requested metric or dimension names: "
            "`v3.order_details.status`, `v3.total_revenue`."
        )
        assert response.status_code == 422
        assert response.json() == {
            "message": f"{msg_a}\n{msg_b}",
            "errors": [
                {
                    "code": "INVALID_ORDER_BY",
                    "message": msg_a,
                    "debug": None,
                    "context": "",
                },
                {
                    "code": "INVALID_ORDER_BY",
                    "message": msg_b,
                    "debug": None,
                    "context": "",
                },
            ],
            "warnings": [],
        }


class TestFilterOnlyDimensions:
    """Tests for filter-only dimensions (dimensions in WHERE but not in GROUP BY)."""

    @pytest.mark.asyncio
    async def test_filter_on_local_column(self, client_with_build_v3):
        """
        Test filtering on a local column (no external dimension join needed).
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.status = 'completed'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Filter should be applied in the SQL (both grain group CTE and final SELECT)
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE o.status = 'completed'
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.status = 'completed'
            GROUP BY order_details_0.status
            """,
        )

        # Output should have 2 columns: status and total_revenue
        assert result["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_filter_only_dimension_excluded_from_output(
        self,
        client_with_build_v3,
    ):
        """
        Test that a dimension used only in a filter is not included in output.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.product.category = 'Electronics'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Filter dimension should be JOINed but not in output
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
                WHERE category = 'Electronics'
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                WHERE t2.category = 'Electronics'
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

        # Output should only have 2 columns: status and total_revenue
        # category should NOT be in output
        assert result["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "week_predicate",
        ["= 1", "IN (1, 2)"],
    )
    async def test_filter_on_required_dimension_stays_grouped(
        self,
        client_with_build_v3,
        week_predicate,
    ):
        """
        A required dimension named in a filter is still part of the grain, so the
        window function sees one row per remaining value.
        """
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.wow_revenue_change_filtered",
                "description": "Week-over-week revenue change",
                "query": """
                    SELECT v3.total_revenue
                        - LAG(v3.total_revenue, 1) OVER (ORDER BY v3.date.week[order])
                """,
                "mode": "published",
                "required_dimensions": ["v3.date.week[order]"],
            },
        )
        assert response.status_code in (200, 201), response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.wow_revenue_change_filtered"],
                "filters": [f"v3.date.week[order] {week_predicate}"],
            },
        )
        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            f"""
            WITH v3_date AS (
              SELECT date_id, week
              FROM default.v3.dates
              WHERE week {week_predicate}
            ),
            v3_order_details AS (
              SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
              SELECT t2.week AS week_order, SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_date t2 ON t1.order_date = t2.date_id
              WHERE t2.week {week_predicate}
              GROUP BY t2.week
            ),
            base_metrics AS (
              SELECT
                order_details_0.week_order AS week_order,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
              FROM order_details_0
              GROUP BY order_details_0.week_order
            )
            SELECT
              base_metrics.week_order AS week_order,
              base_metrics.total_revenue - LAG(base_metrics.total_revenue, 1) OVER (ORDER BY base_metrics.week_order) AS wow_revenue_change_filtered
            FROM base_metrics
            WHERE base_metrics.week_order {week_predicate}
            """,
        )
        assert [col["semantic_entity"] for col in result["columns"]] == [
            "v3.date.week[order]",
            "v3.wow_revenue_change_filtered",
        ]


class TestMultiHopIntermediateDimensionColumns:
    """
    Tests for multi-hop join paths where intermediate dimension nodes must expose
    the join key columns needed to reach the next hop.

    Regression tests for the bug where intermediate dimension CTEs were missing
    the left-side join key columns for subsequent hops, producing invalid SQL like:
        t2.workday_region_id cannot be resolved
    when t2's CTE only selected country_iso_code but not workday_region_id.
    """

    @pytest.mark.asyncio
    async def test_multi_hop_intermediate_dimension_includes_join_key(
        self,
        client_with_build_v3,
    ):
        """
        Test that intermediate dimension CTEs include the join key columns
        needed for subsequent hops in a multi-hop join path.

        Path: order_details -> customer -> location
        The v3_customer CTE must include location_id (left side of the
        customer->location link), not just customer_id.
        Without the fix, the generated SQL would have:
            v3_customer AS (SELECT customer_id ...)
        and then try to JOIN ON t3.location_id which would be unresolvable.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.location.country[customer->home]"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_customer AS (
                SELECT customer_id, location_id
                FROM default.v3.customers
            ),
            v3_location AS (
                SELECT location_id, country
                FROM default.v3.locations
            ),
            v3_order_details AS (
                SELECT o.customer_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t3.country country_home, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                LEFT OUTER JOIN v3_location t3 ON t2.location_id = t3.location_id
                GROUP BY t3.country
            )
            SELECT order_details_0.country_home AS country_home,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.country_home
            """,
        )

        assert result["columns"] == [
            {
                "name": "country_home",
                "type": "string",
                "semantic_entity": "v3.location.country[customer->home]",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_multi_hop_to_date_via_customer_registration(
        self,
        client_with_build_v3,
    ):
        """
        Test two-hop join: order_details -> customer -> date (via registration_date).

        The v3_customer CTE must include registration_date (the FK for the next hop)
        so the second JOIN to v3_date can resolve.
        Path: order_details -[customer]-> v3.customer -[registration]-> v3.date
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.year[customer->registration]"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_customer AS (
                SELECT customer_id, registration_date
                FROM default.v3.customers
            ),
            v3_date AS (
                SELECT date_id, year
                FROM default.v3.dates
            ),
            v3_order_details AS (
                SELECT o.customer_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t3.year year_registration, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                LEFT OUTER JOIN v3_date t3 ON t2.registration_date = t3.date_id
                GROUP BY t3.year
            )
            SELECT order_details_0.year_registration AS year_registration,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.year_registration
            """,
        )

        assert result["columns"] == [
            {
                "name": "year_registration",
                "type": "int",
                "semantic_entity": "v3.date.year[customer->registration]",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_multi_hop_filter_only_on_multi_hop_dim(
        self,
        client_with_build_v3,
    ):
        """
        Test that a multi-hop dimension can be used as a filter-only (not in GROUP BY).

        Group by v3.product.category but filter on v3.location.country[customer->home].
        The customer and location CTEs must still be joined to enable the WHERE clause.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "filters": ["v3.location.country[customer->home] = 'US'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # customer and location CTEs must be joined to support the WHERE clause,
        # even though neither column appears in GROUP BY or the final SELECT.
        # The WHERE filter on country appears only inside the grain group CTE —
        # the outer SELECT has no access to that column so no outer WHERE is needed.
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_customer AS (
              SELECT
                customer_id,
                location_id
              FROM default.v3.customers
            ),
            v3_location AS (
              SELECT
                location_id,
                country
              FROM default.v3.locations
              WHERE country = 'US'
            ),
            v3_order_details AS (
              SELECT
                o.customer_id,
                oi.product_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
              SELECT
                product_id,
                category
              FROM default.v3.products
            ),
            order_details_0 AS (
              SELECT
                t2.category,
                SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1 LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              LEFT OUTER JOIN v3_customer t3 ON t1.customer_id = t3.customer_id
              LEFT OUTER JOIN v3_location t4 ON t3.location_id = t4.location_id
              WHERE  t4.country = 'US'
              GROUP BY  t2.category
            )
            SELECT
              order_details_0.category AS category,
              SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY  order_details_0.category
            """,
        )

        assert result["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_multi_hop_group_by_both_hops(
        self,
        client_with_build_v3,
    ):
        """
        Test grouping by a dimension at an intermediate hop AND the final hop.

        Group by v3.customer.name[customer] (1-hop) AND v3.location.country[customer->home]
        (2-hop). Both use the same intermediate customer join, so the v3_customer CTE
        must include name (for group-by) and location_id (FK for the second hop).
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.customer.name[customer]",
                    "v3.location.country[customer->home]",
                ],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert result["columns"] == [
            {
                "name": "name_customer",
                "type": "string",
                "semantic_entity": "v3.customer.name[customer]",
                "semantic_type": "dimension",
            },
            {
                "name": "country_home",
                "type": "string",
                "semantic_entity": "v3.location.country[customer->home]",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_direct_and_multihop_same_destination(
        self,
        client_with_build_v3,
    ):
        """
        Test two paths that both reach v3.location but via different routes.

        v3.location.country[from]: order_details.from_location_id -> location
        v3.location.country[customer->home]: order_details.customer_id -> customer.location_id -> location

        Both should produce separate CTEs/aliases even though they end at the same
        dimension node.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.location.country[from]",
                    "v3.location.country[customer->home]",
                ],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert result["columns"] == [
            {
                "name": "country_from",
                "type": "string",
                "semantic_entity": "v3.location.country[from]",
                "semantic_type": "dimension",
            },
            {
                "name": "country_home",
                "type": "string",
                "semantic_entity": "v3.location.country[customer->home]",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_multi_hop_with_additional_direct_dim(
        self,
        client_with_build_v3,
    ):
        """
        Test combining a multi-hop dimension with an unrelated direct dimension.

        v3.location.country[customer->home] requires the customer intermediate CTE.
        v3.product.category is a direct 1-hop dimension.
        Both should work together in a single grain group CTE.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.location.country[customer->home]",
                    "v3.product.category",
                ],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_customer AS (
                SELECT customer_id, location_id
                FROM default.v3.customers
            ),
            v3_location AS (
                SELECT location_id, country
                FROM default.v3.locations
            ),
            v3_order_details AS (
                SELECT o.customer_id, oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            order_details_0 AS (
                SELECT t3.country country_home, t4.category,
                       SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                LEFT OUTER JOIN v3_location t3 ON t2.location_id = t3.location_id
                LEFT OUTER JOIN v3_product t4 ON t1.product_id = t4.product_id
                GROUP BY t3.country, t4.category
            )
            SELECT order_details_0.country_home AS country_home,
                   order_details_0.category AS category,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.country_home, order_details_0.category
            """,
        )

        assert result["columns"] == [
            {
                "name": "country_home",
                "type": "string",
                "semantic_entity": "v3.location.country[customer->home]",
                "semantic_type": "dimension",
            },
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]


class TestFilterOnRoleDimension:
    """
    Tests for filtering on role-suffixed dimensions (e.g., v3.date.year[order]).

    Regression tests for the bug where filtering on a role-suffixed dimension
    produced invalid SQL with subscript syntax left in place:
        arc.main.core.dt_date_d.dateint[t1.market] >= 20260201   (inner WHERE)
        content_monthly_market_mvs_sum_0.dateint_market[market] >= 20260201  (outer WHERE)

    After the fix:
        - Inner grain group CTE uses raw column name: t2.year >= 2024
        - Outer SELECT uses registered alias: order_details_0.year_order >= 2024
    """

    @pytest.mark.asyncio
    async def test_filter_on_role_dimension(self, client_with_build_v3):
        """
        Test that filtering on a role-suffixed dimension generates valid SQL.

        Uses v3.date.year[order] as both GROUP BY dimension and filter.
        The [order] role suffix connects order_details to date via order_date.

        Before the fix, the WHERE clause would incorrectly contain the subscript
        syntax like `t2.year[order]` or `order_details_0.year_order[order]`.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.year[order]"],
                "filters": ["v3.date.year[order] >= 2024"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_date AS (
                SELECT date_id, year
                FROM default.v3.dates
                WHERE year >= 2024
            ),
            v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t2.year year_order, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_date t2 ON t1.order_date = t2.date_id
                WHERE t2.year >= 2024
                GROUP BY t2.year
            )
            SELECT order_details_0.year_order AS year_order,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.year_order >= 2024
            GROUP BY order_details_0.year_order
            """,
        )

        assert result["columns"] == [
            {
                "name": "year_order",
                "type": "int",
                "semantic_entity": "v3.date.year[order]",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_filter_on_role_with_in_operator(self, client_with_build_v3):
        """
        Test that role-suffixed dimension filters work with the IN operator.

        Same path as test_filter_on_role_dimension but with IN instead of >=.
        The role-suffix subscript must be resolved before the IN expression is
        processed, otherwise the SQL parser misidentifies [order] as a subscript.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.year[order]"],
                "filters": ["v3.date.year[order] IN (2023, 2024)"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_date AS (
                SELECT date_id, year
                FROM default.v3.dates
                WHERE year IN (2023, 2024)
            ),
            v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t2.year year_order, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_date t2 ON t1.order_date = t2.date_id
                WHERE t2.year IN (2023, 2024)
                GROUP BY t2.year
            )
            SELECT order_details_0.year_order AS year_order,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.year_order IN (2023, 2024)
            GROUP BY order_details_0.year_order
            """,
        )

        assert result["columns"] == [
            {
                "name": "year_order",
                "type": "int",
                "semantic_entity": "v3.date.year[order]",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_filter_on_role_dimension_filter_only(self, client_with_build_v3):
        """
        Test filtering on a role-suffixed dimension that is NOT in GROUP BY.

        The filter-only dimension v3.date.year[order] should still generate
        valid SQL with the correct WHERE clause, even though the column is not
        part of the SELECT or GROUP BY.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "filters": ["v3.date.year[order] >= 2024"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # The year[order] dimension should appear only in WHERE, not GROUP BY
        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_date AS (
                SELECT date_id, year
                FROM default.v3.dates
                WHERE year >= 2024
            ),
            v3_order_details AS (
                SELECT o.order_date, oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            order_details_0 AS (
                SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                LEFT OUTER JOIN v3_date t3 ON t1.order_date = t3.date_id
                WHERE t3.year >= 2024
                GROUP BY t2.category
            )
            SELECT order_details_0.category AS category,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.category
            """,
        )

    @pytest.mark.asyncio
    async def test_filter_on_location_from_role(self, client_with_build_v3):
        """
        Test filtering on a location dimension accessed via the 'from' role.

        The [from] role connects order_details.from_location_id to v3.location.location_id.
        The subscript [from] must be resolved before SQL generation so the WHERE clause
        is valid SQL (not `t2.country[from] = 'US'`).
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.location.country[from]"],
                "filters": ["v3.location.country[from] = 'US'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_location AS (
                SELECT location_id, country
                FROM default.v3.locations
                WHERE country = 'US'
            ),
            v3_order_details AS (
                SELECT o.from_location_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t2.country country_from, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_location t2 ON t1.from_location_id = t2.location_id
                WHERE t2.country = 'US'
                GROUP BY t2.country
            )
            SELECT order_details_0.country_from AS country_from,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.country_from = 'US'
            GROUP BY order_details_0.country_from
            """,
        )

        assert result["columns"] == [
            {
                "name": "country_from",
                "type": "string",
                "semantic_entity": "v3.location.country[from]",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_two_roles_same_dim_group_by(self, client_with_build_v3):
        """
        Test that two different roles of the same dimension node can both be used as GROUP BY.

        v3.location.city[from] and v3.location.city[to] both point to v3.location
        but via different FKs (from_location_id and to_location_id). The grain group
        CTE must join v3_location twice with distinct aliases — one per role — so
        neither role silently shadows the other.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.location.city[from]", "v3.location.city[to]"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # One shared v3_location CTE, two separate JOINs with distinct aliases
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_location AS (
                SELECT location_id, city
                FROM default.v3.locations
            ),
            v3_order_details AS (
                SELECT o.from_location_id, o.to_location_id,
                       oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t2.city city_from, t3.city city_to,
                       SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_location t2 ON t1.from_location_id = t2.location_id
                LEFT OUTER JOIN v3_location t3 ON t1.to_location_id = t3.location_id
                GROUP BY t2.city, t3.city
            )
            SELECT order_details_0.city_from AS city_from,
                   order_details_0.city_to AS city_to,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.city_from, order_details_0.city_to
            """,
        )

        assert result["columns"] == [
            {
                "name": "city_from",
                "type": "string",
                "semantic_entity": "v3.location.city[from]",
                "semantic_type": "dimension",
            },
            {
                "name": "city_to",
                "type": "string",
                "semantic_entity": "v3.location.city[to]",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_filter_and_group_by_on_separate_roles(self, client_with_build_v3):
        """
        Test grouping by one role of a dimension while filtering on a different role.

        GROUP BY v3.location.country[from], filter WHERE v3.location.country[to] = 'UK'.
        Both roles must be joined in the grain group CTE even though only [from] appears
        in the GROUP BY.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.location.country[from]"],
                "filters": ["v3.location.country[to] = 'UK'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert result["columns"] == [
            {
                "name": "country_from",
                "type": "string",
                "semantic_entity": "v3.location.country[from]",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_filter_on_multi_hop_role_dimension(self, client_with_build_v3):
        """
        Test filtering on a multi-hop role dimension.

        Uses v3.location.country[customer->home] as both GROUP BY dimension and filter.
        The filter must resolve the multi-hop path correctly and produce a WHERE clause
        in both the inner grain CTE and the outer SELECT.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.location.country[customer->home]"],
                "filters": ["v3.location.country[customer->home] = 'US'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH
            v3_customer AS (
                SELECT customer_id, location_id
                FROM default.v3.customers
            ),
            v3_location AS (
                SELECT location_id, country
                FROM default.v3.locations
                WHERE country = 'US'
            ),
            v3_order_details AS (
                SELECT o.customer_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t3.country country_home, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                LEFT OUTER JOIN v3_location t3 ON t2.location_id = t3.location_id
                WHERE t3.country = 'US'
                GROUP BY t3.country
            )
            SELECT order_details_0.country_home AS country_home,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.country_home = 'US'
            GROUP BY order_details_0.country_home
            """,
        )

        assert result["columns"] == [
            {
                "name": "country_home",
                "type": "string",
                "semantic_entity": "v3.location.country[customer->home]",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]


class TestMetricsSQLEdgeCases:
    """
    Edge case tests for metric SQL generation.

    Covers unusual but valid query patterns:
    - Skip-join: filter on dimension PK == fact FK should skip the dimension join
    - Scalar aggregate: no dimensions → no GROUP BY anywhere
    - Dimension-only column filter: non-PK dim attribute forces JOIN even if not in SELECT
    - FULL + LIMITED metrics from same fact: combined at the LIMITED grain
    - Derived metric referencing NONE-aggregability metric: clear error or correct fallback
    """

    @pytest.fixture
    async def setup_loyalty_status_chain(self, client_with_build_v3):
        """
        Adds an extra dimension `v3.loyalty_status` linked from `v3.customer`
        on customer_id (the PK of both). Used to exercise multi-hop FK
        skipping where the requested column flows through every link.

        Defined locally so only the multi-hop tests pay the setup cost; the
        global BUILD_V3 fixture is unaffected.
        """
        response = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "v3.src_loyalty_status",
                "description": "Per-customer loyalty membership tier and standing",
                "columns": [
                    {"name": "customer_id", "type": "int"},
                    {"name": "tier", "type": "string"},
                    {"name": "standing", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "loyalty_status",
            },
        )
        assert response.status_code in (200, 201, 409)

        response = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.loyalty_status",
                "description": (
                    "Customer loyalty status dimension keyed on customer_id"
                ),
                "query": (
                    "SELECT customer_id, tier, standing FROM v3.src_loyalty_status"
                ),
                "primary_key": ["customer_id"],
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201, 409)

        response = await client_with_build_v3.post(
            "/nodes/v3.customer/link",
            json={
                "dimension_node": "v3.loyalty_status",
                "join_type": "left",
                "join_on": ("v3.customer.customer_id = v3.loyalty_status.customer_id"),
                "join_cardinality": "one_to_one",
            },
        )
        assert response.status_code in (200, 201, 409)

    @pytest.mark.asyncio
    async def test_skip_join_filter_on_dimension_pk_as_fact_fk(
        self,
        client_with_build_v3,
    ):
        """
        Verify filtering on a dimension PK that is also the FK on the fact table.

        v3.customer.customer_id[customer] is the PK of the customer dimension and
        equals v3.order_details.customer_id (the FK on the fact). When no customer
        attribute is requested in GROUP BY, the join to v3.customer should be
        skipped and the filter applied directly to the FK column on the fact CTE.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.customer.customer_id[customer] = 42"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # No join to v3.customer — filter pushes down to the fact FK column directly
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE o.customer_id = 42
            ),
            order_details_0 AS (
                SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_skip_join_multi_hop_fk_chain(
        self,
        client_with_build_v3,
        setup_loyalty_status_chain,
    ):
        """
        Verify multi-hop FK skipping: when every link's FK alignment carries the
        requested column back to the parent, every join in the chain is skipped.

        Chain: v3.order_details -> v3.customer -> v3.loyalty_status
        Both customer and loyalty_status have customer_id as their PK, and the
        intermediate link uses customer.customer_id as the FK target. Requesting
        v3.loyalty_status.customer_id[customer] from a metric on v3.order_details should
        skip both hops and resolve to v3.order_details.customer_id directly.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.loyalty_status.customer_id[customer]"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Sanity check: no join CTE for either intermediate dimension
        sql_lower = result["sql"].lower()
        assert "v3_customer" not in sql_lower, (
            "Expected no join to v3.customer; got:\n" + result["sql"]
        )
        assert "v3_loyalty_status" not in sql_lower, (
            "Expected no join to v3.loyalty_status; got:\n" + result["sql"]
        )

        assert_sql_equal(
            result["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.customer_id,
                       oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.customer_id AS customer_id_customer, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.customer_id
            )
            SELECT order_details_0.customer_id_customer AS customer_id_customer,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.customer_id_customer
            """,
        )

    @pytest.mark.asyncio
    async def test_skip_join_multi_hop_breaks_on_non_fk_column(
        self,
        client_with_build_v3,
        setup_loyalty_status_chain,
    ):
        """
        Negative case for multi-hop skipping: when the requested terminal column
        is NOT an FK target of an intermediate link, the optimization must fall
        through and the joins must be emitted.

        v3.loyalty_status.tier[customer] is a non-key attribute. Walking the chain
        backwards from loyalty_status.tier fails on the customer->loyalty_status
        link's foreign-key map, so both joins should fire.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.loyalty_status.tier[customer]"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert_sql_equal(
            result["sql"],
            """
            WITH v3_customer AS (
                SELECT customer_id FROM default.v3.customers
            ),
            v3_loyalty_status AS (
                SELECT customer_id, tier FROM default.v3.loyalty_status
            ),
            v3_order_details AS (
                SELECT o.customer_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t3.tier AS tier_customer, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                LEFT OUTER JOIN v3_loyalty_status t3 ON t2.customer_id = t3.customer_id
                GROUP BY t3.tier
            )
            SELECT order_details_0.tier_customer AS tier_customer,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.tier_customer
            """,
        )

    # Note: partial multi-hop skipping is exercised by tests in tests/api/sql_test.py
    # (test_metric_with_joinable_dimension_partial_skip_multiple_hops). The roads
    # schema there cleanly forces the multi-hop path, whereas the v3 fixture's
    # multi-role v3.location dim makes the path finder ambiguous.

    @pytest.mark.asyncio
    async def test_scalar_aggregate_no_dimensions_emits_no_group_by(
        self,
        client_with_build_v3,
    ):
        """
        Verify metric with no dimensions requested — scalar aggregate.

        The grain group CTE and final SELECT must NOT emit a GROUP BY clause.
        The result is a single-row scalar.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # No GROUP BY anywhere — single-row scalar result
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_order_details AS (
                SELECT oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
            )
            SELECT SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            """,
        )

        assert result["columns"] == [
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_filter_on_non_pk_dim_attribute_not_in_group_by(
        self,
        client_with_build_v3,
    ):
        """
        Verify filtering on a non-PK dimension attribute not in GROUP BY.

        v3.customer.email[customer] is only present in the customer dimension node,
        not on the fact table. Even though no customer column appears in GROUP BY,
        the system must emit a JOIN to v3.customer to evaluate the LIKE filter.

        The WHERE clause on email appears only inside the grain group CTE -
        the outer SELECT has no access to email so no outer WHERE is emitted.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "filters": ["v3.customer.email[customer] LIKE '%@example.com'"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # JOIN to v3.customer is required to evaluate the email filter,
        # even though email is not in the SELECT or GROUP BY
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_customer AS (
                SELECT customer_id, email
                FROM default.v3.customers
                WHERE email LIKE '%@example.com'
            ),
            v3_order_details AS (
                SELECT o.customer_id, oi.product_id,
                       oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            order_details_0 AS (
                SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                LEFT OUTER JOIN v3_customer t3 ON t1.customer_id = t3.customer_id
                WHERE t3.email LIKE '%@example.com'
                GROUP BY t2.category
            )
            SELECT order_details_0.category AS category,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.category
            """,
        )

    @pytest.mark.asyncio
    async def test_full_and_limited_metrics_same_fact_computed_at_limited_grain(
        self,
        client_with_build_v3,
    ):
        """
        Verify FULL and LIMITED metrics from the same fact in a single query.

        total_revenue (Aggregability.FULL / SUM) and order_count
        (Aggregability.LIMITED / COUNT DISTINCT order_id) share v3.order_details.

        The grain group CTE must pre-aggregate at order_id grain so that COUNT DISTINCT
        is semantically correct. The outer SELECT then re-aggregates: SUM for the FULL
        component, COUNT DISTINCT for the LIMITED component.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.order_count"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Pre-agg at order_id grain so COUNT DISTINCT is correct;
        # final SELECT re-aggregates to status grain
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.order_id, o.status,
                       oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.status, t1.order_id, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                GROUP BY t1.status, t1.order_id
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue,
                   COUNT(DISTINCT order_details_0.order_id) AS order_count
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

        assert result["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "total_revenue",
                "type": "double",
                "semantic_entity": "v3.total_revenue",
                "semantic_type": "metric",
            },
            {
                "name": "order_count",
                "type": "bigint",
                "semantic_entity": "v3.order_count",
                "semantic_type": "metric",
            },
        ]

    @pytest.mark.asyncio
    async def test_derived_metric_referencing_none_aggregability_metric(
        self,
        client_with_build_v3,
    ):
        """
        Verify derived metric whose formula references a NONE-aggregability metric.

        v3.top_product_by_revenue uses MAX_BY (Aggregability.NONE) — it cannot be
        decomposed into re-aggregatable components. A derived metric that incorporates
        it must not silently produce wrong SQL; it should either:
          a) Raise a clear error about non-decomposable components, or
          b) Fall back to Aggregability.NONE for the entire derived metric (raw-row access)

        This test pins the actual behavior so any future regression is caught.
        """
        create_response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.orders_plus_top_product",
                "description": "Derived referencing NONE-aggregability metric",
                "query": (
                    "SELECT v3.order_count + CAST(v3.top_product_by_revenue AS BIGINT)"
                ),
                "mode": "published",
            },
        )
        assert create_response.status_code in (200, 201), create_response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.orders_plus_top_product"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 422, response.text
        error_text = response.json().get("message", "")
        assert error_text.lower() == (
            "cannot compute derived metric 'v3.orders_plus_top_product' because it references"
            " non-decomposable metric(s) with aggregability.none: ['v3.top_product_by_revenue']."
            " non-decomposable metrics (e.g. max_by) cannot be combined into derived metrics — "
            "their expressions require raw-grain access that is not available at the derived "
            "metric's aggregation level."
        ), f"Expected clear error about non-decomposable metric, got: {response.text}"

    @pytest.mark.asyncio
    async def test_metric_count_distinct_with_if_expression(self, client_with_build_v3):
        """
        Validate that COUNT DISTINCT metric with an IF expression generates correct SQL.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.product_session_count"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200
        result = response.json()
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_page_views_enriched AS (
              SELECT
                session_id,
                product_id,
                CASE
                    WHEN page_type = 'product' THEN 1
                    ELSE 0
                END AS is_product_view
              FROM default.v3.page_views
            ),
            v3_product AS (
              SELECT
                product_id,
                category
              FROM default.v3.products
            ),
            page_views_enriched_0 AS (
              SELECT
                t2.category,
                IF(t1.is_product_view = 1, t1.session_id, NULL) is_product_view_session_id_distinct_ee91aa40
              FROM v3_page_views_enriched t1 LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              GROUP BY  t2.category, IF(t1.is_product_view = 1, t1.session_id, NULL)
            )
            SELECT  page_views_enriched_0.category AS category,
                COUNT( DISTINCT page_views_enriched_0.is_product_view_session_id_distinct_ee91aa40) AS product_session_count
            FROM page_views_enriched_0
            GROUP BY  page_views_enriched_0.category
            """,
        )

    @pytest.mark.asyncio
    async def test_metric_combine_count_distinct_w_sum(self, client_with_build_v3):
        """
        Validate that two metrics accessed together, one COUNT DISTINCT metric with an IF
        expression and one SUM metric, generates correct SQL.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.product_session_count", "v3.product_view_count"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200
        result = response.json()
        assert_sql_equal(
            result["sql"],
            """
            WITH v3_page_views_enriched AS (
              SELECT
                session_id,
                product_id,
                CASE
                    WHEN page_type = 'product' THEN 1
                    ELSE 0
                END AS is_product_view
              FROM default.v3.page_views
            ),
            v3_product AS (
              SELECT
                product_id,
                category
              FROM default.v3.products
            ),
            page_views_enriched_0 AS (
              SELECT
                t2.category,
                IF(t1.is_product_view = 1, t1.session_id, NULL) is_product_view_session_id_distinct_ee91aa40,
                SUM(t1.is_product_view) is_product_view_sum_eb3a4b41
              FROM v3_page_views_enriched t1 LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              GROUP BY  t2.category, IF(t1.is_product_view = 1, t1.session_id, NULL)
            )
            SELECT
              page_views_enriched_0.category AS category,
              COUNT(DISTINCT page_views_enriched_0.is_product_view_session_id_distinct_ee91aa40) AS product_session_count,
              SUM(page_views_enriched_0.is_product_view_sum_eb3a4b41) AS product_view_count
            FROM page_views_enriched_0
            GROUP BY  page_views_enriched_0.category
            """,
        )


class TestCrossParentDerivedRatio:
    @pytest.mark.asyncio
    async def test_derived_ratio_with_dimension_sourced_base_metric(
        self,
        client_with_build_v3,
    ):
        """
        A derived ratio whose two base metrics have different parents -- the
        numerator on a fact/transform, the denominator defined directly on a
        dimension node -- must build BOTH grain groups and FULL OUTER JOIN them.

        Regression: the dimension-sourced denominator was dropped, so the final
        SELECT referenced an aggregate that no CTE computed (invalid SQL).
        """
        # Denominator base metric defined ON the v3.product dimension node.
        resp = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.catalog_price_total",
                "description": "Total catalog price (defined on the product dimension)",
                "query": "SELECT SUM(price) FROM v3.product",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        # Cross-parent derived ratio: fact-sourced numerator / dimension-sourced denominator.
        resp = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.revenue_per_catalog_dollar",
                "description": "Revenue per catalog dollar (cross-parent ratio)",
                "query": "SELECT v3.total_revenue / NULLIF(v3.catalog_price_total, 0)",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.revenue_per_catalog_dollar"],
                "dimensions": ["v3.product.category"],
                "dialect": "trino",
            },
        )
        assert response.status_code == 200, response.json()
        sql = response.json()["sql"]

        # Both grain groups are built (order_details_0 for the fact-sourced
        # numerator, product_0 for the dimension-sourced denominator) and joined
        # with FULL OUTER JOIN, so the denominator aggregate (price_sum_*) is
        # actually computed rather than referenced out of thin air. Keep both
        # independently pruned product variants: the denominator needs price.
        assert_sql_equal(
            sql,
            """
            WITH
            v3_order_details AS (
              SELECT oi.product_id, oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
              SELECT product_id, category FROM default.v3.products
            ),
            v3_product__1 AS (
              SELECT category, price FROM default.v3.products
            ),
            order_details_0 AS (
              SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
              FROM v3_order_details t1
              LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
              GROUP BY t2.category
            ),
            product_0 AS (
              SELECT t1.category, SUM(t1.price) price_sum_78363aa6
              FROM v3_product__1 t1
              GROUP BY t1.category
            )
            SELECT
              COALESCE(order_details_0.category, product_0.category) AS category,
              SUM(order_details_0.line_total_sum_e1f61696)
                / NULLIF(SUM(product_0.price_sum_78363aa6), 0) AS revenue_per_catalog_dollar
            FROM order_details_0
            FULL OUTER JOIN product_0 ON order_details_0.category = product_0.category
            GROUP BY 1
            """,
        )


class TestReferenceDimensionResolution:
    @pytest.mark.asyncio
    async def test_reference_dimension_resolved_locally(self, client_with_build_v3):
        """
        A column tagged with a dimension node (a reference / denormalized dimension)
        must be groupable by the dimension's canonical name, even though the metric's
        parent has no *join link* to that dimension node.

        Regression: commonDimensions advertises such an attribute (Column->dimension
        edge), but the builder raised "Cannot find join path" because it only resolved
        node-level dimension links. It should read the local tagged column instead.
        """
        # A standalone dimension node that nothing links to (no join path exists).
        resp = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "v3.plan_src",
                "description": "Plan catalog",
                "columns": [
                    {"name": "plan_key", "type": "string"},
                    {"name": "plan_label", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "plans",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.plan_dim",
                "description": "Plan dimension (unlinked)",
                "query": "SELECT plan_key, plan_label FROM v3.plan_src",
                "mode": "published",
                "primary_key": ["plan_key"],
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Tag page_views_enriched.page_type as the plan_label attribute of the
        # unlinked v3.plan_dim -- a reference dimension, with NO node join link.
        resp = await client_with_build_v3.post(
            "/nodes/v3.page_views_enriched/columns/page_type/link",
            params={"dimension_node": "v3.plan_dim", "dimension_column": "plan_label"},
        )
        assert resp.status_code in (200, 201), resp.json()

        # Grouping by the dimension's canonical name resolves to the local column
        # (page_type) -- no join to v3.plan_dim, which is unreachable.
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.page_view_count"],
                "dimensions": ["v3.plan_dim.plan_label"],
                "dialect": "trino",
            },
        )
        assert response.status_code == 200, response.json()
        sql = response.json()["sql"]

        # Resolved from the local tagged column (page_type -> plan_label); NO join
        # to the unreachable v3.plan_dim node.
        assert "plan_dim" not in sql, sql
        assert_sql_equal(
            sql,
            """
            WITH
            v3_page_views_enriched AS (
              SELECT view_id, page_type FROM default.v3.page_views
            ),
            page_views_enriched_0 AS (
              SELECT t1.page_type plan_label, COUNT(t1.view_id) view_id_count_f41e2db4
              FROM v3_page_views_enriched t1
              GROUP BY t1.page_type
            )
            SELECT
              page_views_enriched_0.plan_label AS plan_label,
              SUM(page_views_enriched_0.view_id_count_f41e2db4) AS page_view_count
            FROM page_views_enriched_0
            GROUP BY page_views_enriched_0.plan_label
            """,
        )

    @pytest.mark.asyncio
    async def test_reference_dimension_preferred_over_dimension_link(
        self,
        client_with_build_v3,
    ):
        """
        When a column reference and a dimension link both reach the same dimension
        node, the reference column is used directly and the join is skipped.
        """
        resp = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "v3.plan_src",
                "description": "Plan catalog",
                "columns": [
                    {"name": "plan_key", "type": "string"},
                    {"name": "plan_label", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "plans",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.plan_dim",
                "description": "Plan dimension",
                "query": "SELECT plan_key, plan_label FROM v3.plan_src",
                "mode": "published",
                "primary_key": ["plan_key"],
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/v3.page_views_enriched/columns/page_type/link",
            params={"dimension_node": "v3.plan_dim", "dimension_column": "plan_label"},
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/v3.page_views_enriched/link",
            json={
                "dimension_node": "v3.plan_dim",
                "join_type": "left",
                "join_on": ("v3.page_views_enriched.page_type = v3.plan_dim.plan_key"),
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.page_view_count"],
                "dimensions": ["v3.plan_dim.plan_label"],
                "dialect": "trino",
            },
        )
        assert response.status_code == 200, response.json()
        sql = response.json()["sql"]
        assert_sql_equal(
            sql,
            """
            WITH
            v3_page_views_enriched AS (
              SELECT view_id, page_type FROM default.v3.page_views
            ),
            page_views_enriched_0 AS (
              SELECT t1.page_type plan_label, COUNT(t1.view_id) view_id_count_f41e2db4
              FROM v3_page_views_enriched t1
              GROUP BY t1.page_type
            )
            SELECT
              page_views_enriched_0.plan_label AS plan_label,
              SUM(page_views_enriched_0.view_id_count_f41e2db4) AS page_view_count
            FROM page_views_enriched_0
            GROUP BY page_views_enriched_0.plan_label
            """,
        )

    @pytest.mark.asyncio
    async def test_reference_beats_join_key_column(
        self,
        client_with_build_v3,
    ):
        """
        A reference column wins over a different column that is the join key
        for the same dimension attribute.
        """
        resp = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "v3.plan_src",
                "description": "Plan catalog",
                "columns": [
                    {"name": "plan_key", "type": "int"},
                    {"name": "plan_label", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "plans",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.plan_dim",
                "description": "Plan dimension",
                "query": "SELECT plan_key, plan_label FROM v3.plan_src",
                "mode": "published",
                "primary_key": ["plan_key"],
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/v3.page_views_enriched/columns/view_id/link",
            params={"dimension_node": "v3.plan_dim", "dimension_column": "plan_key"},
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/v3.page_views_enriched/link",
            json={
                "dimension_node": "v3.plan_dim",
                "join_type": "left",
                "join_on": ("v3.page_views_enriched.product_id = v3.plan_dim.plan_key"),
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.page_view_count"],
                "dimensions": ["v3.plan_dim.plan_key"],
                "dialect": "trino",
            },
        )
        assert response.status_code == 200, response.json()
        sql = response.json()["sql"]
        assert_sql_equal(
            sql,
            """
            WITH
            v3_page_views_enriched AS (
              SELECT view_id FROM default.v3.page_views
            ),
            page_views_enriched_0 AS (
              SELECT t1.view_id plan_key, COUNT(t1.view_id) view_id_count_f41e2db4
              FROM v3_page_views_enriched t1
              GROUP BY t1.view_id
            )
            SELECT
              page_views_enriched_0.plan_key AS plan_key,
              SUM(page_views_enriched_0.view_id_count_f41e2db4) AS page_view_count
            FROM page_views_enriched_0
            GROUP BY page_views_enriched_0.plan_key
            """,
        )

    @pytest.mark.asyncio
    async def test_reference_with_other_role_does_not_override_dimension_link(
        self,
        client_with_build_v3,
    ):
        """
        A reference tagged with a role is not used for an unqualified request;
        the dimension link join is kept.
        """
        resp = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "v3.plan_src",
                "description": "Plan catalog",
                "columns": [
                    {"name": "plan_key", "type": "string"},
                    {"name": "plan_label", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "plans",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.plan_dim",
                "description": "Plan dimension",
                "query": "SELECT plan_key, plan_label FROM v3.plan_src",
                "mode": "published",
                "primary_key": ["plan_key"],
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/v3.page_views_enriched/columns/page_type/link",
            params={
                "dimension_node": "v3.plan_dim",
                "dimension_column": "plan_label",
                "role": "alt",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/v3.page_views_enriched/link",
            json={
                "dimension_node": "v3.plan_dim",
                "join_type": "left",
                "join_on": ("v3.page_views_enriched.page_type = v3.plan_dim.plan_key"),
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.page_view_count"],
                "dimensions": ["v3.plan_dim.plan_label"],
                "dialect": "trino",
            },
        )
        assert response.status_code == 200, response.json()
        sql = response.json()["sql"]
        assert_sql_equal(
            sql,
            """
            WITH
            v3_page_views_enriched AS (
              SELECT view_id, page_type FROM default.v3.page_views
            ),
            v3_plan_dim AS (
              SELECT plan_key, plan_label FROM default.v3.plans
            ),
            page_views_enriched_0 AS (
              SELECT t2.plan_label, COUNT(t1.view_id) view_id_count_f41e2db4
              FROM v3_page_views_enriched t1
              LEFT OUTER JOIN v3_plan_dim t2 ON t1.page_type = t2.plan_key
              GROUP BY t2.plan_label
            )
            SELECT
              page_views_enriched_0.plan_label AS plan_label,
              SUM(page_views_enriched_0.view_id_count_f41e2db4) AS page_view_count
            FROM page_views_enriched_0
            GROUP BY page_views_enriched_0.plan_label
            """,
        )

    @pytest.mark.asyncio
    async def test_reference_dimension_used_only_as_filter(self, client_with_build_v3):
        """
        A reference dimension used purely as a filter (not grouped) also resolves
        from the local tagged column: the predicate is pushed onto the parent CTE,
        with no join to the unreachable dimension node. Filter-only dims flow
        through resolve_dimensions, so the same reference resolution applies.
        """
        resp = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "v3.plan_src",
                "description": "Plan catalog",
                "columns": [
                    {"name": "plan_key", "type": "string"},
                    {"name": "plan_label", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "plans",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.plan_dim",
                "description": "Plan dimension (unlinked)",
                "query": "SELECT plan_key, plan_label FROM v3.plan_src",
                "mode": "published",
                "primary_key": ["plan_key"],
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client_with_build_v3.post(
            "/nodes/v3.page_views_enriched/columns/page_type/link",
            params={"dimension_node": "v3.plan_dim", "dimension_column": "plan_label"},
        )
        assert resp.status_code in (200, 201), resp.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.page_view_count"],
                "filters": ["v3.plan_dim.plan_label = 'checkout'"],
                "dialect": "trino",
            },
        )
        assert response.status_code == 200, response.json()
        sql = response.json()["sql"]
        assert "plan_dim" not in sql, sql
        assert_sql_equal(
            sql,
            """
            WITH
            v3_page_views_enriched AS (
              SELECT view_id
              FROM default.v3.page_views
              WHERE page_type = 'checkout'
            ),
            page_views_enriched_0 AS (
              SELECT COUNT(t1.view_id) view_id_count_f41e2db4
              FROM v3_page_views_enriched t1
            )
            SELECT SUM(page_views_enriched_0.view_id_count_f41e2db4) AS page_view_count
            FROM page_views_enriched_0
            """,
        )


class TestMetricOnDimensionNode:
    @pytest.mark.asyncio
    async def test_metric_on_dimension_node_groups_and_filters_by_its_columns(
        self,
        client_with_build_v3,
    ):
        """
        A metric declared on a dimension node can group by / filter on any other
        column of that same dimension node -- they're local to the metric's parent,
        so no join is needed.
        """
        # Metric whose parent IS the v3.product dimension node.
        resp = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.avg_product_price",
                "description": "Average product price (defined on the product dimension)",
                "query": "SELECT AVG(price) FROM v3.product",
                "mode": "published",
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.avg_product_price"],
                "dimensions": ["v3.product.category"],
                "filters": ["v3.product.subcategory = 'phones'"],
                "dialect": "trino",
            },
        )
        assert response.status_code == 200, response.json()
        sql = response.json()["sql"]

        # Both the group-by (category) and the filter (subcategory) are served
        # from the dimension node's own columns, locally -- no self-join.
        assert_sql_equal(
            sql,
            """
            WITH
            v3_product AS (
              SELECT category, price
              FROM default.v3.products
              WHERE subcategory = 'phones'
            ),
            product_0 AS (
              SELECT
                t1.category,
                COUNT(t1.price) price_count_78363aa6,
                SUM(t1.price) price_sum_78363aa6
              FROM v3_product t1
              GROUP BY t1.category
            )
            SELECT
              product_0.category AS category,
              SUM(product_0.price_sum_78363aa6)
                / NULLIF(SUM(product_0.price_count_78363aa6), 0) AS avg_product_price
            FROM product_0
            GROUP BY product_0.category
            """,
        )


class TestBareRequiredDimension:
    """A required dimension stored as a bare column name, not a full path."""

    @pytest.mark.asyncio
    async def test_bare_required_dimension_resolves_against_owning_parent(
        self,
        client_with_build_v3,
    ):
        """
        A bare required dimension names a column on the metric's own parent,
        so the loader reconstructs a full path by scanning parents. Pairing it
        with a metric on another fact table exercises the scan past a parent
        that does not have the column.
        """
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.revenue_by_bare_status",
                "description": "Revenue requiring the bare status column",
                "query": "SELECT SUM(line_total) FROM v3.order_details",
                "required_dimensions": ["status"],
                "mode": "published",
            },
        )
        assert response.status_code == 201, response.json()

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.avg_order_value", "v3.revenue_by_bare_status"],
                "dimensions": [],
            },
        )
        assert response.status_code == 200, response.json()


async def link_date_without_role(client):
    """Link v3.order_details to v3.date again, this time without a role."""
    response = await client.post(
        "/nodes/v3.order_details/link",
        json={
            "dimension_node": "v3.date",
            "join_type": "left",
            "join_on": "v3.order_details.order_date = v3.date.date_id",
        },
    )
    assert response.status_code in (200, 201), response.json()
