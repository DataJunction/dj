"""
Tests for pre-aggregation substitution in SQL generation.

These tests focus on the `/sql/metrics/v3` endpoint which is the primary user-facing API.
Each test validates both:
1. Measures SQL (grain group SQL) - intermediate computation
2. Metrics SQL - final query with combiner expressions applied

Key scenarios:
1. Pre-agg exists with availability -> use materialized table
2. Pre-agg exists without availability -> compute from source
3. No matching pre-agg -> compute from source
4. Grain matching (finer/coarser grain compatibility)
5. Cross-fact metrics with partial pre-agg coverage
6. use_materialized=False -> always compute from source
"""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from datajunction_server.config import Settings
from datajunction_server.construction.build_v3.measures import (
    build_grain_group_from_preagg,
)
from datajunction_server.construction.build_v3.types import (
    BuildContext,
    GrainGroup,
    ResolvedDimension,
)
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.database.preaggregation import (
    PreAggregation,
    compute_expression_hash,
)
from datajunction_server.models.decompose import (
    Aggregability,
    AggregationRule,
    MetricComponent,
    PreAggMeasure,
)
from datajunction_server.models.materialization import MaterializationTarget
from datajunction_server.models.query import V3ColumnMetadata
from datajunction_server.utils import get_query_service_client

from . import assert_sql_equal, get_first_grain_group


async def _register_external_preagg(
    client,
    *,
    metrics,
    dimensions,
    table_ref,
    measure_columns,
    table_columns,
    dimension_columns=None,
    expected_status=201,
):
    """
    Register an externally-built pre-aggregation via /preaggs/register with a
    mocked query service that reports ``table_columns`` for the external table.
    Returns the response (asserts ``expected_status``).
    """

    items = (
        table_columns.items()
        if isinstance(table_columns, dict)
        else [(name, "double") for name in table_columns]
    )

    async def _fake_columns(*args, **kwargs):
        return [SimpleNamespace(name=name, type=type_str) for name, type_str in items]

    mock_qs = MagicMock()
    mock_qs.get_columns_for_table = _fake_columns
    client.app.dependency_overrides[get_query_service_client] = lambda: mock_qs
    try:
        payload = {
            "metrics": metrics,
            "dimensions": dimensions,
            "table": table_ref,
            "measure_columns": measure_columns,
        }
        if dimension_columns is not None:
            payload["dimension_columns"] = dimension_columns
        response = await client.post("/preaggs/register", json=payload)
        assert response.status_code == expected_status, response.text
        return response
    finally:
        del client.app.dependency_overrides[get_query_service_client]


async def _create_daily_balance_metric(client_with_build_v3):
    """Create a semi-additive metric protected by order date."""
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


class TestExternalPreAggRouting:
    """Queries route to externally-registered pre-agg tables via source_column."""

    @pytest.mark.asyncio
    async def test_external_preagg_used_at_exact_grain(self, client_with_build_v3):
        """An exact-grain query reads the external table's physical source column."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "revenue_sum"},
            table_columns=["status", "revenue_sum"],
        )
        # Measures SQL: reads the external table, applying SUM over the
        # user-supplied physical column (revenue_sum) aliased to the measure.
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert measures_response.status_code == 200
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        assert_sql_equal(
            measures_sql,
            """
            SELECT status, SUM(revenue_sum) revenue_sum
            FROM default.analytics.revenue_by_status
            GROUP BY status
            """,
        )

        # Metrics SQL: wraps the pre-agg read in a CTE and applies the combiner.
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT status, SUM(revenue_sum) revenue_sum
                FROM default.analytics.revenue_by_status
                GROUP BY status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.revenue_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_rolls_up_additive(self, client_with_build_v3):
        """An additive measure rolls up from an external pre-agg at a coarser grain."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "revenue_sum"},
            table_columns=["status", "revenue_sum"],
        )
        # Query at a coarser grain (no dimensions) -> roll up the additive sum
        # straight off the external table.
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={"metrics": ["v3.total_revenue"]},
        )
        assert measures_response.status_code == 200
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        assert_sql_equal(
            measures_sql,
            """
            SELECT SUM(revenue_sum) revenue_sum
            FROM default.analytics.revenue_by_status
            """,
        )

        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={"metrics": ["v3.total_revenue"]},
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT SUM(revenue_sum) revenue_sum
                FROM default.analytics.revenue_by_status
            )
            SELECT SUM(order_details_0.revenue_sum) AS total_revenue
            FROM order_details_0
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_retaining_reaggregate_dimension_rolls_up(
        self,
        client_with_build_v3,
    ):
        """A semi-additive metric can read a fine pre-agg that still has the
        protected dimension, then collapse in the final metrics query."""
        await _create_daily_balance_metric(client_with_build_v3)
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.daily_balance"],
            dimensions=[
                "v3.product.category",
                "v3.date.date_id[order]",
            ],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "daily_balance_by_category_day",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.daily_balance": "balance_sum"},
            dimension_columns={"v3.date.date_id[order]": "order_day"},
            table_columns={
                "category": "string",
                "order_day": "int",
                "balance_sum": "double",
            },
        )

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.product.category"],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT category,
                       order_day date_id_order,
                       SUM(balance_sum) balance_sum
                FROM default.analytics.daily_balance_by_category_day
                GROUP BY category, order_day
            )
            SELECT order_details_0.category AS category,
                   MAX_BY(order_details_0.balance_sum, order_details_0.date_id_order)
                       AS daily_balance
            FROM order_details_0
            GROUP BY order_details_0.category
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_missing_reaggregate_dimension_is_not_used(
        self,
        client_with_build_v3,
    ):
        """A semi-additive metric must not read a pre-agg that dropped the key
        required by the final collapse."""
        await _create_daily_balance_metric(client_with_build_v3)
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.daily_balance"],
            dimensions=["v3.product.category"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "daily_balance_by_category",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.daily_balance": "balance_sum"},
            table_columns={"category": "string", "balance_sum": "double"},
        )

        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.product.category"],
            },
        )
        assert response.status_code == 200, response.json()

        sql = response.json()["sql"]
        assert "default.analytics.daily_balance_by_category" not in sql
        assert "MAX_BY(" in sql
        assert "date_id_order" in sql

    @pytest.mark.asyncio
    async def test_external_non_additive_not_rolled_up(self, client_with_build_v3):
        """A non-additive measure (COUNT DISTINCT) does not roll up to a coarser
        grain; the query falls back to raw sources."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.order_count"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "orders_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.order_count": "order_cnt"},
            table_columns=["status", "order_cnt"],
        )
        # Coarser grain than the pre-agg -> a distinct count cannot be summed.
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={"metrics": ["v3.order_count"]},
        )
        assert response.status_code == 200
        sql = get_first_grain_group(response.json())["sql"]
        assert "default.analytics.orders_by_status" not in sql

    @pytest.mark.asyncio
    async def test_external_preagg_serves_unregistered_derived_metric(
        self,
        client_with_build_v3,
    ):
        """
        A derived metric is served by a table registered against its underlying
        measures, without ever being named at registration.

        This is what makes the pre-agg spec workable now that every declared
        metric must name a physical column: a ratio has no column of its own, so
        it cannot be declared -- but registration and matching both work on
        decomposed measure identities rather than metric names, so declaring the
        measures is enough. Here `avg_items_per_order` is
        `total_quantity / order_count`, and neither the registration call nor the
        stored pre-agg mentions it.
        """
        response = await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_quantity", "v3.order_count"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "qty_orders_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={
                "v3.total_quantity": "qty_sum",
                "v3.order_count": "order_id_col",
            },
            table_columns={
                "status": "string",
                "qty_sum": "double",
                "order_id_col": "int",
            },
        )
        # The two measures land in one pre-agg at the finer grain the distinct
        # count needs -- the same grain group the derived metric decomposes to.
        assert len(response.json()["preaggs"]) == 1

        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.avg_items_per_order"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert metrics_response.status_code == 200, metrics_response.text
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT status, SUM(qty_sum) qty_sum, order_id_col
                FROM default.analytics.qty_orders_by_status
                GROUP BY status, order_id_col
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.qty_sum)
                     / NULLIF(COUNT(DISTINCT order_details_0.order_id_col), 0)
                     AS avg_items_per_order
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_not_used_for_incompatible_aggregation(
        self,
        client_with_build_v3,
    ):
        """A SUM-built pre-agg must not satisfy a metric that needs MAX.

        Both metrics decompose to the expression ``unit_price``, so matching on
        the hash alone routed MAX to the SUM pre-agg and computed MAX(sum) rather
        than MAX(row). SUM keeps the agg; MAX falls back to the base fact.
        """
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_unit_price"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "unit_price_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_unit_price": "unit_price_sum"},
            table_columns=["status", "unit_price_sum"],
        )
        # SUM metric routes to the agg (control).
        sum_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_unit_price"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert sum_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(sum_response.json())["sql"],
            """
            SELECT status, SUM(unit_price_sum) unit_price_sum
            FROM default.analytics.unit_price_by_status
            GROUP BY status
            """,
        )
        # MAX metric shares the inner expression but not the aggregation -> it must
        # NOT bind the SUM column; it builds MAX from the base fact instead.
        max_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.max_unit_price"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert max_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(max_response.json())["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.status, oi.unit_price
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, MAX(t1.unit_price) unit_price_max_55cff00f
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_same_expression_two_aggregations(
        self,
        client_with_build_v3,
    ):
        """One pre-agg can carry several aggregations over the same expression,
        each bound to its own column.

        Hash-only identity collapsed them: registration kept only the
        last-declared column and both metrics read it, so the SUM metric summed
        the MAX column.
        """
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_unit_price", "v3.max_unit_price"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "unit_price_both",
                "valid_through_ts": 20250101,
            },
            measure_columns={
                "v3.total_unit_price": "unit_price_sum",
                "v3.max_unit_price": "unit_price_max",
            },
            table_columns={
                "status": "string",
                "unit_price_sum": "double",
                "unit_price_max": "double",
            },
        )
        sum_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_unit_price"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert sum_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(sum_response.json())["sql"],
            """
            SELECT status, SUM(unit_price_sum) unit_price_sum
            FROM default.analytics.unit_price_both
            GROUP BY status
            """,
        )
        max_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.max_unit_price"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert max_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(max_response.json())["sql"],
            """
            SELECT status, MAX(unit_price_max) unit_price_max
            FROM default.analytics.unit_price_both
            GROUP BY status
            """,
        )

    @pytest.mark.asyncio
    async def test_separate_preaggs_same_grain_different_aggregation_coexist(
        self,
        client_with_build_v3,
    ):
        """Two pre-aggs over the same expression and grain, differing only in
        aggregation, are distinct rows and each metric routes to its own table.

        Hash-only dedup made them look like one row, so registering the second
        silently overwrote the first. Both row identity and the UNIQUE
        preagg_hash now include the aggregation.
        """
        for metric, table, column in (
            ("v3.total_unit_price", "unit_price_sum_tbl", "up_sum"),
            ("v3.max_unit_price", "unit_price_max_tbl", "up_max"),
        ):
            await _register_external_preagg(
                client_with_build_v3,
                metrics=[metric],
                dimensions=["v3.order_details.status"],
                table_ref={
                    "catalog": "default",
                    "schema": "analytics",
                    "table": table,
                    "valid_through_ts": 20250101,
                },
                measure_columns={metric: column},
                table_columns={"status": "string", column: "double"},
            )

        listing = await client_with_build_v3.get(
            "/preaggs/",
            params={"node_name": "v3.order_details"},
        )
        assert listing.status_code == 200
        rows = listing.json()["items"]
        assert {
            (measure["aggregation"], measure["source_column"])
            for row in rows
            for measure in row["measures"]
        } == {("SUM", "up_sum"), ("MAX", "up_max")}
        # Distinct rows, and distinct preagg_hash (the column is UNIQUE).
        assert len({row["preagg_hash"] for row in rows}) == len(rows) == 2

        # Each metric reads its own table.
        for metric, table, column, agg in (
            ("v3.total_unit_price", "unit_price_sum_tbl", "up_sum", "SUM"),
            ("v3.max_unit_price", "unit_price_max_tbl", "up_max", "MAX"),
        ):
            response = await client_with_build_v3.get(
                "/sql/measures/v3/",
                params={
                    "metrics": [metric],
                    "dimensions": ["v3.order_details.status"],
                },
            )
            assert response.status_code == 200
            assert_sql_equal(
                get_first_grain_group(response.json())["sql"],
                f"""
                SELECT status, {agg}({column}) {column}
                FROM default.analytics.{table}
                GROUP BY status
                """,
            )

    @pytest.mark.asyncio
    async def test_external_preagg_stranded_by_node_revision(
        self,
        client_with_build_v3,
    ):
        """A pre-agg stops being used once the parent node gains a new revision.

        Pre-aggs are keyed by node_revision_id (via grain_group_hash), so any edit
        that creates a revision -- including a description-only change -- silently
        strands them until they are re-registered. ``dj push`` re-registers in the
        same deploy, but out-of-band registrations go stale with no warning.
        """
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={"status": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_details.status"],
        }
        before = await client_with_build_v3.get("/sql/measures/v3/", params=params)
        assert before.status_code == 200
        assert_sql_equal(
            get_first_grain_group(before.json())["sql"],
            """
            SELECT status, SUM(rev_sum) rev_sum
            FROM default.analytics.revenue_by_status
            GROUP BY status
            """,
        )

        # A description-only edit still produces a new node revision.
        patched = await client_with_build_v3.patch(
            "/nodes/v3.order_details/",
            json={"description": "Order line items (edited)"},
        )
        assert patched.status_code == 200

        # The pre-agg is pinned to the previous revision, so the query now builds
        # from source instead.
        after = await client_with_build_v3.get("/sql/measures/v3/", params=params)
        assert after.status_code == 200
        assert_sql_equal(
            get_first_grain_group(after.json())["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_same_grain_tie_is_first_registered(
        self,
        client_with_build_v3,
    ):
        """When two pre-aggs at the same grain both cover the requested measures,
        the first-registered one wins.

        The matcher prefers the smallest grain (``<``), so equal grain sizes never
        displace an earlier candidate. Pinning this makes the tie-break explicit
        rather than incidental.
        """
        for table, metrics, measure_columns, table_columns in (
            (
                "revenue_only",
                ["v3.total_revenue"],
                {"v3.total_revenue": "rev_sum"},
                {"status": "string", "rev_sum": "double"},
            ),
            (
                "revenue_and_quantity",
                ["v3.total_revenue", "v3.total_quantity"],
                {"v3.total_revenue": "rev_sum", "v3.total_quantity": "qty_sum"},
                {"status": "string", "rev_sum": "double", "qty_sum": "double"},
            ),
        ):
            await _register_external_preagg(
                client_with_build_v3,
                metrics=metrics,
                dimensions=["v3.order_details.status"],
                table_ref={
                    "catalog": "default",
                    "schema": "analytics",
                    "table": table,
                    "valid_through_ts": 20250101,
                },
                measure_columns=measure_columns,
                table_columns=table_columns,
            )

        # Distinct rows: same grain, different measure sets.
        listing = await client_with_build_v3.get(
            "/preaggs/",
            params={"node_name": "v3.order_details"},
        )
        assert len(listing.json()["items"]) == 2

        # Both cover total_revenue; the earlier registration is used.
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(response.json())["sql"],
            """
            SELECT status, SUM(rev_sum) rev_sum
            FROM default.analytics.revenue_only
            GROUP BY status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_multi_hop_role_dimension(
        self,
        client_with_build_v3,
    ):
        """A multi-hop role reference resolves like any other: the mapped physical
        column is read and aliased to the hop-qualified alias.

        ``v3.location.country[customer->home]`` reaches location via customer, so
        the alias is ``country_home``.
        """
        dimension = "v3.location.country[customer->home]"
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[dimension],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_home_country",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={dimension: "home_country"},
            table_columns={"home_country": "string", "rev_sum": "double"},
        )
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={"metrics": ["v3.total_revenue"], "dimensions": [dimension]},
        )
        assert response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(response.json())["sql"],
            """
            SELECT home_country country_home, SUM(rev_sum) rev_sum
            FROM default.analytics.revenue_by_home_country
            GROUP BY home_country
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_pending_not_used(self, client_with_build_v3):
        """A registered pre-agg with no availability (no valid_through_ts) is not
        used to answer queries."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_pending",
            },
            measure_columns={"v3.total_revenue": "revenue_sum"},
            table_columns=["status", "revenue_sum"],
        )
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert response.status_code == 200
        sql = get_first_grain_group(response.json())["sql"]
        assert "default.analytics.revenue_pending" not in sql

    @pytest.mark.asyncio
    async def test_external_preagg_multiple_measures_covered(
        self,
        client_with_build_v3,
    ):
        """Two additive measures registered on one external table are both read
        from it at the exact grain."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_qty_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={
                "v3.total_revenue": "revenue_sum",
                "v3.total_quantity": "qty_sum",
            },
            table_columns=["status", "revenue_sum", "qty_sum"],
        )
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert measures_response.status_code == 200
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        assert_sql_equal(
            measures_sql,
            """
            SELECT status,
                   SUM(revenue_sum) revenue_sum,
                   SUM(qty_sum) qty_sum
            FROM default.analytics.revenue_qty_by_status
            GROUP BY status
            """,
        )

        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT status,
                       SUM(revenue_sum) revenue_sum,
                       SUM(qty_sum) qty_sum
                FROM default.analytics.revenue_qty_by_status
                GROUP BY status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.revenue_sum) AS total_revenue,
                   SUM(order_details_0.qty_sum) AS total_quantity
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_partial_metric_coverage_falls_back(
        self,
        client_with_build_v3,
    ):
        """Pre-agg substitution is all-or-nothing per grain group: if the table
        covers only some of the requested measures at that grain, the whole
        group is computed from source (here total_unit_price is uncovered, so
        even the covered total_revenue/total_quantity come from source)."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_qty_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={
                "v3.total_revenue": "revenue_sum",
                "v3.total_quantity": "qty_sum",
            },
            table_columns=["status", "revenue_sum", "qty_sum"],
        )
        # total_unit_price is NOT covered by the pre-agg.
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": [
                    "v3.total_revenue",
                    "v3.total_quantity",
                    "v3.total_unit_price",
                ],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert measures_response.status_code == 200
        grain_groups = measures_response.json()["grain_groups"]
        # All three FULL-additive measures share one grain group, computed from
        # source -- the pre-agg is not referenced.
        assert len(grain_groups) == 1
        measures_sql = grain_groups[0]["sql"]
        assert "default.analytics.revenue_qty_by_status" not in measures_sql
        assert_sql_equal(
            measures_sql,
            """
            WITH v3_order_details AS (
                SELECT o.status,
                       oi.quantity,
                       oi.unit_price,
                       oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status,
                   SUM(t1.line_total) line_total_sum_e1f61696,
                   SUM(t1.quantity) quantity_sum_06b64d2e,
                   SUM(t1.unit_price) unit_price_sum_55cff00f
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_rollup_over_covered_dimension(
        self,
        client_with_build_v3,
    ):
        """A pre-agg at [status, product_id] answers a coarser [status] query by
        rolling the additive measure up over the dropped dimension."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.order_details.status",
                "v3.order_details.product_id",
            ],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_status_product",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "revenue_sum"},
            table_columns=["status", "product_id", "revenue_sum"],
        )
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert measures_response.status_code == 200
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        assert_sql_equal(
            measures_sql,
            """
            SELECT status, SUM(revenue_sum) revenue_sum
            FROM default.analytics.revenue_by_status_product
            GROUP BY status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_extra_dimension_falls_back(
        self,
        client_with_build_v3,
    ):
        """A query needing a dimension the pre-agg lacks cannot use it (a rollup
        cannot add a grain), so it computes from source."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "revenue_sum"},
            table_columns=["status", "revenue_sum"],
        )
        # product_id is not in the pre-agg grain -> cannot be served by it.
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.order_details.status",
                    "v3.order_details.product_id",
                ],
            },
        )
        assert measures_response.status_code == 200
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        assert "default.analytics.revenue_by_status" not in measures_sql
        assert_sql_equal(
            measures_sql,
            """
            WITH v3_order_details AS (
                SELECT o.status,
                       oi.product_id,
                       oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status,
                   t1.product_id,
                   SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.status, t1.product_id
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_filter_on_covered_dimension(
        self,
        client_with_build_v3,
    ):
        """A filter on a dimension in the pre-agg grain is pushed onto the
        pre-agg read."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "revenue_sum"},
            table_columns=["status", "revenue_sum"],
        )
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.status = 'completed'"],
            },
        )
        assert measures_response.status_code == 200
        # The grain-group read stays a clean pre-agg scan (no filter inlined).
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        assert_sql_equal(
            measures_sql,
            """
            SELECT status, SUM(revenue_sum) revenue_sum
            FROM default.analytics.revenue_by_status
            GROUP BY status
            """,
        )
        # Since status is in the grain, the filter is correctly applied at the
        # metrics layer over the pre-agg-derived CTE (post-aggregation is
        # equivalent to pre-aggregation for a grain column).
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.status = 'completed'"],
            },
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT status, SUM(revenue_sum) revenue_sum
                FROM default.analytics.revenue_by_status
                GROUP BY status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.revenue_sum) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.status = 'completed'
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_filter_on_uncovered_column(
        self,
        client_with_build_v3,
    ):
        """A filter on a column absent from the pre-agg grain forces a fallback
        to source (the pre-agg has already aggregated that column away)."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "revenue_sum"},
            table_columns=["status", "revenue_sum"],
        )
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.product_id = 5"],
            },
        )
        assert measures_response.status_code == 200
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        assert "default.analytics.revenue_by_status" not in measures_sql
        # product_id must be filtered before aggregation, so it is inlined into
        # the source CTE rather than applied over the pre-agg.
        assert_sql_equal(
            measures_sql,
            """
            WITH v3_order_details AS (
                SELECT o.status,
                       oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE oi.product_id = 5
            )
            SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_filter_on_rolled_up_dimension(
        self,
        client_with_build_v3,
    ):
        """A filter on a dimension in the pre-agg grain but rolled away from the
        output is pushed into the scan, on the mapped column, before the roll-up.
        Previously the predicate was dropped and the result over-counted."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status", "v3.product.category"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_by_status_cat",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.product.category": "cat"},
            table_columns={"status": "string", "cat": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_details.status"],
            "filters": ["v3.product.category = 'Electronics'"],
        }
        # Measures SQL: the filter is injected on the physical column `cat`,
        # inside the CTE, before the GROUP BY roll-up.
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params=params,
        )
        assert measures_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(measures_response.json())["sql"],
            """
            SELECT status, cat category, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_by_status_cat
            WHERE cat = 'Electronics'
            GROUP BY status, cat
            """,
        )
        # Metrics SQL: the outer query does not re-apply the (filter-only) cat
        # predicate; it is applied once, inside the CTE.
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params=params,
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT status, cat category, SUM(rev_sum) rev_sum
                FROM default.analytics.rev_by_status_cat
                WHERE cat = 'Electronics'
                GROUP BY status, cat
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_projected_and_rolled_up_filters(
        self,
        client_with_build_v3,
    ):
        """Filters of both kinds in one query land in different places: the
        rolled-up (filter-only) dimension is pushed into the pre-agg scan, while
        the projected dimension's filter stays at the outer query -- applied once
        each, and not swapped.
        """
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status", "v3.product.category"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_status_cat_both",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.product.category": "cat"},
            table_columns={"status": "string", "cat": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_details.status"],
            "filters": [
                "v3.order_details.status = 'completed'",
                "v3.product.category = 'Electronics'",
            ],
        }
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params=params,
        )
        assert measures_response.status_code == 200
        # Only the rolled-up `category` predicate is inlined into the scan.
        assert_sql_equal(
            get_first_grain_group(measures_response.json())["sql"],
            """
            SELECT status, cat category, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_status_cat_both
            WHERE cat = 'Electronics'
            GROUP BY status, cat
            """,
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params=params,
        )
        assert metrics_response.status_code == 200
        # `status` is projected, so its filter is applied over the CTE instead.
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT status, cat category, SUM(rev_sum) rev_sum
                FROM default.analytics.rev_status_cat_both
                WHERE cat = 'Electronics'
                GROUP BY status, cat
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            WHERE order_details_0.status = 'completed'
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_coarsest_covering_agg_wins(
        self,
        client_with_build_v3,
    ):
        """With two pre-aggs registered on one node at different grains, a query
        covered by both reads the coarser one, and a query needing a dimension
        only the finer one carries reads the finer one -- each through its own
        column mapping.
        """
        for table, dimensions, dimension_columns, table_columns in (
            (
                "rev_by_status_cat",
                ["v3.order_details.status", "v3.product.category"],
                {"v3.product.category": "cat"},
                {"status": "string", "cat": "string", "rev_sum": "double"},
            ),
            (
                "rev_by_status_cat_day",
                [
                    "v3.order_details.status",
                    "v3.product.category",
                    "v3.date.date_id[order]",
                ],
                {
                    "v3.product.category": "cat",
                    "v3.date.date_id[order]": "day_key",
                },
                {
                    "status": "string",
                    "cat": "string",
                    "day_key": "int",
                    "rev_sum": "double",
                },
            ),
        ):
            await _register_external_preagg(
                client_with_build_v3,
                metrics=["v3.total_revenue"],
                dimensions=dimensions,
                table_ref={
                    "catalog": "default",
                    "schema": "analytics",
                    "table": table,
                    "valid_through_ts": 20250101,
                },
                measure_columns={"v3.total_revenue": "rev_sum"},
                dimension_columns=dimension_columns,
                table_columns=table_columns,
            )

        # Both cover {status}; the 2-column grain is chosen over the 3-column one.
        both_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert both_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(both_response.json())["sql"],
            """
            SELECT status, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_by_status_cat
            GROUP BY status
            """,
        )

        # Only the finer grain carries the order date, so it wins despite being
        # the larger grain -- and reads its own mapped column.
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_details.status", "v3.date.date_id[order]"],
        }
        finer_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params=params,
        )
        assert finer_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(finer_response.json())["sql"],
            """
            SELECT status, day_key date_id_order, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_by_status_cat_day
            GROUP BY status, day_key
            """,
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params=params,
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT status, day_key date_id_order, SUM(rev_sum) rev_sum
                FROM default.analytics.rev_by_status_cat_day
                GROUP BY status, day_key
            )
            SELECT order_details_0.status AS status,
                   order_details_0.date_id_order AS date_id_order,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status, order_details_0.date_id_order
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_two_roles_of_one_dimension(
        self,
        client_with_build_v3,
    ):
        """Two roles of the same dimension in one pre-agg grain get distinct
        aliases and bind their own physical columns.

        ``country[from]`` and ``country[to]`` both resolve to the column
        ``country``, so they must be disambiguated to ``country_from`` /
        ``country_to``; mapping only the ``to`` role checks the two are bound
        independently rather than sharing one column.
        """
        dimensions = ["v3.location.country[from]", "v3.location.country[to]"]
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=dimensions,
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_by_route",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.location.country[to]": "dest_country"},
            table_columns={
                "country_from": "string",
                "dest_country": "string",
                "rev_sum": "double",
            },
        )
        params = {"metrics": ["v3.total_revenue"], "dimensions": dimensions}
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params=params,
        )
        assert measures_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(measures_response.json())["sql"],
            """
            SELECT country_from, dest_country country_to, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_by_route
            GROUP BY country_from, dest_country
            """,
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params=params,
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT country_from, dest_country country_to, SUM(rev_sum) rev_sum
                FROM default.analytics.rev_by_route
                GROUP BY country_from, dest_country
            )
            SELECT order_details_0.country_from AS country_from,
                   order_details_0.country_to AS country_to,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.country_from, order_details_0.country_to
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_order_by_mapped_dimension(
        self,
        client_with_build_v3,
    ):
        """ORDER BY on a column-mapped dimension sorts on the DJ alias the outer
        query projects, not the pre-agg's physical column (which is out of scope
        there).
        """
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.date.date_id[order]"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_by_day",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.date.date_id[order]": "day_key"},
            table_columns={"day_key": "int", "rev_sum": "double"},
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "orderby": ["v3.date.date_id[order] DESC"],
            },
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT day_key date_id_order, SUM(rev_sum) rev_sum
                FROM default.analytics.rev_by_day
                GROUP BY day_key
            )
            SELECT order_details_0.date_id_order AS date_id_order,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.date_id_order
            ORDER BY date_id_order DESC
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_cross_fact_partial_substitution(
        self,
        client_with_build_v3,
    ):
        """Substitution is per grain group: for a cross-fact metric, the fact
        with an external pre-agg reads it while the other fact computes from
        source, then the two are FULL OUTER JOINed on the shared dimension.

        revenue_per_visitor = total_revenue (order_details) / visitor_count
        (page_views_enriched); only total_revenue is pre-aggregated.
        """
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.customer.customer_id[customer]"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_customer",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "revenue_sum"},
            table_columns=["customer_id", "revenue_sum"],
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.revenue_per_visitor"],
                "dimensions": ["v3.customer.customer_id[customer]"],
            },
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH
            v3_page_views_enriched AS (
                SELECT customer_id
                FROM default.v3.page_views
            ),
            order_details_0 AS (
                SELECT customer_id_customer, SUM(revenue_sum) revenue_sum
                FROM default.analytics.revenue_by_customer
                GROUP BY customer_id_customer
            ),
            page_views_enriched_0 AS (
                SELECT t1.customer_id customer_id_customer, t1.customer_id
                FROM v3_page_views_enriched t1
                GROUP BY t1.customer_id
            ),
            page_views_enriched_0_agg AS (
                SELECT customer_id_customer,
                       COUNT(DISTINCT customer_id) customer_id
                FROM page_views_enriched_0
                GROUP BY customer_id_customer
            )
            SELECT COALESCE(order_details_0.customer_id_customer,
                            page_views_enriched_0_agg.customer_id_customer)
                       AS customer_id_customer,
                   SUM(order_details_0.revenue_sum)
                   / NULLIF(MAX(page_views_enriched_0_agg.customer_id), 0)
                   AS revenue_per_visitor
            FROM order_details_0
            FULL OUTER JOIN page_views_enriched_0_agg
                ON order_details_0.customer_id_customer
                   = page_views_enriched_0_agg.customer_id_customer
            GROUP BY 1
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_renamed_dimension_column(
        self,
        client_with_build_v3,
    ):
        """A grain dimension stored under a different physical column name is read
        via dimension_columns and aliased back to the DJ name."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "revenue_sum"},
            dimension_columns={"v3.order_details.status": "order_status"},
            table_columns={"order_status": "string", "revenue_sum": "double"},
        )
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert measures_response.status_code == 200
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        assert_sql_equal(
            measures_sql,
            """
            SELECT order_status status, SUM(revenue_sum) revenue_sum
            FROM default.analytics.revenue_by_status
            GROUP BY order_status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_joined_key_via_foreign_key_column(
        self,
        client_with_build_v3,
    ):
        """A joined dimension's key, requested through a differently-named parent
        FK column, is aliased to the DJ alias the outer query references.

        The grain group used ``dim.column_name`` (the FK, ``order_date``) instead
        of the alias-registry alias (``date_id_order``), so the metrics query
        selected a column the CTE never exposed -- SQL that could not execute.
        """
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.date.date_id[order]"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_day",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.date.date_id[order]": "day_key"},
            table_columns={"day_key": "int", "rev_sum": "double"},
        )
        # Measures SQL: reads the mapped physical column (day_key) and aliases it
        # to the dimension alias (date_id_order); no join back to the date dim.
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert measures_response.status_code == 200
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        assert_sql_equal(
            measures_sql,
            """
            SELECT day_key date_id_order, SUM(rev_sum) rev_sum
            FROM default.analytics.revenue_by_day
            GROUP BY day_key
            """,
        )
        # Metrics SQL: the outer query references the same alias the CTE exposes
        # (date_id_order), so the query is internally consistent.
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT day_key date_id_order, SUM(rev_sum) rev_sum
                FROM default.analytics.revenue_by_day
                GROUP BY day_key
            )
            SELECT order_details_0.date_id_order AS date_id_order,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.date_id_order
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_rejects_unqualified_role_dimension(
        self,
        client_with_build_v3,
    ):
        """A bare reference is the null role, so it is rejected whenever the
        dimension is reachable only through roles, naming the roles that would
        work. Locally-owned columns and role-free links stay legal.
        """
        for bare, roles in (
            ("v3.location.country", "customer->home, from, to"),
            ("v3.customer.customer_id", "customer"),
        ):
            rejected = await _register_external_preagg(
                client_with_build_v3,
                metrics=["v3.total_revenue"],
                dimensions=[bare],
                table_ref={
                    "catalog": "default",
                    "schema": "analytics",
                    "table": "revenue_by_bare_dimension",
                },
                measure_columns={"v3.total_revenue": "rev_sum"},
                table_columns={"dim": "string", "rev_sum": "double"},
                expected_status=422,
            )
            assert (
                f"{bare} has no role, but {bare.rsplit('.', 1)[0]} is reachable "
                f"from v3.order_details only through roles: {roles}."
            ) in rejected.text

        # References that are legal stay legal: a role-qualified dimension, a
        # locally-owned column, the FK column behind a join, and a role-free link.
        for dimension, table, columns in (
            (
                "v3.location.country[from]",
                "revenue_by_from_country",
                {"country_from": "string", "rev_sum": "double"},
            ),
            (
                "v3.order_details.status",
                "revenue_by_status_local",
                {"status": "string", "rev_sum": "double"},
            ),
            (
                "v3.order_details.order_date",
                "revenue_by_order_date",
                {"order_date": "int", "rev_sum": "double"},
            ),
            (
                "v3.product.category",
                "revenue_by_category_plain",
                {"category": "string", "rev_sum": "double"},
            ),
            (
                "v3.customer.customer_id[customer]",
                "revenue_by_customer_roled",
                {"customer_id_customer": "int", "rev_sum": "double"},
            ),
        ):
            await _register_external_preagg(
                client_with_build_v3,
                metrics=["v3.total_revenue"],
                dimensions=[dimension],
                table_ref={
                    "catalog": "default",
                    "schema": "analytics",
                    "table": table,
                    "valid_through_ts": 20250101,
                },
                measure_columns={"v3.total_revenue": "rev_sum"},
                table_columns=columns,
            )

    @pytest.mark.asyncio
    async def test_external_preagg_role_qualified_ref_routes_and_bare_is_rejected(
        self,
        client_with_build_v3,
    ):
        """A pre-agg registered with a role-qualified reference, including its
        column mapping, serves that reference. The bare spelling is the null
        role, which the dimension does not have, so it is rejected.
        """
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.customer.customer_id[customer]"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_customer_key",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.customer.customer_id[customer]": "cust_key"},
            table_columns={"cust_key": "int", "rev_sum": "double"},
        )
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.customer.customer_id[customer]"],
            },
        )
        assert response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(response.json())["sql"],
            """
            SELECT cust_key customer_id_customer, SUM(rev_sum) rev_sum
            FROM default.analytics.revenue_by_customer_key
            GROUP BY cust_key
            """,
        )

        bare = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.customer.customer_id"],
            },
        )
        assert bare.status_code == 422
        assert "v3.customer.customer_id has no role" in bare.text

    @pytest.mark.asyncio
    async def test_external_preagg_dimension_column_must_exist(
        self,
        client_with_build_v3,
    ):
        """A dimension_columns mapping to a column absent from the table is
        rejected; an unknown dimension key is rejected too."""
        missing = await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={"catalog": "default", "schema": "analytics", "table": "t"},
            measure_columns={"v3.total_revenue": "revenue_sum"},
            dimension_columns={"v3.order_details.status": "nope"},
            table_columns=["order_status", "revenue_sum"],
            expected_status=422,
        )
        assert "not found in table" in missing.json()["message"]

        unknown = await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={"catalog": "default", "schema": "analytics", "table": "t"},
            measure_columns={"v3.total_revenue": "revenue_sum"},
            dimension_columns={"v3.order_details.not_a_dim": "x"},
            table_columns=["order_status", "revenue_sum", "x"],
            expected_status=422,
        )
        assert "not in the pre-aggregation's dimensions" in unknown.json()["message"]

        # A string dimension bound to a numeric column is type-incompatible.
        bad_type = await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={"catalog": "default", "schema": "analytics", "table": "t"},
            measure_columns={"v3.total_revenue": "revenue_sum"},
            dimension_columns={"v3.order_details.status": "status_num"},
            table_columns={"status_num": "bigint", "revenue_sum": "double"},
            expected_status=422,
        )
        assert (
            "not type-compatible with dimension 'v3.order_details.status'"
            in bad_type.json()["message"]
        )

    @pytest.mark.asyncio
    async def test_external_preagg_joined_attribute_read_directly(
        self,
        client_with_build_v3,
    ):
        """A joined dimension attribute stored (denormalized) in the external
        table is read directly from it via dimension_columns -- no join back to
        the dimension node."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_category",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.product.category": "cat"},
            table_columns={"cat": "string", "rev_sum": "double"},
        )
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
            },
        )
        assert measures_response.status_code == 200
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        # No JOIN to the product dimension -- the attribute is read from the agg.
        assert "join" not in measures_sql.lower()
        assert_sql_equal(
            measures_sql,
            """
            SELECT cat category, SUM(rev_sum) rev_sum
            FROM default.analytics.revenue_by_category
            GROUP BY cat
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_renamed_measure_and_dimensions(
        self,
        client_with_build_v3,
    ):
        """Renamed measure and multiple renamed dimensions (a local column and a
        joined attribute) coexist on one external table."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status", "v3.product.category"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "revenue_by_status_category",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={
                "v3.order_details.status": "st",
                "v3.product.category": "cat",
            },
            table_columns={"st": "string", "cat": "string", "rev_sum": "double"},
        )
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status", "v3.product.category"],
            },
        )
        assert measures_response.status_code == 200
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        assert_sql_equal(
            measures_sql,
            """
            SELECT st status, cat category, SUM(rev_sum) rev_sum
            FROM default.analytics.revenue_by_status_category
            GROUP BY st, cat
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_filter_only_dimension_selects_finer_agg(
        self,
        client_with_build_v3,
    ):
        """A filter-only dimension is part of the coverage requirement: with a
        coarse and a fine pre-agg both covering the projected grain, the finer one
        wins because only it carries the filtered dimension. Ignoring filters when
        ranking candidates picked the coarse agg and dropped the predicate."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={"status": "string", "rev_sum": "double"},
        )
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status", "v3.product.category"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_by_status_cat",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={
                "status": "string",
                "category": "string",
                "rev_sum": "double",
            },
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_details.status"],
            "filters": ["v3.product.category = 'Electronics'"],
        }
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params=params,
        )
        assert measures_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(measures_response.json())["sql"],
            """
            SELECT status, category, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_by_status_cat
            WHERE category = 'Electronics'
            GROUP BY status, category
            """,
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params=params,
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT status, category, SUM(rev_sum) rev_sum
                FROM default.analytics.rev_by_status_cat
                WHERE category = 'Electronics'
                GROUP BY status, category
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_filter_pushdown_uses_mapped_column(
        self,
        client_with_build_v3,
    ):
        """A pushed-down predicate on a locally-owned dimension is rewritten to the
        pre-agg's mapped physical column (``st``), not the DJ column name -- which
        would reference a column the external table does not have."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status", "v3.product.category"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_st_cat",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.order_details.status": "st"},
            table_columns={"st": "string", "category": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.product.category"],
            "filters": ["v3.order_details.status = 'completed'"],
        }
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params=params,
        )
        assert measures_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(measures_response.json())["sql"],
            """
            SELECT category, st status, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_st_cat
            WHERE st = 'completed'
            GROUP BY category, st
            """,
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params=params,
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT category, st status, SUM(rev_sum) rev_sum
                FROM default.analytics.rev_st_cat
                WHERE st = 'completed'
                GROUP BY category, st
            )
            SELECT order_details_0.category AS category,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.category
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_dimension_mapping_is_per_agg(
        self,
        client_with_build_v3,
    ):
        """Column mappings are scoped to the pre-agg that declares them: the same
        dimension reads ``order_status`` from one table and ``status`` from
        another, depending on which agg the metric routes to."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_by_st",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.order_details.status": "order_status"},
            table_columns={"order_status": "string", "rev_sum": "double"},
        )
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_quantity"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "qty_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_quantity": "qty_sum"},
            table_columns={"status": "string", "qty_sum": "double"},
        )
        revenue_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert revenue_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(revenue_response.json())["sql"],
            """
            SELECT order_status status, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_by_st
            GROUP BY order_status
            """,
        )
        quantity_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_quantity"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert quantity_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(quantity_response.json())["sql"],
            """
            SELECT status, SUM(qty_sum) qty_sum
            FROM default.analytics.qty_by_status
            GROUP BY status
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_metric_filter_becomes_having(
        self,
        client_with_build_v3,
    ):
        """A metric-valued filter becomes a HAVING over the merge expression on the
        pre-agg column, not over the base-fact expression (which the CTE no longer
        exposes)."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={"status": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_details.status"],
            "filters": ["v3.total_revenue > 100"],
        }
        # The metric filter does not leak into the pre-agg scan.
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params=params,
        )
        assert measures_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(measures_response.json())["sql"],
            """
            SELECT status, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_by_status
            GROUP BY status
            """,
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params=params,
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT status, SUM(rev_sum) rev_sum
                FROM default.analytics.rev_by_status
                GROUP BY status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            HAVING SUM(order_details_0.rev_sum) > 100
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_order_by_metric_with_limit(
        self,
        client_with_build_v3,
    ):
        """ORDER BY on a metric plus LIMIT apply to the outer query only; neither
        leaks into the pre-agg CTE, which would truncate rows before the roll-up."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={"status": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_details.status"],
            "orderby": ["v3.total_revenue DESC"],
            "limit": 10,
        }
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params=params,
        )
        assert measures_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(measures_response.json())["sql"],
            """
            SELECT status, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_by_status
            GROUP BY status
            """,
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params=params,
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT status, SUM(rev_sum) rev_sum
                FROM default.analytics.rev_by_status
                GROUP BY status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            ORDER BY total_revenue DESC
            LIMIT 10
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_degenerate_grains(self, client_with_build_v3):
        """Degenerate grains: an empty-grain pre-agg answers a no-dimension query
        with a GROUP BY-less scan, and a subset grain that drops the agg's leading
        key still rolls up (on the mapped column)."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_total",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={"rev_sum": "double"},
        )
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status", "v3.product.category"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_st_cat",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.product.category": "cat"},
            table_columns={"status": "string", "cat": "string", "rev_sum": "double"},
        )
        # (a) No dimensions at all -> the empty-grain agg, scanned without GROUP BY.
        no_dims = {"metrics": ["v3.total_revenue"]}
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params=no_dims,
        )
        assert measures_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(measures_response.json())["sql"],
            """
            SELECT SUM(rev_sum) rev_sum
            FROM default.analytics.rev_total
            """,
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params=no_dims,
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT SUM(rev_sum) rev_sum
                FROM default.analytics.rev_total
            )
            SELECT SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            """,
        )
        # (b) A subset grain that omits the agg's first grain column (status).
        subset = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.product.category"],
        }
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params=subset,
        )
        assert measures_response.status_code == 200
        assert_sql_equal(
            get_first_grain_group(measures_response.json())["sql"],
            """
            SELECT cat category, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_st_cat
            GROUP BY cat
            """,
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params=subset,
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH order_details_0 AS (
                SELECT cat category, SUM(rev_sum) rev_sum
                FROM default.analytics.rev_st_cat
                GROUP BY cat
            )
            SELECT order_details_0.category AS category,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.category
            """,
        )

    @pytest.mark.asyncio
    async def test_external_preagg_uncovered_distinct_measure_falls_back(
        self,
        client_with_build_v3,
    ):
        """Rejection is about measure coverage, not grain: a COUNT DISTINCT metric
        at exactly the pre-agg's grain still falls back to source when the table
        carries no column for the distinct component."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": "rev_by_status",
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={"status": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.order_count"],
            "dimensions": ["v3.order_details.status"],
        }
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params=params,
        )
        assert measures_response.status_code == 200
        measures_sql = get_first_grain_group(measures_response.json())["sql"]
        assert "default.analytics.rev_by_status" not in measures_sql
        assert_sql_equal(
            measures_sql,
            """
            WITH v3_order_details AS (
                SELECT o.order_id, o.status
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, t1.order_id
            FROM v3_order_details t1
            GROUP BY t1.status, t1.order_id
            """,
        )
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params=params,
        )
        assert metrics_response.status_code == 200
        assert_sql_equal(
            metrics_response.json()["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.order_id, o.status
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.status, t1.order_id
                FROM v3_order_details t1
                GROUP BY t1.status, t1.order_id
            )
            SELECT order_details_0.status AS status,
                   COUNT(DISTINCT order_details_0.order_id) AS order_count
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )


class TestMetricsSQLWithPreAggregation:
    """
    Tests for metrics SQL generation with pre-aggregation substitution.

    Each test runs both measures and metrics SQL to validate the full flow:
    - Measures SQL produces grain-level data (with pre-agg substitution if available)
    - Metrics SQL applies combiner expressions to produce final metric values
    """

    @pytest.mark.asyncio
    async def test_simple_metric_no_preagg(self, client_with_build_v3):
        """
        Simple FULL aggregability metric without pre-aggregation.

        total_revenue = SUM(line_total) - FULL aggregability

        Measures SQL: Applies SUM at requested grain
        Metrics SQL: Wraps in CTE and selects (no additional aggregation needed)
        """
        # Measures SQL
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert measures_response.status_code == 200
        measures_data = get_first_grain_group(measures_response.json())

        assert_sql_equal(
            measures_data["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
        )

        # Metrics SQL
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert metrics_response.status_code == 200
        metrics_data = metrics_response.json()

        # For a simple metric, metrics SQL wraps the grain group in a CTE
        # and applies the combiner (SUM for FULL aggregability)
        assert_sql_equal(
            metrics_data["sql"],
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

    @pytest.mark.asyncio
    async def test_limited_metric_no_preagg(self, client_with_build_v3):
        """
        LIMITED aggregability metric (COUNT DISTINCT) without pre-aggregation.

        order_count = COUNT(DISTINCT order_id) - LIMITED aggregability

        Measures SQL: Outputs grain column (order_id) at finest grain
        Metrics SQL: Applies COUNT(DISTINCT) combiner
        """
        # Measures SQL - outputs grain column, no aggregation
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.order_count"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert measures_response.status_code == 200
        measures_data = get_first_grain_group(measures_response.json())

        # LIMITED aggregability: grain includes order_id, no metric expression
        assert measures_data["aggregability"] == "limited"
        assert "order_id" in measures_data["grain"]
        assert_sql_equal(
            measures_data["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.order_id, o.status
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, t1.order_id
            FROM v3_order_details t1
            GROUP BY t1.status, t1.order_id
            """,
        )

        # Metrics SQL - applies COUNT(DISTINCT) combiner
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.order_count"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert metrics_response.status_code == 200
        metrics_data = metrics_response.json()

        # The combiner COUNT(DISTINCT order_id) is applied here
        assert_sql_equal(
            metrics_data["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.order_id, o.status
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t1.status, t1.order_id
                FROM v3_order_details t1
                GROUP BY t1.status, t1.order_id
            )
            SELECT order_details_0.status AS status,
                   COUNT(DISTINCT order_details_0.order_id) AS order_count
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_derived_metric_no_preagg(self, client_with_build_v3):
        """
        Derived metric (ratio of two metrics) without pre-aggregation.

        avg_order_value = total_revenue / order_count
        - total_revenue: FULL aggregability (SUM)
        - order_count: LIMITED aggregability (COUNT DISTINCT)

        Measures SQL: Merged grain group with both components
        Metrics SQL: Applies combiners and divides
        """
        # Measures SQL
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.avg_order_value"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert measures_response.status_code == 200
        measures_data = get_first_grain_group(measures_response.json())

        # Merged grain group at finest grain (LIMITED dominates)
        assert measures_data["aggregability"] == "limited"
        assert "order_id" in measures_data["grain"]
        assert_sql_equal(
            measures_data["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.order_id, o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, t1.order_id, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.status, t1.order_id
            """,
        )

        # Metrics SQL - applies both combiners and divides
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.avg_order_value"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert metrics_response.status_code == 200
        metrics_data = metrics_response.json()

        # avg_order_value = SUM(total_revenue) / NULLIF(COUNT(DISTINCT order_id), 0)
        assert_sql_equal(
            metrics_data["sql"],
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
                   SUM(order_details_0.line_total_sum_e1f61696) / NULLIF(COUNT(DISTINCT order_details_0.order_id), 0) AS avg_order_value
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_simple_metric_with_preagg(self, client_with_build_v3):
        """
        Simple FULL aggregability metric WITH pre-aggregation available.

        Both measures and metrics SQL should use the pre-agg table.
        """
        # Create pre-agg
        plan_response = await client_with_build_v3.post(
            "/preaggs/plan/",
            json={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert plan_response.status_code == 201
        preagg = plan_response.json()["preaggs"][0]

        # Set availability
        await client_with_build_v3.post(
            f"/preaggs/{preagg['id']}/availability/",
            json={
                "catalog": "warehouse",
                "schema_": "preaggs",
                "table": "v3_revenue_by_status",
                "valid_through_ts": 20250103,
            },
        )

        # Measures SQL - should use pre-agg table
        measures_response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert measures_response.status_code == 200
        measures_data = get_first_grain_group(measures_response.json())

        # Pre-agg table has hashed column name for the measure
        assert_sql_equal(
            measures_data["sql"],
            """
            SELECT status, SUM(line_total_sum_e1f61696) line_total_sum_e1f61696
            FROM warehouse.preaggs.v3_revenue_by_status
            GROUP BY status
            """,
        )

        # Metrics SQL - should also use pre-agg table
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert metrics_response.status_code == 200
        metrics_data = metrics_response.json()

        assert_sql_equal(
            metrics_data["sql"],
            """
            WITH order_details_0 AS (
              SELECT
                status,
                SUM(line_total_sum_e1f61696) line_total_sum_e1f61696
              FROM warehouse.preaggs.v3_revenue_by_status
              GROUP BY  status
            )
            SELECT
              order_details_0.status AS status,
              SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY  order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_derived_metric_with_preagg(self, client_with_build_v3):
        """
        Derived metric with pre-aggregation available for underlying metrics.

        avg_order_value = total_revenue / order_count

        Pre-agg has both total_revenue and order_count at status grain.
        """
        # Create pre-agg with both underlying metrics
        plan_response = await client_with_build_v3.post(
            "/preaggs/plan/",
            json={
                "metrics": ["v3.total_revenue", "v3.order_count"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert plan_response.status_code == 201
        preagg = plan_response.json()["preaggs"][0]

        await client_with_build_v3.post(
            f"/preaggs/{preagg['id']}/availability/",
            json={
                "catalog": "warehouse",
                "schema_": "preaggs",
                "table": "v3_order_metrics",
                "valid_through_ts": 20250103,
            },
        )

        # Metrics SQL for derived metric
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.avg_order_value"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert metrics_response.status_code == 200
        metrics_data = metrics_response.json()

        # Uses pre-agg table, applies combiners
        # Pre-agg has: total_revenue (aggregated) and order_id grain column (for order_count)
        # Note: aggregated columns appear before non-aggregated grain columns
        assert_sql_equal(
            metrics_data["sql"],
            """
            WITH order_details_0 AS (
                SELECT status,
                       SUM(line_total_sum_e1f61696) line_total_sum_e1f61696,
                       order_id
                FROM warehouse.preaggs.v3_order_metrics
                GROUP BY status, order_id
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) / NULLIF(COUNT(DISTINCT order_details_0.order_id), 0) AS avg_order_value
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )


class TestPreAggGrainMatching:
    """Tests for grain compatibility when using pre-aggregations."""

    @pytest.mark.asyncio
    async def test_preagg_at_finer_grain_rolls_up(self, client_with_build_v3):
        """
        Pre-agg at finer grain than requested can be used with roll-up.

        Pre-agg: status + customer_id grain
        Request: status grain only
        Result: SELECT from pre-agg, GROUP BY status (rolls up customer_id)
        """
        # Create pre-agg at finer grain
        plan_response = await client_with_build_v3.post(
            "/preaggs/plan/",
            json={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.order_details.status",
                    "v3.order_details.customer_id",
                ],
            },
        )
        assert plan_response.status_code == 201
        preagg = plan_response.json()["preaggs"][0]

        await client_with_build_v3.post(
            f"/preaggs/{preagg['id']}/availability/",
            json={
                "catalog": "warehouse",
                "schema_": "preaggs",
                "table": "v3_revenue_by_status_customer",
                "valid_through_ts": 20250103,
            },
        )

        # Request at coarser grain
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert metrics_response.status_code == 200
        metrics_data = metrics_response.json()

        # Uses pre-agg and rolls up customer_id
        assert_sql_equal(
            metrics_data["sql"],
            """
            WITH order_details_0 AS (
                SELECT status, SUM(line_total_sum_e1f61696) line_total_sum_e1f61696
                FROM warehouse.preaggs.v3_revenue_by_status_customer
                GROUP BY status
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_preagg_at_coarser_grain_not_used(self, client_with_build_v3):
        """
        Pre-agg at coarser grain than requested CANNOT be used.

        Pre-agg: status grain only
        Request: status + customer_id grain
        Result: Must compute from source (can't invent customer_id values)
        """
        # Create pre-agg at coarser grain
        plan_response = await client_with_build_v3.post(
            "/preaggs/plan/",
            json={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert plan_response.status_code == 201
        preagg = plan_response.json()["preaggs"][0]

        await client_with_build_v3.post(
            f"/preaggs/{preagg['id']}/availability/",
            json={
                "catalog": "warehouse",
                "schema_": "preaggs",
                "table": "v3_revenue_by_status_only",
                "valid_through_ts": 20250103,
            },
        )

        # Request at finer grain - must compute from source
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.order_details.status",
                    "v3.order_details.customer_id",
                ],
            },
        )
        assert metrics_response.status_code == 200
        metrics_data = metrics_response.json()

        # Should NOT use pre-agg, computes from source
        assert "warehouse.preaggs" not in metrics_data["sql"]
        assert (
            "v3_order_details" in metrics_data["sql"]
            or "v3.orders" in metrics_data["sql"]
        )


class TestCrossFactMetrics:
    """Tests for cross-fact derived metrics with pre-aggregation."""

    @pytest.mark.asyncio
    async def test_cross_fact_with_partial_preagg(self, client_with_build_v3):
        """
        Cross-fact metric where one fact has pre-agg, other doesn't.

        revenue_per_visitor = total_revenue (order_details) / visitor_count (page_views)

        Pre-agg exists for total_revenue at customer_id grain.
        No pre-agg for visitor_count.
        """
        # Create pre-agg for order_details only
        plan_response = await client_with_build_v3.post(
            "/preaggs/plan/",
            json={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.customer.customer_id[customer]"],
            },
        )
        assert plan_response.status_code == 201
        preagg = plan_response.json()["preaggs"][0]

        await client_with_build_v3.post(
            f"/preaggs/{preagg['id']}/availability/",
            json={
                "catalog": "warehouse",
                "schema_": "preaggs",
                "table": "v3_revenue_by_customer",
                "valid_through_ts": 20250103,
            },
        )

        # Request cross-fact metric
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.revenue_per_visitor"],
                "dimensions": ["v3.customer.customer_id[customer]"],
            },
        )
        assert metrics_response.status_code == 200
        metrics_data = metrics_response.json()

        # order_details CTE uses pre-agg, page_views CTE computes from source
        assert_sql_equal(
            metrics_data["sql"],
            """
            WITH
            v3_page_views_enriched AS (
            SELECT  customer_id
            FROM default.v3.page_views
            ),
            order_details_0 AS (
            SELECT  customer_id_customer,
                SUM(line_total_sum_e1f61696) line_total_sum_e1f61696
            FROM warehouse.preaggs.v3_revenue_by_customer
            GROUP BY  customer_id_customer
            ),
            page_views_enriched_0 AS (
            SELECT t1.customer_id AS customer_id_customer,
                t1.customer_id
            FROM v3_page_views_enriched t1
            GROUP BY  t1.customer_id
            ),
            page_views_enriched_0_agg AS (
            SELECT  customer_id_customer,
                COUNT(DISTINCT customer_id) AS customer_id
            FROM page_views_enriched_0
            GROUP BY  customer_id_customer
            )

            SELECT  COALESCE(order_details_0.customer_id_customer, page_views_enriched_0_agg.customer_id_customer) AS customer_id_customer,
                SUM(order_details_0.line_total_sum_e1f61696) / NULLIF(MAX(page_views_enriched_0_agg.customer_id), 0) AS revenue_per_visitor
            FROM order_details_0 FULL OUTER JOIN page_views_enriched_0_agg ON order_details_0.customer_id_customer = page_views_enriched_0_agg.customer_id_customer
            GROUP BY  1
            """,
        )

    async def test_cross_fact_with_full_preagg_coverage(self, client_with_build_v3):
        """
        Cross-fact metric where both facts have materialized pre-aggs.

        Both grain groups should read from their respective pre-agg tables,
        then FULL OUTER JOIN on the shared dimension.
        """
        # Create pre-agg for order_details (revenue)
        plan1 = await client_with_build_v3.post(
            "/preaggs/plan/",
            json={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.customer.customer_id[customer]"],
            },
        )
        preagg1 = plan1.json()["preaggs"][0]
        await client_with_build_v3.post(
            f"/preaggs/{preagg1['id']}/availability/",
            json={
                "catalog": "warehouse",
                "schema_": "preaggs",
                "table": "v3_revenue_by_customer",
                "valid_through_ts": 20250103,
            },
        )

        # Create pre-agg for page_views (visitor count)
        plan2 = await client_with_build_v3.post(
            "/preaggs/plan/",
            json={
                "metrics": ["v3.page_view_count"],  # or similar metric from page_views
                "dimensions": ["v3.customer.customer_id[customer]"],
            },
        )
        preagg2 = plan2.json()["preaggs"][0]
        await client_with_build_v3.post(
            f"/preaggs/{preagg2['id']}/availability/",
            json={
                "catalog": "warehouse",
                "schema_": "preaggs",
                "table": "v3_visitors_by_customer",
                "valid_through_ts": 20250103,
            },
        )

        # Request cross-fact metric - should use BOTH pre-aggs
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.revenue_per_visitor"],
                "dimensions": ["v3.customer.customer_id[customer]"],
            },
        )
        # Assert: Both CTEs read from pre-agg tables, FULL OUTER JOINed
        sql = response.json()["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_page_views_enriched AS (
            SELECT  customer_id
            FROM default.v3.page_views
            ),
            order_details_0 AS (
            SELECT  customer_id_customer,
                SUM(line_total_sum_e1f61696) line_total_sum_e1f61696
            FROM warehouse.preaggs.v3_revenue_by_customer
            GROUP BY  customer_id_customer
            ),
            page_views_enriched_0 AS (
            SELECT  t1.customer_id AS customer_id_customer,
                t1.customer_id
            FROM v3_page_views_enriched t1
            GROUP BY  t1.customer_id
            ),
            page_views_enriched_0_agg AS (
            SELECT  customer_id_customer,
                COUNT(DISTINCT customer_id) AS customer_id
            FROM page_views_enriched_0
            GROUP BY  customer_id_customer
            )
            SELECT  COALESCE(order_details_0.customer_id_customer, page_views_enriched_0_agg.customer_id_customer) AS customer_id_customer,
                SUM(order_details_0.line_total_sum_e1f61696) / NULLIF(MAX(page_views_enriched_0_agg.customer_id), 0) AS revenue_per_visitor
            FROM order_details_0 FULL OUTER JOIN page_views_enriched_0_agg ON order_details_0.customer_id_customer = page_views_enriched_0_agg.customer_id_customer
            GROUP BY  1
            """,
        )

    @pytest.mark.asyncio
    async def test_cross_fact_without_shared_dimension_errors(
        self,
        client_with_build_v3,
    ):
        """
        Cross-fact metrics require at least one shared dimension for joining.
        """
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.revenue_per_visitor"],
                "dimensions": [],  # No shared dimension!
            },
        )

        assert response.status_code == 422
        result = response.json()
        assert "require at least one shared dimension" in result["message"]


class TestUseMaterializedFlag:
    """Tests for the use_materialized flag behavior."""

    @pytest.mark.asyncio
    async def test_use_materialized_false_ignores_preagg(self, client_with_build_v3):
        """
        When use_materialized=False, always compute from source.

        This is used when generating SQL for materialization refresh
        to avoid circular references.
        """
        # Create pre-agg with availability
        plan_response = await client_with_build_v3.post(
            "/preaggs/plan/",
            json={
                "metrics": ["v3.total_quantity"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert plan_response.status_code == 201
        preagg = plan_response.json()["preaggs"][0]

        await client_with_build_v3.post(
            f"/preaggs/{preagg['id']}/availability/",
            json={
                "catalog": "warehouse",
                "schema_": "preaggs",
                "table": "v3_quantity_preagg",
                "valid_through_ts": 20250103,
            },
        )

        # Request with use_materialized=False
        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_quantity"],
                "dimensions": ["v3.order_details.status"],
                "use_materialized": "false",
            },
        )
        assert metrics_response.status_code == 200
        metrics_data = metrics_response.json()

        # Should compute from source, not use pre-agg
        assert "warehouse.preaggs" not in metrics_data["sql"]
        assert (
            "v3_order_details" in metrics_data["sql"]
            or "v3.orders" in metrics_data["sql"]
        )

    @pytest.mark.asyncio
    async def test_preagg_without_availability_computes_from_source(
        self,
        client_with_build_v3,
    ):
        """
        Pre-agg exists but has no availability -> compute from source.
        """
        # Create pre-agg but don't set availability
        plan_response = await client_with_build_v3.post(
            "/preaggs/plan/",
            json={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert plan_response.status_code == 201
        # Do NOT set availability

        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert metrics_response.status_code == 200
        metrics_data = metrics_response.json()

        # Should compute from source
        assert "warehouse.preaggs" not in metrics_data["sql"]


class TestBuildGrainGroupFromPreaggErrorPaths:
    """Unit tests for error guard paths in build_grain_group_from_preagg."""

    def _make_ctx(self) -> BuildContext:
        return BuildContext(
            session=None,
            metrics=[],
            dimensions=[],
            use_materialized=True,
        )  # type: ignore[arg-type]

    def _make_grain_group(self, node: Node, components: list) -> GrainGroup:
        return GrainGroup(
            parent_node=node,
            aggregability=Aggregability.FULL,
            grain_columns=[],
            components=components,
        )

    def _make_component(self, name: str, expression: str) -> MetricComponent:
        return MetricComponent(
            name=name,
            expression=expression,
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        )

    def _make_node(self) -> Node:
        revision = NodeRevision(
            name="test_node",
            display_name="Test Node",
            version="v1.0",
        )
        node = Node(name="test_node", type="transform")
        node.current = revision
        return node

    def test_preagg_group_positions_follow_dimension_order(self):
        """Pre-agg grain dimensions retain their positions for bucketing."""
        from datajunction_server.database.availabilitystate import AvailabilityState

        node = self._make_node()
        preagg = PreAggregation(
            node_revision_id=1,
            grain_columns=["test_node.region", "test_node.country"],
            measures=[],
            sql="SELECT 1",
            grain_group_hash="abc",
            preagg_hash="def",
            availability=AvailabilityState(
                catalog="wh",
                schema_="preaggs",
                table="tbl",
                valid_through_ts=99999,
            ),
        )
        dimensions = [
            ResolvedDimension(
                original_ref=f"test_node.{name}",
                node_name="test_node",
                column_name=name,
                role=None,
                join_path=None,
                is_local=True,
            )
            for name in ("region", "country")
        ]

        group = build_grain_group_from_preagg(
            self._make_ctx(),
            self._make_grain_group(node, []),
            preagg,
            resolved_dimensions=dimensions,
            components_per_metric={},
        )

        assert group.dimension_group_by_positions == {
            "test_node.region": 0,
            "test_node.country": 1,
        }
        assert [str(expr) for expr in group.query.select.group_by] == [
            "region",
            "country",
        ]

    def test_raises_when_preagg_has_no_availability(self):
        """build_grain_group_from_preagg raises ValueError if preagg.availability is None."""
        node = self._make_node()
        component = self._make_component("rev_sum", "revenue")
        grain_group = self._make_grain_group(node, [(node, component)])

        preagg = PreAggregation(
            node_revision_id=1,
            grain_columns=[],
            measures=[],
            sql="SELECT 1",
            grain_group_hash="abc",
            preagg_hash="def",
            availability=None,
        )

        with pytest.raises(ValueError, match="has no availability"):
            build_grain_group_from_preagg(
                self._make_ctx(),
                grain_group,
                preagg,
                resolved_dimensions=[],
                components_per_metric={},
            )

    def test_raises_when_component_not_in_preagg_measures(self):
        """build_grain_group_from_preagg raises ValueError if a component has no matching measure."""
        from datajunction_server.database.availabilitystate import AvailabilityState

        node = self._make_node()
        component = self._make_component("rev_sum", "revenue")
        grain_group = self._make_grain_group(node, [(node, component)])

        avail = AvailabilityState(
            catalog="wh",
            schema_="preaggs",
            table="tbl",
            valid_through_ts=99999,
        )
        preagg = PreAggregation(
            node_revision_id=1,
            grain_columns=[],
            measures=[],  # empty — no matching measure
            sql="SELECT 1",
            grain_group_hash="abc",
            preagg_hash="def",
            availability=avail,
        )

        with pytest.raises(ValueError, match="not found in pre-agg"):
            build_grain_group_from_preagg(
                self._make_ctx(),
                grain_group,
                preagg,
                resolved_dimensions=[],
                components_per_metric={},
            )

    def test_deduplicates_repeated_components(self):
        """build_grain_group_from_preagg skips duplicate components (same name)."""
        from datajunction_server.database.availabilitystate import AvailabilityState

        node = self._make_node()
        component = self._make_component("rev_sum", "revenue")
        # Same component twice — second should be skipped
        grain_group = self._make_grain_group(
            node,
            [(node, component), (node, component)],
        )

        expr_hash = compute_expression_hash("revenue")
        measure = PreAggMeasure(
            name="rev_col",
            expression="revenue",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
            expr_hash=expr_hash,
        )
        avail = AvailabilityState(
            catalog="wh",
            schema_="preaggs",
            table="tbl",
            valid_through_ts=99999,
        )
        preagg = PreAggregation(
            node_revision_id=1,
            grain_columns=[],
            measures=[measure],
            sql="SELECT 1",
            grain_group_hash="abc",
            preagg_hash="def",
            availability=avail,
        )

        result = build_grain_group_from_preagg(
            self._make_ctx(),
            grain_group,
            preagg,
            resolved_dimensions=[],
            components_per_metric={},
        )
        # Only one component should appear in output despite two in input
        assert len(result.components) == 1

    @pytest.mark.parametrize(
        ("target", "expected_type", "serialized"),
        [
            (None, "struct", False),
            (MaterializationTarget.DRUID, "binary", True),
        ],
    )
    def test_sketch_merge_converts_for_druid(self, target, expected_type, serialized):
        """A cube reusing an Iceberg pre-agg converts the merged sketch."""
        from datajunction_server.database.availabilitystate import AvailabilityState

        node = self._make_node()
        component = MetricComponent(
            name="rev_digest",
            expression="revenue",
            aggregation="build_digest(revenue, 200)",
            merge="merge_digest",
            merge_args=["200"],
            serialize="digest_to_bytes({})",
            serialize_targets=[MaterializationTarget.DRUID],
            serialize_type="binary",
            rule=AggregationRule(type=Aggregability.FULL),
        )
        measure = PreAggMeasure(
            **component.model_dump(),
            expr_hash=compute_expression_hash("revenue"),
        )
        preagg = PreAggregation(
            node_revision_id=1,
            grain_columns=[],
            measures=[measure],
            columns=[
                V3ColumnMetadata(
                    name="rev_digest",
                    type="struct",
                    semantic_name="test_node:rev_digest",
                    semantic_type="metric_component",
                ),
            ],
            sql="SELECT 1",
            grain_group_hash="abc",
            preagg_hash="def",
            availability=AvailabilityState(
                catalog="wh",
                schema_="preaggs",
                table="tbl",
                valid_through_ts=99999,
            ),
        )
        ctx = self._make_ctx()
        ctx.materialization_target = target

        result = build_grain_group_from_preagg(
            ctx,
            self._make_grain_group(node, [(node, component)]),
            preagg,
            resolved_dimensions=[],
            components_per_metric={},
        )

        assert ("digest_to_bytes(" in str(result.query)) is serialized
        assert "merge_digest(rev_digest, 200)" in str(result.query)
        assert result.columns[0].type == expected_type


class TestPreAggFreshnessGating:
    """
    Routing decisions made against the temporal range a pre-agg's table covers.

    The pre-agg below sits on a date grain and is stale in wall-clock terms, but
    perfectly good for a query bounded inside the range it holds.
    """

    PREAGG_SQL = """
    WITH order_details_0 AS (
        SELECT date_id_order, SUM(revenue_sum) revenue_sum
        FROM default.analytics.revenue_by_date
        GROUP BY date_id_order
    )
    SELECT order_details_0.date_id_order AS date_id_order,
           SUM(order_details_0.revenue_sum) AS total_revenue
    FROM order_details_0
    WHERE order_details_0.date_id_order {predicate}
    GROUP BY order_details_0.date_id_order
    """

    SOURCE_SQL = """
    WITH v3_order_details AS (
        SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
        FROM default.v3.orders o
        JOIN default.v3.order_items oi ON o.order_id = oi.order_id
        WHERE o.order_date {predicate}
    ),
    order_details_0 AS (
        SELECT t1.order_date date_id_order,
               SUM(t1.line_total) line_total_sum_e1f61696
        FROM v3_order_details t1
        GROUP BY t1.order_date
    )
    SELECT order_details_0.date_id_order AS date_id_order,
           SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
    FROM order_details_0
    WHERE order_details_0.date_id_order {predicate}
    GROUP BY order_details_0.date_id_order
    """

    UNFILTERED_SOURCE_SQL = """
    WITH v3_order_details AS (
        SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
        FROM default.v3.orders o
        JOIN default.v3.order_items oi ON o.order_id = oi.order_id
    ),
    order_details_0 AS (
        SELECT t1.order_date date_id_order,
               SUM(t1.line_total) line_total_sum_e1f61696
        FROM v3_order_details t1
        GROUP BY t1.order_date
    )
    SELECT order_details_0.date_id_order AS date_id_order,
           SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
    FROM order_details_0
    GROUP BY order_details_0.date_id_order
    """

    TABLE_REF = {
        "catalog": "default",
        "schema": "analytics",
        "table": "revenue_by_date",
    }

    async def _register(self, client) -> int:
        """Partition the fact on order_date, then adopt a date-grain pre-agg."""
        partition_response = await client.post(
            "/nodes/v3.order_details/columns/order_date/partition",
            json={"type_": "temporal", "format": "yyyyMMdd", "granularity": "day"},
        )
        assert partition_response.status_code == 201
        response = await _register_external_preagg(
            client,
            metrics=["v3.total_revenue"],
            dimensions=["v3.date.date_id[order]"],
            table_ref={**self.TABLE_REF, "valid_through_ts": 20250101},
            measure_columns={"v3.total_revenue": "revenue_sum"},
            table_columns={"date_id_order": "int", "revenue_sum": "double"},
        )
        return response.json()["preaggs"][0]["id"]

    async def _report_range(self, client, preagg_id: int, min_: str, max_: str):
        """Report the actual partition range the external table holds."""
        response = await client.post(
            f"/preaggs/{preagg_id}/availability/",
            json={
                **self.TABLE_REF,
                "valid_through_ts": 20250101,
                "min_temporal_partition": [min_],
                "max_temporal_partition": [max_],
            },
        )
        assert response.status_code == 200, response.text

    def _configure(self, mocker, *, gating: bool, max_staleness: int | None = None):
        # A real Settings instance, so renaming a setting fails here loudly.
        mocker.patch(
            "datajunction_server.construction.build_v3.preagg_freshness.get_settings",
            return_value=Settings(
                preagg_freshness_gating=gating,
                preagg_max_staleness_seconds=max_staleness,
            ),
        )

    async def _metrics_sql(self, client, filters: list[str]) -> str:
        response = await client.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "filters": filters,
            },
        )
        assert response.status_code == 200
        return response.json()["sql"]

    @pytest.mark.asyncio
    async def test_historical_query_uses_a_stale_preagg(
        self,
        client_with_build_v3,
        mocker,
    ):
        """A query bounded inside the watermark is served, however old the table."""
        await self._register(client_with_build_v3)
        self._configure(mocker, gating=True)
        assert_sql_equal(
            await self._metrics_sql(
                client_with_build_v3,
                ["v3.date.date_id[order] <= 20240101"],
            ),
            self.PREAGG_SQL.format(predicate="<= 20240101"),
        )

    @pytest.mark.asyncio
    async def test_query_past_the_watermark_falls_back_to_source(
        self,
        client_with_build_v3,
        mocker,
    ):
        """
        A query reaching past the watermark computes from source instead. Nothing
        but ``valid_through_ts`` has been reported, so that is what it's judged on.
        """
        await self._register(client_with_build_v3)
        self._configure(mocker, gating=True)
        assert_sql_equal(
            await self._metrics_sql(
                client_with_build_v3,
                ["v3.date.date_id[order] <= 20260101"],
            ),
            self.SOURCE_SQL.format(predicate="<= 20260101"),
        )

    @pytest.mark.asyncio
    async def test_query_below_the_covered_range_falls_back_to_source(
        self,
        client_with_build_v3,
        mocker,
    ):
        """The table starts in 2024, so it cannot answer a query reaching to 2020."""
        preagg_id = await self._register(client_with_build_v3)
        await self._report_range(
            client_with_build_v3,
            preagg_id,
            "20240101",
            "20260601",
        )
        self._configure(mocker, gating=True)
        assert_sql_equal(
            await self._metrics_sql(
                client_with_build_v3,
                ["v3.date.date_id[order] >= 20200101"],
            ),
            self.SOURCE_SQL.format(predicate=">= 20200101"),
        )

    @pytest.mark.asyncio
    async def test_query_inside_the_covered_range_uses_the_preagg(
        self,
        client_with_build_v3,
        mocker,
    ):
        """The same table answers a query that starts after its first partition."""
        preagg_id = await self._register(client_with_build_v3)
        await self._report_range(
            client_with_build_v3,
            preagg_id,
            "20240101",
            "20260601",
        )
        self._configure(mocker, gating=True)
        assert_sql_equal(
            await self._metrics_sql(
                client_with_build_v3,
                ["v3.date.date_id[order] >= 20240201"],
            ),
            self.PREAGG_SQL.format(predicate=">= 20240201"),
        )

    @pytest.mark.asyncio
    async def test_reported_max_supersedes_the_watermark(
        self,
        client_with_build_v3,
        mocker,
    ):
        """
        A query past ``valid_through_ts`` but inside the reported partition range
        is served: the range the table actually holds is the stronger signal.
        """
        preagg_id = await self._register(client_with_build_v3)
        await self._report_range(
            client_with_build_v3,
            preagg_id,
            "20240101",
            "20260601",
        )
        self._configure(mocker, gating=True)
        assert_sql_equal(
            await self._metrics_sql(
                client_with_build_v3,
                ["v3.date.date_id[order] <= 20260101"],
            ),
            self.PREAGG_SQL.format(predicate="<= 20260101"),
        )

    @pytest.mark.asyncio
    async def test_gating_off_serves_the_same_query_from_the_preagg(
        self,
        client_with_build_v3,
        mocker,
    ):
        """Default configuration routes exactly as it did before the gate."""
        await self._register(client_with_build_v3)
        self._configure(mocker, gating=False)
        assert_sql_equal(
            await self._metrics_sql(
                client_with_build_v3,
                ["v3.date.date_id[order] <= 20260101"],
            ),
            self.PREAGG_SQL.format(predicate="<= 20260101"),
        )

    @pytest.mark.asyncio
    async def test_open_ended_query_falls_back_under_a_staleness_budget(
        self,
        client_with_build_v3,
        mocker,
    ):
        """
        An unfiltered query implicitly asks for data through now, so a configured
        staleness budget rejects a covered range that far behind.
        """
        preagg_id = await self._register(client_with_build_v3)
        await self._report_range(
            client_with_build_v3,
            preagg_id,
            "20240101",
            "20250101",
        )
        self._configure(mocker, gating=True, max_staleness=86400)
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, []),
            self.UNFILTERED_SOURCE_SQL,
        )


class TestPreAggJoinBack:
    """
    Queries routed to a pre-agg that retained a dimension's key but not the
    attribute asked for. The pre-agg scan becomes a CTE shaped like the parent
    fact -- its retained key projected under the parent's FK column name -- and
    the dimension is joined back onto it.
    """

    TABLE = {
        "catalog": "default",
        "schema": "analytics",
        "table": "rev_by_cust",
        "valid_through_ts": 20250101,
    }

    async def _measures_sql(self, client, params):
        response = await client.get("/sql/measures/v3/", params=params)
        assert response.status_code == 200, response.text
        return get_first_grain_group(response.json())["sql"]

    async def _metrics_sql(self, client, params):
        response = await client.get("/sql/metrics/v3/", params=params)
        assert response.status_code == 200, response.text
        return response.json()["sql"]

    @pytest.mark.asyncio
    async def test_joins_back_to_a_retained_key(self, client_with_build_v3):
        """The grain keeps the customer key under a physical name of its own; the
        requested attribute is read by joining the customer dimension on it.

        The emitted join key is the physical column (``cust_key``), aliased to the
        parent's FK column name (``customer_id``) so the dimension link's join SQL
        resolves against the scan.
        """
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.customer.customer_id[customer]",
                "v3.order_details.status",
            ],
            table_ref=self.TABLE,
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.customer.customer_id[customer]": "cust_key"},
            table_columns={"cust_key": "int", "status": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.customer.name[customer]"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, rev_sum
                FROM default.analytics.rev_by_cust
            )
            SELECT t2.name name_customer, SUM(t1.rev_sum) rev_sum
            FROM v3_order_details_preagg t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY t2.name
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, rev_sum
                FROM default.analytics.rev_by_cust
            ),
            order_details_0 AS (
                SELECT t2.name name_customer, SUM(t1.rev_sum) rev_sum
                FROM v3_order_details_preagg t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                GROUP BY t2.name
            )
            SELECT order_details_0.name_customer AS name_customer,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.name_customer
            """,
        )

    @pytest.mark.asyncio
    async def test_join_back_applies_the_link_default_values(
        self,
        client_with_build_v3,
    ):
        """The attribute read through the join back falls back to the link's
        default for its type, as it does when the query builds from source."""
        response = await client_with_build_v3.post(
            "/nodes/v3.order_details/link",
            json={
                "dimension_node": "v3.customer",
                "join_type": "left",
                "join_on": "v3.order_details.customer_id = v3.customer.customer_id",
                "role": "customer",
                "default_values": {"string": "Unknown"},
            },
        )
        assert response.status_code == 201, response.text
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.customer.customer_id[customer]",
                "v3.order_details.status",
            ],
            table_ref=self.TABLE,
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.customer.customer_id[customer]": "cust_key"},
            table_columns={"cust_key": "int", "status": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.customer.name[customer]"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, rev_sum
                FROM default.analytics.rev_by_cust
            )
            SELECT COALESCE(t2.name, 'Unknown') AS name_customer,
                   SUM(t1.rev_sum) rev_sum
            FROM v3_order_details_preagg t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY COALESCE(t2.name, 'Unknown')
            """,
        )

    @pytest.mark.asyncio
    async def test_filter_on_a_joined_back_attribute_sees_its_default(
        self,
        client_with_build_v3,
    ):
        """A filter-only attribute read by the join back is compared through the
        link's default, so it matches the rows the default stands in for."""
        response = await client_with_build_v3.post(
            "/nodes/v3.order_details/link",
            json={
                "dimension_node": "v3.customer",
                "join_type": "left",
                "join_on": "v3.order_details.customer_id = v3.customer.customer_id",
                "role": "customer",
                "default_values": {"string": "Unknown"},
            },
        )
        assert response.status_code == 201, response.text
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.customer.customer_id[customer]",
                "v3.order_details.status",
            ],
            table_ref=self.TABLE,
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.customer.customer_id[customer]": "cust_key"},
            table_columns={"cust_key": "int", "status": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_details.status"],
            "filters": ["v3.customer.name[customer] = 'Unknown'"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, status, rev_sum
                FROM default.analytics.rev_by_cust
            )
            SELECT t1.status,
                   COALESCE(t2.name, 'Unknown') AS name_customer,
                   SUM(t1.rev_sum) rev_sum
            FROM v3_order_details_preagg t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            WHERE COALESCE(t2.name, 'Unknown') = 'Unknown'
            GROUP BY t1.status, COALESCE(t2.name, 'Unknown')
            """,
        )

    @pytest.mark.asyncio
    async def test_direct_match_beats_a_joining_one(self, client_with_build_v3):
        """A pre-agg covering the request outright wins even when it is at the
        larger grain -- joins rank ahead of grain size, so no join is emitted."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.customer.customer_id[customer]"],
            table_ref={**self.TABLE, "table": "rev_by_cust_key"},
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.customer.customer_id[customer]": "cust_key"},
            table_columns={"cust_key": "int", "rev_sum": "double"},
        )
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.customer.name[customer]",
                "v3.order_details.status",
                "v3.product.category",
            ],
            table_ref={**self.TABLE, "table": "rev_by_name_status_cat"},
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={
                "name_customer": "string",
                "status": "string",
                "category": "string",
                "rev_sum": "double",
            },
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.customer.name[customer]"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            SELECT name_customer, SUM(rev_sum) rev_sum
            FROM default.analytics.rev_by_name_status_cat
            GROUP BY name_customer
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH order_details_0 AS (
                SELECT name_customer, SUM(rev_sum) rev_sum
                FROM default.analytics.rev_by_name_status_cat
                GROUP BY name_customer
            )
            SELECT order_details_0.name_customer AS name_customer,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.name_customer
            """,
        )

    @pytest.mark.asyncio
    async def test_non_additive_measure_builds_from_source(
        self,
        client_with_build_v3,
    ):
        """A distinct count can't be re-aggregated over a rolled-up grain, and a
        join back is by definition a roll-up -- so the query builds from source."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.order_count"],
            dimensions=["v3.customer.customer_id[customer]"],
            table_ref={**self.TABLE, "table": "orders_by_cust"},
            measure_columns={"v3.order_count": "order_cnt"},
            dimension_columns={"v3.customer.customer_id[customer]": "cust_key"},
            table_columns={"cust_key": "int", "order_cnt": "bigint"},
        )
        params = {
            "metrics": ["v3.order_count"],
            "dimensions": ["v3.customer.name[customer]"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details AS (
                SELECT o.order_id, o.customer_id
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t2.name name_customer, t1.order_id
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY t2.name, t1.order_id
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details AS (
                SELECT o.order_id, o.customer_id
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t2.name name_customer, t1.order_id
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                GROUP BY t2.name, t1.order_id
            )
            SELECT order_details_0.name_customer AS name_customer,
                   COUNT(DISTINCT order_details_0.order_id) AS order_count
            FROM order_details_0
            GROUP BY order_details_0.name_customer
            """,
        )

    @pytest.mark.asyncio
    async def test_filter_on_a_joined_back_attribute(self, client_with_build_v3):
        """A predicate on the joined attribute lands after the join: the pre-agg
        scan has no such column, and pushing it into the scan would reference one
        that doesn't exist."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.customer.customer_id[customer]",
                "v3.order_details.status",
            ],
            table_ref=self.TABLE,
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.customer.customer_id[customer]": "cust_key"},
            table_columns={"cust_key": "int", "status": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_details.status"],
            "filters": ["v3.customer.name[customer] = 'Alice'"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, status, rev_sum
                FROM default.analytics.rev_by_cust
            )
            SELECT t1.status, t2.name name_customer, SUM(t1.rev_sum) rev_sum
            FROM v3_order_details_preagg t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            WHERE t2.name = 'Alice'
            GROUP BY t1.status, t2.name
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, status, rev_sum
                FROM default.analytics.rev_by_cust
            ),
            order_details_0 AS (
                SELECT t1.status, t2.name name_customer, SUM(t1.rev_sum) rev_sum
                FROM v3_order_details_preagg t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                WHERE t2.name = 'Alice'
                GROUP BY t1.status, t2.name
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_two_joined_back_attributes_are_both_filtered(
        self,
        client_with_build_v3,
    ):
        """Two filter-only attributes, each one join off a retained key, are ANDed
        into the same WHERE against their own dimension aliases."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.customer.customer_id[customer]",
                "v3.product.product_id",
                "v3.order_details.status",
            ],
            table_ref={**self.TABLE, "table": "rev_cust_prod_status"},
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={
                "v3.customer.customer_id[customer]": "cust_key",
                "v3.product.product_id": "prod_key",
            },
            table_columns={
                "cust_key": "int",
                "prod_key": "int",
                "status": "string",
                "rev_sum": "double",
            },
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_details.status"],
            "filters": [
                "v3.customer.name[customer] = 'Alice'",
                "v3.product.category = 'Electronics'",
            ],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_product AS (
                SELECT product_id, category FROM default.v3.products
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, prod_key product_id, status, rev_sum
                FROM default.analytics.rev_cust_prod_status
            )
            SELECT t1.status,
                   t2.name name_customer,
                   t3.category,
                   SUM(t1.rev_sum) rev_sum
            FROM v3_order_details_preagg t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            LEFT OUTER JOIN v3_product t3 ON t1.product_id = t3.product_id
            WHERE t2.name = 'Alice' AND t3.category = 'Electronics'
            GROUP BY t1.status, t2.name, t3.category
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_product AS (
                SELECT product_id, category FROM default.v3.products
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, prod_key product_id, status, rev_sum
                FROM default.analytics.rev_cust_prod_status
            ),
            order_details_0 AS (
                SELECT t1.status,
                       t2.name name_customer,
                       t3.category,
                       SUM(t1.rev_sum) rev_sum
                FROM v3_order_details_preagg t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                LEFT OUTER JOIN v3_product t3 ON t1.product_id = t3.product_id
                WHERE t2.name = 'Alice' AND t3.category = 'Electronics'
                GROUP BY t1.status, t2.name, t3.category
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_retained_column_that_is_not_the_key(self, client_with_build_v3):
        """The grain keeps ``location_id``, a plain attribute of the customer
        dimension. Joining on it could match many customers per pre-aggregated row
        and multiply the revenue, so the query builds from source instead."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.customer.location_id[customer]"],
            table_ref={**self.TABLE, "table": "rev_by_cust_loc"},
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={"location_id_customer": "int", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.customer.name[customer]"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details AS (
                SELECT o.customer_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t2.name name_customer,
                   SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY t2.name
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details AS (
                SELECT o.customer_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t2.name name_customer,
                       SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                GROUP BY t2.name
            )
            SELECT order_details_0.name_customer AS name_customer,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.name_customer
            """,
        )

    @pytest.mark.asyncio
    async def test_key_retained_at_another_role(self, client_with_build_v3):
        """The grain keeps the location key at the ``from`` role while the query
        asks for the ``to`` role: a different join path, so no match."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.location.location_id[from]"],
            table_ref={**self.TABLE, "table": "rev_by_from_loc"},
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={"location_id_from": "int", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.location.city[to]"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_location AS (
                SELECT location_id, city FROM default.v3.locations
            ),
            v3_order_details AS (
                SELECT o.to_location_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t2.city city_to, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_location t2 ON t1.to_location_id = t2.location_id
            GROUP BY t2.city
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_location AS (
                SELECT location_id, city FROM default.v3.locations
            ),
            v3_order_details AS (
                SELECT o.to_location_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            order_details_0 AS (
                SELECT t2.city city_to, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_location t2 ON t1.to_location_id = t2.location_id
                GROUP BY t2.city
            )
            SELECT order_details_0.city_to AS city_to,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.city_to
            """,
        )

    async def _add_composite_key_dimension(self, client):
        """A dimension keyed on (order_id, line_number), linked to the fact."""
        response = await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.order_line",
                "description": "Order line dimension with a composite primary key",
                "query": (
                    "SELECT order_id, line_number, product_id FROM v3.src_order_items"
                ),
                "mode": "published",
                "primary_key": ["order_id", "line_number"],
            },
        )
        assert response.status_code == 201, response.text
        response = await client.post(
            "/nodes/v3.order_details/link",
            json={
                "dimension_node": "v3.order_line",
                "join_type": "left",
                "join_on": (
                    "v3.order_details.order_id = v3.order_line.order_id "
                    "AND v3.order_details.line_number = v3.order_line.line_number"
                ),
                "role": "line",
            },
        )
        assert response.status_code == 201, response.text

    @pytest.mark.asyncio
    async def test_composite_key_fully_retained(self, client_with_build_v3):
        """Both key columns are in the grain, so the join ANDs them together --
        each pre-aggregated row matches exactly one dimension row."""
        await self._add_composite_key_dimension(client_with_build_v3)
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.order_line.order_id[line]",
                "v3.order_line.line_number[line]",
            ],
            table_ref={**self.TABLE, "table": "rev_by_line"},
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={
                "v3.order_line.order_id[line]": "ord",
                "v3.order_line.line_number[line]": "ln",
            },
            table_columns={"ord": "int", "ln": "int", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_line.product_id[line]"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_order_line AS (
                SELECT order_id, line_number, product_id
                FROM default.v3.order_items
            ),
            v3_order_details_preagg AS (
                SELECT ord order_id, ln line_number, rev_sum
                FROM default.analytics.rev_by_line
            )
            SELECT t2.product_id product_id_line, SUM(t1.rev_sum) rev_sum
            FROM v3_order_details_preagg t1
            LEFT OUTER JOIN v3_order_line t2
                ON t1.order_id = t2.order_id AND t1.line_number = t2.line_number
            GROUP BY t2.product_id
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_order_line AS (
                SELECT order_id, line_number, product_id
                FROM default.v3.order_items
            ),
            v3_order_details_preagg AS (
                SELECT ord order_id, ln line_number, rev_sum
                FROM default.analytics.rev_by_line
            ),
            order_details_0 AS (
                SELECT t2.product_id product_id_line, SUM(t1.rev_sum) rev_sum
                FROM v3_order_details_preagg t1
                LEFT OUTER JOIN v3_order_line t2
                    ON t1.order_id = t2.order_id
                    AND t1.line_number = t2.line_number
                GROUP BY t2.product_id
            )
            SELECT order_details_0.product_id_line AS product_id_line,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.product_id_line
            """,
        )

    @pytest.mark.asyncio
    async def test_composite_key_only_partly_retained(self, client_with_build_v3):
        """Half a composite key can match several dimension rows per pre-aggregated
        row, so the pre-agg is refused and the query builds from source."""
        await self._add_composite_key_dimension(client_with_build_v3)
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_line.order_id[line]"],
            table_ref={**self.TABLE, "table": "rev_by_order"},
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={"order_id_line": "int", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_line.product_id[line]"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_order_details AS (
                SELECT o.order_id,
                       oi.line_number,
                       oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_order_line AS (
                SELECT order_id, line_number, product_id
                FROM default.v3.order_items
            )
            SELECT t2.product_id product_id_line,
                   SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_order_line t2
                ON t1.order_id = t2.order_id AND t1.line_number = t2.line_number
            GROUP BY t2.product_id
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_order_details AS (
                SELECT o.order_id,
                       oi.line_number,
                       oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_order_line AS (
                SELECT order_id, line_number, product_id
                FROM default.v3.order_items
            ),
            order_details_0 AS (
                SELECT t2.product_id product_id_line,
                       SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_order_line t2
                    ON t1.order_id = t2.order_id
                    AND t1.line_number = t2.line_number
                GROUP BY t2.product_id
            )
            SELECT order_details_0.product_id_line AS product_id_line,
                   SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.product_id_line
            """,
        )

    @pytest.mark.asyncio
    async def test_two_dimensions_joined_back(self, client_with_build_v3):
        """Two retained keys, two dimensions joined onto the same scan."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.customer.customer_id[customer]",
                "v3.product.product_id",
            ],
            table_ref={**self.TABLE, "table": "rev_by_cust_prod"},
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={
                "v3.customer.customer_id[customer]": "cust_key",
                "v3.product.product_id": "prod_key",
            },
            table_columns={"cust_key": "int", "prod_key": "int", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.customer.name[customer]", "v3.product.category"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_product AS (
                SELECT product_id, category FROM default.v3.products
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, prod_key product_id, rev_sum
                FROM default.analytics.rev_by_cust_prod
            )
            SELECT t2.name name_customer, t3.category, SUM(t1.rev_sum) rev_sum
            FROM v3_order_details_preagg t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            LEFT OUTER JOIN v3_product t3 ON t1.product_id = t3.product_id
            GROUP BY t2.name, t3.category
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_product AS (
                SELECT product_id, category FROM default.v3.products
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, prod_key product_id, rev_sum
                FROM default.analytics.rev_by_cust_prod
            ),
            order_details_0 AS (
                SELECT t2.name name_customer, t3.category, SUM(t1.rev_sum) rev_sum
                FROM v3_order_details_preagg t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                LEFT OUTER JOIN v3_product t3 ON t1.product_id = t3.product_id
                GROUP BY t2.name, t3.category
            )
            SELECT order_details_0.name_customer AS name_customer,
                   order_details_0.category AS category,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.name_customer, order_details_0.category
            """,
        )

    @pytest.mark.asyncio
    async def test_one_dimension_joined_back_at_two_roles(self, client_with_build_v3):
        """Both location keys are retained, so the same dimension is joined twice
        under distinct aliases -- the two ``city`` columns don't collide."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.location.location_id[from]",
                "v3.location.location_id[to]",
            ],
            table_ref={**self.TABLE, "table": "rev_by_lanes"},
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={
                "v3.location.location_id[from]": "orig",
                "v3.location.location_id[to]": "dest",
            },
            table_columns={"orig": "int", "dest": "int", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.location.city[from]", "v3.location.city[to]"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_location AS (
                SELECT location_id, city FROM default.v3.locations
            ),
            v3_order_details_preagg AS (
                SELECT orig from_location_id, dest to_location_id, rev_sum
                FROM default.analytics.rev_by_lanes
            )
            SELECT t2.city city_from, t3.city city_to, SUM(t1.rev_sum) rev_sum
            FROM v3_order_details_preagg t1
            LEFT OUTER JOIN v3_location t2 ON t1.from_location_id = t2.location_id
            LEFT OUTER JOIN v3_location t3 ON t1.to_location_id = t3.location_id
            GROUP BY t2.city, t3.city
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_location AS (
                SELECT location_id, city FROM default.v3.locations
            ),
            v3_order_details_preagg AS (
                SELECT orig from_location_id, dest to_location_id, rev_sum
                FROM default.analytics.rev_by_lanes
            ),
            order_details_0 AS (
                SELECT t2.city city_from, t3.city city_to, SUM(t1.rev_sum) rev_sum
                FROM v3_order_details_preagg t1
                LEFT OUTER JOIN v3_location t2 ON t1.from_location_id = t2.location_id
                LEFT OUTER JOIN v3_location t3 ON t1.to_location_id = t3.location_id
                GROUP BY t2.city, t3.city
            )
            SELECT order_details_0.city_from AS city_from,
                   order_details_0.city_to AS city_to,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.city_from, order_details_0.city_to
            """,
        )

    @pytest.mark.asyncio
    async def test_joined_attribute_shares_a_name_with_a_preagg_column(
        self,
        client_with_build_v3,
    ):
        """The pre-agg stores ``status`` in a physical column called ``name``, the
        same name as the joined customer attribute. Every reference is
        table-qualified, so the predicate binds to the dimension's ``name`` rather
        than the pre-agg's."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.customer.customer_id[customer]",
                "v3.order_details.status",
            ],
            table_ref={**self.TABLE, "table": "rev_shadowed"},
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={
                "v3.customer.customer_id[customer]": "cust_key",
                "v3.order_details.status": "name",
            },
            table_columns={"cust_key": "int", "name": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.order_details.status"],
            "filters": ["v3.customer.name[customer] = 'Alice'"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, name status, rev_sum
                FROM default.analytics.rev_shadowed
            )
            SELECT t1.status, t2.name name_customer, SUM(t1.rev_sum) rev_sum
            FROM v3_order_details_preagg t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            WHERE t2.name = 'Alice'
            GROUP BY t1.status, t2.name
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details_preagg AS (
                SELECT cust_key customer_id, name status, rev_sum
                FROM default.analytics.rev_shadowed
            ),
            order_details_0 AS (
                SELECT t1.status, t2.name name_customer, SUM(t1.rev_sum) rev_sum
                FROM v3_order_details_preagg t1
                LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
                WHERE t2.name = 'Alice'
                GROUP BY t1.status, t2.name
            )
            SELECT order_details_0.status AS status,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.status
            """,
        )

    @pytest.mark.asyncio
    async def test_joins_back_to_a_materialized_dimension(self, client_with_build_v3):
        """A materialized dimension is joined as its physical table, with no CTE."""
        response = await client_with_build_v3.post(
            "/data/v3.customer/availability/",
            json={
                "catalog": "analytics",
                "schema_": "dim",
                "table": "customer_dim",
                "valid_through_ts": 9999999999,
            },
        )
        assert response.status_code == 200, response.text
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=["v3.customer.customer_id[customer]"],
            table_ref={**self.TABLE, "table": "rev_by_cust_key"},
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.customer.customer_id[customer]": "cust_key"},
            table_columns={"cust_key": "int", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.customer.name[customer]"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_order_details_preagg AS (
                SELECT cust_key customer_id, rev_sum
                FROM default.analytics.rev_by_cust_key
            )
            SELECT t2.name name_customer, SUM(t1.rev_sum) rev_sum
            FROM v3_order_details_preagg t1
            LEFT OUTER JOIN analytics.dim.customer_dim t2
                ON t1.customer_id = t2.customer_id
            GROUP BY t2.name
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_order_details_preagg AS (
                SELECT cust_key customer_id, rev_sum
                FROM default.analytics.rev_by_cust_key
            ),
            order_details_0 AS (
                SELECT t2.name name_customer, SUM(t1.rev_sum) rev_sum
                FROM v3_order_details_preagg t1
                LEFT OUTER JOIN analytics.dim.customer_dim t2
                    ON t1.customer_id = t2.customer_id
                GROUP BY t2.name
            )
            SELECT order_details_0.name_customer AS name_customer,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.name_customer
            """,
        )

    @pytest.mark.asyncio
    async def test_retained_key_is_also_requested(self, client_with_build_v3):
        """Asking for the key alongside the attribute projects the key twice out of
        the scan: once under the parent's FK name for the join, once under the name
        the outer query selects. The second yields to the first, so the two don't
        collide."""
        await _register_external_preagg(
            client_with_build_v3,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.product.product_id",
                "v3.order_details.status",
            ],
            table_ref=self.TABLE,
            measure_columns={"v3.total_revenue": "rev_sum"},
            dimension_columns={"v3.product.product_id": "prod_key"},
            table_columns={"prod_key": "int", "status": "string", "rev_sum": "double"},
        )
        params = {
            "metrics": ["v3.total_revenue"],
            "dimensions": ["v3.product.product_id", "v3.product.category"],
        }
        assert_sql_equal(
            await self._measures_sql(client_with_build_v3, params),
            """
            WITH v3_product AS (
                SELECT product_id, category FROM default.v3.products
            ),
            v3_order_details_preagg AS (
                SELECT prod_key product_id, prod_key product_id_1, rev_sum
                FROM default.analytics.rev_by_cust
            )
            SELECT t1.product_id_1 product_id,
                   t2.category,
                   SUM(t1.rev_sum) rev_sum
            FROM v3_order_details_preagg t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY t1.product_id_1, t2.category
            """,
        )
        assert_sql_equal(
            await self._metrics_sql(client_with_build_v3, params),
            """
            WITH v3_product AS (
                SELECT product_id, category FROM default.v3.products
            ),
            v3_order_details_preagg AS (
                SELECT prod_key product_id, prod_key product_id_1, rev_sum
                FROM default.analytics.rev_by_cust
            ),
            order_details_0 AS (
                SELECT t1.product_id_1 product_id,
                       t2.category,
                       SUM(t1.rev_sum) rev_sum
                FROM v3_order_details_preagg t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t1.product_id_1, t2.category
            )
            SELECT order_details_0.product_id AS product_id,
                   order_details_0.category AS category,
                   SUM(order_details_0.rev_sum) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.product_id, order_details_0.category
            """,
        )


class TestRegistrationUpsertIdentity:
    """
    Registration upserts on the EXACT declaration, never on a wider one.

    The upsert replaces the matched row's measures, SQL and columns wholesale,
    so matching a merely-covering row would strip measures off a pre-agg other
    metrics route to -- and, for an external pre-agg, leave the rewritten row
    still bound to the first registration's physical table.
    """

    @staticmethod
    async def _list_by_table(client) -> dict[str, dict]:
        """Every pre-agg on v3.order_details, keyed by its materialized table."""
        listing = await client.get(
            "/preaggs/",
            params={"node_name": "v3.order_details"},
        )
        assert listing.status_code == 200, listing.text
        return {row["materialized_table_ref"]: row for row in listing.json()["items"]}

    @staticmethod
    async def _register_wide(client, table="wide_by_status"):
        """A pre-agg covering both revenue and quantity, at status grain."""
        return await _register_external_preagg(
            client,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": table,
                "valid_through_ts": 20250101,
            },
            measure_columns={
                "v3.total_revenue": "rev_sum",
                "v3.total_quantity": "qty_sum",
            },
            table_columns={
                "status": "string",
                "rev_sum": "double",
                "qty_sum": "double",
            },
        )

    @staticmethod
    async def _register_narrow(client, table="narrow_by_status"):
        """A pre-agg covering only revenue, at the same grain."""
        return await _register_external_preagg(
            client,
            metrics=["v3.total_revenue"],
            dimensions=["v3.order_details.status"],
            table_ref={
                "catalog": "default",
                "schema": "analytics",
                "table": table,
                "valid_through_ts": 20250101,
            },
            measure_columns={"v3.total_revenue": "rev_sum"},
            table_columns={"status": "string", "rev_sum": "double"},
        )

    @pytest.mark.asyncio
    async def test_narrower_registration_gets_its_own_row(
        self,
        client_with_build_v3,
    ):
        """A narrower declaration inserts rather than cannibalising the wider
        row, which keeps every measure it was registered with."""
        wide = await self._register_wide(client_with_build_v3)
        wide_id = wide.json()["preaggs"][0]["id"]
        narrow = await self._register_narrow(client_with_build_v3)
        narrow_id = narrow.json()["preaggs"][0]["id"]
        assert narrow_id != wide_id

        rows = await self._list_by_table(client_with_build_v3)
        assert set(rows) == {
            "default.analytics.wide_by_status",
            "default.analytics.narrow_by_status",
        }
        assert {
            measure["source_column"]
            for measure in rows["default.analytics.wide_by_status"]["measures"]
        } == {"rev_sum", "qty_sum"}
        assert {
            measure["source_column"]
            for measure in rows["default.analytics.narrow_by_status"]["measures"]
        } == {"rev_sum"}
        # The row bound to the first table was never rewritten to serve the
        # second one's measures.
        assert rows["default.analytics.wide_by_status"]["id"] == wide_id
        assert rows["default.analytics.narrow_by_status"]["id"] == narrow_id

    @pytest.mark.asyncio
    async def test_wider_preagg_still_routes_after_narrower_registration(
        self,
        client_with_build_v3,
    ):
        """The measure only the wider pre-agg covers still reads its table."""
        await self._register_wide(client_with_build_v3)
        await self._register_narrow(client_with_build_v3)

        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_quantity"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert response.status_code == 200, response.text
        assert_sql_equal(
            get_first_grain_group(response.json())["sql"],
            """
            SELECT status, SUM(qty_sum) qty_sum
            FROM default.analytics.wide_by_status
            GROUP BY status
            """,
        )

    @pytest.mark.asyncio
    async def test_identical_registration_still_updates_in_place(
        self,
        client_with_build_v3,
    ):
        """Exact matching is still a match: the same declaration re-registered
        against a new table moves that one row rather than adding another."""
        first = await self._register_wide(client_with_build_v3)
        first_id = first.json()["preaggs"][0]["id"]
        again = await self._register_wide(client_with_build_v3, "wide_moved")
        assert again.json()["preaggs"][0]["id"] == first_id

        rows = await self._list_by_table(client_with_build_v3)
        assert set(rows) == {"default.analytics.wide_moved"}
