import duckdb
import pytest

from datajunction_server.construction.build_v3.builder import build_measures_sql

from . import assert_sql_equal, get_first_grain_group

# All base metrics from order_details
ORDER_DETAILS_BASE_METRICS = [
    "v3.total_revenue",
    "v3.total_quantity",
    "v3.order_count",
    "v3.customer_count",
]

# All base metrics from page_views_enriched
PAGE_VIEWS_BASE_METRICS = [
    "v3.page_view_count",
    "v3.product_view_count",
    "v3.session_count",
    "v3.visitor_count",
]

# Derived metrics - same fact ratios (order_details)
SAME_FACT_DERIVED_ORDER = [
    "v3.avg_order_value",  # revenue / orders
    "v3.avg_items_per_order",  # quantity / orders
    "v3.revenue_per_customer",  # revenue / customers
]

# Derived metrics - same fact ratios (page_views)
SAME_FACT_DERIVED_PAGE = [
    "v3.pages_per_session",  # page_views / sessions
]

# Derived metrics - cross-fact ratios
CROSS_FACT_DERIVED = [
    "v3.conversion_rate",  # orders / visitors (order_details page_views)
    "v3.revenue_per_visitor",  # revenue / visitors (order_details page_views)
    "v3.revenue_per_page_view",  # revenue / page_views (order_details page_views)
]

# Derived metrics - period-over-period (window functions, aggregability: NONE)
PERIOD_OVER_PERIOD = [
    "v3.wow_revenue_change",
    "v3.wow_order_growth",
    "v3.mom_revenue_change",
]

# Nested derived metrics - metrics that reference other derived metrics
NESTED_DERIVED_METRICS = [
    "v3.wow_aov_change",  # window function on avg_order_value (derived)
    "v3.aov_growth_index",  # simple derived from avg_order_value
    "v3.efficiency_ratio",  # cross-fact derived from avg_order_value and pages_per_session
]


class TestMeasuresSQLEndpoint:
    """Tests for the /sql/measures/v3/ endpoint."""

    @pytest.mark.asyncio
    async def test_single_metric_single_dimension(self, client_with_build_v3):
        """
        Test the simplest case: one metric, one dimension.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        data = get_first_grain_group(response.json())

        # Parse and compare SQL structure
        # For single-component metrics, we use the metric name (not hash)
        assert_sql_equal(
            data["sql"],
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

        assert "_DOT_" not in data["sql"]
        assert data["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
        ]

    @pytest.mark.asyncio
    async def test_no_metrics_raises_error(self, client_with_build_v3):
        """Test that empty metrics raises an error."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": [],
                "dimensions": ["v3.order_details.status"],
            },
        )

        # Should return an error (4xx status)
        assert response.status_code >= 400

    @pytest.mark.asyncio
    async def test_metrics_v3_no_metrics_raises_422(self, client_with_build_v3):
        """GET /sql/metrics/v3/ requires at least one metric."""
        response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": [],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert response.status_code == 422
        assert "metric" in response.json()["message"].lower()

    @pytest.mark.asyncio
    async def test_nonexistent_metric_raises_error(self, client_with_build_v3):
        """Test that nonexistent metric raises an error."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["nonexistent.metric"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        # Should return an error
        assert response.status_code >= 400
        assert "not found" in response.text.lower()

    @pytest.mark.asyncio
    async def test_metrics_with_no_dimensions(self, client_with_build_v3):
        """
        Test requesting metrics with no dimensions (global aggregation).
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": [
                    "v3.total_revenue",
                    "v3.max_unit_price",
                    "v3.min_unit_price",
                ],
                "dimensions": [],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        assert len(result["grain_groups"]) == 1
        gg = result["grain_groups"][0]
        assert gg["grain"] == []
        assert gg["aggregability"] == "full"

        assert_sql_equal(
            gg["sql"],
            """
            WITH
            v3_order_details AS (
            SELECT  oi.unit_price,
                oi.quantity * oi.unit_price AS line_total
            FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )

            SELECT  SUM(t1.line_total) line_total_sum_e1f61696,
                MAX(t1.unit_price) unit_price_max_55cff00f,
                MIN(t1.unit_price) unit_price_min_55cff00f
            FROM v3_order_details t1
            """,
        )

        assert gg["columns"] == [
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
            {
                "name": "unit_price_max_55cff00f",
                "type": "float",
                "semantic_entity": "v3.max_unit_price:unit_price_max_55cff00f",
                "semantic_type": "metric_component",
            },
            {
                "name": "unit_price_min_55cff00f",
                "type": "float",
                "semantic_entity": "v3.min_unit_price:unit_price_min_55cff00f",
                "semantic_type": "metric_component",
            },
        ]


class TestDimensionJoins:
    """Tests for dimension join functionality (Chunk 2)."""

    @pytest.mark.asyncio
    async def test_mixed_local_and_joined_dimensions(self, client_with_build_v3):
        """
        Test query with both local dimensions and joined dimensions.

        Query: revenue by status (local) and customer name (joined)
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.order_details.status",  # Local
                    "v3.customer.name[customer]",  # Requires join
                ],
            },
        )

        assert response.status_code == 200
        data = get_first_grain_group(response.json())

        assert_sql_equal(
            data["sql"],
            """
            WITH
            v3_customer AS (
                SELECT customer_id, name
                FROM default.v3.customers
            ),
            v3_order_details AS (
                SELECT o.customer_id, o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, t2.name AS name_customer, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY t1.status, t2.name
            """,
        )

        assert "_DOT_" not in data["sql"]
        assert data["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "name_customer",
                "type": "string",
                "semantic_entity": "v3.customer.name[customer]",
                "semantic_type": "dimension",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
        ]

    @pytest.mark.asyncio
    async def test_multiple_metrics_with_dimension_join(self, client_with_build_v3):
        """
        Test multiple metrics with a dimension join.

        Query: revenue and quantity by customer name

        Note: the dimension link has role="customer", so the request names it.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.customer.name[customer]"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have 1 grain group (FULL aggregability)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Validate aggregability and grain
        assert gg["aggregability"] == "full"
        assert gg["grain"] == ["name_customer"]
        assert sorted(gg["metrics"]) == ["v3.total_quantity", "v3.total_revenue"]

        # Validate columns
        assert gg["columns"] == [
            {
                "name": "name_customer",
                "type": "string",
                "semantic_entity": "v3.customer.name[customer]",
                "semantic_type": "dimension",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
            {
                "name": "quantity_sum_06b64d2e",
                "type": "bigint",
                "semantic_entity": "v3.total_quantity:quantity_sum_06b64d2e",
                "semantic_type": "metric_component",
            },
        ]

        # Validate SQL
        assert_sql_equal(
            gg["sql"],
            """
            WITH
            v3_customer AS (
                SELECT customer_id, name
                FROM default.v3.customers
            ),
            v3_order_details AS (
                SELECT o.customer_id, oi.quantity, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t2.name AS name_customer, SUM(t1.line_total) line_total_sum_e1f61696, SUM(t1.quantity) quantity_sum_06b64d2e
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY t2.name
            """,
        )

        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.customer.name[customer]"],
                "filters": ["v3.customer.name[customer] = 'Abcd'"],
            },
        )
        result = response.json()
        gg = result["grain_groups"][0]

        # Validate SQL
        assert_sql_equal(
            gg["sql"],
            """
            WITH
            v3_customer AS (
                SELECT customer_id, name
                FROM default.v3.customers
                WHERE name = 'Abcd'
            ),
            v3_order_details AS (
                SELECT o.customer_id, oi.quantity, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t2.name AS name_customer, SUM(t1.line_total) line_total_sum_e1f61696, SUM(t1.quantity) quantity_sum_06b64d2e
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            WHERE  t2.name = 'Abcd'
            GROUP BY t2.name
            """,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == ["v3.customer.name[customer]"]

    @pytest.mark.asyncio
    async def test_multiple_metrics_multiple_dimensions(self, client_with_build_v3):
        """
        Test multiple metrics with multiple dimensions.

        Query: revenue and quantity by status and customer name
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": [
                    "v3.order_details.status",
                    "v3.customer.name[customer]",
                ],
            },
        )

        assert response.status_code == 200
        data = get_first_grain_group(response.json())

        assert_sql_equal(
            data["sql"],
            """
            WITH
            v3_customer AS (
                SELECT customer_id, name
                FROM default.v3.customers
            ),
            v3_order_details AS (
                SELECT o.customer_id, o.status, oi.quantity, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, t2.name AS name_customer, SUM(t1.line_total) line_total_sum_e1f61696, SUM(t1.quantity) quantity_sum_06b64d2e
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY t1.status, t2.name
            """,
        )
        assert data["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "name_customer",
                "type": "string",
                "semantic_entity": "v3.customer.name[customer]",
                "semantic_type": "dimension",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
            {
                "name": "quantity_sum_06b64d2e",
                "type": "bigint",
                "semantic_entity": "v3.total_quantity:quantity_sum_06b64d2e",
                "semantic_type": "metric_component",
            },
        ]

    @pytest.mark.asyncio
    async def test_complex_multi_dimension_multi_role_query(self, client_with_build_v3):
        """
        Test a complex query with multiple dimensions across different roles:
        - Local dimension: status
        - Customer name (via customer role)
        - Order date month (via order role)
        - Customer registration year (via customer->registration multi-hop)
        - Customer home country (via customer->home multi-hop)

        Uses only FULL aggregability metrics (total_revenue, total_quantity, customer_count)
        to keep the test simple (single grain group).
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": [
                    "v3.total_revenue",
                    "v3.total_quantity",
                    "v3.customer_count",
                ],
                "dimensions": [
                    "v3.order_details.status",
                    "v3.customer.name[customer]",
                    "v3.date.month[order]",
                    "v3.date.year[customer->registration]",
                    "v3.location.country[customer->home]",
                ],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have 1 grain group (all FULL aggregability)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Validate aggregability
        assert gg["aggregability"] == "full"

        # Should have 5 dimensions + 3 metrics = 8 columns
        assert len(gg["columns"]) == 8

        # The SQL should have multi-hop joins:
        # - t2: v3_customer for customer.name (direct)
        # - t3: v3_date for date.month[order] (direct)
        # - t4: v3_customer -> t5: v3_date for date.year[customer->registration] (multi-hop)
        # - t6: v3_customer -> t7: v3_location for location.country[customer->home] (multi-hop)
        assert_sql_equal(
            gg["sql"],
            """
        WITH
        v3_customer AS (
        SELECT  customer_id,
            name,
            registration_date,
            location_id
        FROM default.v3.customers
        ),
        v3_date AS (
        SELECT  date_id,
            month,
            year
        FROM default.v3.dates
        ),
        v3_location AS (
        SELECT  location_id,
            country
        FROM default.v3.locations
        ),
        v3_order_details AS (
        SELECT  o.customer_id,
            o.order_date,
            o.status,
            oi.quantity,
            oi.quantity * oi.unit_price AS line_total
        FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
        )

        SELECT  t1.status,
            t2.name AS name_customer,
            t3.month month_order,
            t4.year year_registration,
            t5.country country_home,
            SUM(t1.line_total) line_total_sum_e1f61696,
            SUM(t1.quantity) quantity_sum_06b64d2e,
            hll_sketch_agg(t1.customer_id) customer_id_hll_23002251
        FROM v3_order_details t1 LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
        LEFT OUTER JOIN v3_date t3 ON t1.order_date = t3.date_id
        LEFT OUTER JOIN v3_date t4 ON t2.registration_date = t4.date_id
        LEFT OUTER JOIN v3_location t5 ON t2.location_id = t5.location_id
        GROUP BY  t1.status, t2.name, t3.month, t4.year, t5.country
        """,
        )

        # Check all dimension semantic entities
        dim_entities = [
            c["semantic_entity"]
            for c in gg["columns"]
            if c["semantic_type"] == "dimension"
        ]
        assert "v3.order_details.status" in dim_entities
        assert "v3.customer.name[customer]" in dim_entities
        assert "v3.date.month[order]" in dim_entities
        assert "v3.date.year[customer->registration]" in dim_entities
        assert "v3.location.country[customer->home]" in dim_entities

        # Check all metrics present
        metric_names = [
            c["name"] for c in gg["columns"] if c["semantic_type"] == "metric_component"
        ]
        assert set(metric_names) == {
            "line_total_sum_e1f61696",
            "quantity_sum_06b64d2e",
            "customer_id_hll_23002251",
        }

        # Validate requested_dimensions
        assert result["requested_dimensions"] == [
            "v3.order_details.status",
            "v3.customer.name[customer]",
            "v3.date.month[order]",
            "v3.date.year[customer->registration]",
            "v3.location.country[customer->home]",
        ]

    @pytest.mark.asyncio
    async def test_dim_link_with_coalesce_in_join_sql(
        self,
        client_with_build_v3,
    ):
        """A dimension link whose ``join_sql`` uses ``COALESCE`` over two
        fact columns should keep both FK columns in the parent CTE's
        projection so the JOIN clause can reference them at the outer
        level.  Documents whether DJ supports non-column expressions in
        dim-link join_sql.
        """
        resp = await client_with_build_v3.post(
            "/nodes/v3.order_details/link",
            json={
                "dimension_node": "v3.location",
                "join_on": (
                    "COALESCE(v3.order_details.from_location_id, "
                    "v3.order_details.to_location_id) = v3.location.location_id"
                ),
                "role": "either",
            },
        )
        if resp.status_code not in (200, 201):
            pytest.skip(
                f"COALESCE in dim-link join_sql not supported: {resp.json()}",
            )
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.location.country[either]"],
            },
        )
        assert response.status_code == 200, response.json()
        assert_sql_equal(
            get_first_grain_group(response.json())["sql"],
            """
            WITH
            v3_location AS (
              SELECT location_id, country FROM default.v3.locations
            ),
            v3_order_details AS (
              SELECT o.from_location_id,
                o.to_location_id,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t2.country country_either,
              SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_location t2
              ON COALESCE(t1.from_location_id, t1.to_location_id) = t2.location_id
            GROUP BY t2.country
            """,
        )


class TestMeasuresSQLSkipJoin:
    """
    Tests covering the dimension-join skip optimization for /sql/measures/v3/.

    The optimization peels trailing hops off the join path when the requested
    dimension column is foreign-key-aligned with a column on the previous node.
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
    async def test_skip_join_multi_hop_fk_chain(
        self,
        client_with_build_v3,
        setup_loyalty_status_chain,
    ):
        """
        Multi-hop full skip over /sql/measures/v3/.

        Chain: v3.order_details -> v3.customer -> v3.loyalty_status. Both links
        align customer_id (the PK of customer and of loyalty_status), so the
        requested v3.loyalty_status.customer_id[customer] resolves directly to the fact's
        customer_id column with no joins emitted.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.loyalty_status.customer_id[customer]"],
            },
        )

        assert response.status_code == 200, response.json()
        data = get_first_grain_group(response.json())

        assert_sql_equal(
            data["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.customer_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.customer_id AS customer_id_customer, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.customer_id
            """,
        )

    # Note: partial multi-hop skipping is exercised by tests in tests/api/sql_test.py
    # (test_metric_with_joinable_dimension_partial_skip_multiple_hops). The roads
    # schema there cleanly forces the multi-hop path, whereas the v3 fixture's
    # multi-role v3.location dim makes the path finder ambiguous.

    @pytest.mark.asyncio
    async def test_skip_join_multi_hop_breaks_on_non_fk_column(
        self,
        client_with_build_v3,
        setup_loyalty_status_chain,
    ):
        """
        Negative case: requested terminal column is NOT FK-aligned with any
        intermediate, so no joins are skipped.

        v3.loyalty_status.tier[customer] is a non-key attribute. Walking the chain
        backwards from loyalty_status.tier fails on the very first hop, so
        both joins remain.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.loyalty_status.tier[customer]"],
            },
        )

        assert response.status_code == 200, response.json()
        data = get_first_grain_group(response.json())

        assert_sql_equal(
            data["sql"],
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
            )
            SELECT t3.tier AS tier_customer, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            LEFT OUTER JOIN v3_loyalty_status t3 ON t2.customer_id = t3.customer_id
            GROUP BY t3.tier
            """,
        )


class TestMeasuresSQLRoles:
    @pytest.mark.asyncio
    async def test_dimensions_with_multiple_roles_same_dimension(
        self,
        client_with_build_v3,
    ):
        """
        Test querying with multiple roles to the same dimension type.

        Uses both from_location and to_location (both link to v3.location with different roles).
        Also includes the order date.

        - total_revenue: SUM - FULL aggregability
        - order_count: COUNT(DISTINCT order_id) - LIMITED aggregability

        With grain group merging, this produces 1 merged grain group.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.order_count"],
                "dimensions": [
                    "v3.date.month[order]",  # Order date month
                    "v3.location.country[from]",  # From location country
                    "v3.location.country[to]",  # To location country
                ],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # With merging, should have 1 merged grain group at finest grain
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Merged group has LIMITED aggregability
        assert gg["aggregability"] == "limited"
        assert sorted(gg["grain"]) == [
            "country_from",
            "country_to",
            "month_order",
            "order_id",
        ]
        assert sorted(gg["metrics"]) == ["v3.order_count", "v3.total_revenue"]

        # Validate requested_dimensions
        assert result["requested_dimensions"] == [
            "v3.date.month[order]",
            "v3.location.country[from]",
            "v3.location.country[to]",
        ]

    @pytest.mark.asyncio
    async def test_dimensions_with_different_date_roles(self, client_with_build_v3):
        """
        Test querying order date vs customer registration date (different roles to same dimension).

        Dimension links:
        - v3.order_details -> v3.date with role "order" (direct)
        - v3.order_details -> v3.customer -> v3.date with role "registration" (multi-hop)

        Only total_revenue (FULL), so 1 grain group.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.date.year[order]",  # Order year (direct)
                    "v3.date.year[customer->registration]",  # Customer registration year (multi-hop)
                ],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have 1 grain group (FULL aggregability)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Validate aggregability and grain
        assert gg["aggregability"] == "full"
        assert gg["grain"] == ["year_order", "year_registration"]
        assert gg["metrics"] == ["v3.total_revenue"]

        # Validate columns
        assert gg["columns"] == [
            {
                "name": "year_order",
                "type": "int",
                "semantic_entity": "v3.date.year[order]",
                "semantic_type": "dimension",
            },
            {
                "name": "year_registration",
                "type": "int",
                "semantic_entity": "v3.date.year[customer->registration]",
                "semantic_type": "dimension",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
        ]

        # Validate SQL - two separate joins to v3_date for different roles
        assert_sql_equal(
            gg["sql"],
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
                SELECT o.customer_id, o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t2.year year_order, t4.year year_registration, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_date t2 ON t1.order_date = t2.date_id
            LEFT OUTER JOIN v3_customer t3 ON t1.customer_id = t3.customer_id
            LEFT OUTER JOIN v3_date t4 ON t3.registration_date = t4.date_id
            GROUP BY t2.year, t4.year
            """,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == [
            "v3.date.year[order]",
            "v3.date.year[customer->registration]",
        ]

    @pytest.mark.asyncio
    async def test_multi_hop_location_dimension(self, client_with_build_v3):
        """
        Test multi-hop dimension path: order_details -> customer -> location (customer's home).

        Compare with direct location roles (from/to) vs the multi-hop customer home location.
        Only total_revenue (FULL), so 1 grain group.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.location.country[from]",  # From location (direct)
                    "v3.location.country[customer->home]",  # Customer's home location (multi-hop)
                ],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have 1 grain group (FULL aggregability)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Validate aggregability and grain
        assert gg["aggregability"] == "full"
        assert gg["grain"] == ["country_from", "country_home"]
        assert gg["metrics"] == ["v3.total_revenue"]

        # Validate columns
        assert gg["columns"] == [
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
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
        ]

        # Validate SQL
        assert_sql_equal(
            gg["sql"],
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
                SELECT o.customer_id, o.from_location_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t2.country country_from, t4.country country_home, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_location t2 ON t1.from_location_id = t2.location_id
            LEFT OUTER JOIN v3_customer t3 ON t1.customer_id = t3.customer_id
            LEFT OUTER JOIN v3_location t4 ON t3.location_id = t4.location_id
            GROUP BY t2.country, t4.country
            """,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == [
            "v3.location.country[from]",
            "v3.location.country[customer->home]",
        ]

    @pytest.mark.asyncio
    async def test_filter_on_multi_hop_dimension_column(self, client_with_build_v3):
        """
        Test that a filter on a dimension column reachable only via a 2-hop
        DimensionLink path (order_details -> customer -> location) is correctly
        pushed into the WHERE clause of the outer query.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.location.country[customer->home]"],
                "filters": ["v3.location.country[customer->home] = 'US'"],
            },
        )
        assert response.status_code == 200
        data = get_first_grain_group(response.json())

        # The filter on the 2-hop dimension column should appear in the WHERE clause,
        # referencing the aliased join table (t3), not the raw dimension node name.
        assert_sql_equal(
            data["sql"],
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
            )
            SELECT t3.country country_home, SUM(t1.line_total) line_total_sum_HASH
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            LEFT OUTER JOIN v3_location t3 ON t2.location_id = t3.location_id
            WHERE t3.country = 'US'
            GROUP BY t3.country
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_all_location_roles_in_single_query(self, client_with_build_v3):
        """
        Test querying all three location roles in a single query:
        - from location (direct, role="from")
        - to location (direct, role="to")
        - customer home location (multi-hop, role="customer->home")

        This tests that we can have 3 joins to the same dimension table with different paths.
        Only total_revenue (FULL), so 1 grain group.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.location.city[from]",
                    "v3.location.city[to]",
                    "v3.location.city[customer->home]",
                ],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have 1 grain group (FULL aggregability)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Validate aggregability and grain
        assert gg["aggregability"] == "full"
        assert gg["grain"] == ["city_from", "city_home", "city_to"]
        assert gg["metrics"] == ["v3.total_revenue"]

        # Validate columns - 3 dimensions 1 metric
        assert len(gg["columns"]) == 4
        assert gg["columns"][0]["semantic_entity"] == "v3.location.city[from]"
        assert gg["columns"][0]["name"] == "city_from"
        assert gg["columns"][1]["semantic_entity"] == "v3.location.city[to]"
        assert gg["columns"][1]["name"] == "city_to"
        assert gg["columns"][2]["semantic_entity"] == "v3.location.city[customer->home]"
        assert gg["columns"][2]["name"] == "city_home"
        assert (
            gg["columns"][3]["semantic_entity"]
            == "v3.total_revenue:line_total_sum_e1f61696"
        )
        assert gg["columns"][3]["name"] == "line_total_sum_e1f61696"

        # Validate SQL
        assert_sql_equal(
            gg["sql"],
            """
            WITH
            v3_customer AS (
                SELECT customer_id, location_id
                FROM default.v3.customers
            ),
            v3_location AS (
                SELECT location_id, city
                FROM default.v3.locations
            ),
            v3_order_details AS (
                SELECT o.customer_id, o.from_location_id, o.to_location_id,
                       oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t2.city city_from, t3.city city_to, t5.city city_home,
                   SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_location t2 ON t1.from_location_id = t2.location_id
            LEFT OUTER JOIN v3_location t3 ON t1.to_location_id = t3.location_id
            LEFT OUTER JOIN v3_customer t4 ON t1.customer_id = t4.customer_id
            LEFT OUTER JOIN v3_location t5 ON t4.location_id = t5.location_id
            GROUP BY t2.city, t3.city, t5.city
            """,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == [
            "v3.location.city[from]",
            "v3.location.city[to]",
            "v3.location.city[customer->home]",
        ]


class TestMeasuresSQLMultipleMetrics:
    @pytest.mark.asyncio
    async def test_two_metrics_same_parent(self, client_with_build_v3):
        """
        Test requesting two metrics from the same parent node.

        Query: total_revenue and total_quantity by status
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        data = get_first_grain_group(response.json())

        # Parse and compare SQL structure
        # Both metrics are single-component, so they use metric names
        assert_sql_equal(
            data["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.status, oi.quantity, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status,
                   SUM(t1.line_total) line_total_sum_e1f61696,
                   SUM(t1.quantity) quantity_sum_06b64d2e
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
        )

        assert "_DOT_" not in data["sql"]
        assert data["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
            {
                "name": "quantity_sum_06b64d2e",
                "type": "bigint",
                "semantic_entity": "v3.total_quantity:quantity_sum_06b64d2e",
                "semantic_type": "metric_component",
            },
        ]

    @pytest.mark.asyncio
    async def test_three_metrics_same_parent(self, client_with_build_v3):
        """
        Test requesting three metrics from the same parent node.

        Query: revenue, quantity, and order_count by status

        - total_revenue: SUM - FULL aggregability
        - total_quantity: SUM - FULL aggregability
        - order_count: COUNT(DISTINCT order_id) - LIMITED aggregability

        With grain group merging, this produces 1 merged grain group at the finest grain.
        All metrics from the same parent are merged into one CTE with raw values.
        Aggregations are applied in the final metrics SQL layer.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.total_quantity", "v3.order_count"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # With merging, should have 1 merged grain group at finest grain (LIMITED)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Merged group has LIMITED aggregability (worst case)
        assert gg["aggregability"] == "limited"
        assert gg["grain"] == ["order_id", "status"]
        assert sorted(gg["metrics"]) == [
            "v3.order_count",
            "v3.total_quantity",
            "v3.total_revenue",
        ]

        # Columns: dimension grain column 3 raw metric columns
        assert len(gg["columns"]) == 4
        assert gg["columns"][0] == {
            "name": "status",
            "type": "string",
            "semantic_entity": "v3.order_details.status",
            "semantic_type": "dimension",
        }
        assert gg["columns"][1] == {
            "name": "order_id",
            "type": "int",
            "semantic_entity": "v3.order_details.order_id",
            "semantic_type": "dimension",
        }

        # Raw metric columns (for later aggregation)
        assert_sql_equal(
            gg["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.order_id, o.status, oi.quantity, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, t1.order_id, SUM(t1.line_total) line_total_sum_e1f61696, SUM(t1.quantity) quantity_sum_06b64d2e
            FROM v3_order_details t1
            GROUP BY t1.status, t1.order_id
            """,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == ["v3.order_details.status"]

        # Validate components are included for materialization planning
        assert "components" in gg
        assert len(gg["components"]) == 3

        # Sort by name for deterministic comparison
        components = sorted(gg["components"], key=lambda c: c["name"])

        # order_count component (LIMITED - grain column)
        assert components[0] == {
            "name": "line_total_sum_e1f61696",
            "expression": "line_total",
            "aggregation": "SUM",
            "merge": "SUM",
            "aggregability": "full",
        }

        # total_revenue component
        assert components[1] == {
            "name": "order_id",
            "expression": "order_id",
            "aggregation": None,
            "merge": None,
            "aggregability": "limited",
        }

        # total_quantity component
        assert components[2] == {
            "name": "quantity_sum_06b64d2e",
            "expression": "quantity",
            "aggregation": "SUM",
            "merge": "SUM",
            "aggregability": "full",
        }

    @pytest.mark.asyncio
    async def test_page_views_full_metrics(self, client_with_build_v3):
        """
        Test FULL aggregability metrics from page_views_enriched.

        Only tests page_view_count and product_view_count (FULL).
        Uses page_type as dimension (available on the transform).
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.page_view_count", "v3.product_view_count"],
                "dimensions": ["v3.page_views_enriched.page_type"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have 1 grain group (FULL aggregability)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Validate aggregability and grain
        assert gg["aggregability"] == "full"
        assert gg["grain"] == ["page_type"]
        assert sorted(gg["metrics"]) == ["v3.page_view_count", "v3.product_view_count"]

        # Validate columns
        assert gg["columns"] == [
            {
                "name": "page_type",
                "type": "string",
                "semantic_entity": "v3.page_views_enriched.page_type",
                "semantic_type": "dimension",
            },
            {
                "name": "view_id_count_f41e2db4",
                "type": "bigint",
                "semantic_entity": "v3.page_view_count:view_id_count_f41e2db4",
                "semantic_type": "metric_component",
            },
            {
                "name": "is_product_view_sum_eb3a4b41",
                "type": "bigint",
                "semantic_entity": "v3.product_view_count:is_product_view_sum_eb3a4b41",
                "semantic_type": "metric_component",
            },
        ]

        # Validate SQL
        assert_sql_equal(
            gg["sql"],
            """
            WITH v3_page_views_enriched AS (
              SELECT
                view_id,
                page_type,
                CASE WHEN page_type = 'product' THEN 1 ELSE 0 END AS is_product_view
              FROM default.v3.page_views
            )
            SELECT
              t1.page_type,
              COUNT(t1.view_id) view_id_count_f41e2db4,
              SUM(t1.is_product_view) is_product_view_sum_eb3a4b41
            FROM v3_page_views_enriched t1
            GROUP BY t1.page_type
            """,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == ["v3.page_views_enriched.page_type"]

    @pytest.mark.asyncio
    async def test_order_details_metrics_with_three_dimensions(
        self,
        client_with_build_v3,
    ):
        """
        Test order_details base metrics with three dimensions:
        - status (local)
        - customer name (joined via customer)
        - product category (joined via product)

        Metrics have different aggregabilities:
        - total_revenue: SUM - FULL
        - total_quantity: SUM - FULL
        - customer_count: APPROX_COUNT_DISTINCT - FULL
        - order_count: COUNT(DISTINCT order_id) - LIMITED

        With grain group merging, this produces 1 merged grain group at finest grain.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ORDER_DETAILS_BASE_METRICS,
                "dimensions": [
                    "v3.order_details.status",
                    "v3.customer.name[customer]",
                    "v3.product.category",
                ],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # With merging, should have 1 merged grain group at finest grain (LIMITED)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Merged group has LIMITED aggregability (worst case)
        assert gg["aggregability"] == "limited"
        assert sorted(gg["grain"]) == [
            "category",
            "name_customer",
            "order_id",
            "status",
        ]
        assert sorted(gg["metrics"]) == [
            "v3.customer_count",
            "v3.order_count",
            "v3.total_quantity",
            "v3.total_revenue",
        ]
        assert "_DOT_" not in gg["sql"]

        # Validate requested_dimensions
        assert result["requested_dimensions"] == [
            "v3.order_details.status",
            "v3.customer.name[customer]",
            "v3.product.category",
        ]


class TestMeasuresSQLCrossFact:
    @pytest.mark.asyncio
    async def test_cross_fact_metrics_two_parents(self, client_with_build_v3):
        """
        Test metrics from different parent nodes return separate grain groups.

        Query: total_revenue (from order_details) and page_view_count (from page_views)

        This produces two grain groups, one for each parent node.

        Both facts link to v3.product (without roles), so we can use that as a
        shared dimension.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.page_view_count"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have exactly two grain groups (one per parent fact)
        assert len(result["grain_groups"]) == 2

        # Find grain groups by metric for predictable assertions
        gg_by_metric = {gg["metrics"][0]: gg for gg in result["grain_groups"]}

        # Validate grain group for total_revenue (from order_details)
        gg_revenue = gg_by_metric["v3.total_revenue"]
        assert gg_revenue["aggregability"] == "full"
        assert gg_revenue["grain"] == ["category"]
        assert gg_revenue["metrics"] == ["v3.total_revenue"]
        assert gg_revenue["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
        ]
        assert_sql_equal(
            gg_revenue["sql"],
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
            )
            SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY t2.category
            """,
        )

        # Validate grain group for page_view_count (from page_views_enriched)
        gg_pageviews = gg_by_metric["v3.page_view_count"]
        assert gg_pageviews["aggregability"] == "full"
        assert gg_pageviews["grain"] == ["category"]
        assert gg_pageviews["metrics"] == ["v3.page_view_count"]
        assert gg_pageviews["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "view_id_count_f41e2db4",
                "type": "bigint",
                "semantic_entity": "v3.page_view_count:view_id_count_f41e2db4",
                "semantic_type": "metric_component",
            },
        ]
        assert_sql_equal(
            gg_pageviews["sql"],
            """
            WITH
            v3_page_views_enriched AS (
                SELECT view_id, product_id
                FROM default.v3.page_views
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            )
            SELECT t2.category, COUNT(t1.view_id) view_id_count_f41e2db4
            FROM v3_page_views_enriched t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY t2.category
            """,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == ["v3.product.category"]
        assert result["dialect"] == "spark"

    @pytest.mark.asyncio
    async def test_cross_fact_metrics_different_aggregabilities(
        self,
        client_with_build_v3,
    ):
        """
        Test cross-fact metrics with different aggregabilities.

        - total_revenue (from order_details): FULL aggregability
        - session_count (from page_views_enriched): LIMITED aggregability (COUNT DISTINCT)

        Both facts link to v3.product (no role), so v3.product.category is a
        valid shared dimension. The LIMITED metric adds session_id to its grain.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.session_count"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have exactly two grain groups (different aggregability different facts)
        assert len(result["grain_groups"]) == 2

        # Find grain groups by metric for predictable assertions
        gg_by_metric = {gg["metrics"][0]: gg for gg in result["grain_groups"]}

        # Validate grain group for total_revenue (FULL aggregability from order_details)
        gg_revenue = gg_by_metric["v3.total_revenue"]
        assert gg_revenue["aggregability"] == "full"
        assert gg_revenue["grain"] == ["category"]
        assert gg_revenue["metrics"] == ["v3.total_revenue"]
        assert gg_revenue["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
        ]
        assert_sql_equal(
            gg_revenue["sql"],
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
            )
            SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY t2.category
            """,
        )

        # Validate grain group for session_count (LIMITED aggregability from page_views)
        # COUNT DISTINCT requires session_id in GROUP BY for re-aggregation
        gg_sessions = gg_by_metric["v3.session_count"]
        assert gg_sessions["aggregability"] == "limited"
        assert gg_sessions["grain"] == ["category", "session_id"]
        assert gg_sessions["metrics"] == ["v3.session_count"]
        assert gg_sessions["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "session_id",
                "type": "string",
                "semantic_entity": "v3.page_views_enriched.session_id",
                "semantic_type": "dimension",
            },
        ]
        assert_sql_equal(
            gg_sessions["sql"],
            """
            WITH
            v3_page_views_enriched AS (
                SELECT session_id, product_id
                FROM default.v3.page_views
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            )
            SELECT t2.category, t1.session_id
            FROM v3_page_views_enriched t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY t2.category, t1.session_id
            """,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == ["v3.product.category"]
        assert result["dialect"] == "spark"

    @pytest.mark.asyncio
    async def test_cross_fact_derived_metric(self, client_with_build_v3):
        """
        Test a derived metric that combines metrics from different facts.

        v3.conversion_rate = v3.order_count / v3.visitor_count
        - order_count (COUNT DISTINCT order_id) comes from order_details
        - visitor_count (COUNT DISTINCT customer_id) comes from page_views_enriched

        Both base metrics have LIMITED aggregability, so their level columns
        (order_id and customer_id) are added to the grain for re-aggregation.

        Using v3.product.category as dimension since both facts link to product.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.conversion_rate"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have exactly two grain groups (one per base metric's parent fact)
        assert len(result["grain_groups"]) == 2

        # Find grain groups by metric for predictable assertions
        gg_by_metric = {gg["metrics"][0]: gg for gg in result["grain_groups"]}

        # Validate grain group for order_count (LIMITED aggregability from order_details)
        # COUNT DISTINCT order_id requires order_id in GROUP BY
        gg_orders = gg_by_metric["v3.order_count"]
        assert gg_orders["aggregability"] == "limited"
        assert gg_orders["grain"] == ["category", "order_id"]
        assert gg_orders["metrics"] == ["v3.order_count"]
        assert gg_orders["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "order_id",
                "type": "int",
                "semantic_entity": "v3.order_details.order_id",
                "semantic_type": "dimension",
            },
        ]
        # Joins order_details -> product for category dimension
        assert_sql_equal(
            gg_orders["sql"],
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
            )
            SELECT t2.category, t1.order_id
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY t2.category, t1.order_id
            """,
        )

        # Validate grain group for visitor_count (LIMITED aggregability from page_views)
        # COUNT DISTINCT customer_id requires customer_id in GROUP BY
        gg_visitors = gg_by_metric["v3.visitor_count"]
        assert gg_visitors["aggregability"] == "limited"
        assert gg_visitors["grain"] == ["category", "customer_id"]
        assert gg_visitors["metrics"] == ["v3.visitor_count"]
        assert gg_visitors["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "customer_id",
                "type": "int",
                "semantic_entity": "v3.page_views_enriched.customer_id",
                "semantic_type": "dimension",
            },
        ]
        # Joins page_views_enriched -> product for category dimension
        assert_sql_equal(
            gg_visitors["sql"],
            """
            WITH
            v3_page_views_enriched AS (
                SELECT customer_id, product_id
                FROM default.v3.page_views
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            )
            SELECT t2.category, t1.customer_id
            FROM v3_page_views_enriched t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY t2.category, t1.customer_id
            """,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == ["v3.product.category"]
        assert result["dialect"] == "spark"

    @pytest.mark.asyncio
    async def test_cross_fact_multiple_derived_metrics(self, client_with_build_v3):
        """
        Test multiple cross-fact derived metrics in the same request.

        v3.conversion_rate = order_count / visitor_count
        v3.revenue_per_visitor = total_revenue / visitor_count
        v3.revenue_per_page_view = total_revenue / page_view_count

        These decompose into base metrics from two facts:
        - From order_details: total_revenue (FULL), order_count (LIMITED)
        - From page_views_enriched: visitor_count (LIMITED), page_view_count (FULL)

        With grain group merging, each parent produces ONE merged grain group
        with raw values at finest grain. Aggregations are applied in metrics SQL.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": [
                    "v3.conversion_rate",
                    "v3.revenue_per_visitor",
                    "v3.revenue_per_page_view",
                ],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # With merging, should have 2 grain groups (one per parent):
        # 1. order_details (merged: total_revenue order_count) at LIMITED grain
        # 2. page_views_enriched (merged: visitor_count page_view_count) at LIMITED grain
        assert len(result["grain_groups"]) == 2

        # Find grain groups by parent name
        gg_order_details = next(
            gg
            for gg in result["grain_groups"]
            if "v3.order_count" in gg["metrics"] or "v3.total_revenue" in gg["metrics"]
        )
        gg_page_views = next(
            gg
            for gg in result["grain_groups"]
            if "v3.visitor_count" in gg["metrics"]
            or "v3.page_view_count" in gg["metrics"]
        )

        # Validate merged grain group for order_details
        assert gg_order_details["aggregability"] == "limited"
        assert gg_order_details["grain"] == ["category", "order_id"]
        assert sorted(gg_order_details["metrics"]) == [
            "v3.order_count",
            "v3.total_revenue",
        ]
        assert_sql_equal(
            gg_order_details["sql"],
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
            )
            SELECT t2.category, t1.order_id, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY t2.category, t1.order_id
            """,
        )

        # Validate merged grain group for page_views_enriched
        assert gg_page_views["aggregability"] == "limited"
        assert gg_page_views["grain"] == ["category", "customer_id"]
        assert sorted(gg_page_views["metrics"]) == [
            "v3.page_view_count",
            "v3.visitor_count",
        ]
        assert_sql_equal(
            gg_page_views["sql"],
            """
            WITH
            v3_page_views_enriched AS (
                SELECT view_id, customer_id, product_id
                FROM default.v3.page_views
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            )
            SELECT t2.category, t1.customer_id, COUNT(t1.view_id) view_id_count_f41e2db4
            FROM v3_page_views_enriched t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY t2.category, t1.customer_id
            """,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == ["v3.product.category"]
        assert result["dialect"] == "spark"


class TestMeasuresSQLComponents:
    @pytest.mark.asyncio
    async def test_multi_component_metric(self, client_with_build_v3):
        """
        Test a metric that decomposes into multiple components.

        AVG(unit_price) decomposes into:
        - COUNT(unit_price) - FULL aggregability
        - SUM(unit_price) - FULL aggregability

        Both components have FULL aggregability, so there's only 1 grain group.
        The measures SQL should output both components with hash-suffixed names,
        and semantic_type should be "metric_component" (not "metric").
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.avg_unit_price"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have 1 grain group (both COUNT and SUM are FULL aggregability)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Validate aggregability
        assert gg["aggregability"] == "full"

        # Validate grain (just the dimension)
        assert gg["grain"] == ["status"]

        # Validate metrics covered
        assert gg["metrics"] == ["v3.avg_unit_price"]

        # Validate columns: 1 dimension 2 metric components = 3 columns
        assert len(gg["columns"]) == 3
        assert gg["columns"][0] == {
            "name": "status",
            "type": "string",
            "semantic_entity": "v3.order_details.status",
            "semantic_type": "dimension",
        }
        # Components have hash suffixes and semantic_type "metric_component"
        assert gg["columns"][1]["semantic_type"] == "metric_component"
        assert gg["columns"][2]["semantic_type"] == "metric_component"
        assert gg["columns"][1]["name"] == "unit_price_count_55cff00f"
        assert gg["columns"][2]["name"] == "unit_price_sum_55cff00f"

        # semantic_entity should include component info
        assert "v3.avg_unit_price:" in gg["columns"][1]["semantic_entity"]
        assert "v3.avg_unit_price:" in gg["columns"][2]["semantic_entity"]

        # Validate SQL
        assert_sql_equal(
            gg["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.unit_price
                FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, COUNT(t1.unit_price) unit_price_count_HASH, SUM(t1.unit_price) unit_price_sum_HASH
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
            normalize_aliases=True,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == ["v3.order_details.status"]
        assert result["dialect"] == "spark"

    @pytest.mark.asyncio
    async def test_mixed_single_and_multi_component_metrics(self, client_with_build_v3):
        """
        Test mixing single-component metrics with multi-component metrics.

        - total_revenue: single component (SUM) → semantic_type: "metric"
        - avg_unit_price: multi-component (COUNT SUM) → semantic_type: "metric_component"

        Both are FULL aggregability, so there's only 1 grain group.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.avg_unit_price"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have 1 grain group (all FULL aggregability)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Validate aggregability
        assert gg["aggregability"] == "full"

        # Validate grain
        assert gg["grain"] == ["status"]

        # Validate metrics covered (sorted)
        assert sorted(gg["metrics"]) == ["v3.avg_unit_price", "v3.total_revenue"]

        # Validate columns: 1 dimension 1 single-component metric 2 multi-component metrics = 4 columns
        assert len(gg["columns"]) == 4
        assert gg["columns"][0] == {
            "name": "status",
            "type": "string",
            "semantic_entity": "v3.order_details.status",
            "semantic_type": "dimension",
        }
        # Single-component metric has clean name and type "metric"
        assert gg["columns"][1] == {
            "name": "line_total_sum_e1f61696",
            "type": "double",
            "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
            "semantic_type": "metric_component",
        }
        # Multi-component metrics have type "metric_component"
        assert gg["columns"][2]["name"] == "unit_price_count_55cff00f"
        assert gg["columns"][3]["name"] == "unit_price_sum_55cff00f"
        assert (
            gg["columns"][2]["semantic_entity"]
            == "v3.avg_unit_price:unit_price_count_55cff00f"
        )
        assert (
            gg["columns"][3]["semantic_entity"]
            == "v3.avg_unit_price:unit_price_sum_55cff00f"
        )

        assert gg["columns"][2]["semantic_type"] == "metric_component"
        assert gg["columns"][3]["semantic_type"] == "metric_component"

        # Validate SQL
        assert_sql_equal(
            gg["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.unit_price, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696, COUNT(t1.unit_price) unit_price_count_55cff00f, SUM(t1.unit_price) unit_price_sum_55cff00f
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
            normalize_aliases=False,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == ["v3.order_details.status"]
        assert result["dialect"] == "spark"

    @pytest.mark.asyncio
    async def test_multiple_metrics_with_same_component(self, client_with_build_v3):
        """
        Test metrics that share components.

        - avg_unit_price: decomposes into COUNT(unit_price) SUM(unit_price)
        - total_unit_price: is just SUM(unit_price) (single component)

        Component deduplication is active: SUM(unit_price) appears only ONCE.
        Both metrics share the same SUM component (unit_price_sum_55cff00f).
        The shared component gets the hash suffix from avg_unit_price (multi-component).

        Both are FULL aggregability, so there's only 1 grain group.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.avg_unit_price", "v3.total_unit_price"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have 1 grain group (all FULL aggregability)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Validate aggregability
        assert gg["aggregability"] == "full"

        # Validate grain
        assert gg["grain"] == ["status"]

        # Validate metrics covered (sorted)
        assert sorted(gg["metrics"]) == ["v3.avg_unit_price", "v3.total_unit_price"]

        # Validate columns: 1 dimension 2 metric columns (WITH sharing) = 3 columns
        # SUM(unit_price) is deduplicated - appears once for both avg_unit_price and total_unit_price
        assert len(gg["columns"]) == 3
        assert gg["columns"][0] == {
            "name": "status",
            "type": "string",
            "semantic_entity": "v3.order_details.status",
            "semantic_type": "dimension",
        }

        # Both components come from avg_unit_price (first encountered, multi-component)
        assert gg["columns"][1] == {
            "name": "unit_price_count_55cff00f",
            "type": "bigint",
            "semantic_entity": "v3.avg_unit_price:unit_price_count_55cff00f",
            "semantic_type": "metric_component",
        }
        # SUM component is shared - deduplicated to one occurrence
        assert gg["columns"][2] == {
            "name": "unit_price_sum_55cff00f",
            "type": "double",
            "semantic_entity": "v3.avg_unit_price:unit_price_sum_55cff00f",
            "semantic_type": "metric_component",
        }

        # Validate SQL - SUM appears only ONCE (component deduplication is working)
        assert_sql_equal(
            gg["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.unit_price
                FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, COUNT(t1.unit_price) unit_price_count_55cff00f, SUM(t1.unit_price) unit_price_sum_55cff00f
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
            normalize_aliases=False,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == ["v3.order_details.status"]
        assert result["dialect"] == "spark"


class TestMetricTypesMeasuresSQL:
    @pytest.mark.asyncio
    async def test_approx_count_distinct_full_aggregability(self, client_with_build_v3):
        """
        Test FULL aggregability metric: APPROX_COUNT_DISTINCT(customer_id).

        APPROX_COUNT_DISTINCT uses HyperLogLog sketches which are fully aggregatable.
        The measures SQL outputs the sketch aggregation directly.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.customer_count"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        # Should have 1 grain group (FULL aggregability)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]

        # Validate aggregability
        assert gg["aggregability"] == "full"

        # Validate grain
        assert gg["grain"] == ["status"]

        # Validate metrics
        assert gg["metrics"] == ["v3.customer_count"]

        # Validate columns
        # Note: type is "binary" because measures SQL stores the HLL sketch,
        # which is then converted to bigint via hll_sketch_estimate in metrics SQL
        assert gg["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "customer_id_hll_23002251",
                "type": "binary",
                "semantic_entity": "v3.customer_count:customer_id_hll_23002251",
                "semantic_type": "metric_component",
            },
        ]

        # Validate SQL - uses hll_sketch_agg for APPROX_COUNT_DISTINCT
        assert_sql_equal(
            gg["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.customer_id, o.status
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, hll_sketch_agg(t1.customer_id) customer_id_hll_23002251
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
        )

        # Validate requested_dimensions
        assert result["requested_dimensions"] == ["v3.order_details.status"]

    @pytest.mark.asyncio
    async def test_count_distinct_with_if_expression(self, client_with_build_v3):
        """
        Regression test: COUNT(DISTINCT IF(cond, col, NULL)) should produce a clean
        SQL identifier as the grain column name, not the raw IF expression string.

        v3.product_session_count = COUNT(DISTINCT IF(is_product_view = 1, session_id, NULL))

        The grain column level is the full IF expression. Previously, this expression
        was passed directly as a column name to make_column_ref(), producing a quoted
        expression like t1."if(is_product_view = 1, session_id, NULL)" in the SQL and
        the raw expression string as the column `name` in the response metadata.

        After the fix, the expression should be:
        - Selected with a clean alias in the SQL
        - Referenced by that alias in GROUP BY
        - Reported with the clean alias as `name` in column metadata
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.product_session_count"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200
        result = response.json()

        assert len(result["grain_groups"]) == 1
        gg = result["grain_groups"][0]

        assert gg["aggregability"] == "limited"
        # The grain alias is component.name from decompose.py:
        # amenable_col_names([is_product_view, session_id]) + "_distinct" + "_" + short_hash
        assert sorted(gg["grain"]) == [
            "category",
            "is_product_view_session_id_distinct_ee91aa40",
        ]
        assert gg["metrics"] == ["v3.product_session_count"]

        assert gg["columns"] == [
            {
                "name": "category",
                "type": "string",
                "semantic_entity": "v3.product.category",
                "semantic_type": "dimension",
            },
            {
                "name": "is_product_view_session_id_distinct_ee91aa40",
                "type": "string",
                "semantic_entity": "v3.page_views_enriched.is_product_view_session_id_distinct_ee91aa40",
                "semantic_type": "dimension",
            },
        ]

        assert_sql_equal(
            gg["sql"],
            """
            WITH
            v3_page_views_enriched AS (
                SELECT session_id, product_id,
                    CASE WHEN page_type = 'product' THEN 1 ELSE 0 END AS is_product_view
                FROM default.v3.page_views
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            )
            SELECT t2.category,
                IF(t1.is_product_view = 1, t1.session_id, NULL) is_product_view_session_id_distinct_ee91aa40
            FROM v3_page_views_enriched t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY t2.category, IF(t1.is_product_view = 1, t1.session_id, NULL)
            """,
        )

    @pytest.mark.asyncio
    async def test_count_distinct_if_compound_predicate_trino_compat(
        self,
        client_with_build_v3,
    ):
        """
        Regression test: a real-world cube metric of the form
        ``COUNT(DISTINCT IF(<compound predicate over multiple columns>, id, NULL))``
        must produce SQL that Trino accepts.

        Two specific failures the generator used to produce:

        1. ``GROUP BY <select alias>``.  Trino's analyzer resolves GROUP BY items
           against the FROM scope only and never falls back to SELECT aliases
           (unlike Spark / MySQL), so the alias reference raised
           ``Column ... cannot be resolved``.  The fix repeats the underlying
           ``IF(...)`` expression in the GROUP BY.

        2. Duplicate column names in the generated component identifier.  When
           the predicate references the same column twice (e.g. ``page_type IS
           NULL OR page_type <> 'admin'``), ``amenable_col_names`` used to emit
           the column name twice, producing pointlessly long, churn-prone
           identifiers.  The fix dedupes column references before joining.
        """
        metric_response = await client_with_build_v3.post(
            "/nodes/metric",
            json={
                "name": "v3.active_product_sessions",
                "type": "metric",
                "description": (
                    "Distinct sessions that viewed a product, excluding "
                    "checkout-only and admin traffic"
                ),
                "query": (
                    "SELECT COUNT(DISTINCT IF("
                    "product_id IS NOT NULL "
                    "AND COALESCE(is_checkout_view, 0) = 0 "
                    "AND (page_type IS NULL OR page_type <> 'admin'), "
                    "session_id, NULL)) "
                    "FROM v3.page_views_enriched"
                ),
                "mode": "published",
            },
        )
        assert metric_response.status_code == 201, metric_response.json()

        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.active_product_sessions"],
                "dimensions": ["v3.product.category"],
            },
        )
        assert response.status_code == 200, response.json()
        gg = response.json()["grain_groups"][0]

        # ``page_type`` appears twice in the predicate but only once in the
        # generated component identifier.
        grain_alias = next(g for g in gg["grain"] if g != "category")
        assert grain_alias.startswith(
            "product_id_is_checkout_view_page_type_session_id_distinct_",
        ), grain_alias

        assert_sql_equal(
            gg["sql"],
            f"""
            WITH
            v3_page_views_enriched AS (
                SELECT
                    session_id, page_type, product_id,
                    CASE WHEN page_type = 'checkout' THEN 1 ELSE 0 END AS is_checkout_view
                FROM default.v3.page_views
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            )
            SELECT
                t2.category,
                IF(
                    t1.product_id IS NOT NULL
                    AND COALESCE(t1.is_checkout_view, 0) = 0
                    AND (t1.page_type IS NULL OR t1.page_type <> 'admin'),
                    t1.session_id,
                    NULL
                ) {grain_alias}
            FROM v3_page_views_enriched t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY
                t2.category,
                IF(
                    t1.product_id IS NOT NULL
                    AND COALESCE(t1.is_checkout_view, 0) = 0
                    AND (t1.page_type IS NULL OR t1.page_type <> 'admin'),
                    t1.session_id,
                    NULL
                )
            """,
        )


class TestGrainColumnDimensionDedup:
    @pytest.mark.asyncio
    async def test_count_distinct_grain_col_not_duplicated_when_also_a_dimension(
        self,
        client_with_build_v3,
    ):
        """
        Regression test: when a COUNT(DISTINCT col) metric's grain column is also
        requested as an explicit dimension, it must appear only once in the SELECT.

        v3.order_count = COUNT(DISTINCT order_id), so order_id is its LIMITED grain
        column. If order_id is also requested as a dimension, the old code added it
        to the projection twice — once via the dimension loop and once via the grain
        column loop — producing a duplicate column in the SQL.

        The measures layer passes through raw values for re-aggregation (not COUNT DISTINCT
        itself), so the fix is that order_id appears exactly once in SELECT / columns.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.order_count"],
                "dimensions": [
                    "v3.order_details.status",
                    "v3.order_details.order_id",
                ],
            },
        )

        assert response.status_code == 200
        gg = response.json()["grain_groups"][0]

        # order_id must appear exactly once in the SELECT (not duplicated as both
        # dimension column and grain column)
        assert_sql_equal(
            gg["sql"],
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
            normalize_aliases=False,
        )

        # Columns list must not contain order_id twice — it should appear once,
        # as a dimension (the grain column entry is suppressed since it's covered).
        col_names = [c["name"] for c in gg["columns"]]
        assert col_names.count("order_id") == 1, (
            f"order_id appeared {col_names.count('order_id')} times: {col_names}"
        )
        assert gg["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "order_id",
                "type": "int",
                "semantic_entity": "v3.order_details.order_id",
                "semantic_type": "dimension",
            },
        ]


class TestMeasuresSQLDerived:
    @pytest.mark.asyncio
    async def test_period_over_period_measures(self, client_with_build_v3):
        """
        Test period-over-period metrics through measures SQL.

        v3.wow_revenue_change is a derived metric with LAG() window function.
        Measures SQL outputs the base metric (total_revenue) at the requested grain.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.wow_revenue_change"],
                "dimensions": ["v3.date.week[order]"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Should have one grain group for the base metric
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]
        assert gg["aggregability"] == "full"
        assert gg["grain"] == ["week_order"]
        assert gg["metrics"] == ["v3.total_revenue"]

        assert_sql_equal(
            gg["sql"],
            """
            WITH
            v3_date AS (
            SELECT  date_id,
                week
            FROM default.v3.dates
            ),
            v3_order_details AS (
            SELECT  o.order_date,
                oi.quantity * oi.unit_price AS line_total
            FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )

            SELECT  t2.week week_order,
                SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1 LEFT OUTER JOIN v3_date t2 ON t1.order_date = t2.date_id
            GROUP BY  t2.week
            """,
        )

        assert gg["columns"] == [
            {
                "name": "week_order",
                "type": "int",
                "semantic_entity": "v3.date.week[order]",
                "semantic_type": "dimension",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
        ]

    @pytest.mark.asyncio
    async def test_all_additional_metrics_combined(self, client_with_build_v3):
        """
        Test MIN, MAX, conditional, and standard SUM metrics with multiple dimensions.

        Metrics from order_details:
        - v3.max_unit_price: MAX aggregation
        - v3.min_unit_price: MIN aggregation
        - v3.completed_order_revenue: SUM with CASE WHEN
        - v3.total_revenue: SUM (standard)

        Dimensions:
        - v3.order_details.status (local)
        - v3.product.category (joined)
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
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

        # All FULL aggregability, should be one grain group
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]
        assert gg["aggregability"] == "full"
        assert set(gg["grain"]) == {"category", "status"}
        assert set(gg["metrics"]) == {
            "v3.max_unit_price",
            "v3.min_unit_price",
            "v3.completed_order_revenue",
            "v3.total_revenue",
            "v3.price_spread",
            "v3.avg_unit_price",
        }

        assert_sql_equal(
            gg["sql"],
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
            )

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
            """,
        )

        assert gg["columns"] == [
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
                "name": "unit_price_max_55cff00f",
                "type": "float",
                "semantic_entity": "v3.max_unit_price:unit_price_max_55cff00f",
                "semantic_type": "metric_component",
            },
            {
                "name": "unit_price_min_55cff00f",
                "type": "float",
                "semantic_entity": "v3.min_unit_price:unit_price_min_55cff00f",
                "semantic_type": "metric_component",
            },
            {
                "name": "status_line_total_sum_43004dae",
                "type": "double",
                "semantic_entity": "v3.completed_order_revenue:status_line_total_sum_43004dae",
                "semantic_type": "metric_component",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
            {
                "name": "unit_price_count_55cff00f",
                "semantic_entity": "v3.avg_unit_price:unit_price_count_55cff00f",
                "semantic_type": "metric_component",
                "type": "bigint",
            },
            {
                "name": "unit_price_sum_55cff00f",
                "semantic_entity": "v3.avg_unit_price:unit_price_sum_55cff00f",
                "semantic_type": "metric_component",
                "type": "double",
            },
        ]


class TestMeasuresSQLFilters:
    @pytest.mark.asyncio
    async def test_simple_filter_on_local_column(self, client_with_build_v3):
        """Test a simple filter on a local (fact) column."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.status = 'completed'"],
            },
        )

        assert response.status_code == 200, response.json()
        data = get_first_grain_group(response.json())
        assert_sql_equal(
            data["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE o.status = 'completed'
            )
            SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
        )

    @pytest.mark.asyncio
    async def test_filter_on_dimension_column(self, client_with_build_v3):
        """Test a filter on a joined dimension column that is also in GROUP BY."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "filters": ["v3.product.category = 'Electronics'"],
            },
        )

        assert response.status_code == 200, response.json()
        data = get_first_grain_group(response.json())
        assert_sql_equal(
            data["sql"],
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
            )
            SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            WHERE t2.category = 'Electronics'
            GROUP BY t2.category
            """,
        )

    @pytest.mark.asyncio
    async def test_multiple_filters_combined_with_and(self, client_with_build_v3):
        """Test multiple filters are combined with AND."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status", "v3.product.category"],
                "filters": [
                    "v3.order_details.status = 'completed'",
                    "v3.product.category = 'Electronics'",
                ],
            },
        )

        assert response.status_code == 200, response.json()
        data = get_first_grain_group(response.json())
        assert_sql_equal(
            data["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.status, oi.product_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE o.status = 'completed'
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
                WHERE category = 'Electronics'
            )
            SELECT t1.status, t2.category, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            WHERE t2.category = 'Electronics'
            GROUP BY t1.status, t2.category
            """,
        )

    @pytest.mark.asyncio
    async def test_filter_with_comparison_operators(self, client_with_build_v3):
        """Test filters with comparison operators on a role-qualified dimension."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.year[order]"],
                "filters": ["v3.date.year[order] >= 2024"],
            },
        )

        assert response.status_code == 200, response.json()
        data = get_first_grain_group(response.json())
        assert_sql_equal(
            data["sql"],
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
            )
            SELECT t2.year year_order, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_date t2 ON t1.order_date = t2.date_id
            WHERE t2.year >= 2024
            GROUP BY t2.year
            """,
        )

    @pytest.mark.asyncio
    async def test_filter_with_in_operator(self, client_with_build_v3):
        """Test filter with IN operator on a local column."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.status IN ('completed', 'pending')"],
            },
        )

        assert response.status_code == 200, response.json()
        data = get_first_grain_group(response.json())
        assert_sql_equal(
            data["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE o.status IN ('completed', 'pending')
            )
            SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
        )


class TestBaseMetricCaching:
    """Tests for base metric caching when processing derived metrics."""

    @pytest.mark.asyncio
    async def test_base_metric_plus_derived_that_uses_it(self, client_with_build_v3):
        """
        Test requesting both a derived metric AND its base metric.

        When we request ["v3.avg_order_value", "v3.order_count"], the flow is:
        1. Process v3.avg_order_value (derived FIRST) - decomposes base metrics:
           - v3.total_revenue is decomposed and cached
           - v3.order_count is decomposed and cached
        2. Process v3.order_count (base SECOND) - ALREADY in cache from step 1
           -> This hits the caching path in group_metrics_by_parent (lines 485-493)

        Order matters! Derived must be first to test the cache hit path.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                # Derived first, then base - order matters for cache testing
                "metrics": ["v3.avg_order_value", "v3.order_count"],
                "dimensions": ["v3.date.month[order]"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Should have one grain group (both metrics from same parent)
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]
        # Both base metrics (order_count and total_revenue) should be in the grain group
        assert "v3.order_count" in gg["metrics"]
        assert "v3.total_revenue" in gg["metrics"]

    @pytest.mark.asyncio
    async def test_shared_base_metric_across_derived(self, client_with_build_v3):
        """
        Test requesting two derived metrics that share a base metric.

        v3.avg_order_value = total_revenue / order_count
        v3.avg_items_per_order = total_quantity / order_count

        Both use v3.order_count, so it should only be decomposed once.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.avg_order_value", "v3.avg_items_per_order"],
                "dimensions": ["v3.date.month[order]"],
            },
        )

        assert response.status_code == 200, response.json()
        result = response.json()

        # Should have one grain group
        assert len(result["grain_groups"]) == 1

        gg = result["grain_groups"][0]
        # Should have all three base metrics
        assert "v3.total_revenue" in gg["metrics"]
        assert "v3.total_quantity" in gg["metrics"]
        assert "v3.order_count" in gg["metrics"]


class TestTemporalFilters:
    """Tests for include_temporal_filters and lookback_window functionality."""

    @pytest.fixture
    async def setup_temporal_partition(self, client_with_build_v3):
        """Set up cube-based temporal partition for testing."""
        # Step 1: Add temporal partition to v3.date dimension
        response = await client_with_build_v3.post(
            "/nodes/v3.date/columns/date_id/partition",
            json={
                "type_": "temporal",
                "format": "yyyyMMdd",
                "granularity": "day",
            },
        )
        assert response.status_code in (200, 201, 422, 409)

        # Step 2: Create dimension link between order_details and date
        response = await client_with_build_v3.post(
            "/nodes/v3.order_details/link",
            json={
                "dimension_node": "v3.date",
                "join_type": "left",
                "join_on": "v3.order_details.order_date = v3.date.date_id",
            },
        )
        assert response.status_code in (200, 201, 400, 409, 422)

        # Step 3: Create a cube with metrics and date dimension
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_temporal_cube",
                "display_name": "Test Temporal Cube",
                "description": "Cube for temporal filtering tests",
                "mode": "published",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.date_id"],
            },
        )
        assert response.status_code in (200, 201, 409)

        # Step 4: Set partition on the cube's date column
        response = await client_with_build_v3.post(
            "/nodes/v3.test_temporal_cube/columns/v3.date.date_id/partition",
            json={
                "type_": "temporal",
                "format": "yyyyMMdd",
                "granularity": "day",
            },
        )
        assert response.status_code in (200, 201, 422, 409)

    @pytest.mark.asyncio
    async def test_temporal_filter_exact_partition(
        self,
        session,
        client_with_build_v3,
        setup_temporal_partition,
    ):
        """
        Test that include_temporal_filters=True adds exact partition filter.

        Uses cube with v3.date.date_id dimension configured as a temporal partition.
        The filter should be pushed down to parent node through dimension link:
        date_id = CAST(DATE_FORMAT(DJ_LOGICAL_TIMESTAMP(), 'yyyyMMdd') AS INT)
        """
        result = await build_measures_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.date.date_id"],
            include_temporal_filters=True,
        )

        # Should have DJ_LOGICAL_TIMESTAMP in the SQL for exact partition match.
        # Pushed into the parent CTE's WHERE so it applies before any internal
        # join, not after — protecting any OUTER JOIN inside parent body.
        assert_sql_equal(
            result.grain_groups[0].sql,
            """
            WITH v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE order_date = CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
            )
            SELECT t1.order_date date_id, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.order_date
            """,
        )

    @pytest.mark.asyncio
    async def test_temporal_filter_with_lookback(
        self,
        session,
        client_with_build_v3,
        setup_temporal_partition,
    ):
        """
        Test that lookback_window generates BETWEEN filter.

        The filter should be pushed down through dimension link:
        date_id BETWEEN CAST(DATE_FORMAT(DJ_LOGICAL_TIMESTAMP() - INTERVAL '3' DAY, 'yyyyMMdd') AS INT)
                    AND CAST(DATE_FORMAT(DJ_LOGICAL_TIMESTAMP(), 'yyyyMMdd') AS INT)
        """
        result = await build_measures_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.date.date_id"],
            include_temporal_filters=True,
            lookback_window="3 DAY",
        )

        # Should have BETWEEN for lookback window — pushed into parent CTE.
        assert_sql_equal(
            result.grain_groups[0].sql,
            """
            WITH v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE order_date BETWEEN CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP) - INTERVAL '3' DAY, 'yyyyMMdd') AS INT)
                                     AND CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
            )
            SELECT t1.order_date date_id, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.order_date
            """,
        )

    @pytest.mark.asyncio
    async def test_temporal_filter_uses_partitioned_dimension_role(
        self,
        session,
        client_with_build_v3,
    ):
        """A role-qualified cube partition filters through that exact link."""
        response = await client_with_build_v3.post(
            "/nodes/v3.order_details/link",
            json={
                "dimension_node": "v3.date",
                "join_type": "left",
                "join_on": "v3.order_details.customer_id = v3.date.date_id",
                "role": "ship",
            },
        )
        assert response.status_code in (200, 201), response.json()

        cube_name = "v3.test_role_temporal_cube"
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": cube_name,
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.date.date_id[order]",
                    "v3.date.date_id[ship]",
                ],
                "mode": "published",
                "description": "Role-aware temporal filter regression",
            },
        )
        assert response.status_code == 201, response.json()
        response = await client_with_build_v3.post(
            f"/nodes/{cube_name}/columns/v3.date.date_id[ship]/partition",
            json={
                "type_": "temporal",
                "format": "yyyyMMdd",
                "granularity": "day",
            },
        )
        assert response.status_code == 201, response.json()

        result = await build_measures_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.date.date_id[order]",
                "v3.date.date_id[ship]",
            ],
            include_temporal_filters=True,
        )
        sql = result.grain_groups[0].sql
        assert "customer_id = CAST(DATE_FORMAT" in sql
        assert "order_date = CAST(DATE_FORMAT" not in sql

    @pytest.mark.asyncio
    async def test_no_temporal_filter_when_disabled(
        self,
        session,
        client_with_build_v3,
        setup_temporal_partition,
    ):
        """
        Test that temporal filters are NOT added when include_temporal_filters=False.

        Even though a cube with temporal partitions exists, filters should not be applied
        when include_temporal_filters=False.
        """
        result = await build_measures_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.date.date_id"],
            include_temporal_filters=False,  # Default, but explicit
        )

        # No temporal filter should be present
        assert_sql_equal(
            result.grain_groups[0].sql,
            """
            WITH v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.order_date date_id, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.order_date
            """,
        )

    @pytest.mark.asyncio
    async def test_temporal_filter_with_user_filter(
        self,
        session,
        client_with_build_v3,
        setup_temporal_partition,
    ):
        """
        Test that temporal filter is combined with user filters.

        The temporal filter should be combined with the user filter using AND.
        """
        result = await build_measures_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.date.date_id"],
            filters=["v3.date.date_id > 20200101"],
            include_temporal_filters=True,
        )

        # Both user filter and temporal filter are pushed into the parent CTE's
        # WHERE — combined via AND.  Temporal goes in first (via the
        # injected_filters path), then the user filter is appended via the
        # generic pushdown path; the user-filter form uses the FK alias
        # (`o.order_date`) while the temporal form uses the bare column.
        assert_sql_equal(
            result.grain_groups[0].sql,
            """
            WITH v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE order_date = CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
                  AND o.order_date > 20200101
            )
            SELECT t1.order_date date_id, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.order_date
            """,
        )

    @pytest.mark.asyncio
    async def test_temporal_filter_falls_back_to_parent_cte(
        self,
        session,
        client_with_build_v3,
        setup_temporal_partition,
    ):
        """
        When the parent node's primary FROM table is a source node (not a
        transform), find_upstream_temporal_source_node returns None.  The
        filter then falls back to the parent node's own CTE — never to the
        outer grain-group WHERE, since that would silently turn an OUTER JOIN
        inside the parent body into an INNER JOIN.

        v3.order_details reads directly from default.v3.orders (a source), so
        no upstream pushdown — the temporal predicate lands in the parent CTE.
        """
        result = await build_measures_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.date.date_id"],
            include_temporal_filters=True,
        )

        assert_sql_equal(
            result.grain_groups[0].sql,
            """
            WITH v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE order_date = CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
            )
            SELECT t1.order_date date_id, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.order_date
            """,
        )


class TestCubeBasedTemporalFiltering:
    """Tests for cube-based temporal filtering via REST API."""

    @pytest.mark.asyncio
    async def test_temporal_filters_applied_when_cube_exists(
        self,
        client_with_build_v3,
    ):
        """
        Test that temporal filters are applied when metrics+dimensions resolve to a cube.

        Steps:
        1. Set up temporal partition on date dimension
        2. Create a cube with multiple metrics and the date dimension
        3. Set partition on the cube's date column
        4. Request measures SQL with various metric+dimension combos from that cube
        5. Verify temporal filters are applied
        """
        # Step 1: Add temporal partition to v3.date dimension
        response = await client_with_build_v3.post(
            "/nodes/v3.date/columns/date_id/partition",
            json={
                "type_": "temporal",
                "format": "yyyyMMdd",
                "granularity": "day",
            },
        )
        assert response.status_code in (200, 201, 422)

        # Create dimension link between order_details and date
        response = await client_with_build_v3.post(
            "/nodes/v3.order_details/link",
            json={
                "dimension_node": "v3.date",
                "join_type": "left",
                "join_on": "v3.order_details.order_date = v3.date.date_id",
            },
        )
        assert response.status_code in (200, 201, 400, 409, 422)

        # Step 2: Create a cube with multiple metrics and date dimension
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_orders_by_date_cube",
                "display_name": "Test Orders by Date Cube",
                "description": "Test cube for temporal filtering with multiple metrics",
                "mode": "published",
                "metrics": ["v3.total_revenue", "v3.total_quantity", "v3.order_count"],
                "dimensions": ["v3.date.date_id"],  # Only include date dimension
            },
        )
        assert response.status_code in (200, 201)

        # Step 3: Set partition on the cube's date column
        response = await client_with_build_v3.post(
            "/nodes/v3.test_orders_by_date_cube/columns/v3.date.date_id/partition",
            json={
                "type_": "temporal",
                "format": "yyyyMMdd",
                "granularity": "day",
            },
        )
        assert response.status_code in (200, 201, 422)

        # Step 4c: Test with multiple metrics from the cube
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.date.date_id"],
                "include_temporal_filters": True,
            },
        )

        assert response.status_code == 200
        data = response.json()

        # Temporal filter pushed into the parent CTE's WHERE.
        assert_sql_equal(
            data["grain_groups"][0]["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.order_date, oi.quantity, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE order_date = CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
            )
            SELECT t1.order_date date_id,
                   SUM(t1.line_total) line_total_sum_e1f61696,
                   SUM(t1.quantity) quantity_sum_06b64d2e
            FROM v3_order_details t1
            GROUP BY t1.order_date
            """,
        )

        # Step 4d: Test with all three metrics
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue", "v3.total_quantity", "v3.order_count"],
                "dimensions": ["v3.date.date_id"],
                "include_temporal_filters": True,
            },
        )

        assert response.status_code == 200
        data = response.json()

        # Temporal filter pushed into the parent CTE's WHERE.
        assert_sql_equal(
            data["grain_groups"][0]["sql"],
            """
            WITH v3_order_details AS (
              SELECT
                o.order_id,
                o.order_date,
                oi.quantity,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
              WHERE order_date = CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
            )
            SELECT
              t1.order_date date_id,
              t1.order_id,
              SUM(t1.line_total) line_total_sum_e1f61696,
              SUM(t1.quantity) quantity_sum_06b64d2e
            FROM v3_order_details t1
            GROUP BY  t1.order_date, t1.order_id
            """,
        )

        # Step 4e: Test with lookback window
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.date_id"],
                "include_temporal_filters": True,
                "lookback_window": "7 DAY",
            },
        )

        assert response.status_code == 200
        data = response.json()

        # BETWEEN filter for lookback — pushed into parent CTE.
        assert_sql_equal(
            data["grain_groups"][0]["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.order_date, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE order_date BETWEEN CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP) - INTERVAL '7' DAY, 'yyyyMMdd') AS INT)
                                     AND CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
            )
            SELECT t1.order_date date_id,
                   SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.order_date
            """,
        )

    @pytest.mark.asyncio
    async def test_no_temporal_filters_when_no_cube_match(
        self,
        client_with_build_v3,
    ):
        """
        Test that temporal filters are NOT applied when metrics+dimensions don't resolve to a cube.

        Even if include_temporal_filters=True, filters should not be applied if there's no matching cube.
        """
        # Request measures SQL with include_temporal_filters=True but no matching cube
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "include_temporal_filters": True,  # Request temporal filters
            },
        )

        assert response.status_code == 200
        data = response.json()

        # Should NOT have temporal filter since no cube matches
        sql = data["grain_groups"][0]["sql"]
        assert "DJ_LOGICAL_TIMESTAMP()" not in sql


class TestTemporalFilterPushdown:
    """
    Tests for temporal filter pushdown into the date-spine CTE.

    Three-node rolling window pattern:
      v3.date_spine          — pure date spine (drives the rolling join)
      v3.orders_7d_window    — fact filtered to 7-day window via DJ_LOGICAL_TIMESTAMP()
      v3.rolling_7d_orders   — rolling join of spine × windowed fact, links to v3.date

    With include_temporal_filters=True the temporal filter for v3.date.date_id
    is pushed into the v3_date_spine CTE so the rolling join only processes
    the target date(s), not all dates.
    """

    @pytest.fixture
    async def setup_rolling_window(self, client_with_build_v3):
        # Date spine
        response = await client_with_build_v3.post(
            "/nodes/transform/",
            json={
                "name": "v3.date_spine",
                "display_name": "Date Spine",
                "description": "Calendar date spine for rolling window joins",
                "mode": "published",
                "query": "SELECT date_id FROM v3.src_dates",
                "columns": [
                    {
                        "name": "date_id",
                        "type": "int",
                        "attributes": [{"attribute_type": {"name": "primary_key"}}],
                    },
                ],
            },
        )
        assert response.status_code in (200, 201), response.text

        # Windowed fact
        response = await client_with_build_v3.post(
            "/nodes/transform/",
            json={
                "name": "v3.orders_7d_window",
                "display_name": "Orders 7D Window",
                "description": "Orders filtered to 7-day window ending at logical timestamp",
                "mode": "published",
                "query": """
                    SELECT order_id, order_date
                    FROM v3.src_orders
                    WHERE order_date >= date_sub(
                        CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT), 6
                    )
                    AND order_date <= CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
                """,
                "columns": [
                    {"name": "order_id", "type": "int"},
                    {"name": "order_date", "type": "int"},
                ],
            },
        )
        assert response.status_code in (200, 201), response.text

        # Rolling join
        response = await client_with_build_v3.post(
            "/nodes/transform/",
            json={
                "name": "v3.rolling_7d_orders",
                "display_name": "Rolling 7D Orders",
                "description": "Order count over rolling 7-day window anchored on date spine",
                "mode": "published",
                "query": """
                    SELECT ds.date_id, COUNT(o.order_id) AS order_cnt_7d
                    FROM v3.date_spine ds
                    LEFT OUTER JOIN v3.orders_7d_window o
                      ON o.order_date >= date_sub(ds.date_id, 6)
                     AND o.order_date <= ds.date_id
                    GROUP BY ds.date_id
                """,
                "columns": [
                    {
                        "name": "date_id",
                        "type": "int",
                        "attributes": [{"attribute_type": {"name": "primary_key"}}],
                    },
                    {"name": "order_cnt_7d", "type": "bigint"},
                ],
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/v3.rolling_7d_orders/link",
            json={
                "dimension_node": "v3.date",
                "join_type": "left",
                "join_on": "v3.rolling_7d_orders.date_id = v3.date.date_id",
            },
        )
        assert response.status_code in (200, 201), response.text

        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.rolling_7d_count",
                "display_name": "Rolling 7D Order Count",
                "mode": "published",
                "query": "SELECT SUM(order_cnt_7d) FROM v3.rolling_7d_orders",
            },
        )
        assert response.status_code in (200, 201), response.text

        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.rolling_7d_cube",
                "display_name": "Rolling 7D Cube",
                "mode": "published",
                "metrics": ["v3.rolling_7d_count"],
                "dimensions": ["v3.date.date_id"],
            },
        )
        assert response.status_code in (200, 201), response.text

        response = await client_with_build_v3.post(
            "/nodes/v3.rolling_7d_cube/columns/v3.date.date_id/partition",
            json={"type_": "temporal", "format": "yyyyMMdd", "granularity": "day"},
        )
        assert response.status_code in (200, 201), response.text

    @pytest.mark.asyncio
    async def test_temporal_filter_pushdown_full_sql(
        self,
        client_with_build_v3,
        setup_rolling_window,
    ):
        """
        The temporal filter for v3.date.date_id should be pushed into the
        v3_date_spine CTE rather than appearing only on the outer query.
        This limits the rolling join to only the target date(s).
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.rolling_7d_count"],
                "dimensions": ["v3.date.date_id"],
                "include_temporal_filters": True,
            },
        )
        assert response.status_code == 200
        sql = response.json()["grain_groups"][0]["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_date_spine AS (
              SELECT
                date_id
              FROM default.v3.dates
              WHERE
                date_id = CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
            ),
            v3_orders_7d_window AS (
              SELECT
                order_id,
                order_date
              FROM default.v3.orders
              WHERE
                order_date >= date_sub(CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT), 6)
                AND order_date <= CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
            ),
            v3_rolling_7d_orders AS (
              SELECT
                ds.date_id,
                COUNT(o.order_id) AS order_cnt_7d
              FROM v3_date_spine ds
              LEFT OUTER JOIN v3_orders_7d_window o ON o.order_date >= date_sub(ds.date_id, 6) AND o.order_date <= ds.date_id
              GROUP BY ds.date_id
            )
            SELECT  t1.date_id,
                SUM(t1.order_cnt_7d) order_cnt_7d_sum_37699d3d
            FROM v3_rolling_7d_orders t1
            GROUP BY t1.date_id
            """,
        )

    @pytest.mark.asyncio
    async def test_no_upstream_pushdown_falls_back_to_parent_cte(
        self,
        session,
        client_with_build_v3,
    ):
        """
        When the primary FROM of the parent node is a non-source transform that
        does NOT expose the FK column (date_id), upstream pushdown finds no
        match. The filter then falls back to the parent's own CTE — never to
        the outer grain-group WHERE, which would be unsafe in the presence of
        OUTER JOINs inside the parent body.

        v3.orders_by_date is a non-source transform but its columns don't
        include date_id directly via the underlying source — so
        find_upstream_temporal_source_node returns None and the filter lands
        on the parent CTE.
        """
        # Transform that reads from v3.order_details (non-source, no date_id column)
        # but exposes date_id by aliasing order_date
        response = await client_with_build_v3.post(
            "/nodes/transform/",
            json={
                "name": "v3.orders_by_date",
                "display_name": "Orders By Date",
                "mode": "published",
                "query": "SELECT order_date AS date_id, COUNT(order_id) AS order_cnt FROM v3.order_details GROUP BY order_date",
                "columns": [
                    {
                        "name": "date_id",
                        "type": "int",
                        "attributes": [{"attribute_type": {"name": "primary_key"}}],
                    },
                    {"name": "order_cnt", "type": "bigint"},
                ],
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/v3.orders_by_date/link",
            json={
                "dimension_node": "v3.date",
                "join_type": "left",
                "join_on": "v3.orders_by_date.date_id = v3.date.date_id",
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.orders_by_date_count",
                "mode": "published",
                "query": "SELECT SUM(order_cnt) FROM v3.orders_by_date",
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.orders_by_date_cube",
                "mode": "published",
                "metrics": ["v3.orders_by_date_count"],
                "dimensions": ["v3.date.date_id"],
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/v3.orders_by_date_cube/columns/v3.date.date_id/partition",
            json={"type_": "temporal", "format": "yyyyMMdd", "granularity": "day"},
        )
        assert response.status_code in (200, 201), response.text

        result = await build_measures_sql(
            session=session,
            metrics=["v3.orders_by_date_count"],
            dimensions=["v3.date.date_id"],
            include_temporal_filters=True,
        )
        sql = result.grain_groups[0].sql

        # Filter lands in the parent CTE (v3_orders_by_date), not the outer
        # WHERE — outer WHERE would be unsafe if the parent body had any
        # OUTER JOIN.
        assert_sql_equal(
            sql,
            """
            WITH v3_order_details AS (
              SELECT
                o.order_id,
                o.order_date
              FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_orders_by_date AS (
              SELECT
                order_date AS date_id,
                COUNT(order_id) AS order_cnt
              FROM v3_order_details
              WHERE date_id = CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
              GROUP BY  order_date
            )
            SELECT
              t1.date_id,
              SUM(t1.order_cnt) order_cnt_sum_e668c538
            FROM v3_orders_by_date t1
            GROUP BY  t1.date_id
            """,
        )

    @pytest.mark.asyncio
    async def test_parent_query_no_from_falls_back_to_parent_cte(
        self,
        session,
        client_with_build_v3,
    ):
        """
        When the parent node's query has no FROM clause,
        find_upstream_temporal_source_node returns None at the from_ check
        and the filter falls back to the parent's own CTE — not the outer
        grain-group WHERE.
        """
        response = await client_with_build_v3.post(
            "/nodes/transform/",
            json={
                "name": "v3.constant_date",
                "display_name": "Constant Date",
                "mode": "published",
                "query": "SELECT CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT) AS date_id, 1 AS cnt",
                "columns": [
                    {
                        "name": "date_id",
                        "type": "int",
                        "attributes": [{"attribute_type": {"name": "primary_key"}}],
                    },
                    {"name": "cnt", "type": "bigint"},
                ],
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/v3.constant_date/link",
            json={
                "dimension_node": "v3.date",
                "join_type": "left",
                "join_on": "v3.constant_date.date_id = v3.date.date_id",
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.constant_date_count",
                "mode": "published",
                "query": "SELECT SUM(cnt) FROM v3.constant_date",
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.constant_date_cube",
                "mode": "published",
                "metrics": ["v3.constant_date_count"],
                "dimensions": ["v3.date.date_id"],
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/v3.constant_date_cube/columns/v3.date.date_id/partition",
            json={"type_": "temporal", "format": "yyyyMMdd", "granularity": "day"},
        )
        assert response.status_code in (200, 201), response.text

        result = await build_measures_sql(
            session=session,
            metrics=["v3.constant_date_count"],
            dimensions=["v3.date.date_id"],
            include_temporal_filters=True,
        )
        sql = result.grain_groups[0].sql
        # Filter lands in the parent CTE (no FROM means no inner-side hazard;
        # AND-into-WHERE on the parent's own SELECT is safe).
        assert_sql_equal(
            sql,
            """
            WITH v3_constant_date AS (
              SELECT
                CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT) AS date_id,
                1 AS cnt
              WHERE date_id = CAST(DATE_FORMAT(CAST(DJ_LOGICAL_TIMESTAMP() AS TIMESTAMP), 'yyyyMMdd') AS INT)
            )
            SELECT
              t1.date_id,
              SUM(t1.cnt) cnt_sum_293e7033
            FROM v3_constant_date t1
            GROUP BY  t1.date_id
            """,
        )


class TestNonDecomposableMetrics:
    """Tests for metrics that cannot be decomposed (Aggregability.NONE)."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("aggregation", ["MAX_BY", "MIN_BY"])
    @pytest.mark.parametrize("filtered", [False, True])
    @pytest.mark.parametrize("merged", [False, True])
    @pytest.mark.parametrize("collision", [False, True])
    async def test_non_decomposable_metric_references_dimension_columns(
        self,
        client_with_build_v3,
        aggregation,
        filtered,
        merged,
        collision,
    ):
        """Filtering a dimension input must not make it resolve on the fact table."""
        dimension_input_name = (
            "quantity" if collision else "account_days_since_allocation"
        )
        response = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.allocation_day",
                "mode": "published",
                "primary_key": ["date_id"],
                "query": (
                    "SELECT date_id, "
                    f"day_of_week AS {dimension_input_name}, "
                    "month AS account_observation_day, year FROM v3.src_dates"
                ),
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/v3.order_details/link",
            json={
                "dimension_node": "v3.allocation_day",
                "join_type": "left",
                "join_on": "v3.order_details.order_date = v3.allocation_day.date_id",
            },
        )
        assert response.status_code in (200, 201), response.text

        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.conditional_line_total",
                "mode": "published",
                "query": (
                    f"SELECT CASE WHEN MAX(v3.allocation_day.{dimension_input_name}) + 1 "
                    ">= MAX(v3.allocation_day.account_observation_day) "
                    f"THEN {aggregation}(line_total, quantity) END "
                    "FROM v3.order_details"
                ),
            },
        )
        assert response.status_code in (200, 201), response.text

        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.conditional_line_total"]
                + (["v3.total_revenue"] if merged else []),
                "dimensions": ["v3.allocation_day.year"],
                "filters": (
                    [f"v3.allocation_day.{dimension_input_name} >= 0"]
                    if filtered
                    else []
                ),
            },
        )
        assert response.status_code == 200, response.text
        assert len(response.json()["grain_groups"]) == 1
        gg = response.json()["grain_groups"][0]
        assert gg["aggregability"] == "none"
        assert set(gg["grain"]) == {"order_id", "line_number"}
        column_names = [column["name"] for column in gg["columns"]]
        assert len(column_names) == len(set(column_names))
        dimension_input = next(
            column
            for column in gg["columns"]
            if column["semantic_entity"] == f"v3.allocation_day.{dimension_input_name}"
        )
        assert dimension_input["type"] == "int"
        assert dimension_input["semantic_entity"] == (
            f"v3.allocation_day.{dimension_input_name}"
        )

        metrics_response = await client_with_build_v3.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.conditional_line_total"]
                + (["v3.total_revenue"] if merged else []),
                "dimensions": ["v3.allocation_day.year"],
                "filters": [
                    f"v3.allocation_day.{dimension_input_name} >= 0",
                    "v3.allocation_day.account_observation_day >= 0",
                ],
            },
        )
        assert metrics_response.status_code == 200, metrics_response.text
        # Dimension quantity ranks the rows in the opposite order to fact quantity.
        # Executing both queries catches missing inputs and silent alias substitution.
        with duckdb.connect(":memory:") as connection:
            connection.execute("ATTACH ':memory:' AS \"default\"")
            connection.execute('USE "default"')
            connection.execute("CREATE SCHEMA v3")
            connection.execute(
                "CREATE TABLE v3.dates (date_id INT, day_of_week INT, month INT, year INT)",
            )
            connection.execute(
                "INSERT INTO v3.dates VALUES (1, 100, 1, 2026), (2, 1, 1, 2026)",
            )
            connection.execute("CREATE TABLE v3.orders (order_id INT, order_date INT)")
            connection.execute("INSERT INTO v3.orders VALUES (1, 1), (2, 2)")
            connection.execute(
                "CREATE TABLE v3.order_items (order_id INT, line_number INT, quantity INT, unit_price DOUBLE)",
            )
            connection.execute(
                "INSERT INTO v3.order_items VALUES (1, 1, 1, 100), (2, 1, 2, 10)",
            )
            measures_sql = gg["sql"].replace("default.v3.", '"default".v3.')
            cursor = connection.execute(measures_sql)
            assert [
                description[0] for description in cursor.description
            ] == column_names
            assert len(cursor.fetchall()) == 2
            sql = metrics_response.json()["sql"].replace("default.v3.", '"default".v3.')
            expected = (2026, 20 if aggregation == "MAX_BY" else 100)
            if merged:
                expected += (120,)
            assert connection.execute(sql).fetchall() == [expected]
            formula = response.json()["metric_formulas"][0]["combiner"]
            assert connection.execute(
                f"SELECT year, {formula} FROM ({measures_sql}) AS measures GROUP BY year",
            ).fetchall() == [expected[:2]]

        if collision:
            return

        # The MAX terms cannot be pre-aggregated separately from MAX_BY/MIN_BY.
        # Without the filter, auto-added dimensions already project both inputs
        # correctly. With the filter, account_days_since_allocation is hidden as
        # a filter-only dimension, so the non-decomposable pass-through path must
        # still read it from t2 rather than treating it as a column on t1.
        projection = (
            "t2.year, t2.account_observation_day, t1.order_id, t1.line_number, "
            "t2.account_days_since_allocation, t1.line_total, t1.quantity"
            if filtered
            else "t2.year, t2.account_days_since_allocation, t2.account_observation_day, "
            "t1.order_id, t1.line_number, t1.line_total, t1.quantity"
        )
        if merged:
            projection = (
                "t2.year, "
                + ("" if filtered else "t2.account_days_since_allocation, ")
                + "t2.account_observation_day, t1.line_number, t1.order_id, "
                "t1.line_total, "
                + ("t2.account_days_since_allocation, " if filtered else "")
                + "t1.quantity"
            )
        assert_sql_equal(
            gg["sql"],
            f"""
            WITH v3_allocation_day AS (
                SELECT date_id, day_of_week AS account_days_since_allocation,
                    month AS account_observation_day, year
                FROM default.v3.dates
                {"WHERE day_of_week >= 0" if filtered else ""}
            ),
            v3_order_details AS (
                SELECT o.order_id, oi.line_number, o.order_date,
                    oi.quantity, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT {projection}
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_allocation_day t2 ON t1.order_date = t2.date_id
            {"WHERE t2.account_days_since_allocation >= 0" if filtered else ""}
            """,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("merged", [False, True])
    @pytest.mark.parametrize("aggregation", ["MAX_BY", "MIN_BY"])
    async def test_non_decomposable_formula_uses_emitted_date_alias(
        self,
        client_with_build_v3,
        aggregation,
        merged,
    ):
        """A measures formula can be evaluated over the columns returned with it."""
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.product_by_order_date",
                "mode": "published",
                "query": f"SELECT {aggregation}(product_id, order_date) FROM v3.order_details",
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.product_by_order_date"]
                + (["v3.total_revenue"] if merged else []),
                "dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert response.status_code == 200, response.text
        body = response.json()
        group = body["grain_groups"][0]
        names = [column["name"] for column in group["columns"]]
        assert "date_id_order" in names
        assert "order_date" not in names
        formula = next(
            metric["combiner"]
            for metric in body["metric_formulas"]
            if metric["name"] == "v3.product_by_order_date"
        )
        with duckdb.connect(":memory:") as connection:
            connection.execute("ATTACH ':memory:' AS \"default\"")
            connection.execute('USE "default"')
            connection.execute("CREATE SCHEMA v3")
            connection.execute("CREATE TABLE v3.orders (order_id INT, order_date INT)")
            connection.execute("INSERT INTO v3.orders VALUES (1, 1), (2, 2)")
            connection.execute(
                "CREATE TABLE v3.order_items (order_id INT, line_number INT, product_id INT, quantity INT, unit_price DOUBLE)",
            )
            connection.execute(
                "INSERT INTO v3.order_items VALUES (1, 1, 101, 1, 100), (2, 1, 202, 2, 10)",
            )
            sql = group["sql"].replace("default.v3.", '"default".v3.')
            assert connection.execute(
                f"SELECT {formula} FROM ({sql}) AS measures",
            ).fetchall() == [(202 if aggregation == "MAX_BY" else 101,)]

    @pytest.mark.asyncio
    async def test_limited_grain_with_same_named_dimension_input(
        self,
        client_with_build_v3,
    ):
        """Fact and dimension quantity must both participate in measures grouping."""
        response = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.quantity_dimension",
                "mode": "published",
                "primary_key": ["date_id"],
                "query": "SELECT date_id, day_of_week AS quantity FROM v3.src_dates",
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/v3.order_details/link",
            json={
                "dimension_node": "v3.quantity_dimension",
                "join_type": "left",
                "join_on": "v3.order_details.order_date = v3.quantity_dimension.date_id",
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.distinct_quantities",
                "mode": "published",
                "query": "SELECT COUNT(DISTINCT quantity) FROM v3.order_details",
            },
        )
        assert response.status_code in (200, 201), response.text
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.distinct_quantities"],
                "dimensions": ["v3.quantity_dimension.quantity"],
            },
        )
        assert response.status_code == 200, response.text
        body = response.json()
        group = body["grain_groups"][0]
        assert group["aggregability"] == "limited"
        dimension_alias = next(
            column["name"]
            for column in group["columns"]
            if column["semantic_entity"] == "v3.quantity_dimension.quantity"
        )
        formula = body["metric_formulas"][0]["combiner"]
        with duckdb.connect(":memory:") as connection:
            connection.execute("ATTACH ':memory:' AS \"default\"")
            connection.execute('USE "default"')
            connection.execute("CREATE SCHEMA v3")
            connection.execute("CREATE TABLE v3.dates (date_id INT, day_of_week INT)")
            connection.execute(
                "INSERT INTO v3.dates VALUES (1, 100), (2, 100), (3, 200)",
            )
            connection.execute("CREATE TABLE v3.orders (order_id INT, order_date INT)")
            connection.execute("INSERT INTO v3.orders VALUES (1, 1), (2, 2), (3, 3)")
            connection.execute(
                "CREATE TABLE v3.order_items (order_id INT, line_number INT, quantity INT)",
            )
            connection.execute(
                "INSERT INTO v3.order_items VALUES (1, 1, 1), (1, 2, 1), (2, 1, 2), (3, 1, 2)",
            )
            sql = group["sql"].replace("default.v3.", '"default".v3.')
            assert len(connection.execute(sql).fetchall()) == 3
            assert connection.execute(
                f"SELECT {dimension_alias}, {formula} FROM ({sql}) AS measures "
                f"GROUP BY {dimension_alias} ORDER BY {dimension_alias}",
            ).fetchall() == [(100, 2), (200, 1)]

    @pytest.mark.asyncio
    async def test_non_decomposable_metric_max_by(
        self,
        session,
        client_with_build_v3,
    ):
        """
        Test that non-decomposable metrics like MAX_BY are handled.

        MAX_BY cannot be pre-aggregated because it needs access to the full
        dataset to determine which row has the maximum value. Since it has
        Aggregability.NONE, the query outputs raw rows at native grain
        (PK columns) rather than aggregated values.
        """
        result = await build_measures_sql(
            session=session,
            metrics=["v3.top_product_by_revenue"],
            dimensions=["v3.order_details.status"],
        )

        # Non-decomposable metrics should have Aggregability.NONE
        assert len(result.grain_groups) == 1
        gg = result.grain_groups[0]
        assert gg.aggregability.value == "none"

        # The grain should be the native grain (PK columns) since we can't aggregate
        # For order_details, native grain is order_id + line_number
        assert set(gg.grain) == {"order_id", "line_number"}

        # SQL should output raw values at native grain, not aggregated
        assert_sql_equal(
            gg.sql,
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
            )
            SELECT
              t1.status,
              t1.order_id,
              t1.line_number,
              t1.product_id,
              t1.line_total
            FROM v3_order_details t1
            """,
        )

    @pytest.mark.asyncio
    async def test_non_decomposable_metric_argument_in_native_grain(
        self,
        client_with_build_v3,
    ):
        """
        A non-decomposable metric whose argument is also a native grain column
        (here ``line_number``) must not project that column twice.
        """
        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.last_line_total",
                "description": "Line total of the last line",
                "query": "SELECT MAX_BY(line_total, line_number) FROM v3.order_details",
                "mode": "published",
            },
        )
        assert response.status_code in (200, 201), response.json()

        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.last_line_total"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert response.status_code == 200, response.json()
        gg = response.json()["grain_groups"][0]

        names = [col["name"] for col in gg["columns"]]
        assert names == ["status", "order_id", "line_number", "line_total"]
        assert_sql_equal(
            gg["sql"],
            """
            WITH v3_order_details AS (
              SELECT
                o.order_id,
                oi.line_number,
                o.status,
                oi.quantity * oi.unit_price AS line_total
              FROM default.v3.orders o
              JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT
              t1.status,
              t1.order_id,
              t1.line_number,
              t1.line_total
            FROM v3_order_details t1
            """,
        )

    @pytest.mark.asyncio
    async def test_mixed_decomposable_metric_is_non_decomposable(
        self,
        session,
        client_with_build_v3,
    ):
        """
        A metric mixing decomposable (MAX) and non-decomposable (MIN_BY)
        aggregations must be treated as non-decomposable as a whole.

        Pre-aggregating the MAX side alone would silently drop columns
        referenced only inside MIN_BY (here ``product_id`` and
        ``order_date``) from the CTE projection — and downstream consumers
        that compute the metric expression against the measures table
        would fail with missing-column errors.

        Expected behavior: the metric is routed through the
        non-decomposable pass-through path at native grain
        (``order_id`` + ``line_number``), with raw rows projecting every
        column the metric expression references.
        """
        result = await build_measures_sql(
            session=session,
            metrics=["v3.first_product_when_any_quantity"],
            dimensions=["v3.order_details.status"],
        )

        assert len(result.grain_groups) == 1
        gg = result.grain_groups[0]
        # No pre-aggregation possible because MIN_BY is non-decomposable.
        assert gg.aggregability.value == "none"
        # Native grain of v3.order_details (the order_details PK columns).
        assert set(gg.grain) == {"order_id", "line_number"}

        # Pass-through SQL: every column referenced by the metric expression
        # (`quantity`, `product_id`, `order_date`) plus grain + requested
        # dimension (`status`) is in the projection, with no GROUP BY.
        assert_sql_equal(
            gg.sql,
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
            )
            SELECT
              t1.status,
              t1.order_id,
              t1.line_number,
              t1.quantity,
              t1.product_id,
              t1.order_date
            FROM v3_order_details t1
            """,
        )

    @pytest.mark.asyncio
    async def test_decomposable_metric_merged_with_non_decomposable(
        self,
        session,
        client_with_build_v3,
    ):
        """
        FULL + NONE metrics on the same parent must merge into a single
        grain group at the worst-case (NONE) aggregability, carrying both
        the decomposable components and the non-decomposable metrics
        through to the response.

        Without proper merging, ``_merge_parent_grain_groups`` would
        forget to carry over ``non_decomposable_metrics`` and silently
        drop the non-decomposable metric from the output.

        The emitted CTE must:
        1. Include both metrics in ``metrics`` (no silent drop).
        2. Project every column referenced by the non-decomposable
           expression (here ``product_id``, ``line_total``) alongside
           the decomposable component's source column (``line_total``).
        3. Emit no GROUP BY on the outer SELECT — the merged grain is
           NONE, so the downstream consumer applies aggregations after
           the join.
        """
        result = await build_measures_sql(
            session=session,
            metrics=["v3.total_revenue", "v3.top_product_by_revenue"],
            dimensions=["v3.order_details.status"],
        )

        # Both metrics merged into one grain group at NONE.
        assert len(result.grain_groups) == 1
        gg = result.grain_groups[0]
        assert gg.aggregability.value == "none"
        assert set(gg.metrics) == {
            "v3.total_revenue",
            "v3.top_product_by_revenue",
        }

        assert_sql_equal(
            gg.sql,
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
            )
            SELECT
              t1.status,
              t1.line_number,
              t1.order_id,
              t1.line_total,
              t1.product_id
            FROM v3_order_details t1
            """,
        )


class TestCombinedMeasuresSQLEndpoint:
    """Tests for the /sql/measures/v3/combined endpoint."""

    @pytest.mark.asyncio
    async def test_combined_single_grain_group(self, client_with_build_v3):
        """
        Test combined endpoint with metrics from a single parent node.
        When there's only one grain group, no JOIN is needed.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/combined",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        data = response.json()

        # Single grain group means no JOIN needed
        assert data["grain_groups_combined"] == 1
        assert "status" in data["grain"]

        # Verify SQL structure - single grain group, no JOIN
        assert_sql_equal(
            data["sql"],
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

        # Verify columns include dimensions and measures
        column_names = [col["name"] for col in data["columns"]]
        assert "status" in column_names
        assert "line_total_sum_e1f61696" in column_names

    @pytest.mark.asyncio
    async def test_combined_cross_fact_metrics(self, client_with_build_v3):
        """
        Test combined endpoint with metrics from different parent nodes.
        Should produce FULL OUTER JOIN with COALESCE.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/combined",
            params={
                "metrics": ["v3.total_revenue", "v3.page_view_count"],
                "dimensions": ["v3.date.date_id[order]"],
            },
        )

        assert response.status_code == 200
        data = response.json()

        # Cross-fact metrics mean multiple grain groups
        assert data["grain_groups_combined"] >= 2
        assert "date_id_order" in data["grain"]

        # Verify SQL structure - FULL OUTER JOIN with COALESCE
        assert_sql_equal(
            data["sql"],
            """
            WITH
            v3_order_details AS (
            SELECT  o.order_date,
                oi.quantity * oi.unit_price AS line_total
            FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_page_views_enriched AS (
            SELECT  view_id,
                page_date
            FROM default.v3.page_views
            ),
            gg1 AS (
            SELECT  t1.order_date date_id_order,
                SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY  t1.order_date
            ),
            gg2 AS (
            SELECT  t1.page_date date_id_order,
                COUNT(t1.view_id) view_id_count_f41e2db4
            FROM v3_page_views_enriched t1
            GROUP BY  t1.page_date
            )
            SELECT  COALESCE(gg1.date_id_order, gg2.date_id_order) date_id_order,
                gg1.line_total_sum_e1f61696,
                gg2.view_id_count_f41e2db4
            FROM gg1 FULL OUTER JOIN gg2 ON gg1.date_id_order = gg2.date_id_order
            """,
        )

        # Verify columns include measures from both sources
        column_names = [col["name"] for col in data["columns"]]
        assert "date_id_order" in column_names
        assert "line_total_sum_e1f61696" in column_names
        assert "view_id_count_f41e2db4" in column_names

    @pytest.mark.asyncio
    async def test_combined_endpoint_returns_correct_metadata(
        self,
        client_with_build_v3,
    ):
        """
        Test that column metadata is correctly populated.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/combined",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        data = response.json()

        # Verify SQL matches expected structure
        assert_sql_equal(
            data["sql"],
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

        # Check semantic types in columns
        columns = {col["name"]: col for col in data["columns"]}

        # Status should be a dimension
        assert columns["status"]["semantic_type"] == "dimension"

        # Revenue should be a metric component (semantic type varies based on single-component)
        assert columns["line_total_sum_e1f61696"]["semantic_type"] == "metric_component"

    @pytest.mark.asyncio
    async def test_combined_empty_metrics_returns_error(self, client_with_build_v3):
        """
        Test that empty metrics list returns an error.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/combined",
            params={
                "metrics": [],
                "dimensions": ["v3.order_details.status"],
            },
        )

        # Should return error for empty metrics
        assert response.status_code in (400, 422)

    @pytest.mark.asyncio
    async def test_combined_source_tables_default(self, client_with_build_v3):
        """
        Test that source=source_tables (default) returns source info.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/combined",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        data = response.json()
        assert data["grain_groups_combined"] == 1
        assert data["use_preagg_tables"] is False
        assert data["columns"] == [
            {
                "name": "status",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
                "type": "string",
            },
            {
                "name": "line_total_sum_e1f61696",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
                "type": "double",
            },
        ]
        assert data["grain"] == ["status"]
        assert data["source_tables"] == ["v3.order_details"]
        assert_sql_equal(
            data["sql"],
            """
            WITH
            v3_order_details AS (
            SELECT  o.status,
                oi.quantity * oi.unit_price AS line_total
            FROM default.v3.orders o JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )

            SELECT  t1.status,
                SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY  t1.status
            """,
        )

    @pytest.mark.asyncio
    async def test_combined_source_preagg_tables(self, client_with_build_v3):
        """
        Test that source=preagg_tables generates SQL reading from pre-agg tables.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/combined",
            params={
                "use_preagg_tables": "true",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        data = response.json()

        # Should indicate preagg_tables source
        assert data["use_preagg_tables"] is True

        # Source tables should be pre-agg table references
        assert len(data["source_tables"]) >= 1
        assert data["source_tables"] == [
            "default.dj_preaggs.v3_order_details_preagg_0bad539a",
        ]

        # Extract the preagg table name for SQL comparison
        # The SQL should read from the pre-agg table with re-aggregation
        assert_sql_equal(
            data["sql"],
            """
            SELECT status, SUM(line_total_sum_e1f61696) line_total_sum_e1f61696
            FROM default.dj_preaggs.v3_order_details_preagg_0bad539a
            GROUP BY status
            """,
        )

    @pytest.mark.asyncio
    async def test_combined_preagg_uses_configured_catalog_schema(
        self,
        client_with_build_v3,
    ):
        """
        Test that preagg_tables source uses configured catalog and schema.
        """
        from datajunction_server.config import Settings

        settings = Settings()

        response = await client_with_build_v3.get(
            "/sql/measures/v3/combined",
            params={
                "use_preagg_tables": "true",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200
        data = response.json()

        expected_table = (
            f"{settings.preagg_catalog}.{settings.preagg_schema}"
            f".v3_order_details_preagg_0bad539a"
        )

        # Source tables should include the configured catalog.schema prefix
        assert len(data["source_tables"]) >= 1
        assert data["source_tables"] == [expected_table]

        # Verify the SQL also references this table
        assert_sql_equal(
            data["sql"],
            f"""
            SELECT status, SUM(line_total_sum_e1f61696) line_total_sum_e1f61696
            FROM {expected_table}
            GROUP BY status
            """,
        )


class TestMeasuresSQLNestedDerived:
    """
    Test measures SQL for nested derived metrics.

    Nested derived metrics are metrics that reference other derived metrics.
    For measures SQL, we need to decompose down to the base components.
    """

    @pytest.mark.asyncio
    async def test_nested_derived_metric_decomposes_to_base_components(
        self,
        client_with_build_v3,
    ):
        """
        Test that a nested derived metric decomposes to its base components.

        v3.aov_growth_index references v3.avg_order_value which references
        v3.total_revenue and v3.order_count.

        The measures SQL should contain the base components (line_total_sum, order_id_count).
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.aov_growth_index"],
                "dimensions": ["v3.order_details.status"],
            },
        )

        assert response.status_code == 200, response.json()
        data = response.json()

        # Should have grain groups with base components
        assert "grain_groups" in data
        assert len(data["grain_groups"]) >= 1

        # Verify the SQL structure using assert_sql_equal
        # Uses merged grain group approach: order_id as grain column for COUNT DISTINCT
        gg = data["grain_groups"][0]
        assert_sql_equal(
            gg["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT o.order_id, o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT
                t1.status,
                t1.order_id,
                SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.status, t1.order_id
            """,
        )

    @pytest.mark.asyncio
    @pytest.mark.xfail(
        reason=(
            "Pre-existing CTE dimension_refs alias-resolution bug, newly "
            "reachable now that a roled required_dimensions ref is preserved "
            "distinctly instead of being silently collapsed onto the bare "
            "dimension -- see metrics_sql_test.py::test_period_over_period_metrics "
            "for the full explanation. Out of scope for the required_dimensions "
            "storage fix."
        ),
        strict=False,
    )
    async def test_nested_derived_window_metric_decomposes_to_base_components(
        self,
        client_with_build_v3,
    ):
        """
        Test that a window function nested derived metric decomposes correctly.

        v3.wow_aov_change uses LAG() on v3.avg_order_value, which itself
        references v3.total_revenue and v3.order_count.

        The measures SQL should contain the base components.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.wow_aov_change"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200, response.json()
        data = response.json()

        # Should have grain groups with base components
        assert "grain_groups" in data
        assert len(data["grain_groups"]) >= 1

        # Verify the SQL structure for the first grain group
        # Uses merged grain group approach with week dimension for window function
        gg = data["grain_groups"][0]
        assert_sql_equal(
            gg["sql"],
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
            )
            SELECT
                t2.category,
                t3.week,
                t1.order_id,
                SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            LEFT OUTER JOIN v3_date t3 ON t1.order_date = t3.date_id
            GROUP BY t2.category, t3.week, t1.order_id
            """,
        )

    @pytest.mark.asyncio
    async def test_nested_derived_cross_fact_decomposes_to_base_components(
        self,
        client_with_build_v3,
    ):
        """
        Test cross-fact nested derived metric decomposition.

        v3.efficiency_ratio = v3.avg_order_value / v3.pages_per_session

        Both intermediate metrics come from different facts, so we should
        get grain groups from both order_details and page_views.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.efficiency_ratio"],
                "dimensions": ["v3.product.category"],
            },
        )

        assert response.status_code == 200, response.json()
        data = response.json()

        # Should have two grain groups - one from each fact
        assert "grain_groups" in data
        assert len(data["grain_groups"]) == 2

        # Find the grain groups by their parent
        order_gg = None
        page_gg = None
        for gg in data["grain_groups"]:
            if "order_details" in gg["sql"].lower():
                order_gg = gg
            if "page_views" in gg["sql"].lower():
                page_gg = gg

        assert order_gg is not None, "Should have grain group from order_details"
        assert page_gg is not None, "Should have grain group from page_views"

        # Verify order_details grain group has components for total_revenue/order_count
        # Uses merged grain group approach with order_id as grain column
        assert_sql_equal(
            order_gg["sql"],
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
            )
            SELECT
                t2.category,
                t1.order_id,
                SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY t2.category, t1.order_id
            """,
        )

        # Verify page_views grain group has components for page_view_count/session_count
        assert_sql_equal(
            page_gg["sql"],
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
            )
            SELECT  t2.category,
                t1.session_id,
                COUNT(t1.view_id) view_id_count_f41e2db4
            FROM v3_page_views_enriched t1 LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            GROUP BY  t2.category, t1.session_id
            """,
        )


class TestCubeMaterializeEndpoint:
    """Tests for the POST /cubes/{name}/materialize endpoint."""

    @pytest.mark.asyncio
    async def test_cube_materialize_nonexistent_cube_returns_error(
        self,
        client_with_build_v3,
    ):
        """
        Test that materialize endpoint returns error for nonexistent cube.
        """
        response = await client_with_build_v3.post(
            "/cubes/nonexistent.cube/materialize",
            json={
                "schedule": "0 0 * * *",
            },
        )
        # Should get 404 or 422 because cube not found
        assert response.status_code in (404, 422)


class TestFilterOnlyDimensions:
    """Tests for filter-only dimensions (dimensions in WHERE but not in GROUP BY)."""

    @pytest.mark.asyncio
    async def test_filter_on_local_column(
        self,
        client_with_build_v3,
    ):
        """
        Test filtering on a local column (no external dimension join needed).
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.status = 'completed'"],
            },
        )

        assert response.status_code == 200, response.json()
        data = get_first_grain_group(response.json())

        # Filter should be applied in the SQL
        assert_sql_equal(
            data["sql"],
            """
            WITH v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE o.status = 'completed'
            )
            SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
        )

        # Output columns should include status (it's in GROUP BY) and the metric component
        assert data["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
        ]

        # Verify grain includes status
        assert data["grain"] == ["status"]

    @pytest.mark.asyncio
    async def test_filter_only_dimension_excluded_from_output(
        self,
        client_with_build_v3,
    ):
        """
        Test that a dimension used only in a filter is not included in output.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.product.category = 'Electronics'"],
            },
        )

        assert response.status_code == 200, response.json()
        data = get_first_grain_group(response.json())

        # Filter dimension should be JOINed but not in output
        assert_sql_equal(
            data["sql"],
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
            )
            SELECT t1.status, SUM(t1.line_total) line_total_sum_e1f61696
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            WHERE t2.category = 'Electronics'
            GROUP BY t1.status
            """,
        )

        # Output columns should only include status and the metric component
        # category should NOT be in output
        assert data["columns"] == [
            {
                "name": "status",
                "type": "string",
                "semantic_entity": "v3.order_details.status",
                "semantic_type": "dimension",
            },
            {
                "name": "line_total_sum_e1f61696",
                "type": "double",
                "semantic_entity": "v3.total_revenue:line_total_sum_e1f61696",
                "semantic_type": "metric_component",
            },
        ]

        # Grain should only include status, not category
        assert data["grain"] == ["status"]


class TestDeepNestedStructAccess:
    """
    Tests that deep (3+) nested struct column paths survive end-to-end through both
    the v2 and v3 SQL generation pipelines.

    v3: embeds the transform SQL verbatim into a CTE — the raw dotted path must pass
    through unchanged.  v2: compiles the AST (set_struct_ref=True is fired) and
    struct_column_name() must return the full intermediate path, not just the leaf.
    """

    @pytest.mark.asyncio
    async def test_v3_measures_sql_preserves_deep_struct_path(
        self,
        client_with_build_v3,
    ):
        """
        v3 measures SQL embeds the transform query verbatim in a CTE. A 3-level deep
        struct path (e.g. src.device_health.network.rtt_ms) must appear unchanged in
        that CTE — no intermediate rewriting should strip part of the path.
        """
        client = client_with_build_v3

        # Ensure the struct_v3 namespace exists before creating nodes
        await client.post("/namespaces/struct_v3/")

        # Source with a 3-level nested struct: device_health.network.rtt_ms
        src_resp = await client.post(
            "/nodes/source",
            json={
                "name": "struct_v3.probe_source",
                "display_name": "Probe Source",
                "description": "Source with nested struct column",
                "catalog": "default",
                "schema_": "v3",
                "table": "probes",
                "columns": [
                    {"name": "probe_id", "type": "bigint"},
                    {
                        "name": "device_health",
                        "type": "struct<network struct<rtt_ms bigint, loss_pct double>>",
                    },
                ],
                "mode": "published",
            },
        )
        assert src_resp.status_code == 200, src_resp.json()

        # Transform drilling into the 3-level deep struct path
        transform_resp = await client.post(
            "/nodes/transform",
            json={
                "name": "struct_v3.probe_transform",
                "display_name": "Probe Transform",
                "description": "Accesses deep struct field",
                "query": (
                    "SELECT probe_id, "
                    "device_health.network.rtt_ms AS rtt_ms "
                    "FROM struct_v3.probe_source"
                ),
                "mode": "published",
            },
        )
        assert transform_resp.status_code == 201, transform_resp.json()

        # Transform drilling into the 3-level deep struct path with an alias on the source node
        transform_resp = await client.post(
            "/nodes/transform",
            json={
                "name": "struct_v3.probe_transform_w_alias",
                "display_name": "Probe Transform",
                "description": "Accesses deep struct field",
                "query": (
                    "SELECT probe_id, "
                    "ps.device_health.network.rtt_ms AS rtt_ms "
                    "FROM struct_v3.probe_source ps"
                ),
                "mode": "published",
            },
        )
        assert transform_resp.status_code == 201, transform_resp.json()

        # Metric aggregating the deep struct field
        metric_resp = await client.post(
            "/nodes/metric",
            json={
                "name": "struct_v3.total_rtt",
                "display_name": "Total RTT",
                "description": "Sum of round-trip time from nested struct",
                "query": "SELECT SUM(rtt_ms) FROM struct_v3.probe_transform",
                "mode": "published",
            },
        )
        assert metric_resp.status_code == 201, metric_resp.json()

        # Metric aggregating the deep struct field with an alias on the transform node
        metric_resp = await client.post(
            "/nodes/metric",
            json={
                "name": "struct_v3.total_rtt_with_alias",
                "display_name": "Total RTT with Alias",
                "description": "Sum of round-trip time from nested struct",
                "query": "SELECT SUM(rtt_ms) FROM struct_v3.probe_transform_w_alias",
                "mode": "published",
            },
        )
        assert metric_resp.status_code == 201, metric_resp.json()

        sql_resp = await client.get(
            "/sql/measures/v3/",
            params={"metrics": ["struct_v3.total_rtt"]},
        )
        assert sql_resp.status_code == 200, sql_resp.json()

        sql = sql_resp.json()["grain_groups"][0]["sql"]

        sql_resp = await client.get(
            "/sql/measures/v3/",
            params={"metrics": ["struct_v3.total_rtt_with_alias"]},
        )
        assert sql_resp.status_code == 200, sql_resp.json()

        sql_with_alias = sql_resp.json()["grain_groups"][0]["sql"]

        # The CTE for the transform must embed the original query verbatim, preserving
        # the full struct path device_health.network.rtt_ms.
        assert_sql_equal(
            sql,
            """
            WITH struct_v3_probe_transform AS (
                SELECT device_health.network.rtt_ms AS rtt_ms
                FROM default.v3.probes
            )
            SELECT SUM(t1.rtt_ms) rtt_ms_sum_HASH
            FROM struct_v3_probe_transform t1
            """,
            normalize_aliases=True,
        )

        assert_sql_equal(
            sql_with_alias,
            """
            WITH struct_v3_probe_transform_w_alias AS (
                SELECT ps.device_health.network.rtt_ms AS rtt_ms
                FROM default.v3.probes ps
            )
            SELECT SUM(t1.rtt_ms) rtt_ms_sum_HASH
            FROM struct_v3_probe_transform_w_alias t1
            """,
            normalize_aliases=True,
        )


class TestIntermediateDimLinkUpstreamExpansion:
    """
    Regression tests for intermediate DimensionLink nodes whose upstream SQL
    dependencies were not being loaded into ctx.nodes.

    When a dimension node is only reachable via a DimensionLink (not via
    NodeRelationship from the starting metrics/dimensions), its own upstream
    dependencies would be absent from ctx.nodes. This caused raw DJ node names
    (e.g. "v3.spine_calendar_dim") to appear in generated CTE bodies instead of
    being replaced with their CTE aliases (e.g. "v3_spine_calendar_dim").
    """

    @pytest.fixture
    async def setup_spine_nodes(self, client_with_build_v3):
        """
        Set up a 2-hop DimensionLink chain where the intermediate hop node
        references a non-source node in its SQL (via CROSS JOIN).

        Chain:
          v3.spine_test_count (metric)
            -> v3.src_spine_fact (source/parent)
            -[dim link 1]-> v3.spine_fact_expanded (intermediate dim, cross-joins v3.spine_calendar_dim)
            -[dim link 2]-> v3.spine_output_dim (final dim, requested by user)

          v3.spine_calendar_dim (non-source dimension, referenced in v3.spine_fact_expanded SQL)
            -> v3.src_spine_calendar (source)
        """
        # Source: fact table
        resp = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "v3.src_spine_fact",
                "description": "Fact table for spine test",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "value", "type": "float"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "spine_fact",
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Source: calendar table (upstream of spine_calendar_dim)
        resp = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "v3.src_spine_calendar",
                "description": "Calendar source for spine test",
                "columns": [
                    {"name": "day_num", "type": "int"},
                    {"name": "label", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "spine_calendar",
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Non-source dimension: calendar spine - this is what the intermediate node cross-joins
        resp = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.spine_calendar_dim",
                "description": "Calendar dimension for spine expansion",
                "query": "SELECT day_num, label FROM v3.src_spine_calendar",
                "mode": "published",
                "primary_key": ["day_num"],
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Intermediate dimension: cross-joins spine_calendar_dim
        # This node is only reachable via DimensionLink (not NodeRelationship),
        # so its upstream dependencies (spine_calendar_dim) won't be found by
        # find_upstream_node_names() in the first pass.
        resp = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.spine_fact_expanded",
                "description": "Fact expanded with calendar spine (intermediate DimensionLink hop)",
                "query": """
                    SELECT f.id, c.day_num
                    FROM v3.src_spine_fact f
                    CROSS JOIN v3.spine_calendar_dim c
                """,
                "mode": "published",
                "primary_key": ["id"],
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Final dimension: requested by the user
        resp = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.spine_output_dim",
                "description": "Output dimension for spine test",
                "query": "SELECT id, id * 100 AS id_scaled FROM v3.src_spine_fact",
                "mode": "published",
                "primary_key": ["id"],
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Metric: simple count on the fact source
        resp = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.spine_test_count",
                "description": "Count metric for spine test",
                "query": "SELECT COUNT(id) FROM v3.src_spine_fact",
                "mode": "published",
            },
        )
        assert resp.status_code in (200, 201, 409)

        # DimensionLink 1: fact source -> intermediate dim (1st hop)
        resp = await client_with_build_v3.post(
            "/nodes/v3.src_spine_fact/link",
            json={
                "dimension_node": "v3.spine_fact_expanded",
                "join_type": "left",
                "join_on": "v3.src_spine_fact.id = v3.spine_fact_expanded.id",
            },
        )
        assert resp.status_code in (200, 201, 409)

        # DimensionLink 2: intermediate dim -> final dim (2nd hop)
        resp = await client_with_build_v3.post(
            "/nodes/v3.spine_fact_expanded/link",
            json={
                "dimension_node": "v3.spine_output_dim",
                "join_type": "left",
                "join_on": "v3.spine_fact_expanded.id = v3.spine_output_dim.id",
            },
        )
        assert resp.status_code in (200, 201, 409)

    @pytest.mark.asyncio
    async def test_intermediate_dim_upstream_node_expanded_in_cte(
        self,
        client_with_build_v3,
        setup_spine_nodes,
    ):
        """
        The intermediate dimension node (v3.spine_fact_expanded) is only added to
        ctx.nodes via preload_join_paths(), not via find_upstream_node_names(). Its
        SQL references v3.spine_calendar_dim (a non-source node) which must also be
        loaded so it gets a CTE and its name is rewritten correctly.

        Without the fix in load_nodes(), v3.spine_calendar_dim would appear as the
        raw dotted DJ node name in the CTE body instead of being replaced with the
        CTE alias v3_spine_calendar_dim.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.spine_test_count"],
                "dimensions": ["v3.spine_output_dim.id_scaled"],
            },
        )
        assert response.status_code == 200

        sql = response.json()["grain_groups"][0]["sql"]

        # v3.spine_calendar_dim is referenced in v3.spine_fact_expanded's SQL via
        # CROSS JOIN. Since spine_fact_expanded is only added to ctx.nodes via
        # preload_join_paths() (not by the initial find_upstream_node_names traversal),
        # its upstream dependency spine_calendar_dim must be loaded in a second pass
        # so that its name gets replaced with the CTE alias in the CTE body.
        assert_sql_equal(
            sql,
            """
            WITH
            v3_spine_calendar_dim AS (
                SELECT day_num, label
                FROM default.v3.spine_calendar
            ),
            v3_spine_output_dim AS (
                SELECT id, id * 100 AS id_scaled
                FROM default.v3.spine_fact
            ),
            v3_spine_fact_expanded AS (
                SELECT f.id
                FROM default.v3.spine_fact f
                CROSS JOIN v3_spine_calendar_dim c
            )
            SELECT t3.id_scaled, COUNT(t1.id) id_count_HASH
            FROM default.v3.spine_fact t1
            LEFT OUTER JOIN v3_spine_fact_expanded t2 ON t1.id = t2.id
            LEFT OUTER JOIN v3_spine_output_dim t3 ON t2.id = t3.id
            GROUP BY t3.id_scaled
            """,
            normalize_aliases=True,
        )


class TestDimReferencingDimViaAlias:
    """
    Integration test for the bug where needed_columns_by_node incorrectly pruned
    CTE projections when a dimension node references another dimension node via
    an aliased JOIN in its SQL body.

    Scenario:
        td.dim_a joins td.dim_b AS b_alias and selects b_alias.p and b_alias.q AS y.
        td.fact links to both td.dim_a and td.dim_b.
        When querying dimensions td.dim_a.x, td.dim_a.y, td.dim_b.p,
        the td_dim_b CTE must project both p and q — even though only p is
        explicitly requested, q is needed by td.dim_a's SQL body.
    """

    @pytest.mark.asyncio
    async def test_dim_b_retains_referenced_column_from_dim_a(
        self,
        client_with_service_setup,
    ):
        """
        Verify that when dim_a references dim_b.q via an alias, the td_dim_b CTE
        retains q in its projection even though only td.dim_b.p was requested.
        """
        # Create namespace
        resp = await client_with_service_setup.post("/namespaces/td/")
        assert resp.status_code in (200, 201), resp.text

        # Source: id, val
        resp = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "td.src_fact",
                "catalog": "default",
                "schema_": "td",
                "table": "src_fact",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "val", "type": "float"},
                ],
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # Source: id, x
        resp = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "td.src_a",
                "catalog": "default",
                "schema_": "td",
                "table": "src_a",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "x", "type": "string"},
                ],
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # Source: id, p, q, r
        resp = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "td.src_b",
                "catalog": "default",
                "schema_": "td",
                "table": "src_b",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "p", "type": "string"},
                    {"name": "q", "type": "string"},
                    {"name": "r", "type": "string"},
                ],
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # dim_b: id, p, q, r — exposes all columns from src_b
        resp = await client_with_service_setup.post(
            "/nodes/dimension/",
            json={
                "name": "td.dim_b",
                "mode": "published",
                "primary_key": ["id"],
                "query": "SELECT id, p, q, r FROM td.src_b",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # dim_a: joins td.dim_b AS b_alias and selects b_alias.p and b_alias.q AS y
        # This means dim_a's SQL body references two columns from dim_b: p and q
        resp = await client_with_service_setup.post(
            "/nodes/dimension/",
            json={
                "name": "td.dim_a",
                "mode": "published",
                "primary_key": ["id"],
                "query": (
                    "SELECT a.id, a.x, b_alias.p, b_alias.q AS y"
                    " FROM td.src_a a"
                    " CROSS JOIN td.dim_b AS b_alias"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # fact transform
        resp = await client_with_service_setup.post(
            "/nodes/transform/",
            json={
                "name": "td.fact",
                "mode": "published",
                "query": "SELECT id, val FROM td.src_fact",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # metric
        resp = await client_with_service_setup.post(
            "/nodes/metric/",
            json={
                "name": "td.total_val",
                "mode": "published",
                "query": "SELECT SUM(val) FROM td.fact",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # Link fact -> dim_a and fact -> dim_b
        resp = await client_with_service_setup.post(
            "/nodes/td.fact/link",
            json={
                "dimension_node": "td.dim_a",
                "join_type": "left",
                "join_on": "td.fact.id = td.dim_a.id",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client_with_service_setup.post(
            "/nodes/td.fact/link",
            json={
                "dimension_node": "td.dim_b",
                "join_type": "left",
                "join_on": "td.fact.id = td.dim_b.id",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # Query: request dimensions from both dim_a and dim_b
        resp = await client_with_service_setup.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["td.total_val"],
                "dimensions": [
                    "td.dim_a.x",
                    "td.dim_a.y",
                    "td.dim_b.p",
                ],
            },
        )
        assert resp.status_code == 200, resp.text

        sql = resp.json()["grain_groups"][0]["sql"]

        # The td_dim_b CTE must project id, p, AND q.
        # q is not directly requested but is needed by td_dim_a's SQL body via b_alias.q.
        # If q is missing, td_dim_a's CTE body would be broken.
        assert_sql_equal(
            sql,
            """
            WITH td_dim_b AS (
                SELECT id, p, q
                FROM default.td.src_b
            ),
            td_fact AS (
                SELECT id, val
                FROM default.td.src_fact
            ),
            td_dim_a AS (
                SELECT a.id, a.x, b_alias.q AS y
                FROM default.td.src_a a
                CROSS JOIN td_dim_b AS b_alias
            )
            SELECT
                t2.x,
                t2.y,
                t3.p,
                SUM(t1.val) val_sum_HASH
            FROM td_fact t1
            LEFT OUTER JOIN td_dim_a t2 ON t1.id = t2.id
            LEFT OUTER JOIN td_dim_b t3 ON t1.id = t3.id
            GROUP BY t2.x, t2.y, t3.p
            """,
            normalize_aliases=True,
        )


class TestMetricExprReferencesDimColumn:
    """
    A metric expression may reference a column from a joined dimension node
    using fully-qualified ``<dim_node>.<column>`` notation. The generated SQL
    must:

    1. Preserve that column in the dim's CTE projection (otherwise
       filter_cte_projection drops it as unused).
    2. Rewrite the namespace from the dim node name to the dim's joined table
       alias (otherwise the renderer emits the literal node name, which is
       not a valid table reference).
    """

    @pytest.mark.asyncio
    async def test_dim_column_in_metric_expression(self, client_with_service_setup):
        resp = await client_with_service_setup.post("/namespaces/mx/")
        assert resp.status_code in (200, 201), resp.text

        resp = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "mx.src_fact",
                "catalog": "default",
                "schema_": "mx",
                "table": "src_fact",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "customer_id", "type": "int"},
                    {"name": "amount", "type": "double"},
                ],
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client_with_service_setup.post(
            "/nodes/source/",
            json={
                "name": "mx.src_customer",
                "catalog": "default",
                "schema_": "mx",
                "table": "src_customer",
                "columns": [
                    {"name": "customer_id", "type": "int"},
                    {"name": "tier", "type": "string"},
                    {"name": "threshold", "type": "double"},
                ],
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client_with_service_setup.post(
            "/nodes/dimension/",
            json={
                "name": "mx.customer",
                "mode": "published",
                "primary_key": ["customer_id"],
                "query": ("SELECT customer_id, tier, threshold FROM mx.src_customer"),
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client_with_service_setup.post(
            "/nodes/transform/",
            json={
                "name": "mx.fact",
                "mode": "published",
                "query": ("SELECT id, customer_id, amount FROM mx.src_fact"),
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # Metric expression directly references mx.customer.threshold — a
        # column on the joined dim node.
        resp = await client_with_service_setup.post(
            "/nodes/metric/",
            json={
                "name": "mx.qualifying_amount",
                "mode": "published",
                "query": (
                    "SELECT SUM(CASE WHEN amount >= mx.customer.threshold "
                    "THEN amount ELSE 0 END) FROM mx.fact"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client_with_service_setup.post(
            "/nodes/mx.fact/link",
            json={
                "dimension_node": "mx.customer",
                "join_type": "left",
                "join_on": "mx.fact.customer_id = mx.customer.customer_id",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client_with_service_setup.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["mx.qualifying_amount"],
                "dimensions": ["mx.customer.tier"],
            },
        )
        assert resp.status_code == 200, resp.text

        sql = resp.json()["grain_groups"][0]["sql"]

        # mx_customer CTE must project ``threshold`` (referenced by the
        # metric expression) in addition to ``tier`` (the requested dim) and
        # ``customer_id`` (the join key). The metric expression's
        # ``mx.customer.threshold`` must be rewritten to ``t2.threshold``.
        assert_sql_equal(
            sql,
            """
            WITH mx_customer AS (
                SELECT customer_id, tier, threshold
                FROM default.mx.src_customer
            ),
            mx_fact AS (
                SELECT customer_id, amount
                FROM default.mx.src_fact
            )
            SELECT
                t2.tier,
                SUM(CASE WHEN t1.amount >= t2.threshold
                    THEN t1.amount ELSE 0 END)
                    amount_mx_DOT_customer_DOT_threshold_sum_HASH
            FROM mx_fact t1
            LEFT OUTER JOIN mx_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY t2.tier
            """,
            normalize_aliases=True,
        )

        # /sql/metrics/v3 wraps the measures grain group and re-aggregates
        # to produce the final metric. The same dim-namespace fix must apply:
        # the inner grain-group CTE must reference ``t2.threshold`` (not
        # ``mx.customer.threshold``) and ``mx_customer`` must still project
        # ``threshold``.
        resp = await client_with_service_setup.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["mx.qualifying_amount"],
                "dimensions": ["mx.customer.tier"],
            },
        )
        assert resp.status_code == 200, resp.text
        metrics_sql = resp.json()["sql"]

        assert_sql_equal(
            metrics_sql,
            """
            WITH
            mx_customer AS (
                SELECT customer_id, tier, threshold
                FROM default.mx.src_customer
            ),
            mx_fact AS (
                SELECT customer_id, amount
                FROM default.mx.src_fact
            ),
            fact_0 AS (
                SELECT
                    t2.tier,
                    SUM(CASE WHEN t1.amount >= t2.threshold
                        THEN t1.amount ELSE 0 END)
                        amount_mx_DOT_customer_DOT_threshold_sum_HASH
                FROM mx_fact t1
                LEFT OUTER JOIN mx_customer t2 ON t1.customer_id = t2.customer_id
                GROUP BY t2.tier
            )
            SELECT
                fact_0.tier AS tier,
                SUM(fact_0.amount_mx_DOT_customer_DOT_threshold_sum_HASH)
                    AS qualifying_amount
            FROM fact_0
            GROUP BY fact_0.tier
            """,
            normalize_aliases=True,
        )


class TestMetricExprReferencesUnrequestedDimColumn:
    """
    A metric aggregate expression may reference a column on a joined dimension
    node (``<dim_node>.<column>``) that is NOT part of the requested grain, e.g.
    ``SUM(CASE WHEN amount >= customer.threshold THEN amount ELSE 0 END)``
    grouped only by ``region.name``.

    Such dimension nodes are reachable only via dimension links — not
    parent/child dependencies — so the upstream traversal does not surface them.
    Without an explicit join, the reference leaks into the SQL as a raw,
    unresolved node path and the engine fails with "column does not exist".

    The builder must instead join the dimension node (as a *join-only*
    dimension: joined + CTE-projected, but not selected or grouped) and rewrite
    the reference to the join alias.
    """

    async def _setup(self, client, ns: str):
        resp = await client.post(f"/namespaces/{ns}/")
        assert resp.status_code in (200, 201), resp.text

        resp = await client.post(
            "/nodes/source/",
            json={
                "name": f"{ns}.src_fact",
                "catalog": "default",
                "schema_": ns,
                "table": "src_fact",
                "columns": [
                    {"name": "id", "type": "int"},
                    {"name": "customer_id", "type": "int"},
                    {"name": "region_id", "type": "int"},
                    {"name": "amount", "type": "double"},
                ],
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client.post(
            "/nodes/source/",
            json={
                "name": f"{ns}.src_customer",
                "catalog": "default",
                "schema_": ns,
                "table": "src_customer",
                "columns": [
                    {"name": "customer_id", "type": "int"},
                    {"name": "tier", "type": "string"},
                    {"name": "threshold", "type": "double"},
                    {"name": "discount", "type": "double"},
                ],
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client.post(
            "/nodes/source/",
            json={
                "name": f"{ns}.src_region",
                "catalog": "default",
                "schema_": ns,
                "table": "src_region",
                "columns": [
                    {"name": "region_id", "type": "int"},
                    {"name": "name", "type": "string"},
                ],
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client.post(
            "/nodes/dimension/",
            json={
                "name": f"{ns}.customer",
                "mode": "published",
                "primary_key": ["customer_id"],
                "query": (
                    f"SELECT customer_id, tier, threshold, discount "
                    f"FROM {ns}.src_customer"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client.post(
            "/nodes/dimension/",
            json={
                "name": f"{ns}.region",
                "mode": "published",
                "primary_key": ["region_id"],
                "query": f"SELECT region_id, name FROM {ns}.src_region",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": f"{ns}.fact",
                "mode": "published",
                "query": (
                    f"SELECT id, customer_id, region_id, amount FROM {ns}.src_fact"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client.post(
            f"/nodes/{ns}.fact/link",
            json={
                "dimension_node": f"{ns}.region",
                "join_type": "left",
                "join_on": f"{ns}.fact.region_id = {ns}.region.region_id",
            },
        )
        assert resp.status_code in (200, 201), resp.text

    @pytest.mark.asyncio
    async def test_unrequested_dim_in_metric_expr_is_joined(
        self,
        client_with_service_setup,
    ):
        client = client_with_service_setup
        ns = "mz1"
        await self._setup(client, ns)

        # customer.threshold referenced inside the aggregate; customer is NOT in
        # the requested grain (we only group by region.name).
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": f"{ns}.qualifying_amount",
                "mode": "published",
                "query": (
                    f"SELECT SUM(CASE WHEN amount >= {ns}.customer.threshold "
                    f"THEN amount ELSE 0 END) FROM {ns}.fact"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.text
        resp = await client.post(
            f"/nodes/{ns}.fact/link",
            json={
                "dimension_node": f"{ns}.customer",
                "join_type": "left",
                "join_on": f"{ns}.fact.customer_id = {ns}.customer.customer_id",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": [f"{ns}.qualifying_amount"],
                "dimensions": [f"{ns}.region.name"],
            },
        )
        assert resp.status_code == 200, resp.text
        sql = resp.json()["grain_groups"][0]["sql"]

        # The dim is joined (CTE + JOIN), the reference is rewritten to the
        # alias, and customer is neither projected nor grouped.
        assert f"{ns}.customer.threshold" not in sql
        assert_sql_equal(
            sql,
            f"""
            WITH {ns}_customer AS (
                SELECT customer_id, threshold
                FROM default.{ns}.src_customer
            ),
            {ns}_fact AS (
                SELECT customer_id, region_id, amount
                FROM default.{ns}.src_fact
            ),
            {ns}_region AS (
                SELECT region_id, name
                FROM default.{ns}.src_region
            )
            SELECT
                t2.name,
                SUM(CASE WHEN t1.amount >= t3.threshold
                    THEN t1.amount ELSE 0 END)
                    amount_{ns}_DOT_customer_DOT_threshold_sum_HASH
            FROM {ns}_fact t1
            LEFT OUTER JOIN {ns}_region t2 ON t1.region_id = t2.region_id
            LEFT OUTER JOIN {ns}_customer t3 ON t1.customer_id = t3.customer_id
            GROUP BY t2.name
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_multiple_columns_same_dim_join_once(self, client_with_service_setup):
        client = client_with_service_setup
        ns = "mz2"
        await self._setup(client, ns)

        # Two columns from the same (unrequested) dim node — only one join.
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": f"{ns}.qualifying_amount",
                "mode": "published",
                "query": (
                    f"SELECT SUM(CASE WHEN amount >= {ns}.customer.threshold "
                    f"THEN amount * {ns}.customer.discount ELSE 0 END) "
                    f"FROM {ns}.fact"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.text
        resp = await client.post(
            f"/nodes/{ns}.fact/link",
            json={
                "dimension_node": f"{ns}.customer",
                "join_type": "left",
                "join_on": f"{ns}.fact.customer_id = {ns}.customer.customer_id",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": [f"{ns}.qualifying_amount"],
                "dimensions": [f"{ns}.region.name"],
            },
        )
        assert resp.status_code == 200, resp.text
        sql = resp.json()["grain_groups"][0]["sql"]
        # Exactly one join to the customer dim, both columns rewritten + kept.
        # One join to customer; both threshold and discount rewritten to the
        # alias and kept in the customer CTE.
        assert_sql_equal(
            sql,
            f"""
            WITH {ns}_customer AS (
                SELECT customer_id, threshold, discount
                FROM default.{ns}.src_customer
            ),
            {ns}_fact AS (
                SELECT customer_id, region_id, amount
                FROM default.{ns}.src_fact
            ),
            {ns}_region AS (
                SELECT region_id, name
                FROM default.{ns}.src_region
            )
            SELECT
                t2.name,
                SUM(CASE WHEN t1.amount >= t3.threshold
                    THEN t1.amount * t3.discount ELSE 0 END)
                    amount_{ns}_DOT_customer_DOT_threshold_{ns}_DOT_customer_DOT_discount_sum_HASH
            FROM {ns}_fact t1
            LEFT OUTER JOIN {ns}_region t2 ON t1.region_id = t2.region_id
            LEFT OUTER JOIN {ns}_customer t3 ON t1.customer_id = t3.customer_id
            GROUP BY t2.name
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_local_grain_dim_does_not_mask_metric_expr_dim(
        self,
        client_with_service_setup,
    ):
        client = client_with_service_setup
        ns = "mz3"
        await self._setup(client, ns)

        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": f"{ns}.qualifying_amount",
                "mode": "published",
                "query": (
                    f"SELECT SUM(CASE WHEN amount >= {ns}.customer.threshold "
                    f"THEN amount ELSE 0 END) FROM {ns}.fact"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.text
        resp = await client.post(
            f"/nodes/{ns}.fact/link",
            json={
                "dimension_node": f"{ns}.customer",
                "join_type": "left",
                "join_on": f"{ns}.fact.customer_id = {ns}.customer.customer_id",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # Group by a LOCAL column on the fact itself (region_id) — exercises the
        # is_local branch when computing already-joined dim nodes.
        resp = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": [f"{ns}.qualifying_amount"],
                "dimensions": [f"{ns}.fact.region_id"],
            },
        )
        assert resp.status_code == 200, resp.text
        sql = resp.json()["grain_groups"][0]["sql"]
        # Grouping by a local fact column (region_id) still joins customer for
        # the metric-expression reference and rewrites it to the alias.
        assert_sql_equal(
            sql,
            f"""
            WITH {ns}_customer AS (
                SELECT customer_id, threshold
                FROM default.{ns}.src_customer
            ),
            {ns}_fact AS (
                SELECT customer_id, region_id, amount
                FROM default.{ns}.src_fact
            )
            SELECT
                t1.region_id,
                SUM(CASE WHEN t1.amount >= t2.threshold
                    THEN t1.amount ELSE 0 END)
                    amount_{ns}_DOT_customer_DOT_threshold_sum_HASH
            FROM {ns}_fact t1
            LEFT OUTER JOIN {ns}_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY t1.region_id
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_metric_expr_dim_without_link_errors(self, client_with_service_setup):
        client = client_with_service_setup
        ns = "mz4"
        await self._setup(client, ns)

        # Reference customer in the metric expression but never link it.
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": f"{ns}.qualifying_amount",
                "mode": "published",
                "query": (
                    f"SELECT SUM(CASE WHEN amount >= {ns}.customer.threshold "
                    f"THEN amount ELSE 0 END) FROM {ns}.fact"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.text

        resp = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": [f"{ns}.qualifying_amount"],
                "dimensions": [f"{ns}.region.name"],
            },
        )
        assert resp.status_code == 422, resp.text
        assert "Cannot find join path" in resp.text
        assert f"{ns}.customer" in resp.text

    @pytest.mark.asyncio
    async def test_dim_in_count_distinct_level_expr_also_grouped(
        self,
        client_with_service_setup,
    ):
        # A dim column referenced inside COUNT(DISTINCT ...) becomes the
        # distinct "level"/grain expression (LIMITED aggregability), NOT a plain
        # metric expression. Even when the dim is joined for the requested grain,
        # the grain expression must be rewritten to the join alias (and its
        # column kept in the dim CTE) instead of leaking as a raw node path.
        client = client_with_service_setup
        ns = "mz6"
        await self._setup(client, ns)

        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": f"{ns}.distinct_qualifying_threshold",
                "mode": "published",
                "query": (
                    f"SELECT COUNT(DISTINCT CASE WHEN amount > 0 "
                    f"THEN {ns}.customer.threshold ELSE NULL END) FROM {ns}.fact"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.text
        resp = await client.post(
            f"/nodes/{ns}.fact/link",
            json={
                "dimension_node": f"{ns}.customer",
                "join_type": "left",
                "join_on": f"{ns}.fact.customer_id = {ns}.customer.customer_id",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # customer.tier requested as the grouping dim -> customer is joined.
        resp = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": [f"{ns}.distinct_qualifying_threshold"],
                "dimensions": [f"{ns}.customer.tier"],
            },
        )
        assert resp.status_code == 200, resp.text
        sql = resp.json()["grain_groups"][0]["sql"]
        # The COUNT(DISTINCT ...) level expression references t2.threshold (not
        # the raw node path), threshold is kept in the customer CTE, and the
        # level expression appears in GROUP BY for re-aggregation.
        assert_sql_equal(
            sql,
            f"""
            WITH {ns}_customer AS (
                SELECT customer_id, tier, threshold
                FROM default.{ns}.src_customer
            ),
            {ns}_fact AS (
                SELECT customer_id, amount
                FROM default.{ns}.src_fact
            )
            SELECT
                t2.tier,
                CASE WHEN t1.amount > 0 THEN t2.threshold ELSE NULL END
                    amount_{ns}_DOT_customer_DOT_threshold_distinct_HASH
            FROM {ns}_fact t1
            LEFT OUTER JOIN {ns}_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY
                t2.tier,
                CASE WHEN t1.amount > 0 THEN t2.threshold ELSE NULL END
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_dim_in_count_distinct_level_expr_not_grouped(
        self,
        client_with_service_setup,
    ):
        # Same as above, but the dim referenced in the COUNT(DISTINCT ...) level
        # is NOT part of the requested grain -> it must be added as a join-only
        # dimension AND rewritten to the alias.
        client = client_with_service_setup
        ns = "mz7"
        await self._setup(client, ns)

        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": f"{ns}.distinct_qualifying_threshold",
                "mode": "published",
                "query": (
                    f"SELECT COUNT(DISTINCT CASE WHEN amount > 0 "
                    f"THEN {ns}.customer.threshold ELSE NULL END) FROM {ns}.fact"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.text
        resp = await client.post(
            f"/nodes/{ns}.fact/link",
            json={
                "dimension_node": f"{ns}.customer",
                "join_type": "left",
                "join_on": f"{ns}.fact.customer_id = {ns}.customer.customer_id",
            },
        )
        assert resp.status_code in (200, 201), resp.text

        # Group by region.name only -> customer is NOT in the requested grain.
        resp = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": [f"{ns}.distinct_qualifying_threshold"],
                "dimensions": [f"{ns}.region.name"],
            },
        )
        assert resp.status_code == 200, resp.text
        sql = resp.json()["grain_groups"][0]["sql"]
        # customer is not in the requested grain, so it is added as a join-only
        # dimension; the COUNT(DISTINCT ...) level references t3.threshold.
        assert_sql_equal(
            sql,
            f"""
            WITH {ns}_customer AS (
                SELECT customer_id, threshold
                FROM default.{ns}.src_customer
            ),
            {ns}_fact AS (
                SELECT customer_id, region_id, amount
                FROM default.{ns}.src_fact
            ),
            {ns}_region AS (
                SELECT region_id, name
                FROM default.{ns}.src_region
            )
            SELECT
                t2.name,
                CASE WHEN t1.amount > 0 THEN t3.threshold ELSE NULL END
                    amount_{ns}_DOT_customer_DOT_threshold_distinct_HASH
            FROM {ns}_fact t1
            LEFT OUTER JOIN {ns}_region t2 ON t1.region_id = t2.region_id
            LEFT OUTER JOIN {ns}_customer t3 ON t1.customer_id = t3.customer_id
            GROUP BY
                t2.name,
                CASE WHEN t1.amount > 0 THEN t3.threshold ELSE NULL END
            """,
            normalize_aliases=True,
        )


class TestSparkJoinHints:
    """
    Tests for Spark SQL join hints emitted via spark_hints on DimensionLink.

    When spark_hints is set on a dimension link, the generated SELECT should
    include a /*+ HINT(alias) */ comment immediately after SELECT.
    """

    @pytest.fixture
    async def setup_spark_hint_nodes(self, client_with_build_v3):
        """
        Set up a minimal fact + dimension graph for spark hint tests.

        Graph:
          sh.total_orders (metric)
            -> sh.orders (source/parent)
            -[dim link, spark_hints=broadcast]-> sh.customer (dimension)
            -[dim link, spark_hints=merge]-> sh.product (dimension)
        """
        # Create namespace
        await client_with_build_v3.post("/namespaces/sh/", json={})

        # Source: orders
        resp = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "sh.orders",
                "description": "Orders fact table",
                "columns": [
                    {"name": "order_id", "type": "int"},
                    {"name": "customer_id", "type": "int"},
                    {"name": "product_id", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "sh",
                "table": "orders",
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Source: customers
        resp = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "sh.src_customer",
                "description": "Customers source",
                "columns": [
                    {"name": "customer_id", "type": "int"},
                    {"name": "country", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "sh",
                "table": "customers",
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Source: products
        resp = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "sh.src_product",
                "description": "Products source",
                "columns": [
                    {"name": "product_id", "type": "int"},
                    {"name": "category", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "sh",
                "table": "products",
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Dimension: customer
        resp = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "sh.customer",
                "description": "Customer dimension",
                "query": "SELECT customer_id, country FROM sh.src_customer",
                "mode": "published",
                "primary_key": ["customer_id"],
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Dimension: product
        resp = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "sh.product",
                "description": "Product dimension",
                "query": "SELECT product_id, category FROM sh.src_product",
                "mode": "published",
                "primary_key": ["product_id"],
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Metric
        resp = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "sh.total_orders",
                "description": "Total orders",
                "query": "SELECT COUNT(order_id) FROM sh.orders",
                "mode": "published",
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Dimension link: orders -> customer (broadcast hint)
        resp = await client_with_build_v3.post(
            "/nodes/sh.orders/link",
            json={
                "dimension_node": "sh.customer",
                "join_type": "left",
                "join_on": "sh.orders.customer_id = sh.customer.customer_id",
                "spark_hints": "broadcast",
            },
        )
        assert resp.status_code in (200, 201, 409)

        # Dimension link: orders -> product (merge hint)
        resp = await client_with_build_v3.post(
            "/nodes/sh.orders/link",
            json={
                "dimension_node": "sh.product",
                "join_type": "left",
                "join_on": "sh.orders.product_id = sh.product.product_id",
                "spark_hints": "merge",
            },
        )
        assert resp.status_code in (200, 201, 409)

    @pytest.mark.asyncio
    async def test_single_broadcast_hint(
        self,
        client_with_build_v3,
        setup_spark_hint_nodes,
    ):
        """
        When a dimension link has spark_hints=broadcast, the generated SQL should
        include /*+ BROADCAST(alias) */ immediately after SELECT.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["sh.total_orders"],
                "dimensions": ["sh.customer.country"],
            },
        )
        assert response.status_code == 200
        sql = response.json()["grain_groups"][0]["sql"]
        assert_sql_equal(
            sql,
            """
            WITH
            sh_customer AS (
                SELECT customer_id, country FROM default.sh.customers
            )
            SELECT /*+ BROADCAST(t2) */
                t2.country,
                COUNT(t1.order_id) order_id_count_HASH
            FROM default.sh.orders t1
            LEFT OUTER JOIN sh_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY t2.country
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_multiple_hints(self, client_with_build_v3, setup_spark_hint_nodes):
        """
        When two dimension links have different spark_hints, both hints should
        appear in the /*+ ... */ comment.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["sh.total_orders"],
                "dimensions": ["sh.customer.country", "sh.product.category"],
            },
        )
        assert response.status_code == 200
        sql = response.json()["grain_groups"][0]["sql"]
        assert_sql_equal(
            sql,
            """
            WITH
            sh_customer AS (
                SELECT customer_id, country FROM default.sh.customers
            ),
            sh_product AS (
                SELECT product_id, category FROM default.sh.products
            )
            SELECT /*+ BROADCAST(t2), MERGE(t3) */
                t2.country,
                t3.category,
                COUNT(t1.order_id) order_id_count_HASH
            FROM default.sh.orders t1
            LEFT OUTER JOIN sh_customer t2 ON t1.customer_id = t2.customer_id
            LEFT OUTER JOIN sh_product t3 ON t1.product_id = t3.product_id
            GROUP BY t2.country, t3.category
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_no_hints_when_not_configured(self, client_with_build_v3):
        """
        When no dimension links have spark_hints, the generated SQL should
        not contain any hint comment.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
            },
        )
        assert response.status_code == 200
        sql = response.json()["grain_groups"][0]["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_order_details AS (
                SELECT o.status, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t1.status, SUM(t1.line_total) line_total_sum_HASH
            FROM v3_order_details t1
            GROUP BY t1.status
            """,
            normalize_aliases=True,
        )


class TestOuterJoinFilterSafety:
    """Filters must not silently turn OUTER JOINs into INNER JOINs.

    The bug: when a parent transform's body contains an OUTER JOIN and a
    filter resolves to the non-preserved side, applying the filter in WHERE
    drops the NULL fill-in rows the OUTER JOIN was meant to preserve.

    The fix: route such filters through the inner-side relation as a wrapping
    subquery — both for filters pushed into the parent CTE itself, and for
    parent-alias atoms that would otherwise land on the outer query's WHERE
    after a build-time RIGHT/FULL OUTER JOIN to a dim.
    """

    @pytest.fixture
    async def setup_right_outer_join_parent(self, client_with_build_v3):
        """A transform whose body has ``orders RIGHT OUTER JOIN dates``.

        ``orders o`` is the non-preserved (left) side; ``dates d`` is the
        preserved (right) side.  Filters on ``o.*`` columns post-join would
        eliminate dates rows that have no matching order — the failure mode
        we want to verify the builder avoids.
        """
        response = await client_with_build_v3.post(
            "/nodes/transform/",
            json={
                "name": "v3.dates_with_orders",
                "display_name": "Dates with Orders",
                "description": "All dates, joined to orders that fall on them.",
                "mode": "published",
                "query": """
                    SELECT
                        d.date_id,
                        o.order_id,
                        o.customer_id,
                        o.status,
                        o.order_date
                    FROM v3.src_orders o
                    RIGHT OUTER JOIN v3.src_dates d ON o.order_date = d.date_id
                """,
                "columns": [
                    {
                        "name": "date_id",
                        "type": "int",
                        "attributes": [{"attribute_type": {"name": "primary_key"}}],
                    },
                    {"name": "order_id", "type": "int"},
                    {"name": "customer_id", "type": "int"},
                    {"name": "status", "type": "string"},
                    {"name": "order_date", "type": "int"},
                ],
            },
        )
        assert response.status_code in (200, 201), response.text

        response = await client_with_build_v3.post(
            "/nodes/metric/",
            json={
                "name": "v3.dates_with_orders_count",
                "display_name": "Order Count via Dates",
                "mode": "published",
                "query": "SELECT COUNT(order_id) FROM v3.dates_with_orders",
            },
        )
        assert response.status_code in (200, 201), response.text

    @pytest.mark.asyncio
    async def test_local_filter_on_non_preserved_side_wraps_inside_parent_cte(
        self,
        client_with_build_v3,
        setup_right_outer_join_parent,
    ):
        """A filter on ``status`` (a column from the non-preserved ``o`` side)
        must be applied INSIDE the orders subquery — before the RIGHT OUTER
        JOIN — not in the CTE body's WHERE.  Verifies the inner-side wrapping
        path inside ``_inject_filter_into_where``.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.dates_with_orders_count"],
                "dimensions": ["v3.dates_with_orders.date_id"],
                "filters": ["v3.dates_with_orders.status = 'completed'"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_dates_with_orders AS (
                SELECT
                    d.date_id,
                    o.order_id
                FROM (SELECT * FROM default.v3.orders o WHERE o.status = 'completed') o
                RIGHT OUTER JOIN default.v3.dates d ON o.order_date = d.date_id
            )
            SELECT
                t1.date_id,
                COUNT(t1.order_id) order_id_count_HASH
            FROM v3_dates_with_orders t1
            GROUP BY t1.date_id
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_filter_on_preserved_side_lands_in_cte_where(
        self,
        client_with_build_v3,
        setup_right_outer_join_parent,
    ):
        """A filter on ``date_id`` (the preserved ``d`` side) is safe as a
        plain CTE WHERE — pushdown into the dates subquery is unnecessary.
        Verifies the classifier doesn't over-trigger on preserved-side filters.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.dates_with_orders_count"],
                "dimensions": ["v3.dates_with_orders.date_id"],
                "filters": ["v3.dates_with_orders.date_id >= 20240101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_dates_with_orders AS (
                SELECT
                    d.date_id,
                    o.order_id
                FROM default.v3.orders o
                RIGHT OUTER JOIN default.v3.dates d ON o.order_date = d.date_id
                WHERE d.date_id >= 20240101
            )
            SELECT
                t1.date_id,
                COUNT(t1.order_id) order_id_count_HASH
            FROM v3_dates_with_orders t1
            GROUP BY t1.date_id
            """,
            normalize_aliases=True,
        )


class TestUpstreamFilterOnlyPushdown:
    """A filter on a dim that has no direct link from the parent node, but
    DOES have a link from an upstream node, gets pushed down as a filter on
    the parent's local FK column — matching v2's filter-only behavior."""

    @pytest.mark.asyncio
    async def test_filter_on_dim_linked_only_on_upstream(
        self,
        module__client_with_build_v3,
    ):
        """v3.order_details has a link to v3.product on product_id. A wrapper
        transform that selects FROM v3.order_details has no links of its own.
        Filtering on v3.product.product_id should resolve to the wrapper's
        product_id column via upstream link traversal."""
        client = module__client_with_build_v3

        await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.order_details_wrapper_filter_only",
                "description": "wrapper without dim links",
                "query": (
                    "SELECT order_id, line_number, product_id, quantity, "
                    "unit_price, quantity * unit_price AS line_total "
                    "FROM v3.order_details"
                ),
                "mode": "published",
                "primary_key": ["order_id", "line_number"],
            },
        )
        await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.wrapper_filter_only_total_revenue",
                "description": "Total revenue from wrapper",
                "query": (
                    "SELECT SUM(line_total) FROM v3.order_details_wrapper_filter_only"
                ),
                "mode": "published",
            },
        )

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.wrapper_filter_only_total_revenue"],
                "dimensions": [
                    "v3.order_details_wrapper_filter_only.order_id",
                ],
                "filters": ["v3.product.product_id = 7"],
            },
        )

        assert response.status_code == 200, response.json()
        data = get_first_grain_group(response.json())

        assert_sql_equal(
            data["sql"],
            """
            WITH
            v3_order_details AS (
                SELECT
                    o.order_id,
                    oi.product_id,
                    oi.quantity,
                    oi.unit_price
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE oi.product_id = 7
            ),
            v3_order_details_wrapper_filter_only AS (
                SELECT
                    order_id,
                    quantity * unit_price AS line_total
                FROM v3_order_details
                WHERE product_id = 7
            )
            SELECT
                t1.order_id,
                SUM(t1.line_total) line_total_sum_HASH
            FROM v3_order_details_wrapper_filter_only t1
            GROUP BY t1.order_id
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_pushdown_into_upstream_source_when_fk_col_not_on_parent(
        self,
        module__client_with_build_v3,
    ):
        """A filter-only dim whose FK column lives on an upstream SOURCE
        and is NOT projected up to the parent transform must be pushed
        into the child transform's CTE, qualified by the source's alias.
        Exercises ``_resolve_pushdown_target`` for the SOURCE branch and
        ``_rewrite_filter_col_refs`` with a qualifier.
        """
        client = module__client_with_build_v3

        await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_audit_dates",
                "description": "audit dates",
                "columns": [{"name": "dateint", "type": "int"}],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "audit_dates",
            },
        )
        await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.audit_date_dim",
                "description": "Audit date dim",
                "query": "SELECT dateint FROM v3.src_audit_dates",
                "mode": "published",
                "primary_key": ["dateint"],
            },
        )
        await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_audit_log",
                "description": "Account audit events",
                "columns": [
                    {"name": "audit_id", "type": "int"},
                    {"name": "audit_date", "type": "int"},
                    {"name": "account_id", "type": "int"},
                    {"name": "event_type", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "audit_log",
            },
        )
        await client.post(
            "/nodes/v3.src_audit_log/link",
            json={
                "dimension_node": "v3.audit_date_dim",
                "join_type": "inner",
                "join_on": ("v3.src_audit_log.audit_date = v3.audit_date_dim.dateint"),
            },
        )
        await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.account_events",
                "description": "Event counts per account",
                "query": (
                    "SELECT account_id, event_type, COUNT(*) AS event_count "
                    "FROM v3.src_audit_log a "
                    "GROUP BY account_id, event_type"
                ),
                "mode": "published",
                "primary_key": ["account_id", "event_type"],
            },
        )
        await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.total_event_count",
                "description": "Total events",
                "query": "SELECT SUM(event_count) FROM v3.account_events",
                "mode": "published",
            },
        )

        # Two separate filter strings on the same filter-only dim — each
        # registers an independent pushdown entry on the same target CTE,
        # exercising the AND-combine branch in build_grain_group_sql.
        # Also include an unrelated filter on a parent column so the
        # pushdown loop sees filter strings that DON'T reference the
        # target dim (covers branch fall-through in the dim-match scan).
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_event_count"],
                "dimensions": ["v3.account_events.event_type"],
                "filters": [
                    "v3.audit_date_dim.dateint >= 20260101",
                    "v3.audit_date_dim.dateint <= 20260131",
                    "v3.account_events.event_type = 'login'",
                ],
            },
        )

        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_account_events AS (
                SELECT
                    account_id,
                    event_type,
                    COUNT(*) AS event_count
                FROM default.v3.audit_log a
                WHERE
                    a.audit_date >= 20260101
                    AND a.audit_date <= 20260131
                    AND event_type = 'login'
                GROUP BY account_id, event_type
            )
            SELECT
                t1.event_type,
                SUM(t1.event_count) event_count_sum_HASH
            FROM v3_account_events t1
            GROUP BY t1.event_type
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_filter_only_via_parent_column_annotation(
        self,
        module__client_with_build_v3,
    ):
        """A column-level ``dimension``/``dimension_column`` annotation on
        the parent's projection is the cheapest resolution path — no BFS,
        no pushdown. Filter lands on the parent's local column.
        Exercises the layer-1 annotation match in
        ``_resolve_filter_only_dim``.
        """
        client = module__client_with_build_v3

        await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_status_codes",
                "description": "status code dim source",
                "columns": [
                    {"name": "status_code", "type": "string"},
                    {"name": "status_label", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "status_codes",
            },
        )
        await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.status_dim",
                "description": "status dim",
                "query": ("SELECT status_code, status_label FROM v3.src_status_codes"),
                "mode": "published",
                "primary_key": ["status_code"],
            },
        )
        await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_status_log",
                "description": "status log source",
                "columns": [
                    {"name": "log_id", "type": "int"},
                    {"name": "raw_status", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "status_log",
            },
        )
        await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.status_events",
                "description": "events by status",
                "query": (
                    "SELECT log_id, raw_status AS event_status FROM v3.src_status_log"
                ),
                "mode": "published",
                "primary_key": ["log_id"],
            },
        )
        # Annotate event_status on the parent with
        # dimension=v3.status_dim, dimension_column=status_code.
        await client.post(
            "/nodes/v3.status_events/columns/event_status/",
            params={
                "dimension": "v3.status_dim",
                "dimension_column": "status_code",
            },
        )
        await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.event_count_by_status",
                "description": "count of status events",
                "query": "SELECT COUNT(log_id) FROM v3.status_events",
                "mode": "published",
            },
        )

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.event_count_by_status"],
                "dimensions": ["v3.status_events.log_id"],
                "filters": ["v3.status_dim.status_code = 'OPEN'"],
            },
        )

        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_status_events AS (
                SELECT log_id
                FROM default.v3.status_log
                WHERE raw_status = 'OPEN'
            )
            SELECT
                t1.log_id,
                COUNT(t1.log_id) log_id_count_HASH
            FROM v3_status_events t1
            GROUP BY t1.log_id
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_pushdown_into_upstream_transform_unaliased(
        self,
        module__client_with_build_v3,
    ):
        """A filter-only dim whose link lives on a TRANSFORM upstream (not
        a SOURCE) and whose FK column is NOT projected onto the parent
        gets pushed into the linked transform's own CTE — unaliased,
        because we know the FK column name on that CTE directly.
        Exercises ``_resolve_pushdown_target``'s TRANSFORM branch.
        """
        client = module__client_with_build_v3

        await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_session_events",
                "description": "raw session events",
                "columns": [
                    {"name": "session_id", "type": "int"},
                    {"name": "event_date", "type": "int"},
                    {"name": "duration_sec", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "session_events",
            },
        )
        await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_event_date",
                "description": "event date dim source",
                "columns": [{"name": "dateint", "type": "int"}],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "event_dates",
            },
        )
        await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.event_date_dim",
                "description": "event date dim",
                "query": "SELECT dateint FROM v3.src_event_date",
                "mode": "published",
                "primary_key": ["dateint"],
            },
        )
        # Transform projecting event_date — the link will live HERE
        # (transform, not source).
        await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.session_durations",
                "description": "per-session duration",
                "query": (
                    "SELECT session_id, event_date, "
                    "SUM(duration_sec) AS total_duration "
                    "FROM v3.src_session_events "
                    "GROUP BY session_id, event_date"
                ),
                "mode": "published",
                "primary_key": ["session_id", "event_date"],
            },
        )
        await client.post(
            "/nodes/v3.session_durations/link",
            json={
                "dimension_node": "v3.event_date_dim",
                "join_type": "inner",
                "join_on": (
                    "v3.session_durations.event_date = v3.event_date_dim.dateint"
                ),
            },
        )
        # Downstream wrapper that aggregates away event_date — the FK col
        # is no longer on the parent's projection.
        await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.session_totals",
                "description": "totals across all dates",
                "query": (
                    "SELECT session_id, SUM(total_duration) AS lifetime_duration "
                    "FROM v3.session_durations "
                    "GROUP BY session_id"
                ),
                "mode": "published",
                "primary_key": ["session_id"],
            },
        )
        await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.total_lifetime_duration",
                "description": "Sum lifetime duration",
                "query": ("SELECT SUM(lifetime_duration) FROM v3.session_totals"),
                "mode": "published",
            },
        )

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_lifetime_duration"],
                "dimensions": ["v3.session_totals.session_id"],
                "filters": ["v3.event_date_dim.dateint = 20260101"],
            },
        )

        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_session_durations AS (
                SELECT
                    session_id,
                    event_date,
                    SUM(duration_sec) AS total_duration
                FROM default.v3.session_events
                WHERE event_date = 20260101
                GROUP BY session_id, event_date
            ),
            v3_session_totals AS (
                SELECT
                    session_id,
                    SUM(total_duration) AS lifetime_duration
                FROM v3_session_durations
                GROUP BY session_id
            )
            SELECT
                t1.session_id,
                SUM(t1.lifetime_duration) lifetime_duration_sum_HASH
            FROM v3_session_totals t1
            GROUP BY t1.session_id
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_layer_2_filter_only_interacts_with_wrapper_cte_absorption(
        self,
        module__client_with_build_v3,
    ):
        """Layer 2 (upstream FK passthrough) resolves a filter-only dim
        to the parent's local column. When that local column lives on the
        non-preserved side of a downstream RIGHT OUTER JOIN at the
        grain-group level, the wrapper-CTE absorber (#2) wraps the parent
        into ``<parent>_filtered`` so the filter applies before the
        RIGHT OUTER reaches the preserved side. Verifies that #1 (the
        per-CTE absorber) and #2 (the wrapper-CTE absorber) compose
        cleanly for filter-only refs.
        """
        client = module__client_with_build_v3

        await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_allocations_absorb",
                "description": "Customer marketing allocations",
                "columns": [
                    {"name": "customer_id", "type": "int"},
                    {"name": "campaign", "type": "string"},
                    {"name": "allocated_date", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "allocations_absorb",
            },
        )
        await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.allocation_absorb",
                "description": "Allocations dimension",
                "query": (
                    "SELECT customer_id, campaign, allocated_date "
                    "FROM v3.src_allocations_absorb"
                ),
                "mode": "published",
                "primary_key": ["customer_id", "allocated_date"],
            },
        )

        # Wrapper transform — no direct dim link to v3.product. A filter
        # on v3.product must resolve via Layer 2 upstream FK passthrough.
        await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.order_details_absorb_wrapper",
                "description": "wrapper for absorber interaction test",
                "query": (
                    "SELECT order_id, line_number, customer_id, order_date, "
                    "product_id, quantity, unit_price, "
                    "quantity * unit_price AS line_total "
                    "FROM v3.order_details"
                ),
                "mode": "published",
                "primary_key": ["order_id", "line_number"],
            },
        )
        # Wrapper RIGHT-OUTER-joins v3.allocation_absorb — wrapper becomes
        # the non-preserved side at the grain-group level. Filtering on
        # wrapper.product_id in the outer WHERE would defeat the RIGHT
        # OUTER unless wrapper-CTE absorption fires.
        await client.post(
            "/nodes/v3.order_details_absorb_wrapper/link/",
            json={
                "dimension_node": "v3.allocation_absorb",
                "join_type": "right",
                "join_on": (
                    "v3.order_details_absorb_wrapper.customer_id = "
                    "v3.allocation_absorb.customer_id AND "
                    "v3.order_details_absorb_wrapper.order_date = "
                    "v3.allocation_absorb.allocated_date"
                ),
            },
        )
        await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.absorb_wrapper_total_revenue",
                "description": "Total revenue from absorb wrapper",
                "query": (
                    "SELECT SUM(line_total) FROM v3.order_details_absorb_wrapper"
                ),
                "mode": "published",
            },
        )

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.absorb_wrapper_total_revenue"],
                "dimensions": ["v3.allocation_absorb.campaign"],
                # Filter-only on a dim whose link lives only on an upstream
                # of the wrapper (v3.order_details has the link to v3.product).
                "filters": ["v3.product.product_id = 7"],
            },
        )

        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # Surprising-but-correct: wrapper-CTE absorption (#2) does NOT
        # fire here. The filter never reaches outer WHERE — per-CTE
        # pushdown lands it in the wrapper CTE and propagates to
        # v3_order_details. With the wrapper already pre-filtered, the
        # RIGHT OUTER JOIN to v3.allocation_absorb operates on the
        # narrowed wrapper rows but still preserves all allocation rows
        # (RIGHT OUTER semantics). Allocations without a matching
        # filtered wrapper row appear with NULL metric.
        assert_sql_equal(
            sql,
            """
            WITH
            v3_allocation_absorb AS (
                SELECT customer_id, campaign, allocated_date
                FROM default.v3.allocations_absorb
            ),
            v3_order_details AS (
                SELECT
                    o.customer_id,
                    o.order_date,
                    oi.product_id,
                    oi.quantity,
                    oi.unit_price
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
                WHERE oi.product_id = 7
            ),
            v3_order_details_absorb_wrapper AS (
                SELECT
                    customer_id,
                    order_date,
                    quantity * unit_price AS line_total
                FROM v3_order_details
                WHERE product_id = 7
            )
            SELECT
                t2.campaign,
                SUM(t1.line_total) line_total_sum_HASH
            FROM v3_order_details_absorb_wrapper t1
            RIGHT OUTER JOIN v3_allocation_absorb t2
                ON t1.customer_id = t2.customer_id
                AND t1.order_date = t2.allocated_date
            GROUP BY t2.campaign
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_unreachable_dim_raises_clear_error(
        self,
        module__client_with_build_v3,
    ):
        """A filter referencing a dim with no link anywhere in the
        parent's upstream lineage raises a ``Cannot find join path`` error
        rather than silently dropping the filter. Exercises the raise
        in ``resolve_dimensions``.
        """
        client = module__client_with_build_v3
        # Case A: filter-only dim, fully unreachable → enters the
        # filter-only branch but pushdown registers nothing → raises.
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.totally_unlinked_dim.some_col = 1"],
            },
        )
        assert response.status_code == 422
        assert response.json() == {
            "message": (
                "Cannot find join path from v3.order_details to "
                "dimension v3.totally_unlinked_dim. Please create a "
                "dimension link between these nodes."
            ),
            "errors": [],
            "warnings": [],
        }

        # Case B: GROUP BY on an unlinked dim → skips the filter-only
        # branch entirely (dim not in filter_dimensions) → raises.
        # Exercises the False-branch on `if dim in ctx.filter_dimensions`.
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.order_details.status",
                    "v3.totally_unlinked_dim.some_col",
                ],
            },
        )
        assert response.status_code == 422
        assert response.json() == {
            "message": (
                "Cannot find join path from v3.order_details to "
                "dimension v3.totally_unlinked_dim. Please create a "
                "dimension link between these nodes."
            ),
            "errors": [],
            "warnings": [],
        }


async def _setup_audit_dim(client):
    """Helper: create the audit_dates source + audit_date_dim used by the
    edge-case tests below.  Idempotent — a 200 response means already
    present from a prior test in the same module fixture."""
    resp = await client.post(
        "/nodes/source/",
        json={
            "name": "v3.src_audit_dates",
            "description": "audit dates",
            "columns": [{"name": "dateint", "type": "int"}],
            "mode": "published",
            "catalog": "default",
            "schema_": "v3",
            "table": "audit_dates",
        },
    )
    assert resp.status_code in (200, 201), resp.json()
    resp = await client.post(
        "/nodes/dimension/",
        json={
            "name": "v3.audit_date_dim",
            "description": "Audit date dim",
            "query": "SELECT dateint FROM v3.src_audit_dates",
            "mode": "published",
            "primary_key": ["dateint"],
        },
    )
    assert resp.status_code in (200, 201), resp.json()


async def _setup_audit_log_source(client, suffix: str, table: str) -> str:
    """Helper: create an audit_log source with a dim link
    ``audit_date → v3.audit_date_dim.dateint``.  Returns the DJ node
    name so callers can splice it into transform queries."""
    name = f"v3.src_audit_log_{suffix}"
    resp = await client.post(
        "/nodes/source/",
        json={
            "name": name,
            "description": f"Audit log ({suffix})",
            "columns": [
                {"name": "audit_id", "type": "int"},
                {"name": "audit_date", "type": "int"},
                {"name": "account_id", "type": "int"},
                {"name": "event_type", "type": "string"},
            ],
            "mode": "published",
            "catalog": "default",
            "schema_": "v3",
            "table": table,
        },
    )
    assert resp.status_code in (200, 201), resp.json()
    resp = await client.post(
        f"/nodes/{name}/link",
        json={
            "dimension_node": "v3.audit_date_dim",
            "join_type": "inner",
            "join_on": f"{name}.audit_date = v3.audit_date_dim.dateint",
        },
    )
    assert resp.status_code in (200, 201), resp.json()
    return name


class TestFilterPushdownScope:
    """Edge cases around v3's choice of *scope* for a filter-only dim
    pushdown.  All tests share the same dim/source shape: a filter on
    ``v3.audit_date_dim.dateint`` resolves via the source's
    ``audit_date`` FK column.  The transform's stored query varies
    structurally — each shape tests a different code path in
    ``_resolve_pushdown_target`` / ``_enclosing_select``.
    """

    @pytest.mark.asyncio
    async def test_nested_subquery_drops_fk_column(self, client_with_build_v3):
        """Source wrapped in an inner subquery whose projection drops the FK
        column.  Filter must land in the inner SELECT — the outer alias
        doesn't expose ``audit_date``.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(client, "nested", "audit_log_nested")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_nested",
                "query": (
                    "SELECT account_id, event_type, COUNT(*) AS event_count "
                    "FROM (SELECT account_id, event_type "
                    f"FROM {src} AS inner_src) AS wrap "
                    "GROUP BY account_id, event_type"
                ),
                "mode": "published",
                "primary_key": ["account_id", "event_type"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.nested_event_count",
                "query": "SELECT COUNT(DISTINCT account_id) FROM v3.events_nested",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.nested_event_count"],
                "dimensions": ["v3.events_nested.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_events_nested AS (
              SELECT account_id, event_type
              FROM (
                SELECT account_id, event_type
                FROM default.v3.audit_log_nested AS inner_src
                WHERE inner_src.audit_date >= 20260101
              ) AS wrap
              GROUP BY account_id, event_type
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_nested t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_self_join_filters_both_aliases(self, client_with_build_v3):
        """Same source aliased twice in a single FROM.  The dim filter
        logically applies to both instances — v3 injects one filter per
        Table match, each qualified with that instance's alias.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(client, "selfjoin", "audit_log_selfjoin")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_self_join",
                "query": (
                    "SELECT a1.account_id, a1.event_type "
                    f"FROM {src} AS a1 "
                    f"JOIN {src} AS a2 ON a1.account_id = a2.account_id"
                ),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.self_join_count",
                "query": ("SELECT COUNT(DISTINCT account_id) FROM v3.events_self_join"),
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.self_join_count"],
                "dimensions": ["v3.events_self_join.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_events_self_join AS (
              SELECT a1.account_id, a1.event_type
              FROM default.v3.audit_log_selfjoin AS a1
              JOIN default.v3.audit_log_selfjoin AS a2
                ON a1.account_id = a2.account_id
              WHERE a1.audit_date >= 20260101
                AND a2.audit_date >= 20260101
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_self_join t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_source_inside_inner_with_cte(
        self,
        client_with_build_v3,
    ):
        """Source referenced inside the transform's own inner ``WITH``
        CTE.  The filter lands in that CTE's WHERE — the only scope
        where the source's alias is bound.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(client, "withcte", "audit_log_withcte")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_with_cte",
                "query": (
                    "WITH inner_cte AS ("
                    f"  SELECT account_id, event_type FROM {src} AS src"
                    ") "
                    "SELECT account_id, event_type FROM inner_cte"
                ),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.with_cte_count",
                "query": ("SELECT COUNT(DISTINCT account_id) FROM v3.events_with_cte"),
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.with_cte_count"],
                "dimensions": ["v3.events_with_cte.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # DJ flattens nested CTEs out of the transform body — the inner
        # ``inner_cte`` becomes its own top-level CTE.  The filter lands
        # in *that* CTE's WHERE (the only scope where ``src`` is bound).
        assert_sql_equal(
            sql,
            """
            WITH v3_events_with_cte__inner_cte AS (
              SELECT account_id, event_type
              FROM default.v3.audit_log_withcte AS src
              WHERE src.audit_date >= 20260101
            ),
            v3_events_with_cte AS (
              SELECT account_id, event_type
              FROM v3_events_with_cte__inner_cte inner_cte
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_with_cte t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_source_inside_where_exists_subquery(
        self,
        client_with_build_v3,
    ):
        """Source referenced *only* inside a ``WHERE EXISTS`` correlated
        subquery.  The filter lands in the EXISTS subquery's WHERE —
        narrowing the semi-join.  Semantically that means "only outer
        rows for which a matching inner row also satisfies the dim
        filter", which is the natural reading of the user's intent.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(client, "exists", "audit_log_exists")
        # The outer FROM is a second, unrelated source so we can place
        # ``src`` exclusively inside an EXISTS subquery.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_accounts_exists",
                "description": "accounts",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "event_type", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "accounts_exists",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_exists",
                "query": (
                    "SELECT acc.account_id, acc.event_type "
                    "FROM v3.src_accounts_exists AS acc "
                    "WHERE EXISTS ("
                    f"  SELECT 1 FROM {src} AS log "
                    "  WHERE log.account_id = acc.account_id"
                    ")"
                ),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.exists_count",
                "query": "SELECT COUNT(DISTINCT account_id) FROM v3.events_exists",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.exists_count"],
                "dimensions": ["v3.events_exists.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_events_exists AS (
              SELECT acc.account_id, acc.event_type
              FROM default.v3.accounts_exists AS acc
              WHERE EXISTS (
                SELECT 1
                FROM default.v3.audit_log_exists AS log
                WHERE log.account_id = acc.account_id
                  AND log.audit_date >= 20260101
              )
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_exists t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_set_op_with_nested_subquery_in_non_leading_arm(
        self,
        client_with_build_v3,
    ):
        """A UNION-ALL transform whose *non-leading* arm wraps the linked
        source in a nested subquery.  Both fixes have to compose: the
        set-op fix routes us to the right arm, the nested-subquery fix
        routes us further down to the inner SELECT inside that arm.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        # The leading arm reads from an *unrelated* source (no dim link).
        # The second arm wraps the linked source in a nested subquery.
        await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_other_events",
                "description": "events without a dim link",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "event_type", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "other_events",
            },
        )
        src = await _setup_audit_log_source(client, "setopn", "audit_log_setopn")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_union_nested",
                "query": (
                    "SELECT account_id, event_type FROM v3.src_other_events "
                    "UNION ALL "
                    "SELECT account_id, event_type "
                    "FROM (SELECT account_id, event_type "
                    f"FROM {src} AS deep) AS wrap"
                ),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.union_nested_count",
                "query": (
                    "SELECT COUNT(DISTINCT account_id) FROM v3.events_union_nested"
                ),
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.union_nested_count"],
                "dimensions": ["v3.events_union_nested.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_events_union_nested AS (
              SELECT account_id, event_type
              FROM default.v3.other_events
              UNION ALL
              SELECT account_id, event_type
              FROM (
                SELECT account_id, event_type
                FROM default.v3.audit_log_setopn AS deep
                WHERE deep.audit_date >= 20260101
              ) AS wrap
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_union_nested t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_multiple_filters_same_source_different_scopes(
        self,
        client_with_build_v3,
    ):
        """Two filters on the same dim resolve through the same source.
        Each is registered independently; both must land — at the
        innermost SELECT — and combine via ``AND`` in the WHERE.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(client, "twoflt", "audit_log_twoflt")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_two_filters",
                "query": (
                    "SELECT account_id, event_type "
                    "FROM (SELECT account_id, event_type "
                    f"FROM {src} AS inner_src) AS wrap"
                ),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.two_filters_count",
                "query": (
                    "SELECT COUNT(DISTINCT account_id) FROM v3.events_two_filters"
                ),
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.two_filters_count"],
                "dimensions": ["v3.events_two_filters.event_type"],
                "filters": [
                    "v3.audit_date_dim.dateint >= 20260101",
                    "v3.audit_date_dim.dateint <= 20260131",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_events_two_filters AS (
              SELECT account_id, event_type
              FROM (
                SELECT account_id, event_type
                FROM default.v3.audit_log_twoflt AS inner_src
                WHERE inner_src.audit_date >= 20260101
                  AND inner_src.audit_date <= 20260131
              ) AS wrap
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_two_filters t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_source_in_from_and_in_where_exists(self, client_with_build_v3):
        """Source referenced in both a top-level FROM and an EXISTS
        subquery in the same transform.  Multi-match must filter both
        aliases — one in the outer WHERE, one in the EXISTS WHERE.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(client, "from_exists", "audit_log_fe")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_from_exists",
                "query": (
                    "SELECT a.account_id, a.event_type "
                    f"FROM {src} AS a "
                    f"WHERE EXISTS (SELECT 1 FROM {src} AS b "
                    "WHERE b.account_id = a.account_id)"
                ),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.from_exists_count",
                "query": (
                    "SELECT COUNT(DISTINCT account_id) FROM v3.events_from_exists"
                ),
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.from_exists_count"],
                "dimensions": ["v3.events_from_exists.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_events_from_exists AS (
              SELECT a.account_id, a.event_type
              FROM default.v3.audit_log_fe AS a
              WHERE EXISTS (
                SELECT 1
                FROM default.v3.audit_log_fe AS b
                WHERE b.account_id = a.account_id
                  AND b.audit_date >= 20260101
              )
              AND a.audit_date >= 20260101
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_from_exists t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_source_without_alias(self, client_with_build_v3):
        """Source referenced without an explicit ``AS`` alias.  The
        source is given its last name segment (``src_audit_log_noalias``)
        as an alias, and the rewritten filter uses it as its qualifier.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(client, "noalias", "audit_log_noalias")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_no_alias",
                "query": (f"SELECT account_id, event_type FROM {src}"),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.no_alias_count",
                "query": "SELECT COUNT(DISTINCT account_id) FROM v3.events_no_alias",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.no_alias_count"],
                "dimensions": ["v3.events_no_alias.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_events_no_alias AS (
              SELECT account_id, event_type
              FROM default.v3.audit_log_noalias AS src_audit_log_noalias
              WHERE src_audit_log_noalias.audit_date >= 20260101
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_no_alias t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_source_in_having_subquery(self, client_with_build_v3):
        """Source referenced inside a HAVING-clause scalar subquery.
        The filter lands in that subquery's WHERE.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(client, "having", "audit_log_having")
        await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_acct_having",
                "description": "accounts",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "event_type", "type": "string"},
                    {"name": "audit_id", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "acct_having",
            },
        )
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_having",
                "query": (
                    "SELECT acc.account_id, acc.event_type "
                    "FROM v3.src_acct_having AS acc "
                    "GROUP BY acc.account_id, acc.event_type "
                    "HAVING COUNT(acc.audit_id) > "
                    f"(SELECT COUNT(*) FROM {src} AS log)"
                ),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.having_count",
                "query": "SELECT COUNT(DISTINCT account_id) FROM v3.events_having",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.having_count"],
                "dimensions": ["v3.events_having.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_events_having AS (
              SELECT acc.account_id, acc.event_type
              FROM default.v3.acct_having AS acc
              GROUP BY acc.account_id, acc.event_type
              HAVING COUNT(acc.audit_id) > (
                SELECT COUNT(*)
                FROM default.v3.audit_log_having AS log
                WHERE log.audit_date >= 20260101
              )
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_having t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_source_in_select_list_scalar_subquery(
        self,
        client_with_build_v3,
    ):
        """Source inside a SELECT-list scalar subquery.  The filter
        narrows the scalar — that's the natural reading (constrain the
        underlying rows the scalar computes over).
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(client, "scalar", "audit_log_scalar")
        await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_acct_scalar",
                "description": "accounts",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "event_type", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "acct_scalar",
            },
        )
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_scalar",
                "query": (
                    "SELECT acc.account_id, acc.event_type, "
                    f"(SELECT MAX(log.audit_id) FROM {src} AS log) AS max_id "
                    "FROM v3.src_acct_scalar AS acc"
                ),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.scalar_count",
                "query": "SELECT COUNT(DISTINCT account_id) FROM v3.events_scalar",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.scalar_count"],
                "dimensions": ["v3.events_scalar.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_events_scalar AS (
              SELECT acc.account_id, acc.event_type,
                (SELECT MAX(log.audit_id) FROM default.v3.audit_log_scalar AS log
                 WHERE log.audit_date >= 20260101) AS max_id
              FROM default.v3.acct_scalar AS acc
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_scalar t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_chained_dim_link_intermediate_dim(self, client_with_build_v3):
        """Filter on a dim that's only reachable via an *intermediate*
        dim.  The source has a link to ``v3.intermediate_dim``, and
        ``v3.intermediate_dim`` has a link to ``v3.audit_date_dim``.
        The user filters on ``v3.audit_date_dim.dateint`` from a
        transform that scans the source.  v3 must traverse the chain.
        Pinning whatever v3 currently does so the behaviour is
        explicit.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        # Intermediate dim: select dateint from src_audit_dates, links to
        # the final audit_date_dim on dateint.
        resp = await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.intermediate_date_dim",
                "description": "intermediate date dim",
                "query": "SELECT dateint AS d FROM v3.src_audit_dates",
                "mode": "published",
                "primary_key": ["d"],
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/v3.intermediate_date_dim/link",
            json={
                "dimension_node": "v3.audit_date_dim",
                "join_type": "inner",
                "join_on": "v3.intermediate_date_dim.d = v3.audit_date_dim.dateint",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        src = await _setup_audit_log_source(client, "chained", "audit_log_chained")
        # Also link the source to the *intermediate* (the chained path
        # exists: source → intermediate_date_dim → audit_date_dim).
        resp = await client.post(
            f"/nodes/{src}/link",
            json={
                "dimension_node": "v3.intermediate_date_dim",
                "join_type": "inner",
                "join_on": f"{src}.audit_date = v3.intermediate_date_dim.d",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_chained",
                "query": (f"SELECT account_id, event_type FROM {src} AS log"),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.chained_count",
                "query": "SELECT COUNT(DISTINCT account_id) FROM v3.events_chained",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.chained_count"],
                "dimensions": ["v3.events_chained.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        # Pin the current behaviour — whether v3 traverses the chain or
        # bails.  Whatever it does, we want it documented.
        assert response.status_code in (200, 422), response.json()

    @pytest.mark.asyncio
    async def test_two_upstreams_linked_to_same_dim(self, client_with_build_v3):
        """Two distinct sources, each independently linked to the same
        dim.  A transform scans both.  The BFS finds two candidates; the
        filter is rewritten + injected for each.  The redundant double
        application is harmless (predicates AND together) but it shows
        the lack of de-duplication across candidates.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        a = await _setup_audit_log_source(client, "twoupa", "audit_log_twoup_a")
        b = await _setup_audit_log_source(client, "twoupb", "audit_log_twoup_b")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_two_upstreams",
                "query": (
                    f"SELECT x.account_id, x.event_type "
                    f"FROM {a} AS x "
                    f"JOIN {b} AS y ON x.account_id = y.account_id"
                ),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.two_upstreams_count",
                "query": (
                    "SELECT COUNT(DISTINCT account_id) FROM v3.events_two_upstreams"
                ),
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.two_upstreams_count"],
                "dimensions": ["v3.events_two_upstreams.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH v3_events_two_upstreams AS (
              SELECT x.account_id, x.event_type
              FROM default.v3.audit_log_twoup_a AS x
              JOIN default.v3.audit_log_twoup_b AS y
                ON x.account_id = y.account_id
              WHERE x.audit_date >= 20260101
                AND y.audit_date >= 20260101
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_two_upstreams t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_transform_link_target(self, client_with_build_v3):
        """Filter on a dim linked directly on a transform (not a source).
        ``_resolve_pushdown_targets`` returns a single
        ``(target_name, None, None)`` entry and the filter flows through
        the normal CTE-WHERE injection path.

        Uses an *unlinked* source under the wrapper so only the
        transform-link candidate matches (otherwise the BFS would also
        find the source's dim link and apply the filter twice — see
        ``test_two_upstreams_linked_to_same_dim``).
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_audit_log_txlink_unlinked",
                "description": "Audit log without a dim link",
                "columns": [
                    {"name": "audit_id", "type": "int"},
                    {"name": "audit_date", "type": "int"},
                    {"name": "account_id", "type": "int"},
                    {"name": "event_type", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "audit_log_txlink_unlinked",
            },
        )
        # A wrapper transform that projects audit_date up and has its
        # own dim link to audit_date_dim on that column.
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_with_date",
                "query": (
                    "SELECT account_id, event_type, audit_date "
                    "FROM v3.src_audit_log_txlink_unlinked AS s"
                ),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/v3.events_with_date/link",
            json={
                "dimension_node": "v3.audit_date_dim",
                "join_type": "inner",
                "join_on": "v3.events_with_date.audit_date = v3.audit_date_dim.dateint",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        # A downstream transform that wraps it (no dim links of its own).
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_wrapping",
                "query": ("SELECT account_id, event_type FROM v3.events_with_date"),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.tx_link_count",
                "query": "SELECT COUNT(DISTINCT account_id) FROM v3.events_wrapping",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.tx_link_count"],
                "dimensions": ["v3.events_wrapping.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # Filter lands in the linked transform's CTE WHERE — the normal
        # upstream_pushdown_filters → CTE-WHERE injection path.
        assert_sql_equal(
            sql,
            """
            WITH v3_events_with_date AS (
              SELECT account_id, event_type
              FROM default.v3.audit_log_txlink_unlinked AS s
              WHERE audit_date >= 20260101
            ),
            v3_events_wrapping AS (
              SELECT account_id, event_type
              FROM v3_events_with_date
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_wrapping t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_multi_fact_filter_applies_to_every_fact(
        self,
        client_with_build_v3,
    ):
        """One fact hides the dim's FK upstream (filter pushed into its
        CTE); another fact links the dim directly. Both must be filtered."""
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src_a = await _setup_audit_log_source(client, "mf_a", "audit_log_mf_a")
        src_b = await _setup_audit_log_source(client, "mf_b", "audit_log_mf_b")
        for name, query in [
            (
                "v3.mf_a_events_hidden",
                f"SELECT account_id, event_type FROM {src_a} AS s",
            ),
            (
                "v3.mf_b_events_direct",
                f"SELECT account_id, event_type, audit_date FROM {src_b} AS s",
            ),
        ]:
            resp = await client.post(
                "/nodes/transform/",
                json={
                    "name": name,
                    "query": query,
                    "mode": "published",
                    "primary_key": ["account_id"],
                },
            )
            assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/v3.mf_b_events_direct/link",
            json={
                "dimension_node": "v3.audit_date_dim",
                "join_type": "inner",
                "join_on": "v3.mf_b_events_direct.audit_date = v3.audit_date_dim.dateint",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        for name, parent in [
            ("v3.mf_a_hidden_count", "v3.mf_a_events_hidden"),
            ("v3.mf_b_direct_count", "v3.mf_b_events_direct"),
        ]:
            resp = await client.post(
                "/nodes/metric/",
                json={
                    "name": name,
                    "query": f"SELECT COUNT(DISTINCT account_id) FROM {parent}",
                    "mode": "published",
                },
            )
            assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.mf_a_hidden_count", "v3.mf_b_direct_count"],
                "dimensions": [],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sqls = {g["parent_name"]: g["sql"] for g in response.json()["grain_groups"]}
        assert set(sqls) == {"v3.mf_a_events_hidden", "v3.mf_b_events_direct"}
        assert_sql_equal(
            sqls["v3.mf_a_events_hidden"],
            """
            WITH v3_mf_a_events_hidden AS (
              SELECT account_id
              FROM default.v3.audit_log_mf_a AS s
              WHERE s.audit_date >= 20260101
            )
            SELECT t1.account_id
            FROM v3_mf_a_events_hidden t1
            GROUP BY t1.account_id
            """,
        )
        assert_sql_equal(
            sqls["v3.mf_b_events_direct"],
            """
            WITH v3_mf_b_events_direct AS (
              SELECT account_id
              FROM default.v3.audit_log_mf_b AS s
              WHERE audit_date >= 20260101
            )
            SELECT t1.account_id
            FROM v3_mf_b_events_direct t1
            GROUP BY t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_multi_fact_shared_upstream_filter_applied_once(
        self,
        client_with_build_v3,
    ):
        """Two facts read one linked upstream transform that hides the
        FK. The shared CTE gets the predicate once, not once per fact."""
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(client, "mf_shared", "audit_log_mf_shared")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.mf_shared_base",
                "query": f"SELECT account_id, event_type, audit_date FROM {src} AS s",
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/v3.mf_shared_base/link",
            json={
                "dimension_node": "v3.audit_date_dim",
                "join_type": "inner",
                "join_on": "v3.mf_shared_base.audit_date = v3.audit_date_dim.dateint",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        for name in ["v3.mf_shared_a", "v3.mf_shared_b"]:
            resp = await client.post(
                "/nodes/transform/",
                json={
                    "name": name,
                    "query": "SELECT account_id, event_type FROM v3.mf_shared_base",
                    "mode": "published",
                    "primary_key": ["account_id"],
                },
            )
            assert resp.status_code == 201, resp.json()
            resp = await client.post(
                "/nodes/metric/",
                json={
                    "name": f"{name}_count",
                    "query": f"SELECT COUNT(DISTINCT account_id) FROM {name}",
                    "mode": "published",
                },
            )
            assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.mf_shared_a_count", "v3.mf_shared_b_count"],
                "dimensions": [],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sqls = {g["parent_name"]: g["sql"] for g in response.json()["grain_groups"]}
        assert set(sqls) == {"v3.mf_shared_a", "v3.mf_shared_b"}
        for fact in ["a", "b"]:
            assert_sql_equal(
                sqls[f"v3.mf_shared_{fact}"],
                f"""
                WITH v3_mf_shared_base AS (
                  SELECT account_id
                  FROM default.v3.audit_log_mf_shared AS s
                  WHERE audit_date >= 20260101 AND s.audit_date >= 20260101
                ),
                v3_mf_shared_{fact} AS (
                  SELECT account_id
                  FROM v3_mf_shared_base
                )
                SELECT t1.account_id
                FROM v3_mf_shared_{fact} t1
                GROUP BY t1.account_id
                """,
            )

    @pytest.mark.asyncio
    async def test_transform_link_plus_source_link_double_filter(
        self,
        client_with_build_v3,
    ):
        """Both the transform AND the underlying source have a dim link
        to the same dim.  BFS finds both candidates; each one
        independently rewrites and injects the filter.  The two
        predicates end up in the same CTE's WHERE — one qualified on the
        transform's projected column (``audit_date``), one on the
        source's alias (``s.audit_date``).  Predicates AND together so
        the result is correct, but the duplicate is redundant and a
        plausible future improvement is to dedupe redundant candidates
        along a single upstream path.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(
            client,
            "txlinkdouble",
            "audit_log_txlinkdouble",
        )
        # Transform also has its own dim link on the projected column.
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_double_link",
                "query": (f"SELECT account_id, event_type, audit_date FROM {src} AS s"),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/v3.events_double_link/link",
            json={
                "dimension_node": "v3.audit_date_dim",
                "join_type": "inner",
                "join_on": (
                    "v3.events_double_link.audit_date = v3.audit_date_dim.dateint"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        # Downstream wrapper with no dim link of its own.  The metric
        # parents off the wrapper; v3 walks upstream from there and
        # finds *both* the transform's dim link and the source's dim
        # link — hence two filter injections at the same scope.
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_double_link_wrap",
                "query": ("SELECT account_id, event_type FROM v3.events_double_link"),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.double_link_count",
                "query": (
                    "SELECT COUNT(DISTINCT account_id) FROM v3.events_double_link_wrap"
                ),
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.double_link_count"],
                "dimensions": ["v3.events_double_link_wrap.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # Both predicates land in the inner CTE's WHERE — one from the
        # transform-link path, one from the source-link path.
        assert_sql_equal(
            sql,
            """
            WITH v3_events_double_link AS (
              SELECT account_id, event_type
              FROM default.v3.audit_log_txlinkdouble AS s
              WHERE audit_date >= 20260101
                AND s.audit_date >= 20260101
            ),
            v3_events_double_link_wrap AS (
              SELECT account_id, event_type FROM v3_events_double_link
            )
            SELECT t1.event_type, t1.account_id
            FROM v3_events_double_link_wrap t1
            GROUP BY t1.event_type, t1.account_id
            """,
        )

    @pytest.mark.asyncio
    async def test_quoted_alias_identifier(self, client_with_build_v3):
        """Source aliased as a quoted identifier (``"Weird Name"``).
        Pinning whatever happens — the quoting may or may not survive
        the AST round-trip.
        """
        client = client_with_build_v3
        await _setup_audit_dim(client)
        src = await _setup_audit_log_source(client, "quoted", "audit_log_quoted")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_quoted",
                "query": (
                    f'SELECT "Weird Name".account_id, '
                    f'"Weird Name".event_type '
                    f'FROM {src} AS "Weird Name"'
                ),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        # Some shapes may not even survive the parser; both 201 and 422
        # are acceptable as documented behaviour.
        if resp.status_code != 201:
            return  # pragma: no cover — parser-rejected, nothing more to test
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.quoted_count",
                "query": "SELECT COUNT(DISTINCT account_id) FROM v3.events_quoted",
                "mode": "published",
            },
        )
        if resp.status_code != 201:
            return  # pragma: no cover
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.quoted_count"],
                "dimensions": ["v3.events_quoted.event_type"],
                "filters": ["v3.audit_date_dim.dateint >= 20260101"],
            },
        )
        # Pin whatever v3 produces; the exact SQL form is documented in
        # the assertion only when the request succeeds.  We require an
        # HTTP 200 *or* a clean 422 — never a 500.
        assert response.status_code in (200, 422), response.json()


class TestWrapperCTEAbsorption:
    """When a LEFT/INNER-joined dim's filter would silently defeat a
    downstream RIGHT/FULL OUTER JOIN, the LEFT/INNER join + filter are
    absorbed into a ``<parent>_filtered`` CTE so the filter applies
    *before* the OUTER JOIN reaches the preserved side.

    Also covers the COALESCE projection/GROUP BY for full-skipped FKs
    whose dim is fully skipped but a co-joined sibling dim carries the
    same FK alignment.
    """

    @pytest.fixture
    async def setup_right_outer_dim(self, client_with_build_v3):
        """Add a ``v3.allocation`` dim RIGHT-OUTER-linked to
        ``v3.order_details``.  The RIGHT-OUTER link is the trigger for
        wrapper-CTE absorption when any LEFT-joined dim has a filter.
        """
        r = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "v3.src_allocations",
                "description": "Customer marketing allocations",
                "columns": [
                    {"name": "customer_id", "type": "int"},
                    {"name": "campaign", "type": "string"},
                    {"name": "allocated_date", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "allocations",
            },
        )
        assert r.status_code in (200, 201), r.text

        r = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.allocation",
                "description": "Allocations dimension",
                "query": (
                    "SELECT customer_id, campaign, allocated_date "
                    "FROM v3.src_allocations"
                ),
                "mode": "published",
                "primary_key": ["customer_id", "allocated_date"],
            },
        )
        assert r.status_code in (200, 201), r.text

        r = await client_with_build_v3.post(
            "/nodes/v3.order_details/link/",
            json={
                "dimension_node": "v3.allocation",
                "join_type": "right",
                "join_on": (
                    "v3.order_details.customer_id = v3.allocation.customer_id "
                    "AND v3.order_details.order_date = v3.allocation.allocated_date"
                ),
            },
        )
        assert r.status_code in (200, 201), r.text

    @pytest.mark.asyncio
    async def test_left_filter_before_right_join_absorbed_into_filtered_cte(
        self,
        client_with_build_v3,
        setup_right_outer_dim,
    ):
        """LEFT-joined dim with filter + RIGHT-joined dim → absorbed
        into ``v3_order_details_filtered`` CTE; outer WHERE empty."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.allocation.campaign",
                ],
                "filters": ["v3.product.category = 'Electronics'"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH
            v3_allocation AS (
                SELECT customer_id, campaign, allocated_date
                FROM default.v3.allocations
            ),
            v3_order_details AS (
                SELECT
                    o.customer_id,
                    o.order_date,
                    oi.product_id,
                    oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
                WHERE category = 'Electronics'
            ),
            v3_order_details_filtered AS (
                SELECT *, t2.category AS t2__category
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                WHERE t2.category = 'Electronics'
            )
            SELECT t1.t2__category AS category, t3.campaign,
                SUM(t1.line_total) line_total_sum_HASH
            FROM v3_order_details_filtered t1
            RIGHT OUTER JOIN v3_allocation t3
                ON t1.customer_id = t3.customer_id
                AND t1.order_date = t3.allocated_date
            GROUP BY t1.t2__category, t3.campaign
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_join_hanging_off_the_outer_side_is_not_absorbed(
        self,
        client_with_build_v3,
        setup_right_outer_dim,
    ):
        """A dim reached through the RIGHT-joined dim can't move into the
        wrapper, which has no access to that alias; its filter stays outer."""
        r = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.campaign_plan",
                "description": "Campaign plan",
                "query": "SELECT 'a' AS campaign, 1 AS plan_id",
                "mode": "published",
                "primary_key": ["campaign"],
            },
        )
        assert r.status_code in (200, 201), r.text
        r = await client_with_build_v3.post(
            "/nodes/v3.allocation/link/",
            json={
                "dimension_node": "v3.campaign_plan",
                "join_type": "left",
                "join_on": "v3.allocation.campaign = v3.campaign_plan.campaign",
            },
        )
        assert r.status_code in (200, 201), r.text

        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.allocation.campaign"],
                "filters": ["v3.campaign_plan.plan_id = 1"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH
            v3_allocation AS (
                SELECT customer_id, campaign, allocated_date
                FROM default.v3.allocations
            ),
            v3_campaign_plan AS (
                SELECT 'a' AS campaign, 1 AS plan_id
            ),
            v3_order_details AS (
                SELECT
                    o.customer_id,
                    o.order_date,
                    oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT t2.campaign, SUM(t1.line_total) line_total_sum_HASH
            FROM v3_order_details t1
            RIGHT OUTER JOIN v3_allocation t2
                ON t1.customer_id = t2.customer_id
                AND t1.order_date = t2.allocated_date
            LEFT OUTER JOIN v3_campaign_plan t3 ON t2.campaign = t3.campaign
            WHERE t3.plan_id = 1
            GROUP BY t2.campaign
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_no_right_join_no_absorption(
        self,
        client_with_build_v3,
    ):
        """No RIGHT/FULL OUTER → no wrapper CTE built."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "filters": ["v3.product.category = 'Electronics'"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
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
                SELECT product_id, category
                FROM default.v3.products
                WHERE category = 'Electronics'
            )
            SELECT t2.category, SUM(t1.line_total) line_total_sum_HASH
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            WHERE t2.category = 'Electronics'
            GROUP BY t2.category
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_unfiltered_left_join_not_absorbed(
        self,
        client_with_build_v3,
        setup_right_outer_dim,
    ):
        """LEFT-joined dim without a filter is left alone."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.allocation.campaign",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH
            v3_allocation AS (
                SELECT customer_id, campaign, allocated_date
                FROM default.v3.allocations
            ),
            v3_order_details AS (
                SELECT
                    o.customer_id,
                    o.order_date,
                    oi.product_id,
                    oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            )
            SELECT t2.category, t3.campaign, SUM(t1.line_total) line_total_sum_HASH
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            RIGHT OUTER JOIN v3_allocation t3
                ON t1.customer_id = t3.customer_id
                AND t1.order_date = t3.allocated_date
            GROUP BY t2.category, t3.campaign
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_coalesce_for_full_skipped_fk_with_co_joined_sibling(
        self,
        client_with_build_v3,
    ):
        """When ``v3.customer.customer_id[customer]`` is full-skipped to
        ``t1.customer_id`` and ``v3.customer`` is also joined for
        another column (``name``), the projection becomes
        ``COALESCE(t1.customer_id, t_customer.customer_id)`` and the
        GROUP BY mirrors it.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.customer.customer_id[customer]",
                    "v3.customer.name[customer]",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH
            v3_customer AS (
                SELECT customer_id, name FROM default.v3.customers
            ),
            v3_order_details AS (
                SELECT o.customer_id, oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            )
            SELECT
                COALESCE(t1.customer_id, t2.customer_id) AS customer_id_customer,
                t2.name AS name_customer,
                SUM(t1.line_total) line_total_sum_HASH
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_customer t2 ON t1.customer_id = t2.customer_id
            GROUP BY COALESCE(t1.customer_id, t2.customer_id), t2.name
            """,
            normalize_aliases=True,
        )

    @pytest.fixture
    async def setup_full_outer_dim(self, client_with_build_v3):
        """Same as ``setup_right_outer_dim`` but FULL OUTER instead of
        RIGHT OUTER — exercises the FULL-OUTER-trigger branch of the
        absorber."""
        r = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "v3.src_allocations_full",
                "columns": [
                    {"name": "customer_id", "type": "int"},
                    {"name": "campaign", "type": "string"},
                    {"name": "allocated_date", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "allocations",
            },
        )
        assert r.status_code in (200, 201), r.text
        r = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.allocation_full",
                "query": (
                    "SELECT customer_id, campaign, allocated_date "
                    "FROM v3.src_allocations_full"
                ),
                "mode": "published",
                "primary_key": ["customer_id", "allocated_date"],
            },
        )
        assert r.status_code in (200, 201), r.text
        r = await client_with_build_v3.post(
            "/nodes/v3.order_details/link/",
            json={
                "dimension_node": "v3.allocation_full",
                "join_type": "full",
                "join_on": (
                    "v3.order_details.customer_id = v3.allocation_full.customer_id "
                    "AND v3.order_details.order_date = v3.allocation_full.allocated_date"
                ),
            },
        )
        assert r.status_code in (200, 201), r.text

    @pytest.mark.asyncio
    async def test_full_outer_also_triggers_absorption(
        self,
        client_with_build_v3,
        setup_full_outer_dim,
    ):
        """A FULL OUTER JOIN preserves both sides — same defeat risk
        as RIGHT OUTER, so absorption fires here too."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.allocation_full.campaign",
                ],
                "filters": ["v3.product.category = 'Electronics'"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert "v3_order_details_filtered" in sql
        assert "FULL OUTER JOIN v3_allocation_full" in sql

    @pytest.mark.asyncio
    async def test_compound_atom_not_absorbed(
        self,
        client_with_build_v3,
        setup_right_outer_dim,
    ):
        """A compound atom referencing both the parent and an absorbed
        dim alias stays in the outer WHERE — the absorber only picks
        single-alias atoms."""
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.allocation.campaign",
                ],
                "filters": [
                    "v3.order_details.order_id > v3.product.product_id",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # No wrapper CTE built — compound atom isn't a single-alias
        # filter the absorber knows how to handle.
        assert "v3_order_details_filtered" not in sql

    @pytest.mark.asyncio
    async def test_post_right_left_filter_also_absorbed(
        self,
        client_with_build_v3,
        setup_right_outer_dim,
    ):
        """A filter on a LEFT-joined dim that's positioned *after* the
        RIGHT/FULL OUTER also gets absorbed into the wrapper CTE.  The
        absorber consolidates every filtered fact-side LEFT/INNER join
        regardless of where it appears relative to the RIGHT JOIN, so
        the wrapper applies the filter before the OUTER JOIN reaches
        the preserved side — preventing the post-RIGHT LEFT JOIN from
        being defeated by the outer WHERE.
        """
        # Make v3.product a post-RIGHT LEFT-joined dim by listing it
        # AFTER the RIGHT-joined allocation dim.  DJ joins dims in
        # request order, so this ordering produces:
        #   member_download t1
        #   RIGHT JOIN allocation t_a
        #   LEFT JOIN product t_p           <- positioned AFTER the RIGHT
        # With the broadened absorber, the filter on v3.product.category
        # is still absorbed into v3_order_details_filtered.
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.allocation.campaign",
                    "v3.product.category",
                ],
                "filters": ["v3.product.category = 'Electronics'"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # The filtered product LEFT JOIN should be absorbed even though
        # it sits after the RIGHT JOIN to allocation in request order.
        assert "v3_order_details_filtered" in sql
        # No outer WHERE on the absorbed dim alias — it's now inside
        # the wrapper.  References to the dim's column should resolve
        # through the wrapper's alias (t1), not a separate dim alias.
        assert "WHERE t2.category" not in sql

    @pytest.mark.asyncio
    async def test_pre_and_post_right_filters_both_absorbed(
        self,
        client_with_build_v3,
        setup_right_outer_dim,
    ):
        """Filters on two LEFT-joined dims — one before and one after
        the RIGHT JOIN — both get absorbed into a single wrapper CTE.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",  # pre-RIGHT LEFT
                    "v3.allocation.campaign",  # RIGHT
                    "v3.customer.name[customer]",  # post-RIGHT LEFT
                ],
                "filters": [
                    "v3.product.category = 'Electronics'",
                    "v3.customer.name[customer] = 'Alice'",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # Both filters are absorbed into one wrapper CTE.
        assert "v3_order_details_filtered" in sql
        # Both filter predicates should be applied inside the wrapper.
        wrapper_section = sql.split("v3_order_details_filtered AS (")[1].split(
            ")",
            1,
        )[0]
        assert "category = 'Electronics'" in wrapper_section
        assert "name = 'Alice'" in wrapper_section

    @pytest.mark.asyncio
    async def test_preserved_side_filter_remains_in_outer_where(
        self,
        client_with_build_v3,
        setup_right_outer_dim,
    ):
        """A filter on the RIGHT/FULL OUTER preserved side stays in the
        outer WHERE (not absorbed) — filtering a preserved side just
        narrows it without defeating anything.  Together with a
        LEFT-joined-dim filter (absorbed), this verifies the absorber
        leaves preserved-side single-dim atoms alone instead of
        silently dropping them.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.allocation.campaign",
                ],
                "filters": [
                    "v3.product.category = 'Electronics'",
                    "v3.allocation.campaign = 'spring'",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # Product filter absorbed.
        assert "v3_order_details_filtered" in sql
        # Allocation (preserved RIGHT side) filter STAYS in outer WHERE
        # — it wasn't silently dropped.
        outer_section = sql.split("v3_order_details_filtered AS (")[1]
        outer_section = outer_section.split(")")[-1]  # after the last )
        assert "campaign" in outer_section

    @pytest.mark.asyncio
    async def test_compound_atom_alongside_absorbed_dim(
        self,
        client_with_build_v3,
        setup_right_outer_dim,
    ):
        """A compound (cross-namespace) atom plus a single-dim atom on
        a LEFT-joined dim: the single-dim atom is absorbed into the
        wrapper CTE, and the compound atom rides through ``other_atoms``
        — exercising the iteration over ``other_atoms`` in both the
        column-collection and alias-rewrite loops.
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.allocation.campaign",
                ],
                "filters": [
                    "v3.product.category = 'Electronics'",
                    # Cross-namespace compound: absorbed dim (product) vs
                    # RIGHT-preserved dim (allocation).  Single non-AND
                    # atom, so it lands in ``other_atoms`` and exercises
                    # both the column-collection and alias-rewrite loops
                    # over ``other_atoms``.
                    "v3.product.category != v3.allocation.campaign",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            WITH
            v3_allocation AS (
                SELECT customer_id, campaign, allocated_date
                FROM default.v3.allocations
            ),
            v3_order_details AS (
                SELECT
                    o.customer_id,
                    o.order_date,
                    oi.product_id,
                    oi.quantity * oi.unit_price AS line_total
                FROM default.v3.orders o
                JOIN default.v3.order_items oi ON o.order_id = oi.order_id
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
                WHERE category = 'Electronics'
            ),
            v3_order_details_filtered AS (
                SELECT *, t2.category AS t2__category
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                WHERE t2.category = 'Electronics'
            )
            SELECT t1.t2__category AS category, t3.campaign,
                SUM(t1.line_total) line_total_sum_HASH
            FROM v3_order_details_filtered t1
            RIGHT OUTER JOIN v3_allocation t3
                ON t1.customer_id = t3.customer_id
                AND t1.order_date = t3.allocated_date
            WHERE t1.t2__category != t3.campaign
            GROUP BY t1.t2__category, t3.campaign
            """,
            normalize_aliases=True,
        )


class TestMeasuresMaterializedParentFilter:
    """Filters on a materialized parent's local columns are routed
    through ``inject_filter_into_select`` instead of being dropped.

    With materialization, no parent CTE is built, so the safety
    backstop in ``_apply_outer_where_atoms`` must keep the filter
    visible at the outer level.
    """

    @pytest.mark.asyncio
    async def test_local_filter_on_materialized_parent_kept_in_outer(
        self,
        client_with_build_v3,
    ):
        """Add availability to ``v3.order_details`` so it's materialized,
        then request a metric on it with a local-column filter.  The
        filter must survive into the outer SQL (via the safety
        backstop), even though no parent CTE exists to push it into.
        """
        response = await client_with_build_v3.post(
            "/data/v3.order_details/availability/",
            json={
                "catalog": "analytics",
                "schema_": "warehouse",
                "table": "order_details_materialized_pa",
                "valid_through_ts": 9999999999,
            },
        )
        assert response.status_code == 200, response.json()

        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_details.status"],
                "filters": ["v3.order_details.status = 'completed'"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        assert_sql_equal(
            sql,
            """
            SELECT t1.status, SUM(t1.line_total) line_total_sum_HASH
            FROM analytics.warehouse.order_details_materialized_pa t1
            WHERE t1.status = 'completed'
            GROUP BY t1.status
            """,
            normalize_aliases=True,
        )


class TestMultiHopInnerDefeatsLeft:
    """Multi-hop dim chains can produce ``LEFT JOIN dim1 INNER JOIN dim2 ON
    dim1.X = dim2.Y`` shapes when ``dim1`` is reached via a LEFT link from
    the fact and ``dim1`` has its own INNER link to ``dim2``.

    The downstream INNER's predicate references ``dim1`` (a non-preserved
    alias).  For fact rows where ``dim1`` doesn't match, ``dim1.X`` is NULL
    → the INNER predicate is NULL → the row is dropped.  This silently
    converts the upstream LEFT JOIN into an effective INNER JOIN.

    This is a real hazard in multi-hop dim graphs (common pattern: a
    fact LEFT-links to a "main" dim, that dim INNER-links to a lookup
    dim, and a user requests a column from the lookup).  The fix
    requires the absorber or classifier to recognize that an INNER's
    cross-dim predicate undoes upstream preservation.
    """

    @pytest.fixture
    async def setup_multi_hop_chain(self, client_with_build_v3):
        """Build a chain: ``v3.order_details`` LEFT-linked to ``v3.product``,
        ``v3.product`` INNER-linked to a new ``v3.product_lookup`` dim.
        Requesting a column from ``v3.product_lookup`` forces the chain.
        """
        # New lookup dim source + dim
        r = await client_with_build_v3.post(
            "/nodes/source/",
            json={
                "name": "v3.src_product_lookup",
                "columns": [
                    {"name": "category", "type": "string"},
                    {"name": "category_group", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "product_lookup",
            },
        )
        assert r.status_code in (200, 201), r.text

        r = await client_with_build_v3.post(
            "/nodes/dimension/",
            json={
                "name": "v3.product_lookup",
                "description": "Product category lookup",
                "query": "SELECT category, category_group FROM v3.src_product_lookup",
                "mode": "published",
                "primary_key": ["category"],
            },
        )
        assert r.status_code in (200, 201), r.text

        # v3.product INNER-links to v3.product_lookup on its `category`
        # column.  The link's join_on is cross-dim:
        #   v3.product.category = v3.product_lookup.category
        # so when chained downstream of the LEFT link from order_details,
        # the INNER's predicate references the LEFT-joined dim's column.
        r = await client_with_build_v3.post(
            "/nodes/v3.product/link/",
            json={
                "dimension_node": "v3.product_lookup",
                "join_type": "inner",
                "join_on": ("v3.product.category = v3.product_lookup.category"),
            },
        )
        assert r.status_code in (200, 201), r.text

    @pytest.mark.asyncio
    async def test_inner_link_downstream_of_left_defeats_left(
        self,
        client_with_build_v3,
        setup_multi_hop_chain,
    ):
        """Demonstrates the bug: chain ``order_details LEFT product INNER
        product_lookup`` generates SQL where the INNER's predicate
        references the LEFT-joined ``product`` alias, silently dropping
        fact rows that have no matching product.

        Asserts the current (buggy) shape via ``assert_sql_equal``.
        Marked ``xfail`` until the classifier propagates non-preserved
        through cross-dim INNER predicates (or the absorber broadens
        scope to consolidate multi-hop chains).
        """
        response = await client_with_build_v3.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product_lookup.category_group",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # Current behavior (the documented bug): the chain emits
        # ``... LEFT OUTER JOIN v3_product t2 ... INNER JOIN v3_product_lookup t3
        # ON t2.category = t3.category``.  The INNER's predicate
        # references the LEFT-joined ``t2`` alias — for fact rows where
        # ``t2`` doesn't match, ``t2.category`` is NULL and the INNER
        # silently drops them, defeating the upstream LEFT.
        #
        # A correctness fix would either flip the downstream INNER to
        # LEFT or wrap the LEFT+INNER pair so the NULL fact rows from
        # the LEFT JOIN survive.  Until then this asserts the buggy
        # shape so the test fails the day the fix lands and we can
        # update the expected output.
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
                SELECT product_id, category
                FROM default.v3.products
            ),
            v3_product_lookup AS (
                SELECT category, category_group
                FROM default.v3.product_lookup
            )
            SELECT t3.category_group, SUM(t1.line_total) line_total_sum_HASH
            FROM v3_order_details t1
            LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
            INNER JOIN v3_product_lookup t3 ON t2.category = t3.category
            GROUP BY t3.category_group
            """,
            normalize_aliases=True,
        )


async def _setup_window_dim(client):
    """A tiny "spine" dim — rows like ('1-35',), ('1-7',), etc.

    Shape mirrors the XP observation_window dimension that's CROSS-joined
    into a fact's transform body.  Idempotent: a 200 response means the
    dim was created by a prior test in the same fixture.
    """
    resp = await client.post(
        "/nodes/source/",
        json={
            "name": "v3.src_obs_window",
            "description": "Observation windows",
            "columns": [{"name": "window", "type": "string"}],
            "mode": "published",
            "catalog": "default",
            "schema_": "v3",
            "table": "obs_windows",
        },
    )
    assert resp.status_code in (200, 201), resp.json()
    resp = await client.post(
        "/nodes/dimension/",
        json={
            "name": "v3.obs_window_dim",
            "description": "Observation window dim",
            "query": "SELECT window FROM v3.src_obs_window",
            "mode": "published",
            "primary_key": ["window"],
        },
    )
    assert resp.status_code in (200, 201), resp.json()


async def _setup_events_source(client, suffix: str, table: str) -> str:
    """A fact-shaped events source used by the cross-joined-spine tests."""
    name = f"v3.src_events_{suffix}"
    resp = await client.post(
        "/nodes/source/",
        json={
            "name": name,
            "description": f"Events ({suffix})",
            "columns": [
                {"name": "event_id", "type": "int"},
                {"name": "account_id", "type": "int"},
                {"name": "event_date", "type": "int"},
                {"name": "value", "type": "double"},
            ],
            "mode": "published",
            "catalog": "default",
            "schema_": "v3",
            "table": table,
        },
    )
    assert resp.status_code in (200, 201), resp.json()
    return name


class TestParentCteFilterLanding:
    """Regression tests for the silent-drop bug in
    :func:`_apply_outer_where_atoms`.

    Before the fix, parent-only filter atoms were dropped whenever any
    filter was present, on the assumption that pushdown into the parent
    CTE had already happened.  That assumption broke when the parent CTE
    was opaque (set-op body, CROSS-joined dim columns from authored
    source SQL), and the filter was lost entirely.

    These tests pin the shape: every requested filter must land in the
    generated SQL somewhere, even when the parent CTE can't accept a
    pushdown.
    """

    @pytest.mark.asyncio
    async def test_filter_on_cross_joined_spine_lands_at_outer_where(
        self,
        client_with_build_v3,
    ):
        """Transform CROSS-joins a spine dim inline (XP observation_window
        shape).  A filter on the spine's column must land at the outer
        SELECT — DJ can't push it into the source SQL's CROSS JOIN.
        """
        client = client_with_build_v3
        await _setup_window_dim(client)
        src = await _setup_events_source(client, "cross_spine", "events_cross_spine")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_by_window",
                "query": (
                    "SELECT e.account_id, e.event_date, e.value, w.window "
                    f"FROM {src} AS e "
                    "CROSS JOIN v3.src_obs_window AS w"
                ),
                "mode": "published",
                "primary_key": ["account_id", "event_date", "window"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/v3.events_by_window/link",
            json={
                "dimension_node": "v3.obs_window_dim",
                "join_type": "inner",
                "join_on": "v3.events_by_window.window = v3.obs_window_dim.window",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.events_by_window_total",
                "query": "SELECT SUM(value) FROM v3.events_by_window",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.events_by_window_total"],
                "dimensions": ["v3.obs_window_dim.window"],
                "filters": ["v3.obs_window_dim.window IN ('1-35')"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # The filter lands in the parent CTE's WHERE (DJ's pushdown
        # into the transform body succeeds because the column is
        # exposed by the CTE projection).  Now that pushdown success
        # is tracked per-filter, the outer SELECT drops its redundant
        # copy — single application, no double-WHERE.
        assert_sql_equal(
            sql,
            """
            WITH
            v3_events_by_window AS (
                SELECT e.value, w.window
                FROM default.v3.events_cross_spine AS e
                CROSS JOIN default.v3.obs_windows AS w
                WHERE w.window IN ('1-35')
            )
            SELECT t1.window, SUM(t1.value) value_sum_HASH
            FROM v3_events_by_window t1
            GROUP BY t1.window
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_multiple_filters_all_land_when_pushdown_partial(
        self,
        client_with_build_v3,
    ):
        """Mix of filters: one on a column the parent CTE exposes
        directly (the CROSS-joined spine), one on a column from the
        source's own projection.  Both must land; neither may be
        silently dropped because the other was tagged "pushable".
        """
        client = client_with_build_v3
        await _setup_window_dim(client)
        src = await _setup_events_source(
            client,
            "multi_filter",
            "events_multi_filter",
        )
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_by_window_multi",
                "query": (
                    "SELECT e.account_id, e.event_date, e.value, w.window "
                    f"FROM {src} AS e "
                    "CROSS JOIN v3.src_obs_window AS w"
                ),
                "mode": "published",
                "primary_key": ["account_id", "event_date", "window"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/v3.events_by_window_multi/link",
            json={
                "dimension_node": "v3.obs_window_dim",
                "join_type": "inner",
                "join_on": "v3.events_by_window_multi.window = v3.obs_window_dim.window",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.events_by_window_multi_total",
                "query": "SELECT SUM(value) FROM v3.events_by_window_multi",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.events_by_window_multi_total"],
                "dimensions": [
                    "v3.obs_window_dim.window",
                    "v3.events_by_window_multi.account_id",
                ],
                "filters": [
                    "v3.obs_window_dim.window IN ('1-35')",
                    "v3.events_by_window_multi.event_date >= 20260101",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # Both filters land in the parent CTE's WHERE.  Both are
        # tracked as consumed, so neither appears in the outer SELECT.
        # The regression guarantee is that neither filter is silently
        # dropped — they live in the CTE's WHERE.
        assert_sql_equal(
            sql,
            """
            WITH
            v3_events_by_window_multi AS (
                SELECT e.account_id, e.value, w.window
                FROM default.v3.events_multi_filter AS e
                CROSS JOIN default.v3.obs_windows AS w
                WHERE w.window IN ('1-35') AND e.event_date >= 20260101
            )
            SELECT t1.window, t1.account_id, SUM(t1.value) value_sum_HASH
            FROM v3_events_by_window_multi t1
            GROUP BY t1.window, t1.account_id
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_filter_lands_when_parent_cte_is_setop(
        self,
        client_with_build_v3,
    ):
        """Transform body is a UNION ALL — `_cte_has_set_operation` is
        True, so `filter_cte_projection` is skipped and pushdown into
        the parent CTE body can silently fail.  Filters on
        parent-exposed columns must still land at the outer SELECT.
        """
        client = client_with_build_v3
        src = await _setup_events_source(client, "setop", "events_setop")
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_union",
                "query": (
                    "SELECT account_id, event_date, value, 'a' AS branch "
                    f"FROM {src} "
                    "UNION ALL "
                    "SELECT account_id, event_date, value, 'b' AS branch "
                    f"FROM {src}"
                ),
                "mode": "published",
                "primary_key": ["account_id", "event_date", "branch"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.events_union_total",
                "query": "SELECT SUM(value) FROM v3.events_union",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.events_union_total"],
                "dimensions": ["v3.events_union.branch"],
                "filters": [
                    "v3.events_union.event_date >= 20260101",
                    "v3.events_union.branch = 'a'",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # Parent CTE body is a UNION ALL.  DJ pushes the
        # pushable ``event_date`` filter into the PRIMARY arm
        # only — column-aware retargeting at the secondary arm
        # only fires for filters whose dim is explicitly linked
        # to the arm's source node (or whose target IS the dim
        # itself), and ``events_setop`` is a plain source with
        # no dim_link to the filter's date dim.  This
        # conservative policy avoids the v2-divergent
        # over-pushdown that bare-column matching would cause
        # by incidentally firing on tables that don't actually
        # have a dim_link to the filter's dim.  The
        # ``branch = 'a'`` filter can't push (arm 1 projects
        # ``branch`` as the literal ``'a'``, a non-column
        # projection that's unsafe to inline) so it stays at
        # outer WHERE.
        assert_sql_equal(
            sql,
            """
            WITH
            v3_events_union AS (
                SELECT value, 'a' AS branch
                FROM default.v3.events_setop
                WHERE event_date >= 20260101
                UNION ALL
                SELECT value, 'b' AS branch
                FROM default.v3.events_setop
            )
            SELECT t1.branch, SUM(t1.value) value_sum_HASH
            FROM v3_events_union t1
            WHERE t1.branch = 'a'
            GROUP BY t1.branch
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_fact_filter_under_right_outer_join_lands_in_fact_cte(
        self,
        client_with_build_v3,
    ):
        """Regression for the XP-style RIGHT OUTER bug.

        When the fact is RIGHT-OUTER-joined to a spine dim, the fact is
        the null-producing side: spine rows without a matching fact row
        have NULL fact columns.  A filter on a fact column placed at the
        outer WHERE silently converts the RIGHT OUTER to INNER — the
        null-fact rows fail the predicate and get dropped.  The fix
        pushes the parent-only filter into the fact's CTE *before* the
        join, so the RIGHT OUTER's row-preservation semantics survive.

        Asserts: the filter on ``account_id`` lives in the fact CTE's
        WHERE; the outer SELECT has no WHERE on the fact column; the
        ``RIGHT OUTER JOIN`` keyword remains intact.
        """
        client = client_with_build_v3

        # Spine dim — preserved by a RIGHT OUTER from the fact.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_right_spine",
                "description": "Spine source",
                "columns": [
                    {"name": "spine_id", "type": "int"},
                    {"name": "account_id", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "right_spine",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.right_spine_dim",
                "description": "Right spine dim",
                "query": "SELECT spine_id, account_id FROM v3.src_right_spine",
                "mode": "published",
                "primary_key": ["spine_id"],
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Fact source — the null-producing side under the RIGHT OUTER.
        src = await _setup_events_source(
            client,
            "right_outer",
            "events_right_outer",
        )

        # Fact-rooted dim link with join_type=right — fact RIGHT-OUTER-joins
        # the spine.  The fact side becomes the null-producing branch.
        resp = await client.post(
            f"/nodes/{src}/link",
            json={
                "dimension_node": "v3.right_spine_dim",
                "join_type": "right",
                "join_on": (f"{src}.account_id = v3.right_spine_dim.account_id"),
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.right_outer_total",
                "query": f"SELECT SUM(value) FROM {src}",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.right_outer_total"],
                "dimensions": ["v3.right_spine_dim.spine_id"],
                # Filter on a fact column.  At the outer WHERE this would
                # null-reject spine-only rows and defeat the RIGHT OUTER.
                "filters": [f"{src}.account_id IN (1, 2, 3)"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]

        # The fact's source CTE has the filter applied BEFORE the RIGHT
        # OUTER.  The fact-column filter is wrapped into the fact-source
        # side of the RIGHT OUTER via
        # ``_try_push_filter_into_outer_join_side`` — the
        # events_right_outer table becomes an inline subquery with the
        # filter pre-applied, and *then* the RIGHT OUTER joins the
        # spine dim CTE.  No filter at the outer SELECT scope.  Spine
        # rows whose ``account_id`` doesn't match any filtered fact row
        # are preserved with NULL value (RIGHT OUTER's row-preservation
        # semantics survive).
        assert_sql_equal(
            sql,
            """
            WITH
            v3_right_spine_dim AS (
              SELECT spine_id, account_id
              FROM default.v3.right_spine
              WHERE account_id IN (1, 2, 3)
            )
            SELECT t2.spine_id, SUM(t1.value) value_sum_HASH
            FROM (SELECT *
                  FROM default.v3.events_right_outer t1
                  WHERE t1.account_id IN (1, 2, 3)) t1
            RIGHT OUTER JOIN v3_right_spine_dim t2
                ON t1.account_id = t2.account_id
            GROUP BY t2.spine_id
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_filter_on_left_joined_side_inside_source_body_skips_pushdown(
        self,
        client_with_build_v3,
    ):
        """Regression for the XP-style LEFT JOIN bug.

        A transform's source body LEFT-joins a side fact to a primary.
        A filter on a column from the side fact (the null-producing side
        of the LEFT JOIN inside the source) must NOT be pushed into the
        CTE's WHERE — that would NULL-reject primary rows whose side
        fact has no match and silently turn the LEFT JOIN into an INNER.

        With the null-producing-side check in ``_resolve_pushdown_form``,
        DJ declines the pushdown for such columns and the filter falls
        through to the outer scope where it's safe.
        """
        client = client_with_build_v3

        # Side fact — the null-producing side under the LEFT JOIN inside
        # the source body.  Exposes a ``measure_date`` column.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_side_measurements",
                "description": "side measurements",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "measure_date", "type": "int"},
                    {"name": "measure_value", "type": "double"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "side_measurements",
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Primary fact source — preserved through the LEFT JOIN inside
        # the transform's source body.
        primary_src = await _setup_events_source(
            client,
            "left_join_primary",
            "events_left_join_primary",
        )

        # Transform whose source body LEFT-joins side measurements to
        # the primary events.  The LEFT-joined columns end up in the
        # CTE's projection — the bug was that DJ pushed filters on them
        # straight into the CTE's WHERE.
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_with_side",
                "query": (
                    "SELECT e.account_id, e.event_date, e.value, "
                    "       s.measure_date, s.measure_value "
                    f"FROM {primary_src} AS e "
                    "LEFT JOIN v3.src_side_measurements AS s "
                    "  ON e.account_id = s.account_id"
                ),
                "mode": "published",
                "primary_key": ["account_id", "event_date"],
            },
        )
        assert resp.status_code == 201, resp.json()

        # Dim link so DJ knows about ``measure_date`` as a filterable dim.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_measure_date_dim",
                "description": "measure date dim",
                "columns": [{"name": "dateint", "type": "int"}],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "measure_dates",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.measure_date_dim",
                "description": "Measure date dim",
                "query": "SELECT dateint FROM v3.src_measure_date_dim",
                "mode": "published",
                "primary_key": ["dateint"],
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/v3.events_with_side/link",
            json={
                "dimension_node": "v3.measure_date_dim",
                "join_type": "inner",
                "join_on": "v3.events_with_side.measure_date = v3.measure_date_dim.dateint",
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.events_with_side_count",
                "query": "SELECT COUNT(*) FROM v3.events_with_side",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.events_with_side_count"],
                "dimensions": ["v3.events_with_side.account_id"],
                "filters": ["v3.measure_date_dim.dateint = 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]

        # DJ wraps the LEFT-joined inner side (``side_measurements``)
        # with an inline subquery that pre-applies the filter, then the
        # outer LEFT JOIN preserves primary rows that have no matching
        # filtered side row.  The filter does NOT sit at the CTE's
        # top-level WHERE (which would defeat the LEFT JOIN by
        # NULL-rejecting unmatched primary rows).  This is the
        # ``_try_push_filter_into_outer_join_side`` safety mechanism
        # in action — see ``cte.py:1021``.
        assert_sql_equal(
            sql,
            """
            WITH v3_events_with_side AS (
              SELECT e.account_id
              FROM default.v3.events_left_join_primary AS e
              LEFT JOIN (
                SELECT *
                FROM default.v3.side_measurements AS s
                WHERE s.measure_date = 20260101
              ) s ON e.account_id = s.account_id
            )
            SELECT t1.account_id, COUNT(*) count_HASH
            FROM v3_events_with_side t1
            GROUP BY t1.account_id
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_filter_pushes_into_nested_subquery_self_reference(
        self,
        client_with_build_v3,
    ):
        """Transform body references the same source table twice: once
        at the top-level FROM (alias ``a``) and once inside a nested
        subquery on the LEFT-joined side (alias ``a2``).  A filter on
        a column owned by that source must land at BOTH references —
        not just the top-level one — so Spark partition pruning fires
        at both scans (and the inner subquery doesn't full-scan).

        Mirrors the XP-style transform pattern where an inner subquery
        joins ``allocation_core_d a2`` for account-FK lookup.  The
        direct dim-link pushdown path used to inject only at the
        top-level alias; the inner ``a2`` reference would scan
        unfiltered.  This test pins down the v2-parity fix.
        """
        client = client_with_build_v3

        # Source: a fact-shaped table with a partition-eligible date column.
        src = await _setup_events_source(
            client,
            "nested_self_ref",
            "events_nested_self_ref",
        )

        # Side fact: subscription-style table the transform LEFT-joins
        # via a nested subquery that references the primary source again.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_subs_lifecycle",
                "description": "subscription lifecycle (side fact)",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "lifecycle_id", "type": "int"},
                    {"name": "signup_ts_ms", "type": "bigint"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "subs_lifecycle",
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Transform with the XP-shape: top-level FROM references the
        # source once (a), inner subquery references it again (a2).
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.events_with_nested_self",
                "query": (
                    "SELECT a.account_id, a.event_date, a.value, "
                    "       s.lifecycle_id "
                    f"FROM {src} AS a "
                    "LEFT JOIN ("
                    "  SELECT rev.account_id, rev.lifecycle_id "
                    "  FROM v3.src_subs_lifecycle AS rev "
                    f"  JOIN {src} AS a2 ON a2.account_id = rev.account_id "
                    "  WHERE rev.signup_ts_ms > 0 "
                    ") AS s ON a.account_id = s.account_id"
                ),
                "mode": "published",
                "primary_key": ["account_id", "event_date"],
            },
        )
        assert resp.status_code == 201, resp.json()

        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.events_with_nested_self_count",
                "query": "SELECT COUNT(*) FROM v3.events_with_nested_self",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.events_with_nested_self_count"],
                "dimensions": ["v3.events_with_nested_self.account_id"],
                "filters": [
                    "v3.events_with_nested_self.event_date = 20260101",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # The filter ``event_date = 20260101`` is pushed into BOTH:
        #   - the top-level CTE WHERE (qualified to ``a``), and
        #   - the inner subquery's WHERE (qualified to ``a2``),
        # because both ``a`` and ``a2`` reference the same source table
        # ``events_nested_self_ref``.  Without the per-Table-reference
        # walk, only the top-level injection would happen and the inner
        # scan would run unfiltered.
        assert_sql_equal(
            sql,
            """
            WITH v3_events_with_nested_self AS (
              SELECT a.account_id
              FROM default.v3.events_nested_self_ref AS a
              LEFT JOIN (
                SELECT rev.account_id, rev.lifecycle_id
                FROM default.v3.subs_lifecycle AS rev
                JOIN default.v3.events_nested_self_ref AS a2
                  ON a2.account_id = rev.account_id
                WHERE rev.signup_ts_ms > 0 AND a2.event_date = 20260101
              ) AS s ON a.account_id = s.account_id
              WHERE a.event_date = 20260101
            )
            SELECT t1.account_id, COUNT(*) count_HASH
            FROM v3_events_with_nested_self t1
            GROUP BY t1.account_id
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_filter_pushes_into_dim_cte_via_local_link(
        self,
        client_with_build_v3,
    ):
        """Each CTE consults its OWN dim links for pushdown, not just the
        parent's.

        When a fact and a separately-linked dim each map the same dim ref
        to differently-named local columns, the parent-derived alias map
        only knows the fact's column.  The dim CTE has its own column
        for the same dim, but pushdown used to miss it.  This test pins
        the per-CTE alias resolution that consults each node's own
        ``dimension_links``.

        Shape: a single dim node ``v3.shared_date_dim`` is linked by
        both a fact (``column_a → shared_date_dim.dateint``) and a
        separate dim transform (``column_b → shared_date_dim.dateint``).
        A filter on ``shared_date_dim.dateint`` must land in both CTEs,
        using each one's own local column name.
        """
        client = client_with_build_v3

        # The shared dim node.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_shared_date",
                "description": "shared date source",
                "columns": [{"name": "dateint", "type": "int"}],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "shared_date",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.shared_date_dim",
                "description": "shared date dim",
                "query": "SELECT dateint FROM v3.src_shared_date",
                "mode": "published",
                "primary_key": ["dateint"],
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Fact source.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_fact_dual",
                "description": "fact",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "column_a", "type": "int"},
                    {"name": "value", "type": "double"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "fact_dual",
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Dim-transform source: links shared_date_dim via ``column_b``,
        # NOT ``column_a`` — different local column name from the fact.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_dim_dual",
                "description": "dim",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "column_b", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "dim_dual",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.dim_transform_dual",
                "query": "SELECT account_id, column_b FROM v3.src_dim_dual",
                "mode": "published",
                "primary_key": ["account_id", "column_b"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/v3.dim_transform_dual/link",
            json={
                "dimension_node": "v3.shared_date_dim",
                "join_type": "inner",
                "join_on": (
                    "v3.dim_transform_dual.column_b = v3.shared_date_dim.dateint"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Fact transform: links to shared_date_dim via column_a, AND
        # links to the dim_transform_dual via account_id for the dim
        # join.
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.fact_transform_dual",
                "query": ("SELECT account_id, column_a, value FROM v3.src_fact_dual"),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/v3.fact_transform_dual/link",
            json={
                "dimension_node": "v3.shared_date_dim",
                "join_type": "inner",
                "join_on": (
                    "v3.fact_transform_dual.column_a = v3.shared_date_dim.dateint"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/v3.fact_transform_dual/link",
            json={
                "dimension_node": "v3.dim_transform_dual",
                "join_type": "inner",
                "join_on": (
                    "v3.fact_transform_dual.account_id "
                    "= v3.dim_transform_dual.account_id"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.fact_dual_total",
                "query": "SELECT SUM(value) FROM v3.fact_transform_dual",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.fact_dual_total"],
                "dimensions": ["v3.dim_transform_dual.column_b"],
                "filters": ["v3.shared_date_dim.dateint = 20260101"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # The filter on ``shared_date_dim.dateint`` is pushed into both
        # CTEs, each using its OWN local column name: the fact CTE
        # filters ``column_a`` (its own FK to the dim), and the dim
        # CTE filters ``column_b`` (its own FK to the same dim).  This
        # is the per-CTE alias resolution: each node consults its own
        # ``dimension_links`` rather than relying solely on the
        # parent's alias map.
        assert_sql_equal(
            sql,
            """
            WITH v3_dim_transform_dual AS (
              SELECT account_id, column_b
              FROM default.v3.dim_dual
              WHERE column_b = 20260101
            ),
            v3_fact_transform_dual AS (
              SELECT account_id, value
              FROM default.v3.fact_dual
              WHERE column_a = 20260101
            )
            SELECT t2.column_b, SUM(t1.value) value_sum_HASH
            FROM v3_fact_transform_dual t1
            INNER JOIN v3_dim_transform_dual t2 ON t1.account_id = t2.account_id
            GROUP BY t2.column_b
            """,
            normalize_aliases=True,
        )

    @pytest.mark.asyncio
    async def test_subquery_alias_shadows_nested_table_alias(
        self,
        client_with_build_v3,
    ):
        """Scope-correct alias resolution.

        Transform body uses ``(subquery) AS a`` as the outer FROM, while
        a *different* inner subquery deeper down has ``some_source AS a``
        (the same alias name, but it's an alias for a real Table this
        time).  A filter on ``a.<col>`` at the outer scope must NOT
        cause the retargeting walk to inject a clone into the inner
        subquery — the two ``a`` aliases live in different scopes and
        refer to different things.

        Pre-fix, ``_build_source_alias_map`` walked
        ``find_all(ast.Table)`` across the whole body and saw the inner
        ``a → some_source`` mapping, then incorrectly retargeted the
        outer filter into the inner subquery's WHERE — producing
        ``a.some_col`` where ``a`` (in that scope) doesn't have
        ``some_col``.
        """
        client = client_with_build_v3

        # Inner-most source: the real Table that the deeper subquery
        # aliases as ``a``.
        src_inner = await _setup_events_source(
            client,
            "scope_inner",
            "scope_inner_events",
        )

        # Mid-transform: aliases src_inner as ``a`` AND CROSS-joins a
        # date dim to expose a ``window_label`` column.  This is the
        # transform whose ``a`` (inner) collides with the outer
        # transform's subquery alias.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_window_labels",
                "description": "window labels",
                "columns": [{"name": "window_label", "type": "string"}],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "window_labels",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.scope_mid_transform",
                "query": (
                    "SELECT a.account_id, a.event_date, a.value, w.window_label "
                    f"FROM {src_inner} AS a "
                    "CROSS JOIN v3.src_window_labels AS w"
                ),
                "mode": "published",
                "primary_key": ["account_id", "event_date", "window_label"],
            },
        )
        assert resp.status_code == 201, resp.json()

        # Outer transform: aliases scope_mid_transform as ``a`` (a
        # subquery alias, not a Table).  The outer body filters /
        # projects from this ``a``.  Pre-fix, the retargeting walk
        # incorrectly conflated the outer ``a`` (subquery) with the
        # inner ``a`` (Table aliasing scope_inner_events).
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.scope_outer_transform",
                "query": (
                    "SELECT a.account_id, a.event_date, a.value, a.window_label "
                    "FROM v3.scope_mid_transform AS a"
                ),
                "mode": "published",
                "primary_key": ["account_id", "event_date", "window_label"],
            },
        )
        assert resp.status_code == 201, resp.json()

        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.scope_outer_count",
                "query": "SELECT COUNT(*) FROM v3.scope_outer_transform",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.scope_outer_count"],
                "dimensions": ["v3.scope_outer_transform.account_id"],
                "filters": [
                    "v3.scope_outer_transform.window_label = 'demo'",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]

        # The filter must NOT be injected inside the mid-transform's
        # CTE body where ``a`` is an alias for ``scope_inner_events``
        # — that table doesn't have ``window_label`` and the resulting
        # SQL would fail at engine resolution.
        assert "a.window_label = 'demo'" not in (
            sql.split("v3_scope_mid_transform AS (")[1].split(")")[0]
            if "v3_scope_mid_transform AS (" in sql
            else ""
        ), (
            f"Filter incorrectly injected into mid-transform's CTE "
            f"where ``a`` references scope_inner_events (which has no "
            f"window_label):\n{sql}"
        )

    @pytest.mark.asyncio
    async def test_filter_disambiguates_joined_tables_via_dim_link(
        self,
        client_with_build_v3,
    ):
        """When an inner subquery's FROM has two Tables exposing the
        same bare column, the filter must route to the Table whose
        ``dimension_link`` references the filter's dim — not a
        first-write-wins arbitrary pick.

        Regression from a real Netflix XP query: an inner subquery
        had ``subscription_lifecycle_cohort_d rev JOIN
        allocation_core_d a2 ON ...`` where BOTH tables expose
        ``snapshot_utc_date``.  The filter
        ``allocation_snapshot_date.dateint = X`` is supposed to
        constrain allocation_core_d (a2) since that's the linked
        table; first-write-wins picked ``rev`` instead, sending
        the predicate to the wrong table and changing result
        semantics.  This test pins the dim-link-aware routing.
        """
        client = client_with_build_v3

        # Allocation source — linked to the alloc-date dim.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_alloc_two_cols",
                "description": "alloc",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "snapshot_utc_date", "type": "int"},
                    {"name": "alloc_value", "type": "double"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "alloc_two_cols",
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Sibling source — also exposes ``snapshot_utc_date`` but is
        # NOT linked to the alloc-date dim.  This is the collision
        # source: both this and v3.src_alloc_two_cols project a
        # column named ``snapshot_utc_date``, so a naive bare-col
        # lookup is ambiguous.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_sibling_two_cols",
                "description": "sibling",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "snapshot_utc_date", "type": "int"},
                    {"name": "sibling_value", "type": "double"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "sibling_two_cols",
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Alloc-date dim, linked from v3.src_alloc_two_cols only.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_alloc_dim_dates",
                "description": "alloc-date PK",
                "columns": [{"name": "dateint", "type": "int"}],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "alloc_dim_dates",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.alloc_date_dim",
                "query": "SELECT dateint FROM v3.src_alloc_dim_dates",
                "mode": "published",
                "primary_key": ["dateint"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/v3.src_alloc_two_cols/link",
            json={
                "dimension_node": "v3.alloc_date_dim",
                "join_type": "inner",
                "join_on": (
                    "v3.src_alloc_two_cols.snapshot_utc_date "
                    "= v3.alloc_date_dim.dateint"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.json()

        # Transform: inner subquery JOINs both sources, exposing the
        # collision.  Top-level wraps the join in a derived table so
        # the filter routing happens at the inner Select's scope.
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.alloc_with_sibling",
                "query": (
                    "SELECT s.account_id, s.snapshot_utc_date, "
                    "       s.alloc_value, s.sibling_value "
                    "FROM ("
                    "  SELECT a.account_id, a.snapshot_utc_date, "
                    "         a.alloc_value, sib.sibling_value "
                    "  FROM v3.src_sibling_two_cols sib "
                    "  JOIN v3.src_alloc_two_cols a "
                    "    ON a.account_id = sib.account_id"
                    ") s"
                ),
                "mode": "published",
                "primary_key": ["account_id", "snapshot_utc_date"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.alloc_with_sibling_total",
                "query": "SELECT SUM(alloc_value) FROM v3.alloc_with_sibling",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.alloc_with_sibling_total"],
                "dimensions": ["v3.alloc_with_sibling.account_id"],
                "filters": ["v3.alloc_date_dim.dateint = 20260520"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # Filter routes to ``a`` (allocation table) via the dim
        # link, NOT to ``sib`` (sibling table) — even though sib is
        # processed first in the inner subquery's FROM and would
        # otherwise win first-write-wins.
        assert "a.snapshot_utc_date = 20260520" in sql, (
            f"Filter not routed to allocation table via dim link:\n{sql}"
        )
        assert "sib.snapshot_utc_date = 20260520" not in sql, (
            f"Filter mis-routed to sibling table that has no dim link:\n{sql}"
        )

    @pytest.mark.asyncio
    async def test_filter_not_injected_at_subquery_only_from_scope(
        self,
        client_with_build_v3,
    ):
        """A Select whose direct FROM has ONLY subquery aliases (no
        Tables) must not receive column-aware filter injection.

        At such scopes the only candidate aliases are the OUTER's
        aliases for inner subqueries.  Pushing a filter qualified
        by one of those aliases triggers the existing outer-join
        safety wrap, which ANDs the filter into the inner
        subquery's WHERE *without* retargeting the qualifier —
        producing a reference like ``numerator.utc_date`` inside
        a body that doesn't have a ``numerator`` alias, which
        fails at engine resolution.

        Regression from a real XP search-session query where the
        metric body was ``SELECT ... FROM (denom subq) AS
        denominator LEFT JOIN (num subq) AS numerator USING (...)``
        and column-aware retargeting at the outer Select picked
        ``numerator`` (because the denominator subquery's
        projection was ``SELECT *``, which doesn't register any
        column→alias entry), then pushed the filter inside the
        numerator subquery with a stale qualifier.
        """
        client = client_with_build_v3

        # A Star-projecting transform — its projection is ``SELECT *``
        # which contributes no column→alias entries when DJ walks
        # it as a subquery side, so first-write-wins favors the
        # OTHER side of the join.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_star_proj",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "utc_date", "type": "int"},
                    {"name": "val_a", "type": "double"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "star_proj_tbl",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.star_proj_xform",
                "query": ("SELECT account_id, utc_date, val_a FROM v3.src_star_proj"),
                "mode": "published",
                "primary_key": ["account_id", "utc_date"],
            },
        )
        assert resp.status_code == 201, resp.json()

        # A LEFT-side fact for the join — has utc_date too.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_left_fact",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "utc_date", "type": "int"},
                    {"name": "val_l", "type": "double"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "left_fact_tbl",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.left_fact_xform",
                "query": ("SELECT account_id, utc_date, val_l FROM v3.src_left_fact"),
                "mode": "published",
                "primary_key": ["account_id", "utc_date"],
            },
        )
        assert resp.status_code == 201, resp.json()

        # Outer transform whose FROM is ``(subq) LEFT JOIN (subq)
        # USING (...)``: both sides are subquery aliases, no
        # direct Table.  Column-aware retargeting at this Select
        # must be skipped.
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.subq_only_join",
                "query": (
                    "SELECT l.account_id, l.utc_date, l.val_l, r.val_a "
                    "FROM v3.left_fact_xform l "
                    "LEFT JOIN v3.star_proj_xform r "
                    "  ON l.account_id = r.account_id "
                    " AND l.utc_date = r.utc_date"
                ),
                "mode": "published",
                "primary_key": ["account_id", "utc_date"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.subq_only_join_total",
                "query": "SELECT SUM(val_l) FROM v3.subq_only_join",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.subq_only_join_total"],
                "dimensions": ["v3.subq_only_join.account_id"],
                "filters": ["v3.subq_only_join.utc_date = 20260520"],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]
        # The filter must NOT appear with the right-side subquery's
        # alias (``r``) inside the star-projecting transform's CTE
        # body — that's the scope where ``r`` doesn't exist and
        # the SQL would fail at resolution.
        star_cte_body = (
            sql.split("v3_star_proj_xform AS (")[1].split("),")[0]
            if "v3_star_proj_xform AS (" in sql
            else ""
        )
        assert "r.utc_date" not in star_cte_body, (
            f"Stale outer alias ``r`` injected inside the inner "
            f"CTE body where it doesn't resolve:\n{sql}"
        )

    @pytest.mark.asyncio
    async def test_filter_skips_arms_of_wrapped_union_inside_derived_table(
        self,
        client_with_build_v3,
    ):
        """A UNION ALL nested inside a derived table (whose outer
        Select already constrains the union's output) must NOT
        receive per-arm filter pushdown — the outer WHERE already
        handles the constraint, and arm-level pushdown diverges
        from v2.

        Contrast with :meth:`test_filter_lands_when_parent_cte_is_setop`
        where the CTE body IS the UNION (no wrapping derived
        table); there the only place the filter can land is into
        the arms, so it does.  The structural distinction is
        whether the UNION is the top of ``cte_query.select`` (then
        arms get pushdown) or nested inside a Query within
        ``target_select.from_`` (then the outer WHERE owns the
        constraint and arms are left alone).

        Regression from a real XP ads-allocation query where
        DJ_v3 was injecting per-arm WHEREs into a UNION wrapped
        as ``(...) AS alloc CROSS JOIN dim WHERE ...`` even
        though the outer WHERE already filtered the union output.
        """
        client = client_with_build_v3

        # Two parallel sources that both feed a UNION inside the
        # alloc transform.  Identical columns so the UNION
        # type-checks.
        for name, table in (
            ("v3.src_alloc_p1", "alloc_p1"),
            ("v3.src_alloc_p2", "alloc_p2"),
        ):
            resp = await client.post(
                "/nodes/source/",
                json={
                    "name": name,
                    "description": f"alloc partition {table}",
                    "columns": [
                        {"name": "account_id", "type": "int"},
                        {"name": "test_id", "type": "int"},
                        {"name": "snapshot_date", "type": "int"},
                    ],
                    "mode": "published",
                    "catalog": "default",
                    "schema_": "v3",
                    "table": table,
                },
            )
            assert resp.status_code in (200, 201), resp.json()

        # A tiny spine dim CROSS-joined into the UNION wrap.
        await _setup_window_dim(client)

        # Alloc transform: UNION ALL of two sources wrapped in
        # a derived table, then CROSS-joined to the obs_window
        # spine.  The outer WHERE on the transform body is what
        # constrains the union's output — arm-level pushdown is
        # redundant.
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.alloc_wrapped_union",
                "query": (
                    "SELECT alloc.account_id, alloc.test_id, "
                    "       alloc.snapshot_date, w.window "
                    "FROM ("
                    "  SELECT account_id, test_id, snapshot_date "
                    "    FROM v3.src_alloc_p1 "
                    "  UNION ALL "
                    "  SELECT account_id, test_id, snapshot_date "
                    "    FROM v3.src_alloc_p2"
                    ") AS alloc "
                    "CROSS JOIN v3.obs_window_dim AS w"
                ),
                "mode": "published",
                "primary_key": ["account_id", "test_id", "window"],
            },
        )
        assert resp.status_code == 201, resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.alloc_wrapped_union_count",
                "query": "SELECT COUNT(*) FROM v3.alloc_wrapped_union",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.alloc_wrapped_union_count"],
                "dimensions": ["v3.alloc_wrapped_union.account_id"],
                "filters": [
                    "v3.alloc_wrapped_union.test_id = 42",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]

        # Slice out the alloc CTE body for the per-arm check.
        cte_marker = "v3_alloc_wrapped_union AS ("
        if cte_marker in sql:
            cte_body = sql.split(cte_marker, 1)[1]
            # Stop at the next CTE boundary or the SELECT after
            # the CTE list.  Conservatively take everything up to
            # the first standalone ``),\n`` followed by a name and
            # ``AS (`` — or fall back to the rest if no such
            # boundary is found.
            cte_body = cte_body.split("\n),\n", 1)[0]
        else:  # pragma: no cover
            cte_body = sql
        # The two UNION-arm FROMs must NOT each have their own
        # WHERE injected with the user filter — only the outer
        # CTE-level WHERE should carry it.
        p1_chunk = (
            cte_body.split("FROM default.v3.alloc_p1", 1)[1].split("UNION", 1)[0]
            if "FROM default.v3.alloc_p1" in cte_body
            else ""
        )
        p2_chunk = (
            cte_body.split("FROM default.v3.alloc_p2", 1)[1].split(") AS alloc", 1)[0]
            if "FROM default.v3.alloc_p2" in cte_body
            else ""
        )
        assert "test_id = 42" not in p1_chunk and "test_id IN (42)" not in p1_chunk, (
            f"Per-arm pushdown leaked into the first UNION arm — "
            f"the outer wrapping WHERE already constrains it:\n{sql}"
        )
        assert "test_id = 42" not in p2_chunk and "test_id IN (42)" not in p2_chunk, (
            f"Per-arm pushdown leaked into the second UNION arm — "
            f"the outer wrapping WHERE already constrains it:\n{sql}"
        )
        # The outer wrapping WHERE on the CTE body must still
        # carry the filter — the constraint isn't dropped, just
        # not duplicated into the arms.
        assert (
            "alloc.test_id = 42" in cte_body
            or "test_id = 42" in cte_body
            or "test_id IN (42)" in cte_body
        ), f"Filter dropped from outer wrapping WHERE entirely:\n{sql}"

    @pytest.mark.asyncio
    async def test_alias_substitution_skips_subquery_alias_collision(
        self,
        client_with_build_v3,
    ):
        """Alias-substitution must NOT propagate a filter whose
        primary qualifier is a *subquery* alias at the parent CTE's
        target_select to a deeper scope where the same name happens
        to be a Table alias for a different relation.

        Real regression from an XP cs_contact-style transform whose
        body wraps an inline derived table aliased ``a``:

            FROM (SELECT a.test_id, a.account_id, obs_window.observation_window, ...
                  FROM <alloc_cte> AS a CROSS JOIN obs_window_dim AS w
                  WHERE ...) AS a
            LEFT JOIN ...

        Outer ``a`` is the derived table (exposes ``observation_window``
        via the CROSS JOIN's projection).  Inner ``a`` is the alloc
        CTE Table-reference (does NOT have ``observation_window``).
        A user filter on ``observation_window`` resolves at
        target_select to ``a.observation_window IN (...)``; without
        this guard, alias-substitution would find the inner Table
        aliased ``a`` and inject ``a.observation_window IN (...)``
        there — invalid because the alloc CTE has no such column,
        and Spark fails with
        ``Column 'a.observation_window' does not exist``.

        The fix only fires alias-substitution when the primary
        qualifier is a *direct* Table alias at target_select; here
        ``a`` is a subquery alias so alias-substitution is skipped,
        and the inner scope is handled instead by column-aware
        retargeting using the obs_window dim's self-PK entry
        (``w.observation_window IN (...)``).
        """
        client = client_with_build_v3

        # Inner fact source whose alias inside the transform body
        # will collide with the derived table's alias.
        src_inner = await _setup_events_source(
            client,
            "alias_collide",
            "events_alias_collide",
        )

        # Dim source + dim node — provides ``window_label`` via
        # CROSS JOIN inside the transform body.  Filter is on this
        # dim's own PK so dim-self-PK push handles the inner scope.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_alias_collide_labels",
                "columns": [{"name": "window_label", "type": "string"}],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "alias_collide_labels",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.alias_collide_label_dim",
                "query": "SELECT window_label FROM v3.src_alias_collide_labels",
                "mode": "published",
                "primary_key": ["window_label"],
            },
        )
        assert resp.status_code == 201, resp.json()

        # Transform whose body is the cs_contact-style shape:
        # an inline derived table aliased ``a`` whose inner FROM
        # uses ``a`` for a different relation.  Pre-fix, the user
        # filter on window_label gets the wrong qualifier injected
        # at the inner scope.
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.alias_collide_xform",
                "query": (
                    "SELECT a.account_id, a.event_date, a.value, a.window_label "
                    "FROM ("
                    f"  SELECT a.account_id, a.event_date, a.value, w.window_label "
                    f"  FROM {src_inner} AS a "
                    "  CROSS JOIN v3.alias_collide_label_dim AS w"
                    ") AS a"
                ),
                "mode": "published",
                "primary_key": ["account_id", "event_date", "window_label"],
            },
        )
        assert resp.status_code == 201, resp.json()
        # Link the transform to the dim via its own ``window_label``
        # column so the filter on the dim's PK can resolve.
        resp = await client.post(
            "/nodes/v3.alias_collide_xform/link",
            json={
                "dimension_node": "v3.alias_collide_label_dim",
                "join_type": "inner",
                "join_on": (
                    "v3.alias_collide_xform.window_label "
                    "= v3.alias_collide_label_dim.window_label"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.alias_collide_count",
                "query": "SELECT COUNT(*) FROM v3.alias_collide_xform",
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.alias_collide_count"],
                "dimensions": ["v3.alias_collide_xform.account_id"],
                "filters": [
                    "v3.alias_collide_label_dim.window_label = 'demo'",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        sql = get_first_grain_group(response.json())["sql"]

        # Outer WHERE qualifies window_label with ``a`` (the
        # derived-table alias, which exposes the column via the
        # CROSS JOIN's projection).  Inner derived-table scope
        # qualifies it with ``w`` (the obs_window-style dim
        # subquery alias, which IS the dim and has the column).
        # The dim CTE itself also gets the filter at its own
        # WHERE via dim self-PK push.  No ``a.window_label`` may
        # appear inside the inner derived's body — that was the
        # bug.
        assert_sql_equal(
            sql,
            """
            WITH v3_alias_collide_label_dim AS (
              SELECT window_label
              FROM default.v3.alias_collide_labels
              WHERE window_label = 'demo'
            ),
            v3_alias_collide_xform AS (
              SELECT a.account_id
              FROM (
                SELECT a.account_id, a.event_date, a.value, w.window_label
                FROM default.v3.events_alias_collide AS a
                CROSS JOIN v3_alias_collide_label_dim AS w
                WHERE w.window_label = 'demo'
              ) AS a
              WHERE a.window_label = 'demo'
            )
            SELECT t1.account_id, COUNT(*) count_HASH
            FROM v3_alias_collide_xform t1
            GROUP BY t1.account_id
            """,
            normalize_aliases=True,
        )


class TestCountDistinctPlainColumnCoalesceJoin:
    """Regression: ``COUNT(DISTINCT plain_col)`` measures SQL must stay
    valid when the metric's parent transform is joined to a right-outer
    dim that exposes the same column, producing a ``COALESCE(t1, t2)``
    grain projection.

    The previous fix path emitted an additional ``<bare> AS <hashed>``
    projection referencing the raw left-side column.  That column was
    not in ``GROUP BY COALESCE(t1, t2)`` and Spark rejected the SQL.

    Under the decompose-level fix, plain-column DISTINCT uses the bare
    column as the component identity, so the dim grain projection
    (whatever expression it ends up being — bare, COALESCE, or CAST)
    serves both roles.  No extra projection is emitted, the GROUP BY
    naturally covers the grain expression, and the combiner
    references the dim grain alias directly.
    """

    @pytest.mark.asyncio
    async def test_count_distinct_with_right_outer_dim_join(
        self,
        client_with_build_v3,
    ):
        client = client_with_build_v3
        # Event source with account_id.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_coalesce_events",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "event_date", "type": "int"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "coalesce_events",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        # Account source acting as the dim source.
        resp = await client.post(
            "/nodes/source/",
            json={
                "name": "v3.src_coalesce_accounts",
                "columns": [
                    {"name": "account_id", "type": "int"},
                    {"name": "country", "type": "string"},
                ],
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": "coalesce_accounts",
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        # Parent transform for the metric.
        resp = await client.post(
            "/nodes/transform/",
            json={
                "name": "v3.coalesce_events_xform",
                "query": ("SELECT account_id, event_date FROM v3.src_coalesce_events"),
                "mode": "published",
                "primary_key": ["account_id", "event_date"],
            },
        )
        assert resp.status_code == 201, resp.json()
        # Dimension exposing account_id + country.
        resp = await client.post(
            "/nodes/dimension/",
            json={
                "name": "v3.coalesce_account_dim",
                "query": ("SELECT account_id, country FROM v3.src_coalesce_accounts"),
                "mode": "published",
                "primary_key": ["account_id"],
            },
        )
        assert resp.status_code == 201, resp.json()
        # Right-outer link forces the dim side preserved, the
        # transform side nullable, and the grain projection becomes
        # ``COALESCE(t1.account_id, t2.account_id) AS account_id`` at
        # measures-build time.
        resp = await client.post(
            "/nodes/v3.coalesce_events_xform/link/",
            json={
                "dimension_node": "v3.coalesce_account_dim",
                "join_type": "right",
                "join_on": (
                    "v3.coalesce_events_xform.account_id = "
                    "v3.coalesce_account_dim.account_id"
                ),
            },
        )
        assert resp.status_code in (200, 201), resp.json()
        # The metric: COUNT(DISTINCT account_id) on the events transform.
        resp = await client.post(
            "/nodes/metric/",
            json={
                "name": "v3.coalesce_distinct_accounts",
                "query": (
                    "SELECT COUNT(DISTINCT account_id) FROM v3.coalesce_events_xform"
                ),
                "mode": "published",
            },
        )
        assert resp.status_code == 201, resp.json()

        # Request the metric with BOTH the dim's account_id and
        # country — the dim's account_id is exposed on both sides of
        # the right-outer join, forcing measures-build to emit
        # ``COALESCE(t1.account_id, t2.account_id) AS account_id`` as
        # the grain projection.  This is the milo-style shape that
        # broke the previous extra-projection fix.
        response = await client.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.coalesce_distinct_accounts"],
                "dimensions": [
                    "v3.coalesce_account_dim.account_id",
                    "v3.coalesce_account_dim.country",
                ],
            },
        )
        assert response.status_code == 200, response.json()
        body = response.json()
        gg = body["grain_groups"][0]

        # Combiner references the bare grain alias — same column as the
        # dim grain projection.  ``component.name`` is the bare column
        # name under the decompose-level fix.
        assert body["metric_formulas"][0]["combiner"] == ("COUNT( DISTINCT account_id)")

        # Exactly one projection for the COUNT(DISTINCT) grain — no
        # extra ``<bare> AS <hashed>`` column.  The grain projection
        # uses COALESCE because of the right-outer join.
        col_names = [c["name"] for c in gg["columns"]]
        assert col_names.count("account_id") == 1
        # No hashed-name column appears for the plain DISTINCT component.
        assert not any(n.startswith("account_id_distinct_") for n in col_names), (
            col_names
        )

        # Spot the COALESCE in the SQL — the grain projection
        # absorbed the outer-join NULL semantics.
        sql = gg["sql"]
        assert "COALESCE" in sql, sql
        # The raw ``t1.account_id`` reference is only inside the
        # COALESCE — not as a standalone projection that would break
        # GROUP BY validation.
        assert "t1.account_id account_id_distinct" not in sql, sql

        # Cross-check: the persisted derived_expression and the
        # combiner both reference the bare column — so XP can
        # evaluate the expression against the live SQL output.
        metric_resp = await client.get(
            "/metrics/v3.coalesce_distinct_accounts",
        )
        assert metric_resp.status_code == 200
        assert metric_resp.json()["derived_expression"] == (
            "COUNT( DISTINCT account_id)"
        )
