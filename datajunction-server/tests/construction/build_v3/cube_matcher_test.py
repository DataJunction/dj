"""
Tests for cube_matcher module using the BUILD_V3 example data.

These tests create actual cubes via the API and test the cube matching
and SQL generation functions with real database queries rather than mocks.

Uses function-scoped sessions for test isolation.
"""

import time
from types import SimpleNamespace

import pytest

from datajunction_server.config import Settings
from datajunction_server.construction.build_v3.builder import build_metrics_sql
from datajunction_server.construction.build_v3.cube_matcher import (
    stale_cube_warning,
    _build_mat_col_lookup,
    _materialized_dimension_column,
    build_sql_from_cube,
    build_synthetic_grain_group,
    find_matching_cube,
    resolve_dialect_and_engine_for_metrics,
    validate_pinned_cube_covers_filters,
)
from datajunction_server.construction.build_v3.decomposition import (
    decompose_and_group_metrics,
)
from datajunction_server.construction.build_v3.loaders import load_nodes
from datajunction_server.construction.build_v3.types import BuildContext
from datajunction_server.construction.build_v3.utils import (
    extract_filter_dimension_refs,
)
from datajunction_server.database.node import Node
from datajunction_server.errors import DJInvalidInputException, ErrorCode
from datajunction_server.models.decompose import Aggregability
from datajunction_server.models.dialect import Dialect
from tests.construction.build_v3 import assert_sql_equal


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


async def _create_daily_balance_index_metric(client_with_build_v3):
    """Create a derived metric that depends on the semi-additive balance."""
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


def test_materialized_dimension_lookup_preserves_roles():
    """Two roles with one short name resolve to distinct physical columns."""
    cube = SimpleNamespace(
        materializations=[
            SimpleNamespace(
                config={
                    "combiners": [
                        {
                            "columns": [
                                {
                                    "column": "v3.date.date_id[order]",
                                    "name": "date_id_order",
                                },
                                {
                                    "column": "v3.date.date_id[ship]",
                                    "name": "date_id_ship",
                                },
                            ],
                        },
                    ],
                },
            ),
        ],
    )
    lookup = _build_mat_col_lookup(cube)

    assert (
        _materialized_dimension_column(
            lookup,
            "v3.date.date_id[order]",
            "date_id_order_default",
        )
        == "date_id_order"
    )
    assert (
        _materialized_dimension_column(
            lookup,
            "v3.date.date_id[ship]",
            "date_id_ship_default",
        )
        == "date_id_ship"
    )


def test_fused_lookup_does_not_share_short_names():
    """
    A fused config keys ``column`` by short name. Two columns with one short
    name must each resolve by their full reference, and the shared short name
    must not resolve to either of them.
    """
    cube = SimpleNamespace(
        materializations=[
            SimpleNamespace(
                config={
                    "combiners": [
                        {
                            "columns": [
                                {
                                    "name": "name",
                                    "column": "name",
                                    "semantic_entity": "v3.customer.name",
                                    "semantic_type": "dimension",
                                },
                                {
                                    "name": "product_name",
                                    "column": "name",
                                    "semantic_entity": "v3.product.name",
                                    "semantic_type": "dimension",
                                },
                                # A count-distinct grain column with the same
                                # short name as the dimension below.
                                {
                                    "name": "customer_id",
                                    "column": "customer_id",
                                    "semantic_entity": "v3.customer.customer_id",
                                    "semantic_type": "dimension",
                                },
                                {
                                    "name": "order_details_customer_id",
                                    "column": "customer_id",
                                    "semantic_entity": "v3.order_details.customer_id",
                                    "semantic_type": "dimension",
                                },
                                {
                                    "name": "category",
                                    "column": "category",
                                    "semantic_entity": "v3.product.category",
                                    "semantic_type": "dimension",
                                },
                            ],
                        },
                    ],
                },
            ),
        ],
    )
    lookup = _build_mat_col_lookup(cube)

    assert lookup == {
        "v3.customer.name": "name",
        "v3.product.name": "product_name",
        "v3.customer.customer_id": "customer_id",
        "v3.order_details.customer_id": "order_details_customer_id",
        "v3.product.category": "category",
        "category": "category",
    }
    assert _materialized_dimension_column(lookup, "v3.customer.name", "name") == "name"
    assert (
        _materialized_dimension_column(lookup, "v3.product.name", "product_name")
        == "product_name"
    )
    assert (
        _materialized_dimension_column(lookup, "v3.customer.customer_id", "x")
        == "customer_id"
    )


@pytest.mark.asyncio
async def test_resolve_dialect_requires_metric_or_dimension():
    with pytest.raises(DJInvalidInputException, match="metric or dimension"):
        await resolve_dialect_and_engine_for_metrics(
            session=None,  # type: ignore[arg-type]
            metrics=[],
            dimensions=[],
            use_materialized=False,
        )


@pytest.mark.asyncio
async def test_pinned_cube_validation_uses_loaded_metric_revisions(monkeypatch):
    """Pinned validation must not lazy-load each metric revision's node."""

    async def no_reaggregate_requirements(*_args, **_kwargs):
        return []

    monkeypatch.setattr(
        "datajunction_server.construction.build_v3.cube_matcher."
        "_reaggregate_requirements_for_metrics_if_needed",
        no_reaggregate_requirements,
    )

    async def no_fanout_risks(*_args, **_kwargs):
        return ()

    monkeypatch.setattr(
        "datajunction_server.construction.build_v3.cube_matcher.cube_fanout_risks",
        no_fanout_risks,
    )
    cube = SimpleNamespace(
        name="v3.test_cube",
        cube_dimensions=lambda: [],
        metric_node_revisions=lambda: [
            SimpleNamespace(name="v3.total_revenue", reaggregate=None),
        ],
    )

    await validate_pinned_cube_covers_filters(
        session=None,  # type: ignore[arg-type]
        cube=cube,
        dimensions=[],
        filters=[],
    )


class TestExtractFilterDimensionRefs:
    """Unit tests for the shared filter-dimension extraction helper.

    These are pure/DB-free and cover predicate shapes that could otherwise be
    silent no-ops in cube coverage: IN, BETWEEN, function-wrapped columns, and
    role subscripts.
    """

    def test_extracts_qualified_only(self):
        """Only namespaced (node.column) refs are returned; bare cols dropped."""
        refs = extract_filter_dimension_refs(
            [
                "v3.product.category = 'Electronics'",
                # A bare column ref has no owning node — must be dropped.
                "status = 'active'",
            ],
        )
        assert refs == ["v3.product.category"]

    def test_empty(self):
        """No filters -> no refs."""
        assert extract_filter_dimension_refs(None) == []
        assert extract_filter_dimension_refs([]) == []

    def test_in_predicate(self):
        """IN predicates expose their column ref."""
        assert extract_filter_dimension_refs(
            ["v3.product.category IN ('Electronics', 'Clothing')"],
        ) == ["v3.product.category"]

    def test_between_predicate(self):
        """BETWEEN predicates expose their column ref."""
        assert extract_filter_dimension_refs(
            ["v3.product.subcategory BETWEEN 'A' AND 'M'"],
        ) == ["v3.product.subcategory"]

    def test_function_wrapped_column(self):
        """A column wrapped in a function (e.g. UPPER(...)) is still extracted."""
        assert extract_filter_dimension_refs(
            ["UPPER(v3.product.category) = 'ELECTRONICS'"],
        ) == ["v3.product.category"]

    def test_role_subscript_is_preserved(self):
        """Role-qualified refs keep their [role] suffix (role-sensitive coverage)."""
        assert extract_filter_dimension_refs(
            ["v3.date.date_id[order] = 20240101"],
        ) == ["v3.date.date_id[order]"]

    def test_multiple_refs_deduped(self):
        """Refs across predicates are collected and de-duplicated."""
        refs = extract_filter_dimension_refs(
            [
                "v3.product.category = 'Electronics'",
                "v3.product.category != 'Books' AND v3.product.subcategory = 'X'",
            ],
        )
        assert refs == ["v3.product.category", "v3.product.subcategory"]


class TestFindMatchingCube:
    """Tests for find_matching_cube"""

    @pytest.mark.asyncio
    async def test_returns_none_when_no_metrics_requested(
        self,
        session,
    ):
        """Should return None when no metrics are requested."""
        result = await find_matching_cube(
            session,
            metrics=[],
            dimensions=["v3.product.category"],
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_no_cubes_exist_for_metric(
        self,
        client_with_build_v3,
        session,
    ):
        """Should return None when no cubes contain the requested metric."""
        result = await find_matching_cube(
            session,
            metrics=["v3.page_view_count"],  # No cube has this metric
            dimensions=["v3.product.category"],
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_for_nonexistent_metric(
        self,
        session,
    ):
        """Should return None for metrics that don't exist."""
        result = await find_matching_cube(
            session,
            metrics=["v3.nonexistent_metric"],
            dimensions=[],
        )
        assert result is None

    # --------------------------------------------
    # Tests for find_matching_cube with cubes that have availability set
    # --------------------------------------------

    @pytest.mark.asyncio
    async def test_finds_cube_with_availability(
        self,
        client_with_build_v3,
        session,
    ):
        """Should find cube that has availability state set."""
        # Create a cube
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_with_avail",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube with availability",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_with_avail/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "test_cube_with_avail",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Now find the cube
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
        )

        assert result is not None
        assert result.name == "v3.test_cube_with_avail"
        assert result.availability is not None

    @pytest.mark.asyncio
    async def test_skips_cube_without_availability(
        self,
        client_with_build_v3,
        session,
    ):
        """Should skip cubes that don't have availability set (default behavior)."""
        # Create a cube WITHOUT availability
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_no_avail",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube without availability",
            },
        )
        assert response.status_code == 201, response.json()

        # Don't set availability - cube should NOT be found with default require_availability=True
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
        )

        assert result is None

    @pytest.mark.asyncio
    async def test_finds_cube_without_availability_when_not_required(
        self,
        client_with_build_v3,
        session,
    ):
        """Should find cubes without availability when require_availability=False."""
        # Create a cube WITHOUT availability
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_no_avail_optional",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube without availability (optional check)",
            },
        )
        assert response.status_code == 201, response.json()

        # Don't set availability - cube SHOULD be found with require_availability=False
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            require_availability=False,
        )

        assert result is not None
        assert result.name == "v3.test_cube_no_avail_optional"
        assert result.availability is None

    @pytest.mark.asyncio
    async def test_require_availability_true_is_default(
        self,
        client_with_build_v3,
        session,
    ):
        """Should require availability by default (backward compatibility)."""
        # Create a cube WITHOUT availability
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_default_check",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test default require_availability behavior",
            },
        )
        assert response.status_code == 201, response.json()

        # Calling without the parameter should skip cubes without availability
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            # Not passing require_availability - should default to True
        )

        assert result is None

    @pytest.mark.asyncio
    async def test_empty_dimensions_finds_cube(
        self,
        client_with_build_v3,
        session,
    ):
        """Should find cube even with empty dimensions list (global aggregation)."""
        # Create cube
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_empty_dims",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube for empty dimensions query",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_empty_dims/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "test_cube_empty_dims",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Query with empty dimensions - should still find the cube
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=[],
        )

        assert result is not None
        assert result.name == "v3.test_cube_empty_dims"

    # --------------------------------------------
    # Tests for dimension coverage in cube matching.
    # --------------------------------------------

    @pytest.mark.asyncio
    async def test_cube_must_cover_all_requested_dimensions(
        self,
        client_with_build_v3,
        session,
    ):
        """Should return None if no cube covers all requested dimensions."""
        # Create cube with only one dimension
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_single_dim",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube with single dimension",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_single_dim/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "test_cube_single_dim",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Query with dimension not in cube - should NOT find
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.product.category",
                "v3.product.name",  # Not in the cube
            ],
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_cube_with_superset_dimensions_is_found(
        self,
        client_with_build_v3,
        session,
    ):
        """Should find cube that has superset of requested dimensions."""
        # Create cube with multiple dimensions
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_multi_dim",
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.product.subcategory",
                ],
                "mode": "published",
                "description": "Cube with multiple dimensions",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_multi_dim/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "test_cube_multi_dim",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Query with subset of cube's dimensions - should find (roll-up possible)
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],  # Subset of cube dims
        )

        assert result is not None
        assert result.name == "v3.test_cube_multi_dim"

    # --------------------------------------------
    # Tests for metric coverage in cube matching.
    # --------------------------------------------

    @pytest.mark.asyncio
    async def test_cube_must_contain_all_requested_metrics(
        self,
        client_with_build_v3,
        session,
    ):
        """Should return None if no available cube contains all requested metrics."""
        # Create cube with only one metric
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_one_metric",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube with one metric",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_one_metric/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "test_cube_one_metric",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Query with two metrics - cube only has one
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.product.category"],
        )

        # Should NOT find since cube doesn't have total_quantity
        assert result is None

    @pytest.mark.asyncio
    async def test_cube_with_multiple_metrics_is_found(
        self,
        client_with_build_v3,
        session,
    ):
        """Should find cube that contains all requested metrics."""
        # Create cube with multiple metrics
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_multi_metric",
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube with multiple metrics",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_multi_metric/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "test_cube_multi_metric",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Query with both metrics - should find
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.product.category"],
        )

        assert result is not None
        assert result.name == "v3.test_cube_multi_metric"

    #  --------------------------------------------
    # Tests for cube selection preference (smallest grain).
    # --------------------------------------------

    @pytest.mark.asyncio
    async def test_prefers_smallest_grain_cube(
        self,
        client_with_build_v3,
        session,
    ):
        """Should prefer cube with smallest grain (fewer dimensions) for less roll-up."""
        valid_through_ts = int(time.time() * 1000)

        # Create small grain cube
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_small_grain",
                "metrics": ["v3.order_count"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Small grain cube",
            },
        )
        assert response.status_code == 201, response.json()

        response = await client_with_build_v3.post(
            "/data/v3.test_cube_small_grain/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "test_cube_small_grain",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Create large grain cube
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_large_grain",
                "metrics": ["v3.order_count"],
                "dimensions": [
                    "v3.product.category",
                    "v3.product.subcategory",
                    "v3.product.name",
                ],
                "mode": "published",
                "description": "Large grain cube",
            },
        )
        assert response.status_code == 201, response.json()

        response = await client_with_build_v3.post(
            "/data/v3.test_cube_large_grain/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "test_cube_large_grain",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Query should prefer smaller grain
        result = await find_matching_cube(
            session,
            metrics=["v3.order_count"],
            dimensions=["v3.product.category"],
        )

        assert result is not None
        assert result.name == "v3.test_cube_small_grain"

    @pytest.mark.asyncio
    async def test_uses_larger_grain_when_needed(
        self,
        client_with_build_v3,
        session,
    ):
        """Should use larger grain cube when smaller one doesn't cover dimensions."""
        valid_through_ts = int(time.time() * 1000)

        # Create small grain cube
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_small",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Small grain cube",
            },
        )
        assert response.status_code == 201, response.json()

        response = await client_with_build_v3.post(
            "/data/v3.test_cube_small/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "test_cube_small",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Create large grain cube with additional dimension
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_large",
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.product.subcategory",
                ],
                "mode": "published",
                "description": "Large grain cube",
            },
        )
        assert response.status_code == 201, response.json()

        response = await client_with_build_v3.post(
            "/data/v3.test_cube_large/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "test_cube_large",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Query with dimension only in large cube
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.product.category",
                "v3.product.subcategory",
            ],
        )

        assert result is not None
        assert result.name == "v3.test_cube_large"

    # --------------------------------------------
    # Tests for filter-dimension coverage in cube matching (GitHub issue: a
    # FILTER on a dimension the cube doesn't materialize must not match the cube,
    # otherwise the generated Druid SQL references a missing column).
    # --------------------------------------------

    @pytest.mark.asyncio
    async def test_rejects_cube_when_filter_dim_not_covered(
        self,
        client_with_build_v3,
        session,
    ):
        """Should NOT match a cube when a filter references an uncovered dim.

        The cube only materializes ``v3.product.category``. A query with no
        requested dimensions but a filter on ``v3.product.subcategory`` (which
        the cube does not materialize) must be rejected — otherwise the cube
        SQL would reference a column that doesn't exist in the Druid table.
        """
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_filter_coverage",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube for filter-coverage matching",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_filter_coverage/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_filter_coverage",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # No requested dimensions, but a filter on an uncovered dimension.
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=[],
            filters=["v3.product.subcategory = 'Smartphones'"],
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_bare_column_filter_imposes_no_coverage(
        self,
        client_with_build_v3,
        session,
    ):
        """A filter with only bare (non-namespaced) column refs yields no required
        dimensions, so an otherwise-covered cube still matches (exercises the
        'no namespaced refs' branch in _required_filter_dimensions)."""
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_bare_filter",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube for bare-column-filter coverage",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_bare_filter/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_bare_filter",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # "1 = 1" has no column refs at all -> no required filter dims.
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=["1 = 1"],
        )
        assert result is not None
        assert result.name == "v3.test_cube_bare_filter"

    @pytest.mark.asyncio
    async def test_matches_cube_when_filter_dim_is_covered(
        self,
        client_with_build_v3,
        session,
    ):
        """Should still match when the filter references a covered dimension.

        The filter is on ``v3.product.subcategory`` which the cube DOES
        materialize (even though it isn't a requested grouping dimension), so
        the cube remains a valid match.
        """
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_filter_covered",
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.product.subcategory",
                ],
                "mode": "published",
                "description": "Cube covering the filtered dimension",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_filter_covered/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_filter_covered",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=["v3.product.subcategory = 'Smartphones'"],
        )
        assert result is not None
        assert result.name == "v3.test_cube_filter_covered"

    @pytest.mark.asyncio
    async def test_filter_on_uncovered_dim_falls_back_to_metric_engine(
        self,
        client_with_build_v3,
        session,
    ):
        """End-to-end: a filter on an uncovered dim must fall back off the cube.

        Regression for the AHT-style bug: a metrics query that only FILTERS on a
        dimension the matched cube does not materialize used to match the cube
        and emit Druid SQL referencing a missing column. It must instead fall
        back to the metric's own (Trino) engine and produce valid SQL that reads
        from the fact source, not the cube table.
        """
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_fallback",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube that must NOT be used for the uncovered filter",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_fallback/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_fallback",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Filter references a dimension the cube does NOT materialize; with
        # dialect auto-detection, build_metrics_sql should reject the cube and
        # fall back to Trino rather than emitting cube SQL with a missing column.
        result = await build_metrics_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=[],
            filters=["v3.product.subcategory = 'Smartphones'"],
            use_materialized=True,
        )

        assert result is not None
        assert result.sql is not None
        # The generated SQL must NOT read from the cube's materialized table...
        assert "cube_fallback" not in result.sql
        assert result.cube_name is None
        # ...and must instead read the fact source that backs v3.total_revenue,
        # joining the product dimension so the subcategory filter is valid.
        sql_lower = result.sql.lower()
        assert "order_details" in sql_lower, result.sql
        assert "join" in sql_lower and "product" in sql_lower, result.sql
        # The subcategory filter must still be applied.
        assert "subcategory" in sql_lower

    @pytest.mark.asyncio
    async def test_metric_having_filter_still_matches_cube(
        self,
        client_with_build_v3,
        session,
    ):
        """A metric-threshold (HAVING) filter must NOT reject an otherwise-covered cube.

        Regression: ``v3.total_revenue > 100`` references a METRIC node, not a
        dimension the cube must materialize (it's applied as HAVING on the
        aggregated result). Treating it as a required dimension would wrongly
        reject the cube and force a fallback even though the cube fully covers
        the query.
        """
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_having_filter",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube for HAVING-filter matching",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_having_filter/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_having_filter",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=["v3.total_revenue > 100"],
        )
        assert result is not None
        assert result.name == "v3.test_cube_having_filter"

    @pytest.mark.asyncio
    async def test_rejects_when_filter_role_differs_from_cube_role(
        self,
        client_with_build_v3,
        session,
    ):
        """Role-sensitive filter coverage: a cube materialized for one role must
        NOT match a filter that needs a different role of the same column."""
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_role_order",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "mode": "published",
                "description": "Cube materialized for the order role",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_role_order/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_role_order",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Filter needs the ship role — the cube only has the order role.
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=[],
            filters=["v3.date.date_id[ship] = 20240101"],
        )
        assert result is None

        # Same role as the cube -> matches.
        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=[],
            filters=["v3.date.date_id[order] = 20240101"],
        )
        assert result is not None
        assert result.name == "v3.test_cube_role_order"

    @pytest.mark.asyncio
    async def test_unparseable_filter_fails_safe(
        self,
        client_with_build_v3,
        session,
        monkeypatch,
    ):
        """If a filter can't be parsed, coverage can't be proven -> reject (fail safe).

        We can't easily craft a string that the parser rejects but the router
        accepts, so we force ``extract_filter_dimension_refs`` to raise and assert
        the matcher declines rather than fails open onto the cube.
        """
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_failsafe",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube for fail-safe test",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_failsafe/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_failsafe",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        def _boom(_filters):
            raise ValueError("unparseable filter")

        monkeypatch.setattr(
            "datajunction_server.construction.build_v3.cube_matcher."
            "extract_filter_dimension_refs",
            _boom,
        )

        result = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=["v3.product.category = 'Electronics'"],
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_pinned_cube_uncovered_filter_raises(
        self,
        client_with_build_v3,
        session,
    ):
        """A pinned cube that doesn't cover a filtered dim must fail LOUD.

        find_matching_cube's coverage check is bypassed when a cube is pinned,
        so validate_pinned_cube_covers_filters guards that path with a clear error.
        """
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_pinned",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Pinned cube missing the filtered dimension",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_pinned/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_pinned",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        # Uncovered filter -> raises.
        with pytest.raises(DJInvalidInputException) as exc:
            await validate_pinned_cube_covers_filters(
                session,
                cube,
                dimensions=[],
                filters=["v3.product.subcategory = 'Smartphones'"],
            )
        assert "does not cover" in str(exc.value)

        # Covered filter (a HAVING metric filter imposes no coverage) -> no raise.
        await validate_pinned_cube_covers_filters(
            session,
            cube,
            dimensions=["v3.product.category"],
            filters=["v3.total_revenue > 100"],
        )

    @pytest.mark.asyncio
    async def test_validate_pinned_cube_unparseable_filter_raises(
        self,
        client_with_build_v3,
        session,
        monkeypatch,
    ):
        """Pinned-cube validation also fails loud on an unparseable filter."""
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_pinned_failsafe",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Pinned cube for unparseable-filter validation",
            },
        )
        assert response.status_code == 201, response.json()
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            require_availability=False,
        )
        assert cube is not None

        def _boom(_filters):
            raise ValueError("unparseable filter")

        monkeypatch.setattr(
            "datajunction_server.construction.build_v3.cube_matcher."
            "extract_filter_dimension_refs",
            _boom,
        )
        with pytest.raises(DJInvalidInputException) as exc:
            await validate_pinned_cube_covers_filters(
                session,
                cube,
                dimensions=[],
                filters=["v3.product.category = 'Electronics'"],
            )
        assert "could not be parsed" in str(exc.value)

    @pytest.mark.asyncio
    async def test_reaggregate_cube_missing_protected_dimension_not_matched(
        self,
        client_with_build_v3,
        session,
    ):
        """A materialized cube that dropped a semi-additive protected dimension
        is not safe to auto-route to."""
        await _create_daily_balance_metric(client_with_build_v3)
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_daily_balance_category_cube",
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Category cube missing semi-additive protected grain",
            },
        )
        assert response.status_code == 201, response.json()

        response = await client_with_build_v3.post(
            "/data/v3.test_daily_balance_category_cube/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "daily_balance_category_cube",
                "valid_through_ts": int(time.time() * 1000),
            },
        )
        assert response.status_code == 200, response.json()

        result = await find_matching_cube(
            session,
            metrics=["v3.daily_balance"],
            dimensions=["v3.product.category"],
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_reaggregate_unsafe_cube_falls_back_to_live_sql(
        self,
        client_with_build_v3,
        session,
    ):
        """An unsafe materialized cube is ignored, leaving the live path usable."""
        await _create_daily_balance_metric(client_with_build_v3)
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_daily_balance_live_fallback_cube",
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Unsafe cube for live fallback",
            },
        )
        assert response.status_code == 201, response.json()

        response = await client_with_build_v3.post(
            "/data/v3.test_daily_balance_live_fallback_cube/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "daily_balance_live_fallback_cube",
                "valid_through_ts": int(time.time() * 1000),
            },
        )
        assert response.status_code == 200, response.json()

        result = await build_metrics_sql(
            session=session,
            metrics=["v3.daily_balance"],
            dimensions=["v3.product.category"],
        )

        assert result.cube_name is None
        assert "daily_balance_live_fallback_cube" not in result.sql
        assert "MAX_BY(" in result.sql
        assert "date_id_order" in result.sql

    @pytest.mark.asyncio
    async def test_derived_reaggregate_cube_missing_protected_dimension_not_matched(
        self,
        client_with_build_v3,
        session,
    ):
        """Derived metric cubes inherit base semi-additive materialization needs."""
        await _create_daily_balance_metric(client_with_build_v3)
        await _create_daily_balance_index_metric(client_with_build_v3)
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_daily_balance_index_category_cube",
                "metrics": ["v3.daily_balance_index"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Derived cube missing semi-additive protected grain",
            },
        )
        assert response.status_code == 201, response.json()

        response = await client_with_build_v3.post(
            "/data/v3.test_daily_balance_index_category_cube/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "daily_balance_index_category_cube",
                "valid_through_ts": int(time.time() * 1000),
            },
        )
        assert response.status_code == 200, response.json()

        result = await find_matching_cube(
            session,
            metrics=["v3.daily_balance_index"],
            dimensions=["v3.product.category"],
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_pinned_reaggregate_cube_missing_protected_dimension_raises(
        self,
        client_with_build_v3,
        session,
    ):
        """Pinned cube validation also blocks unsafe semi-additive materialization."""
        await _create_daily_balance_metric(client_with_build_v3)
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_daily_balance_pinned_unsafe_cube",
                "metrics": ["v3.daily_balance"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Pinned unsafe semi-additive cube",
            },
        )
        assert response.status_code == 201, response.json()
        cube_node = await Node.get_cube_by_name(
            session,
            "v3.test_daily_balance_pinned_unsafe_cube",
        )
        assert cube_node and cube_node.current

        with pytest.raises(DJInvalidInputException) as exc:
            await validate_pinned_cube_covers_filters(
                session,
                cube_node.current,
                dimensions=["v3.product.category"],
                filters=[],
                metrics=["v3.daily_balance"],
            )
        assert "protected dimension" in str(exc.value)

    @pytest.mark.asyncio
    async def test_pinned_derived_reaggregate_cube_missing_protected_dimension_raises(
        self,
        client_with_build_v3,
        session,
    ):
        """Pinned derived metric cubes also inherit base semi-additive needs."""
        await _create_daily_balance_metric(client_with_build_v3)
        await _create_daily_balance_index_metric(client_with_build_v3)
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_daily_balance_index_pinned_unsafe_cube",
                "metrics": ["v3.daily_balance_index"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Pinned unsafe derived semi-additive cube",
            },
        )
        assert response.status_code == 201, response.json()
        cube_node = await Node.get_cube_by_name(
            session,
            "v3.test_daily_balance_index_pinned_unsafe_cube",
        )
        assert cube_node and cube_node.current

        with pytest.raises(DJInvalidInputException) as exc:
            await validate_pinned_cube_covers_filters(
                session,
                cube_node.current,
                dimensions=["v3.product.category"],
                filters=[],
                metrics=["v3.daily_balance_index"],
            )
        assert "protected dimension" in str(exc.value)

    @pytest.mark.asyncio
    async def test_pinned_cube_non_druid_dialect_skips_validation(
        self,
        client_with_build_v3,
        session,
    ):
        """When a pinned cube won't back the build (non-Druid dialect), the
        pinned-cube filter-coverage validation is skipped — an uncovered filter
        does NOT raise, because the query runs on the metric's own engine."""
        from datajunction_server.internal.sql import generate_metrics_sql

        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_pinned_trino",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Pinned cube, queried via non-Druid dialect",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_pinned_trino/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_pinned_trino",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Pin the cube but force a non-Druid dialect: the cube won't be used, so
        # the uncovered subcategory filter must NOT raise (validation skipped).
        result = await generate_metrics_sql(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=["v3.product.subcategory = 'Smartphones'"],
            cube="v3.test_cube_pinned_trino",
            dialect=Dialect.TRINO,
            use_materialized=True,
        )
        assert result is not None
        assert result.sql is not None
        # Ran off the cube (Trino source), not the materialized cube table.
        assert "cube_pinned_trino" not in result.sql


class TestBuildSqlFromCube:
    """Tests for build_sql_from_cube function."""

    @pytest.mark.asyncio
    async def test_requires_metric(self):
        with pytest.raises(DJInvalidInputException, match="At least one metric"):
            await build_sql_from_cube(
                session=None,  # type: ignore[arg-type]
                cube=None,  # type: ignore[arg-type]
                metrics=[],
                dimensions=[],
                filters=None,
                dialect=Dialect.TRINO,
            )

    @pytest.mark.asyncio
    async def test_builds_sql_from_cube_single_metric(
        self,
        client_with_build_v3,
        session,
    ):
        """Should build SQL that queries from cube table for a single metric."""
        # Create a cube with availability
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_sql_single",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube for SQL generation",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_sql_single/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_single",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        # Build SQL from the cube
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.SPARK,
        )

        # Verify result structure
        assert result is not None
        assert result.sql is not None
        assert len(result.columns) > 0

        # Verify SQL structure using assert_sql_equal
        expected_sql = """
        WITH test_cube_sql_single_0 AS (
          SELECT
            category,
            line_total_sum_e1f61696
          FROM default.analytics.cube_single
        )
        SELECT
          test_cube_sql_single_0.category AS category,
          SUM(test_cube_sql_single_0.line_total_sum_e1f61696) AS total_revenue
        FROM test_cube_sql_single_0
        GROUP BY  test_cube_sql_single_0.category
        """
        assert_sql_equal(result.sql, expected_sql)

        # Verify columns include the metric and dimension
        column_names = [col.name for col in result.columns]
        assert "category" in column_names
        assert "total_revenue" in column_names

    @pytest.mark.asyncio
    async def test_builds_sql_from_cube_multiple_metrics(
        self,
        client_with_build_v3,
        session,
    ):
        """Should build SQL for multiple metrics from a cube."""
        # Create a cube with multiple metrics
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_sql_multi",
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube with multiple metrics",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_sql_multi/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_multi",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        # Build SQL from the cube
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.SPARK,
        )

        # Verify result structure
        assert result is not None
        assert result.sql is not None

        # Verify SQL structure using assert_sql_equal
        expected_sql = """
        WITH test_cube_sql_multi_0 AS (
          SELECT
            category,
            line_total_sum_e1f61696,
            quantity_sum_06b64d2e
          FROM default.analytics.cube_multi
        )
        SELECT
          test_cube_sql_multi_0.category AS category,
          SUM(test_cube_sql_multi_0.line_total_sum_e1f61696) AS total_revenue,
          SUM(test_cube_sql_multi_0.quantity_sum_06b64d2e) AS total_quantity
        FROM test_cube_sql_multi_0
        GROUP BY  test_cube_sql_multi_0.category
        """
        assert_sql_equal(result.sql, expected_sql)

        # Verify columns include both metrics and dimension
        column_names = [col.name for col in result.columns]
        assert "category" in column_names
        assert "total_revenue" in column_names
        assert "total_quantity" in column_names

    @pytest.mark.asyncio
    async def test_builds_sql_from_cube_with_all_v3_order_details_metrics(
        self,
        client_with_build_v3,
        session,
    ):
        """Should build SQL for all v3 order_details metrics including derived metrics.

        This includes:
        - Base metrics: total_revenue, total_quantity, order_count, customer_count,
                       avg_unit_price, max_unit_price, min_unit_price
        - Derived metrics: avg_order_value, avg_items_per_order, revenue_per_customer,
                          price_spread_pct
        """
        # Base metrics from order_details
        base_metrics = [
            "v3.total_revenue",
            "v3.total_quantity",
            "v3.order_count",
            "v3.customer_count",
            "v3.avg_unit_price",
            "v3.max_unit_price",
            "v3.min_unit_price",
        ]
        # Derived metrics that combine base metrics (same fact ratios)
        derived_metrics = [
            "v3.avg_order_value",  # total_revenue / order_count
            "v3.avg_items_per_order",  # total_quantity / order_count
            "v3.revenue_per_customer",  # total_revenue / customer_count
            "v3.price_spread_pct",  # (max_unit_price - min_unit_price) / avg_unit_price * 100
        ]
        all_metrics = base_metrics + derived_metrics

        # Create a cube with all metrics
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_all_order_metrics",
                "metrics": all_metrics,
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube with all order_details metrics including derived",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_all_order_metrics/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_all_order_metrics",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=all_metrics,
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        # Build SQL from the cube in Spark
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=all_metrics,
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.SPARK,
        )

        assert result is not None
        assert result.sql is not None

        expected_sql = """
        WITH test_cube_all_order_metrics_0 AS (
          SELECT
            category,
            line_total_sum_e1f61696,
            quantity_sum_06b64d2e,
            order_id,
            customer_id_hll_23002251,
            unit_price_count_55cff00f,
            unit_price_sum_55cff00f,
            unit_price_max_55cff00f,
            unit_price_min_55cff00f
          FROM default.analytics.cube_all_order_metrics
        )
        SELECT
          test_cube_all_order_metrics_0.category AS category,
          SUM(test_cube_all_order_metrics_0.line_total_sum_e1f61696) AS total_revenue,
          SUM(test_cube_all_order_metrics_0.quantity_sum_06b64d2e) AS total_quantity,
          COUNT( DISTINCT test_cube_all_order_metrics_0.order_id) AS order_count,
          hll_sketch_estimate(hll_union_agg(test_cube_all_order_metrics_0.customer_id_hll_23002251)) AS customer_count,
          SUM(test_cube_all_order_metrics_0.unit_price_sum_55cff00f) / NULLIF(SUM(test_cube_all_order_metrics_0.unit_price_count_55cff00f), 0) AS avg_unit_price,
          MAX(test_cube_all_order_metrics_0.unit_price_max_55cff00f) AS max_unit_price,
          MIN(test_cube_all_order_metrics_0.unit_price_min_55cff00f) AS min_unit_price,
          SUM(test_cube_all_order_metrics_0.line_total_sum_e1f61696) / NULLIF(COUNT( DISTINCT test_cube_all_order_metrics_0.order_id), 0) AS avg_order_value,
          SUM(test_cube_all_order_metrics_0.quantity_sum_06b64d2e) / NULLIF(COUNT( DISTINCT test_cube_all_order_metrics_0.order_id), 0) AS avg_items_per_order,
          SUM(test_cube_all_order_metrics_0.line_total_sum_e1f61696) / NULLIF(hll_sketch_estimate(hll_union_agg(test_cube_all_order_metrics_0.customer_id_hll_23002251)), 0) AS revenue_per_customer,
          (MAX(test_cube_all_order_metrics_0.unit_price_max_55cff00f) - MIN(test_cube_all_order_metrics_0.unit_price_min_55cff00f)) / NULLIF(SUM(test_cube_all_order_metrics_0.unit_price_sum_55cff00f) / NULLIF(SUM(test_cube_all_order_metrics_0.unit_price_count_55cff00f), 0), 0) * 100 AS price_spread_pct
        FROM test_cube_all_order_metrics_0
        GROUP BY
          test_cube_all_order_metrics_0.category
        """
        assert_sql_equal(result.sql, expected_sql, normalize_aliases=False)

        # Build SQL from the cube in Druid
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=all_metrics,
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.DRUID,
        )

        assert result is not None
        assert result.sql is not None

        expected_sql = """
        WITH test_cube_all_order_metrics_0 AS (
          SELECT
            category,
            line_total_sum_e1f61696,
            quantity_sum_06b64d2e,
            order_id,
            customer_id_hll_23002251,
            unit_price_count_55cff00f,
            unit_price_sum_55cff00f,
            unit_price_max_55cff00f,
            unit_price_min_55cff00f
          FROM cube_all_order_metrics
        )
        SELECT
          test_cube_all_order_metrics_0.category AS category,
          SUM(test_cube_all_order_metrics_0.line_total_sum_e1f61696) AS total_revenue,
          SUM(test_cube_all_order_metrics_0.quantity_sum_06b64d2e) AS total_quantity,
          COUNT( DISTINCT test_cube_all_order_metrics_0.order_id) AS order_count,
          hll_sketch_estimate(ds_hll(test_cube_all_order_metrics_0.customer_id_hll_23002251)) AS customer_count,
          SAFE_DIVIDE(SUM(test_cube_all_order_metrics_0.unit_price_sum_55cff00f), NULLIF(SUM(test_cube_all_order_metrics_0.unit_price_count_55cff00f), 0)) AS avg_unit_price,
          MAX(test_cube_all_order_metrics_0.unit_price_max_55cff00f) AS max_unit_price,
          MIN(test_cube_all_order_metrics_0.unit_price_min_55cff00f) AS min_unit_price,
          SAFE_DIVIDE(SUM(test_cube_all_order_metrics_0.line_total_sum_e1f61696), NULLIF(COUNT( DISTINCT test_cube_all_order_metrics_0.order_id), 0)) AS avg_order_value,
          SAFE_DIVIDE(SUM(test_cube_all_order_metrics_0.quantity_sum_06b64d2e), NULLIF(COUNT( DISTINCT test_cube_all_order_metrics_0.order_id), 0)) AS avg_items_per_order,
          SAFE_DIVIDE(SUM(test_cube_all_order_metrics_0.line_total_sum_e1f61696), NULLIF(hll_sketch_estimate(ds_hll(test_cube_all_order_metrics_0.customer_id_hll_23002251)), 0)) AS revenue_per_customer,
          SAFE_DIVIDE((MAX(test_cube_all_order_metrics_0.unit_price_max_55cff00f) - MIN(test_cube_all_order_metrics_0.unit_price_min_55cff00f)), NULLIF(SAFE_DIVIDE(SUM(test_cube_all_order_metrics_0.unit_price_sum_55cff00f), NULLIF(SUM(test_cube_all_order_metrics_0.unit_price_count_55cff00f), 0)), 0)) * 100 AS price_spread_pct
        FROM test_cube_all_order_metrics_0
        GROUP BY
          test_cube_all_order_metrics_0.category
        """
        assert_sql_equal(result.sql, expected_sql, normalize_aliases=False)

        # Verify all metrics are in columns
        column_names = [col.name for col in result.columns]
        assert "category" in column_names
        # Base metrics
        assert "total_revenue" in column_names
        assert "total_quantity" in column_names
        assert "order_count" in column_names
        assert "customer_count" in column_names
        assert "avg_unit_price" in column_names
        assert "max_unit_price" in column_names
        assert "min_unit_price" in column_names
        # Derived metrics
        assert "avg_order_value" in column_names
        assert "avg_items_per_order" in column_names
        assert "revenue_per_customer" in column_names
        assert "price_spread_pct" in column_names

    @pytest.mark.asyncio
    async def test_builds_sql_from_cube_with_window_function_metrics(
        self,
        client_with_build_v3,
        session,
    ):
        """Should build SQL for window function metrics (period-over-period).

        Window function metrics have required_dimensions and need special handling.
        This tests:
        - v3.wow_revenue_change (week-over-week, requires date.week)
        - v3.wow_order_growth (week-over-week, requires date.week)
        """
        # Base metrics needed by the derived window metrics
        base_metrics = [
            "v3.total_revenue",
            "v3.order_count",
        ]
        # Window function metrics - require v3.date.week[order] dimension
        window_metrics = [
            "v3.wow_revenue_change",
            "v3.wow_order_growth",
        ]
        all_metrics = base_metrics + window_metrics

        # Create a cube with the required week dimension
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_window_metrics",
                "metrics": all_metrics,
                "dimensions": ["v3.date.week[order]", "v3.product.category"],
                "mode": "published",
                "description": "Test cube with window function metrics",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_window_metrics/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_window_metrics",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=all_metrics,
            dimensions=["v3.date.week[order]", "v3.product.category"],
        )
        assert cube is not None

        # Build SQL from the cube
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=all_metrics,
            dimensions=["v3.date.week[order]", "v3.product.category"],
            filters=None,
            dialect=Dialect.SPARK,
        )

        # Verify result structure
        assert result is not None
        assert result.sql is not None

        # Verify SQL structure using assert_sql_equal
        # Window metrics have LAG() OVER (ORDER BY ...) patterns
        expected_sql = """
        WITH test_cube_window_metrics_0 AS (
          SELECT
            week_order,
            category,
            line_total_sum_e1f61696,
            order_id
          FROM default.analytics.cube_window_metrics
        ),
        base_metrics AS (
          SELECT
            test_cube_window_metrics_0.week_order AS week_order,
            test_cube_window_metrics_0.category AS category,
            COUNT( DISTINCT test_cube_window_metrics_0.order_id) AS order_count,
            SUM(test_cube_window_metrics_0.line_total_sum_e1f61696) AS total_revenue
          FROM test_cube_window_metrics_0
          GROUP BY  test_cube_window_metrics_0.week_order, test_cube_window_metrics_0.category
        )
        SELECT
          base_metrics.week_order AS week_order,
          base_metrics.category AS category,
          base_metrics.total_revenue AS total_revenue,
          base_metrics.order_count AS order_count,
          (base_metrics.total_revenue - LAG(base_metrics.total_revenue, 1) OVER ( PARTITION BY base_metrics.category
            ORDER BY base_metrics.week_order) ) / NULLIF(LAG(base_metrics.total_revenue, 1) OVER ( PARTITION BY base_metrics.category
            ORDER BY base_metrics.week_order) , 0) * 100 AS wow_revenue_change,
          (CAST(base_metrics.order_count AS DOUBLE) - LAG(CAST(base_metrics.order_count AS DOUBLE), 1) OVER ( PARTITION BY base_metrics.category
            ORDER BY base_metrics.week_order) ) / NULLIF(LAG(CAST(base_metrics.order_count AS DOUBLE), 1) OVER ( PARTITION BY base_metrics.category
            ORDER BY base_metrics.week_order) , 0) * 100 AS wow_order_growth
        FROM base_metrics
        """
        assert_sql_equal(result.sql, expected_sql, normalize_aliases=False)

        # Verify all metrics are in columns
        column_names = [col.name for col in result.columns]
        # Base metrics
        assert "total_revenue" in column_names
        assert "order_count" in column_names
        # Window metrics
        assert "wow_revenue_change" in column_names
        assert "wow_order_growth" in column_names

    @pytest.mark.asyncio
    async def test_builds_sql_from_cube_with_trailing_metrics(
        self,
        client_with_build_v3,
        session,
    ):
        """Should build SQL for trailing window metrics (rolling calculations).

        This tests:
        - v3.trailing_7d_revenue (rolling 7-day sum, requires date.date_id)
        - v3.trailing_wow_revenue_change (trailing WoW %, requires date.date_id)
        """
        # Base metrics needed by the trailing metrics
        base_metrics = [
            "v3.total_revenue",
        ]
        # Trailing metrics - require v3.date.date_id[order] dimension
        trailing_metrics = [
            "v3.trailing_7d_revenue",
            "v3.trailing_wow_revenue_change",
        ]
        all_metrics = base_metrics + trailing_metrics

        # Create a cube with the required date_id dimension
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_trailing_metrics",
                "metrics": all_metrics,
                "dimensions": ["v3.date.date_id[order]", "v3.product.category"],
                "mode": "published",
                "description": "Test cube with trailing window metrics",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_trailing_metrics/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_trailing_metrics",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=all_metrics,
            dimensions=["v3.date.date_id[order]", "v3.product.category"],
        )
        assert cube is not None

        # Build SQL from the cube
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=all_metrics,
            dimensions=["v3.date.date_id[order]", "v3.product.category"],
            filters=None,
            dialect=Dialect.SPARK,
        )

        # Verify result structure
        assert result is not None
        assert result.sql is not None

        # Verify SQL structure using assert_sql_equal
        # Trailing metrics use window functions with ROWS BETWEEN
        expected_sql = """
        WITH test_cube_trailing_metrics_0 AS (
          SELECT
            date_id_order,
            category,
            line_total_sum_e1f61696
          FROM default.analytics.cube_trailing_metrics
        ),
        base_metrics AS (
          SELECT
            test_cube_trailing_metrics_0.date_id_order AS date_id_order,
            test_cube_trailing_metrics_0.category AS category,
            SUM(test_cube_trailing_metrics_0.line_total_sum_e1f61696) AS total_revenue
          FROM test_cube_trailing_metrics_0
          GROUP BY
            test_cube_trailing_metrics_0.date_id_order,
            test_cube_trailing_metrics_0.category
        )
        SELECT
          base_metrics.date_id_order AS date_id_order,
          base_metrics.category AS category,
          base_metrics.total_revenue AS total_revenue,
          SUM(base_metrics.total_revenue) OVER ( PARTITION BY base_metrics.category ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)  AS trailing_7d_revenue,
          (SUM(base_metrics.total_revenue) OVER ( PARTITION BY base_metrics.category ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) - SUM(base_metrics.total_revenue) OVER ( PARTITION BY base_metrics.category ORDER BY base_metrics.date_id_order ROWS BETWEEN 13 PRECEDING AND 7 PRECEDING) ) / NULLIF(SUM(base_metrics.total_revenue) OVER ( PARTITION BY base_metrics.category ORDER BY base_metrics.date_id_order ROWS BETWEEN 13 PRECEDING AND 7 PRECEDING) , 0) * 100 AS trailing_wow_revenue_change
        FROM base_metrics
        """
        assert_sql_equal(result.sql, expected_sql, normalize_aliases=False)

        # Verify all metrics are in columns
        column_names = [col.name for col in result.columns]
        # Base metrics
        assert "total_revenue" in column_names
        # Trailing metrics
        assert "trailing_7d_revenue" in column_names
        assert "trailing_wow_revenue_change" in column_names

    @pytest.mark.asyncio
    async def test_builds_sql_from_cube_with_inferred_order_by_dimension(
        self,
        client_with_build_v3,
        session,
    ):
        """Window function ORDER BY dim auto-detected even without required_dimensions.

        v3.trailing_7d_revenue_inferred_dim has no required_dimensions set, but its
        metric expression uses ORDER BY v3.date.date_id[order]. The fix in
        add_dimensions_from_metric_expressions scans the original metric query's
        window function ORDER BY clauses and auto-adds the dimension to ctx.dimensions.

        Without the fix, the ORDER BY would contain the raw unresolved ref
        "v3.date.date_id[order]" instead of "base_metrics.date_id_order".
        """
        all_metrics = ["v3.total_revenue", "v3.trailing_7d_revenue_inferred_dim"]

        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_inferred_order_by_dim",
                "metrics": all_metrics,
                "dimensions": ["v3.date.date_id[order]", "v3.product.category"],
                "mode": "published",
                "description": "Cube for testing inferred ORDER BY dimension",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_inferred_order_by_dim/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_inferred_order_by_dim",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        cube = await find_matching_cube(
            session,
            metrics=all_metrics,
            dimensions=["v3.date.date_id[order]", "v3.product.category"],
        )
        assert cube is not None

        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=all_metrics,
            dimensions=["v3.date.date_id[order]", "v3.product.category"],
            filters=None,
            dialect=Dialect.SPARK,
        )

        assert result is not None
        assert result.sql is not None

        # The ORDER BY should use the aliased column name (date_id_order),
        # NOT the raw dimension ref (v3.date.date_id[order]).
        assert "v3.date.date_id" not in result.sql, (
            "Raw dimension ref found in SQL — ORDER BY dimension was not resolved"
        )
        assert "date_id_order" in result.sql, (
            "Aliased column name missing — ORDER BY dimension was not resolved to alias"
        )

        expected_sql = """
        WITH test_cube_inferred_order_by_dim_0 AS (
          SELECT
            date_id_order,
            category,
            line_total_sum_e1f61696
          FROM default.analytics.cube_inferred_order_by_dim
        ),
        base_metrics AS (
          SELECT
            test_cube_inferred_order_by_dim_0.date_id_order AS date_id_order,
            test_cube_inferred_order_by_dim_0.category AS category,
            SUM(test_cube_inferred_order_by_dim_0.line_total_sum_e1f61696) AS total_revenue
          FROM test_cube_inferred_order_by_dim_0
          GROUP BY
            test_cube_inferred_order_by_dim_0.date_id_order,
            test_cube_inferred_order_by_dim_0.category
        )
        SELECT
          base_metrics.date_id_order AS date_id_order,
          base_metrics.category AS category,
          base_metrics.total_revenue AS total_revenue,
          SUM(base_metrics.total_revenue) OVER ( PARTITION BY base_metrics.category ORDER BY base_metrics.date_id_order ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS trailing_7d_revenue_inferred_dim
        FROM base_metrics
        """
        assert_sql_equal(result.sql, expected_sql, normalize_aliases=False)

        column_names = [col.name for col in result.columns]
        assert "total_revenue" in column_names
        assert "trailing_7d_revenue_inferred_dim" in column_names

    @pytest.mark.asyncio
    async def test_builds_sql_with_rollup_dimensions(
        self,
        client_with_build_v3,
        session,
    ):
        """Should build SQL that rolls up dimensions when querying subset."""
        # Create a cube with multiple dimensions
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_sql_rollup",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category", "v3.product.subcategory"],
                "mode": "published",
                "description": "Test cube for rollup",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_sql_rollup/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_rollup",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],  # Only one dimension - requires rollup
        )
        assert cube is not None

        # Build SQL from the cube (querying with fewer dimensions than cube has)
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.SPARK,
        )

        # Verify result structure
        assert result is not None
        assert result.sql is not None

        # Verify SQL has GROUP BY for re-aggregation using assert_sql_equal
        expected_sql = """
        WITH test_cube_sql_rollup_0 AS (
          SELECT
            category,
            line_total_sum_e1f61696
          FROM default.analytics.cube_rollup
        )
        SELECT
          test_cube_sql_rollup_0.category AS category,
          SUM(test_cube_sql_rollup_0.line_total_sum_e1f61696) AS total_revenue
        FROM test_cube_sql_rollup_0
        GROUP BY  test_cube_sql_rollup_0.category
        """
        assert_sql_equal(result.sql, expected_sql)

        # Should only have the requested dimension in output
        column_names = [col.name for col in result.columns]
        assert "category" in column_names

    @pytest.mark.asyncio
    async def test_builds_sql_respects_dialect(
        self,
        client_with_build_v3,
        session,
    ):
        """Should generate SQL appropriate for the specified dialect."""
        # Create a cube
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_dialect",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube for dialect",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_dialect/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_dialect",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        # Build SQL with Spark dialect
        spark_result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.SPARK,
        )

        # Build SQL with Druid dialect
        druid_result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.DRUID,
        )

        # Spark uses catalog.schema.table; Druid uses table name only
        spark_expected_sql = """
        WITH test_cube_dialect_0 AS (
          SELECT
            category,
            line_total_sum_e1f61696
          FROM default.analytics.cube_dialect
        )
        SELECT
          test_cube_dialect_0.category AS category,
          SUM(test_cube_dialect_0.line_total_sum_e1f61696) AS total_revenue
        FROM test_cube_dialect_0
        GROUP BY  test_cube_dialect_0.category
        """
        druid_expected_sql = """
        WITH test_cube_dialect_0 AS (
          SELECT
            category,
            line_total_sum_e1f61696
          FROM cube_dialect
        )
        SELECT
          test_cube_dialect_0.category AS category,
          SUM(test_cube_dialect_0.line_total_sum_e1f61696) AS total_revenue
        FROM test_cube_dialect_0
        GROUP BY  test_cube_dialect_0.category
        """
        assert_sql_equal(spark_result.sql, spark_expected_sql)
        assert_sql_equal(druid_result.sql, druid_expected_sql)

    @pytest.mark.asyncio
    async def test_builds_sql_from_cube_with_filter(
        self,
        client_with_build_v3,
        session,
    ):
        """Should build SQL from cube with filter applied."""
        # Create a cube with availability
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_with_filter",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube for filter tests",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_with_filter/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_filter_test",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        # Build SQL from the cube with a filter
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=["v3.product.category = 'Electronics'"],
            dialect=Dialect.SPARK,
        )

        # Verify result structure
        assert result is not None
        assert result.sql is not None

        # Verify SQL structure with WHERE clause
        # Filter is applied in both cube CTE and final SELECT (defensive, harmless redundancy)
        expected_sql = """
        WITH test_cube_with_filter_0 AS (
          SELECT
            category,
            line_total_sum_e1f61696
          FROM default.analytics.cube_filter_test
          WHERE category = 'Electronics'
        )
        SELECT
          test_cube_with_filter_0.category AS category,
          SUM(test_cube_with_filter_0.line_total_sum_e1f61696) AS total_revenue
        FROM test_cube_with_filter_0
        WHERE test_cube_with_filter_0.category = 'Electronics'
        GROUP BY  test_cube_with_filter_0.category
        """
        assert_sql_equal(result.sql, expected_sql)

        # Verify columns
        column_names = [col.name for col in result.columns]
        assert "category" in column_names
        assert "total_revenue" in column_names

    @pytest.mark.asyncio
    async def test_builds_sql_from_cube_with_multiple_metrics_and_filter(
        self,
        client_with_build_v3,
        session,
    ):
        """Should build SQL from cube with multiple metrics and filter."""
        # Create a cube with multiple metrics
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_multi_filter",
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube with multiple metrics for filter tests",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_multi_filter/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_multi_filter_test",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        # Build SQL with filter
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.product.category"],
            filters=["v3.product.category = 'Electronics'"],
            dialect=Dialect.SPARK,
        )

        # Verify result
        assert result is not None
        assert result.sql is not None

        # Verify SQL has WHERE clause
        # Filter is applied in both cube CTE and final SELECT (defensive, harmless redundancy)
        expected_sql = """
        WITH test_cube_multi_filter_0 AS (
          SELECT
            category,
            line_total_sum_e1f61696,
            quantity_sum_06b64d2e
          FROM default.analytics.cube_multi_filter_test
          WHERE category = 'Electronics'
        )
        SELECT
          test_cube_multi_filter_0.category AS category,
          SUM(test_cube_multi_filter_0.line_total_sum_e1f61696) AS total_revenue,
          SUM(test_cube_multi_filter_0.quantity_sum_06b64d2e) AS total_quantity
        FROM test_cube_multi_filter_0
        WHERE test_cube_multi_filter_0.category = 'Electronics'
        GROUP BY  test_cube_multi_filter_0.category
        """
        assert_sql_equal(result.sql, expected_sql)

    @pytest.mark.asyncio
    async def test_builds_sql_from_cube_with_in_filter(
        self,
        client_with_build_v3,
        session,
    ):
        """Should build SQL from cube with IN filter operator."""
        # Create a cube with availability
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_in_filter",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube for IN filter tests",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_in_filter/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_in_filter_test",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        # Build SQL from the cube with an IN filter
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=["v3.product.category IN ('Electronics', 'Clothing')"],
            dialect=Dialect.SPARK,
        )

        # Verify result structure
        assert result is not None
        assert result.sql is not None

        # Verify SQL structure with IN filter
        # Filter is applied in both cube CTE and final SELECT (defensive, harmless redundancy)
        expected_sql = """
        WITH test_cube_in_filter_0 AS (
          SELECT
            category,
            line_total_sum_e1f61696
          FROM default.analytics.cube_in_filter_test
          WHERE category IN ('Electronics', 'Clothing')
        )
        SELECT
          test_cube_in_filter_0.category AS category,
          SUM(test_cube_in_filter_0.line_total_sum_e1f61696) AS total_revenue
        FROM test_cube_in_filter_0
        WHERE test_cube_in_filter_0.category IN ('Electronics', 'Clothing')
        GROUP BY  test_cube_in_filter_0.category
        """
        assert_sql_equal(result.sql, expected_sql)

    @pytest.mark.asyncio
    async def test_builds_sql_from_cube_with_filter_on_non_grouped_dimension(
        self,
        client_with_build_v3,
        session,
    ):
        """
        Should apply filters on dimensions not in GROUP BY to the cube CTE.

        This is a regression test for GitHub issue #1806:
        When querying a metric with a filter on a dimension that exists in the
        materialized cube but is NOT part of the requested grouping dimensions,
        the filter must be applied in the CTE that reads from the cube table,
        not in the final SELECT after aggregation.

        Example query:
          metrics: [my_metric]
          dimensions: [date]
          filters: [country = 'US']

        Where 'country' is in the cube but not in the requested dimensions.
        The filter must be in the cube CTE's WHERE clause.
        """
        # Create a cube with multiple dimensions
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_filter_only_dim",
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.product.subcategory",
                ],
                "mode": "published",
                "description": "Test cube for filter-only dimension tests",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_filter_only_dim/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_filter_test",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=[
                "v3.product.category",
                "v3.product.subcategory",
            ],
        )
        assert cube is not None

        # Build SQL from the cube with:
        # - Requested dimension: v3.product.category (will be in GROUP BY)
        # - Filter on v3.product.subcategory (NOT in requested dimensions)
        # The filter should be in the cube CTE's WHERE clause
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],  # Only category, not subcategory
            filters=["v3.product.subcategory = 'Smartphones'"],  # Filter on subcategory
            dialect=Dialect.SPARK,
        )

        # Verify result structure
        assert result is not None
        assert result.sql is not None

        # Verify SQL structure: filter should be in the CTE, not in final SELECT
        expected_sql = """
        WITH test_cube_filter_only_dim_0 AS (
          SELECT
            category,
            subcategory,
            line_total_sum_e1f61696
          FROM default.analytics.cube_filter_test
          WHERE subcategory = 'Smartphones'
        )
        SELECT
          test_cube_filter_only_dim_0.category AS category,
          SUM(test_cube_filter_only_dim_0.line_total_sum_e1f61696) AS total_revenue
        FROM test_cube_filter_only_dim_0
        GROUP BY test_cube_filter_only_dim_0.category
        """
        assert_sql_equal(result.sql, expected_sql)

        # Verify columns - only category should be in output, not subcategory
        column_names = [col.name for col in result.columns]
        assert "category" in column_names
        assert "total_revenue" in column_names
        assert "subcategory" not in column_names  # Filter-only dimension excluded


class TestBuildSyntheticGrainGroup:
    """Tests for build_synthetic_grain_group function."""

    @pytest.mark.asyncio
    async def test_creates_grain_group_with_correct_structure(
        self,
        client_with_build_v3,
        session,
    ):
        """Should create a GrainGroupSQL with correct structure."""
        # Create a cube with availability
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_grain_group",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube for grain group",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_grain_group/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_grain",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        # Create BuildContext and decompose metrics
        ctx = BuildContext(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=[],
            dialect=Dialect.SPARK,
            use_materialized=False,
        )
        await load_nodes(ctx)
        _, decomposed_metrics = await decompose_and_group_metrics(ctx)

        # Build synthetic grain group
        grain_group = build_synthetic_grain_group(
            ctx=ctx,
            decomposed_metrics=decomposed_metrics,
            cube=cube,
        )

        # Verify structure
        assert grain_group is not None
        assert grain_group.parent_name == "v3.test_cube_grain_group"
        assert grain_group.aggregability == Aggregability.FULL

        # Verify grain
        assert "category" in grain_group.grain

        # Verify columns include dimension and metric component
        column_names = [col.name for col in grain_group.columns]
        assert "category" in column_names
        assert "line_total_sum_e1f61696" in column_names

        # Verify component_aliases mapping
        assert len(grain_group.component_aliases) > 0

        # Verify query SQL using assert_sql_equal
        expected_sql = """
        SELECT category, line_total_sum_e1f61696
        FROM default.analytics.cube_grain
        """
        assert_sql_equal(str(grain_group.query), expected_sql)

    @pytest.mark.asyncio
    async def test_grain_group_query_references_cube_table(
        self,
        client_with_build_v3,
        session,
    ):
        """Should generate query that references the cube's availability table."""
        # Create a cube
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_table_ref",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube for table reference",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability with specific table name
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_table_ref/availability/",
            json={
                "catalog": "my_catalog",
                "schema_": "my_schema",
                "table": "my_cube_table",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        # Create BuildContext and decompose metrics
        ctx = BuildContext(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=[],
            dialect=Dialect.SPARK,
            use_materialized=False,
        )
        await load_nodes(ctx)
        _, decomposed_metrics = await decompose_and_group_metrics(ctx)

        # Build synthetic grain group
        grain_group = build_synthetic_grain_group(
            ctx=ctx,
            decomposed_metrics=decomposed_metrics,
            cube=cube,
        )

        # Verify query references the cube table using assert_sql_equal
        expected_sql = """
        SELECT category, line_total_sum_e1f61696
        FROM my_catalog.my_schema.my_cube_table
        """
        assert_sql_equal(str(grain_group.query), expected_sql)

    @pytest.mark.asyncio
    async def test_grain_group_with_multiple_metrics(
        self,
        client_with_build_v3,
        session,
    ):
        """Should handle multiple metrics correctly in synthetic grain group."""
        # Create a cube with multiple metrics
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_multi_metrics_grain",
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube with multiple metrics",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.test_cube_multi_metrics_grain/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_multi_grain",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Find the cube
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        # Create BuildContext and decompose metrics
        ctx = BuildContext(
            session=session,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.product.category"],
            filters=[],
            dialect=Dialect.SPARK,
            use_materialized=False,
        )
        await load_nodes(ctx)
        _, decomposed_metrics = await decompose_and_group_metrics(ctx)

        # Build synthetic grain group
        grain_group = build_synthetic_grain_group(
            ctx=ctx,
            decomposed_metrics=decomposed_metrics,
            cube=cube,
        )

        # Verify multiple metrics are in the grain group
        assert len(grain_group.metrics) == 2
        assert "v3.total_revenue" in grain_group.metrics
        assert "v3.total_quantity" in grain_group.metrics

        # Verify component columns for both metrics
        column_names = [col.name for col in grain_group.columns]
        assert "line_total_sum_e1f61696" in column_names
        assert "quantity_sum_06b64d2e" in column_names

        # Verify query SQL using assert_sql_equal
        expected_sql = """
        SELECT category, line_total_sum_e1f61696, quantity_sum_06b64d2e
        FROM default.analytics.cube_multi_grain
        """
        assert_sql_equal(str(grain_group.query), expected_sql)

    @pytest.mark.asyncio
    async def test_grain_group_raises_error_without_availability(
        self,
        client_with_build_v3,
        session,
    ):
        """Should raise ValueError if cube has no availability."""
        # Create a cube WITHOUT availability
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.test_cube_no_avail_grain",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Test cube without availability",
            },
        )
        assert response.status_code == 201, response.json()

        # Find the cube without requiring availability
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            require_availability=False,
        )
        assert cube is not None
        assert cube.availability is None

        # Create BuildContext
        ctx = BuildContext(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=[],
            dialect=Dialect.SPARK,
            use_materialized=False,
        )
        await load_nodes(ctx)
        _, decomposed_metrics = await decompose_and_group_metrics(ctx)

        # Should raise ValueError
        with pytest.raises(ValueError, match="has no availability"):
            build_synthetic_grain_group(
                ctx=ctx,
                decomposed_metrics=decomposed_metrics,
                cube=cube,
            )


class TestBuildMetricsSqlCubePath:
    """
    Tests for build_metrics_sql that exercise the cube matching path (Layer 1).

    These tests verify that when a matching cube with availability is found,
    build_metrics_sql uses the cube's table as the source instead of computing
    from source tables.
    """

    @pytest.mark.asyncio
    async def test_build_metrics_sql_uses_cube_when_available(
        self,
        client_with_build_v3,
        session,
    ):
        """Should use cube table when matching cube with availability exists."""
        from datajunction_server.construction.build_v3 import build_metrics_sql

        # Create a cube
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.cube_for_metrics_sql",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube for build_metrics_sql test",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability
        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.cube_for_metrics_sql/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_for_metrics_sql",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Call build_metrics_sql with DRUID dialect - should use cube path
        # (cube path is only taken when dialect is DRUID or unset)
        result = await build_metrics_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.DRUID,
            use_materialized=True,
        )

        # Verify SQL using assert_sql_equal - queries cube table with re-aggregation
        assert_sql_equal(
            result.sql,
            """
            WITH
            cube_for_metrics_sql_0 AS (
                SELECT category, line_total_sum_e1f61696
                FROM cube_for_metrics_sql
            )
            SELECT
                cube_for_metrics_sql_0.category AS category,
                SUM(cube_for_metrics_sql_0.line_total_sum_e1f61696) AS total_revenue
            FROM cube_for_metrics_sql_0
            GROUP BY cube_for_metrics_sql_0.category
            """,
        )

        # Verify cube_name is returned
        assert result.cube_name == "v3.cube_for_metrics_sql"

        # Verify output columns
        assert len(result.columns) == 2
        column_names = [col.name for col in result.columns]
        assert "category" in column_names
        assert "total_revenue" in column_names

    @pytest.mark.asyncio
    async def test_build_metrics_sql_falls_back_when_no_cube(
        self,
        client_with_build_v3,
        session,
    ):
        """Should fall back to source tables when no matching cube exists."""
        from datajunction_server.construction.build_v3 import build_metrics_sql

        # Don't create any cube - just call build_metrics_sql
        result = await build_metrics_sql(
            session=session,
            metrics=["v3.page_view_count"],  # No cube has this metric
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.SPARK,
            use_materialized=True,
        )

        # Verify SQL uses source tables (page_views), not cube
        assert_sql_equal(
            result.sql,
            """
            WITH
            v3_page_views_enriched AS (
                SELECT view_id, product_id
                FROM default.v3.page_views
            ),
            v3_product AS (
                SELECT product_id, category
                FROM default.v3.products
            ),
            page_views_enriched_0 AS (
                SELECT t2.category, COUNT(t1.view_id) view_id_count_f41e2db4
                FROM v3_page_views_enriched t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category
            )
            SELECT
                page_views_enriched_0.category AS category,
                SUM(page_views_enriched_0.view_id_count_f41e2db4) AS page_view_count
            FROM page_views_enriched_0
            GROUP BY page_views_enriched_0.category
            """,
        )

        # Verify cube_name is None (no cube used)
        assert result.cube_name is None

        # Verify output columns
        column_names = [col.name for col in result.columns]
        assert "category" in column_names
        assert "page_view_count" in column_names

    @pytest.mark.asyncio
    async def test_build_metrics_sql_skips_cube_when_use_materialized_false(
        self,
        client_with_build_v3,
        session,
    ):
        """Should NOT use cube when use_materialized=False."""
        from datajunction_server.construction.build_v3 import build_metrics_sql

        # Create a cube with availability
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.cube_skip_test",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube that should be skipped",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.cube_skip_test/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_skip_test",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Call build_metrics_sql with use_materialized=False
        result = await build_metrics_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.SPARK,
            use_materialized=False,  # Should skip cube lookup
        )

        # Verify cube_name is None (cube skipped due to use_materialized=False)
        assert result.cube_name is None

        # Verify SQL does NOT reference the cube table - uses source tables
        assert_sql_equal(
            result.sql,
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
            order_details_0 AS (
                SELECT t2.category, SUM(t1.line_total) line_total_sum_e1f61696
                FROM v3_order_details t1
                LEFT OUTER JOIN v3_product t2 ON t1.product_id = t2.product_id
                GROUP BY t2.category
            )
            SELECT
                order_details_0.category AS category,
                SUM(order_details_0.line_total_sum_e1f61696) AS total_revenue
            FROM order_details_0
            GROUP BY order_details_0.category
            """,
        )

    @pytest.mark.asyncio
    async def test_build_metrics_sql_cube_with_multi_component_metric(
        self,
        client_with_build_v3,
        session,
    ):
        """Should correctly handle multi-component metrics (like AVG) from cube."""
        from datajunction_server.construction.build_v3 import build_metrics_sql

        # Create a cube with AVG metric (decomposes to SUM + COUNT)
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.cube_avg_metric",
                "metrics": ["v3.avg_unit_price"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube with AVG metric",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.cube_avg_metric/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_avg_metric",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Call build_metrics_sql
        result = await build_metrics_sql(
            session=session,
            metrics=["v3.avg_unit_price"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.DRUID,
            use_materialized=True,
        )

        # Verify SQL with combiner expression for AVG (SUM/SUM for re-aggregation)
        # AVG decomposes into unit_price_sum_xxx and unit_price_count_xxx components
        assert_sql_equal(
            result.sql,
            """
            WITH
            cube_avg_metric_0 AS (
                SELECT category, unit_price_count_55cff00f, unit_price_sum_55cff00f
                FROM cube_avg_metric
            )
            SELECT
                cube_avg_metric_0.category AS category,
                SAFE_DIVIDE(SUM(cube_avg_metric_0.unit_price_sum_55cff00f),
                    NULLIF(SUM(cube_avg_metric_0.unit_price_count_55cff00f), 0)) AS avg_unit_price
            FROM cube_avg_metric_0
            GROUP BY cube_avg_metric_0.category
            """,
            normalize_aliases=True,
        )

        # Verify cube_name is returned
        assert result.cube_name == "v3.cube_avg_metric"

        # Verify output columns
        column_names = [col.name for col in result.columns]
        assert "avg_unit_price" in column_names

    @pytest.mark.asyncio
    async def test_build_metrics_sql_cube_with_multiple_metrics(
        self,
        client_with_build_v3,
        session,
    ):
        """Should handle cube with multiple metrics correctly."""
        from datajunction_server.construction.build_v3 import build_metrics_sql

        # Create a cube with multiple metrics
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.cube_multi_metrics",
                "metrics": ["v3.total_revenue", "v3.total_quantity"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube with multiple metrics",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.cube_multi_metrics/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_multi_metrics",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Call build_metrics_sql with both metrics
        result = await build_metrics_sql(
            session=session,
            metrics=["v3.total_revenue", "v3.total_quantity"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.DRUID,
            use_materialized=True,
        )

        # Verify SQL with both metrics from cube
        assert_sql_equal(
            result.sql,
            """
            WITH
            cube_multi_metrics_0 AS (
                SELECT category, line_total_sum_e1f61696, quantity_sum_06b64d2e
                FROM cube_multi_metrics
            )
            SELECT
                cube_multi_metrics_0.category AS category,
                SUM(cube_multi_metrics_0.line_total_sum_e1f61696) AS total_revenue,
                SUM(cube_multi_metrics_0.quantity_sum_06b64d2e) AS total_quantity
            FROM cube_multi_metrics_0
            GROUP BY cube_multi_metrics_0.category
            """,
        )

        # Verify cube_name is returned
        assert result.cube_name == "v3.cube_multi_metrics"

        # Verify both metrics in output
        column_names = [col.name for col in result.columns]
        assert "total_revenue" in column_names
        assert "total_quantity" in column_names

    @pytest.mark.asyncio
    async def test_build_metrics_sql_cube_rollup(
        self,
        client_with_build_v3,
        session,
    ):
        """Should roll up cube data when querying with fewer dimensions."""
        from datajunction_server.construction.build_v3 import build_metrics_sql

        # Create a cube with multiple dimensions
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.cube_rollup_test",
                "metrics": ["v3.total_revenue"],
                "dimensions": [
                    "v3.product.category",
                    "v3.product.subcategory",
                ],
                "mode": "published",
                "description": "Cube for rollup test",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.cube_rollup_test/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_rollup_test",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Query with only one dimension (should roll up)
        result = await build_metrics_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],  # Subset of cube dims
            filters=None,
            dialect=Dialect.DRUID,
            use_materialized=True,
        )

        # Verify SQL - cube has both dims, but only category requested
        # The cube table is queried with both columns but only category in output
        assert_sql_equal(
            result.sql,
            """
            WITH
            cube_rollup_test_0 AS (
                SELECT category, line_total_sum_e1f61696
                FROM cube_rollup_test
            )
            SELECT
                cube_rollup_test_0.category AS category,
                SUM(cube_rollup_test_0.line_total_sum_e1f61696) AS total_revenue
            FROM cube_rollup_test_0
            GROUP BY cube_rollup_test_0.category
            """,
        )

        # Verify cube_name is returned
        assert result.cube_name == "v3.cube_rollup_test"

        # Only category should be in output (not subcategory)
        column_names = [col.name for col in result.columns]
        assert "category" in column_names
        assert "subcategory" not in column_names

    @pytest.mark.asyncio
    async def test_build_metrics_sql_dialect_none_with_cube_auto_detects_druid(
        self,
        client_with_build_v3,
        session,
    ):
        """dialect=None + use_materialized=True + matching cube → auto-selects DRUID.

        Covers builder.py lines 502-503: the probe_cube path that sets dialect=DRUID
        when no dialect is specified but a materialized cube is available.
        """
        from datajunction_server.construction.build_v3 import build_metrics_sql

        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.cube_dialect_none_auto",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube for dialect=None auto-detection test",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.cube_dialect_none_auto/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_dialect_none_auto",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # dialect=None with use_materialized=True → should auto-detect DRUID
        result = await build_metrics_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=None,
            use_materialized=True,
        )

        # DRUID path → table-only name (no catalog/schema prefix)
        assert result.cube_name == "v3.cube_dialect_none_auto"
        assert_sql_equal(
            result.sql,
            """
            WITH
            cube_dialect_none_auto_0 AS (
                SELECT category, line_total_sum_e1f61696
                FROM cube_dialect_none_auto
            )
            SELECT
                cube_dialect_none_auto_0.category AS category,
                SUM(cube_dialect_none_auto_0.line_total_sum_e1f61696) AS total_revenue
            FROM cube_dialect_none_auto_0
            GROUP BY cube_dialect_none_auto_0.category
            """,
        )

    @pytest.mark.asyncio
    async def test_build_metrics_sql_dialect_none_no_materialized_defaults_spark(
        self,
        client_with_build_v3,
        session,
    ):
        """dialect=None + use_materialized=False → falls through to SPARK source tables.

        Covers builder.py line 509: when use_materialized=False, dialect defaults to
        SPARK regardless of whether a cube exists.
        """
        from datajunction_server.construction.build_v3 import build_metrics_sql

        result = await build_metrics_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=None,
            use_materialized=False,
        )

        # SPARK path -> catalog.schema.table references, no cube used
        assert result.cube_name is None
        assert "default.v3.orders" in result.sql
        assert "default.v3.order_items" in result.sql

    @pytest.mark.asyncio
    async def test_build_mat_col_lookup_returns_physical_name_mapping(
        self,
        client_with_build_v3,
        session,
    ):
        """
        Verifies that _build_mat_col_lookup reads combiners[*].columns to build short name to
        physical column name map.

        Creates a cube with a Materialization record whose config mimics the old-style
        Druid format where physical column names use amenable_name encoding (e.g.,
        v3_DOT_product_DOT_category instead of category).
        """
        from sqlalchemy import select

        from datajunction_server.construction.build_v3.cube_matcher import (
            _build_mat_col_lookup,
            build_sql_from_cube,
            find_matching_cube,
        )
        from datajunction_server.database.materialization import Materialization
        from datajunction_server.database.node import NodeRevision

        # Create a cube
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.cube_old_style_druid",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube for old-style Druid physical column test",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client_with_build_v3.post(
            "/data/v3.cube_old_style_druid/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_old_style_druid",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Fetch the NodeRevision for the cube and add a materialization with
        # old-style Druid column names (physical names use DOT encoding)
        result = await session.execute(
            select(NodeRevision).where(NodeRevision.name == "v3.cube_old_style_druid"),
        )
        node_rev = result.scalars().first()
        assert node_rev is not None

        old_style_mat = Materialization(
            node_revision_id=node_rev.id,
            name="old_style_druid_mat",
            strategy=None,
            schedule="",
            config={
                "combiners": [
                    {
                        "columns": [
                            {
                                "column": "category",
                                "name": "v3_DOT_product_DOT_category",
                            },
                            {
                                "column": "line_total_sum_e1f61696",
                                "name": "line_total_sum_e1f61696",
                            },
                            # Entry with missing 'name' — exercises the
                            # if short_name and physical_name: False branch
                            {"column": "orphan_col"},
                        ],
                    },
                ],
            },
            job="DruidMaterializationJob",
        )
        session.add(old_style_mat)
        await session.commit()

        # Expire to force reload from DB
        session.expire(node_rev)

        # Re-fetch with materializations eagerly loaded
        from sqlalchemy.orm import selectinload

        result2 = await session.execute(
            select(NodeRevision)
            .where(NodeRevision.name == "v3.cube_old_style_druid")
            .options(selectinload(NodeRevision.materializations)),
        )
        node_rev2 = result2.scalars().first()

        # Verify _build_mat_col_lookup returns the physical name mapping
        lookup = _build_mat_col_lookup(node_rev2)
        assert lookup == {
            "category": "v3_DOT_product_DOT_category",
            "line_total_sum_e1f61696": "line_total_sum_e1f61696",
        }

        # Verify build_sql_from_cube uses physical name alias
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
        )
        assert cube is not None

        sql_result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=["v3.total_revenue"],
            dimensions=["v3.product.category"],
            filters=None,
            dialect=Dialect.DRUID,
        )

        # The SELECT should alias the physical name to the short name
        # (physical_name != short_name triggers the alias branch)
        assert_sql_equal(
            sql_result.sql,
            """
            WITH
            cube_old_style_druid_0 AS (
                SELECT v3_DOT_product_DOT_category category, line_total_sum_e1f61696
                FROM cube_old_style_druid
            )
            SELECT
                cube_old_style_druid_0.category AS category,
                SUM(cube_old_style_druid_0.line_total_sum_e1f61696) AS total_revenue
            FROM cube_old_style_druid_0
            GROUP BY cube_old_style_druid_0.category
            """,
        )

    @pytest.mark.asyncio
    async def test_fused_cube_with_shared_short_name_reads_each_column(
        self,
        client_with_build_v3,
        session,
    ):
        """
        A fused cube with ``v3.customer.name[customer]`` and ``v3.product.name``.
        The fused config keys both by the short name ``name``. Each dimension
        must read its own physical column, alone or together.
        """
        from sqlalchemy import select
        from sqlalchemy.orm import selectinload

        from datajunction_server.database.materialization import Materialization
        from datajunction_server.database.node import NodeRevision

        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.cube_fused_short_names",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.customer.name[customer]", "v3.product.name"],
                "mode": "published",
                "description": "Fused cube with two dimensions named name",
            },
        )
        assert response.status_code == 201, response.json()
        response = await client_with_build_v3.post(
            "/data/v3.cube_fused_short_names/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_fused_short_names",
                "valid_through_ts": int(time.time() * 1000),
            },
        )
        assert response.status_code == 200, response.json()

        node_rev = (
            (
                await session.execute(
                    select(NodeRevision).where(
                        NodeRevision.name == "v3.cube_fused_short_names",
                    ),
                )
            )
            .scalars()
            .first()
        )
        # The shape that _v3_col_to_model_column stores for a fused cube.
        session.add(
            Materialization(
                node_revision_id=node_rev.id,
                name="druid_cube",
                strategy=None,
                schedule="",
                config={
                    "combiners": [
                        {
                            "columns": [
                                {
                                    "name": "name_customer",
                                    "column": "name[customer]",
                                    "semantic_entity": "v3.customer.name[customer]",
                                    "semantic_type": "dimension",
                                },
                                {
                                    "name": "name",
                                    "column": "name",
                                    "semantic_entity": "v3.product.name",
                                    "semantic_type": "dimension",
                                },
                                {
                                    "name": "line_total_sum_e1f61696",
                                    "column": "line_total_sum_e1f61696",
                                    "semantic_entity": (
                                        "v3.order_details.line_total_sum_e1f61696"
                                    ),
                                    "semantic_type": "measure",
                                },
                            ],
                        },
                    ],
                },
                job="DruidCubeMaterializationJob",
            ),
        )
        await session.commit()
        session.expire(node_rev)
        await session.execute(
            select(NodeRevision)
            .where(NodeRevision.name == "v3.cube_fused_short_names")
            .options(selectinload(NodeRevision.materializations)),
        )

        async def cube_sql(dimensions: list[str]) -> str:
            cube = await find_matching_cube(
                session,
                metrics=["v3.total_revenue"],
                dimensions=dimensions,
            )
            assert cube is not None
            result = await build_sql_from_cube(
                session=session,
                cube=cube,
                metrics=["v3.total_revenue"],
                dimensions=dimensions,
                filters=None,
                dialect=Dialect.DRUID,
            )
            return result.sql

        assert_sql_equal(
            await cube_sql(["v3.customer.name[customer]"]),
            """
            WITH
            cube_fused_short_names_0 AS (
                SELECT name_customer, line_total_sum_e1f61696
                FROM cube_fused_short_names
            )
            SELECT
                cube_fused_short_names_0.name_customer AS name_customer,
                SUM(cube_fused_short_names_0.line_total_sum_e1f61696) AS total_revenue
            FROM cube_fused_short_names_0
            GROUP BY cube_fused_short_names_0.name_customer
            """,
        )
        assert_sql_equal(
            await cube_sql(["v3.product.name"]),
            """
            WITH
            cube_fused_short_names_0 AS (
                SELECT name, line_total_sum_e1f61696
                FROM cube_fused_short_names
            )
            SELECT
                cube_fused_short_names_0.name AS name,
                SUM(cube_fused_short_names_0.line_total_sum_e1f61696) AS total_revenue
            FROM cube_fused_short_names_0
            GROUP BY cube_fused_short_names_0.name
            """,
        )
        assert_sql_equal(
            await cube_sql(["v3.product.name", "v3.customer.name[customer]"]),
            """
            WITH
            cube_fused_short_names_0 AS (
                SELECT name, name_customer, line_total_sum_e1f61696
                FROM cube_fused_short_names
            )
            SELECT
                cube_fused_short_names_0.name AS name,
                cube_fused_short_names_0.name_customer AS name_customer,
                SUM(cube_fused_short_names_0.line_total_sum_e1f61696) AS total_revenue
            FROM cube_fused_short_names_0
            GROUP BY cube_fused_short_names_0.name, cube_fused_short_names_0.name_customer
            """,
        )

    @pytest.mark.asyncio
    async def test_cube_with_multi_hop_role_reads_last_hop_alias(
        self,
        client_with_build_v3,
        session,
    ):
        """
        A cube materializes ``v3.date.month[customer->registration]`` as
        ``month_registration`` (the alias registry keeps the last hop). The
        cube query must read that column and never emit ``->`` in a name.
        """
        dimension = "v3.date.month[customer->registration]"
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": "v3.cube_multi_hop_role",
                "metrics": ["v3.total_revenue"],
                "dimensions": [dimension],
                "mode": "published",
                "description": "Cube with a multi-hop role dimension",
            },
        )
        assert response.status_code == 201, response.json()
        response = await client_with_build_v3.post(
            "/data/v3.cube_multi_hop_role/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_multi_hop_role",
                "valid_through_ts": int(time.time() * 1000),
            },
        )
        assert response.status_code == 200, response.json()

        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=[dimension],
        )
        assert cube is not None
        result = await build_sql_from_cube(
            session=session,
            cube=cube,
            metrics=["v3.total_revenue"],
            dimensions=[dimension],
            filters=None,
            dialect=Dialect.DRUID,
        )
        assert "->" not in result.sql
        assert_sql_equal(
            result.sql,
            """
            WITH
            cube_multi_hop_role_0 AS (
                SELECT month_registration, line_total_sum_e1f61696
                FROM cube_multi_hop_role
            )
            SELECT
                cube_multi_hop_role_0.month_registration AS month_registration,
                SUM(cube_multi_hop_role_0.line_total_sum_e1f61696) AS total_revenue
            FROM cube_multi_hop_role_0
            GROUP BY cube_multi_hop_role_0.month_registration
            """,
        )


class TestDataEndpointCubePath:
    """
    Tests for the /data/ endpoint that exercise the cube-to-engine resolution path.

    These tests verify that when a matching cube with availability is found,
    the /data/ endpoint uses the cube's catalog engine instead of the default.
    """

    @pytest.mark.asyncio
    async def test_data_endpoint_uses_cube_catalog_engine(
        self,
        module__client_with_build_v3,
        module__session,
        module_mocker,
    ):
        """
        Test that /data/ endpoint resolves engine from cube's availability catalog.
        """
        from unittest.mock import MagicMock

        from datajunction_server.models.query import QueryWithResults
        from datajunction_server.typing import QueryState
        from datajunction_server.utils import get_query_service_client

        client = module__client_with_build_v3

        # Create a cube
        response = await client.post(
            "/nodes/cube/",
            json={
                "name": "v3.cube_for_data_endpoint",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube for /data/ endpoint test",
            },
        )
        assert response.status_code == 201, response.json()

        # Set availability pointing to the default catalog (which has spark engine)
        valid_through_ts = int(time.time() * 1000)
        response = await client.post(
            "/data/v3.cube_for_data_endpoint/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_for_data_endpoint",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        # Capture submitted queries to verify engine resolution
        submitted_queries = []

        mock_response = QueryWithResults(
            id="test-query-id",
            submitted_query="SELECT ...",
            state=QueryState.FINISHED,
            results=[],
        )

        async def mock_submit_query_async(query_create, request_headers=None):
            submitted_queries.append(query_create)
            return mock_response

        # Create mock query service client
        mock_qs_client = MagicMock()
        mock_qs_client.submit_query = mock_submit_query_async

        # Override the dependency at the app level
        client.app.dependency_overrides[get_query_service_client] = lambda: (
            mock_qs_client
        )

        try:
            # Call /data/ endpoint with metrics that match the cube
            response = await client.get(
                "/data/",
                params={
                    "metrics": ["v3.total_revenue"],
                    "dimensions": ["v3.product.category"],
                    "use_materialized": True,
                },
            )

            assert response.status_code == 200, response.json()

            # Verify the query was submitted with the correct engine from cube's catalog
            assert len(submitted_queries) == 1
            query = submitted_queries[0]
            # The engine should be "spark" from the default catalog
            assert query.engine_name == "druid"
            assert query.catalog_name == "default"
        finally:
            # Clean up the override
            if get_query_service_client in client.app.dependency_overrides:
                del client.app.dependency_overrides[get_query_service_client]

    @pytest.mark.asyncio
    async def test_data_endpoint_dialect_override_druid_on_cube_path(
        self,
        module__client_with_build_v3,
        module__session,
        module_mocker,
    ):
        """
        dialect_override=DRUID with a matching cube hits lines 230-231 in cube_matcher.py:
        the engine-filtering branch inside the cube availability path.

        When dialect_override is DRUID, use_cube remains True so we enter the cube
        resolution path. The code then tries to find an engine whose dialect matches
        DRUID; finding none it falls back to the first available engine.
        """
        from unittest.mock import MagicMock

        from datajunction_server.models.query import QueryWithResults
        from datajunction_server.typing import QueryState
        from datajunction_server.utils import get_query_service_client

        client = module__client_with_build_v3

        # Create a cube (reuse or create new)
        response = await client.post(
            "/nodes/cube/",
            json={
                "name": "v3.cube_for_druid_dialect_override",
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.product.category"],
                "mode": "published",
                "description": "Cube for dialect_override=DRUID test",
            },
        )
        assert response.status_code == 201, response.json()

        valid_through_ts = int(time.time() * 1000)
        response = await client.post(
            "/data/v3.cube_for_druid_dialect_override/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "cube_druid_dialect",
                "valid_through_ts": valid_through_ts,
            },
        )
        assert response.status_code == 200, response.json()

        submitted_queries = []
        mock_response = QueryWithResults(
            id="test-druid-dialect-id",
            submitted_query="SELECT ...",
            state=QueryState.FINISHED,
            results=[],
        )

        async def mock_submit_query_async(query_create, request_headers=None):
            submitted_queries.append(query_create)
            return mock_response

        mock_qs_client = MagicMock()
        mock_qs_client.submit_query = mock_submit_query_async
        client.app.dependency_overrides[get_query_service_client] = lambda: (
            mock_qs_client
        )

        try:
            # dialect=druid → dialect_override=DRUID → use_cube=True
            # hits the `if dialect_override:` branch at cube_matcher.py:229-231
            response = await client.get(
                "/data/",
                params={
                    "metrics": ["v3.total_revenue"],
                    "dimensions": ["v3.product.category"],
                    "use_materialized": True,
                    "dialect": "druid",
                },
            )

            assert response.status_code == 200, response.json()
            # default catalog has a druid engine → matched directly by dialect_override
            assert len(submitted_queries) == 1
            assert submitted_queries[0].engine_name == "druid"
            assert submitted_queries[0].catalog_name == "default"
        finally:
            if get_query_service_client in client.app.dependency_overrides:
                del client.app.dependency_overrides[get_query_service_client]


class TestResolveDialectPinAware:
    """
    Tests that ``resolve_dialect_and_engine_for_metrics`` honors a pinned cube.

    Reproduces the latent correctness bug where the resolver derived the dialect
    from *any* materialized superset cube (via ``find_matching_cube``) rather than
    from the cube the caller actually pinned. When a pinned cube A is UNmaterialized
    but a separate materialized cube B covers the same metrics+dims, the old resolver
    returned DRUID (from B) while the build rendered A's source SQL — an unrunnable
    Druid-dialect query. With the fix, a pin resolves the dialect from the pinned
    cube's own availability (falling through to the Trino-preferring fallback when the
    pinned cube is unmaterialized).
    """

    @pytest.mark.asyncio
    async def test_pinned_unmaterialized_cube_does_not_inherit_other_cubes_dialect(
        self,
        client_with_build_v3,
        session,
    ):
        """Pin an UNmaterialized cube A while a materialized cube B covers the same
        metrics+dims. Discovery (no pin) picks B → DRUID; pinning A → the
        Trino-preferring fallback (A has no availability) → TRINO."""
        from datajunction_server.construction.build_v3.cube_matcher import (
            resolve_dialect_and_engine_for_metrics,
        )
        from datajunction_server.database.node import Node

        client = client_with_build_v3

        metrics = ["v3.total_revenue"]
        dimensions = ["v3.product.category"]

        # Give the default catalog a Trino engine so the metric-catalog fallback
        # has a Trino engine to prefer (BUILD_V3's default catalog ships with only
        # spark + druid). Rolled back with the function-scoped session.
        response = await client.post(
            "/engines/",
            json={"name": "trino", "version": "", "dialect": "trino"},
        )
        assert response.status_code in (200, 201), response.json()
        response = await client.post(
            "/catalogs/default/engines/",
            json=[{"name": "trino", "version": "", "dialect": "trino"}],
        )
        assert response.status_code in (200, 201), response.json()

        # Cube A: UNmaterialized (no availability).
        response = await client.post(
            "/nodes/cube/",
            json={
                "name": "v3.pin_cube_unmaterialized",
                "metrics": metrics,
                "dimensions": dimensions,
                "mode": "published",
                "description": "Pinned unmaterialized cube A",
            },
        )
        assert response.status_code == 201, response.json()

        # Cube B: MATERIALIZED (availability on the default catalog, which has a
        # druid engine) covering the same metrics+dims.
        response = await client.post(
            "/nodes/cube/",
            json={
                "name": "v3.pin_cube_materialized",
                "metrics": metrics,
                "dimensions": dimensions,
                "mode": "published",
                "description": "Materialized superset cube B",
            },
        )
        assert response.status_code == 201, response.json()
        response = await client.post(
            "/data/v3.pin_cube_materialized/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "pin_cube_materialized",
                "valid_through_ts": int(time.time() * 1000),
            },
        )
        assert response.status_code == 200, response.json()

        # Discovery path (no pin): find_matching_cube picks the materialized B, so
        # the dialect comes from B's availability catalog → DRUID.
        discovered = await resolve_dialect_and_engine_for_metrics(
            session,
            metrics=metrics,
            dimensions=dimensions,
        )
        assert discovered.dialect == Dialect.DRUID
        assert discovered.cube is not None
        assert discovered.cube.name == "v3.pin_cube_materialized"

        # Pinned path: pin the UNmaterialized cube A. Its availability is falsy, so
        # the resolver must NOT return B's DRUID dialect; it falls through to the
        # metric-catalog fallback which prefers Trino → TRINO. This is the assertion
        # that proves the bug is fixed.
        cube_a_node = await Node.get_cube_by_name(
            session,
            "v3.pin_cube_unmaterialized",
        )
        cube_a_rev = cube_a_node.current
        assert cube_a_rev.availability is None

        pinned = await resolve_dialect_and_engine_for_metrics(
            session,
            metrics=metrics,
            dimensions=dimensions,
            matched_cube=cube_a_rev,
        )
        assert pinned.dialect == Dialect.TRINO
        # Fell through to the metric-catalog fallback, so no cube is returned.
        assert pinned.cube is None


class TestCubeRangeGating:
    """
    With ``cube_range_gating`` on, find_matching_cube skips a cube whose
    availability range does not cover the date bounds that the query states on
    the cube's temporal partition, so the query falls back.
    """

    CUBE = "v3.range_gated_cube"
    DATE = "v3.date.date_id[order]"

    @staticmethod
    def _configure(mocker, *, gating: bool) -> None:
        # A real Settings instance, so renaming the setting fails here loudly.
        mocker.patch(
            "datajunction_server.construction.build_v3.cube_matcher.get_settings",
            return_value=Settings(cube_range_gating=gating),
        )

    async def _create_cube(
        self,
        client,
        min_: str,
        max_: str,
        *,
        name: str = CUBE,
        dimensions: tuple[str, ...] = (DATE, "v3.product.category"),
    ) -> None:
        """A cube partitioned on the order date, available for [min_, max_]."""
        response = await client.post(
            "/nodes/cube/",
            json={
                "name": name,
                "metrics": ["v3.total_revenue"],
                "dimensions": list(dimensions),
                "mode": "published",
                "description": "Cube with a temporal partition",
            },
        )
        assert response.status_code == 201, response.json()
        response = await client.post(
            f"/nodes/{name}/columns/{self.DATE}/partition",
            json={"type_": "temporal", "format": "yyyyMMdd", "granularity": "day"},
        )
        assert response.status_code == 201, response.json()
        response = await client.post(
            f"/data/{name}/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": name.split(".")[-1],
                "valid_through_ts": int(time.time() * 1000),
                "temporal_partitions": ["date_id"],
                "min_temporal_partition": [min_],
                "max_temporal_partition": [max_],
            },
        )
        assert response.status_code == 200, response.json()

    async def _match(
        self,
        session,
        filters: list[str] | None,
        *,
        require_availability: bool = True,
    ):
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=[self.DATE],
            filters=filters,
            require_availability=require_availability,
        )
        return cube.name if cube else None

    @pytest.mark.asyncio
    async def test_range_before_availability_does_not_route_to_cube(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """A cube available for one day does not answer a query for earlier days."""
        self._configure(mocker, gating=True)
        await self._create_cube(client_with_build_v3, "20261104", "20261104")
        filters = [f"{self.DATE} BETWEEN 20261101 AND 20261103"]
        assert await self._match(session, filters) is None

    @pytest.mark.asyncio
    async def test_covered_range_routes_to_cube(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """A query inside the availability range uses the cube."""
        self._configure(mocker, gating=True)
        await self._create_cube(client_with_build_v3, "20261101", "20261110")
        filters = [f"{self.DATE} >= 20261102", f"{self.DATE} <= 20261110"]
        assert await self._match(session, filters) == self.CUBE

    @pytest.mark.asyncio
    async def test_only_stated_bounds_are_checked(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """
        An open side is not checked; a stated side outside the range is.
        """
        self._configure(mocker, gating=True)
        await self._create_cube(client_with_build_v3, "20261101", "20261110")
        # No upper bound: the cube stops at 20261110, but the query does not say.
        assert await self._match(session, [f"{self.DATE} >= 20261105"]) == self.CUBE
        # No lower bound: the same for history before 20261101.
        assert await self._match(session, [f"{self.DATE} < 20261106"]) == self.CUBE
        # A stated side outside the range rejects the cube.
        assert await self._match(session, [f"{self.DATE} >= 20261020"]) is None
        assert await self._match(session, [f"{self.DATE} <= 20261115"]) is None

    @pytest.mark.asyncio
    async def test_gating_off_routes_to_cube(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """With the setting off, the range is not checked."""
        self._configure(mocker, gating=False)
        await self._create_cube(client_with_build_v3, "20261104", "20261104")
        filters = [f"{self.DATE} BETWEEN 20261101 AND 20261103"]
        assert await self._match(session, filters) == self.CUBE

    @pytest.mark.asyncio
    async def test_no_temporal_filter_routes_to_cube(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """A query with no bound on the temporal partition is not gated."""
        self._configure(mocker, gating=True)
        await self._create_cube(client_with_build_v3, "20261104", "20261104")
        assert await self._match(session, None) == self.CUBE
        assert (
            await self._match(session, ["v3.product.category = 'Electronics'"])
            == self.CUBE
        )

    @pytest.mark.asyncio
    async def test_bound_past_the_far_end_does_not_route_to_cube(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """
        A floor after the covered end, or a ceiling before the covered start,
        asks for nothing the cube holds.
        """
        self._configure(mocker, gating=True)
        await self._create_cube(client_with_build_v3, "20261101", "20261110")
        assert await self._match(session, [f"{self.DATE} >= 20261120"]) is None
        assert await self._match(session, [f"{self.DATE} <= 20261020"]) is None

    @pytest.mark.asyncio
    async def test_in_or_and_quoted_bounds_are_gated(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """IN lists, ORs on the date and quoted digit literals state bounds."""
        self._configure(mocker, gating=True)
        await self._create_cube(client_with_build_v3, "20261104", "20261104")
        for rejected in (
            f"{self.DATE} IN (20261101, 20261102)",
            f"{self.DATE} = 20261101 OR {self.DATE} = 20261104",
            f"{self.DATE} = '20261101'",
        ):
            assert await self._match(session, [rejected]) is None, rejected
        for routed in (
            f"{self.DATE} IN (20261104)",
            f"{self.DATE} = '20261104'",
            # NOT IN states no bound.
            f"{self.DATE} NOT IN (20261101, 20261102)",
            # One branch has no bound on the date, so the OR has none.
            f"{self.DATE} = 20261101 OR v3.product.category = 'Electronics'",
        ):
            assert await self._match(session, [routed]) == self.CUBE, routed

    @pytest.mark.asyncio
    async def test_strict_bounds_step_one_calendar_day(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """
        ``< 20261201`` asks through 20261130, and ``> 20261031`` from
        20261101, so a cube that holds November answers a November query.
        """
        self._configure(mocker, gating=True)
        await self._create_cube(client_with_build_v3, "20261101", "20261130")
        filters = [f"{self.DATE} > 20261031", f"{self.DATE} < 20261201"]
        assert await self._match(session, filters) == self.CUBE
        # One day more on either side is not covered.
        assert await self._match(session, [f"{self.DATE} < 20261202"]) is None
        assert await self._match(session, [f"{self.DATE} > 20261030"]) is None

    @pytest.mark.asyncio
    async def test_strict_bounds_across_a_year_boundary(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """A December cube answers ``> 20261130 AND < 20270101``."""
        self._configure(mocker, gating=True)
        await self._create_cube(client_with_build_v3, "20261201", "20261231")
        filters = [f"{self.DATE} > 20261130 AND {self.DATE} < 20270101"]
        assert await self._match(session, filters) == self.CUBE

    @pytest.mark.asyncio
    async def test_availability_not_required_skips_the_gate(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """With ``require_availability=False`` the range is not checked."""
        self._configure(mocker, gating=True)
        await self._create_cube(client_with_build_v3, "20261104", "20261104")
        filters = [f"{self.DATE} BETWEEN 20261101 AND 20261103"]
        assert (
            await self._match(session, filters, require_availability=False) == self.CUBE
        )

    @pytest.mark.asyncio
    async def test_gated_cube_is_skipped_for_another_that_covers(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """
        The smaller cube is preferred, but it does not cover the range, so the
        larger cube that does is picked.
        """
        small = "v3.range_gated_small_cube"
        self._configure(mocker, gating=True)
        await self._create_cube(
            client_with_build_v3,
            "20261104",
            "20261104",
            name=small,
            dimensions=(self.DATE,),
        )
        await self._create_cube(client_with_build_v3, "20261101", "20261110")
        assert await self._match(session, [f"{self.DATE} = 20261104"]) == small
        filters = [f"{self.DATE} BETWEEN 20261101 AND 20261103"]
        assert await self._match(session, filters) == self.CUBE

    @pytest.mark.asyncio
    async def test_metrics_sql_falls_back_from_a_gated_cube(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """
        End to end: the metrics SQL for a range the cube does not cover is
        built from the sources, not from the cube table.
        """
        self._configure(mocker, gating=True)
        await self._create_cube(client_with_build_v3, "20261104", "20261104")

        covered = await build_metrics_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=[self.DATE],
            filters=[f"{self.DATE} = 20261104"],
        )
        assert covered.cube_name == self.CUBE
        assert "range_gated_cube" in covered.sql

        fallback = await build_metrics_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=[self.DATE],
            filters=[f"{self.DATE} BETWEEN 20261101 AND 20261103"],
        )
        assert fallback.cube_name is None
        assert fallback.dialect != Dialect.DRUID
        assert "range_gated_cube" not in fallback.sql

    @pytest.mark.asyncio
    async def test_unjudged_cube_warns_only_when_it_otherwise_matches(
        self,
        mocker,
        caplog,
        client_with_build_v3,
        session,
    ):
        """
        A cube whose range is not an integer is passed with one warning, but
        only when the gate is reached: a cube skipped because it lacks a
        dimension logs no range warning.
        """
        self._configure(mocker, gating=True)
        await self._create_cube(client_with_build_v3, "2026-11-01", "2026-11-10")
        filters = [f"{self.DATE} >= 20261101"]
        logger_name = "datajunction_server.construction.build_v3.preagg_freshness"

        with caplog.at_level("WARNING", logger=logger_name):
            skipped = await find_matching_cube(
                session,
                metrics=["v3.total_revenue"],
                dimensions=[self.DATE, "v3.product.subcategory"],
                filters=filters,
                require_availability=True,
            )
        assert skipped is None
        assert not [r for r in caplog.records if r.name == logger_name]

        with caplog.at_level("WARNING", logger=logger_name):
            assert await self._match(session, filters) == self.CUBE
        warnings = [r.getMessage() for r in caplog.records if r.name == logger_name]
        assert len(warnings) == 1
        assert self.CUBE in warnings[0]
        assert "is not an integer" in warnings[0]


class TestServePreviousCubeVersion:
    """
    With ``cube_serve_previous_version`` on, when no current cube revision can
    serve a query, the newest previous revision of a candidate cube serves it
    if its range covers the query and the metrics did not change (IMP-1).
    """

    CUBE = "v3.serve_previous_cube"
    DATE = "v3.date.date_id[order]"
    FILTERS = [f"{DATE} BETWEEN 20261102 AND 20261105"]

    @staticmethod
    def _configure(mocker, *, serve_previous: bool, gating: bool = True) -> None:
        mocker.patch(
            "datajunction_server.construction.build_v3.cube_matcher.get_settings",
            return_value=Settings(
                cube_range_gating=gating,
                cube_serve_previous_version=serve_previous,
            ),
        )

    async def _post_availability(self, client, min_: str, max_: str) -> None:
        response = await client.post(
            f"/data/{self.CUBE}/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "serve_previous_cube",
                "valid_through_ts": int(time.time() * 1000),
                "temporal_partitions": ["date_id"],
                "min_temporal_partition": [min_],
                "max_temporal_partition": [max_],
            },
        )
        assert response.status_code == 200, response.json()

    async def _bumped_cube(self, client) -> None:
        """
        A cube with data for 20261101..20261110 on v1.0, then a version bump
        to v2.0 (one dimension less) that has no data yet.
        """
        response = await client.post(
            "/nodes/cube/",
            json={
                "name": self.CUBE,
                "metrics": ["v3.total_revenue"],
                "dimensions": [self.DATE, "v3.product.category"],
                "mode": "published",
                "description": "Cube with a temporal partition",
            },
        )
        assert response.status_code == 201, response.json()
        response = await client.post(
            f"/nodes/{self.CUBE}/columns/{self.DATE}/partition",
            json={"type_": "temporal", "format": "yyyyMMdd", "granularity": "day"},
        )
        assert response.status_code == 201, response.json()
        await self._post_availability(client, "20261101", "20261110")
        response = await client.patch(
            f"/nodes/{self.CUBE}",
            json={"dimensions": [self.DATE]},
        )
        assert response.status_code == 200, response.json()
        assert response.json()["version"] == "v2.0"

    async def _match(self, session, filters: list[str] | None = FILTERS):
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=[self.DATE],
            filters=filters,
        )
        return (cube.name, cube.version) if cube else None

    @pytest.mark.asyncio
    async def test_off_does_not_serve_previous(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """With the setting off, a bumped cube with no data does not serve."""
        self._configure(mocker, serve_previous=False)
        await self._bumped_cube(client_with_build_v3)
        assert await self._match(session) is None

    @pytest.mark.asyncio
    async def test_serves_previous_while_current_has_no_data(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """The previous revision serves a query that its range covers."""
        self._configure(mocker, serve_previous=True)
        await self._bumped_cube(client_with_build_v3)
        assert await self._match(session) == (self.CUBE, "v1.0")
        # Also with the range gate off: the range is always checked here.
        self._configure(mocker, serve_previous=True, gating=False)
        assert await self._match(session) == (self.CUBE, "v1.0")

    @pytest.mark.asyncio
    async def test_range_outside_previous_does_not_serve(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """A query past the previous revision's range falls back."""
        self._configure(mocker, serve_previous=True)
        await self._bumped_cube(client_with_build_v3)
        filters = [f"{self.DATE} BETWEEN 20261105 AND 20261112"]
        assert await self._match(session, filters) is None

    @pytest.mark.asyncio
    async def test_current_serves_when_it_covers(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """
        While the current revision covers only part of the range, the previous
        one serves. Once the current one covers it, the current one serves.
        """
        self._configure(mocker, serve_previous=True)
        await self._bumped_cube(client_with_build_v3)
        await self._post_availability(client_with_build_v3, "20261105", "20261110")
        assert await self._match(session) == (self.CUBE, "v1.0")
        await self._post_availability(client_with_build_v3, "20261101", "20261110")
        session.expire_all()
        assert await self._match(session) == (self.CUBE, "v2.0")

    @pytest.mark.asyncio
    async def test_changed_metric_does_not_serve_previous(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """
        A metric whose query changed has other components, so the previous
        table does not hold them.
        """
        self._configure(mocker, serve_previous=True)
        await self._bumped_cube(client_with_build_v3)
        response = await client_with_build_v3.patch(
            "/nodes/v3.total_revenue",
            json={"query": "SELECT SUM(line_total * 2) FROM v3.order_details"},
        )
        assert response.status_code == 200, response.json()
        session.expire_all()
        assert await self._match(session) is None

    @pytest.mark.asyncio
    async def test_previous_revision_result_is_flagged_stale(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """
        SQL built from a previous revision carries a STALE_CUBE_VERSION warning.
        SQL built from the current revision does not.
        """
        self._configure(mocker, serve_previous=True)
        await self._bumped_cube(client_with_build_v3)
        result = await build_metrics_sql(
            session=session,
            metrics=["v3.total_revenue"],
            dimensions=[self.DATE],
            filters=self.FILTERS,
            dialect=Dialect.DRUID,
            use_materialized=True,
        )
        assert result.cube_name == self.CUBE
        stale = [w for w in result.warnings if w.code == ErrorCode.STALE_CUBE_VERSION]
        assert len(stale) == 1
        assert stale[0].debug == {
            "cube": self.CUBE,
            "served_from_version": "v1.0",
            "current_version": "v2.0",
        }

        await self._post_availability(client_with_build_v3, "20261101", "20261110")
        session.expire_all()
        cube = await find_matching_cube(
            session,
            metrics=["v3.total_revenue"],
            dimensions=[self.DATE],
            filters=self.FILTERS,
        )
        assert cube.version == "v2.0"
        assert stale_cube_warning(cube) is None

    @pytest.mark.asyncio
    async def test_newest_previous_revision_and_smallest_grain_win(
        self,
        mocker,
        client_with_build_v3,
        session,
    ):
        """
        Of the previous revisions of one cube, the newest one that serves wins.
        Across cubes, the smallest grain wins, and a tie keeps the first found.
        """
        self._configure(mocker, serve_previous=True)
        # Cube A: v1.0 and v2.0 have data, v2.1 (current) has none.
        await self._bumped_cube(client_with_build_v3)
        await self._post_availability(client_with_build_v3, "20261101", "20261110")
        response = await client_with_build_v3.patch(
            f"/nodes/{self.CUBE}",
            json={"description": "Another description"},
        )
        assert response.status_code == 200, response.json()
        assert response.json()["version"] == "v2.1"
        session.expire_all()
        assert await self._match(session) == (self.CUBE, "v2.0")

        # Cube B, with the same grain: v1.0 has data, v1.1 (current) has none.
        cube_b = f"{self.CUBE}_b"
        response = await client_with_build_v3.post(
            "/nodes/cube/",
            json={
                "name": cube_b,
                "metrics": ["v3.total_revenue"],
                "dimensions": [self.DATE],
                "mode": "published",
                "description": "Cube with a temporal partition",
            },
        )
        assert response.status_code == 201, response.json()
        response = await client_with_build_v3.post(
            f"/nodes/{cube_b}/columns/{self.DATE}/partition",
            json={"type_": "temporal", "format": "yyyyMMdd", "granularity": "day"},
        )
        assert response.status_code == 201, response.json()
        response = await client_with_build_v3.post(
            f"/data/{cube_b}/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": "serve_previous_cube_b",
                "valid_through_ts": int(time.time() * 1000),
                "temporal_partitions": ["date_id"],
                "min_temporal_partition": ["20261101"],
                "max_temporal_partition": ["20261110"],
            },
        )
        assert response.status_code == 200, response.json()
        response = await client_with_build_v3.patch(
            f"/nodes/{cube_b}",
            json={"description": "Another description"},
        )
        assert response.status_code == 200, response.json()
        assert response.json()["version"] == "v1.1"
        session.expire_all()
        # B's revisions are newer, so B is found first; A ties on grain.
        assert await self._match(session) == (cube_b, "v1.0")
