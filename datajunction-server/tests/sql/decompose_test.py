"""
Tests for ``datajunction_server.sql.decompose``.
"""

from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.database.node import Node, NodeRelationship, NodeRevision
from datajunction_server.errors import DJInvalidInputException
from datajunction_server.models.cube_materialization import (
    Aggregability,
    AggregationRule,
    MetricComponent,
)
from datajunction_server.models.engine import Dialect
from datajunction_server.models.materialization import MaterializationTarget
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.reaggregate import (
    DimensionReaggregateRule,
    ReaggregateSpec,
    ReaggregationFunction,
)
from datajunction_server.sql import functions as dj_functions
from datajunction_server.sql.decompose import (
    DECOMPOSITION_REGISTRY,
    DUPLICATION_INVARIANT_AGGREGATIONS,
    FAMILY_DECOMPOSITION_REGISTRY,
    AggDecomposition,
    ComponentDef,
    MetricComponentExtractor,
    decomposes_family,
    get_decomposition,
    component_params_match,
    incompatible_functions,
    is_duplication_invariant,
    is_metric_duplication_sensitive,
    make_func,
    parenthesize_if_needed,
    safe_denominator,
    wrap_divisions_in_nullif,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.ast import to_sql
from datajunction_server.sql.parsing.backends.antlr4 import parse
from datajunction_server.sql.parsing.backends.exceptions import DJParseException
from tests.construction.build_v3 import assert_sql_equal


@pytest_asyncio.fixture
async def parent_node(clean_session: AsyncSession, clean_current_user):
    """Create a parent source node called 'parent_node'."""
    session = clean_session
    current_user = clean_current_user
    node = Node(
        name="parent_node",
        type=NodeType.SOURCE,
        current_version="v1.0",
        created_by_id=current_user.id,
    )
    session.add(node)
    await session.flush()

    revision = NodeRevision(
        node_id=node.id,
        version="v1.0",
        name="parent_node",
        type=NodeType.SOURCE,
        created_by_id=current_user.id,
    )
    session.add(revision)
    await session.flush()
    return node


@pytest_asyncio.fixture
async def create_metric(session: AsyncSession, current_user, parent_node):
    """Fixture to create a metric node with a query."""
    created_metrics: list[NodeRevision] = []

    async def _create(
        query: str,
        name: str | None = None,
        parent=None,
        reaggregate: dict[str, object] | None = None,
    ):
        parent_to_use = parent if parent else parent_node
        metric_name = name or f"test_metric_{len(created_metrics)}"

        metric_node = Node(
            name=metric_name,
            type=NodeType.METRIC,
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        session.add(metric_node)
        await session.flush()

        metric_rev = NodeRevision(
            node_id=metric_node.id,
            version="v1.0",
            name=metric_name,
            type=NodeType.METRIC,
            query=query,
            reaggregate=reaggregate,
            created_by_id=current_user.id,
        )
        session.add(metric_rev)
        await session.flush()

        rel = NodeRelationship(parent_id=parent_to_use.id, child_id=metric_rev.id)
        session.add(rel)
        await session.flush()

        created_metrics.append(metric_rev)
        return metric_rev

    return _create


@pytest.mark.asyncio
async def test_simple_sum(session: AsyncSession, create_metric):
    """
    Test decomposition for a metric definition that is a simple sum.
    """
    metric_rev = await create_metric("SELECT SUM(sales_amount) FROM parent_node")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="sales_amount_sum_b5a3cefe",
            expression="sales_amount",
            aggregation="SUM",
            merge="SUM",  # SUM merges as SUM
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(sales_amount_sum_b5a3cefe) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_reaggregate_sum_attaches_spec(session: AsyncSession, create_metric):
    """
    Semi-additive declarations attach to the single extracted base measure.
    """
    metric_rev = await create_metric(
        "SELECT SUM(account_balance) FROM parent_node",
        reaggregate={
            "rules": [
                {
                    "dimension": "default.date_dim.date",
                    "fn": "last_value",
                },
            ],
        },
    )

    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    expected_spec = DimensionReaggregateRule(
        dimension="default.date_dim.date",
        fn=ReaggregationFunction.LAST_VALUE,
    )
    assert measures == [
        MetricComponent(
            name="account_balance_sum_8e611a76",
            expression="account_balance",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(
                type=Aggregability.FULL,
                reaggregate=expected_spec,
            ),
        ),
    ]
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(account_balance_sum_8e611a76) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_reaggregate_multiple_rules_not_supported(
    session: AsyncSession,
    create_metric,
):
    """
    V1 semi-additive metrics support one dimension-specific rule.
    """
    metric_rev = await create_metric(
        "SELECT SUM(account_balance) FROM parent_node",
        reaggregate={
            "rules": [
                {
                    "dimension": "default.date_dim.date",
                    "fn": "last_value",
                },
                {
                    "dimension": "default.region_dim.region",
                    "fn": "first_value",
                },
            ],
        },
    )

    extractor = MetricComponentExtractor(metric_rev.id)
    with pytest.raises(DJInvalidInputException, match="exactly one rule"):
        await extractor.extract(session)


@pytest.mark.asyncio
async def test_reaggregate_unsupported_dimension_function_not_supported(
    session: AsyncSession,
    create_metric,
):
    """
    Dimension-specific reaggregate accepts only collapse-safe functions.
    """
    metric_rev = await create_metric(
        "SELECT SUM(account_balance) FROM parent_node",
        reaggregate={
            "rules": [
                {
                    "dimension": "default.date_dim.date",
                    "fn": "sum",
                },
            ],
        },
    )

    extractor = MetricComponentExtractor(metric_rev.id)
    with pytest.raises(
        DJInvalidInputException,
        match="unsupported dimension reaggregation function",
    ):
        await extractor.extract(session)


@pytest.mark.asyncio
async def test_sum_with_cast(session: AsyncSession, create_metric):
    """
    Test decomposition for a metric definition that has a sum with a cast.
    """
    metric_rev = await create_metric(
        "SELECT CAST(SUM(sales_amount) AS DOUBLE) * 100.0 FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="sales_amount_sum_b5a3cefe",
            expression="sales_amount",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT CAST(SUM(sales_amount_sum_b5a3cefe) AS DOUBLE) * 100.0 FROM parent_node",
    )

    metric_rev2 = await create_metric(
        "SELECT 100.0 * SUM(sales_amount) FROM parent_node",
    )
    extractor2 = MetricComponentExtractor(metric_rev2.id)
    measures, derived_sql = await extractor2.extract(session)
    expected_measures = [
        MetricComponent(
            name="sales_amount_sum_b5a3cefe",
            expression="sales_amount",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT 100.0 * SUM(sales_amount_sum_b5a3cefe) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_sum_with_coalesce(session: AsyncSession, create_metric):
    """
    Test decomposition for a metric definition that has a sum with coalesce.
    """
    metric_rev = await create_metric(
        "SELECT COALESCE(SUM(sales_amount), 0) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="sales_amount_sum_b5a3cefe",
            expression="sales_amount",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT COALESCE(SUM(sales_amount_sum_b5a3cefe), 0) FROM parent_node",
    )

    metric_rev2 = await create_metric(
        "SELECT SUM(COALESCE(sales_amount, 0)) FROM parent_node",
    )
    extractor2 = MetricComponentExtractor(metric_rev2.id)
    measures, derived_sql = await extractor2.extract(session)
    expected_measures = [
        MetricComponent(
            name="sales_amount_sum_65a3b528",
            expression="COALESCE(sales_amount, 0)",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(sales_amount_sum_65a3b528) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_multiple_sums(session: AsyncSession, create_metric):
    """
    Test decomposition for a metric definition that has multiple sums.
    """
    metric_rev = await create_metric(
        "SELECT SUM(sales_amount) + SUM(fraud_sales) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="sales_amount_sum_b5a3cefe",
            expression="sales_amount",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
        MetricComponent(
            name="fraud_sales_sum_0e1bc4a2",
            expression="fraud_sales",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(sales_amount_sum_b5a3cefe) + "
        "SUM(fraud_sales_sum_0e1bc4a2) FROM parent_node",
    )

    metric_rev2 = await create_metric(
        "SELECT SUM(sales_amount) - SUM(fraud_sales) FROM parent_node",
    )
    extractor2 = MetricComponentExtractor(metric_rev2.id)
    measures, derived_sql = await extractor2.extract(session)
    expected_measures = [
        MetricComponent(
            name="sales_amount_sum_b5a3cefe",
            expression="sales_amount",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
        MetricComponent(
            name="fraud_sales_sum_0e1bc4a2",
            expression="fraud_sales",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(sales_amount_sum_b5a3cefe) - "
        "SUM(fraud_sales_sum_0e1bc4a2) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_nested_functions(session: AsyncSession, create_metric):
    """
    Test behavior with deeply nested functions inside aggregations.
    """
    metric_rev = await create_metric(
        "SELECT SUM(ROUND(COALESCE(sales_amount, 0) * 1.1)) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="sales_amount_sum_090066cf",
            expression="ROUND(COALESCE(sales_amount, 0) * 1.1)",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(sales_amount_sum_090066cf) FROM parent_node",
    )

    metric_rev2 = await create_metric(
        "SELECT LN(SUM(COALESCE(sales_amount, 0)) + 1) FROM parent_node",
    )
    extractor2 = MetricComponentExtractor(metric_rev2.id)
    measures, derived_sql = await extractor2.extract(session)
    expected_measures = [
        MetricComponent(
            name="sales_amount_sum_65a3b528",
            expression="COALESCE(sales_amount, 0)",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT LN(SUM(sales_amount_sum_65a3b528) + 1) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_average(session: AsyncSession, create_metric):
    """
    Test decomposition for a metric definition that uses AVG.

    AVG decomposes into two components:
    - SUM: aggregation=SUM, merge=SUM
    - COUNT: aggregation=COUNT, merge=SUM (counts roll up as sums)

    The combiner is: SUM(sum_col) / SUM(count_col)
    """
    metric_rev = await create_metric("SELECT AVG(sales_amount) FROM parent_node")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    expected_measures = [
        MetricComponent(
            name="sales_amount_count_b5a3cefe",
            expression="sales_amount",
            aggregation="COUNT",
            merge="SUM",  # COUNT merges as SUM
            rule=AggregationRule(type=Aggregability.FULL),
        ),
        MetricComponent(
            name="sales_amount_sum_b5a3cefe",
            expression="sales_amount",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(sales_amount_sum_b5a3cefe) / "
        "NULLIF(SUM(sales_amount_count_b5a3cefe), 0) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_rate(session: AsyncSession, create_metric):
    """
    Test decomposition for a rate metric definition.
    """
    metric_rev = await create_metric(
        "SELECT SUM(clicks) / SUM(impressions) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures0 = [
        MetricComponent(
            name="clicks_sum_c45fd8cf",
            expression="clicks",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
        MetricComponent(
            name="impressions_sum_3be0a0e7",
            expression="impressions",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures0
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(clicks_sum_c45fd8cf) / NULLIF(SUM(impressions_sum_3be0a0e7), 0) FROM parent_node",
    )

    metric_rev2 = await create_metric(
        "SELECT 1.0 * SUM(clicks) / NULLIF(SUM(impressions), 0) FROM parent_node",
    )
    extractor2 = MetricComponentExtractor(metric_rev2.id)
    measures, derived_sql = await extractor2.extract(session)
    expected_measures = [
        MetricComponent(
            name="clicks_sum_c45fd8cf",
            expression="clicks",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
        MetricComponent(
            name="impressions_sum_3be0a0e7",
            expression="impressions",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT 1.0 * SUM(clicks_sum_c45fd8cf) / "
        "NULLIF(SUM(impressions_sum_3be0a0e7), 0) FROM parent_node",
    )

    metric_rev3 = await create_metric(
        "SELECT CAST(CAST(SUM(clicks) AS INT) AS DOUBLE) / "
        "CAST(SUM(impressions) AS DOUBLE) FROM parent_node",
    )
    extractor3 = MetricComponentExtractor(metric_rev3.id)
    measures, derived_sql = await extractor3.extract(session)
    assert measures == expected_measures0
    assert_sql_equal(
        str(derived_sql),
        "SELECT CAST(CAST(SUM(clicks_sum_c45fd8cf) AS INT) AS DOUBLE) / "
        "NULLIF(CAST(SUM(impressions_sum_3be0a0e7) AS DOUBLE), 0) FROM parent_node",
    )

    metric_rev4 = await create_metric(
        "SELECT COALESCE(SUM(clicks) / SUM(impressions), 0) FROM parent_node",
    )
    extractor4 = MetricComponentExtractor(metric_rev4.id)
    measures, derived_sql = await extractor4.extract(session)
    expected_measures = [
        MetricComponent(
            name="clicks_sum_c45fd8cf",
            expression="clicks",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
        MetricComponent(
            name="impressions_sum_3be0a0e7",
            expression="impressions",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT COALESCE(SUM(clicks_sum_c45fd8cf) / "
        "NULLIF(SUM(impressions_sum_3be0a0e7), 0), 0) FROM parent_node",
    )

    metric_rev5 = await create_metric(
        "SELECT IF(SUM(clicks) > 0, CAST(SUM(impressions) AS DOUBLE) "
        "/ CAST(SUM(clicks) AS DOUBLE), NULL) FROM parent_node",
    )
    extractor5 = MetricComponentExtractor(metric_rev5.id)
    measures, derived_sql = await extractor5.extract(session)
    expected_measures = [
        MetricComponent(
            name="clicks_sum_c45fd8cf",
            expression="clicks",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
        MetricComponent(
            name="impressions_sum_3be0a0e7",
            expression="impressions",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT IF(SUM(clicks_sum_c45fd8cf) > 0, CAST(SUM(impressions_sum_3be0a0e7) AS DOUBLE)"
        " / NULLIF(CAST(SUM(clicks_sum_c45fd8cf) AS DOUBLE), 0), NULL) FROM parent_node",
    )

    metric_rev6 = await create_metric(
        "SELECT ln(sum(clicks) + 1) / sum(views) FROM parent_node",
    )
    extractor6 = MetricComponentExtractor(metric_rev6.id)
    measures, derived_sql = await extractor6.extract(session)
    expected_measures = [
        MetricComponent(
            name="clicks_sum_c45fd8cf",
            expression="clicks",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
        MetricComponent(
            name="views_sum_d8e39817",
            expression="views",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT ln(SUM(clicks_sum_c45fd8cf) + 1) / NULLIF(SUM(views_sum_d8e39817), 0) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_max_if(session: AsyncSession, create_metric):
    """
    Test decomposition for a metric definition that uses MAX.
    """
    metric_rev = await create_metric("SELECT MAX(IF(condition, 1, 0)) FROM parent_node")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="condition_max_f04b0c57",
            expression="IF(condition, 1, 0)",
            aggregation="MAX",
            merge="MAX",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT MAX(condition_max_f04b0c57) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_fraction_with_if(session: AsyncSession, create_metric):
    """
    Test decomposition for a rate metric with complex numerator and denominators.
    """
    metric_rev = await create_metric(
        "SELECT IF(SUM(COALESCE(action, 0)) > 0, "
        "CAST(SUM(COALESCE(action_two, 0)) AS DOUBLE) / "
        "CAST(SUM(COALESCE(action, 0)) AS DOUBLE), NULL) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    expected_measures = [
        MetricComponent(
            name="action_sum_c9802ccb",
            expression="COALESCE(action, 0)",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
        MetricComponent(
            name="action_two_sum_05d921a8",
            expression="COALESCE(action_two, 0)",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT IF(SUM(action_sum_c9802ccb) > 0, "
        "CAST(SUM(action_two_sum_05d921a8) AS DOUBLE) / "
        "NULLIF(CAST(SUM(action_sum_c9802ccb) AS DOUBLE), 0), NULL) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_count(session: AsyncSession, create_metric):
    """
    Test decomposition for a count metric.

    COUNT aggregation merges as SUM (sum up the counts).
    """
    metric_rev = await create_metric(
        "SELECT COUNT(IF(action = 1, action_event_ts, 0)) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="action_action_event_ts_count_7d582e65",
            expression="IF(action = 1, action_event_ts, 0)",
            aggregation="COUNT",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    # Verify COUNT merges as SUM
    assert measures[0].merge == "SUM"
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(action_action_event_ts_count_7d582e65) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_count_distinct_rate(session: AsyncSession, create_metric):
    """
    Test decomposition for a metric that uses count distinct.

    Plain-column ``COUNT(DISTINCT col)`` keeps ``col`` as ``component.name``
    (no hash) — there's no expression ambiguity to disambiguate, and the
    bare name matches the column already projected as the grain alias in
    measures SQL.  ``derived_expression`` then references the same column
    that the live SQL output exposes, so external evaluators can resolve
    it directly.
    """
    metric_rev = await create_metric(
        "SELECT COUNT(DISTINCT user_id) / COUNT(action) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="user_id",
            expression="user_id",
            aggregation=None,
            merge=None,
            rule=AggregationRule(
                type=Aggregability.LIMITED,
                level=["user_id"],
            ),
            grain_alias="user_id",
        ),
        MetricComponent(
            name="action_count_50d753fd",
            expression="action",
            aggregation="COUNT",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT COUNT( DISTINCT user_id) / "
        "NULLIF(SUM(action_count_50d753fd), 0) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_count_distinct_complex_expression_keeps_hashed_name(
    session: AsyncSession,
    create_metric,
):
    """
    ``COUNT(DISTINCT <expression>)`` over a non-Column argument keeps
    the hashed ``<base>_distinct_<hash>`` component name — the hash
    disambiguates different expressions that share a column-name
    prefix, and there's no bare column to alias the projection under.
    ``grain_alias`` equals ``component.name`` in this case so the
    projection alias is the same stable identifier.
    """
    metric_rev = await create_metric(
        "SELECT COUNT(DISTINCT CASE WHEN is_active THEN user_id ELSE NULL END) "
        "FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expression = (
        "CASE \n        WHEN is_active THEN user_id\n        ELSE NULL\n    END"
    )
    assert measures == [
        MetricComponent(
            name="is_active_user_id_distinct_62ecf94a",
            expression=expression,
            aggregation=None,
            merge=None,
            rule=AggregationRule(
                type=Aggregability.LIMITED,
                level=[expression],
            ),
            grain_alias="is_active_user_id_distinct_62ecf94a",
        ),
    ]
    assert_sql_equal(
        str(derived_sql),
        "SELECT COUNT( DISTINCT is_active_user_id_distinct_62ecf94a) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_any_value(session: AsyncSession, create_metric):
    """
    Test decomposition for a metric definition that has ANY_VALUE as the agg function
    """
    metric_rev = await create_metric("SELECT ANY_VALUE(sales_amount) FROM parent_node")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="sales_amount_any_value_b5a3cefe",
            expression="sales_amount",
            aggregation="ANY_VALUE",
            merge="ANY_VALUE",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT ANY_VALUE(sales_amount_any_value_b5a3cefe) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_no_aggregation(session: AsyncSession, create_metric):
    """
    Test behavior when there is no aggregation function in the metric query.
    """
    metric_rev = await create_metric("SELECT sales_amount FROM parent_node")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    assert measures == []
    assert_sql_equal(str(derived_sql), "SELECT sales_amount FROM parent_node")


@pytest.mark.asyncio
async def test_multiple_aggregations_with_conditions(
    session: AsyncSession,
    create_metric,
):
    """
    Test behavior with conditional aggregations in the metric query.
    """
    metric_rev = await create_metric(
        "SELECT SUM(IF(region = 'US', sales_amount, 0)) + "
        "COUNT(DISTINCT IF(region = 'US', account_id, NULL)) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="region_sales_amount_sum_5467b14a",
            expression="IF(region = 'US', sales_amount, 0)",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
        MetricComponent(
            name="region_account_id_distinct_ee608f27",
            expression="IF(region = 'US', account_id, NULL)",
            aggregation=None,
            merge=None,
            rule=AggregationRule(
                type=Aggregability.LIMITED,
                level=["IF(region = 'US', account_id, NULL)"],
            ),
            grain_alias="region_account_id_distinct_ee608f27",
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(region_sales_amount_sum_5467b14a) + "
        "COUNT(DISTINCT region_account_id_distinct_ee608f27) FROM parent_node",
    )

    metric_rev2 = await create_metric(
        "SELECT cast(coalesce(max(a), max(b), 0) as double) + "
        "cast(coalesce(max(a), max(b)) as double) FROM parent_node",
    )
    extractor2 = MetricComponentExtractor(metric_rev2.id)
    measures, derived_sql = await extractor2.extract(session)
    expected_measures = [
        MetricComponent(
            name="a_max_0f00346b",
            expression="a",
            aggregation="MAX",
            merge="MAX",
            rule=AggregationRule(type=Aggregability.FULL, level=None),
        ),
        MetricComponent(
            name="b_max_6d64a2e5",
            expression="b",
            aggregation="MAX",
            merge="MAX",
            rule=AggregationRule(type=Aggregability.FULL, level=None),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT CAST(coalesce(MAX(a_max_0f00346b), MAX(b_max_6d64a2e5), 0) AS DOUBLE) + "
        "CAST(coalesce(MAX(a_max_0f00346b), MAX(b_max_6d64a2e5)) AS DOUBLE) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_min_agg(session: AsyncSession, create_metric):
    metric_rev = await create_metric("SELECT MIN(a) FROM parent")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    assert measures == [
        MetricComponent(
            name="a_min_3cf406a5",
            expression="a",
            aggregation="MIN",
            merge="MIN",
            rule=AggregationRule(type=Aggregability.FULL, level=None),
        ),
    ]
    assert_sql_equal(str(derived_sql), "SELECT MIN(a_min_3cf406a5) FROM parent")


@pytest.mark.asyncio
async def test_empty_query(session: AsyncSession, create_metric):
    """
    Test behavior when the metric query is empty.
    """
    metric_rev = await create_metric("")
    extractor = MetricComponentExtractor(metric_rev.id)
    with pytest.raises(DJParseException, match="Empty query provided!"):
        await extractor.extract(session)


@pytest.mark.asyncio
async def test_unsupported_aggregation_function(session: AsyncSession, create_metric):
    """
    Test behavior when the query contains unsupported aggregation functions. We just return an
    empty list of measures in this case, because there are no pre-aggregatable measures.
    """
    metric_rev = await create_metric("SELECT MEDIAN(sales_amount) FROM parent_node")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    assert measures == []
    assert_sql_equal(str(derived_sql), "SELECT MEDIAN(sales_amount) FROM parent_node")

    metric_rev2 = await create_metric(
        "SELECT approx_percentile(duration_ms, 1.0, 0.9) / 1000 FROM parent_node",
    )
    extractor2 = MetricComponentExtractor(metric_rev2.id)
    measures, derived_sql = await extractor2.extract(session)
    assert measures == []
    assert_sql_equal(
        str(derived_sql),
        "SELECT approx_percentile(duration_ms, 1.0, 0.9) / 1000 FROM parent_node",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("query", "match"),
    [
        (
            "SELECT AVG(sales_amount) FROM parent_node",
            "exactly one component",
        ),
        (
            "SELECT COUNT(DISTINCT user_id) FROM parent_node",
            "one non-distinct fully-aggregatable component",
        ),
        (
            "SELECT MEDIAN(sales_amount) FROM parent_node",
            "decomposable aggregation",
        ),
    ],
)
async def test_unsupported_reaggregate_shapes(
    session: AsyncSession,
    create_metric,
    query: str,
    match: str,
):
    """
    V1 semi-additive metrics only support one ordinary decomposable component.
    """
    metric_rev = await create_metric(
        query,
        reaggregate={
            "rules": [
                {
                    "dimension": "default.date_dim.date",
                    "fn": "last_value",
                },
            ],
        },
    )

    extractor = MetricComponentExtractor(metric_rev.id)
    with pytest.raises(DJInvalidInputException, match=match):
        await extractor.extract(session)


@pytest.mark.asyncio
async def test_count_if(session: AsyncSession, create_metric):
    """
    Test decomposition for count_if.
    """
    metric_rev = await create_metric(
        "SELECT CAST(COUNT_IF(ARRAY_CONTAINS(field_a, 'xyz')) AS FLOAT) / COUNT(*) "
        "FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="field_a_count_if_3979ffbd",
            expression="ARRAY_CONTAINS(field_a, 'xyz')",
            aggregation="COUNT_IF",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
        MetricComponent(
            name="count_58ac32c5",
            expression="*",
            aggregation="COUNT",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT  CAST(SUM(field_a_count_if_3979ffbd) AS FLOAT) / NULLIF(SUM(count_58ac32c5), 0) "
        "FROM parent_node",
    )


@pytest.mark.asyncio
async def test_metric_query_with_aliases(session: AsyncSession, create_metric):
    """
    Test behavior when the query contains unsupported aggregation functions. We just return an
    empty list of measures in this case, because there are no pre-aggregatable measures.
    """
    metric_rev = await create_metric(
        "SELECT avg(cast(repair_orders_fact.time_to_dispatch as int)) "
        "FROM default.repair_orders_fact repair_orders_fact",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="time_to_dispatch_count_3bc9baed",
            expression="CAST(time_to_dispatch AS INT)",
            aggregation="COUNT",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL, level=None),
        ),
        MetricComponent(
            name="time_to_dispatch_sum_3bc9baed",
            expression="CAST(time_to_dispatch AS INT)",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(type=Aggregability.FULL, level=None),
        ),
    ]
    assert measures == expected_measures
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(time_to_dispatch_sum_3bc9baed) / "
        "NULLIF(SUM(time_to_dispatch_count_3bc9baed), 0) FROM default.repair_orders_fact",
    )


@pytest.mark.asyncio
async def test_max_by(session: AsyncSession, create_metric):
    """
    Test decomposition for a metric that uses MAX_BY.
    """
    metric_rev = await create_metric(
        "SELECT MAX_BY(IF(condition, 1, 0), dimension) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    assert measures == []
    assert_sql_equal(
        str(derived_sql),
        "SELECT MAX_BY(IF(condition, 1, 0), dimension) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_min_by(session: AsyncSession, create_metric):
    """
    Test decomposition for a metric that uses MIN_BY.
    """
    metric_rev = await create_metric(
        "SELECT MIN_BY(IF(condition, 1, 0), dimension) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    assert measures == []
    assert_sql_equal(
        str(derived_sql),
        "SELECT MIN_BY(IF(condition, 1, 0), dimension) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_mixed_decomposable_and_non_decomposable_aggs(
    session: AsyncSession,
    create_metric,
):
    """
    A metric mixing decomposable (MAX) and non-decomposable (MIN_BY)
    aggregations is treated as non-decomposable as a whole.

    Otherwise the MAX would produce a component while MIN_BY would not,
    leaving the metric's column-dependency set incomplete:
    column-pruning on the parent CTE would drop columns referenced only
    inside MIN_BY (e.g. ``recovery_user_retry``, ``period_recovery_utc_ms``),
    and the downstream measures table would be missing them.

    Expected behavior: empty components list, derived AST preserved verbatim,
    so the consumer routes the metric through the non-decomposable
    pass-through path at native grain.
    """
    metric_rev = await create_metric(
        "SELECT IF("
        "MAX(recovered_cnt) IS NOT NULL, "
        "MIN_BY(recovery_user_retry, period_recovery_utc_ms), "
        "NULL"
        ") FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    assert measures == []
    # The query is preserved verbatim — MAX is NOT replaced with a combiner,
    # since the whole metric is non-decomposable.
    assert_sql_equal(
        str(derived_sql),
        "SELECT IF("
        "MAX(recovered_cnt) IS NOT NULL, "
        "MIN_BY(recovery_user_retry, period_recovery_utc_ms), "
        "NULL"
        ") FROM parent_node",
    )


@pytest.mark.asyncio
async def test_approx_count_distinct(session: AsyncSession, create_metric):
    """
    Test decomposition for an approximate count distinct metric.

    APPROX_COUNT_DISTINCT decomposes to HLL sketch operations using Spark functions:
    - aggregation: hll_sketch_agg (Spark's function for building HLL sketch)
    - merge: hll_union (Spark's function for combining sketches)
    - The combiner uses hll_sketch_estimate(hll_union(...)) to get the final count

    Translation to other dialects (Druid, Trino) happens in the transpilation layer.
    """
    metric_rev = await create_metric(
        "SELECT APPROX_COUNT_DISTINCT(user_id) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    expected_measures = [
        MetricComponent(
            name="user_id_hll_7f092f23",
            expression="user_id",
            aggregation="hll_sketch_agg",  # Spark's HLL accumulate
            merge="hll_union_agg",  # Spark's HLL merge
            rule=AggregationRule(type=Aggregability.FULL, level=None),
        ),
    ]
    assert measures == expected_measures
    # Verify the derived SQL uses Spark HLL functions
    assert_sql_equal(
        str(derived_sql),
        "SELECT hll_sketch_estimate(hll_union_agg(user_id_hll_7f092f23)) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_approx_count_distinct_with_expression(
    session: AsyncSession,
    create_metric,
):
    """
    Test decomposition for APPROX_COUNT_DISTINCT with a complex expression.
    """
    metric_rev = await create_metric(
        "SELECT APPROX_COUNT_DISTINCT(COALESCE(user_id, 'unknown')) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Verify structure of the measure (hash value may vary)
    assert len(measures) == 1
    measure = measures[0]
    assert measure.expression == "COALESCE(user_id, 'unknown')"
    assert measure.aggregation == "hll_sketch_agg"
    assert measure.merge == "hll_union_agg"
    assert measure.rule.type == Aggregability.FULL

    # Verify derived SQL contains the HLL functions
    derived_str = str(derived_sql)
    assert "hll_sketch_estimate" in derived_str
    assert "hll_union_agg" in derived_str
    assert "_hll_" in derived_str


@pytest.mark.asyncio
async def test_approx_count_distinct_with_conditional(
    session: AsyncSession,
    create_metric,
):
    """
    Test decomposition for APPROX_COUNT_DISTINCT with IF condition.
    """
    metric_rev = await create_metric(
        "SELECT APPROX_COUNT_DISTINCT(IF(active = 1, user_id, NULL)) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Verify structure of the measure
    assert len(measures) == 1
    measure = measures[0]
    assert measure.expression == "IF(active = 1, user_id, NULL)"
    assert measure.aggregation == "hll_sketch_agg"
    assert measure.merge == "hll_union_agg"
    assert measure.rule.type == Aggregability.FULL

    # Verify derived SQL contains the HLL functions
    derived_str = str(derived_sql)
    assert "hll_sketch_estimate" in derived_str
    assert "hll_union_agg" in derived_str


@pytest.mark.asyncio
async def test_approx_count_distinct_combined_with_sum(
    session: AsyncSession,
    create_metric,
):
    """
    Test decomposition for a metric combining APPROX_COUNT_DISTINCT with SUM.
    """
    metric_rev = await create_metric(
        "SELECT SUM(revenue) / APPROX_COUNT_DISTINCT(user_id) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Should have two measures: one for SUM, one for HLL
    assert len(measures) == 2

    # Find SUM measure
    sum_measures = [m for m in measures if m.aggregation == "SUM"]
    assert len(sum_measures) == 1
    assert sum_measures[0].expression == "revenue"
    assert sum_measures[0].merge == "SUM"

    # Find HLL measure
    hll_measures = [m for m in measures if m.aggregation == "hll_sketch_agg"]
    assert len(hll_measures) == 1
    assert hll_measures[0].expression == "user_id"
    assert hll_measures[0].merge == "hll_union_agg"

    # Verify derived SQL has both
    derived_str = str(derived_sql)
    assert "SUM(" in derived_str
    assert "hll_sketch_estimate" in derived_str
    assert "hll_union_agg" in derived_str


@pytest.mark.asyncio
async def test_approx_count_distinct_multiple(session: AsyncSession, create_metric):
    """
    Test decomposition with multiple APPROX_COUNT_DISTINCT on different columns.
    """
    metric_rev = await create_metric(
        "SELECT APPROX_COUNT_DISTINCT(user_id) + APPROX_COUNT_DISTINCT(session_id) "
        "FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Should have two HLL measures
    assert len(measures) == 2
    assert all(m.aggregation == "hll_sketch_agg" for m in measures)
    assert all(m.merge == "hll_union_agg" for m in measures)

    # Verify both expressions are present
    expressions = {m.expression for m in measures}
    assert expressions == {"user_id", "session_id"}

    # Verify derived SQL has both HLL estimate calls
    derived_str = str(derived_sql)
    assert derived_str.count("hll_sketch_estimate") == 2
    assert derived_str.count("hll_union_agg") == 2


@pytest.mark.asyncio
async def test_approx_count_distinct_rate(session: AsyncSession, create_metric):
    """
    Test decomposition for a rate metric using APPROX_COUNT_DISTINCT.

    Example: unique users who clicked / unique users who viewed
    """
    metric_rev = await create_metric(
        "SELECT CAST(APPROX_COUNT_DISTINCT(IF(clicked = 1, user_id, NULL)) AS DOUBLE) / "
        "CAST(APPROX_COUNT_DISTINCT(user_id) AS DOUBLE) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Should have two HLL measures
    assert len(measures) == 2
    assert all(m.aggregation == "hll_sketch_agg" for m in measures)
    assert all(m.merge == "hll_union_agg" for m in measures)

    # Verify expressions
    expressions = {m.expression for m in measures}
    assert "user_id" in expressions
    assert "IF(clicked = 1, user_id, NULL)" in expressions

    # Verify derived SQL structure
    derived_str = str(derived_sql)
    assert_sql_equal(
        derived_str,
        "SELECT  CAST(hll_sketch_estimate(hll_union_agg(clicked_user_id_hll_f3824813)) AS DOUBLE) / NULLIF(CAST(hll_sketch_estimate(hll_union_agg(user_id_hll_7f092f23)) AS DOUBLE), 0) FROM parent_node",
    )


@pytest.mark.asyncio
async def test_approx_count_distinct_dialect_translation(
    session: AsyncSession,
    create_metric,
):
    """
    Test that the decomposed HLL SQL can be translated to different dialects.

    This is an integration test showing the full flow:
    1. Decompose APPROX_COUNT_DISTINCT -> Spark HLL functions
    2. Translate Spark HLL functions -> target dialect
    """
    metric_rev = await create_metric(
        "SELECT APPROX_COUNT_DISTINCT(user_id) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    _, derived_sql = await extractor.extract(session)
    spark_sql = str(derived_sql)

    # The decomposed SQL uses Spark HLL functions
    assert_sql_equal(
        spark_sql,
        "SELECT hll_sketch_estimate(hll_union_agg(user_id_hll_7f092f23)) FROM parent_node",
    )

    # Translate to Druid
    druid_sql = to_sql(derived_sql, Dialect.DRUID)
    assert_sql_equal(
        druid_sql,
        "SELECT hll_sketch_estimate(ds_hll(user_id_hll_7f092f23)) FROM parent_node",
    )

    # Translate to Trino
    trino_sql = to_sql(derived_sql, Dialect.TRINO)
    assert_sql_equal(
        trino_sql,
        "SELECT cardinality(merge(user_id_hll_7f092f23)) FROM parent_node",
    )

    # Spark to Spark is identity
    spark_spark_sql = to_sql(derived_sql, Dialect.SPARK)
    assert spark_spark_sql == spark_sql


@pytest.mark.asyncio
async def test_approx_count_distinct_combined_metrics_dialect_translation(
    session: AsyncSession,
    create_metric,
):
    """
    Test dialect translation for a complex metric combining HLL with other aggregations.
    """
    metric_rev = await create_metric(
        "SELECT SUM(revenue) / APPROX_COUNT_DISTINCT(user_id) AS revenue_per_user "
        "FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    _, derived_sql = await extractor.extract(session)
    spark_sql = str(derived_sql)

    # Verify Spark SQL structure - contains both SUM and HLL
    assert_sql_equal(
        spark_sql,
        "SELECT SUM(revenue_sum_60e4d31f) / NULLIF(hll_sketch_estimate(hll_union_agg(user_id_hll_7f092f23)), 0) AS revenue_per_user FROM parent_node",
    )

    # Translate to Druid - should preserve SUM but translate HLL
    druid_sql = to_sql(derived_sql, Dialect.DRUID)
    assert_sql_equal(
        druid_sql,
        "SELECT SAFE_DIVIDE(SUM(revenue_sum_60e4d31f), NULLIF(hll_sketch_estimate(ds_hll(user_id_hll_7f092f23)), 0)) AS revenue_per_user FROM parent_node",
    )

    # Translate to Trino
    trino_sql = to_sql(derived_sql, Dialect.TRINO)
    assert_sql_equal(
        trino_sql,
        "SELECT SUM(revenue_sum_60e4d31f) / NULLIF(cardinality(merge(user_id_hll_7f092f23)), 0) AS revenue_per_user FROM parent_node",
    )


@pytest.mark.asyncio
async def test_var_pop(session: AsyncSession, create_metric):
    """
    Test decomposition for a population variance metric.

    VAR_POP decomposes into three components:
    - SUM(x): to compute mean
    - SUM(POWER(x, 2)): sum of squares (uses template syntax)
    - COUNT(x): for normalization

    Formula: E[X²] - E[X]² = (sum_sq/n) - (sum/n)²
    """
    metric_rev = await create_metric("SELECT VAR_POP(price) FROM parent_node")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Verify we have exactly 3 components
    assert len(measures) == 3

    # Build a lookup by aggregation type for order-independent assertions
    by_agg = {m.aggregation: m for m in measures}

    # Check SUM component
    assert "SUM" in by_agg
    assert by_agg["SUM"].expression == "price"
    assert by_agg["SUM"].merge == "SUM"
    assert "_sum_" in by_agg["SUM"].name

    # Check SUM(POWER(price, 2)) component - expanded template for sum of squares
    assert "SUM(POWER(price, 2))" in by_agg
    assert by_agg["SUM(POWER(price, 2))"].expression == "price"
    assert by_agg["SUM(POWER(price, 2))"].merge == "SUM"
    assert "_sum_sq_" in by_agg["SUM(POWER(price, 2))"].name

    # Check COUNT component
    assert "COUNT" in by_agg
    assert by_agg["COUNT"].expression == "price"
    assert by_agg["COUNT"].merge == "SUM"
    assert "_count_" in by_agg["COUNT"].name

    # The derived SQL should reference all components
    derived_str = str(derived_sql)
    assert_sql_equal(
        derived_str,
        """
      SELECT
        SUM(price_sum_sq_726db899) / NULLIF(SUM(price_count_726db899), 0) -
        POWER(SUM(price_sum_726db899) / NULLIF(SUM(price_count_726db899), 0), 2)
      FROM parent_node""",
    )


@pytest.mark.asyncio
async def test_var_samp(session: AsyncSession, create_metric):
    """
    Test decomposition for a sample variance metric.

    VAR_SAMP uses n-1 in the denominator (Bessel's correction).
    """
    metric_rev = await create_metric("SELECT VAR_SAMP(price) FROM parent_node")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Same components as VAR_POP
    assert len(measures) == 3
    agg_types = {m.aggregation for m in measures}
    assert agg_types == {"SUM", "SUM(POWER(price, 2))", "COUNT"}
    assert_sql_equal(
        str(derived_sql),
        """
      SELECT
        (SUM(price_count_726db899) * SUM(price_sum_sq_726db899) - POWER(SUM(price_sum_726db899), 2)) /
        NULLIF(SUM(price_count_726db899) * (SUM(price_count_726db899) - 1), 0)
      FROM parent_node""",
    )


@pytest.mark.asyncio
async def test_stddev_pop(session: AsyncSession, create_metric):
    """
    Test decomposition for population standard deviation.

    STDDEV_POP = SQRT(VAR_POP), so it uses the same components as variance.
    """
    metric_rev = await create_metric("SELECT STDDEV_POP(price) FROM parent_node")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Same components as VAR_POP
    assert len(measures) == 3
    agg_types = {m.aggregation for m in measures}
    assert agg_types == {"SUM", "SUM(POWER(price, 2))", "COUNT"}

    # Derived SQL should include SQRT for standard deviation
    derived_str = str(derived_sql)
    assert_sql_equal(
        derived_str,
        """SELECT
        SQRT(
          SUM(price_sum_sq_726db899) / NULLIF(SUM(price_count_726db899), 0) -
          POWER(SUM(price_sum_726db899) / NULLIF(SUM(price_count_726db899), 0), 2)
        )
      FROM parent_node""",
    )


@pytest.mark.asyncio
async def test_stddev_samp(session: AsyncSession, create_metric):
    """
    Test decomposition for sample standard deviation.

    STDDEV_SAMP = SQRT(VAR_SAMP).
    """
    metric_rev = await create_metric("SELECT STDDEV_SAMP(price) FROM parent_node")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Same components as VAR_SAMP
    assert len(measures) == 3
    agg_types = {m.aggregation for m in measures}
    assert agg_types == {"SUM", "SUM(POWER(price, 2))", "COUNT"}

    # Derived SQL should include SQRT
    derived_str = str(derived_sql)
    assert_sql_equal(
        derived_str,
        """
      SELECT
        SQRT(
          (SUM(price_count_726db899) * SUM(price_sum_sq_726db899) -
          POWER(SUM(price_sum_726db899), 2)) /
          NULLIF(SUM(price_count_726db899) * (SUM(price_count_726db899) - 1), 0)
        )
      FROM parent_node""",
    )


@pytest.mark.asyncio
async def test_covar_pop(session: AsyncSession, create_metric):
    """Test COVAR_POP decomposition - population covariance."""
    metric_rev = await create_metric(
        "SELECT COVAR_POP(price, quantity) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Should have 4 components: sum_x, sum_y, sum_xy, count
    assert len(measures) == 4
    agg_types = {m.aggregation for m in measures}
    assert agg_types == {
        "SUM(price)",
        "SUM(quantity)",
        "SUM(price * quantity)",
        "COUNT",
    }

    # All components should merge via SUM
    for m in measures:
        assert m.merge == "SUM"

    # Check component naming
    by_agg = {m.aggregation: m for m in measures}
    assert "_sum_x_" in by_agg["SUM(price)"].name
    assert "_sum_y_" in by_agg["SUM(quantity)"].name
    assert "_sum_xy_" in by_agg["SUM(price * quantity)"].name
    assert "_count_" in by_agg["COUNT"].name
    assert by_agg["COUNT"].expression == "price"


@pytest.mark.asyncio
async def test_covar_samp(session: AsyncSession, create_metric):
    """Test COVAR_SAMP decomposition - sample covariance with Bessel's correction."""
    metric_rev = await create_metric("SELECT COVAR_SAMP(revenue, cost) FROM sales")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Same 4 components as COVAR_POP
    assert len(measures) == 4
    agg_types = {m.aggregation for m in measures}
    assert agg_types == {
        "SUM(revenue)",
        "SUM(cost)",
        "SUM(revenue * cost)",
        "COUNT",
    }


@pytest.mark.asyncio
async def test_corr(session: AsyncSession, create_metric):
    """Test CORR decomposition - Pearson correlation coefficient."""
    metric_rev = await create_metric("SELECT CORR(x, y) FROM data")
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)

    # Should have 6 components: sum_x, sum_y, sum_x_sq, sum_y_sq, sum_xy, count
    assert len(measures) == 6
    agg_types = {m.aggregation for m in measures}
    assert agg_types == {
        "SUM(x)",
        "SUM(y)",
        "SUM(POWER(x, 2))",
        "SUM(POWER(y, 2))",
        "SUM(x * y)",
        "COUNT",
    }

    # All components should merge via SUM
    for m in measures:
        assert m.merge == "SUM"

    # Check component naming includes both columns where appropriate
    by_agg = {m.aggregation: m for m in measures}
    assert "_sum_x_" in by_agg["SUM(x)"].name
    assert "_sum_y_" in by_agg["SUM(y)"].name
    assert "_sum_x_sq_" in by_agg["SUM(POWER(x, 2))"].name
    assert "_sum_y_sq_" in by_agg["SUM(POWER(y, 2))"].name
    assert "_sum_xy_" in by_agg["SUM(x * y)"].name
    assert "_count_" in by_agg["COUNT"].name
    assert by_agg["COUNT"].expression == "x"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "other",
    ["COUNT(price)", "AVG(price)", "VAR_SAMP(price)", "STDDEV_POP(price)"],
)
@pytest.mark.parametrize(
    "two_arg",
    ["COVAR_POP(price, quantity)", "COVAR_SAMP(price, quantity)", "CORR(price, quantity)"],
)
async def test_covariance_count_matches_plain_count(
    session: AsyncSession,
    create_metric,
    two_arg: str,
    other: str,
):
    """
    COVAR/CORR and COUNT/AVG/VAR on the same column make the same count
    component: same name, expression, aggregation and merge. Frozen measures
    are keyed by name, so a different aggregation text rejects the second
    metric.
    """
    first, _ = await MetricComponentExtractor(
        (await create_metric(f"SELECT {two_arg} FROM parent_node")).id,
    ).extract(session)
    second, _ = await MetricComponentExtractor(
        (await create_metric(f"SELECT {other} FROM parent_node")).id,
    ).extract(session)
    [count] = [c for c in first if "_count_" in c.name]
    [plain] = [c for c in second if "_count_" in c.name]
    assert (count.name, count.expression, count.aggregation, count.merge) == (
        plain.name,
        plain.expression,
        plain.aggregation,
        plain.merge,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "aggregation",
    [
        "VAR_POP(price)",
        "VAR_SAMP(price)",
        "STDDEV_POP(price)",
        "STDDEV_SAMP(price)",
        "COVAR_POP(price, quantity)",
        "COVAR_SAMP(price, quantity)",
        "CORR(price, quantity)",
    ],
)
async def test_statistical_combiner_text_computes_the_function(
    session: AsyncSession,
    create_metric,
    aggregation: str,
):
    """
    The printed combiner SQL gives the same number as the original function.

    The combiner text is stored and parsed again, so a missing bracket in the
    text silently changes the formula. Run the printed text in DuckDB over
    the merged components, and compare it with the function on the raw rows.
    """
    import duckdb

    metric_rev = await create_metric(f"SELECT {aggregation} FROM parent_node")
    measures, derived_sql = await MetricComponentExtractor(metric_rev.id).extract(
        session,
    )

    con = duckdb.connect()
    con.execute(
        "CREATE TABLE parent_node AS SELECT * FROM (VALUES "
        "(1.0, 2.0), (2.0, 4.0), (3.0, 7.0), (5.0, 6.0)) AS t(price, quantity)",
    )
    assert all(m.aggregation for m in measures)
    accumulate = ", ".join(
        f"{m.aggregation if '(' in (m.aggregation or '') else f'{m.aggregation}({m.expression})'}"
        f" AS {m.name}"
        for m in measures
    )
    # Two partial rows, so the combiner merges pre-aggregated values.
    con.execute(
        f"CREATE TABLE components AS "
        f"SELECT {accumulate} FROM parent_node WHERE price < 3 "
        f"UNION ALL SELECT {accumulate} FROM parent_node WHERE price >= 3",
    )
    combiner = str(derived_sql.select.projection[0])
    from_combiner = con.execute(f"SELECT {combiner} FROM components").fetchone()[0]
    expected = con.execute(f"SELECT {aggregation} FROM parent_node").fetchone()[0]
    assert from_combiner == pytest.approx(expected)


# =============================================================================
# Tests for extract_from_base_metrics (derived metrics)
# =============================================================================


@pytest_asyncio.fixture
async def create_base_metric(
    clean_session: AsyncSession,
    clean_current_user,
    parent_node,
):
    """Fixture to create a base metric node with a query (has non-metric parent)."""
    session = clean_session
    current_user = clean_current_user
    created_metrics = {}

    async def _create(name: str, query: str):
        metric_node = Node(
            name=name,
            type=NodeType.METRIC,
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        session.add(metric_node)
        await session.flush()

        metric_rev = NodeRevision(
            node_id=metric_node.id,
            version="v1.0",
            name=name,
            type=NodeType.METRIC,
            query=query,
            created_by_id=current_user.id,
        )
        session.add(metric_rev)
        await session.flush()

        # Base metric has source node as parent (not another metric)
        rel = NodeRelationship(parent_id=parent_node.id, child_id=metric_rev.id)
        session.add(rel)
        await session.flush()

        created_metrics[name] = (metric_node, metric_rev)
        return metric_node, metric_rev

    return _create


@pytest_asyncio.fixture
async def create_derived_metric(clean_session: AsyncSession, clean_current_user):
    """Fixture to create a derived metric that references base metrics."""
    session = clean_session
    current_user = clean_current_user

    async def _create(
        name: str,
        query: str,
        base_metric_nodes: list[Node],
        reaggregate: dict[str, object] | None = None,
    ):
        metric_node = Node(
            name=name,
            type=NodeType.METRIC,
            current_version="v1.0",
            created_by_id=current_user.id,
        )
        session.add(metric_node)
        await session.flush()

        metric_rev = NodeRevision(
            node_id=metric_node.id,
            version="v1.0",
            name=name,
            type=NodeType.METRIC,
            query=query,
            reaggregate=reaggregate,
            created_by_id=current_user.id,
        )
        session.add(metric_rev)
        await session.flush()

        # Derived metric has base metrics as parents
        for base_node in base_metric_nodes:
            rel = NodeRelationship(parent_id=base_node.id, child_id=metric_rev.id)
            session.add(rel)

        await session.flush()
        return metric_node, metric_rev

    return _create


@pytest.mark.asyncio
async def test_derived_metric_reaggregate_not_supported_db_load(
    clean_session: AsyncSession,
    create_base_metric,
    create_derived_metric,
):
    """
    Semi-additive declarations are currently limited to base metrics.
    """
    session = clean_session
    balance_node, _ = await create_base_metric(
        "default.balance",
        "SELECT SUM(account_balance) FROM parent_node",
    )
    _, derived_rev = await create_derived_metric(
        "default.double_balance",
        "SELECT default.balance * 2",
        [balance_node],
        reaggregate={
            "rules": [
                {
                    "dimension": "default.date_dim.date",
                    "fn": "last_value",
                },
            ],
        },
    )

    extractor = MetricComponentExtractor(derived_rev.id)
    with pytest.raises(
        DJInvalidInputException,
        match="Derived metric `default.double_balance` declares reaggregate",
    ):
        await extractor.extract(session)


def test_derived_metric_reaggregate_not_supported_cache_load():
    """
    Cache-based extraction enforces the same base-metric-only constraint.
    """
    reaggregate = {
        "rules": [
            {
                "dimension": "default.date_dim.date",
                "fn": "last_value",
            },
        ],
    }
    base_node = SimpleNamespace(
        name="default.balance",
        type=NodeType.METRIC,
        current=SimpleNamespace(
            query="SELECT SUM(account_balance) FROM parent_node",
            reaggregate=None,
        ),
    )
    derived_node = SimpleNamespace(
        name="default.double_balance",
        type=NodeType.METRIC,
        current=SimpleNamespace(
            query="SELECT default.balance * 2",
            reaggregate=reaggregate,
        ),
    )

    extractor = MetricComponentExtractor(0)
    with pytest.raises(
        DJInvalidInputException,
        match="Derived metric `default.double_balance` declares reaggregate",
    ):
        extractor._build_metric_data_from_cache(
            derived_node,
            {
                "default.balance": base_node,
                "default.double_balance": derived_node,
            },
            {"default.double_balance": ["default.balance"]},
        )


@pytest.mark.asyncio
async def test_fixed_grain_refused_on_an_already_windowed_base_aggregate():
    """Broadcasting cannot add a second window to a base metric's aggregate."""
    metric_node = SimpleNamespace(
        name="default.windowed_total",
        type=NodeType.METRIC,
        current=SimpleNamespace(
            query="SELECT SUM(amount) OVER () FROM parent_node",
            reaggregate=None,
            fixed_grain=[],
        ),
    )
    source_node = SimpleNamespace(name="parent_node", type=NodeType.SOURCE)

    with pytest.raises(
        DJInvalidInputException,
        match="its own aggregate is already windowed",
    ):
        await MetricComponentExtractor(0).extract(
            None,  # type: ignore[arg-type]
            nodes_cache={
                metric_node.name: metric_node,
                source_node.name: source_node,
            },
            parent_map={metric_node.name: [source_node.name]},
            metric_node=metric_node,
        )


def test_derived_metric_fixed_grain_not_supported_cache_load():
    """Cached extraction rejects even an empty, global derived-metric grain."""
    base_node = SimpleNamespace(
        name="default.revenue",
        type=NodeType.METRIC,
        current=SimpleNamespace(
            query="SELECT SUM(amount) FROM parent_node",
            reaggregate=None,
            fixed_grain=None,
        ),
    )
    derived_node = SimpleNamespace(
        name="default.double_revenue",
        type=NodeType.METRIC,
        current=SimpleNamespace(
            query="SELECT default.revenue * 2",
            reaggregate=None,
            fixed_grain=[],
        ),
    )

    with pytest.raises(
        DJInvalidInputException,
        match="Derived metric `default.double_revenue` declares fixed_grain",
    ):
        MetricComponentExtractor(0)._build_metric_data_from_cache(
            derived_node,
            {
                base_node.name: base_node,
                derived_node.name: derived_node,
            },
            {derived_node.name: [base_node.name]},
        )


@pytest.mark.asyncio
async def test_derived_metric_fixed_grain_not_supported_db_load():
    """Uncached extraction enforces the same base-metric-only constraint."""
    parent_result = SimpleNamespace(all=lambda: [SimpleNamespace()])
    metric_result = SimpleNamespace(
        one=lambda: SimpleNamespace(
            name="default.double_revenue",
            query="SELECT default.revenue * 2",
            reaggregate=None,
            fixed_grain=[],
        ),
    )
    session = SimpleNamespace(
        execute=AsyncMock(side_effect=[parent_result, metric_result]),
    )

    with pytest.raises(
        DJInvalidInputException,
        match="Derived metric `default.double_revenue` declares fixed_grain",
    ):
        await MetricComponentExtractor(1)._load_metric_data(session)


def test_normalize_aliases_leaves_other_namespaces_qualified():
    """
    Alias normalization only strips the primary parent alias from column refs.
    """
    extractor = MetricComponentExtractor(0)
    query = parse("SELECT p.value, other.value FROM parent_node p")

    normalized = extractor._normalize_aliases(query)

    assert_sql_equal(str(normalized), "SELECT value, other.value FROM parent_node")


def test_substitute_metric_references_ignores_non_metric_columns():
    """
    Derived metric substitution leaves ordinary columns in place.
    """
    extractor = MetricComponentExtractor(0)
    query = parse("SELECT default.balance + raw_value FROM parent_node")

    substituted = extractor._substitute_metric_references(
        query,
        {"default.balance": ([], "SUM(balance)")},
    )

    assert_sql_equal(
        str(substituted),
        "SELECT SUM(balance) + raw_value FROM parent_node",
    )


@pytest.mark.asyncio
async def test_extract_derived_metric_revenue_per_order(
    clean_session: AsyncSession,
    create_base_metric,
    create_derived_metric,
):
    """
    Test derived metric: revenue_per_order = revenue / orders

    This tests the "same parent" pattern where both base metrics come from the
    same fact table (orders_source). The derived metric references both by name.
    """
    session = clean_session
    # Create base metrics (both from same "orders" fact)
    revenue_node, _ = await create_base_metric(
        "default.revenue",
        "SELECT SUM(amount) FROM default.orders_source",
    )
    orders_node, _ = await create_base_metric(
        "default.orders",
        "SELECT COUNT(*) FROM default.orders_source",
    )

    # Create derived metric: revenue per order with NULLIF for divide-by-zero protection
    _, derived_rev = await create_derived_metric(
        "default.revenue_per_order",
        "SELECT default.revenue / NULLIF(default.orders, 0)",
        [revenue_node, orders_node],
    )

    extractor = MetricComponentExtractor(derived_rev.id)
    components, derived_ast = await extractor.extract(session)
    derived_sql = str(derived_ast)

    # Should collect components from both base metrics:
    # - revenue: SUM(amount) -> amount_sum component
    # - orders: COUNT(*) -> count component
    assert len(components) == 2

    # Verify component types
    agg_types = {c.aggregation for c in components}
    assert "SUM" in agg_types
    assert "COUNT" in agg_types

    # Derived SQL should have metric references substituted
    assert "default.revenue" not in derived_sql
    assert "default.orders" not in derived_sql
    # Should contain the combiner expressions
    assert "SUM(" in derived_sql
    assert "NULLIF(" in derived_sql


@pytest.mark.asyncio
async def test_extract_derived_metric_cross_fact_ratio(
    clean_session: AsyncSession,
    create_base_metric,
    create_derived_metric,
):
    """
    Test derived metric: revenue_per_page_view = revenue / page_views

    This tests the "cross-fact" pattern where base metrics come from different
    fact tables (orders_source and events_source) that share dimensions.
    """
    session = clean_session
    # Create base metrics from different facts
    revenue_node, _ = await create_base_metric(
        "default.revenue",
        "SELECT SUM(amount) FROM default.orders_source",
    )
    page_views_node, _ = await create_base_metric(
        "default.page_views",
        "SELECT SUM(page_views) FROM default.events_source",
    )

    # Create cross-fact derived metric
    _, derived_rev = await create_derived_metric(
        "default.revenue_per_page_view",
        "SELECT default.revenue / NULLIF(default.page_views, 0)",
        [revenue_node, page_views_node],
    )

    extractor = MetricComponentExtractor(derived_rev.id)
    components, derived_ast = await extractor.extract(session)
    derived_sql = str(derived_ast)

    # Should collect SUM components from both base metrics
    assert len(components) == 2
    assert all(c.aggregation == "SUM" for c in components)

    # Verify expressions reference different columns
    expressions = {c.expression for c in components}
    assert "amount" in expressions
    assert "page_views" in expressions

    # Derived SQL should have metric references substituted
    assert "default.revenue" not in derived_sql
    assert "default.page_views" not in derived_sql


@pytest.mark.asyncio
async def test_extract_derived_metric_shared_components(
    clean_session: AsyncSession,
    create_base_metric,
    create_derived_metric,
):
    """
    Test component deduplication when base metrics share the same aggregation.

    When two base metrics have identical aggregations (same expression + function),
    they produce the same component hash and should be deduplicated.
    """
    session = clean_session
    # Two base metrics that both aggregate "amount" with SUM
    # They'll produce the same component: amount_sum_<hash>
    gross_revenue_node, _ = await create_base_metric(
        "default.gross_revenue",
        "SELECT SUM(amount) FROM default.orders_source",
    )
    net_revenue_node, _ = await create_base_metric(
        "default.net_revenue",
        "SELECT SUM(amount) - SUM(discount) FROM default.orders_source",
    )

    # Derived metric that uses both
    _, derived_rev = await create_derived_metric(
        "default.revenue_ratio",
        "SELECT default.gross_revenue / NULLIF(default.net_revenue, 0)",
        [gross_revenue_node, net_revenue_node],
    )

    extractor = MetricComponentExtractor(derived_rev.id)
    components, _ = await extractor.extract(session)

    # Should have 2 unique components:
    # - amount_sum (shared between both metrics - deduplicated)
    # - discount_sum (only in net_revenue)
    assert len(components) == 2

    # Verify the amount component appears only once
    amount_components = [c for c in components if c.expression == "amount"]
    assert len(amount_components) == 1


# =============================================================================
# Tests for Nested Derived Metrics (derived metrics referencing derived metrics)
# =============================================================================


@pytest.mark.asyncio
async def test_extract_nested_derived_metric_two_levels(
    clean_session: AsyncSession,
    create_base_metric,
    create_derived_metric,
):
    """
    Test nested derived metric: growth_index = derived_metric / constant

    Structure:
    - base_metric: SUM(amount) -> revenue
    - derived_metric_1: revenue * 1.1 (references base_metric)
    - nested_derived: derived_metric_1 / 100 (references derived_metric_1)

    The nested derived should decompose all the way to the base components.
    """
    session = clean_session
    # Level 0: Base metric
    revenue_node, _ = await create_base_metric(
        "default.revenue",
        "SELECT SUM(amount) FROM default.orders_source",
    )

    # Level 1: Derived metric referencing base metric
    adjusted_revenue_node, _ = await create_derived_metric(
        "default.adjusted_revenue",
        "SELECT default.revenue * 1.1",
        [revenue_node],
    )

    # Level 2: Nested derived metric referencing level 1 derived metric
    _, growth_index_rev = await create_derived_metric(
        "default.growth_index",
        "SELECT default.adjusted_revenue / 100",
        [adjusted_revenue_node],
    )

    extractor = MetricComponentExtractor(growth_index_rev.id)
    components, derived_ast = await extractor.extract(session)
    derived_sql = str(derived_ast)

    # Should decompose all the way to base components
    assert len(components) == 1
    assert components[0].aggregation == "SUM"
    assert components[0].expression == "amount"

    # Derived SQL should NOT contain any intermediate metric references
    assert "default.revenue" not in derived_sql
    assert "default.adjusted_revenue" not in derived_sql

    # Should contain the fully expanded combiner expression
    assert "SUM(" in derived_sql
    assert "1.1" in derived_sql
    assert "100" in derived_sql


@pytest.mark.asyncio
async def test_extract_nested_derived_metric_three_levels(
    clean_session: AsyncSession,
    create_base_metric,
    create_derived_metric,
):
    """
    Test 3-level nested derived metric decomposition.

    Structure:
    - L0: total_orders = COUNT(*) FROM orders
    - L1: orders_per_day = total_orders / 30
    - L2: weekly_avg = orders_per_day * 7
    - L3: monthly_projection = weekly_avg * 4.3

    Should decompose to the COUNT(*) component.
    """
    session = clean_session
    # Level 0
    total_orders_node, _ = await create_base_metric(
        "default.total_orders",
        "SELECT COUNT(*) FROM default.orders_source",
    )

    # Level 1
    orders_per_day_node, _ = await create_derived_metric(
        "default.orders_per_day",
        "SELECT default.total_orders / 30",
        [total_orders_node],
    )

    # Level 2
    weekly_avg_node, _ = await create_derived_metric(
        "default.weekly_avg",
        "SELECT default.orders_per_day * 7",
        [orders_per_day_node],
    )

    # Level 3
    _, monthly_projection_rev = await create_derived_metric(
        "default.monthly_projection",
        "SELECT default.weekly_avg * 4.3",
        [weekly_avg_node],
    )

    extractor = MetricComponentExtractor(monthly_projection_rev.id)
    components, derived_ast = await extractor.extract(session)
    derived_sql = str(derived_ast)

    # Should decompose all the way to COUNT(*) component
    assert len(components) == 1
    assert components[0].aggregation == "COUNT"
    assert components[0].merge == "SUM"  # COUNT merges as SUM

    # Should not contain intermediate metric references
    assert "default.total_orders" not in derived_sql
    assert "default.orders_per_day" not in derived_sql
    assert "default.weekly_avg" not in derived_sql


@pytest.mark.asyncio
async def test_extract_nested_derived_metric_multiple_base_metrics(
    clean_session: AsyncSession,
    create_base_metric,
    create_derived_metric,
):
    """
    Test nested derived metric that ultimately depends on multiple base metrics.

    Structure:
    - L0: revenue = SUM(amount)
    - L0: order_count = COUNT(*)
    - L1: aov = revenue / order_count (derived from 2 base metrics)
    - L2: aov_index = aov * 100 (nested derived)

    Should decompose to both base metric components.
    """
    session = clean_session
    # Level 0: Two base metrics
    revenue_node, _ = await create_base_metric(
        "default.revenue",
        "SELECT SUM(amount) FROM default.orders_source",
    )
    order_count_node, _ = await create_base_metric(
        "default.order_count",
        "SELECT COUNT(*) FROM default.orders_source",
    )

    # Level 1: Derived metric from both base metrics
    aov_node, _ = await create_derived_metric(
        "default.aov",
        "SELECT default.revenue / NULLIF(default.order_count, 0)",
        [revenue_node, order_count_node],
    )

    # Level 2: Nested derived
    _, aov_index_rev = await create_derived_metric(
        "default.aov_index",
        "SELECT default.aov * 100",
        [aov_node],
    )

    extractor = MetricComponentExtractor(aov_index_rev.id)
    components, derived_ast = await extractor.extract(session)
    derived_sql = str(derived_ast)

    # Should have components from both base metrics
    assert len(components) == 2
    agg_types = {c.aggregation for c in components}
    assert agg_types == {"SUM", "COUNT"}

    # Should not contain any metric references
    assert "default.revenue" not in derived_sql
    assert "default.order_count" not in derived_sql
    assert "default.aov" not in derived_sql


@pytest.mark.asyncio
async def test_extract_nested_derived_circular_reference_detection(
    clean_session: AsyncSession,
    clean_current_user,
):
    """
    Test that circular references in nested derived metrics are detected.

    Structure:
    - metric_a references metric_b
    - metric_b references metric_a (circular!)

    Should raise ValueError with cycle detection message.
    """
    session = clean_session
    current_user = clean_current_user

    # Create two metric nodes that will reference each other
    metric_a_node = Node(
        name="default.metric_a",
        type=NodeType.METRIC,
        current_version="v1.0",
        created_by_id=current_user.id,
    )
    session.add(metric_a_node)
    await session.flush()

    metric_b_node = Node(
        name="default.metric_b",
        type=NodeType.METRIC,
        current_version="v1.0",
        created_by_id=current_user.id,
    )
    session.add(metric_b_node)
    await session.flush()

    # Create revisions
    metric_a_rev = NodeRevision(
        node_id=metric_a_node.id,
        version="v1.0",
        name="default.metric_a",
        type=NodeType.METRIC,
        query="SELECT default.metric_b * 2",
        created_by_id=current_user.id,
    )
    session.add(metric_a_rev)
    await session.flush()

    metric_b_rev = NodeRevision(
        node_id=metric_b_node.id,
        version="v1.0",
        name="default.metric_b",
        type=NodeType.METRIC,
        query="SELECT default.metric_a / 2",
        created_by_id=current_user.id,
    )
    session.add(metric_b_rev)
    await session.flush()

    # Create circular relationships
    rel_a = NodeRelationship(parent_id=metric_b_node.id, child_id=metric_a_rev.id)
    rel_b = NodeRelationship(parent_id=metric_a_node.id, child_id=metric_b_rev.id)
    session.add(rel_a)
    session.add(rel_b)
    await session.flush()

    # Build cache for cache-based extraction
    nodes_cache = {
        "default.metric_a": metric_a_node,
        "default.metric_b": metric_b_node,
    }
    # Need to set current revision on nodes for cache-based extraction
    metric_a_node.current = metric_a_rev
    metric_b_node.current = metric_b_rev

    parent_map = {
        "default.metric_a": ["default.metric_b"],
        "default.metric_b": ["default.metric_a"],
    }

    extractor = MetricComponentExtractor(metric_a_rev.id)

    # Should detect the circular reference
    with pytest.raises(ValueError, match="Circular metric reference detected"):
        await extractor.extract(
            session,
            nodes_cache=nodes_cache,
            parent_map=parent_map,
            metric_node=metric_a_node,
        )


@pytest.mark.asyncio
async def test_extract_with_cache_basic(
    clean_session: AsyncSession,
    create_base_metric,
):
    """
    Test extraction using the cache-based path (nodes_cache, parent_map).

    This is the path used by build_v3 for efficiency.
    """
    session = clean_session
    # Create a base metric
    revenue_node, revenue_rev = await create_base_metric(
        "default.revenue",
        "SELECT SUM(amount) FROM default.orders_source",
    )

    # Set current revision on node
    revenue_node.current = revenue_rev

    # Build cache
    nodes_cache = {"default.revenue": revenue_node}
    parent_map: dict[str, list[str]] = {
        "default.revenue": [],
    }  # No metric parents (it's a base metric)

    extractor = MetricComponentExtractor(revenue_rev.id)
    components, derived_ast = await extractor.extract(
        session,
        nodes_cache=nodes_cache,
        parent_map=parent_map,
        metric_node=revenue_node,
    )

    # Should work the same as non-cache path
    assert len(components) == 1
    assert components[0].aggregation == "SUM"
    assert components[0].expression == "amount"


@pytest.mark.asyncio
async def test_extract_with_cache_derived_metric(
    clean_session: AsyncSession,
    create_base_metric,
    create_derived_metric,
):
    """
    Test cache-based extraction for derived metrics.
    """
    session = clean_session
    # Create base metrics
    revenue_node, revenue_rev = await create_base_metric(
        "default.revenue",
        "SELECT SUM(amount) FROM default.orders_source",
    )
    orders_node, orders_rev = await create_base_metric(
        "default.orders",
        "SELECT COUNT(*) FROM default.orders_source",
    )

    # Create derived metric
    aov_node, aov_rev = await create_derived_metric(
        "default.aov",
        "SELECT default.revenue / NULLIF(default.orders, 0)",
        [revenue_node, orders_node],
    )

    # Set current revisions
    revenue_node.current = revenue_rev
    orders_node.current = orders_rev
    aov_node.current = aov_rev

    # Build cache
    nodes_cache = {
        "default.revenue": revenue_node,
        "default.orders": orders_node,
        "default.aov": aov_node,
    }
    parent_map: dict[str, list[str]] = {
        "default.revenue": [],  # Base metric
        "default.orders": [],  # Base metric
        "default.aov": ["default.revenue", "default.orders"],  # Derived
    }

    extractor = MetricComponentExtractor(aov_rev.id)
    components, derived_ast = await extractor.extract(
        session,
        nodes_cache=nodes_cache,
        parent_map=parent_map,
        metric_node=aov_node,
    )

    # Should have components from both base metrics
    assert len(components) == 2
    agg_types = {c.aggregation for c in components}
    assert agg_types == {"SUM", "COUNT"}


@pytest.mark.asyncio
async def test_extract_with_cache_nested_derived_metric(
    clean_session: AsyncSession,
    create_base_metric,
    create_derived_metric,
):
    """
    Test cache-based extraction for nested derived metrics (the full path used by build_v3).
    """
    session = clean_session
    # L0: Base metrics
    revenue_node, revenue_rev = await create_base_metric(
        "default.revenue",
        "SELECT SUM(amount) FROM default.orders_source",
    )
    orders_node, orders_rev = await create_base_metric(
        "default.orders",
        "SELECT COUNT(*) FROM default.orders_source",
    )

    # L1: AOV (derived from both base metrics)
    aov_node, aov_rev = await create_derived_metric(
        "default.aov",
        "SELECT default.revenue / NULLIF(default.orders, 0)",
        [revenue_node, orders_node],
    )

    # L2: AOV Growth Index (nested derived from aov)
    _, aov_growth_rev = await create_derived_metric(
        "default.aov_growth_index",
        "SELECT default.aov * 100 / 50",
        [aov_node],
    )

    # Set current revisions
    revenue_node.current = revenue_rev
    orders_node.current = orders_rev
    aov_node.current = aov_rev

    # Build cache (this is how build_v3 does it)
    nodes_cache = {
        "default.revenue": revenue_node,
        "default.orders": orders_node,
        "default.aov": aov_node,
    }
    parent_map: dict[str, list[str]] = {
        "default.revenue": [],
        "default.orders": [],
        "default.aov": ["default.revenue", "default.orders"],
        "default.aov_growth_index": ["default.aov"],
    }

    # Note: aov_growth_index node is not in cache, but its parent (aov) is.
    # This simulates how build_v3 works - it loads needed nodes.
    aov_growth_node = Node(
        name="default.aov_growth_index",
        type=NodeType.METRIC,
        current_version="v1.0",
    )
    aov_growth_node.current = aov_growth_rev
    nodes_cache["default.aov_growth_index"] = aov_growth_node

    extractor = MetricComponentExtractor(aov_growth_rev.id)
    components, derived_ast = await extractor.extract(
        session,
        nodes_cache=nodes_cache,
        parent_map=parent_map,
        metric_node=aov_growth_node,
    )
    derived_sql = str(derived_ast)

    # Should decompose all the way to base components
    assert len(components) == 2
    agg_types = {c.aggregation for c in components}
    assert agg_types == {"SUM", "COUNT"}

    # Should not contain any intermediate metric references
    assert "default.revenue" not in derived_sql
    assert "default.orders" not in derived_sql
    assert "default.aov" not in derived_sql


@pytest.mark.asyncio
async def test_extract_nested_derived_with_avg(
    clean_session: AsyncSession,
    create_base_metric,
    create_derived_metric,
):
    """
    Test nested derived metric where base metric uses AVG (multi-component).

    AVG decomposes to SUM and COUNT components. The nested derived should
    collect both components through the intermediate derived metric.
    """
    session = clean_session
    # Base metric using AVG (decomposes to SUM + COUNT)
    avg_price_node, _ = await create_base_metric(
        "default.avg_price",
        "SELECT AVG(price) FROM default.products",
    )

    # Derived metric referencing AVG metric
    price_index_node, _ = await create_derived_metric(
        "default.price_index",
        "SELECT default.avg_price * 100",
        [avg_price_node],
    )

    # Nested derived
    _, adjusted_index_rev = await create_derived_metric(
        "default.adjusted_price_index",
        "SELECT default.price_index / 1.1",
        [price_index_node],
    )

    extractor = MetricComponentExtractor(adjusted_index_rev.id)
    components, derived_ast = await extractor.extract(session)
    derived_sql = str(derived_ast)

    # Should have both SUM and COUNT components from AVG decomposition
    assert len(components) == 2
    agg_types = {c.aggregation for c in components}
    assert agg_types == {"SUM", "COUNT"}

    # Expressions should be the same (both from price)
    expressions = {c.expression for c in components}
    assert expressions == {"price"}

    # Derived SQL should contain the AVG combiner (SUM/COUNT pattern)
    assert "SUM(" in derived_sql
    assert "/" in derived_sql  # Division from AVG decomposition


# =============================================================================
# Division-safety NULLIF auto-wrapping
# =============================================================================


def test_safe_denominator_idempotent():
    """safe_denominator wraps once and only once."""
    inner = ast.Function(ast.Name("SUM"), args=[ast.Column(ast.Name("n"))])
    wrapped = safe_denominator(inner)
    assert_sql_equal(f"SELECT {wrapped}", "SELECT NULLIF(SUM(n), 0)")
    # Re-wrapping returns the same expression unchanged.
    re_wrapped = safe_denominator(wrapped)
    assert re_wrapped is wrapped


def test_safe_denominator_preserves_literal():
    """Numeric literals (e.g. x / 100) don't need NULLIF."""
    lit = ast.Number(value=100)
    assert safe_denominator(lit) is lit


def test_wrap_divisions_in_nullif_walks_nested():
    """Every nested Divide in the expression tree gets its RHS wrapped."""
    expr = parse(
        "SELECT SUM(a) / SUM(b) - SUM(c) / SUM(d) FROM t",
    ).select.projection[0]
    wrap_divisions_in_nullif(expr)
    assert_sql_equal(
        f"SELECT {expr}",
        "SELECT SUM(a) / NULLIF(SUM(b), 0) - SUM(c) / NULLIF(SUM(d), 0)",
    )
    # Recursive metric inlining revisits child divisions at each ancestor.
    # Repeating the complete walk must preserve the exact expression.
    wrap_divisions_in_nullif(expr)
    wrap_divisions_in_nullif(expr)
    assert_sql_equal(
        f"SELECT {expr}",
        "SELECT SUM(a) / NULLIF(SUM(b), 0) - SUM(c) / NULLIF(SUM(d), 0)",
    )


@pytest.mark.asyncio
async def test_avg_decomposition_wraps_denominator(
    session: AsyncSession,
    create_metric,
):
    """The AVG combiner is auto-wrapped so 0/0 produces NULL instead of
    NaN/Infinity/error.  Together with the unit-level test_average above,
    locks in the auto-wrap behaviour end-to-end via decomposition.
    """
    metric_rev = await create_metric("SELECT AVG(amount) FROM parent_node")
    extractor = MetricComponentExtractor(metric_rev.id)
    _, derived_sql = await extractor.extract(session)
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(amount_sum_9e341235) / NULLIF(SUM(amount_count_9e341235), 0) "
        "FROM parent_node",
    )


@pytest.mark.asyncio
async def test_user_authored_division_not_double_wrapped(
    session: AsyncSession,
    create_metric,
):
    """If the author already wrote NULLIF(denominator, 0), the auto-wrap
    is idempotent — no double-wrap.
    """
    metric_rev = await create_metric(
        "SELECT SUM(x) / NULLIF(SUM(y), 0) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    _, derived_sql = await extractor.extract(session)
    assert_sql_equal(
        str(derived_sql),
        "SELECT SUM(x_sum_b5c12ce5) / NULLIF(SUM(y_sum_898a9389), 0) FROM parent_node",
    )


class TestFunctionAggregationClassification:
    """Lock in is_aggregation for previously-misclassified functions."""

    def test_scalar_functions_not_marked_as_aggregation(self):
        assert dj_functions.Abs.is_aggregation is False

    def test_real_aggregations_marked_as_aggregation(self):
        for cls in (
            dj_functions.Mean,
            dj_functions.Median,
            dj_functions.Mode,
            dj_functions.Kurtosis,
            dj_functions.HistogramNumeric,
            dj_functions.CountMinSketch,
        ):
            assert cls.is_aggregation is True, (
                f"{cls.__name__} is a real aggregation but is_aggregation is False"
            )


def test_is_duplication_invariant():
    """
    Invariance is a per-call property: DISTINCT wins for any function, otherwise it's
    derived from the merge (SUM merge inflates, everything else is invariant), stated
    for MAX_BY/MIN_BY, and assumed False for other non-decomposable aggregations.
    """

    def invariant(query: str) -> bool:
        return is_duplication_invariant(next(parse(query).find_all(ast.Function)))

    assert invariant("SELECT COUNT(DISTINCT x) FROM t") is True
    assert invariant("SELECT MAX(x) FROM t") is True
    assert invariant("SELECT MIN(x) FROM t") is True
    assert invariant("SELECT APPROX_COUNT_DISTINCT(x) FROM t") is True
    assert invariant("SELECT SUM(x) FROM t") is False
    assert invariant("SELECT COUNT(x) FROM t") is False
    assert invariant("SELECT AVG(x) FROM t") is False
    assert invariant("SELECT MAX_BY(x, y) FROM t") is True
    assert invariant("SELECT MIN_BY(x, y) FROM t") is True
    assert invariant("SELECT MEDIAN(x) FROM t") is False

    # Non-decomposable but provably duplication-proof: reads a set, unions
    # idempotently, or ANDs booleans. Without the allowlist these fail closed and
    # warn on a correct query.
    assert invariant("SELECT COLLECT_SET(x) FROM t") is True
    assert invariant("SELECT APPROX_COUNT_DISTINCT_DS_HLL(x) FROM t") is True
    assert invariant("SELECT APPROX_COUNT_DISTINCT_DS_THETA(x) FROM t") is True
    assert invariant("SELECT HLL_SKETCH_AGG(x) FROM t") is True
    assert invariant("SELECT HLL_UNION_AGG(x) FROM t") is True
    assert invariant("SELECT EVERY(x) FROM t") is True
    assert invariant("SELECT BOOL_OR(x) FROM t") is True
    assert invariant("SELECT BOOL_AND(x) FROM t") is True
    # Pick-one-row: arbitrary which row, but extra copies can't move the answer --
    # the same verdict ANY_VALUE gets from its ANY_VALUE merge.
    assert invariant("SELECT ANY_VALUE(x) FROM t") is True
    assert invariant("SELECT FIRST(x) FROM t") is True
    assert invariant("SELECT FIRST_VALUE(x) OVER (ORDER BY y) FROM t") is True
    assert invariant("SELECT LAST_VALUE(x) OVER (ORDER BY y) FROM t") is True
    # Duplicates change the output, so these stay sensitive.
    assert invariant("SELECT COLLECT_LIST(x) FROM t") is False
    assert invariant("SELECT ARRAY_AGG(x) FROM t") is False
    assert invariant("SELECT COUNT_MIN_SKETCH(x, 0.1, 0.9, 1) FROM t") is False
    assert invariant("SELECT APPROX_PERCENTILE(x, 0.5) FROM t") is False


@pytest.mark.parametrize("name", ["BOOL_OR", "BOOL_AND"])
@pytest.mark.parametrize("cast_to_integer", [False, True])
def test_boolean_metric_duplication_sensitivity(
    name: str,
    cast_to_integer: bool,
) -> None:
    expression = f"{name}(x)"
    if cast_to_integer:
        expression = f"CAST({expression} AS INTEGER)"
    query = parse(f"SELECT {expression} FROM t")
    assert is_metric_duplication_sensitive(query) is False
    # An immune boolean aggregate must not hide a sensitive term.
    query = parse(f"SELECT {expression}, SUM(y) FROM t")
    assert is_metric_duplication_sensitive(query) is True


def test_duplication_invariant_allowlist_is_only_for_non_decomposables():
    """
    The allowlist exists to answer for aggregations that have no merge to read. A
    decomposable function landing on it means its merge is being ignored, so the
    two sources of truth could disagree.
    """
    for func_class in DUPLICATION_INVARIANT_AGGREGATIONS:
        assert func_class.is_aggregation is True, func_class.__name__
        assert get_decomposition(func_class) is None, func_class.__name__


def test_is_metric_duplication_sensitive():
    """
    A metric is sensitive iff some aggregation it applies inflates. The embedded cases
    are the point: a DISTINCT count beside an immune argmax stays quiet, a sensitive
    term beside one still fires.
    """

    def sensitive(query: str) -> bool:
        return is_metric_duplication_sensitive(parse(query))

    assert sensitive("SELECT SUM(x) FROM t") is True
    # Non-decomposable holistics all inflate (these are creatable metrics).
    assert sensitive("SELECT MEDIAN(x) FROM t") is True
    assert sensitive("SELECT PERCENTILE(x, 0.5) FROM t") is True
    assert sensitive("SELECT COLLECT_LIST(x) FROM t") is True
    assert sensitive("SELECT ARRAY_AGG(x) FROM t") is True
    # The scan keys off is_aggregation, so a mis-tagged aggregate would be skipped
    # and silently fail open — here the immune MAX would carry the whole verdict.
    assert sensitive("SELECT MAX(y) + SIZE(ARRAY_AGG(x)) FROM t") is True
    assert sensitive("SELECT MAX(x) FROM t") is False
    # Nested non-aggregation (ABS) is skipped, leaving nothing that inflates.
    assert sensitive("SELECT MAX(ABS(x)) FROM t") is False
    assert sensitive("SELECT MAX_BY(x, y) FROM t") is False
    assert sensitive("SELECT COUNT(DISTINCT x) FROM t") is False
    assert sensitive("SELECT MAX_BY(x, y) / COUNT(DISTINCT y) FROM t") is False
    assert sensitive("SELECT MEDIAN(x) / COUNT(DISTINCT y) FROM t") is True


@pytest.mark.asyncio
async def test_sum_abs_decomposes(session: AsyncSession, create_metric):
    """SUM(ABS(x)) decomposes into one SUM component over ABS(x)."""
    metric_rev = await create_metric(
        "SELECT SUM(ABS(amount - 100)) FROM parent_node",
    )
    extractor = MetricComponentExtractor(metric_rev.id)
    measures, derived_sql = await extractor.extract(session)
    assert len(measures) == 1
    comp = measures[0]
    assert comp.aggregation == "SUM"
    assert comp.merge == "SUM"
    assert comp.rule.type == Aggregability.FULL
    assert "ABS" in comp.expression
    assert_sql_equal(str(derived_sql), f"SELECT SUM({comp.name}) FROM parent_node")


def _combiner(component_name: str = "amount_sum"):
    """A parsed combiner the broadcast can be written into."""
    from datajunction_server.sql.parsing.backends.antlr4 import parse

    return parse(f"SELECT SUM({component_name}) FROM parent_node")


def _component(name: str, *, aggregability=Aggregability.FULL, merge="SUM"):
    """A minimal decomposed measure for fixed-grain attachment tests."""
    return MetricComponent(
        name=name,
        expression="amount",
        aggregation="SUM",
        merge=merge,
        rule=AggregationRule(type=aggregability),
    )


def test_fixed_grain_attaches_to_a_single_full_component():
    """The declaration lands on the one measure the builder will broadcast."""
    extractor = MetricComponentExtractor(1)
    components = [_component("amount_sum")]

    extractor._attach_fixed_grain_spec(components, [], _combiner())

    assert components[0].rule.fixed_grain == []


def test_fixed_grain_refused_on_multiple_components():
    """Broadcasting re-applies one merge, so the target must be unambiguous."""
    extractor = MetricComponentExtractor(1)
    components = [_component("amount_sum"), _component("other_sum")]

    with pytest.raises(DJInvalidInputException) as exc:
        extractor._attach_fixed_grain_spec(components, [], _combiner())

    assert "exactly one component" in str(exc.value)
    assert all(comp.rule.fixed_grain is None for comp in components)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"aggregability": Aggregability.LIMITED},
        {"merge": None},
    ],
    ids=["not-fully-aggregatable", "no-merge-function"],
)
def test_fixed_grain_refused_on_a_component_that_cannot_re_merge(kwargs):
    """A measure that cannot be merged twice cannot be broadcast."""
    extractor = MetricComponentExtractor(1)
    components = [_component("amount_sum", **kwargs)]

    with pytest.raises(DJInvalidInputException) as exc:
        extractor._attach_fixed_grain_spec(components, [], _combiner())

    assert "fully-aggregatable" in str(exc.value)
    assert components[0].rule.fixed_grain is None


class TestReaggregateParams:
    """
    Tests that sketch tuning parameters flow through to components.
    """

    @staticmethod
    def _spec(params):
        """A parameterized-family spec with no registered implementation."""
        return ReaggregateSpec(fn=ReaggregationFunction.TDIGEST, params=params)

    def test_params_reach_components(self):
        extractor = MetricComponentExtractor(1)
        components, _ = extractor._extract_base(
            parse("SELECT SUM(latency_ms) FROM t"),
            self._spec({"compression": 200}),
        )
        assert [component.params for component in components] == [
            {"compression": 200},
        ]

    def test_params_without_a_family_reject_multi_component_metric(self):
        """Params cannot be assigned ambiguously to AVG's SUM and COUNT."""
        extractor = MetricComponentExtractor(1)
        with pytest.raises(
            DJInvalidInputException,
            match="must resolve to exactly one measure",
        ):
            extractor._extract_base(
                parse("SELECT AVG(latency_ms) FROM t"),
                self._spec({"compression": 200}),
            )

    def test_params_are_copied_not_shared(self):
        """
        The component keeps a copy of the declaration's params dict.
        """
        extractor = MetricComponentExtractor(1)
        params = {"compression": 200}
        components, _ = extractor._extract_base(
            parse("SELECT SUM(latency_ms) FROM t"),
            self._spec(params),
        )
        params["compression"] = 999
        assert all(c.params == {"compression": 200} for c in components)
        assert components[0].params is not params

    def test_no_params_leaves_components_untouched(self):
        """Omitting params applies no configuration to components."""
        extractor = MetricComponentExtractor(1)
        components, _ = extractor._extract_base(
            parse("SELECT SUM(latency_ms) FROM t"),
            self._spec(None),
        )
        assert [component.params for component in components] == [None]

    def test_params_without_an_aggregating_component_is_rejected(self):
        """
        Declaring params on a non-aggregating metric is rejected.
        """
        extractor = MetricComponentExtractor(1)
        with pytest.raises(DJInvalidInputException) as excinfo:
            extractor._extract_base(
                parse("SELECT COUNT(DISTINCT order_id) FROM t"),
                self._spec({"compression": 200}),
            )
        assert "requires an aggregating component" in str(excinfo.value)


# =============================================================================
# Dialect-aware combiners
# =============================================================================


class _DialectAwareSum(AggDecomposition):
    """
    A SUM whose combiner renders differently per dialect, recording the call it
    was handed. Tests the pipeline for dialect-specific extraction logic.
    """

    seen: list[tuple["ast.Function", Dialect]] = []

    @property
    def components(self) -> list[ComponentDef]:
        return [ComponentDef(suffix="_sum", accumulate="SUM", merge="SUM")]

    def combine(self, components, func, dialect=Dialect.SPARK):
        type(self).seen.append((func, dialect))

        combiners = {
            Dialect.DRUID: self._combine_druid,
            Dialect.SPARK: self._combine_spark,
        }
        return combiners.get(dialect, self._combine_spark)(components)

    def _combine_druid(self, components):
        return make_func("druid_combiner", components[0].name)

    def _combine_spark(self, components):
        return make_func("spark_combiner", components[0].name)


@pytest.fixture
def dialect_aware_sum():
    """Swap SUM's decomposition for one that branches on dialect, then restore."""
    original = DECOMPOSITION_REGISTRY.get(dj_functions.Sum)
    _DialectAwareSum.seen = []
    DECOMPOSITION_REGISTRY[dj_functions.Sum] = _DialectAwareSum
    try:
        yield _DialectAwareSum
    finally:
        DECOMPOSITION_REGISTRY[dj_functions.Sum] = original


def test_combine_renders_per_dialect():
    """A decomposition can key its combiner off the target dialect."""
    components = [
        MetricComponent(
            name="price_sum_abc",
            expression="price",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(),
        ),
    ]
    func = parse("SELECT SUM(price) FROM parent_node").select.projection[0]
    decomposition = _DialectAwareSum()

    spark = decomposition.combine(components, func, Dialect.SPARK)
    druid = decomposition.combine(components, func, Dialect.DRUID)

    assert "spark_combiner" in str(spark)
    assert "druid_combiner" in str(druid)
    assert str(spark) != str(druid)


def test_combine_defaults_to_spark():
    """
    Omitting the dialect yields the Spark rendering.
    """
    components = [
        MetricComponent(
            name="price_sum_abc",
            expression="price",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(),
        ),
    ]
    func = parse("SELECT SUM(price) FROM parent_node").select.projection[0]

    assert "spark_combiner" in str(_DialectAwareSum().combine(components, func))


def test_combine_receives_the_originating_call():
    """
    The combiner is handed the authored ``ast.Function``, arguments included.
    """
    components = [
        MetricComponent(
            name="latency_p50",
            expression="latency_ms",
            aggregation="SUM",
            merge="SUM",
            rule=AggregationRule(),
        ),
    ]
    func = parse(
        "SELECT APPROX_PERCENTILE(latency_ms, 0.5) FROM parent_node",
    ).select.projection[0]

    decomposition = _DialectAwareSum()
    decomposition.seen = []
    decomposition.combine(components, func, Dialect.DRUID)

    seen_func, seen_dialect = _DialectAwareSum.seen[-1]
    assert seen_dialect == Dialect.DRUID
    assert str(seen_func.args[1]) == "0.5"


def test_extractor_defaults_to_no_execution_dialect():
    """Metadata extraction does not request an execution engine."""
    assert MetricComponentExtractor(1)._dialect is None


@pytest.mark.asyncio
@pytest.mark.parametrize("derived", [False, True])
async def test_metadata_cache_cannot_bypass_explicit_dialect_validation(
    session,
    create_metric,
    dialect_aware_sum,
    monkeypatch,
    derived,
):
    """Unspecified targets propagate to parents and have separate cache entries."""
    monkeypatch.setattr(dialect_aware_sum, "supported_dialects", (Dialect.DRUID,))
    metric = await create_metric("SELECT SUM(price) FROM parent_node")
    if derived:
        await session.refresh(metric, ["node"])
        metric = await create_metric(
            f"SELECT {metric.name} * 2",
            parent=metric.node,
        )
    cache = {}
    components, sql = await MetricComponentExtractor(metric.id).extract(
        session,
        extraction_cache=cache,
    )
    assert len(components) == 1
    assert "druid_combiner" in str(sql)
    with pytest.raises(DJInvalidInputException, match="does not support dialect"):
        await MetricComponentExtractor(metric.id, dialect=Dialect.SPARK).extract(
            session,
            extraction_cache=cache,
        )


@pytest.mark.asyncio
async def test_extractor_threads_dialect_into_combiner(
    session: AsyncSession,
    create_metric,
    dialect_aware_sum,
):
    """
    The dialect handed to the extractor reaches the combiner.
    """
    metric_rev = await create_metric("SELECT SUM(price) FROM parent_node")

    _, spark_sql = await MetricComponentExtractor(metric_rev.id).extract(session)
    _, druid_sql = await MetricComponentExtractor(
        metric_rev.id,
        dialect=Dialect.DRUID,
    ).extract(session)

    assert "spark_combiner" in str(spark_sql)
    assert "druid_combiner" in str(druid_sql)


@pytest.mark.asyncio
async def test_extractor_dialect_does_not_leak_between_instances(
    session: AsyncSession,
    create_metric,
    dialect_aware_sum,
):
    """
    Dialect is per-extractor configuration, not shared state.
    """
    metric_rev = await create_metric("SELECT SUM(price) FROM parent_node")

    await MetricComponentExtractor(metric_rev.id, dialect=Dialect.DRUID).extract(
        session,
    )
    _, after = await MetricComponentExtractor(metric_rev.id).extract(session)

    assert "spark_combiner" in str(after)
    assert "druid_combiner" not in str(after)


class _SerializingSum(AggDecomposition):
    """A SUM that declares a Druid-only serialize conversion."""

    @property
    def components(self) -> list[ComponentDef]:
        return [
            ComponentDef(
                suffix="_sum",
                accumulate="SUM",
                merge="SUM",
                serialize="to_druid_bytes({})",
                serialize_targets=(MaterializationTarget.DRUID,),
            ),
        ]

    def combine(self, components, func, dialect=Dialect.SPARK):
        return make_func("SUM", components[0].name)


@pytest.fixture
def serializing_sum():
    """Swap SUM's decomposition for one declaring a serialize, then restore."""
    original = DECOMPOSITION_REGISTRY.get(dj_functions.Sum)
    DECOMPOSITION_REGISTRY[dj_functions.Sum] = _SerializingSum
    try:
        yield
    finally:
        DECOMPOSITION_REGISTRY[dj_functions.Sum] = original


@pytest.mark.asyncio
async def test_serialize_propagates_from_component_def(
    session: AsyncSession,
    create_metric,
    serializing_sum,
):
    """
    A ``serialize`` declared on ``ComponentDef`` reaches the extracted component.
    """
    metric_rev = await create_metric("SELECT SUM(price) FROM parent_node")

    components, _ = await MetricComponentExtractor(metric_rev.id).extract(session)

    assert len(components) == 1
    assert components[0].serialize == "to_druid_bytes({})"
    assert components[0].serialize_targets == [MaterializationTarget.DRUID]


@pytest.mark.asyncio
async def test_components_without_serialize_declare_none(
    session: AsyncSession,
    create_metric,
):
    """An ordinary decomposition leaves the conversion unset."""
    metric_rev = await create_metric("SELECT SUM(price) FROM parent_node")

    components, _ = await MetricComponentExtractor(metric_rev.id).extract(session)

    assert components[0].serialize is None
    assert components[0].serialize_targets == []


# =============================================================================
# Family-gated decompositions
# =============================================================================


@pytest.fixture
def registered_family():
    """
    Register a decomposition for a reaggregation family, then remove it.

    OSS ships no family implementations -- they live downstream with the
    engine-specific functions -- so a test has to supply one to exercise the
    selection path at all.
    """

    @decomposes_family(
        ReaggregationFunction.TDIGEST,
        aggregate_functions=(dj_functions.ApproxPercentile,),
    )
    class _FamilyDecomposition(AggDecomposition):
        def __init__(self, params=None):
            super().__init__(params)
            compression = int(self.params.get("compression", 200))
            self.params = {
                key: value for key, value in self.params.items() if key != "compression"
            }
            if compression != 200:
                self.params["compression"] = compression

        @property
        def components(self) -> list[ComponentDef]:
            return [
                ComponentDef(
                    suffix="_sketch",
                    accumulate=f"build_sketch({{}}, {self.params.get('compression', 200)})",
                    merge="merge_sketch",
                ),
            ]

        def combine(self, components, func, dialect=Dialect.SPARK):
            return make_func("read_sketch", components[0].name)

    try:
        yield _FamilyDecomposition
    finally:
        FAMILY_DECOMPOSITION_REGISTRY.pop(ReaggregationFunction.TDIGEST, None)


def test_declared_family_overrides_the_function_registry(registered_family):
    """
    A metric declaring a family gets that family's decomposition.

    This is what lets `APPROX_PERCENTILE(x, 0.95)` keep its spelling and still
    decompose: the aggregation function is unchanged, the family does the work.
    """
    spec = ReaggregateSpec(fn=ReaggregationFunction.TDIGEST)

    decomposition = get_decomposition(dj_functions.ApproxPercentile, spec)

    assert isinstance(decomposition, registered_family)


def test_declared_family_keeps_unrelated_aggregates(registered_family):
    """A percentile family cannot replace a SUM in the same metric."""
    spec = ReaggregateSpec(fn=ReaggregationFunction.TDIGEST)

    assert not isinstance(get_decomposition(dj_functions.Sum, spec), registered_family)


def test_family_registration_requires_aggregate_functions():
    """An unrestricted family registration would affect every aggregate."""
    with pytest.raises(ValueError, match="must name aggregate functions"):
        decomposes_family(ReaggregationFunction.TDIGEST, aggregate_functions=())


def test_mixed_family_metric_attaches_params_only_to_family_component(
    registered_family,
):
    """SUM remains ordinary while the opted-in percentile carries tuning."""
    spec = ReaggregateSpec(
        fn=ReaggregationFunction.TDIGEST,
        params={"compression": 500},
    )
    components, _ = MetricComponentExtractor(0)._extract_base(
        parse("SELECT APPROX_PERCENTILE(price, 0.95) + SUM(quantity) FROM t"),
        spec,
    )

    by_merge = {component.merge: component for component in components}
    assert by_merge["merge_sketch"].params == {"compression": 500}
    assert by_merge["SUM"].params is None


def test_family_rejects_metric_without_a_supported_aggregate(registered_family):
    """A mismatched declaration fails clearly instead of calling the combiner."""
    spec = ReaggregateSpec(fn=ReaggregationFunction.TDIGEST)
    with pytest.raises(DJInvalidInputException, match="does not support"):
        MetricComponentExtractor(0)._extract_base(
            parse("SELECT SUM(price) FROM t"),
            spec,
        )


def test_family_receives_its_tuning_params(registered_family):
    """
    `reaggregate.params` reaches the decomposition, and thus the accumulate.
    """
    spec = ReaggregateSpec(
        fn=ReaggregationFunction.TDIGEST,
        params={"compression": 500},
    )

    decomposition = get_decomposition(dj_functions.ApproxPercentile, spec)

    assert decomposition.params == {"compression": 500}
    assert decomposition.components[0].accumulate == "build_sketch({}, 500)"


def test_undeclared_metric_is_untouched_by_a_registered_family(registered_family):
    """
    A metric without `reaggregate` keeps the by-function decomposition.
    """
    assert get_decomposition(dj_functions.ApproxPercentile) is None
    assert isinstance(
        get_decomposition(dj_functions.Sum),
        type(get_decomposition(dj_functions.Sum)),
    )
    assert get_decomposition(dj_functions.Sum) is not None


def test_unregistered_family_falls_through():
    """
    Declaring a family nothing implements degrades rather than raising.
    """
    spec = ReaggregateSpec(fn=ReaggregationFunction.TDIGEST)

    assert get_decomposition(dj_functions.ApproxPercentile, spec) is None
    assert get_decomposition(dj_functions.Sum, spec) is not None


@pytest.mark.asyncio
async def test_family_gated_percentile_decomposes_through_the_extractor(
    session: AsyncSession,
    create_metric,
    registered_family,
):
    """
    A family-gated metric survives the decomposability gate.

    The regression this guards: `_extract_base` aborts early if any aggregation
    is non-decomposable, and that check used to ask `get_decomposition(fn)`
    without the declared family. A family-gated metric is precisely one whose
    aggregation function has no entry of its own, so every one of them aborted
    there and fell through to native grain -- the family registry was correct
    and simply never reached.

    Testing `get_decomposition` directly cannot catch this, and neither can a
    family test over `SUM`, which passes the gate on its own merits. It needs a
    non-decomposable function driven through the extractor.
    """
    metric_rev = await create_metric(
        "SELECT APPROX_PERCENTILE(price, 0.95) FROM parent_node",
        reaggregate={"fn": "tdigest", "params": {"compression": 200}},
    )

    components, combiner = await MetricComponentExtractor(metric_rev.id).extract(
        session,
    )

    assert components, "family-gated percentile produced no components"
    assert components[0].merge == "merge_sketch"
    assert components[0].aggregation is not None
    assert "build_sketch" in components[0].aggregation
    assert "read_sketch" in str(combiner)


@pytest.mark.asyncio
async def test_family_components_use_effective_parameters_for_identity(
    session: AsyncSession,
    create_metric,
    registered_family,
):
    """Omitted, integer, and integer-valued float defaults share one sketch."""
    query = "SELECT APPROX_PERCENTILE(price, 0.95) FROM parent_node"
    specs = [
        {"fn": "tdigest"},
        {"fn": "tdigest", "params": {"compression": 200}},
        {"fn": "tdigest", "params": {"compression": 200.0}},
    ]
    components = []
    for spec in specs:
        metric_rev = await create_metric(query, reaggregate=spec)
        measures, _ = await MetricComponentExtractor(metric_rev.id).extract(session)
        components.append(measures[0])

    assert len({component.name for component in components}) == 1
    assert all(component.params is None for component in components)


@pytest.mark.asyncio
async def test_percentile_without_a_family_still_does_not_decompose(
    session: AsyncSession,
    create_metric,
    registered_family,
):
    """
    The gate still stops metrics that did not opt in.

    The fix must not make every percentile decomposable -- only the ones that
    declared the family. A registered family that nobody references changes
    nothing.
    """
    metric_rev = await create_metric(
        "SELECT APPROX_PERCENTILE(price, 0.95) FROM parent_node",
    )

    components, _ = await MetricComponentExtractor(metric_rev.id).extract(session)

    assert components == []


@pytest.mark.parametrize(
    "outer, inner, expected",
    [
        ("x * 2", "a + b", "(a + b) * 2"),
        ("2 / x", "a / b", "2 / (a / b)"),
        ("x / 2", "a / b", "a / b / 2"),
        ("x + 1", "a * b", "a * b + 1"),
        ("x * 2", "(a + b)", "(a + b) * 2"),
        ("x * 2", "SUM(a)", "SUM(a) * 2"),
        ("x * 2", "a & b", "(a & b) * 2"),
        ("x * 2", "a BETWEEN 1 AND 2", "(a BETWEEN 1 AND 2) * 2"),
        ("NOT x", "a AND b", "NOT (a AND b)"),
        ("x", "a + b", "a + b"),
        ("-x", "a + b", "-(a + b)"),
        ("-x", "a * b", "-(a * b)"),
        ("-x", "a BETWEEN 1 AND 2", "-(a BETWEEN 1 AND 2)"),
        ("-x", "NOT a", "-(NOT a)"),
        ("-x", "-a", "-(-a)"),
        ("+x", "-a", "+(-a)"),
        ("-x", "a", "-a"),
        ("-x", "SUM(a)", "-SUM(a)"),
        ("-x", "(a + b)", "-(a + b)"),
        ("x * 2", "-a", "-a * 2"),
        ("x - 2", "-a", "-a - 2"),
        ("2 - x", "-a", "2 - -a"),
        ("NOT x", "-a", "NOT -a"),
    ],
)
def test_parenthesize_if_needed(outer: str, inner: str, expected: str):
    """Only a replacement that would regroup gets brackets."""
    query = parse(f"SELECT {outer}")
    old = next(query.find_all(ast.Column))
    replacement = cast(ast.Expression, parse(f"SELECT {inner}").select.projection[0])
    assert old.parent is not None

    old.parent.replace(
        from_=old,
        to=parenthesize_if_needed(replacement, old),
        copy=False,
    )

    assert str(query.select.projection[0]) == expected


@pytest.mark.parametrize("extra", ["", " + MIN_BY(price, quantity)"])
def test_family_validation_precedes_distinct_and_nondecomposable_fallback(
    registered_family,
    monkeypatch,
    extra,
):
    def validate(self, func):
        if func.quantifier == ast.SetQuantifier.Distinct:
            raise DJInvalidInputException("family does not support DISTINCT")

    monkeypatch.setattr(registered_family, "validate", validate)
    with pytest.raises(DJInvalidInputException, match="does not support DISTINCT"):
        MetricComponentExtractor(0)._extract_base(
            parse(f"SELECT APPROX_PERCENTILE(DISTINCT price, 0.5){extra} FROM t"),
            ReaggregateSpec(fn=ReaggregationFunction.TDIGEST),
        )


def test_direct_decomposition_validates_before_building_distinct_components(
    registered_family,
    monkeypatch,
):
    def validate(self, func):
        raise DJInvalidInputException("invalid family call")

    monkeypatch.setattr(registered_family, "validate", validate)
    query = parse("SELECT APPROX_PERCENTILE(DISTINCT price, 0.5) FROM t")
    with pytest.raises(DJInvalidInputException, match="invalid family call"):
        MetricComponentExtractor(0)._decompose(
            query.select.projection[0],
            dj_functions.ApproxPercentile,
            query,
            ReaggregateSpec(fn=ReaggregationFunction.TDIGEST),
        )


def test_direct_decomposition_builds_family_components_and_combiner(registered_family):
    """Direct callers receive the selected family's sketch and finalizer."""
    query = parse("SELECT APPROX_PERCENTILE(price, 0.5) FROM t")
    result = MetricComponentExtractor(0)._decompose(
        query.select.projection[0],
        dj_functions.ApproxPercentile,
        query,
        ReaggregateSpec(
            fn=ReaggregationFunction.TDIGEST,
            params={"compression": 100},
        ),
    )
    assert result is not None
    (component,) = result.components
    assert component.expression == "price"
    assert component.aggregation == "build_sketch(price, 100)"
    assert component.reaggregation_family == ReaggregationFunction.TDIGEST
    assert component.params == {"compression": 100}
    assert str(result.combiner) == f"read_sketch({component.name})"


@pytest.mark.parametrize("declared", [False, True])
def test_compatibility_uses_valid_opted_in_family(
    registered_family,
    monkeypatch,
    declared,
):
    monkeypatch.setattr(registered_family, "supported_dialects", (Dialect.DRUID,))
    query = parse("SELECT APPROX_PERCENTILE(price, 0.5) FROM t")
    spec = ReaggregateSpec(fn=ReaggregationFunction.TDIGEST) if declared else None
    assert incompatible_functions(query, Dialect.DRUID, spec) == (
        [] if declared else ["APPROXPERCENTILE"]
    )


def test_compatibility_keeps_nested_incompatible_functions(
    registered_family,
    monkeypatch,
):
    monkeypatch.setattr(registered_family, "supported_dialects", (Dialect.DRUID,))
    assert incompatible_functions(
        parse("SELECT APPROX_PERCENTILE(IF(price > 0, price, 0), 0.5) FROM t"),
        Dialect.DRUID,
        {"fn": "tdigest"},
    ) == ["IF"]


def test_compatibility_requires_valid_family_calls(registered_family, monkeypatch):
    def validate(self, func):
        raise DJInvalidInputException("invalid family call")

    monkeypatch.setattr(registered_family, "validate", validate)
    monkeypatch.setattr(registered_family, "supported_dialects", (Dialect.DRUID,))
    assert incompatible_functions(
        parse("SELECT APPROX_PERCENTILE(price, 0.5) FROM t"),
        Dialect.DRUID,
        {"fn": "tdigest"},
    ) == ["APPROXPERCENTILE"]


def test_compatibility_requires_valid_family_params(registered_family, monkeypatch):
    def invalid_params(self, params=None):
        raise DJInvalidInputException("invalid family params")

    monkeypatch.setattr(registered_family, "__init__", invalid_params)
    monkeypatch.setattr(registered_family, "supported_dialects", (Dialect.DRUID,))
    assert incompatible_functions(
        parse("SELECT APPROX_PERCENTILE(price, 0.5) FROM t"),
        Dialect.DRUID,
        {"fn": "tdigest", "params": {"compression": -1}},
    ) == ["APPROXPERCENTILE"]


def test_compatibility_without_family_capabilities_is_unchanged(registered_family):
    assert incompatible_functions(
        parse("SELECT APPROX_PERCENTILE(price, 0.5) FROM t"),
        Dialect.DRUID,
        {"fn": "tdigest"},
    ) == ["APPROXPERCENTILE"]


def test_compatibility_without_registered_family_is_unchanged(monkeypatch):
    monkeypatch.delitem(
        FAMILY_DECOMPOSITION_REGISTRY,
        ReaggregationFunction.TDIGEST,
        raising=False,
    )
    assert incompatible_functions(
        parse("SELECT APPROX_PERCENTILE(price, 0.5) FROM t"),
        Dialect.DRUID,
        {"fn": "tdigest"},
    ) == ["APPROXPERCENTILE"]


@pytest.mark.parametrize(
    "query",
    [
        "SELECT APPROX_PERCENTILE(price, 0.5) + MIN_BY(price, quantity) FROM t",
        "SELECT MIN_BY(price, quantity) + APPROX_PERCENTILE(price, 0.5) FROM t",
    ],
)
def test_compatibility_requires_the_whole_metric_to_decompose(
    registered_family,
    monkeypatch,
    query,
):
    monkeypatch.setattr(registered_family, "supported_dialects", (Dialect.DRUID,))
    # Even if the other aggregate can execute natively in Druid, its missing
    # decomposition aborts sketch construction for the entire expression.
    monkeypatch.setattr(dj_functions.MinBy, "dialects", [Dialect.DRUID])
    spec = ReaggregateSpec(fn=ReaggregationFunction.TDIGEST)
    components, _ = MetricComponentExtractor(0)._extract_base(parse(query), spec)
    assert components == []
    assert incompatible_functions(parse(query), Dialect.DRUID, spec) == [
        "APPROXPERCENTILE",
    ]


@pytest.mark.parametrize(
    "stored",
    [
        {"fn": "unknown"},
        {"fn": "tdigest", "params": []},
        {"fn": "tdigest", "unexpected": True},
    ],
)
def test_malformed_stored_reaggregate_does_not_grant_compatibility(
    registered_family,
    monkeypatch,
    stored,
):
    monkeypatch.setattr(registered_family, "supported_dialects", (Dialect.DRUID,))
    assert incompatible_functions(
        parse("SELECT APPROX_PERCENTILE(price, 0.5) FROM t"),
        Dialect.DRUID,
        stored,
    ) == ["APPROXPERCENTILE"]


def test_distinct_raw_value_path_cannot_advertise_a_family_combiner(
    registered_family,
    monkeypatch,
):
    monkeypatch.setattr(registered_family, "supported_dialects", (Dialect.DRUID,))
    assert incompatible_functions(
        parse("SELECT APPROX_PERCENTILE(DISTINCT price, 0.5) FROM t"),
        Dialect.DRUID,
        {"fn": "tdigest"},
    ) == ["APPROXPERCENTILE"]


def test_supported_family_dialects_are_enforced_during_extraction(
    registered_family,
    monkeypatch,
):
    monkeypatch.setattr(registered_family, "supported_dialects", (Dialect.SPARK,))
    with pytest.raises(DJInvalidInputException, match="does not support dialect"):
        MetricComponentExtractor(0, dialect=Dialect.DRUID)._extract_base(
            parse("SELECT APPROX_PERCENTILE(price, 0.5) FROM t"),
            ReaggregateSpec(fn=ReaggregationFunction.TDIGEST),
        )


def test_each_aggregate_is_validated_once_during_extraction(
    registered_family,
    monkeypatch,
):
    calls = []
    monkeypatch.setattr(
        registered_family,
        "validate",
        lambda self, func: calls.append(str(func)),
    )
    MetricComponentExtractor(0)._extract_base(
        parse(
            "SELECT APPROX_PERCENTILE(price, 0.5) + APPROX_PERCENTILE(price, 0.95) FROM t",
        ),
        ReaggregateSpec(fn=ReaggregationFunction.TDIGEST),
    )
    assert len(calls) == 2


@pytest.mark.parametrize(
    "stored, expected",
    [
        (None, True),
        ({"compression": 200}, True),
        ({"compression": 100}, False),
        ({"compression": 500}, False),
    ],
)
def test_invalid_stored_component_params_are_not_reused(
    registered_family,
    monkeypatch,
    stored,
    expected,
):
    original_init = registered_family.__init__

    def bounded_init(self, params=None):
        if (params or {}).get("compression", 200) > 200:
            raise DJInvalidInputException("compression exceeds deployment limit")
        original_init(self, params)

    monkeypatch.setattr(registered_family, "__init__", bounded_init)
    components, _ = MetricComponentExtractor(0)._extract_base(
        parse("SELECT APPROX_PERCENTILE(price, 0.5) FROM t"),
        ReaggregateSpec(fn=ReaggregationFunction.TDIGEST),
    )
    assert component_params_match(components[0], stored) is expected


def test_stored_component_params_are_not_normalized_without_registered_family(
    registered_family,
    monkeypatch,
):
    """A removed family cannot establish that different stored params match."""
    (component,), _ = MetricComponentExtractor(0)._extract_base(
        parse("SELECT APPROX_PERCENTILE(price, 0.5) FROM t"),
        ReaggregateSpec(fn=ReaggregationFunction.TDIGEST),
    )
    stored = {"compression": 200}
    assert component_params_match(component, stored) is True
    monkeypatch.delitem(FAMILY_DECOMPOSITION_REGISTRY, ReaggregationFunction.TDIGEST)
    assert component_params_match(component, stored) is False
