"""
Unit tests for frozen-measure derivation. Exercises both the per-metric path used
by direct node creation and the batched path used by the deployment orchestrator.
"""

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

import datajunction_server.sql.parsing.types as ct
from datajunction_server.database.column import Column
from datajunction_server.database.measure import FrozenMeasure
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.database.user import OAuthProvider, User
from datajunction_server.errors import DJInvalidInputException
from datajunction_server.internal.nodes import (
    _derive_frozen_measures_impl,
    _new_frozen_measure,
    _raise_if_frozen_measure_conflicts,
    derive_frozen_measures_bulk,
)
from datajunction_server.models.decompose import (
    Aggregability,
    AggregationRule,
    MetricComponent,
)
from datajunction_server.models.dialect import Dialect
from datajunction_server.models.node import NodeStatus
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.reaggregate import ReaggregationFunction
from datajunction_server.sql import functions as dj_functions
from datajunction_server.sql.decompose import (
    FAMILY_DECOMPOSITION_REGISTRY,
    AggDecomposition,
    ComponentDef,
    MetricComponentExtractor,
    decomposes_family,
    make_func,
)


@pytest_asyncio.fixture
async def user(session: AsyncSession) -> User:
    u = User(username="derive_fm_test_user", oauth_provider=OAuthProvider.BASIC)
    session.add(u)
    await session.commit()
    return u


async def _make_source(
    session: AsyncSession,
    user: User,
    name: str,
    columns: list[Column],
) -> Node:
    node = Node(
        name=name,
        type=NodeType.SOURCE,
        current_version="v1.0",
        created_by_id=user.id,
    )
    rev = NodeRevision(
        node=node,
        name=name,
        type=NodeType.SOURCE,
        version="v1.0",
        query=None,
        status=NodeStatus.VALID,
        columns=columns,
        created_by_id=user.id,
    )
    session.add_all([node, rev])
    await session.commit()
    return node


async def _make_metric(
    session: AsyncSession,
    user: User,
    name: str,
    query: str,
    parents: list[Node],
    reaggregate: dict[str, object] | None = None,
    fixed_grain: list[str] | None = None,
) -> Node:
    node = Node(
        name=name,
        type=NodeType.METRIC,
        current_version="v1.0",
        created_by_id=user.id,
    )
    rev = NodeRevision(
        node=node,
        name=name,
        type=NodeType.METRIC,
        version="v1.0",
        query=query,
        reaggregate=reaggregate,
        fixed_grain=fixed_grain,
        status=NodeStatus.VALID,
        parents=parents,
        created_by_id=user.id,
    )
    session.add_all([node, rev])
    await session.commit()
    return node


@pytest.mark.asyncio
async def test_empty_list_is_noop(session: AsyncSession):
    """An empty input returns immediately without touching the session."""
    before = (await session.execute(select(FrozenMeasure))).scalars().all()
    await derive_frozen_measures_bulk(session, [])
    after = (await session.execute(select(FrozenMeasure))).scalars().all()
    assert len(after) == len(before)


@pytest.mark.asyncio
async def test_base_metric_populates_derived_expression_and_measure(
    session: AsyncSession,
    user: User,
):
    """Single base metric → one FrozenMeasure keyed on its aggregation, plus
    a derived_expression on the metric revision."""
    src = await _make_source(
        session,
        user,
        "src",
        [Column(name="amount", type=ct.DoubleType(), order=0)],
    )
    metric = await _make_metric(
        session,
        user,
        "m.total_amount",
        "SELECT SUM(amount) FROM src",
        [src],
    )
    await session.refresh(metric, ["current"])
    await derive_frozen_measures_bulk(session, [metric.current.id])
    await session.commit()

    await session.refresh(metric.current, ["frozen_measures"])
    assert metric.current.derived_expression is not None
    assert len(metric.current.frozen_measures) >= 1
    assert any(fm.aggregation == "SUM" for fm in metric.current.frozen_measures)


@pytest.mark.asyncio
@pytest.mark.parametrize("bulk", [False, True])
@pytest.mark.parametrize("dialect", [Dialect.SPARK, Dialect.TRINO, Dialect.DRUID])
async def test_legacy_explicit_default_frozen_measure_is_reused(
    session: AsyncSession,
    user: User,
    bulk: bool,
    dialect: Dialect,
):
    """An old explicit default row remains reusable after family normalization."""

    @decomposes_family(
        ReaggregationFunction.TDIGEST,
        aggregate_functions=(dj_functions.ApproxPercentile,),
    )
    class Digest(AggDecomposition):
        supported_dialects = (dialect,)

        def __init__(self, params=None):
            super().__init__(params)
            compression = int(self.params.get("compression", 200))
            self.params = {} if compression == 200 else {"compression": compression}

        @property
        def components(self):
            return [
                ComponentDef(
                    "_sketch",
                    f"build_sketch({{}}, {self.params.get('compression', 200)})",
                    "merge_sketch",
                ),
            ]

        def combine(self, components, func, dialect=None):
            assert dialect in self.supported_dialects
            return make_func("read_sketch", components[0].name)

    try:
        source = await _make_source(
            session,
            user,
            f"src_legacy_sketch_{bulk}",
            [Column(name="latency", type=ct.DoubleType(), order=0)],
        )
        await session.refresh(source, ["current"])
        metric = await _make_metric(
            session,
            user,
            f"m.legacy_sketch_{bulk}",
            f"SELECT APPROX_PERCENTILE(latency, 0.95) FROM src_legacy_sketch_{bulk}",
            [source],
            reaggregate={"fn": "tdigest"},
        )
        await session.refresh(metric, ["current"])
        components, _ = await MetricComponentExtractor(metric.current.id).extract(
            session,
        )
        legacy = _new_frozen_measure(components[0], source.current.id)
        legacy.params = {"compression": 200}
        session.add(legacy)
        await session.flush()

        if bulk:
            await derive_frozen_measures_bulk(session, [metric.current.id])
        else:
            await _derive_frozen_measures_impl(metric.current.id, session)
        await session.commit()

        await session.refresh(metric.current, ["frozen_measures"])
        assert [fm.id for fm in metric.current.frozen_measures] == [legacy.id]
        assert legacy.params == {"compression": 200}
    finally:
        FAMILY_DECOMPOSITION_REGISTRY.pop(ReaggregationFunction.TDIGEST, None)


@pytest.mark.asyncio
async def test_frozen_measure_name_collision_allows_reaggregate_only_difference(
    session: AsyncSession,
    user: User,
):
    """Metric-level reaggregate metadata does not change measure identity."""
    src = await _make_source(
        session,
        user,
        "src_reaggregate_collision",
        [Column(name="semi_amount", type=ct.DoubleType(), order=0)],
    )
    reaggregate = await _make_metric(
        session,
        user,
        "m.semi_amount_eod",
        "SELECT SUM(semi_amount) FROM src_reaggregate_collision",
        [src],
        reaggregate={
            "rules": [
                {
                    "dimension": "default.date_dim.date",
                    "fn": "last_value",
                },
            ],
        },
    )
    additive = await _make_metric(
        session,
        user,
        "m.semi_amount_total",
        "SELECT SUM(semi_amount) FROM src_reaggregate_collision",
        [src],
    )
    await session.refresh(reaggregate, ["current"])
    await session.refresh(additive, ["current"])

    await derive_frozen_measures_bulk(session, [additive.current.id])
    await session.commit()

    await session.refresh(additive.current, ["frozen_measures"])
    assert all(fm.rule.reaggregate is None for fm in additive.current.frozen_measures)

    await derive_frozen_measures_bulk(session, [reaggregate.current.id])
    await session.commit()
    await session.refresh(reaggregate.current, ["frozen_measures"])

    assert {fm.name for fm in additive.current.frozen_measures} == {
        fm.name for fm in reaggregate.current.frozen_measures
    }


@pytest.mark.asyncio
async def test_reaggregate_rule_is_not_persisted_on_shared_frozen_measure(
    session: AsyncSession,
    user: User,
):
    """FrozenMeasure.rule stays metric-independent even for semi-additive metrics."""
    src = await _make_source(
        session,
        user,
        "src_reaggregate_storage",
        [Column(name="semi_amount", type=ct.DoubleType(), order=0)],
    )
    reaggregate = await _make_metric(
        session,
        user,
        "m.semi_amount_snapshot",
        "SELECT SUM(semi_amount) FROM src_reaggregate_storage",
        [src],
        reaggregate={
            "rules": [
                {
                    "dimension": "default.date_dim.date",
                    "fn": "last_value",
                },
            ],
        },
    )
    await session.refresh(reaggregate, ["current"])

    await derive_frozen_measures_bulk(session, [reaggregate.current.id])
    await session.commit()

    await session.refresh(reaggregate.current, ["frozen_measures"])
    assert all(
        fm.rule.reaggregate is None for fm in reaggregate.current.frozen_measures
    )


@pytest.mark.asyncio
async def test_direct_derivation_does_not_persist_reaggregate_rule(
    session: AsyncSession,
    user: User,
):
    """Direct metric creation persists only metric-independent measure rules."""
    src = await _make_source(
        session,
        user,
        "src_direct_reaggregate_storage",
        [Column(name="balance", type=ct.DoubleType(), order=0)],
    )
    metric = await _make_metric(
        session,
        user,
        "m.current_balance",
        "SELECT SUM(balance) FROM src_direct_reaggregate_storage",
        [src],
        reaggregate={
            "rules": [
                {
                    "dimension": "default.date_dim.date",
                    "fn": "last_value",
                },
            ],
        },
    )
    await session.refresh(metric, ["current"])

    frozen_measures = await _derive_frozen_measures_impl(metric.current.id, session)
    await session.commit()

    assert metric.current.reaggregate is not None
    assert frozen_measures
    assert all(fm.rule.reaggregate is None for fm in frozen_measures)


async def test_fixed_grain_is_not_persisted_on_shared_frozen_measure(
    session: AsyncSession,
    user: User,
):
    """A shared FrozenMeasure.rule must not depend on which metric created it.

    The fixed-grain metric is derived FIRST here: if the declaration were
    persisted, the ordinary metric would later reuse a measure whose stored rule
    claims a global grain, because identity comparison ignores the field.
    """
    src = await _make_source(
        session,
        user,
        "src_fixed_grain_storage",
        [Column(name="fg_amount", type=ct.DoubleType(), order=0)],
    )
    global_grain = await _make_metric(
        session,
        user,
        "m.fg_amount_global",
        "SELECT SUM(fg_amount) FROM src_fixed_grain_storage",
        [src],
        fixed_grain=[],
    )
    ordinary = await _make_metric(
        session,
        user,
        "m.fg_amount_total",
        "SELECT SUM(fg_amount) FROM src_fixed_grain_storage",
        [src],
    )
    await session.refresh(global_grain, ["current"])
    await session.refresh(ordinary, ["current"])

    await derive_frozen_measures_bulk(session, [global_grain.current.id])
    await session.commit()
    await session.refresh(global_grain.current, ["frozen_measures"])

    assert global_grain.current.frozen_measures
    assert all(
        fm.rule.fixed_grain is None for fm in global_grain.current.frozen_measures
    )

    await derive_frozen_measures_bulk(session, [ordinary.current.id])
    await session.commit()
    await session.refresh(ordinary.current, ["frozen_measures"])

    assert {fm.name for fm in ordinary.current.frozen_measures} == {
        fm.name for fm in global_grain.current.frozen_measures
    }
    assert all(fm.rule.fixed_grain is None for fm in ordinary.current.frozen_measures)


@pytest.mark.asyncio
async def test_singular_path_also_strips_metric_level_rule_fields(
    session: AsyncSession,
    user: User,
):
    """The singular path must strip the same fields as the bulk path.

    The two build `FrozenMeasure` at separate call sites; fixing only the bulk
    one leaves the create/update path persisting a metric-level declaration onto
    a measure other metrics go on to share.
    """
    src = await _make_source(
        session,
        user,
        "src_singular_strip",
        [Column(name="sing_amount", type=ct.DoubleType(), order=0)],
    )
    declared = await _make_metric(
        session,
        user,
        "m.sing_amount_global",
        "SELECT SUM(sing_amount) FROM src_singular_strip",
        [src],
        fixed_grain=[],
        reaggregate={
            "rules": [{"dimension": "default.date_dim.date", "fn": "last_value"}],
        },
    )
    await session.refresh(declared, ["current"])

    frozen = await _derive_frozen_measures_impl(declared.current.id, session)
    await session.commit()

    assert frozen
    assert all(fm.rule.fixed_grain is None for fm in frozen)
    assert all(fm.rule.reaggregate is None for fm in frozen)


def test_frozen_measure_conflict_rejects_different_measure_identity():
    """FrozenMeasure name collisions fail when the metric-independent rule differs."""
    frozen_measure = FrozenMeasure(
        name="amount_sum",
        upstream_revision_id=1,
        expression="amount",
        aggregation="SUM",
        rule=AggregationRule(type=Aggregability.FULL),
    )
    measure = MetricComponent(
        name="amount_sum",
        expression="discounted_amount",
        aggregation="SUM",
        rule=AggregationRule(type=Aggregability.FULL),
    )

    with pytest.raises(DJInvalidInputException, match="already exists"):
        _raise_if_frozen_measure_conflicts(frozen_measure, measure)


def test_frozen_measure_reuse_allows_legacy_count_spelling():
    """
    A count frozen as `COUNT(amount)` (COVAR/CORR before they used `COUNT`)
    matches `COUNT` over `amount`, so those metrics can be saved again.
    """
    legacy = FrozenMeasure(
        name="amount_count",
        upstream_revision_id=1,
        expression="amount",
        aggregation="COUNT(amount)",
        rule=AggregationRule(type=Aggregability.FULL),
    )
    measure = MetricComponent(
        name="amount_count",
        expression="amount",
        aggregation="COUNT",
        rule=AggregationRule(type=Aggregability.FULL),
    )
    _raise_if_frozen_measure_conflicts(legacy, measure)

    # Another expression inside the brackets is still a different measure.
    other = FrozenMeasure(
        name="amount_count",
        upstream_revision_id=1,
        expression="amount",
        aggregation="COUNT(qty)",
        rule=AggregationRule(type=Aggregability.FULL),
    )
    with pytest.raises(DJInvalidInputException, match="already exists"):
        _raise_if_frozen_measure_conflicts(other, measure)


def test_frozen_measure_conflict_rejects_different_tuning_params():
    """
    A name collision fails when only the sketch tuning parameters differ.

    Component names are hashed from the expression and its source, not from
    params, so a p95 at compression=200 and one at compression=1000 over the
    same column collide on name. Without this the second metric would silently
    bind the frozen measure -- and the materialized sketch -- built at the
    first one's accuracy.
    """
    frozen_measure = FrozenMeasure(
        name="latency_tdigest",
        upstream_revision_id=1,
        expression="latency_ms",
        aggregation="TDIGEST_AGG",
        params={"compression": 200},
        rule=AggregationRule(type=Aggregability.FULL),
    )
    measure = MetricComponent(
        name="latency_tdigest",
        expression="latency_ms",
        aggregation="TDIGEST_AGG",
        params={"compression": 1000},
        rule=AggregationRule(type=Aggregability.FULL),
    )

    with pytest.raises(DJInvalidInputException, match="tuning parameters"):
        _raise_if_frozen_measure_conflicts(frozen_measure, measure)


def test_frozen_measure_reuse_allows_matching_params():
    """
    Identical params are reusable, and absent-vs-empty is not a difference.

    Almost every measure has no params at all; a stored ``None`` meeting a
    freshly-extracted ``{}`` must not read as a conflict and start rejecting
    ordinary metrics.
    """
    frozen_measure = FrozenMeasure(
        name="latency_tdigest",
        upstream_revision_id=1,
        expression="latency_ms",
        aggregation="TDIGEST_AGG",
        params={"compression": 200},
        rule=AggregationRule(type=Aggregability.FULL),
    )
    measure = MetricComponent(
        name="latency_tdigest",
        expression="latency_ms",
        aggregation="TDIGEST_AGG",
        params={"compression": 200},
        rule=AggregationRule(type=Aggregability.FULL),
    )
    _raise_if_frozen_measure_conflicts(frozen_measure, measure)

    unparameterized = FrozenMeasure(
        name="amount_sum",
        upstream_revision_id=1,
        expression="amount",
        aggregation="SUM",
        params=None,
        rule=AggregationRule(type=Aggregability.FULL),
    )
    empty_params = MetricComponent(
        name="amount_sum",
        expression="amount",
        aggregation="SUM",
        params={},
        rule=AggregationRule(type=Aggregability.FULL),
    )
    _raise_if_frozen_measure_conflicts(unparameterized, empty_params)


@pytest.mark.asyncio
async def test_derived_metric_expands_parent_cache(
    session: AsyncSession,
    user: User,
):
    """A derived metric deployed on its own (parent metric pre-existing)
    exercises the first-loop cache expansion that walks from the deployed
    revision into its metric parents and their grandparent sources — the
    lines that populate parent_map entries for parent metrics and seed
    nodes_cache with the grandparent sources."""
    src = await _make_source(
        session,
        user,
        "src2",
        [Column(name="amount", type=ct.DoubleType(), order=0)],
    )
    base = await _make_metric(
        session,
        user,
        "m.base_total",
        "SELECT SUM(amount) FROM src2",
        [src],
    )
    derived = await _make_metric(
        session,
        user,
        "m.derived_double",
        "SELECT m.base_total * 2",
        [base],
    )
    await session.refresh(base, ["current"])
    await session.refresh(derived, ["current"])
    # Pre-derive the base so the derived metric's extract can resolve it.
    await derive_frozen_measures_bulk(session, [base.current.id])
    # Now derive the derived metric in isolation — its parent chain must be
    # reconstructed from the eager load + cache-build loop.
    await derive_frozen_measures_bulk(session, [derived.current.id])
    await session.commit()

    await session.refresh(derived.current, ["frozen_measures"])
    assert derived.current.derived_expression is not None
    # The derived metric inherits its base's components.
    assert len(derived.current.frozen_measures) >= 1


@pytest.mark.asyncio
async def test_deep_derived_chain_resolves(
    session: AsyncSession,
    user: User,
):
    """A 3-level derived metric chain (C derived from B derived from A
    derived from source S). The deployed metric C's parents are fully
    resolved through the 2-level eager load plus SQLAlchemy's session
    identity map (which already has A cached from the earlier bulk
    derive). Confirms depth-3 derivation works end-to-end."""
    src = await _make_source(
        session,
        user,
        "src3",
        [Column(name="amount", type=ct.DoubleType(), order=0)],
    )
    a = await _make_metric(
        session,
        user,
        "m.a_total",
        "SELECT SUM(amount) FROM src3",
        [src],
    )
    b = await _make_metric(session, user, "m.b_scaled", "SELECT m.a_total * 2", [a])
    c = await _make_metric(session, user, "m.c_offset", "SELECT m.b_scaled + 1", [b])
    await session.refresh(a, ["current"])
    await session.refresh(b, ["current"])
    await session.refresh(c, ["current"])
    # Derive A and B first so the chain has resolved measures for C's extractor.
    await derive_frozen_measures_bulk(session, [a.current.id])
    await derive_frozen_measures_bulk(session, [b.current.id])
    # Deriving C on its own must iteratively expand the parent chain.
    await derive_frozen_measures_bulk(session, [c.current.id])
    await session.commit()

    await session.refresh(c.current, ["frozen_measures"])
    assert c.current.derived_expression is not None
    assert len(c.current.frozen_measures) >= 1


@pytest.mark.asyncio
async def test_distinct_aggregation_component_is_skipped(
    session: AsyncSession,
    user: User,
):
    """``MetricComponentExtractor`` emits ``aggregation=None`` for DISTINCT
    aggregations because they can't be pre-aggregated (see
    ``sql/decompose.py``). The link/create loop must not create a
    FrozenMeasure row in that case — it should ``continue`` past the
    component. This test deploys a ``COUNT(DISTINCT ...)`` metric and
    confirms derivation completes without crashing and without creating
    rogue rows for the distinct component."""
    src = await _make_source(
        session,
        user,
        "src_distinct",
        [Column(name="user_id", type=ct.IntegerType(), order=0)],
    )
    metric = await _make_metric(
        session,
        user,
        "m.unique_users",
        "SELECT COUNT(DISTINCT user_id) FROM src_distinct",
        [src],
    )
    await session.refresh(metric, ["current"])
    before_ids = {
        fm.id for fm in (await session.execute(select(FrozenMeasure))).scalars().all()
    }

    await derive_frozen_measures_bulk(session, [metric.current.id])
    await session.commit()

    after = (await session.execute(select(FrozenMeasure))).scalars().all()
    new_fms = [fm for fm in after if fm.id not in before_ids]
    # Every new FrozenMeasure row must have an aggregation set — the
    # DISTINCT component should have hit the `continue` path.
    assert all(fm.aggregation for fm in new_fms), (
        f"non-aggregation FrozenMeasure leaked through: "
        f"{[(fm.name, fm.aggregation) for fm in new_fms if not fm.aggregation]}"
    )
    # Derivation still completed for the metric itself.
    assert metric.current.derived_expression is not None


@pytest.mark.asyncio
async def test_two_metrics_in_one_batch_both_get_measures(
    session: AsyncSession,
    user: User,
):
    """Batch derivation of multiple metrics in a single call wires each
    metric's FrozenMeasure links independently — both get populated, and
    the batch-fetch/link logic iterates each (rev, measures) pair."""
    src = await _make_source(
        session,
        user,
        "src4",
        [
            Column(name="amount", type=ct.DoubleType(), order=0),
            Column(name="cost", type=ct.DoubleType(), order=1),
        ],
    )
    m1 = await _make_metric(
        session,
        user,
        "m.sum_a",
        "SELECT SUM(amount) FROM src4",
        [src],
    )
    m2 = await _make_metric(
        session,
        user,
        "m.sum_c",
        "SELECT SUM(cost) FROM src4",
        [src],
    )
    await session.refresh(m1, ["current"])
    await session.refresh(m2, ["current"])

    await derive_frozen_measures_bulk(session, [m1.current.id, m2.current.id])
    await session.commit()

    await session.refresh(m1.current, ["frozen_measures"])
    await session.refresh(m2.current, ["frozen_measures"])
    assert m1.current.derived_expression is not None
    assert m2.current.derived_expression is not None
    assert len(m1.current.frozen_measures) >= 1
    assert len(m2.current.frozen_measures) >= 1
