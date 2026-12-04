"""Stage-specific aggregation contracts must preserve existing planner decisions."""

from copy import deepcopy
from dataclasses import FrozenInstanceError

import pytest

from datajunction_server.errors import DJInvalidInputException
from datajunction_server.models.decompose import (
    Aggregability,
    AggregationRule,
    MetricComponent,
)
from datajunction_server.models.reaggregate import (
    DimensionReaggregateRule,
    ReaggregationFunction,
)
from datajunction_server.sql.aggregation_capabilities import (
    AggregationCapabilities,
    combine_component_capabilities,
    resolve_metric_capabilities,
)
from datajunction_server.sql.decompose import merge_inflates
from datajunction_server.sql.parsing.backends.antlr4 import parse


def component(merge="SUM", aggregability=Aggregability.FULL):
    return MetricComponent(
        name="value",
        expression="x",
        aggregation="SUM",
        merge=merge,
        rule=AggregationRule(type=aggregability),
    )


@pytest.mark.parametrize(
    "merge, aggregability, raw_sensitive, accumulated_sensitive",
    [
        ("SUM", Aggregability.FULL, True, True),  # SUM, COUNT and AVG operands
        ("MIN", Aggregability.FULL, False, False),
        ("max", Aggregability.FULL, False, False),
        ("ANY_VALUE", Aggregability.FULL, False, True),
        ("hll_union_agg", Aggregability.FULL, False, True),
        ("nflx_tdigest_agg", Aggregability.FULL, False, True),
        ("custom_merge", Aggregability.FULL, False, True),
        (None, Aggregability.FULL, False, True),
        (None, Aggregability.LIMITED, False, False),
        (None, Aggregability.NONE, False, False),  # NONE is rejected at group level
        ("sum", Aggregability.FULL, False, True),  # legacy raw policy is case-sensitive
    ],
)
def test_duplication_policy_distinguishes_execution_stages(
    merge,
    aggregability,
    raw_sensitive,
    accumulated_sensitive,
):
    capability = AggregationCapabilities.from_component(component(merge, aggregability))
    assert capability.raw_duplication_sensitive is raw_sensitive
    assert merge_inflates(merge) is raw_sensitive
    assert capability.supports_cross_fact_window_fanout is not accumulated_sensitive


def test_capabilities_snapshot_logical_metadata_without_changing_serialization():
    value = component("nflx_tdigest_agg")
    value.merge_args = ["200.0"]
    value.rule.fixed_grain = []
    value.rule.level = ["account_id"]
    value.rule.reaggregate = DimensionReaggregateRule(
        dimension="test.snapshot",
        fn=ReaggregationFunction.LAST_VALUE,
    )
    before = value.model_dump()
    capability = AggregationCapabilities.from_component(value)
    assert value.model_dump() == before
    assert capability.requires_dimension_collapse
    assert not capability.can_collapse_extra_grain
    assert capability.can_merge
    value.merge_args.append("0.5")
    value.rule.fixed_grain.append("test.day")
    value.rule.level.clear()
    value.merge = None
    assert capability.merge_args == ("200.0",)
    assert capability.fixed_grain == ()
    assert capability.membership_grain == ("account_id",)
    with pytest.raises(FrozenInstanceError):
        setattr(capability, "merge", "SUM")
    assert deepcopy(capability) == capability


@pytest.mark.parametrize(
    "kind",
    [Aggregability.FULL, Aggregability.LIMITED, Aggregability.NONE],
)
def test_ordinary_collapse_requires_aggregatable_components(kind):
    capability = AggregationCapabilities.from_component(component(None, kind))
    assert capability.can_collapse_extra_grain is (kind != Aggregability.NONE)
    assert not capability.can_merge


def test_distinct_operators_preserve_conflicts_within_one_owner():
    value = component(None, Aggregability.LIMITED)
    before = value.model_dump()
    query = parse(
        "SELECT COUNT(DISTINCT value) + SUM(DISTINCT value) + MAX(other) FROM t",
    )
    original_sql = str(query)
    capability = resolve_metric_capabilities([value], query)["value"]
    assert capability.distinct_operators == frozenset({"COUNT", "SUM"})
    with pytest.raises(DJInvalidInputException, match="Conflicting DISTINCT operators"):
        capability.distinct_operator("value")
    assert str(query) == original_sql
    assert value.model_dump() == before


def test_distinct_operator_conflicts_are_combined_across_owners_in_one_fact():
    value = component(None, Aggregability.LIMITED)
    count = resolve_metric_capabilities([value], parse("SELECT COUNT(DISTINCT value)"))
    total = resolve_metric_capabilities([value], parse("SELECT SUM(DISTINCT value)"))
    for owners in ([count, total], [total, count]):
        combined = combine_component_capabilities(owners)
        with pytest.raises(
            DJInvalidInputException,
            match="Conflicting DISTINCT operators",
        ):
            combined["value"].distinct_operator("value")
    assert count["value"].distinct_operator("value") == "COUNT"
    assert total["value"].distinct_operator("value") == "SUM"


def test_direct_helper_distinct_fallback():
    value = component(None, Aggregability.LIMITED)
    assert (
        AggregationCapabilities.from_component(value).distinct_operator("value")
        == "SUM"
    )
    value.aggregation = None
    assert (
        AggregationCapabilities.from_component(value).distinct_operator("value")
        == "COUNT"
    )
