"""Configured consumers preserve the planner's branch-local default filters."""

import pytest

from datajunction_server.models.deployment import CubeSpec, MetricSpec
from datajunction_server.models.filter_requirements import FilterRequirement
from datajunction_server.semantic_fingerprints.v2 import compare_components
from tests.internal.deployment.fingerprints_v2_configured_cube_required_filter_test import (
    evaluate,
    specs,
)


def combined_specs(topology, defaults=("US", "CA"), field="required_filters"):
    nodes = specs()
    nodes["ns.count"] = MetricSpec(
        name="ns.count",
        query="SELECT COUNT(*) FROM ns.fact",
    )
    for name, country in zip(("ns.total", "ns.count"), defaults):
        nodes[name].required_filters = []
        setattr(
            nodes[name],
            field,
            [
                FilterRequirement(
                    dimension=["ns.country.name"],
                    default=f"ns.country.name = '{country}'" if country else None,
                ),
            ],
        )

    if topology == "cube":
        nodes["ns.by_country"].metrics = ["ns.total", "ns.count"]
        consumer = "ns.by_country"
    else:
        numerator = "ns.total"
        if topology == "nested":
            nodes["ns.intermediate"] = MetricSpec(
                name="ns.intermediate",
                query="SELECT ns.total / 2",
            )
            numerator = "ns.intermediate"
        nodes["ns.ratio"] = MetricSpec(
            name="ns.ratio",
            query=f"SELECT {numerator} / NULLIF(ns.count, 0)",
        )
        nodes["ns.by_country"].metrics = ["ns.ratio"]
        consumer = "ns.ratio"
    return nodes, consumer


@pytest.mark.parametrize("topology", ["cube", "derived", "nested"])
@pytest.mark.parametrize("field", ["required_filters", "recommended_filters"])
def test_different_defaults_across_metric_inputs_are_comparable(topology, field):
    nodes, consumer = combined_specs(topology, field=field)

    graph = evaluate(nodes)

    for name in (consumer, "ns.by_country"):
        result = graph.nodes[name].full
        assert result.digest
        assert compare_components(result, result) == "unchanged"
    assert graph.nodes["ns.total"].full.digest
    assert graph.nodes["ns.count"].full.digest


@pytest.mark.parametrize("topology", ["cube", "derived", "nested"])
def test_matching_defaults_across_metric_inputs_are_comparable(topology):
    nodes, consumer = combined_specs(topology, defaults=("US", "US"))

    graph = evaluate(nodes)

    for name in (consumer, "ns.by_country"):
        result = graph.nodes[name].full
        assert result.digest
        assert compare_components(result, result) == "unchanged"


@pytest.mark.parametrize("topology", ["cube", "derived", "nested"])
def test_explicit_cube_filter_overrides_conflicting_input_defaults(topology):
    nodes, _ = combined_specs(topology)
    nodes["ns.by_country"].filters = ["ns.country.name = 'GB'"]
    before = evaluate(nodes)

    nodes["ns.count"].required_filters[0] = FilterRequirement(
        dimension=["ns.country.name"],
        default="ns.country.name = 'FR'",
    )
    after = evaluate(nodes)

    assert before.nodes["ns.by_country"].full.digest
    assert (
        compare_components(
            before.nodes["ns.by_country"].full,
            after.nodes["ns.by_country"].full,
        )
        == "unchanged"
    )


@pytest.mark.parametrize("topology", ["cube", "derived", "nested"])
@pytest.mark.parametrize("reverse_order", [False, True])
@pytest.mark.parametrize("field", ["required_filters", "recommended_filters"])
def test_moving_default_between_siblings_changes_the_consumer(
    topology,
    reverse_order,
    field,
):
    nodes, consumer = combined_specs(topology, defaults=("US", None), field=field)
    setattr(nodes["ns.count"], field, [])
    if reverse_order:
        nodes = dict(reversed(nodes.items()))
    before = evaluate(nodes)

    setattr(nodes["ns.count"], field, getattr(nodes["ns.total"], field))
    setattr(nodes["ns.total"], field, [])
    after = evaluate(nodes)

    for name in (consumer, "ns.by_country"):
        assert before.nodes[name].full.digest
        assert (
            compare_components(before.nodes[name].full, after.nodes[name].full)
            == "changed"
        )


def test_derived_default_overrides_input_defaults():
    nodes, consumer = combined_specs("derived", defaults=("US", None))
    nodes[consumer].required_filters = [
        FilterRequirement(
            dimension=["ns.country.name"],
            default="ns.country.name = 'CA'",
        ),
    ]

    before = evaluate(nodes)
    nodes["ns.total"].required_filters[0] = FilterRequirement(
        dimension=["ns.country.name"],
        default="ns.country.name = 'FR'",
    )
    after = evaluate(nodes)

    for name in (consumer, "ns.by_country"):
        assert before.nodes[name].full.digest
        assert (
            compare_components(before.nodes[name].full, after.nodes[name].full)
            == "unchanged"
        )
    assert (
        compare_components(before.nodes["ns.total"].full, after.nodes["ns.total"].full)
        == "changed"
    )


@pytest.mark.parametrize("topology", ["cube", "derived", "nested"])
def test_explicit_cube_filter_only_suppresses_matching_branch_defaults(topology):
    nodes, _ = combined_specs(topology)
    for name, value in (("ns.total", 1), ("ns.count", 2)):
        nodes[name].required_filters.append(
            FilterRequirement(
                dimension=["ns.country.id"],
                default=f"ns.country.id = {value}",
            ),
        )
    nodes["ns.by_country"].filters = ["ns.country.name = 'GB'"]

    before = evaluate(nodes)
    nodes["ns.count"].required_filters[-1] = FilterRequirement(
        dimension=["ns.country.id"],
        default="ns.country.id = 4",
    )
    after = evaluate(nodes)
    assert before.nodes["ns.by_country"].full.digest
    assert (
        compare_components(
            before.nodes["ns.by_country"].full,
            after.nodes["ns.by_country"].full,
        )
        == "changed"
    )

    nodes["ns.by_country"].filters.append("ns.country.id = 3")
    before = evaluate(nodes)
    nodes["ns.count"].required_filters[-1] = FilterRequirement(
        dimension=["ns.country.id"],
        default="ns.country.id = 5",
    )
    after = evaluate(nodes)
    assert before.nodes["ns.by_country"].full.digest
    assert (
        compare_components(
            before.nodes["ns.by_country"].full,
            after.nodes["ns.by_country"].full,
        )
        == "unchanged"
    )


@pytest.mark.parametrize("field", ["required_filters", "recommended_filters"])
def test_conflicting_defaults_within_one_metric_are_indeterminate(field):
    nodes, _ = combined_specs("cube", field=field)
    getattr(nodes["ns.total"], field).append(
        FilterRequirement(
            dimension=["ns.country.name"],
            default="ns.country.name = 'FR'",
        ),
    )
    graph = evaluate(nodes)
    for name in ("ns.total", "ns.by_country"):
        result = graph.nodes[name].full
        assert result.digest is None
        assert compare_components(result, result) == "indeterminate"


def test_direct_and_derived_requests_keep_distinct_scopes():
    nodes, consumer = combined_specs("derived", defaults=("US", None))
    nodes["ns.count"].required_filters = []
    nodes[consumer].required_filters = [
        FilterRequirement(
            dimension=["ns.country.name"],
            default="ns.country.name = 'CA'",
        ),
    ]
    nodes["ns.by_country"].metrics.append("ns.total")
    nodes["ns.only_ratio"] = CubeSpec(name="ns.only_ratio", metrics=[consumer])
    before = evaluate(nodes)
    nodes["ns.total"].required_filters[0] = FilterRequirement(
        dimension=["ns.country.name"],
        default="ns.country.name = 'FR'",
    )
    after = evaluate(nodes)

    assert before.nodes["ns.by_country"].full.digest
    assert before.nodes["ns.only_ratio"].full.digest
    assert (
        compare_components(
            before.nodes["ns.by_country"].full,
            after.nodes["ns.by_country"].full,
        )
        == "changed"
    )
    assert (
        compare_components(
            before.nodes["ns.only_ratio"].full,
            after.nodes["ns.only_ratio"].full,
        )
        == "unchanged"
    )


@pytest.mark.parametrize("topology", ["cube", "derived", "nested"])
def test_combined_metrics_allow_required_filters_without_query_time_values(topology):
    nodes, consumer = combined_specs(topology, defaults=(None, None))

    graph = evaluate(nodes)

    assert graph.nodes[consumer].full.digest
    assert graph.nodes["ns.by_country"].full.digest
