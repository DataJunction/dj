"""Configured metric and cube hashes ignore logical node names."""

import copy

import pytest

from datajunction_server.models.deployment import (
    DimensionJoinLinkSpec,
    MetricSpec,
)
from datajunction_server.models.filter_requirements import FilterRequirement
from datajunction_server.semantic_fingerprints.v2 import compare_components
from tests.internal.deployment.configured_fingerprint_specs import (
    configured_graph_specs,
)
from tests.internal.deployment.fingerprints_v2_configured_test import (
    compare,
    evaluate,
)


def _assert_result(before, after, expected, *nodes):
    for name in nodes:
        assert compare(before, after, name) == expected


def _contextual_input_specs():
    specs = configured_graph_specs()
    specs.update(
        {
            name: MetricSpec(
                name=name,
                query=f"SELECT SUM(amount){adjustment} FROM ns.fact",
                required_filters=[
                    FilterRequirement(
                        dimension=["ns.country.name"],
                        default="ns.country.name = 'US'",
                    ),
                ],
            )
            for name, adjustment in (("ns.first", ""), ("ns.second", " + 1"))
        },
    )
    return specs


def _derived_metric_specs(base="ns.base", ratio="ns.ratio", factor=100):
    specs = configured_graph_specs()
    specs[base], specs[ratio] = (
        MetricSpec(name=base, query="SELECT SUM(amount) FROM ns.fact"),
        MetricSpec(name=ratio, query=f"SELECT {base} * {factor} AS ratio"),
    )
    specs["ns.by_country"].metrics = [ratio]
    return specs


def _contextual_intermediate_specs(swapped=False):
    specs = _contextual_input_specs()
    first, second = "ns.first - ns.second", "ns.first + ns.second"
    if swapped:
        first, second = second, first
    specs.update(
        {
            name: MetricSpec(name=name, query=f"SELECT {formula} AS value")
            for name, formula in (
                ("ns.diff_a", first),
                ("ns.diff_b", second),
                ("ns.final", "ns.diff_a - ns.diff_b"),
            )
        },
    )
    specs["ns.by_country"].metrics = ["ns.final"]
    return specs


def test_renamed_dimension_keeps_configured_metric_and_cube_fingerprints():
    before_specs = configured_graph_specs()
    before = evaluate(before_specs)

    after_specs = copy.deepcopy(before_specs)
    country = after_specs.pop("ns.country")
    after_specs["ns.nation"] = country.model_copy(
        update={"name": "ns.nation", "query": "SELECT id, name FROM ns.lookup"},
    )
    after_specs["ns.fact"].dimension_links = [
        DimensionJoinLinkSpec(
            dimension_node="ns.nation",
            join_on="ns.fact.country_id = ns.nation.id",
        ),
    ]
    after_specs["ns.by_country"].dimensions = ["ns.nation.name"]

    after = evaluate(after_specs)

    _assert_result(before, after, "unchanged", "ns.total", "ns.by_country")
    provider_specs = copy.deepcopy(before_specs)
    provider_specs["ns.by_country"].dimensions = ["ns.region.name"]
    provider_specs["ns.fact"].dimension_links = [
        DimensionJoinLinkSpec(
            dimension_node="ns.region",
            join_on="ns.fact.region_id = ns.region.id",
        ),
    ]
    _assert_result(before, evaluate(provider_specs), "changed", "ns.by_country")


def test_renamed_derived_metric_and_input_keep_configured_fingerprints():
    before = evaluate(_derived_metric_specs())
    after = evaluate(_derived_metric_specs("ns.renamed_base", "ns.renamed_ratio"))

    assert (
        compare_components(
            before.nodes["ns.ratio"].full,
            after.nodes["ns.renamed_ratio"].full,
        )
        == "unchanged"
    )
    _assert_result(before, after, "unchanged", "ns.by_country")

    changed = evaluate(
        _derived_metric_specs("ns.renamed_base", "ns.renamed_ratio", factor=200),
    )
    _assert_result(after, changed, "changed", "ns.renamed_ratio", "ns.by_country")


@pytest.mark.parametrize("change", ["derived_input_order", "filter_defaults"])
def test_contextual_input_changes_propagate_to_metric_and_cube(change):
    before_specs = _contextual_input_specs()
    before_specs["ns.delta"] = MetricSpec(
        name="ns.delta",
        query="SELECT ns.first - ns.second AS delta",
    )
    before_specs["ns.by_country"].metrics = ["ns.delta"]
    before = evaluate(before_specs)

    after_specs = copy.deepcopy(before_specs)
    if change == "derived_input_order":
        after_specs["ns.delta"].query = "SELECT ns.second - ns.first AS delta"
    else:
        for name, default in {
            "ns.first": "ns.country.name = 'CA'",
            "ns.second": "ns.country.name = 'CA'",
        }.items():
            requirement = after_specs[name].required_filters[0]
            after_specs[name].required_filters = [
                requirement.model_copy(update={"default": default}),
            ]
    after = evaluate(after_specs)

    _assert_result(before, after, "changed", "ns.delta", "ns.by_country")


def test_swapping_contextual_intermediate_formulas_changes_metric_and_cube():
    before = evaluate(_contextual_intermediate_specs())
    after = evaluate(_contextual_intermediate_specs(swapped=True))

    _assert_result(before, after, "changed", "ns.final", "ns.by_country")
