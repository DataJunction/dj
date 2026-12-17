"""Unsupported relational readers cannot change their providers' fingerprints."""

import copy

import pytest

from datajunction_server.models.deployment import (
    DimensionSpec,
    MetricSpec,
    TransformSpec,
)
from datajunction_server.models.filter_requirements import FilterRequirement
from datajunction_server.models.node import NodeMode
from datajunction_server.naming import amenable_name
from datajunction_server.semantic_fingerprints.v2 import compare_components
from tests.internal.deployment.fingerprints_v2_configured_cube_required_filter_test import (
    evaluate,
    specs,
)


def _configured_specs(context, derived):
    nodes = specs()
    metric = nodes["ns.total"]
    if context == "grain":
        metric.fixed_grain = ["ns.country.name"]
    else:
        metric.required_filters = [
            FilterRequirement(
                dimension=["ns.country.name"],
                default="ns.country.name = 'US'",
            ),
        ]
    if derived:
        nodes["ns.derived"] = MetricSpec(
            name="ns.derived",
            query="SELECT ns.total / 2",
        )
        nodes["ns.by_country"].metrics = ["ns.derived"]
    return nodes


@pytest.mark.parametrize("reader_type", [TransformSpec, DimensionSpec])
@pytest.mark.parametrize("mode", [NodeMode.DRAFT, NodeMode.PUBLISHED])
@pytest.mark.parametrize("derived", [False, True], ids=["base", "derived"])
@pytest.mark.parametrize("context", ["grain", "default"])
def test_adding_or_removing_metric_readers_preserves_provider_fingerprints(
    reader_type,
    mode,
    derived,
    context,
):
    nodes = _configured_specs(context, derived)
    before = evaluate(nodes)
    with_reader = copy.deepcopy(nodes)
    target = "ns.derived" if derived else "ns.total"
    with_reader["ns.reader"] = reader_type(
        name="ns.reader",
        query=f"SELECT {amenable_name(target)} FROM {target}",
        mode=mode,
    )
    with_reader["ns.fact"].description = "Metadata-only edit"
    after = evaluate(with_reader)

    for name in ("ns.total", "ns.by_country", target):
        assert before.nodes[name].full.digest is not None
        assert compare_components(before.nodes[name].full, after.nodes[name].full) == (
            "unchanged"
        )
        assert compare_components(after.nodes[name].full, before.nodes[name].full) == (
            "unchanged"
        )


@pytest.mark.parametrize("change", ["calculation", "grain", "default"])
def test_reader_independence_preserves_real_configured_changes(change):
    nodes = _configured_specs("default" if change == "default" else "grain", True)
    before = evaluate(nodes)
    changed = copy.deepcopy(nodes)
    if change == "calculation":
        changed["ns.total"].query = "SELECT SUM(amount) * 2 FROM ns.fact"
    elif change == "grain":
        changed["ns.total"].fixed_grain = ["ns.country.id"]
    else:
        changed["ns.total"].required_filters = [
            FilterRequirement(
                dimension=["ns.country.name"],
                default="ns.country.name = 'CA'",
            ),
        ]
    after = evaluate(changed)
    for name in ("ns.total", "ns.derived", "ns.by_country"):
        assert before.nodes[name].full.digest is not None
        assert after.nodes[name].full.digest is not None
        assert compare_components(before.nodes[name].full, after.nodes[name].full) == (
            "changed"
        )
