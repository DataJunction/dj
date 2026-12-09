"""Implicit dimension references preserve provider identity in SQL."""

import copy

import pytest

import datajunction_server.database  # noqa: F401
from datajunction_server.models.deployment import ColumnSpec, DimensionJoinLinkSpec
from datajunction_server.semantic_fingerprints.v2 import compare_components
from tests.internal.deployment.configured_fingerprint_specs import (
    configured_graph_specs,
)
from tests.internal.deployment.fingerprints_v2_configured_test import evaluate
from tests.internal.deployment.fingerprints_v2_test import evaluate as evaluate_plain


def _evaluate(metric_query):
    specs = configured_graph_specs()
    fact = specs["ns.fact"]
    fact.dimension_links.append(
        DimensionJoinLinkSpec(
            dimension_node="ns.region",
            join_on="ns.fact.region_id = ns.region.id",
        ),
    )
    lookup = specs["ns.lookup"]
    specs["ns.region_lookup"] = lookup.model_copy(
        update={"name": "ns.region_lookup", "table": "region_rates"},
    )
    region = specs["ns.region"]
    region.query = "SELECT id, name FROM ns.region_lookup"
    metric = specs["ns.total"]
    metric.query = metric_query
    return evaluate(specs)


def test_implicit_dimension_operands_keep_provider_identity_and_alias_normalization():
    forward = _evaluate("SELECT SUM(ns.country.id - ns.region.id) FROM ns.fact")
    reverse = _evaluate("SELECT SUM(ns.region.id - ns.country.id) FROM ns.fact")
    aliased = _evaluate("SELECT SUM((ns.country.id - ns.region.id)) FROM ns.fact f")

    for name in ("ns.total", "ns.by_country"):
        assert (
            compare_components(forward.nodes[name].full, reverse.nodes[name].full)
            == "changed"
        )
        assert (
            compare_components(forward.nodes[name].full, aliased.nodes[name].full)
            == "unchanged"
        )


def _linked_specs(indirect=False, variant="same"):
    specs = configured_graph_specs()
    if variant == "value":
        specs["ns.region"].query = "SELECT id, UPPER(name) AS name FROM ns.lookup"
    elif variant == "source":
        specs["ns.region_lookup"] = specs["ns.lookup"].model_copy(
            update={"name": "ns.region_lookup", "table": "region_rates"},
        )
        specs["ns.region"].query = "SELECT id, name FROM ns.region_lookup"
    specs["ns.fact"].dimension_links = []
    for target, field in (("country", "country_id"), ("region", "region_id")):
        destination = f"ns.{target}"
        if indirect:
            bridge = f"ns.{target}_bridge"
            specs[bridge] = specs["ns.country"].model_copy(
                update={
                    "name": bridge,
                    "dimension_links": [
                        DimensionJoinLinkSpec(
                            dimension_node=destination,
                            join_on=f"{bridge}.id = {destination}.id",
                        ),
                    ],
                },
            )
            destination = bridge
        specs["ns.fact"].dimension_links.append(
            DimensionJoinLinkSpec(
                dimension_node=destination,
                join_on=f"ns.fact.{field} = {destination}.id",
            ),
        )
    specs["ns.total"].query = (
        "SELECT SUM(CASE WHEN ns.country.name = 'US' THEN amount ELSE 0 END) "
        "- SUM(CASE WHEN ns.region.name = 'US' THEN amount ELSE 0 END) FROM ns.fact"
    )
    if variant == "where":
        specs["ns.total"].query = (
            "SELECT SUM(amount) FROM ns.fact "
            "WHERE ns.country.name = 'US' AND ns.region.name = 'CA'"
        )
    return specs


@pytest.mark.parametrize("indirect", [False, True])
@pytest.mark.parametrize("variant", ["same", "value", "source", "where"])
def test_swapping_dimension_link_destinations_changes_consumers(indirect, variant):
    specs = _linked_specs(indirect, variant)
    changed = copy.deepcopy(specs)
    for link in changed["ns.fact"].dimension_links:
        link.join_on = (
            link.join_on.replace("country_id", "other_id")
            .replace(
                "region_id",
                "country_id",
            )
            .replace("other_id", "region_id")
        )
    before, after = evaluate(specs), evaluate(changed)
    for name in ("ns.total", "ns.by_country"):
        assert (
            compare_components(before.nodes[name].full, after.nodes[name].full)
            == "changed"
        )
    before, after = evaluate_plain(*specs.values()), evaluate_plain(*changed.values())
    assert (
        compare_components(before.nodes["ns.total"].full, after.nodes["ns.total"].full)
        == "changed"
    )


@pytest.mark.parametrize("edit", ["unused_output", "rename", "order"])
def test_link_bindings_preserve_pruning_and_rename_stability(edit):
    specs = _linked_specs()
    before = evaluate(specs)
    changed = copy.deepcopy(specs)
    if edit == "unused_output":
        changed["ns.country"].query = "SELECT id, name, 0 AS unused FROM ns.lookup"
        changed["ns.country"].columns.append(ColumnSpec(name="unused", type="bigint"))
    elif edit == "rename":
        renamed_specs = {}
        for node in changed.values():
            definition = node.model_dump_json().replace("ns.country", "ns.zz_country")
            definition = definition.replace("ns.region", "ns.aa_region")
            renamed = type(node).model_validate_json(definition)
            renamed_specs[renamed.rendered_name] = renamed
        changed = renamed_specs
    else:
        changed["ns.fact"].dimension_links.reverse()
        changed = dict(reversed(changed.items()))
    after = evaluate(changed)
    for name in ("ns.total", "ns.by_country"):
        assert (
            compare_components(before.nodes[name].full, after.nodes[name].full)
            == "unchanged"
        )


@pytest.mark.parametrize("opaque_fact", [False, True])
def test_retargeting_a_runtime_link_preserves_unrelated_calculations(opaque_fact):
    specs = configured_graph_specs(opaque_fact=opaque_fact)
    specs["ns.region"].query = "SELECT id + 1 AS id, name FROM ns.lookup"
    before = evaluate(specs)
    specs["ns.fact"].dimension_links = [
        DimensionJoinLinkSpec(
            dimension_node="ns.region",
            join_on="ns.fact.country_id = ns.region.id",
        ),
    ]
    after = evaluate(specs)
    assert (
        compare_components(before.nodes["ns.fact"].full, after.nodes["ns.fact"].full)
        == "changed"
    )
    assert (
        compare_components(before.nodes["ns.total"].full, after.nodes["ns.total"].full)
        == "unchanged"
    )


def test_runtime_link_cycles_do_not_create_calculation_cycles():
    specs = _linked_specs()
    for source, target in (("country", "region"), ("region", "country")):
        specs[f"ns.{source}"].dimension_links = [
            DimensionJoinLinkSpec(
                dimension_node=f"ns.{target}",
                join_on=f"ns.{source}.id = ns.{target}.id",
            ),
        ]
    graph = evaluate(specs)
    for name in ("ns.fact", "ns.country", "ns.region"):
        assert graph.nodes[name].full.digest is not None
