"""Implicit dimension references preserve provider identity in SQL."""

import datajunction_server.database  # noqa: F401
from datajunction_server.models.deployment import DimensionJoinLinkSpec
from datajunction_server.semantic_fingerprints.v2 import compare_components
from tests.internal.deployment.configured_fingerprint_specs import (
    configured_graph_specs,
)
from tests.internal.deployment.fingerprints_v2_configured_test import evaluate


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
