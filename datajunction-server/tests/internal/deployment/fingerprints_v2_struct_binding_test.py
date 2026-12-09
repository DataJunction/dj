"""One-level struct references bind to a typed input output."""

import asyncio

import pytest
from datajunction_server.models.deployment import (
    ColumnSpec,
    MetricSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.semantic_fingerprints.v2 import (
    SemanticGraphSnapshot,
    compare_components,
    compute_v2_fingerprints,
)


def _source(details_type):
    return SourceSpec(
        name="ns.input",
        catalog="warehouse",
        schema_="sales",
        table="input",
        columns=[ColumnSpec(name="details", type=details_type)],
    )


def _evaluate(query, details_type="struct<audience_cnt bigint,unused_cnt bigint>"):
    source = _source(details_type)
    transform = TransformSpec(name="ns.projected", query=query)
    metrics = [
        MetricSpec(
            name=f"ns.{name}_total",
            query=f"SELECT SUM({column}) FROM ns.projected",
        )
        for name, column in (("audience", "audience_cnt"), ("unused", "unused_cnt"))
    ]
    return asyncio.run(
        compute_v2_fingerprints(
            SemanticGraphSnapshot(
                {spec.rendered_name: spec for spec in (source, transform, *metrics)},
            ),
        ),
    )


def _changed(before, after, node, component="full", field=""):
    left, right = (getattr(result.nodes[node], component) for result in (before, after))
    if component == "outputs":
        left, right = left[field], right[field]
    return compare_components(left, right)


def test_struct_field_change_isolated_to_the_selected_output():
    before = _evaluate(
        "SELECT details.audience_cnt AS audience_cnt, "
        "details.unused_cnt AS unused_cnt FROM ns.input",
    )
    after = _evaluate(
        "SELECT details.unused_cnt AS audience_cnt, "
        "details.unused_cnt AS unused_cnt FROM ns.input",
    )

    assert before.nodes["ns.projected"].precision == "precise"
    assert _changed(before, after, "ns.projected", "rows") == "unchanged"
    assert (
        _changed(before, after, "ns.projected", "outputs", "audience_cnt") == "changed"
    )
    assert (
        _changed(before, after, "ns.projected", "outputs", "unused_cnt") == "unchanged"
    )
    assert _changed(before, after, "ns.audience_total") == "changed"
    assert _changed(before, after, "ns.unused_total") == "unchanged"


def test_struct_root_type_change_reaches_downstream_metrics():
    query = "SELECT details.audience_cnt AS audience_cnt FROM ns.input"
    before = _evaluate(query)
    after = _evaluate(
        query,
        details_type="struct<audience_cnt double,unused_cnt bigint>",
    )

    assert before.nodes["ns.projected"].precision == "precise"
    assert (
        _changed(before, after, "ns.projected", "outputs", "audience_cnt") == "changed"
    )
    assert _changed(before, after, "ns.audience_total") == "changed"


@pytest.mark.parametrize(
    "details_type",
    [None, "struct<audience_cnt bigint,AUDIENCE_CNT double>"],
    ids=["missing-type", "ambiguous-field"],
)
def test_unknown_or_ambiguous_struct_schemas_remain_conservative(details_type):
    result = _evaluate(
        "SELECT details.audience_cnt AS audience_cnt FROM ns.input",
        details_type=details_type,
    )

    assert result.nodes["ns.projected"].precision in {"conservative", "unknown"}
    assert result.nodes["ns.projected"].reasons
