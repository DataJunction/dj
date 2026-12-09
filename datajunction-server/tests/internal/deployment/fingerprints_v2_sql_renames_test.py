"""SQL node renames preserve hashes while data changes remain visible."""

import asyncio

import pytest

from datajunction_server.models.deployment import (
    ColumnSpec,
    MetricSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.naming import amenable_name
from datajunction_server.semantic_fingerprints.v2 import (
    SemanticGraphSnapshot,
    compute_v2_fingerprints,
)
from tests.internal.deployment.configured_fingerprint_specs import (
    configured_graph_specs,
)


def _evaluate(
    *,
    source_name="ns.source",
    transform_name="ns.project",
    metric_name="ns.total",
    table="orders",
    transform_query=None,
    metric_query=None,
):
    source = SourceSpec(
        name=source_name,
        catalog="warehouse",
        schema_="sales",
        table=table,
        columns=[
            ColumnSpec(name="amount", type="double"),
            ColumnSpec(name="debug", type="double"),
        ],
    )
    transform = TransformSpec(
        name=transform_name,
        query=transform_query or f"SELECT amount - debug AS value FROM {source_name}",
        columns=[ColumnSpec(name="value", type="double")],
    )
    metric = MetricSpec(
        name=metric_name,
        query=metric_query or f"SELECT SUM(value) FROM {transform_name}",
        columns=[
            ColumnSpec(name=amenable_name(metric_name), type="double"),
        ],
    )
    specs = {spec.rendered_name: spec for spec in (source, transform, metric)}
    return asyncio.run(compute_v2_fingerprints(SemanticGraphSnapshot(specs)))


def _evaluate_derived_metric(base_metric_name):
    source = SourceSpec(
        name="ns.source",
        catalog="warehouse",
        schema_="sales",
        table="orders",
        columns=[ColumnSpec(name="amount", type="double")],
    )
    base_metric = MetricSpec(
        name=base_metric_name,
        query="SELECT SUM(amount) FROM ns.source",
    )
    derived_metric = MetricSpec(
        name="ns.twice_total",
        query=(f"SELECT {amenable_name(base_metric_name)} * 2 FROM {base_metric_name}"),
    )
    specs = {spec.rendered_name: spec for spec in (source, base_metric, derived_metric)}
    return asyncio.run(compute_v2_fingerprints(SemanticGraphSnapshot(specs)))


def test_source_transform_and_metric_renames_preserve_full_hashes():
    baseline = _evaluate()
    renamed_source = _evaluate(
        source_name="ns.renamed_source",
        transform_query="SELECT amount - debug AS value FROM ns.renamed_source",
    )
    renamed_transform = _evaluate(
        transform_name="ns.renamed_project",
        metric_query="SELECT SUM(value) FROM ns.renamed_project",
    )
    renamed_metric = _evaluate(metric_name="ns.gross")

    assert (
        baseline.nodes["ns.source"].full.digest
        == renamed_source.nodes["ns.renamed_source"].full.digest
    )
    assert (
        baseline.nodes["ns.project"].full.digest
        == renamed_source.nodes["ns.project"].full.digest
    )
    assert (
        baseline.nodes["ns.total"].full.digest
        == renamed_source.nodes["ns.total"].full.digest
    )

    assert (
        baseline.nodes["ns.project"].full.digest
        == renamed_transform.nodes["ns.renamed_project"].full.digest
    )
    assert (
        baseline.nodes["ns.total"].full.digest
        == renamed_transform.nodes["ns.total"].full.digest
    )

    assert (
        baseline.nodes["ns.total"].full.digest
        == renamed_metric.nodes["ns.gross"].full.digest
    )
    assert baseline.nodes["ns.total"].outputs[amenable_name("ns.total")].digest == (
        renamed_metric.nodes["ns.gross"].outputs[amenable_name("ns.gross")].digest
    )


def test_physical_table_and_reversed_arithmetic_change_metric_hashes():
    baseline = _evaluate()
    changed_table = _evaluate(table="orders_v2")
    reversed_arithmetic = _evaluate(
        transform_query="SELECT debug - amount AS value FROM ns.source",
    )

    assert (
        baseline.nodes["ns.total"].full.digest
        != changed_table.nodes["ns.total"].full.digest
    )
    assert (
        baseline.nodes["ns.total"].full.digest
        != reversed_arithmetic.nodes["ns.total"].full.digest
    )


def test_renaming_metric_preserves_derived_metric_hash():
    baseline = _evaluate_derived_metric("ns.total")
    renamed = _evaluate_derived_metric("ns.gross")

    assert baseline.nodes["ns.twice_total"].full.digest is not None
    assert renamed.nodes["ns.twice_total"].full.digest is not None
    assert (
        baseline.nodes["ns.twice_total"].full.digest
        == renamed.nodes["ns.twice_total"].full.digest
    )


def test_renaming_transform_output_changes_metric_hash():
    baseline = _evaluate()
    renamed_output = _evaluate(
        transform_query="SELECT amount - debug AS renamed FROM ns.source",
        metric_query="SELECT SUM(renamed) FROM ns.project",
    )

    assert baseline.nodes["ns.total"].full.digest is not None
    assert renamed_output.nodes["ns.total"].full.digest is not None
    assert (
        baseline.nodes["ns.total"].full.digest
        != renamed_output.nodes["ns.total"].full.digest
    )


@pytest.mark.parametrize("modifier", ["LIMIT 5", "ORDER BY amount"])
def test_opaque_node_renames_preserve_downstream_hashes(modifier):
    query = f"SELECT amount AS value FROM ns.source {modifier}"
    before = _evaluate(transform_query=query).nodes["ns.total"].full
    after = (
        _evaluate(
            transform_name="ns.renamed",
            transform_query=query,
            metric_query="SELECT SUM(value) FROM ns.renamed",
        )
        .nodes["ns.total"]
        .full
    )
    assert before.digest and before == after


@pytest.mark.parametrize(
    "predicate,values",
    [
        ("'{}' = 'keep'", ("ns.source", "ns.order_events")),
        ("amount > {}", ("0.100000000000000001", "0.100000000000000002")),
    ],
)
def test_name_like_strings_and_precise_numeric_literals_remain_semantic(
    predicate,
    values,
):
    before, after = (
        _evaluate(
            transform_query=f"SELECT amount - debug AS value FROM ns.source WHERE {predicate.format(value)}",
        )
        for value in values
    )
    assert before.nodes["ns.total"].full.digest
    assert before.nodes["ns.total"].full != after.nodes["ns.total"].full


def test_joined_renames_preserve_provider_identity_despite_lexical_order():
    results = []
    for left, right in (("ns.alpha", "ns.zeta"), ("ns.zeta", "ns.alpha")):
        columns = [ColumnSpec(name=name, type="double") for name in ("id", "amount")]
        sources = [
            SourceSpec(
                name=name,
                catalog="w",
                schema_="s",
                table=table,
                columns=columns,
            )
            for name, table in ((left, "alpha_rows"), (right, "zeta_rows"))
        ]
        joined = TransformSpec(
            name="ns.joined",
            query=f"SELECT a.amount + z.amount AS total FROM {left} a JOIN {right} z "
            "ON a.id = z.id AND a.amount > 0 WHERE z.amount > 1.000000000000000001",
        )
        specs = {spec.rendered_name: spec for spec in (*sources, joined)}
        results.append(
            asyncio.run(compute_v2_fingerprints(SemanticGraphSnapshot(specs))),
        )
    before, after = (result.nodes["ns.joined"] for result in results)
    assert before.rows.digest is not None
    assert before.rows == after.rows
    assert before.outputs == after.outputs


def test_dimension_join_preserves_exact_numeric_literal_values():
    def evaluate(value):
        specs = configured_graph_specs()
        specs["ns.fact"].dimension_links[
            0
        ].join_on = f"ns.fact.country_id + {value} = ns.country.id"
        return asyncio.run(compute_v2_fingerprints(SemanticGraphSnapshot(specs)))

    before, after = (
        evaluate(value).nodes["ns.fact"].full
        for value in ("0.100000000000000001", "0.100000000000000002")
    )
    assert before.digest is not None
    assert before != after
