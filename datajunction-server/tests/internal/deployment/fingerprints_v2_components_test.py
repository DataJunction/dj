"""Core component hashing stays deterministic and preserves evidence quality."""

import pytest

from datajunction_server.models.deployment import ColumnSpec, SourceSpec
from datajunction_server.semantic_fingerprints.v2 import (
    ComponentDefinition,
    ComponentKey,
    SemanticGraphSnapshot,
    _evaluate_definitions,
    _parsed_type,
    compare_components,
)


def _results(*definitions):
    return _evaluate_definitions({item.key.token: item for item in definitions})


def _source_definition():
    key = ComponentKey("ns.source", "output", "amount")
    return ComponentDefinition(key, {"value": 3})


@pytest.mark.parametrize(
    "value, expected",
    [("integer", "int"), (None, None), ("not_a_dj_type", None)],
)
def test_column_types_are_canonical_or_unavailable(value, expected):
    assert _parsed_type(value) == expected


def test_component_waits_for_all_inputs_and_propagates_their_changes():
    source = _source_definition()
    left = ComponentDefinition(
        ComponentKey("ns.branch", "output", "left"),
        {"multiplier": 2},
        (("source", source.key),),
    )
    right = ComponentDefinition(
        ComponentKey("ns.branch", "output", "right"),
        {"multiplier": 3},
        (("source", source.key),),
    )
    consumer = ComponentDefinition(
        ComponentKey("ns.metric", "full"),
        {},
        (("left", left.key), ("right", right.key)),
    )
    before = _results(source, left, right, consumer)
    assert before == _results(consumer, right, left, source)
    assert before[consumer.key.token].digest is not None

    changed_right = ComponentDefinition(
        right.key,
        {"multiplier": 4},
        right.dependencies,
    )
    after = _results(source, left, changed_right, consumer)
    assert (
        compare_components(before[left.key.token], after[left.key.token]) == "unchanged"
    )
    assert (
        compare_components(before[consumer.key.token], after[consumer.key.token])
        == "changed"
    )


@pytest.mark.parametrize("precision", ["precise", "conservative", "unknown"])
def test_extending_a_component_graph_matches_evaluating_it_together(precision):
    source = ComponentDefinition(
        _source_definition().key,
        {"value": 3},
        precision=precision,
        reasons=("upstream_evidence",),
        unavailable=precision == "unknown",
    )
    consumer = ComponentDefinition(
        ComponentKey("ns.metric", "full"),
        {"input": source.key},
        (("input", source.key),),
    )
    previous = _results(source, consumer)
    changed = ComponentDefinition(
        consumer.key,
        {"input": source.key, "factor": 2},
        consumer.dependencies,
    )
    # Cached results for redefined components must not shadow the new graph.
    extended = _evaluate_definitions(
        {changed.key.token: changed},
        {
            source.key: previous[source.key.token],
            consumer.key: previous[consumer.key.token],
        },
    )
    assert extended == _results(source, changed)


def test_component_cycles_are_indeterminate_and_propagate_to_consumers():
    source = _source_definition()
    first = ComponentKey("ns.cycle", "output", "first")
    second = ComponentKey("ns.cycle", "output", "second")
    definitions = [
        source,
        ComponentDefinition(first, {}, (("left", second), ("input", source.key))),
        ComponentDefinition(second, {}, (("previous", first),)),
        ComponentDefinition(
            ComponentKey("ns.consumer", "full"),
            {},
            (("input", first),),
        ),
    ]
    forward = _results(*definitions)
    reverse = _results(
        *(
            ComponentDefinition(
                item.key,
                item.payload,
                tuple(reversed(item.dependencies)),
                item.precision,
                item.reasons,
                item.unavailable,
            )
            for item in reversed(definitions)
        ),
    )
    assert forward == reverse
    assert forward[first.token].digest is None
    assert all(
        result.digest is None
        for token, result in forward.items()
        if token != source.key.token
    )
    assert "cyclic_component" in forward[first.token].reasons
    assert (
        compare_components(forward[first.token], reverse[first.token])
        == "indeterminate"
    )


def test_dependency_labels_are_part_of_component_hashes():
    source = _source_definition()
    output = ComponentKey("ns.metric", "output", "value")
    amount = ComponentDefinition(
        output,
        {"expression": "amount"},
        (("amount", source.key),),
    )
    renamed_binding = ComponentDefinition(
        output,
        {"expression": "amount"},
        (("other_input", source.key),),
    )
    before = _results(source, amount)[output.token]
    after = _results(source, renamed_binding)[output.token]
    assert compare_components(before, after) == "changed"


def test_missing_dependency_propagates_unknown_and_compares_indeterminate():
    missing = ComponentKey("ns.missing", "output", "value")
    output = ComponentKey("ns.metric", "full")
    definition = ComponentDefinition(output, {}, (("required", missing),))
    before = _results(definition)[output.token]
    after = _results(definition)[output.token]
    assert before.digest is None
    assert before.precision == "unknown"
    assert "unresolved_component_dependency" in before.reasons
    assert compare_components(before, after) == "indeterminate"


def test_conservative_precision_propagates_through_dependencies():
    source = _source_definition()
    conservative = ComponentDefinition(
        source.key,
        {"value": 3},
        precision="conservative",
        reasons=("opaque_sql",),
    )
    output = ComponentKey("ns.metric", "full")
    consumer = ComponentDefinition(output, {}, (("source", source.key),))
    result = _results(conservative, consumer)[output.token]
    assert result.digest is not None
    assert result.precision == "conservative"
    assert "opaque_sql" in result.reasons


@pytest.mark.parametrize("replace_specs", [False, True])
def test_snapshot_copies_inputs_and_values_returned_to_callers(replace_specs):
    source = SourceSpec(
        name="ns.source",
        catalog="warehouse",
        schema_="sales",
        table="orders",
        columns=[ColumnSpec(name="amount", type="double")],
    )
    captured = [ColumnSpec(name="external_id", type="bigint")]
    snapshot = SemanticGraphSnapshot(
        {"ns.source": source},
        resolved_columns={"ns.external": captured},
    )
    source.table = "changed"
    captured[0].type = "string"
    assert snapshot.specs["ns.source"].table == "orders"
    assert snapshot.resolved_columns["ns.external"][0].type == "bigint"

    if replace_specs:
        snapshot = snapshot._with_internal_specs(snapshot.specs)
    returned = snapshot.specs
    returned["ns.source"].table = "caller mutation"
    columns = snapshot.resolved_columns
    columns["ns.external"][0].type = "caller mutation"
    assert snapshot.specs["ns.source"].table == "orders"
    assert snapshot.resolved_columns["ns.external"][0].type == "bigint"
