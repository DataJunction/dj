from typing import get_args
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from datajunction_server.database.node import NodeRevision
from datajunction_server.internal.deployment.fingerprints import (
    SEMANTIC_PARENT_RESOLVERS,
    DeploymentFingerprintBuildResult,
    SemanticFingerprintGraph,
    _candidate_parts,
    _compare_v2_components,
    _load_external_specs,
    _parent_candidates,
    _resolved_proposed_specs,
    _seed_parent_cache_entry,
    _seed_parent_cache_from_pre_parsed,
    build_deployment_fingerprints,
)
from datajunction_server.internal.impact import ReusableQuery
from datajunction_server.models.deployment import (
    ColumnSpec,
    CubeSpec,
    DimensionJoinLinkSpec,
    DimensionSpec,
    MetricSpec,
    NodeSpec,
    NodeUnion,
    PartitionSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.models.filter_requirements import FilterRequirement
from datajunction_server.models.semantic_fingerprint import (
    UNKNOWN_SEMANTIC_FINGERPRINT,
    SemanticFingerprint,
)
from datajunction_server.naming import amenable_name
from datajunction_server.semantic_fingerprints.engine import (
    compose_node_fingerprint,
    local_node_fingerprint,
)
from datajunction_server.sql.parsing import cache as parse_cache
from datajunction_server.semantic_fingerprints.v2 import ComponentResult
from datajunction_server.sql.parsing.backends.antlr4 import parse


def source_spec(
    name: str,
    *,
    namespace: str = "ns",
    table: str | None = None,
    columns: list[ColumnSpec] | None = None,
    dimension_links: list[DimensionJoinLinkSpec] | None = None,
) -> SourceSpec:
    return SourceSpec(
        namespace=namespace,
        name=name,
        catalog="catalog",
        schema_="schema",
        table=table or name,
        columns=columns,
        dimension_links=dimension_links or [],
    )


def transform_spec(
    name: str,
    query: str,
    *,
    namespace: str = "ns",
) -> TransformSpec:
    return TransformSpec(namespace=namespace, name=name, query=query)


def spec_map(*specs: NodeSpec) -> dict[str, NodeSpec]:
    return {spec.rendered_name: spec for spec in specs}


def test_metric_alias_ast_keeps_preparsed_input_unchanged():
    query = "SELECT SUM(amount) FROM ns.project"
    parsed = parse(query)
    original = str(parsed)

    aliased = NodeRevision.metric_alias_ast(
        query,
        "ns.total",
        pre_parsed=parsed,
    )

    assert str(parsed) == original
    assert amenable_name("ns.total") not in original
    assert amenable_name("ns.total") in str(aliased)


def linked_dimension(
    name: str,
    *targets: str,
    query: str = "SELECT 1",
) -> DimensionSpec:
    return DimensionSpec(
        namespace="cycle",
        name=name,
        query=query,
        dimension_links=[
            DimensionJoinLinkSpec(
                dimension_node=f"cycle.{target}",
                join_type="cross",
            )
            for target in targets
        ],
    )


def test_parent_candidates_follow_oss_semantic_relationships():
    transform = TransformSpec(
        namespace="ns",
        name="transform",
        query="SELECT * FROM ${prefix}source",
        dimension_links=[
            DimensionJoinLinkSpec(
                dimension_node="${prefix}dimension",
                join_on="${prefix}transform.id = ${prefix}dimension.id",
            ),
        ],
    )
    metric = MetricSpec(
        namespace="ns",
        name="metric",
        query="SELECT SUM(value) FROM ${prefix}transform",
        required_dimensions=["${prefix}dimension.id"],
    )
    cube = CubeSpec(
        namespace="ns",
        name="cube",
        metrics=["${prefix}metric"],
        dimensions=["${prefix}dimension.id"],
        filters=["${prefix}filter_dimension.id = 1"],
    )

    assert _parent_candidates(transform) == {"ns.source", "ns.dimension"}
    assert _parent_candidates(metric) == {"ns.transform", "ns.dimension"}
    assert _parent_candidates(cube) == {
        "ns.metric",
        "ns.dimension",
        "ns.filter_dimension",
    }
    node_union = get_args(NodeUnion)[0]
    assert set(SEMANTIC_PARENT_RESOLVERS) == set(get_args(node_union))

    cache = {}
    first = _candidate_parts(transform, cache)
    assert _candidate_parts(transform, cache) is first
    assert len(cache) == 1
    with pytest.raises(TypeError, match="No semantic parent resolver for NodeSpec"):
        _candidate_parts(NodeSpec(name="unknown", node_type="source"), {})


def test_unparseable_cube_filter_remains_in_local_fingerprint():
    broken = CubeSpec(
        namespace="ns",
        name="cube",
        filters=["not valid sql !!!"],
    )
    without_filter = broken.model_copy(update={"filters": []})

    assert _parent_candidates(broken) == set()
    assert local_node_fingerprint(broken) != local_node_fingerprint(without_filter)


def test_merkle_fingerprints_propagate_changes_through_all_descendants():
    source = source_spec(
        "source",
        table="table",
        columns=[ColumnSpec(name="id", type="bigint")],
    )
    transform = transform_spec(
        "transform",
        "SELECT id FROM ${prefix}source",
    )
    metric = MetricSpec(
        namespace="ns",
        name="metric",
        query="SELECT COUNT(*) FROM ${prefix}transform",
    )
    specs = spec_map(source, transform, metric)
    original = SemanticFingerprintGraph(specs).fingerprints()

    changed_source = source.model_copy(update={"table": "changed"})
    changed_specs = {**specs, changed_source.rendered_name: changed_source}
    changed = SemanticFingerprintGraph(changed_specs).fingerprints()

    assert all(original[name] != changed[name] for name in specs)


def test_graph_fingerprint_uses_its_parent_snapshot():
    orders_v1 = source_spec("orders", table="orders_v1")
    orders_v2 = orders_v1.model_copy(update={"table": "orders_v2"})
    revenue = transform_spec(
        "revenue",
        "SELECT * FROM ${prefix}orders",
    )

    current = SemanticFingerprintGraph(spec_map(orders_v1, revenue))
    proposed = SemanticFingerprintGraph(spec_map(orders_v2, revenue))

    # Scoped single-name lookups aren't cached across calls (only a full,
    # unscoped `.fingerprints()` result is), so this checks for the same
    # value, not the same object.
    current_fingerprint = current.fingerprint(revenue.rendered_name)
    assert current.fingerprint(revenue.rendered_name) == current_fingerprint
    assert current_fingerprint != proposed.fingerprint(
        revenue.rendered_name,
    )
    assert (
        SemanticFingerprintGraph(spec_map(revenue)).fingerprint(revenue.rendered_name)
        == UNKNOWN_SEMANTIC_FINGERPRINT
    )


def test_merkle_fingerprints_support_deep_dependency_chains():
    specs = {}
    for index in range(1_100):
        links = (
            [
                DimensionJoinLinkSpec(
                    dimension_node=f"deep.node_{index - 1}",
                    join_type="cross",
                ),
            ]
            if index
            else []
        )
        spec = source_spec(
            f"node_{index}",
            namespace="deep",
            table=f"table_{index}",
            dimension_links=links,
        )
        specs[spec.rendered_name] = spec

    target = "deep.node_1099"
    assert (
        SemanticFingerprintGraph(specs).fingerprint(target)
        != UNKNOWN_SEMANTIC_FINGERPRINT
    )


@pytest.mark.parametrize(
    ("name", "query"),
    [
        ("unresolved", "SELECT * FROM missing.parent"),
        ("invalid", "SELECT ("),
    ],
)
def test_unavailable_fingerprint_propagates_to_dependents(name: str, query: str):
    unavailable = transform_spec(name, query)
    dependent = transform_spec(
        "dependent",
        f"SELECT * FROM ${{prefix}}{name}",
    )
    specs = spec_map(unavailable, dependent)

    assert SemanticFingerprintGraph(specs).fingerprints() == {
        unavailable.rendered_name: UNKNOWN_SEMANTIC_FINGERPRINT,
        dependent.rendered_name: UNKNOWN_SEMANTIC_FINGERPRINT,
    }


def test_direct_required_dimension_paths_use_persisted_identity():
    parent = source_spec("parent")
    authored = MetricSpec(
        namespace="ns",
        name="metric",
        query="SELECT COUNT(*) FROM ${prefix}parent",
        required_dimensions=["${prefix}parent.id"],
    )
    persisted = authored.model_copy(update={"required_dimensions": ["id"]})
    authored_specs = spec_map(parent, authored)
    persisted_specs = spec_map(parent, persisted)

    assert SemanticFingerprintGraph(authored_specs).fingerprint(
        authored.rendered_name,
    ) == SemanticFingerprintGraph(persisted_specs).fingerprint(
        persisted.rendered_name,
    )

    dimension = DimensionSpec(namespace="ns", name="dimension", query="SELECT 1")
    base_metric = MetricSpec(
        namespace="ns",
        name="base_metric",
        query="SELECT COUNT(*) FROM ${prefix}parent",
    )
    authored_derived = MetricSpec(
        namespace="ns",
        name="derived_metric",
        query="SELECT ${prefix}base_metric * 2",
        required_dimensions=[
            "${prefix}base_metric.id",
            "${prefix}dimension.id",
        ],
    )
    persisted_derived = authored_derived.model_copy(
        update={"required_dimensions": ["id", "ns.dimension.id"]},
    )
    authored_specs = spec_map(parent, dimension, base_metric, authored_derived)
    persisted_specs = spec_map(parent, dimension, base_metric, persisted_derived)
    assert SemanticFingerprintGraph(authored_specs).fingerprint(
        authored_derived.rendered_name,
    ) == SemanticFingerprintGraph(persisted_specs).fingerprint(
        persisted_derived.rendered_name,
    )


def test_nested_required_dimensions_use_existing_node_boundary():
    parent = source_spec("parent")
    authored = MetricSpec(
        namespace="ns",
        name="metric",
        query="SELECT COUNT(*) FROM ${prefix}parent",
        required_dimensions=["${prefix}parent.address.city"],
    )
    persisted = authored.model_copy(
        update={"required_dimensions": ["address.city"]},
    )

    authored_fingerprint = SemanticFingerprintGraph(
        spec_map(parent, authored),
    ).fingerprint(authored.rendered_name)
    persisted_fingerprint = SemanticFingerprintGraph(
        spec_map(parent, persisted),
    ).fingerprint(persisted.rendered_name)

    assert authored_fingerprint != UNKNOWN_SEMANTIC_FINGERPRINT
    assert authored_fingerprint == persisted_fingerprint


def test_nested_cube_dimension_paths_use_existing_node_boundary():
    dimension = DimensionSpec(namespace="ns", name="dimension", query="SELECT 1")
    metric = MetricSpec(namespace="ns", name="metric", query="SELECT COUNT(*)")
    cube = CubeSpec(
        namespace="ns",
        name="cube",
        metrics=["${prefix}metric"],
        dimensions=["${prefix}dimension.address.city"],
        filters=["${prefix}dimension.address.city = 'LA'"],
    )
    original_specs = spec_map(dimension, metric, cube)
    original = SemanticFingerprintGraph(original_specs).fingerprint(
        cube.rendered_name,
    )
    changed_dimension = dimension.model_copy(update={"query": "SELECT 2"})
    changed_specs = {
        **original_specs,
        changed_dimension.rendered_name: changed_dimension,
    }

    assert original != UNKNOWN_SEMANTIC_FINGERPRINT
    assert original != SemanticFingerprintGraph(changed_specs).fingerprint(
        cube.rendered_name,
    )

    missing = cube.model_copy(
        update={
            "name": "missing_cube",
            "dimensions": [],
            "filters": ["missing.dimension.address.city = 'LA'"],
        },
    )
    assert (
        SemanticFingerprintGraph(spec_map(metric, missing)).fingerprint(
            missing.rendered_name,
        )
        == UNKNOWN_SEMANTIC_FINGERPRINT
    )


def test_cycle_hashing_is_stable_and_propagates_member_changes():
    first = linked_dimension("first", "second")
    second = linked_dimension("second", "third")
    third = linked_dimension("third", "first")
    downstream = transform_spec(
        "downstream",
        "SELECT * FROM ${prefix}first",
        namespace="cycle",
    )
    specs = spec_map(first, second, third, downstream)
    original = SemanticFingerprintGraph(specs).fingerprints()
    reversed_input = SemanticFingerprintGraph(
        dict(reversed(list(specs.items()))),
    ).fingerprints()
    assert original == reversed_input
    assert all(
        fingerprint != UNKNOWN_SEMANTIC_FINGERPRINT for fingerprint in original.values()
    )

    changed_second = second.model_copy(update={"query": "SELECT 2"})
    changed_specs = {
        **specs,
        changed_second.rendered_name: changed_second,
    }
    changed = SemanticFingerprintGraph(changed_specs).fingerprints()
    assert all(original[name] != changed[name] for name in specs)

    broken_third = linked_dimension("third")
    broken_specs = {**specs, broken_third.rendered_name: broken_third}
    broken = SemanticFingerprintGraph(broken_specs).fingerprints()
    assert all(original[name] != broken[name] for name in specs)


def test_scoped_fingerprints_match_full_graph_computation():
    """Scoped `.fingerprints(names)` matches an unscoped computation."""
    orders = source_spec("orders", table="orders")
    revenue = transform_spec("revenue", "SELECT * FROM ${prefix}orders")
    unrelated = source_spec("unrelated", table="unrelated")

    first = linked_dimension("first", "second")
    second = linked_dimension("second", "third")
    third = linked_dimension("third", "first")
    downstream = transform_spec(
        "downstream",
        "SELECT * FROM ${prefix}first",
        namespace="cycle",
    )

    specs = spec_map(orders, revenue, unrelated, first, second, third, downstream)
    graph = SemanticFingerprintGraph(specs)
    full = graph.fingerprints()

    for names in (
        {revenue.rendered_name},
        {downstream.rendered_name},
        {first.rendered_name, second.rendered_name, third.rendered_name},
    ):
        scoped = SemanticFingerprintGraph(specs).fingerprints(names)
        assert scoped == {name: full[name] for name in names}


def test_shared_fingerprints_cache_reused_across_snapshots():
    """Sharing an id()-matched ancestor's fingerprint matches unshared."""
    source = source_spec("source", table="table")
    unchanged = transform_spec("unchanged", "SELECT * FROM ${prefix}source")
    changed_v1 = transform_spec("changed", "SELECT * FROM ${prefix}unchanged")
    changed_v2 = changed_v1.model_copy(update={"query": "SELECT 1"})

    current_specs = spec_map(source, unchanged, changed_v1)
    proposed_specs = {**current_specs, changed_v2.rendered_name: changed_v2}

    shared: dict[int, object] = {}
    current_graph = SemanticFingerprintGraph(current_specs, shared_fingerprints=shared)
    proposed_graph = SemanticFingerprintGraph(
        proposed_specs,
        shared_fingerprints=shared,
    )
    current = current_graph.fingerprints()
    proposed = proposed_graph.fingerprints()

    unshared_current = SemanticFingerprintGraph(current_specs).fingerprints()
    unshared_proposed = SemanticFingerprintGraph(proposed_specs).fingerprints()

    assert current == unshared_current
    assert proposed == unshared_proposed
    assert proposed[unchanged.rendered_name] == current[unchanged.rendered_name]
    assert proposed[changed_v2.rendered_name] != current[changed_v1.rendered_name]
    assert id(source) in shared
    assert id(unchanged) in shared


def test_shared_fingerprints_cache_safe_across_a_shared_cycle():
    """A fully-shared cycle still matches an unshared computation."""
    first = linked_dimension("first", "second")
    second = linked_dimension("second", "first")
    specs = spec_map(first, second)

    shared: dict[int, object] = {}
    graph_a = SemanticFingerprintGraph(specs, shared_fingerprints=shared)
    graph_b = SemanticFingerprintGraph(specs, shared_fingerprints=shared)
    result_a = graph_a.fingerprints()
    result_b = graph_b.fingerprints()

    unshared = SemanticFingerprintGraph(specs).fingerprints()
    assert result_a == unshared
    assert result_b == unshared


def test_self_link_and_external_parent_cycles_have_stable_hashes():
    self_link = linked_dimension("self", "self")
    assert (
        SemanticFingerprintGraph(
            {self_link.rendered_name: self_link},
        ).fingerprint(self_link.rendered_name)
        != UNKNOWN_SEMANTIC_FINGERPRINT
    )

    parent = source_spec(
        "parent",
        namespace="cycle",
        table="table",
    )
    first = linked_dimension(
        "first",
        "second",
        query="SELECT * FROM ${prefix}parent",
    )
    second = linked_dimension("second", "first")
    specs = spec_map(parent, first, second)
    original = SemanticFingerprintGraph(specs).fingerprints()
    changed_parent = parent.model_copy(update={"table": "changed"})
    changed_specs = {**specs, changed_parent.rendered_name: changed_parent}
    changed = SemanticFingerprintGraph(changed_specs).fingerprints()
    assert all(original[name] != changed[name] for name in specs)


@pytest.mark.parametrize("query", ["SELECT (", "SELECT * FROM missing.parent"])
def test_deleted_legacy_node_returns_unknown_without_failure(query: str):
    legacy = transform_spec("legacy", query)
    graph = SemanticFingerprintGraph(
        {legacy.rendered_name: legacy},
        ignored_parse_errors={legacy.rendered_name},
    )
    assert graph.fingerprint(legacy.rendered_name) == UNKNOWN_SEMANTIC_FINGERPRINT


def test_fingerprint_build_failures_are_unavailable():
    invalid_metric = MetricSpec(
        namespace="ns",
        name="invalid_metric",
        query="SELECT (",
        required_dimensions=["ns.dimension.id"],
    )
    invalid_source = source_spec(
        "invalid_source",
        columns=[ColumnSpec(name="id", type="bigint")],
    )
    invalid_source.columns[0].type = object()  # type: ignore[assignment]
    specs = spec_map(invalid_metric, invalid_source)

    graph = SemanticFingerprintGraph(specs)
    assert graph.fingerprints([]) == {}
    assert graph.fingerprints() == {
        invalid_metric.rendered_name: UNKNOWN_SEMANTIC_FINGERPRINT,
        invalid_source.rendered_name: UNKNOWN_SEMANTIC_FINGERPRINT,
    }
    assert SemanticFingerprintGraph(
        specs,
        ignored_parse_errors=set(specs),
    ).fingerprints() == {
        invalid_metric.rendered_name: UNKNOWN_SEMANTIC_FINGERPRINT,
        invalid_source.rendered_name: UNKNOWN_SEMANTIC_FINGERPRINT,
    }


def test_proposed_sources_reuse_resolved_columns_and_remove_deletes():
    source = source_spec(
        "source",
        table="table",
        columns=[ColumnSpec(name="id", type="bigint")],
    )
    deleted = source_spec(
        "deleted",
        table="deleted",
    )
    proposed = source.model_copy(update={"columns": None})
    resolved = _resolved_proposed_specs(
        {
            source.rendered_name: source,
            deleted.rendered_name: deleted,
        },
        [proposed],
        {deleted.rendered_name},
    )

    assert local_node_fingerprint(
        resolved[source.rendered_name],
    ) == local_node_fingerprint(source)
    assert deleted.rendered_name not in resolved


def test_source_column_reuse_preserves_v1_and_guards_v2():
    source = source_spec(
        "source",
        table="before",
        columns=[ColumnSpec(name="id", type="bigint")],
    )
    proposed = source.model_copy(update={"columns": None})

    resolved_v1 = _resolved_proposed_specs(
        {source.rendered_name: source},
        [proposed],
        set(),
    )
    resolved_v2 = _resolved_proposed_specs(
        {source.rendered_name: source},
        [proposed],
        set(),
        version=2,
    )

    assert resolved_v1[source.rendered_name].columns == source.columns
    assert resolved_v2[source.rendered_name].columns is None


def test_v2_inferred_query_columns_preserve_only_proposed_partition():
    from datajunction_server.internal.deployment.fingerprints import (
        _merge_inferred_columns,
    )

    current = transform_spec("transform", "SELECT id FROM source").model_copy(
        update={
            "columns": [
                ColumnSpec(
                    name="id",
                    type="int",
                    partition=PartitionSpec(type="temporal", format="yyyyMMdd"),
                ),
            ],
        },
    )
    proposed_without_partition = transform_spec(
        "transform",
        "SELECT id FROM source",
    )
    proposed_partition = proposed_without_partition.model_copy(
        update={
            "columns": [
                ColumnSpec(
                    name="id",
                    partition=PartitionSpec(type="temporal", format="yyyy-MM-dd"),
                ),
            ],
        },
    )
    inferred = [ColumnSpec(name="id", type="bigint")]

    resolved_without_partition = _resolved_proposed_specs(
        {current.rendered_name: current},
        [proposed_without_partition],
        set(),
        proposed_inferred_columns={current.rendered_name: inferred},
        version=2,
    )
    resolved_with_partition = _resolved_proposed_specs(
        {current.rendered_name: current},
        [proposed_partition],
        set(),
        proposed_inferred_columns={current.rendered_name: inferred},
        version=2,
    )
    resolved_v1 = _resolved_proposed_specs(
        {current.rendered_name: current},
        [proposed_without_partition],
        set(),
        proposed_inferred_columns={current.rendered_name: inferred},
        version=1,
    )
    without_partition = resolved_without_partition[current.rendered_name].columns
    with_partition = resolved_with_partition[current.rendered_name].columns

    assert current.columns[0].partition is not None
    assert without_partition[0].type == "bigint"
    assert without_partition[0].partition is None
    assert with_partition[0].type == "bigint"
    assert with_partition[0].partition == proposed_partition.columns[0].partition
    assert resolved_v1[current.rendered_name].columns is None

    source_partition = PartitionSpec(type="temporal", format="yyyyMMdd")
    proposed_source = source_spec(
        "source",
        columns=[ColumnSpec(name="id", partition=source_partition)],
    )
    inferred_source = _merge_inferred_columns(
        proposed_source,
        [ColumnSpec(name="id", type="bigint")],
    )
    assert inferred_source[0].type == "bigint"
    assert inferred_source[0].partition == source_partition


@pytest.mark.parametrize("version", [1, 2])
def test_resolved_proposed_specs_reuses_existing_object_for_unchanged_names(version):
    """Unchanged names reuse the existing object; changed ones don't."""
    unchanged = transform_spec("unchanged", "SELECT * FROM ${prefix}orders").model_copy(
        update={"columns": [ColumnSpec(name="id", type="int")]},
    )
    other = transform_spec("other", "SELECT 1")
    resubmitted_unchanged = unchanged.model_copy(deep=True)
    resubmitted_other = other.model_copy(update={"query": "SELECT 2"})

    resolved = _resolved_proposed_specs(
        {unchanged.rendered_name: unchanged, other.rendered_name: other},
        [resubmitted_unchanged, resubmitted_other],
        set(),
        {unchanged.rendered_name},
        proposed_inferred_columns={
            unchanged.rendered_name: [ColumnSpec(name="id", type="string")],
        },
        version=version,
    )

    assert resolved[unchanged.rendered_name] is unchanged
    assert resolved[unchanged.rendered_name].columns[0].type == "int"
    assert resolved[other.rendered_name] is resubmitted_other


@pytest.mark.asyncio
async def test_build_deployment_fingerprints_only_proposed_names_reuses_unchanged():
    """`only_proposed_names` scopes results without changing them."""
    source = source_spec("source", table="table")
    unrelated = source_spec("unrelated", table="unrelated")
    downstream = transform_spec("downstream", "SELECT * FROM ${prefix}source")

    full_result = await build_deployment_fingerprints(
        MagicMock(),
        {},
        [source, unrelated, downstream],
        [],
    )
    scoped_result = await build_deployment_fingerprints(
        MagicMock(),
        {
            source.rendered_name: source,
            unrelated.rendered_name: unrelated,
            downstream.rendered_name: downstream,
        },
        [source, unrelated, downstream],
        [],
        only_proposed_names={downstream.rendered_name},
    )

    assert scoped_result.proposed == {
        downstream.rendered_name: full_result.proposed[downstream.rendered_name],
    }


@pytest.mark.asyncio
async def test_unchanged_node_fingerprint_includes_external_ancestors():
    source = source_spec("source", namespace="external")
    downstream = transform_spec("downstream", "SELECT * FROM external.source")
    node = MagicMock()
    node.to_spec = AsyncMock(return_value=source)

    with patch(
        "datajunction_server.internal.deployment.fingerprints.Node.get_by_names",
        AsyncMock(return_value=[node]),
    ):
        build_result = await build_deployment_fingerprints(
            MagicMock(),
            spec_map(downstream),
            [downstream.model_copy(update={"description": "Updated documentation"})],
            [],
            only_proposed_names=set(),
        )

    expected = SemanticFingerprintGraph(spec_map(source, downstream)).fingerprint(
        downstream.rendered_name,
    )
    assert isinstance(expected, SemanticFingerprint)
    assert build_result.current == {downstream.rendered_name: expected}
    assert build_result.proposed == {}


@pytest.mark.asyncio
async def test_external_target_is_rehashed_when_its_ancestor_changes():
    """An external target needs separate current and proposed graph hashes."""
    current_source = source_spec("source", table="before")
    proposed_source = source_spec("source", table="after")
    downstream = transform_spec(
        "downstream",
        "SELECT * FROM ns.source",
        namespace="other",
    )
    node = MagicMock()
    node.to_spec = AsyncMock(return_value=downstream)

    with patch(
        "datajunction_server.internal.deployment.fingerprints.Node.get_by_names",
        AsyncMock(return_value=[node]),
    ):
        build_result = await build_deployment_fingerprints(
            MagicMock(),
            {current_source.rendered_name: current_source},
            [proposed_source],
            [],
            additional_target_names=[downstream.rendered_name],
        )

    expected_current = SemanticFingerprintGraph(
        spec_map(current_source, downstream),
    ).fingerprint(downstream.rendered_name)
    expected_proposed = SemanticFingerprintGraph(
        spec_map(proposed_source, downstream),
    ).fingerprint(downstream.rendered_name)
    assert build_result.current[downstream.rendered_name] == expected_current
    assert build_result.proposed[downstream.rendered_name] == expected_proposed
    assert expected_current != expected_proposed


@pytest.mark.asyncio
async def test_build_deployment_fingerprints_without_external_parents():
    source = source_spec("source", table="table")
    transform = transform_spec(
        "transform",
        "SELECT * FROM ${prefix}source",
    )
    build_result = await build_deployment_fingerprints(
        MagicMock(),
        {},
        [source, transform],
        [],
    )

    assert build_result.current == {}
    graph = SemanticFingerprintGraph(spec_map(source, transform))
    source_fingerprint = build_result.proposed[source.rendered_name]
    assert isinstance(source_fingerprint, SemanticFingerprint)
    assert source_fingerprint == graph.fingerprint(source.rendered_name)
    assert build_result.proposed[transform.rendered_name] == graph.fingerprint(
        transform.rendered_name,
    )


@pytest.mark.asyncio
async def test_v2_comparison_uses_proposed_validated_schemas_only():
    source = source_spec(
        "source",
        columns=[ColumnSpec(name="id", type="int")],
    )
    transform = transform_spec(
        "transform",
        "SELECT id FROM ${prefix}source",
    ).model_copy(update={"columns": [ColumnSpec(name="id", type="int")]})
    proposed_source = source.model_copy(update={"columns": None})
    proposed_transform = transform.model_copy(update={"columns": None})
    inferred_columns = {
        source.rendered_name: [ColumnSpec(name="id", type="string")],
        transform.rendered_name: [ColumnSpec(name="id", type="string")],
    }

    result = await build_deployment_fingerprints(
        MagicMock(),
        spec_map(source, transform),
        [proposed_source, proposed_transform],
        [],
        version=2,
        only_proposed_names={source.rendered_name, transform.rendered_name},
        proposed_inferred_columns=inferred_columns,
        comparison_target_names=[transform.rendered_name],
    )

    assert isinstance(result, DeploymentFingerprintBuildResult)
    assert (
        result.current[transform.rendered_name]
        != result.proposed[transform.rendered_name]
    )
    comparison = result.comparisons[transform.rendered_name]
    assert comparison.status == "changed"
    assert comparison.precision in {"precise", "conservative"}
    assert "missing_proposed_fingerprint" not in comparison.reasons


@pytest.mark.asyncio
async def test_v2_metadata_edit_with_same_validated_source_schema_is_unchanged():
    source = source_spec(
        "source",
        columns=[ColumnSpec(name="id", type="int")],
    )
    transform = transform_spec(
        "transform",
        "SELECT id FROM ${prefix}source",
    ).model_copy(update={"columns": [ColumnSpec(name="id", type="int")]})
    proposed_source = source.model_copy(
        update={"description": "Source table description changed"},
    )

    result = await build_deployment_fingerprints(
        MagicMock(),
        spec_map(source, transform),
        [proposed_source, transform.model_copy(deep=True)],
        [],
        version=2,
        additional_target_names=[transform.rendered_name],
        only_proposed_names={source.rendered_name, transform.rendered_name},
        proposed_inferred_columns={
            source.rendered_name: [ColumnSpec(name="id", type="int")],
            transform.rendered_name: [ColumnSpec(name="id", type="int")],
        },
        comparison_target_names=[transform.rendered_name],
    )

    assert isinstance(result, DeploymentFingerprintBuildResult)
    assert (
        result.current[transform.rendered_name]
        == result.proposed[transform.rendered_name]
    )
    comparison = result.comparisons[transform.rendered_name]
    assert comparison.status == "unchanged"
    assert comparison.precision in {"precise", "conservative"}


@pytest.mark.asyncio
async def test_v2_missing_schema_does_not_prove_downstream_unchanged():
    source = source_spec(
        "source",
        table="before",
        columns=[ColumnSpec(name="id", type="int")],
    )
    transform = transform_spec(
        "transform",
        "SELECT id FROM ${prefix}source",
    ).model_copy(update={"columns": [ColumnSpec(name="id", type="int")]})
    proposed_source = source.model_copy(update={"table": "after", "columns": None})

    result = await build_deployment_fingerprints(
        MagicMock(),
        spec_map(source, transform),
        [proposed_source, transform.model_copy(deep=True)],
        [],
        version=2,
        additional_target_names=[transform.rendered_name],
        only_proposed_names={source.rendered_name, transform.rendered_name},
        comparison_target_names=[transform.rendered_name],
    )

    assert isinstance(result, DeploymentFingerprintBuildResult)
    comparison = result.comparisons[transform.rendered_name]
    assert comparison.status == "indeterminate"
    assert comparison.precision == "unknown"
    assert comparison.reasons


@pytest.mark.asyncio
async def test_v2_failed_downstream_schema_has_no_proposed_fingerprint():
    source = source_spec(
        "source",
        columns=[ColumnSpec(name="id", type="int")],
    )
    transform = transform_spec(
        "transform",
        "SELECT id FROM ${prefix}source",
    ).model_copy(update={"columns": [ColumnSpec(name="id", type="int")]})

    result = await build_deployment_fingerprints(
        MagicMock(),
        spec_map(source, transform),
        [source.model_copy(deep=True), transform.model_copy(deep=True)],
        [],
        version=2,
        comparison_target_names=[transform.rendered_name],
        unknown_proposed_columns={transform.rendered_name},
    )

    assert transform.rendered_name in result.current
    assert transform.rendered_name not in result.proposed
    comparison = result.comparisons[transform.rendered_name]
    assert comparison.status == "indeterminate"
    assert comparison.reasons == ["proposed_schema_unavailable"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "state, reasons",
    [
        ("created", ["missing_current_fingerprint"]),
        ("deleted", ["missing_proposed_fingerprint"]),
        ("absent", ["missing_current_fingerprint", "missing_proposed_fingerprint"]),
    ],
)
async def test_v2_comparison_with_missing_snapshot_is_indeterminate(state, reasons):
    source = source_spec("source", columns=[ColumnSpec(name="id", type="int")])
    with patch(
        "datajunction_server.internal.deployment.fingerprints.Node.get_by_names",
        AsyncMock(return_value=[]),
    ):
        result = await build_deployment_fingerprints(
            MagicMock(),
            spec_map(source) if state == "deleted" else {},
            [source] if state == "created" else [],
            [source] if state == "deleted" else [],
            version=2,
            comparison_target_names=[source.rendered_name],
        )

    comparison = result.comparisons[source.rendered_name]
    assert comparison.status == "indeterminate"
    assert comparison.precision == "unknown"
    assert comparison.reasons == reasons


@pytest.mark.asyncio
async def test_v2_loaded_targets_use_separate_current_and_validated_schemas():
    from datajunction_server.semantic_fingerprints.v2 import SemanticGraphSnapshot
    from datajunction_server.semantic_fingerprints.v2_configured import (
        compute_configured_v2_fingerprints,
    )

    old_columns = [ColumnSpec(name="id", type="int")]
    new_columns = [ColumnSpec(name="id", type="bigint")]
    source = source_spec("source", columns=old_columns)
    proposed_source = source.model_copy(update={"columns": new_columns})
    # Impact propagation has already updated this ORM export's output types.
    transform = transform_spec(
        "transform",
        "SELECT id FROM ${prefix}source",
    ).model_copy(
        update={"columns": new_columns},
    )
    metric = MetricSpec(
        namespace="ns",
        name="total",
        query="SELECT SUM(id) FROM ${prefix}source",
    )
    cube = CubeSpec(namespace="ns", name="cube", metrics=[metric.rendered_name])
    untouched = source_spec("untouched", columns=old_columns)
    targets = spec_map(transform, cube, untouched)
    original = {name: spec.model_dump() for name, spec in targets.items()}
    target_nodes = []
    for spec in targets.values():
        node = MagicMock()
        node.to_spec = AsyncMock(return_value=spec)
        target_nodes.append(node)

    with patch(
        "datajunction_server.internal.deployment.fingerprints.Node.get_by_names",
        AsyncMock(return_value=target_nodes),
    ) as load:
        result = await build_deployment_fingerprints(
            MagicMock(),
            spec_map(source, metric),
            [proposed_source],
            [],
            version=2,
            comparison_target_names=targets,
            current_target_columns={
                transform.rendered_name: old_columns,
                cube.rendered_name: old_columns,
            },
            proposed_inferred_columns={
                transform.rendered_name: new_columns,
                cube.rendered_name: new_columns,
            },
        )

    load.assert_awaited_once()
    assert load.await_args.args[1] == sorted(targets)
    current_transform = transform.model_copy(update={"columns": old_columns})
    current = await compute_configured_v2_fingerprints(
        SemanticGraphSnapshot(
            spec_map(source, metric, current_transform, cube, untouched),
        ),
    )
    proposed = await compute_configured_v2_fingerprints(
        SemanticGraphSnapshot(
            spec_map(proposed_source, metric, transform, cube, untouched),
        ),
    )
    for name in targets:
        assert result.current[name] == current.nodes[name].full.fingerprint
        assert result.proposed[name] == proposed.nodes[name].full.fingerprint
        assert result.comparisons[name].status == (
            "unchanged" if name == untouched.rendered_name else "changed"
        )
    assert {name: spec.model_dump() for name, spec in targets.items()} == original


@pytest.mark.asyncio
@pytest.mark.parametrize("deleted", [False, True])
async def test_v2_context_extraction_failure_preserves_result_and_controls_logging(
    deleted,
    caplog,
):
    source = source_spec("source", columns=[ColumnSpec(name="id", type="int")])
    with patch(
        "datajunction_server.internal.deployment.fingerprints._v2_context_candidates",
        side_effect=ValueError("unavailable context"),
    ):
        result = await build_deployment_fingerprints(
            MagicMock(),
            spec_map(source),
            [] if deleted else [source],
            [source] if deleted else [],
            version=2,
        )

    if deleted:
        assert isinstance(result.current[source.rendered_name], SemanticFingerprint)
        assert result.proposed == {}
    else:
        assert isinstance(result.proposed[source.rendered_name], SemanticFingerprint)
    assert ("Semantic context extraction failed" in caplog.text) is not deleted


@pytest.mark.asyncio
async def test_component_comparison_requires_v2():
    with pytest.raises(ValueError, match="version 2"):
        await build_deployment_fingerprints(
            MagicMock(),
            {},
            [],
            [],
            comparison_target_names={"ns.metric"},
        )


def test_fingerprint_version_mismatch_is_indeterminate():
    comparison = _compare_v2_components(
        ComponentResult(
            SemanticFingerprint(version=1, digest="a" * 64),
            "precise",
        ),
        ComponentResult(
            SemanticFingerprint(version=2, digest="a" * 64),
            "precise",
        ),
    )

    assert comparison.status == "indeterminate"
    assert comparison.reasons == ["fingerprint_version_mismatch"]


async def test_build_deployment_fingerprints_only_proposed_names():
    """`only_proposed_names` must return exactly the same values as computing
    every submitted node's proposed fingerprint, just for a smaller set --
    it's a performance scope-down for a full-repo push, not a behavior
    change."""
    source = source_spec("source", table="table")
    unrelated = source_spec("unrelated", table="unrelated")
    downstream = transform_spec("downstream", "SELECT * FROM ${prefix}source")

    full_result = await build_deployment_fingerprints(
        MagicMock(),
        {},
        [source, unrelated, downstream],
        [],
    )
    scoped_result = await build_deployment_fingerprints(
        MagicMock(),
        {},
        [source, unrelated, downstream],
        [],
        only_proposed_names={downstream.rendered_name},
    )

    assert scoped_result.proposed == {
        downstream.rendered_name: full_result.proposed[downstream.rendered_name],
    }
    assert unrelated.rendered_name not in scoped_result.proposed
    assert source.rendered_name not in scoped_result.proposed


@pytest.mark.asyncio
async def test_build_deployment_fingerprints_loads_external_ancestors(session):
    transform = transform_spec(
        "external_child",
        "SELECT * FROM default.hard_hat",
    )
    build_result = await build_deployment_fingerprints(
        session,
        {},
        [transform],
        [],
    )

    assert (
        build_result.proposed[transform.rendered_name] != UNKNOWN_SEMANTIC_FINGERPRINT
    )
    assert build_result.proposed[transform.rendered_name] != local_node_fingerprint(
        transform,
    )

    unavailable = [
        transform_spec("missing_child", "SELECT * FROM missing.parent"),
        transform_spec("invalid_child", "SELECT ("),
    ]
    build_result = await build_deployment_fingerprints(
        session,
        {},
        unavailable,
        [],
    )
    assert build_result.proposed == {
        spec.rendered_name: UNKNOWN_SEMANTIC_FINGERPRINT for spec in unavailable
    }

    metric = MetricSpec(
        namespace="ns",
        name="external_metric",
        query="SELECT COUNT(*)",
    )
    cube = CubeSpec(
        namespace="ns",
        name="external_cube",
        metrics=["${prefix}external_metric"],
        filters=["default.hard_hat.address.city = 'LA'"],
    )
    build_result = await build_deployment_fingerprints(
        session,
        {},
        [metric, cube],
        [],
    )
    assert build_result.proposed[cube.rendered_name] != UNKNOWN_SEMANTIC_FINGERPRINT

    legacy = transform_spec("legacy", "SELECT (")
    build_result = await build_deployment_fingerprints(
        session,
        {legacy.rendered_name: legacy},
        [],
        [legacy],
    )
    assert build_result.current == {legacy.rendered_name: UNKNOWN_SEMANTIC_FINGERPRINT}

    build_result = await build_deployment_fingerprints(
        session,
        {},
        [],
        [],
        additional_target_names=["default.hard_hat"],
    )
    assert build_result.current["default.hard_hat"] != UNKNOWN_SEMANTIC_FINGERPRINT
    assert build_result.proposed["default.hard_hat"] != UNKNOWN_SEMANTIC_FINGERPRINT


@pytest.mark.asyncio
async def test_v2_deployment_fingerprints_load_external_metric_context():
    fact = source_spec(
        "fact",
        columns=[ColumnSpec(name="amount", type="double")],
    )
    metric = MetricSpec(
        namespace="ns",
        name="metric",
        query="SELECT SUM(amount) FROM ${prefix}fact",
        required_filters=[
            FilterRequirement(
                dimension=["external.dimension.value"],
                default="external.dimension.value = 'active'",
            ),
        ],
    )
    external_dimension = DimensionSpec(
        namespace="external",
        name="dimension",
        query="SELECT 'active' AS value",
        columns=[ColumnSpec(name="value", type="string")],
    )
    external_node = MagicMock()
    external_node.to_spec = AsyncMock(return_value=external_dimension)
    requested_names = []

    async def get_by_names(_session, names, **_kwargs):
        requested_names.extend(names)
        return [external_node] if external_dimension.rendered_name in names else []

    with patch(
        "datajunction_server.internal.deployment.fingerprints.Node.get_by_names",
        AsyncMock(side_effect=get_by_names),
    ):
        build_result = await build_deployment_fingerprints(
            MagicMock(),
            {},
            [fact, metric],
            [],
            version=2,
        )

    assert "external.dimension" in requested_names
    external_node.to_spec.assert_awaited_once()
    assert build_result.proposed[metric.rendered_name] == UNKNOWN_SEMANTIC_FINGERPRINT


@pytest.mark.asyncio
async def test_v2_deployment_context_loading_is_target_scoped():
    fact = source_spec(
        "fact",
        columns=[ColumnSpec(name="amount", type="double")],
    )
    unrelated_metric = MetricSpec(
        namespace="ns",
        name="unrelated_metric",
        query="SELECT SUM(amount) FROM ${prefix}fact",
        required_filters=[
            FilterRequirement(
                dimension=["external.dimension.value"],
                default="external.dimension.value = 'active'",
            ),
        ],
    )
    target = transform_spec("target", "SELECT amount FROM ${prefix}fact")
    get_by_names = AsyncMock(return_value=[])

    with patch(
        "datajunction_server.internal.deployment.fingerprints.Node.get_by_names",
        get_by_names,
    ):
        build_result = await build_deployment_fingerprints(
            MagicMock(),
            spec_map(fact, unrelated_metric),
            [target],
            [],
            only_proposed_names={target.rendered_name},
            version=2,
        )

    get_by_names.assert_not_awaited()
    assert build_result.current == {}
    assert set(build_result.proposed) == {target.rendered_name}


@pytest.mark.asyncio
async def test_v2_deployment_malformed_default_filter_fails_closed_without_mutation():
    fact = source_spec(
        "fact",
        columns=[ColumnSpec(name="amount", type="double")],
    )
    metric = MetricSpec(
        namespace="ns",
        name="metric",
        query="SELECT SUM(amount) FROM ${prefix}fact",
        required_filters=[
            FilterRequirement(
                dimension=["ns.dimension.value"],
                default="(",
            ),
        ],
    )
    original_metric = metric.model_dump()

    with patch(
        "datajunction_server.internal.deployment.fingerprints.Node.get_by_names",
        AsyncMock(return_value=[]),
    ):
        build_result = await build_deployment_fingerprints(
            MagicMock(),
            {},
            [fact, metric],
            [],
            version=2,
        )

    assert build_result.proposed[metric.rendered_name] == UNKNOWN_SEMANTIC_FINGERPRINT
    assert metric.model_dump() == original_metric


def test_seed_parent_cache_entry_is_idempotent():
    """A second call for a spec already in the cache is a no-op."""
    transform = transform_spec("cache_once", "SELECT * FROM ${prefix}source")
    cache = {}
    query_ast = transform.query_ast
    _seed_parent_cache_entry(transform, cache, query_ast)
    seeded = cache[id(transform)]

    _seed_parent_cache_entry(transform, cache, query_ast)
    assert cache[id(transform)] is seeded


def test_seed_parent_cache_from_pre_parsed_skips_stale_and_unmatched_entries():
    """An entry whose parsed text no longer matches the spec's own query
    text is skipped so a fresh parse is forced instead, and so is an entry
    whose name has no query-based spec."""
    metric = MetricSpec(
        namespace="ns",
        name="skip_metric",
        query="SELECT COUNT(*) FROM ${prefix}source",
    )
    transform = transform_spec("stale_text", "SELECT * FROM ${prefix}source")
    source = source_spec("a_source")
    specs = spec_map(metric, transform, source)
    cache: dict = {}
    pre_parsed = {
        metric.rendered_name: ReusableQuery("SELECT 1", MagicMock()),
        transform.rendered_name: ReusableQuery(
            "SELECT this text does not match",
            MagicMock(),
        ),
        source.rendered_name: ReusableQuery("SELECT 1", MagicMock()),
        "ns.not_in_the_deployment": ReusableQuery("SELECT 1", MagicMock()),
    }

    _seed_parent_cache_from_pre_parsed(specs, cache, pre_parsed)

    assert cache == {}


def test_seed_parent_cache_from_pre_parsed_aliases_metrics():
    """A metric reuses the parsed tree, with its alias set to the node name."""
    metric = MetricSpec(
        namespace="ns",
        name="reuse_metric",
        query="SELECT COUNT(*) AS other FROM ${prefix}source",
    )
    cache: dict = {}
    pre_parsed = {
        metric.rendered_name: ReusableQuery(
            metric.rendered_query,
            parse(metric.rendered_query),
        ),
    }

    _seed_parent_cache_from_pre_parsed(spec_map(metric), cache, pre_parsed)

    expected = NodeRevision.metric_alias_ast(
        metric.rendered_query,
        metric.rendered_name,
    )
    assert str(metric._query_ast) == str(expected)
    assert cache[id(metric)][0] == frozenset({"ns.source"})


@pytest.mark.asyncio
async def test_load_external_specs_logs_unparseable_external_dependency(caplog):
    """An external spec that fails to parse is still returned (so the
    deployment can report it as unavailable rather than erroring), and the
    failure is logged unless the name is in `ignored_parse_errors`."""
    broken = transform_spec("broken_external", "SELECT (", namespace="ext")
    fake_node = MagicMock()
    fake_node.to_spec = AsyncMock(return_value=broken)

    with patch(
        "datajunction_server.internal.deployment.fingerprints.Node.get_by_names",
        AsyncMock(return_value=[fake_node]),
    ):
        external = await _load_external_specs(
            MagicMock(),
            [broken.rendered_name],
            set(),
            ignored_parse_errors=set(),
            parent_cache={},
        )
    assert external == {broken.rendered_name: broken}
    assert "Semantic parent extraction failed" in caplog.text

    caplog.clear()
    with patch(
        "datajunction_server.internal.deployment.fingerprints.Node.get_by_names",
        AsyncMock(return_value=[fake_node]),
    ):
        await _load_external_specs(
            MagicMock(),
            [broken.rendered_name],
            set(),
            ignored_parse_errors={broken.rendered_name},
            parent_cache={},
        )
    assert "Semantic parent extraction failed" not in caplog.text


def test_semantic_fingerprint_graph_caches_whole_graph_result():
    """A second `.fingerprints()` call (no names) reuses the cached result
    instead of recomputing (`_evaluate`'s `target_names is None` branch)."""
    source = source_spec("cached_source", table="table")
    transform = transform_spec(
        "cached_transform",
        "SELECT * FROM ${prefix}cached_source",
    )
    graph = SemanticFingerprintGraph(spec_map(source, transform))

    first = graph.fingerprints()
    second = graph.fingerprints()
    assert second == first
    assert graph._fingerprints is not None

    # A subsequent scoped call also reuses the already-cached result.
    scoped = graph.fingerprints({transform.rendered_name})
    assert scoped[transform.rendered_name] == first[transform.rendered_name]


def test_fingerprinting_reuses_parsed_query_across_rendered_copies():
    metric = MetricSpec(
        namespace="ns",
        name="metric",
        query="SELECT COUNT(*) FROM ${prefix}source",
    )

    parse_cache._cache.clear()
    with patch(
        "datajunction_server.sql.parsing.cache.parse",
        wraps=parse,
    ) as parse_query:
        first = compose_node_fingerprint(metric, parent_fingerprints=[])
        second = compose_node_fingerprint(metric, parent_fingerprints=[])

    assert first == second
    assert parse_query.call_count == 1


def test_default_values_change_the_node_fingerprint():
    def fingerprint(**link_options):
        node = TransformSpec(
            namespace="ns",
            name="child",
            query="SELECT id FROM ${prefix}parent",
            dimension_links=[
                DimensionJoinLinkSpec(
                    dimension_node="ns.dim",
                    join_on="ns.child.id = ns.dim.id",
                    **link_options,
                ),
            ],
        )
        return compose_node_fingerprint(node, parent_fingerprints=[])

    base = fingerprint()
    assert base == fingerprint()
    with_values = fingerprint(default_values={"integer": -1})
    assert with_values != base
    assert with_values == fingerprint(default_values={"integer": -1})
    assert with_values != fingerprint(default_values={"integer": 0})
    assert with_values != fingerprint(default_values={"decimal": -1})
