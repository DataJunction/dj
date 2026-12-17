"""Metric outputs cannot serve as relational inputs to transforms or dimensions."""

import uuid
from unittest.mock import Mock

import pytest
from sqlalchemy import select

from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.errors import DJError, DJInvalidDeploymentConfig, ErrorCode
from datajunction_server.internal.deployment.orchestrator import DeploymentOrchestrator
from datajunction_server.internal.deployment.utils import DeploymentContext
from datajunction_server.internal.deployment.validation import (
    NodeSpecBulkValidator,
    NodeValidationResult,
    ValidationContext,
    bulk_validate_node_data,
)
from datajunction_server.internal.validation import (
    NodeValidator,
    parent_validation_errors,
    relational_metric_parent_error,
    validate_node_data,
    validate_node_data_v2,
)
from datajunction_server.models.deployment import (
    ColumnSpec,
    DeploymentSpec,
    DimensionSpec,
    MetricSpec,
    TransformSpec,
)
from datajunction_server.models.node import NodeRevisionBase, NodeStatus, NodeType


METRIC = "default.num_repair_orders"
SPECS = [TransformSpec, DimensionSpec]


@pytest.mark.parametrize(
    "node_type,parents,expected",
    [
        (NodeType.TRANSFORM, [], []),
        (
            NodeType.TRANSFORM,
            [("test.parent", NodeType.SOURCE, NodeStatus.INVALID)],
            [],
        ),
        (
            NodeType.TRANSFORM,
            [("test.parent", NodeType.TRANSFORM, NodeStatus.INVALID)],
            ["References invalid parent node(s) test.parent"],
        ),
        (
            NodeType.TRANSFORM,
            [("test.parent", NodeType.DIMENSION, NodeStatus.INVALID)],
            ["References invalid parent node(s) test.parent"],
        ),
        (
            NodeType.METRIC,
            [("test.parent", NodeType.METRIC, NodeStatus.VALID)],
            [],
        ),
        (
            NodeType.METRIC,
            [("test.parent", NodeType.METRIC, NodeStatus.INVALID)],
            ["References invalid parent node(s) test.parent"],
        ),
        (
            NodeType.DIMENSION,
            [("test.parent", NodeType.METRIC, NodeStatus.VALID)],
            [
                "Dimension node 'test.child' cannot read metric nodes: test.parent. "
                "Read from source, transform, or dimension nodes instead.",
            ],
        ),
        (
            NodeType.TRANSFORM,
            [
                ("test.z", NodeType.TRANSFORM, NodeStatus.INVALID),
                ("test.source", NodeType.SOURCE, NodeStatus.INVALID),
                ("test.a", NodeType.METRIC, NodeStatus.INVALID),
                ("test.z", NodeType.TRANSFORM, NodeStatus.INVALID),
            ],
            [
                "Transform node 'test.child' cannot read metric nodes: test.a. "
                "Read from source, transform, or dimension nodes instead.",
                "References invalid parent node(s) test.a, test.z",
            ],
        ),
    ],
    ids=[
        "empty",
        "invalid-source",
        "invalid-transform",
        "invalid-dimension",
        "valid-metric",
        "invalid-metric",
        "metric-input",
        "combined-errors",
    ],
)
@pytest.mark.parametrize("initial_status", [NodeStatus.VALID, NodeStatus.INVALID])
def test_parent_validation_agrees_across_authoring_and_deployments(
    node_type,
    parents,
    expected,
    initial_status,
):
    """Both callers preserve prior failures and report the same parent diagnostics."""
    revisions = [
        NodeRevision(name=name, type=kind, status=status)
        for name, kind, status in parents
    ]
    errors = parent_validation_errors("test.child", node_type, iter(revisions))
    assert [error.message for error in errors] == expected
    assert all(error.code == ErrorCode.INVALID_PARENT for error in errors)

    prior_errors = (
        [DJError(code=ErrorCode.TYPE_INFERENCE, message="Existing error")]
        if initial_status == NodeStatus.INVALID
        else []
    )
    authoring = NodeValidator(
        status=initial_status,
        errors=list(prior_errors),
        dependencies_map={revision: [] for revision in revisions},
    )
    authoring.validate_parents(NodeRevisionBase(name="test.child", type=node_type))

    nodes = {}
    for revision in revisions:
        node = Node(name=revision.name, type=revision.type)
        node.current = revision
        nodes[node.name] = node
    context = ValidationContext(session=Mock(), node_graph={}, dependency_nodes=nodes)
    spec_type = {
        NodeType.TRANSFORM: TransformSpec,
        NodeType.DIMENSION: DimensionSpec,
        NodeType.METRIC: MetricSpec,
    }[node_type]
    result = NodeValidationResult(
        spec=spec_type(name="test.child", query="SELECT 1"),
        status=initial_status,
        inferred_columns=[],
        errors=list(prior_errors),
        dependencies=[revision.name for revision in revisions],
    )
    NodeSpecBulkValidator(context)._validate_parents([result])

    assert authoring.errors == result.errors == prior_errors + errors
    assert (
        authoring.status
        == result.status
        == (NodeStatus.INVALID if expected else initial_status)
    )
    context.session.execute.assert_not_called()


def test_metric_parent_error_is_deterministic():
    error = relational_metric_parent_error(
        "test.child",
        NodeType.TRANSFORM,
        [
            ("test.z", NodeType.METRIC),
            ("test.source", NodeType.SOURCE),
            ("test.a", NodeType.METRIC),
            ("test.z", NodeType.METRIC),
        ],
    )
    assert error.code == ErrorCode.INVALID_PARENT
    assert error.message == (
        "Transform node 'test.child' cannot read metric nodes: test.a, test.z. "
        "Read from source, transform, or dimension nodes instead."
    )


@pytest.mark.parametrize("validator", [validate_node_data, validate_node_data_v2])
@pytest.mark.parametrize("node_type", [NodeType.TRANSFORM, NodeType.DIMENSION])
@pytest.mark.parametrize(
    "query",
    [
        f"SELECT 1 AS id FROM {METRIC}",
        f"SELECT 1 AS id FROM default.repair_orders r JOIN {METRIC} m ON 1 = 1",
        f"WITH m AS (SELECT * FROM {METRIC}) SELECT 1 AS id FROM m",
        f"SELECT 1 AS id FROM (SELECT * FROM {METRIC}) m",
    ],
)
async def test_validators_reject_metric_inputs(session, validator, node_type, query):
    result = await validator(
        NodeRevisionBase(name="default.invalid_relation", type=node_type, query=query),
        session,
    )
    assert result.status == NodeStatus.INVALID
    assert any(
        error.code == ErrorCode.INVALID_PARENT and METRIC in error.message
        for error in result.errors
    ), result.errors


@pytest.mark.parametrize("validator", [validate_node_data, validate_node_data_v2])
@pytest.mark.parametrize("node_type", [NodeType.TRANSFORM, NodeType.DIMENSION])
async def test_validators_reject_derived_metric_inputs(
    client,
    session,
    validator,
    node_type,
):
    response = await client.post(
        "/nodes/metric/",
        json={
            "name": "default.parent_type_derived",
            "query": f"SELECT {METRIC} + 1",
            "mode": "published",
        },
    )
    assert response.status_code == 201, response.text
    result = await validator(
        NodeRevisionBase(
            name="default.invalid_relation",
            type=node_type,
            query="SELECT 1 AS id FROM default.parent_type_derived",
        ),
        session,
    )
    assert result.status == NodeStatus.INVALID
    assert any(
        error.code == ErrorCode.INVALID_PARENT
        and "default.parent_type_derived" in error.message
        for error in result.errors
    ), result.errors


@pytest.mark.parametrize("validator", [validate_node_data, validate_node_data_v2])
@pytest.mark.parametrize(
    "parent_type",
    [NodeType.SOURCE, NodeType.TRANSFORM, NodeType.DIMENSION],
)
async def test_relational_inputs_remain_valid(session, validator, parent_type):
    parent = {
        NodeType.SOURCE: "default.repair_orders",
        NodeType.TRANSFORM: "default.repair_order_details",
        NodeType.DIMENSION: "default.hard_hat",
    }[parent_type]
    result = await validator(
        NodeRevisionBase(
            name="default.valid_relation",
            type=NodeType.TRANSFORM,
            query=f"SELECT 1 AS id FROM {parent}",
        ),
        session,
    )
    assert result.status == NodeStatus.VALID, result.errors


@pytest.mark.parametrize("node_type", ["transform", "dimension"])
async def test_authoring_blocks_publishing_but_preserves_drafts(client, node_type):
    name = "default.parent_type_child"
    valid_query = "SELECT 1 AS id FROM default.repair_orders"
    invalid_query = f"SELECT 1 AS id FROM {METRIC}"
    payload = {"name": name, "mode": "published", "query": invalid_query}
    if node_type == "dimension":
        payload["primary_key"] = ["id"]

    response = await client.post(f"/nodes/{node_type}/", json=payload)
    assert response.status_code == 422, response.text
    assert "cannot read metric nodes" in response.text
    assert (await client.get(f"/nodes/{name}/")).status_code == 404

    payload["query"] = valid_query
    response = await client.post(f"/nodes/{node_type}/", json=payload)
    assert response.status_code == 201, response.text
    version = response.json()["version"]

    response = await client.patch(f"/nodes/{name}/", json={"query": invalid_query})
    assert response.status_code == 422, response.text
    saved = (await client.get(f"/nodes/{name}/")).json()
    assert saved["query"] == valid_query
    assert saved["version"] == version
    assert saved["status"] == "valid"

    response = await client.patch(
        f"/nodes/{name}/",
        json={"query": invalid_query, "mode": "draft"},
    )
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "invalid"

    response = await client.post(f"/nodes/{name}/validate/")
    assert response.json()["status"] == "invalid", response.text
    assert "cannot read metric nodes" in response.text

    response = await client.patch(f"/nodes/{name}/", json={"mode": "published"})
    assert response.status_code == 422, response.text
    saved = (await client.get(f"/nodes/{name}/")).json()
    assert saved["mode"] == "draft"
    assert saved["status"] == "invalid"

    payload.update(
        name="default.parent_type_new_draft",
        mode="draft",
        query=invalid_query,
    )
    response = await client.post(f"/nodes/{node_type}/", json=payload)
    assert response.status_code == 201, response.text
    assert response.json()["status"] == "invalid"


@pytest.mark.parametrize("spec_type", SPECS)
@pytest.mark.parametrize("skip_validation", [False, True])
async def test_bulk_validation_checks_metric_inputs(
    session,
    spec_type,
    skip_validation,
):
    parent = await Node.get_by_name(session, METRIC)
    spec = spec_type(
        name="default.parent_type_child",
        query=f"SELECT 1 AS id FROM {METRIC}",
        columns=[ColumnSpec(name="id", type="int")],
        primary_key=["id"],
    )
    spec._skip_validation = skip_validation
    results = await bulk_validate_node_data(
        [spec],
        {spec.rendered_name: [METRIC]},
        session,
        {METRIC: parent},
    )
    assert results[0].status == NodeStatus.INVALID
    assert any(
        error.code == ErrorCode.INVALID_PARENT and METRIC in error.message
        for error in results[0].errors
    ), results[0].errors


@pytest.mark.parametrize("spec_type", SPECS)
@pytest.mark.parametrize("mode", ["draft", "published"])
@pytest.mark.parametrize("parent_source", ["existing", "same_deployment", "copy"])
@pytest.mark.parametrize("dry_run", [False, True])
async def test_deployment_enforces_metric_inputs(
    client,
    session,
    current_user,
    spec_type,
    mode,
    parent_source,
    dry_run,
):
    namespace = "parent_type_deploy"
    metric_name = METRIC if parent_source == "existing" else f"{namespace}.metric"
    child = spec_type(
        name="child",
        query=f"SELECT 1 AS id FROM {metric_name}",
        mode=mode,
        columns=[ColumnSpec(name="id", type="int")],
        primary_key=["id"],
    )
    nodes = [child]
    if parent_source != "existing":
        metric = MetricSpec(
            name="metric",
            query="SELECT COUNT(*) FROM default.repair_orders",
            mode="published",
        )
        nodes.insert(0, metric)
        if parent_source == "copy":
            metric.columns = [ColumnSpec(name="metric", type="bigint")]
            metric._skip_validation = True
            metric._upstream_names = ["default.repair_orders"]
            child._skip_validation = True
            child._upstream_names = [metric_name]

    orchestrator = DeploymentOrchestrator(
        deployment_spec=DeploymentSpec(namespace=namespace, nodes=nodes),
        deployment_id=str(uuid.uuid4()),
        session=session,
        context=DeploymentContext(current_user=current_user),
        dry_run=dry_run,
    )
    if mode == "published" and not dry_run:
        with pytest.raises(DJInvalidDeploymentConfig) as exc:
            await orchestrator.execute()
        assert any(
            error.code == ErrorCode.INVALID_PARENT and metric_name in error.message
            for error in exc.value.errors
        )
        # The deployment savepoint also rolls back an earlier metric level.
        names = await session.scalars(
            select(Node.name).where(Node.namespace == namespace),
        )
        assert names.all() == []
        return

    result = await orchestrator.execute()
    if dry_run:
        child_result = next(
            item for item in result.results if item.name == f"{namespace}.child"
        )
        assert child_result.status.value == "invalid"
        assert "cannot read metric nodes" in child_result.message
        names = await session.scalars(
            select(Node.name).where(Node.namespace == namespace),
        )
        assert names.all() == []
        return

    saved = await Node.get_by_name(session, f"{namespace}.child")
    assert saved.current.status == NodeStatus.INVALID
    assert saved.current.mode.value == "draft"


@pytest.mark.parametrize("node_type", ["transform", "dimension"])
async def test_missing_parent_resolving_to_metric_stays_invalid(client, node_type):
    response = await client.post(
        f"/nodes/{node_type}/",
        json={
            "name": "default.unresolved_metric_child",
            "query": "SELECT 1 AS id FROM default.eventual_metric",
            "mode": "draft",
            "primary_key": ["id"],
        },
    )
    assert response.status_code == 201, response.text
    assert response.json()["status"] == "invalid"

    response = await client.post(
        "/nodes/metric/",
        json={
            "name": "default.eventual_metric",
            "query": "SELECT COUNT(*) FROM default.repair_orders",
            "mode": "published",
        },
    )
    assert response.status_code == 201, response.text
    response = await client.get("/nodes/default.unresolved_metric_child/")
    assert response.json()["status"] == "invalid"
    response = await client.post("/nodes/default.unresolved_metric_child/validate/")
    assert "cannot read metric nodes" in response.text


async def test_rejected_deployment_preserves_published_revision(
    client,
    session,
    current_user,
):
    namespace = "publication_update"
    valid_query = "SELECT 1 AS id FROM default.repair_orders"

    async def deploy_query(query):
        return await DeploymentOrchestrator(
            deployment_spec=DeploymentSpec(
                namespace=namespace,
                nodes=[TransformSpec(name="child", mode="published", query=query)],
            ),
            deployment_id=str(uuid.uuid4()),
            session=session,
            context=DeploymentContext(current_user=current_user),
        ).execute()

    await deploy_query(valid_query)
    saved = await Node.get_by_name(session, f"{namespace}.child")
    version = saved.current_version
    revision_id = saved.current.id

    with pytest.raises(DJInvalidDeploymentConfig):
        await deploy_query("SELECT unknown_column FROM default.repair_orders")

    saved = await Node.get_by_name(session, f"{namespace}.child")
    assert saved.current_version == version
    assert saved.current.id == revision_id
    assert saved.current.query == valid_query
    assert saved.current.status == NodeStatus.VALID
