"""SQL ancestry alone cannot establish a configured dimension binding."""

from datajunction_server.models.deployment import (
    ColumnSpec,
    DimensionJoinLinkSpec,
    TransformSpec,
)
from datajunction_server.semantic_fingerprints.v2 import compare_components
from tests.internal.deployment.configured_fingerprint_specs import (
    configured_graph_specs,
)
from tests.internal.deployment.fingerprints_v2_configured_test import evaluate


def _evaluate(key="manager_id", dimension="ns.manager.name"):
    specs = configured_graph_specs(include_region=False, include_debug_column=False)
    employee = specs["ns.fact"]
    employee.columns = [
        ColumnSpec(name=name, type="bigint") for name in ("employee_id", "manager_id")
    ]
    employee.dimension_links = [
        DimensionJoinLinkSpec(
            dimension_node="ns.manager",
            role="manager",
            join_on=f"ns.fact.{key} = ns.manager.id",
        ),
    ]
    manager = specs.pop("ns.country")
    manager.name = "ns.manager"
    payroll = TransformSpec(
        name="ns.payroll",
        query="SELECT e.employee_id FROM ns.fact e LEFT JOIN ns.manager m ON e.employee_id = m.id",
        columns=[employee.columns[0]],
        primary_key=["employee_id"],
    )
    metric = specs["ns.total"]
    metric.query = "SELECT COUNT(*) FROM ns.payroll"
    metric.required_dimensions = [dimension]
    specs["ns.by_country"].dimensions = [dimension]
    specs.update({"ns.manager": manager, "ns.payroll": payroll})
    return evaluate(specs)


def test_grouping_uses_resolved_dimension_bindings():
    for dimension, expected in (
        ("ns.manager.name", "indeterminate"),
        ("ns.manager.name[manager]", "changed"),
        ("ns.payroll.employee_id", "unchanged"),
    ):
        before = _evaluate(dimension=dimension)
        after = _evaluate(key="employee_id", dimension=dimension)

        for name in ("ns.total", "ns.by_country"):
            previous = before.nodes[name]
            assert (previous.full.digest is not None) == (expected != "indeterminate")
            assert compare_components(previous.full, after.nodes[name].full) == expected
        if expected == "indeterminate":
            assert (
                "planner_dimension_binding_unavailable"
                in before.nodes["ns.total"].reasons
            )
