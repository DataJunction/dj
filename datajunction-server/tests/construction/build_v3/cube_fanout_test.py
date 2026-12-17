"""
Fan-out links in materialized cubes.

A link fans out when its declared cardinality says so, or when its join does not
bind the dimension's full primary key (a bridge joined on one side of its key).
A cube materialization writes one table at the grain of every cube dimension, so
a fan-out link repeats each fact row once per matching dimension row:

- materializing such a cube is rejected unless the author sets ``allow_fanout``;
- a materialized cube answers only the queries that include a dimension at or past
  each fan-out link (the warehouse then joins the link too); other queries go to
  the warehouse.

The model: ``v3.order_details`` links to the bridge ``v3.order_tag`` (key
``order_id, tag_id``) on ``order_id`` only, with the default cardinality, and the
bridge links to ``v3.tag``.
"""

import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import pytest_asyncio

from datajunction_server.construction.build_v3 import fanout
from datajunction_server.construction.build_v3.cube_matcher import (
    find_matching_cube,
    validate_pinned_cube_covers_filters,
)
from datajunction_server.construction.build_v3.dimensions import (
    decomposed_metric_inflates,
    describe_fanout_link,
    join_bound_dimension_columns,
    uncovered_primary_key,
)
from datajunction_server.construction.build_v3.fanout import (
    CubeFanoutRisk,
    cube_fanout_risks,
    fanout_blockers,
    raise_for_fanout,
)
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.errors import (
    DJInvalidInputException,
    DJWarning,
    ErrorCode,
)
from datajunction_server.models.cube_materialization import DruidCubeConfig
from datajunction_server.models.deployment import MaterializationSpec
from datajunction_server.models.materialization import MaterializationInfo
from datajunction_server.service_clients import QueryServiceClient
from datajunction_server.sql.parsing.backends.antlr4 import parse

CUBE_DIMS = ["v3.date.date_id[order]", "v3.tag.tag_name"]


def fanout_warnings(payload: dict) -> list[dict]:
    """The FANOUT_RISK warnings of a measures/metrics SQL response."""
    return [
        warning
        for warning in payload.get("warnings") or []
        if warning.get("code") == "FANOUT_RISK"
    ]


async def _post(client, path: str, payload: dict) -> None:
    response = await client.post(path, json=payload)
    assert response.status_code in (200, 201, 409), response.json()


@pytest_asyncio.fixture(scope="module")
async def bridge_model(module__client_with_build_v3):
    """Add the bridge ``v3.order_tag`` and the dimension ``v3.tag`` behind it."""
    client = module__client_with_build_v3
    for name, table, columns in [
        (
            "v3.src_order_tags",
            "order_tags",
            [{"name": "order_id", "type": "int"}, {"name": "tag_id", "type": "int"}],
        ),
        (
            "v3.src_tags",
            "tags",
            [{"name": "tag_id", "type": "int"}, {"name": "tag_name", "type": "string"}],
        ),
    ]:
        await _post(
            client,
            "/nodes/source/",
            {
                "name": name,
                "description": name,
                "columns": columns,
                "mode": "published",
                "catalog": "default",
                "schema_": "v3",
                "table": table,
            },
        )
    await _post(
        client,
        "/nodes/dimension/",
        {
            "name": "v3.order_tag",
            "description": "Bridge: one row per order and tag",
            "query": "SELECT order_id, tag_id FROM v3.src_order_tags",
            "primary_key": ["order_id", "tag_id"],
            "mode": "published",
        },
    )
    await _post(
        client,
        "/nodes/dimension/",
        {
            "name": "v3.tag",
            "description": "Tag dimension",
            "query": "SELECT tag_id, tag_name FROM v3.src_tags",
            "primary_key": ["tag_id"],
            "mode": "published",
        },
    )
    # The bridge link joins on order_id only and keeps the default cardinality.
    await _post(
        client,
        "/nodes/v3.order_details/link",
        {
            "dimension_node": "v3.order_tag",
            "join_type": "left",
            "join_on": "v3.order_details.order_id = v3.order_tag.order_id",
        },
    )
    # The same bridge joined on its full key (the tag pinned to a constant).
    await _post(
        client,
        "/nodes/v3.order_details/link",
        {
            "dimension_node": "v3.order_tag",
            "join_type": "left",
            "role": "first_tag",
            "join_on": (
                "v3.order_details.order_id = v3.order_tag.order_id "
                "AND v3.order_tag.tag_id = 1"
            ),
        },
    )
    await _post(
        client,
        "/nodes/v3.order_tag/link",
        {
            "dimension_node": "v3.tag",
            "join_type": "left",
            "join_on": "v3.order_tag.tag_id = v3.tag.tag_id",
        },
    )
    # A metric whose expression reads a bridge column: its build always joins the
    # bridge, whatever the query's dimensions.
    await _post(
        client,
        "/nodes/metric/",
        {
            "name": "v3.total_tag_ids",
            "description": "Sum of the tag ids of each order line",
            "query": "SELECT SUM(v3.order_tag.tag_id) FROM v3.order_details",
            "mode": "published",
        },
    )
    await _post(
        client,
        "/nodes/metric/",
        {
            "name": "v3.max_line_total",
            "description": "Largest line total (duplication does not change it)",
            "query": "SELECT MAX(line_total) FROM v3.order_details",
            "mode": "published",
        },
    )
    return client


async def _make_cube(
    client,
    name: str,
    metrics: list[str],
    dimensions: list[str] = CUBE_DIMS,
    availability: bool = False,
) -> None:
    """A cube with a temporal partition on the order date, optionally available."""
    await _post(
        client,
        "/nodes/cube/",
        {
            "name": name,
            "metrics": metrics,
            "dimensions": dimensions,
            "mode": "published",
            "description": name,
        },
    )
    response = await client.post(
        f"/nodes/{name}/columns/v3.date.date_id[order]/partition",
        json={"type_": "temporal", "granularity": "day", "format": "yyyyMMdd"},
    )
    assert response.status_code < 400, response.json()
    if availability:
        response = await client.post(
            f"/data/{name}/availability/",
            json={
                "catalog": "default",
                "schema_": "analytics",
                "table": name.replace(".", "_"),
                "valid_through_ts": int(time.time() * 1000),
            },
        )
        assert response.status_code == 200, response.json()


class TestJoinBoundDimensionColumns:
    """Which dimension columns a join condition binds to one value."""

    @pytest.mark.parametrize(
        ("join_sql", "node", "dimension", "bound"),
        [
            ("a.f.x = a.d.x", "a.f", "a.d", {"x"}),
            ("a.d.x = a.f.x AND a.f.y = a.d.y", "a.f", "a.d", {"x", "y"}),
            ("a.f.x = a.d.x AND (a.d.y = 1)", "a.f", "a.d", {"x", "y"}),
            ("a.f.x = a.d.x OR a.f.y = a.d.y", "a.f", "a.d", set()),
            (
                "a.f.x = a.d.x AND a.f.dt BETWEEN a.d.valid_from AND a.d.valid_to",
                "a.f",
                "a.d",
                {"x"},
            ),
            ("a.d.x = a.d.y", "a.f", "a.d", set()),
            ("CAST(a.f.x AS INT) = a.d.x", "a.f", "a.d", {"x"}),
            ("a.e.manager_id = a.e.employee_id", "a.e", "a.e", {"employee_id"}),
            ("", "a.f", "a.d", set()),
        ],
    )
    def test_bound_columns(self, join_sql, node, dimension, bound):
        assert join_bound_dimension_columns(join_sql, node, dimension) == bound


class TestFanoutDetection:
    """The ad-hoc build warns on a link that does not bind the dimension's key."""

    @pytest.mark.asyncio
    async def test_uncovered_key_warns(self, bridge_model):
        response = await bridge_model.get(
            "/sql/measures/v3/",
            params={"metrics": ["v3.total_revenue"], "dimensions": ["v3.tag.tag_name"]},
        )
        assert response.status_code == 200, response.json()
        warnings = fanout_warnings(response.json())
        assert len(warnings) == 1, response.json()
        assert (
            "v3.order_details -> v3.order_tag (join does not cover primary key "
            "column(s) tag_id)" in warnings[0]["message"]
        )
        assert warnings[0]["debug"]["links"] == [
            {
                "node": "v3.order_details",
                "dimension": "v3.order_tag",
                "role": None,
                "join_cardinality": "many_to_one",
                "uncovered_primary_key": ["tag_id"],
            },
        ]

    @pytest.mark.asyncio
    async def test_full_key_join_does_not_warn(self, bridge_model):
        response = await bridge_model.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.order_tag.tag_id[first_tag]"],
            },
        )
        assert response.status_code == 200, response.json()
        assert fanout_warnings(response.json()) == []

    @pytest.mark.asyncio
    async def test_query_without_the_bridge_does_not_warn(self, bridge_model):
        response = await bridge_model.get(
            "/sql/measures/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
            },
        )
        assert response.status_code == 200, response.json()
        assert fanout_warnings(response.json()) == []

    def test_describe_with_role_and_cardinality(self):
        assert (
            describe_fanout_link(
                {
                    "node": "a.f",
                    "dimension": "a.d",
                    "role": "r",
                    "join_cardinality": "one_to_many",
                    "uncovered_primary_key": ["k"],
                },
            )
            == "a.f -> a.d[r] (one_to_many; join does not cover primary key column(s) k)"
        )


class TestMaterializeRejectsFanout:
    """Materializing a cube across a fan-out link fails unless allowed."""

    @pytest.mark.asyncio
    async def test_fused_materialization_rejected(self, bridge_model):
        cube = "v3.fanout_cube_fused"
        await _make_cube(bridge_model, cube, ["v3.total_revenue", "v3.max_line_total"])
        response = await bridge_model.post(
            f"/nodes/{cube}/materialization/",
            json={"job": "druid_cube", "strategy": "full", "schedule": "@daily"},
        )
        assert response.status_code == 422, response.json()
        body = response.json()
        assert body["message"].startswith(
            f"Cube `{cube}` cannot be materialized: its dimensions are joined through "
            "fan-out link(s) [v3.order_details -> v3.order_tag (join does not cover "
            "primary key column(s) tag_id)], and duplicated rows inflate metric(s) "
            "v3.total_revenue.",
        )
        assert "allow_fanout: true" in body["message"]
        assert body["errors"][0]["code"] == "FANOUT_RISK"
        assert body["errors"][0]["debug"] == {
            "cube": cube,
            "links": [
                {
                    "node": "v3.order_details",
                    "dimension": "v3.order_tag",
                    "role": None,
                    "join_cardinality": "many_to_one",
                    "uncovered_primary_key": ["tag_id"],
                },
            ],
            "metrics": ["v3.total_revenue"],
        }

    @pytest.mark.asyncio
    async def test_fused_materialization_allowed(self, bridge_model):
        cube = "v3.fanout_cube_fused_allowed"
        await _make_cube(bridge_model, cube, ["v3.total_revenue"])
        response = await bridge_model.post(
            f"/nodes/{cube}/materialization/",
            json={
                "job": "druid_cube",
                "strategy": "full",
                "schedule": "@daily",
                "allow_fanout": True,
            },
        )
        assert response.status_code in (200, 201), response.json()
        node = (await bridge_model.get(f"/nodes/{cube}/")).json()
        assert [
            mat["config"].get("allow_fanout") for mat in node["materializations"]
        ] == [
            True,
        ]
        # The export carries the opt-out, so a push of what was pulled keeps it.
        spec = (await bridge_model.get("/namespaces/v3/export/spec")).json()
        exported = next(
            n
            for n in spec["nodes"]
            if n["name"] == "${prefix}fanout_cube_fused_allowed"
        )
        assert exported["materialization"]["allow_fanout"] is True

    @pytest.mark.asyncio
    async def test_metric_that_duplication_cannot_inflate_materializes(
        self,
        bridge_model,
    ):
        cube = "v3.fanout_cube_max_only"
        await _make_cube(bridge_model, cube, ["v3.max_line_total"])
        response = await bridge_model.post(
            f"/nodes/{cube}/materialization/",
            json={"job": "druid_cube", "strategy": "full", "schedule": "@daily"},
        )
        assert response.status_code in (200, 201), response.json()

    @pytest.mark.asyncio
    async def test_planner_materialization_rejected(self, bridge_model):
        cube = "v3.fanout_cube_planner"
        await _make_cube(bridge_model, cube, ["v3.total_revenue"])
        response = await bridge_model.post(
            f"/cubes/{cube}/materialize",
            json={"schedule": "@daily", "strategy": "full"},
        )
        assert response.status_code == 422, response.json()
        assert response.json()["errors"][0]["code"] == "FANOUT_RISK"

    @pytest.mark.asyncio
    async def test_planner_materialization_allowed(self, bridge_model, mocker):
        cube = "v3.fanout_cube_planner_allowed"
        await _make_cube(bridge_model, cube, ["v3.total_revenue"])
        mocker.patch.object(
            QueryServiceClient,
            "materialize_cube_v2",
            MagicMock(
                return_value=MaterializationInfo(
                    urls=["http://fake.url/job"],
                    output_tables=[],
                    workflow_names=[],
                ),
            ),
        )
        response = await bridge_model.post(
            f"/cubes/{cube}/materialize",
            json={"schedule": "@daily", "strategy": "full", "allow_fanout": True},
        )
        assert response.status_code == 200, response.json()


class TestRouteGuard:
    """A materialized cube answers only queries that cross its fan-out links."""

    @pytest_asyncio.fixture
    async def routed_cube(self, bridge_model, module__session):
        cube = "v3.fanout_cube_routed"
        await _make_cube(
            bridge_model,
            cube,
            ["v3.total_revenue", "v3.max_line_total"],
            availability=True,
        )
        module__session.expire_all()
        return cube

    @pytest.mark.asyncio
    async def test_query_without_the_fanout_dimension_skips_the_cube(
        self,
        routed_cube,
        module__session,
    ):
        assert (
            await find_matching_cube(
                module__session,
                metrics=["v3.total_revenue"],
                dimensions=["v3.date.date_id[order]"],
            )
            is None
        )

    @pytest.mark.asyncio
    async def test_query_with_the_fanout_dimension_uses_the_cube(
        self,
        routed_cube,
        module__session,
    ):
        cube = await find_matching_cube(
            module__session,
            metrics=["v3.total_revenue"],
            dimensions=CUBE_DIMS,
        )
        assert cube is not None and cube.name == routed_cube
        # A filter on the dimension crosses the link too.
        cube = await find_matching_cube(
            module__session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.date.date_id[order]"],
            filters=["v3.tag.tag_name = 'a'"],
        )
        assert cube is not None and cube.name == routed_cube

    @pytest.mark.asyncio
    async def test_metric_that_duplication_cannot_inflate_uses_the_cube(
        self,
        routed_cube,
        module__session,
    ):
        cube = await find_matching_cube(
            module__session,
            metrics=["v3.max_line_total"],
            dimensions=["v3.date.date_id[order]"],
        )
        assert cube is not None and cube.name == routed_cube

    @pytest.mark.asyncio
    async def test_metrics_sql_goes_to_the_warehouse(self, routed_cube, bridge_model):
        response = await bridge_model.get(
            "/sql/metrics/v3/",
            params={
                "metrics": ["v3.total_revenue"],
                "dimensions": ["v3.date.date_id[order]"],
                "use_materialized": True,
            },
        )
        assert response.status_code == 200, response.json()
        assert response.json().get("cube_name") is None

    @pytest.mark.asyncio
    async def test_pinned_cube_rejects_the_query(self, routed_cube, module__session):
        cube = await find_matching_cube(
            module__session,
            metrics=["v3.total_revenue"],
            dimensions=CUBE_DIMS,
        )
        with pytest.raises(DJInvalidInputException, match="inflated values"):
            await validate_pinned_cube_covers_filters(
                module__session,
                cube,
                ["v3.date.date_id[order]"],
                [],
                ["v3.total_revenue"],
            )
        await validate_pinned_cube_covers_filters(
            module__session,
            cube,
            ["v3.date.date_id[order]"],
            ["v3.tag.tag_name = 'a'"],
            ["v3.total_revenue"],
        )

    @pytest.mark.asyncio
    async def test_risks_are_computed_once_per_availability(
        self,
        routed_cube,
        module__session,
        mocker,
    ):
        spy = mocker.spy(fanout, "_compute_cube_fanout_risks")
        cube = await find_matching_cube(
            module__session,
            metrics=["v3.total_revenue"],
            dimensions=CUBE_DIMS,
        )
        first = await cube_fanout_risks(module__session, cube)
        second = await cube_fanout_risks(module__session, cube)
        assert (
            first
            == second
            == (
                CubeFanoutRisk(
                    parent="v3.order_details",
                    link=(
                        "v3.order_details -> v3.order_tag (join does not cover primary "
                        "key column(s) tag_id)"
                    ),
                    dimensions=frozenset({"v3.tag.tag_name"}),
                    metrics=frozenset({"v3.total_revenue"}),
                ),
            )
        )
        assert spy.call_count <= 1

    @pytest.mark.asyncio
    async def test_cache_is_bounded(self, routed_cube, module__session, monkeypatch):
        monkeypatch.setattr(fanout, "_RISK_CACHE_SIZE", 0)
        cube = await find_matching_cube(
            module__session,
            metrics=["v3.total_revenue"],
            dimensions=CUBE_DIMS,
        )
        fanout._RISK_CACHE.clear()
        await cube_fanout_risks(module__session, cube)
        assert len(fanout._RISK_CACHE) == 0

    @pytest.mark.asyncio
    async def test_cube_without_availability_is_not_cached(
        self,
        bridge_model,
        module__session,
    ):
        cube_name = "v3.fanout_cube_unavailable"
        await _make_cube(bridge_model, cube_name, ["v3.total_revenue"])
        module__session.expire_all()
        cube = await Node.get_by_name(
            module__session,
            cube_name,
            options=Node.cube_load_options(),
        )
        revision: NodeRevision = cube.current
        await module__session.refresh(revision, ["availability"])
        fanout._RISK_CACHE.clear()
        risks = await cube_fanout_risks(module__session, revision)
        assert [risk.dimensions for risk in risks] == [frozenset({"v3.tag.tag_name"})]
        assert len(fanout._RISK_CACHE) == 0


class TestRouteGuardEdges:
    """Cubes with no inflating metric, or a fan-out join that no dimension covers."""

    @pytest.mark.asyncio
    async def test_cube_with_no_inflating_metric_has_no_risk(
        self,
        bridge_model,
        module__session,
    ):
        cube_name = "v3.fanout_cube_routed_max"
        await _make_cube(
            bridge_model,
            cube_name,
            ["v3.max_line_total"],
            availability=True,
        )
        module__session.expire_all()
        cube = await find_matching_cube(
            module__session,
            metrics=["v3.max_line_total"],
            dimensions=["v3.date.date_id[order]"],
        )
        assert cube is not None and cube.name == cube_name
        assert await cube_fanout_risks(module__session, cube) == ()

    @pytest.mark.asyncio
    async def test_metric_expression_fanout_blocks_every_query(
        self,
        bridge_model,
        module__session,
    ):
        """
        The cube's build joins the bridge for `v3.total_tag_ids`, so its rows repeat
        `v3.total_revenue` even at the cube's full grain. No dimension covers that.
        """
        cube_name = "v3.fanout_cube_expression"
        await _make_cube(
            bridge_model,
            cube_name,
            ["v3.total_revenue", "v3.total_tag_ids"],
            dimensions=["v3.date.date_id[order]"],
            availability=True,
        )
        module__session.expire_all()
        assert (
            await find_matching_cube(
                module__session,
                metrics=["v3.total_revenue"],
                dimensions=["v3.date.date_id[order]"],
            )
            is None
        )
        cube = await find_matching_cube(
            module__session,
            metrics=["v3.total_revenue"],
            dimensions=["v3.date.date_id[order]"],
            require_availability=False,
        )
        assert cube is not None and cube.name == cube_name
        risks = await cube_fanout_risks(module__session, cube)
        assert [(risk.dimensions, risk.metrics) for risk in risks] == [
            (frozenset(), frozenset({"v3.total_revenue", "v3.total_tag_ids"})),
        ]


class TestFanoutHelpers:
    """Pure helpers."""

    def test_blockers(self):
        risk = CubeFanoutRisk(
            parent="f",
            link="f -> d (x)",
            dimensions=frozenset({"d.a"}),
            metrics=frozenset({"m"}),
        )
        assert fanout_blockers((risk,), ["m"], {"f.day"}) == [risk]
        assert fanout_blockers((risk,), ["m"], {"f.day", "d.a"}) == []
        assert fanout_blockers((risk,), ["other"], {"f.day"}) == []

    def test_raise_for_fanout_ignores_other_warnings_and_opt_out(self):
        warning = DJWarning(
            code=ErrorCode.FANOUT_RISK,
            message="fan-out",
            debug={
                "links": [
                    {
                        "node": "f",
                        "dimension": "d",
                        "role": None,
                        "join_cardinality": "one_to_many",
                        "uncovered_primary_key": [],
                    },
                ],
                "metrics": ["m"],
            },
        )
        raise_for_fanout("c", [DJWarning(message="other")], allow_fanout=False)
        raise_for_fanout("c", [warning], allow_fanout=True)
        with pytest.raises(
            DJInvalidInputException,
            match=r"\[f -> d \(one_to_many\)\]",
        ):
            raise_for_fanout("c", [warning], allow_fanout=False)

    def test_druid_cube_config_dumps_allow_fanout_only_when_set(self):
        fields = {
            "cube": {"name": "c", "version": "v1.0"},
            "dimensions": [],
            "metrics": [],
            "measures_materializations": [],
            "combiners": [],
        }
        assert "allow_fanout" not in DruidCubeConfig(**fields).model_dump()
        assert DruidCubeConfig(**fields, allow_fanout=True).model_dump()["allow_fanout"]

    def test_dimension_without_primary_key_is_not_checked(self):
        link = SimpleNamespace(
            dimension=SimpleNamespace(
                name="a.d",
                current=SimpleNamespace(primary_key=lambda: []),
            ),
            node_revision=SimpleNamespace(name="a.f"),
            join_sql="a.f.x = a.d.y",
        )
        assert uncovered_primary_key(SimpleNamespace(nodes={}), link) == ()

    @pytest.mark.parametrize(
        ("query", "inflates"),
        [
            ("SELECT SUM(x) FROM a.t", True),
            ("SELECT MAX(x) FROM a.t", False),
        ],
    )
    def test_metric_without_components_reads_its_query(self, query, inflates):
        info = SimpleNamespace(components=[], derived_ast=parse(query))
        assert decomposed_metric_inflates(info) is inflates

    def test_materialization_spec_reads_false_as_unset(self):
        assert MaterializationSpec(schedule="@daily", allow_fanout=False) == (
            MaterializationSpec(schedule="@daily")
        )
        assert MaterializationSpec(schedule="@daily", allow_fanout=True).allow_fanout
