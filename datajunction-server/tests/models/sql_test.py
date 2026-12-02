"""Execution metadata on SQL responses."""

from datetime import datetime, timezone

import pytest

from datajunction_server.api.djsql import TranslatedDJSQL
from datajunction_server.api.semantic_layer import GeneratedSQLResponse
from datajunction_server.database.materialization import Materialization
from datajunction_server.database.node import NodeRevision
from datajunction_server.internal.sql import build_row_count_sql
from datajunction_server.construction.build_v3.node_query import (
    project_dimension_values_sql,
)
from datajunction_server.construction.build_v3.types import GeneratedSQL as BuildSQL
from datajunction_server.models.metric import TranslatedSQL, V3TranslatedSQL
from datajunction_server.models.sql import (
    CombinedMeasuresSQLResponse,
    GeneratedSQL,
    MeasuresSQLResponse,
)
from datajunction_server.models.dialect import Dialect
from datajunction_server.sql.parsing import ast


@pytest.mark.parametrize(
    "model,fields",
    [
        (TranslatedSQL, {"sql": "SELECT 1"}),
        (
            GeneratedSQL,
            {"sql": "SELECT 1", "node": {"name": "test", "version": "v1.0"}},
        ),
        (V3TranslatedSQL, {"sql": "SELECT 1", "columns": []}),
        (TranslatedDJSQL, {"sql": "SELECT 1", "columns": []}),
        (GeneratedSQLResponse, {"sql": "SELECT 1", "columns": [], "cube_name": None}),
        (
            MeasuresSQLResponse,
            {"grain_groups": [], "metric_formulas": [], "requested_dimensions": []},
        ),
        (
            CombinedMeasuresSQLResponse,
            {
                "sql": "SELECT 1",
                "columns": [],
                "grain": [],
                "grain_groups_combined": 0,
                "use_preagg_tables": False,
                "source_tables": [],
            },
        ),
    ],
)
@pytest.mark.parametrize(
    "dialect,cluster,expected",
    [
        ("druid", None, "datajunction"),
        ("druid", "prod", "prod"),
        ("trino", "prod", None),
    ],
)
def test_sql_response_druid_cluster(model, fields, dialect, cluster, expected):
    response = model(**fields, dialect=dialect, druid_cluster=cluster)
    assert response.model_dump(mode="json")["druid_cluster"] == expected
    assert (
        model.model_validate_json(response.model_dump_json()).druid_cluster == expected
    )


@pytest.mark.parametrize(
    "config",
    [{}, {"platform": None}, {"platform": {}}, {"platform": {"druid_cluster": "prod"}}],
)
def test_cube_druid_cluster(config):
    revision = NodeRevision(
        materializations=[Materialization(name="active", config=config)],
    )
    assert revision.druid_cluster == (
        (config.get("platform") or {}).get("druid_cluster") or "datajunction"
    )


def test_cube_cluster_ignores_deactivated_materializations():
    revision = NodeRevision(
        materializations=[
            Materialization(
                name="a_old",
                config={"platform": {"druid_cluster": "old"}},
                deactivated_at=datetime.now(timezone.utc),
            ),
            Materialization(
                name="b_current",
                config={"platform": {"druid_cluster": "prod"}},
            ),
        ],
    )
    assert revision.druid_cluster == "prod"
    assert NodeRevision(materializations=[]).druid_cluster == "datajunction"


def test_sql_wrappers_preserve_druid_cluster():
    generated = BuildSQL(
        query=ast.Query(select=ast.Select(projection=[ast.Number(1)])),
        columns=[],
        dialect=Dialect.DRUID,
        cube_name="test.cube",
        druid_cluster="prod",
    )
    for wrapped in [
        build_row_count_sql(generated),
        project_dimension_values_sql(generated, []),
    ]:
        assert wrapped.druid_cluster == "prod"
        assert wrapped.cube_name == "test.cube"
