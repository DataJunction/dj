"""Tests for cube materialization models."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from datajunction_server.database.column import Column
from datajunction_server.database.partition import Partition
from datajunction_server.errors import DJInvalidInputException
from datajunction_server.materialization.jobs.cube_materialization import (
    DruidCubeMaterializationJob,
)
from datajunction_server.models.cube_materialization import (
    CombineMaterialization,
    DruidCubeConfig,
    DruidCubeMaterializationInput,
    DruidCubeV3Config,
    MeasuresMaterialization,
    PreAggTableInfo,
    UpsertCubeMaterialization,
    materialized_table_name,
    version_from_materialized_table,
)
from datajunction_server.models.decompose import (
    Aggregability,
    AggregationRule,
    MetricComponent,
)
from datajunction_server.models.materialization import MaterializationStrategy
from datajunction_server.models.node_type import NodeNameVersion
from datajunction_server.models.partition import Granularity, PartitionType
from datajunction_server.database.user import PrincipalKind
from datajunction_server.models.cube_materialization import PrincipalRef
from datajunction_server.models.query import ColumnMetadata
from datajunction_server.utils import get_settings


def _temporal_partition(name: str, dimension_column: str | None) -> Column:
    column = Column(name=name, dimension_column=dimension_column)
    column.partition = Partition(
        type_=PartitionType.TEMPORAL,
        format="yyyyMMdd",
        granularity=Granularity.DAY,
    )
    return column


def _fake_revision(
    owners: list[tuple[str, PrincipalKind]] | None = None,
    custom_metadata: dict | None = None,
) -> SimpleNamespace:
    """
    The slice of a cube's revision that `schedule()` reads: who owns the node and what
    kind of principal each owner is, plus whatever opaque metadata is hanging off the
    revision.
    """
    return SimpleNamespace(
        node=SimpleNamespace(
            owners=[
                SimpleNamespace(username=username, kind=kind)
                for username, kind in owners or []
            ],
        ),
        custom_metadata=custom_metadata,
    )


def test_druid_cube_materialization_job_passes_lookback_window():
    """
    The legacy Druid cube scheduler should preserve the configured lookback
    window when it hands off to the query service.
    """
    cube_config = DruidCubeConfig(
        cube=NodeNameVersion(name="default.repairs_cube", version="v1.0"),
        dimensions=[],
        metrics=[],
        measures_materializations=[],
        combiners=[],
        lookback_window="7 DAY",
    )
    materialization = SimpleNamespace(
        name="druid_cube__incremental_time__default.repair_orders_fact.order_date",
        config=cube_config.model_dump(),
        strategy=MaterializationStrategy.INCREMENTAL_TIME,
        schedule="@daily",
        job="DruidCubeMaterializationJob",
        node_revision=_fake_revision(),
    )
    query_service_client = Mock()

    DruidCubeMaterializationJob().schedule(materialization, query_service_client)

    materialization_input = query_service_client.materialize_cube.call_args.kwargs[
        "materialization_input"
    ]
    assert isinstance(materialization_input, DruidCubeMaterializationInput)
    assert materialization_input.lookback_window == "7 DAY"


def test_druid_cube_materialization_job_defaults_retention():
    """
    A config with no retention -- including one persisted before the field existed --
    still hands the query service the default, which is what keeps Druid from
    rejecting an ingest that reaches further back than the cluster default allows.
    """
    cube = NodeNameVersion(name="default.repairs_cube", version="v1.0")
    config = DruidCubeConfig(
        cube=cube,
        dimensions=[],
        metrics=[],
        measures_materializations=[],
        combiners=[],
    ).model_dump()
    del config["retention"]
    materialization = SimpleNamespace(
        name="druid_cube__full",
        config=config,
        strategy=MaterializationStrategy.FULL,
        schedule="@daily",
        job="DruidCubeMaterializationJob",
        node_revision=_fake_revision(),
    )
    query_service_client = Mock()

    DruidCubeMaterializationJob().schedule(materialization, query_service_client)

    assert query_service_client.materialize_cube.call_args.kwargs[
        "materialization_input"
    ] == DruidCubeMaterializationInput(
        name="druid_cube__full",
        cube=cube,
        dimensions=[],
        metrics=[],
        strategy=MaterializationStrategy.FULL,
        schedule="@daily",
        job="DruidCubeMaterializationJob",
        lookback_window="1 DAY",
        retention="400 DAYS",
        measures_materializations=[],
        combiners=[],
    )


def _cube_materialization_input(**overrides) -> DruidCubeMaterializationInput:
    """The payload for a minimal cube, with the fields under test overridden."""
    return DruidCubeMaterializationInput(
        name="druid_cube__full",
        cube=NodeNameVersion(name="default.repairs_cube", version="v1.0"),
        dimensions=[],
        metrics=[],
        strategy=MaterializationStrategy.FULL,
        schedule="@daily",
        job="DruidCubeMaterializationJob",
        lookback_window="1 DAY",
        retention="400 DAYS",
        measures_materializations=[],
        combiners=[],
        **overrides,
    )


def _schedule_minimal_cube(
    revision: SimpleNamespace,
    **config_overrides,
) -> DruidCubeMaterializationInput:
    """Schedule a minimal cube materialization off the given revision."""
    config = DruidCubeConfig(
        cube=NodeNameVersion(name="default.repairs_cube", version="v1.0"),
        dimensions=[],
        metrics=[],
        measures_materializations=[],
        combiners=[],
        **config_overrides,
    )
    materialization = SimpleNamespace(
        name="druid_cube__full",
        config=config.model_dump(),
        strategy=MaterializationStrategy.FULL,
        schedule="@daily",
        job="DruidCubeMaterializationJob",
        node_revision=revision,
    )
    query_service_client = Mock()
    DruidCubeMaterializationJob().schedule(materialization, query_service_client)  # type: ignore[arg-type]
    return query_service_client.materialize_cube.call_args.kwargs[
        "materialization_input"
    ]


def test_druid_cube_materialization_job_passes_owners_and_custom_metadata():
    """
    The query service is told who owns the cube, so the workflow it creates can be
    attributed to someone -- a scheduled build has no caller to attribute it to. The
    revision's `custom_metadata` rides along untouched, which is what lets a
    deployment-specific consumer read something out of it without a change here.
    """
    assert _schedule_minimal_cube(
        _fake_revision(
            # Deliberately out of order: the payload sorts, so the same set of owners
            # always serializes the same way.
            owners=[
                ("dj@example.com", PrincipalKind.USER),
                ("anaghshineh@example.com", PrincipalKind.USER),
            ],
            custom_metadata={
                "ownership_override": {"team": "metrics"},
                "nested": [1, {"two": None}],
            },
        ),
    ) == _cube_materialization_input(
        owners=[
            PrincipalRef(username="anaghshineh@example.com", kind=PrincipalKind.USER),
            PrincipalRef(username="dj@example.com", kind=PrincipalKind.USER),
        ],
        custom_metadata={
            "ownership_override": {"team": "metrics"},
            "nested": [1, {"two": None}],
        },
    )


def test_druid_cube_materialization_job_says_what_kind_each_owner_is():
    """
    An owner reaches the query service as a name *and* a kind.

    The consumer routes on the kind: a group and an individual are handed to different
    destinations downstream, and the one for individuals checks that what it was given
    is email-shaped, which a group handle is not. Flattening owners to bare names would
    leave it guessing from the string.
    """
    assert _schedule_minimal_cube(
        _fake_revision(
            owners=[
                ("data-eng-team", PrincipalKind.GROUP),
                ("anaghshineh@example.com", PrincipalKind.USER),
            ],
        ),
    ).owners == [
        PrincipalRef(username="anaghshineh@example.com", kind=PrincipalKind.USER),
        PrincipalRef(username="data-eng-team", kind=PrincipalKind.GROUP),
    ]


def test_druid_cube_materialization_job_carries_a_service_account_owner():
    """
    A service account owns nodes the way a person does, and is neither a person nor a
    group to the consumer, so it travels as itself.
    """
    assert _schedule_minimal_cube(
        _fake_revision(owners=[("etl-bot", PrincipalKind.SERVICE_ACCOUNT)]),
    ).owners == [PrincipalRef(username="etl-bot", kind=PrincipalKind.SERVICE_ACCOUNT)]


def test_druid_cube_materialization_job_orders_owners_by_username():
    """
    Owners come off a relationship, which has no promised order, so the payload sorts
    them. Two builds of an unchanged cube then produce byte-identical attribution
    rather than a list that shuffles with whatever the database returned.

    Username is the sort key and nothing else: it is unique across principals, so the
    order is total, and it does not group by kind, which would make adding one group
    owner reshuffle everyone.
    """
    assert _schedule_minimal_cube(
        _fake_revision(
            owners=[
                ("zoe@example.com", PrincipalKind.USER),
                ("data-eng-team", PrincipalKind.GROUP),
                ("etl-bot", PrincipalKind.SERVICE_ACCOUNT),
                ("adrian@example.com", PrincipalKind.USER),
            ],
        ),
    ).owners == [
        PrincipalRef(username="adrian@example.com", kind=PrincipalKind.USER),
        PrincipalRef(username="data-eng-team", kind=PrincipalKind.GROUP),
        PrincipalRef(username="etl-bot", kind=PrincipalKind.SERVICE_ACCOUNT),
        PrincipalRef(username="zoe@example.com", kind=PrincipalKind.USER),
    ]


def test_druid_cube_materialization_job_without_owners_or_custom_metadata():
    """
    An unowned cube with nothing in `custom_metadata` still materializes: the payload
    carries an empty list and a null rather than refusing to build.
    """
    assert _schedule_minimal_cube(
        _fake_revision(),
    ) == _cube_materialization_input(owners=[], custom_metadata=None)


def test_attribution_fields_stay_off_the_persisted_config():
    """
    Owners and `custom_metadata` belong to the payload and to nothing else.

    Whether a materialization needs re-pushing is decided by diffing the persisted
    config -- `reconcile_declared_materialization` compares it field for field, and so
    does `POST /nodes/{name}/materialization/` -- so every field on the config feeds
    rebuild decisions. Correct for `retention`, whose change really does have to reach
    Druid; wrong for attribution, where an owner rename would tear down a live
    workflow and re-create an identical one.
    """
    attribution = {"owners", "custom_metadata"}
    assert attribution & set(DruidCubeMaterializationInput.model_fields) == attribution
    assert attribution & set(DruidCubeConfig.model_fields) == set()
    assert attribution & set(UpsertCubeMaterialization.model_fields) == set()


def test_druid_cube_materialization_job_passes_platform_settings():
    """
    `platform` reaches the query service word for word, including nested values
    and nulls, so a consumer reads settings DJ knows nothing about.
    """
    assert _schedule_minimal_cube(
        _fake_revision(),
        platform={"wait_for_vtts": False, "nested": {"pool": None}},
    ) == _cube_materialization_input(
        owners=[],
        platform={"wait_for_vtts": False, "nested": {"pool": None}},
    )


def test_druid_cube_materialization_job_without_platform_settings():
    """A config with no `platform` -- including an older one -- hands over a null."""
    config = DruidCubeConfig(
        cube=NodeNameVersion(name="default.repairs_cube", version="v1.0"),
        dimensions=[],
        metrics=[],
        measures_materializations=[],
        combiners=[],
    ).model_dump()
    del config["platform"]
    materialization = SimpleNamespace(
        name="druid_cube__full",
        config=config,
        strategy=MaterializationStrategy.FULL,
        schedule="@daily",
        job="DruidCubeMaterializationJob",
        node_revision=_fake_revision(),
    )
    query_service_client = Mock()

    DruidCubeMaterializationJob().schedule(materialization, query_service_client)

    assert query_service_client.materialize_cube.call_args.kwargs[
        "materialization_input"
    ] == _cube_materialization_input(owners=[])


def _combiner(**overrides) -> CombineMaterialization:
    """A combiner stage that can build a Druid spec, with fields overridden."""
    return CombineMaterialization(
        node=NodeNameVersion(name="default.repairs_cube", version="v1.0"),
        columns=[ColumnMetadata(name="order_date", type="int")],
        grain=["order_date"],
        dimensions=["order_date"],
        measures=[],
        timestamp_column="order_date",
        timestamp_format="yyyyMMdd",
        granularity=Granularity.DAY,
        **overrides,
    )


def test_combiner_merges_druid_overrides():
    """
    An override lands on the leaf it names and leaves the generated spec's other
    settings standing, and a new branch is added whole.
    """
    combiner = _combiner(
        druid_overrides={
            "dataSchema": {"granularitySpec": {"segmentGranularity": "HOUR"}},
            "tuningConfig": {"partitionsSpec": {"targetRowsPerSegment": 1000000}},
            "ioConfig": {"appendToExisting": True},
        },
    )
    prefix = get_settings().druid_datasource_prefix
    generated = {
        "dataSchema": {
            "dataSource": f"{prefix}{combiner.output_table_name}",
            "parser": {
                "parseSpec": {
                    "format": "parquet",
                    "dimensionsSpec": {"dimensions": ["order_date"]},
                    "timestampSpec": {"column": "order_date", "format": "yyyyMMdd"},
                },
            },
            "metricsSpec": [],
            "granularitySpec": {
                "type": "uniform",
                "segmentGranularity": "DAY",
                "intervals": [],
            },
        },
        "tuningConfig": {
            "partitionsSpec": {"targetPartitionSize": 5000000, "type": "hashed"},
            "useCombiner": True,
            "type": "hadoop",
        },
    }
    assert (
        combiner.model_copy(
            update={"druid_overrides": None},
        ).build_druid_spec()
        == generated
    )

    merged = combiner.build_druid_spec()
    assert merged == {
        "dataSchema": {
            "dataSource": f"{prefix}{combiner.output_table_name}",
            "parser": {
                "parseSpec": {
                    "format": "parquet",
                    "dimensionsSpec": {"dimensions": ["order_date"]},
                    "timestampSpec": {"column": "order_date", "format": "yyyyMMdd"},
                },
            },
            "metricsSpec": [],
            "granularitySpec": {
                "type": "uniform",
                "segmentGranularity": "HOUR",
                "intervals": [],
            },
        },
        "tuningConfig": {
            "partitionsSpec": {
                "type": "hashed",
                "targetRowsPerSegment": 1000000,
            },
            "useCombiner": True,
            "type": "hadoop",
        },
        "ioConfig": {"appendToExisting": True},
    }


@pytest.mark.parametrize(
    "override, expected",
    [
        # Each size setting replaces the generated one: Druid accepts at most one.
        (
            {"targetRowsPerSegment": 500000},
            {"type": "hashed", "targetRowsPerSegment": 500000},
        ),
        (
            {"maxRowsPerSegment": 500000},
            {"type": "hashed", "maxRowsPerSegment": 500000},
        ),
        ({"numShards": 4}, {"type": "hashed", "numShards": 4}),
        (
            {"targetPartitionSize": 100},
            {"type": "hashed", "targetPartitionSize": 100},
        ),
        # An override with no size setting keeps the generated one.
        (
            {"partitionDimensions": ["order_date"]},
            {
                "type": "hashed",
                "targetPartitionSize": 5000000,
                "partitionDimensions": ["order_date"],
            },
        ),
    ],
)
def test_combiner_druid_override_keeps_one_partition_size(override, expected):
    """
    A size setting in the override replaces the generated `targetPartitionSize`,
    so the merged partitionsSpec never has two (Druid rejects that).
    """
    combiner = _combiner(
        druid_overrides={"tuningConfig": {"partitionsSpec": override}},
    )
    assert combiner.build_druid_spec()["tuningConfig"]["partitionsSpec"] == expected


class TestDruidCubeV3ConfigDruidCubeConfigCompatibility:
    """Test DruidCubeConfig compatibility computed properties."""

    @pytest.fixture
    def sample_config(self):
        """Create a sample DruidCubeV3Config for testing."""
        return DruidCubeV3Config(
            druid_datasource="dj_test_cube_v1_0",
            preagg_tables=[
                PreAggTableInfo(
                    table_ref="catalog.schema.preagg_table",
                    parent_node="default.orders",
                    grain=["date_id", "country"],
                ),
            ],
            combined_sql="SELECT * FROM preagg_table",
            combined_columns=[
                ColumnMetadata(
                    name="date_id",
                    type="int",
                    semantic_entity="default.date_dim.date_id",
                ),
                ColumnMetadata(
                    name="country",
                    type="string",
                    semantic_entity="default.country_dim.country",
                ),
                ColumnMetadata(
                    name="revenue_sum",
                    type="double",
                    semantic_entity="default.revenue",
                ),
                ColumnMetadata(
                    name="order_count",
                    type="bigint",
                    semantic_entity="default.orders",
                ),
            ],
            combined_grain=["date_id", "country"],
            measure_components=[
                MetricComponent(
                    name="revenue_sum",
                    expression="revenue",
                    aggregation="SUM",
                    merge="SUM",
                    rule=AggregationRule(type=Aggregability.FULL),
                ),
                MetricComponent(
                    name="order_count",
                    expression="1",
                    aggregation="COUNT",
                    merge="SUM",
                    rule=AggregationRule(type=Aggregability.FULL),
                ),
            ],
            component_aliases={
                "revenue_sum": "total_revenue",
                "order_count": "num_orders",
            },
            cube_metrics=[
                "default.total_revenue",
                "default.num_orders",
            ],
            # metrics is now explicitly populated (no longer computed)
            metrics=[
                {
                    "node": "default.total_revenue",
                    "name": "total_revenue",
                    "metric_expression": "SUM(revenue_sum)",
                    "metric": {
                        "name": "default.total_revenue",
                        "display_name": "Total Revenue",
                    },
                },
                {
                    "node": "default.num_orders",
                    "name": "num_orders",
                    "metric_expression": "SUM(order_count)",
                    "metric": {
                        "name": "default.num_orders",
                        "display_name": "Num Orders",
                    },
                },
            ],
            timestamp_column="date_id",
            timestamp_format="yyyyMMdd",
        )

    def test_dimensions_property(self, sample_config):
        """Test that dimensions property returns combined_grain."""
        assert sample_config.dimensions == ["date_id", "country"]
        assert sample_config.dimensions == sample_config.combined_grain

    def test_combiners_property(self, sample_config):
        """
        Test that combiners property returns columns in DruidCubeConfig
        expected format.
        """
        combiners = sample_config.combiners

        assert len(combiners) == 1
        assert "columns" in combiners[0]

        columns = combiners[0]["columns"]
        assert len(columns) == 4

        # Check column structure
        assert columns[0]["name"] == "date_id"
        assert columns[0]["column"] == "default.date_dim.date_id"

        assert columns[1]["name"] == "country"
        assert columns[1]["column"] == "default.country_dim.country"

    def test_model_dump_includes_computed_fields(self, sample_config):
        """
        Test that model_dump() includes the DruidCubeConfig
        compatibility fields.
        """
        data = sample_config.model_dump()

        assert "dimensions" in data
        assert "metrics" in data
        assert "combiners" in data

        assert data["dimensions"] == ["date_id", "country"]
        assert len(data["metrics"]) == 2
        assert len(data["combiners"]) == 1

    def test_json_serialization_roundtrip(self, sample_config):
        """Test that config can be serialized to JSON and back."""
        import json

        # Serialize to JSON
        json_str = sample_config.model_dump_json()
        data = json.loads(json_str)

        # Verify backwards compatibility fields are present
        assert "dimensions" in data
        assert "metrics" in data
        assert "combiners" in data

        # Verify data integrity
        assert data["druid_datasource"] == "dj_test_cube_v1_0"
        assert data["cube_metrics"] == ["default.total_revenue", "default.num_orders"]

    def test_urls_backwards_compatibility(self):
        """Test that urls property aliases workflow_urls for old UI compatibility."""
        config = DruidCubeV3Config(
            druid_datasource="dj_test_cube_v1_0",
            preagg_tables=[],
            combined_sql="SELECT 1",
            combined_columns=[],
            combined_grain=["date_id"],
            timestamp_column="date_id",
            workflow_urls=[
                "http://workflow/scheduled",
                "http://workflow/backfill",
            ],
        )

        # urls should alias workflow_urls
        assert config.urls == config.workflow_urls
        assert config.urls == ["http://workflow/scheduled", "http://workflow/backfill"]

        # Both should be in model_dump
        data = config.model_dump()
        assert "urls" in data
        assert "workflow_urls" in data
        assert data["urls"] == data["workflow_urls"]

    def test_urls_empty_when_no_workflow(self):
        """Test that urls is empty when workflow_urls is empty."""
        config = DruidCubeV3Config(
            druid_datasource="dj_test_cube_v1_0",
            preagg_tables=[],
            combined_sql="SELECT 1",
            combined_columns=[],
            combined_grain=["date_id"],
            timestamp_column="date_id",
            workflow_urls=[],
        )

        assert config.urls == []
        assert config.workflow_urls == []


class TestFromMeasuresQueryRoleResolution:
    """``MeasuresMaterialization.from_measures_query`` must reconstruct the
    role-qualified dimension reference from the cube column's ``name`` +
    ``dimension_column`` so it can match the v3 measures query's
    ``semantic_entity`` (which embeds the role).

    Regression: cubes whose temporal partition uses a role-qualified dimension
    raised ``IndexError`` because the comparison was a bare ``name`` equality.
    """

    @pytest.fixture
    def measures_query(self):
        """A v3-style measures query with a role-qualified date dimension."""
        return SimpleNamespace(
            node=NodeNameVersion(name="default.cube", version="v1.0"),
            grain=["default_DOT_date_DOT_dateint_LBRACKET_reporting_date_RBRACKET"],
            columns=[
                ColumnMetadata(
                    name="dateint",
                    type="int",
                    semantic_entity="default.date.dateint[reporting_date]",
                    semantic_type="dimension",
                ),
                ColumnMetadata(
                    name="amount_sum",
                    type="double",
                    semantic_entity="default.amount",
                    semantic_type="metric",
                ),
            ],
            metrics={
                "default.total_amount": (
                    [
                        MetricComponent(
                            name="amount_sum",
                            expression="amount",
                            aggregation="SUM",
                            merge="SUM",
                            rule=AggregationRule(type=Aggregability.FULL),
                        ),
                    ],
                    "amount_sum",
                ),
            },
            sql="SELECT 1",
            spark_conf={},
            upstream_tables=["default.facts"],
        )

    def test_role_qualified_partition_resolves(self, measures_query):
        """Cube column with ``dimension_column='[reporting_date]'`` must
        match the role-qualified ``semantic_entity`` in the measures query."""
        temporal_partition = _temporal_partition(
            "default.date.dateint",
            "[reporting_date]",
        )

        result = MeasuresMaterialization.from_measures_query(
            measures_query,
            temporal_partition,
        )

        assert result.timestamp_column == "dateint"
        assert result.timestamp_format == "yyyyMMdd"
        assert result.granularity == Granularity.DAY

    def test_unqualified_partition_still_resolves(self, measures_query):
        """A cube without a role on its temporal partition must still match."""
        measures_query.columns[0].semantic_entity = "default.date.dateint"
        temporal_partition = _temporal_partition("default.date.dateint", None)

        result = MeasuresMaterialization.from_measures_query(
            measures_query,
            temporal_partition,
        )

        assert result.timestamp_column == "dateint"

    def test_missing_partition_raises_clear_error(self, measures_query):
        """If no measures column matches the partition, raise a clear error
        instead of an opaque ``IndexError``."""
        temporal_partition = _temporal_partition("default.unrelated.column", None)

        with pytest.raises(DJInvalidInputException, match="Could not find timestamp"):
            MeasuresMaterialization.from_measures_query(
                measures_query,
                temporal_partition,
            )


class TestMaterializedTableNameRoundTrip:
    """`materialized_table_name` and `version_from_materialized_table` must stay
    inverses — the availability endpoint derives the node version from the table
    name, so a drift between the two would silently misroute availability."""

    def test_round_trip_unprefixed(self):
        table = materialized_table_name("foo.bar.baz", "v2.1", "abc123def4560000")
        assert table == "foo_bar_baz_v2_1_abc123def4560000"
        assert version_from_materialized_table(table, "foo.bar.baz") == "v2.1"

    def test_round_trip_with_druid_prefix(self):
        prefix = get_settings().druid_datasource_prefix
        table = prefix + materialized_table_name(
            "cs.main.perf",
            "v1.0",
            "deadbeefdeadbeef",
        )
        assert version_from_materialized_table(table, "cs.main.perf") == "v1.0"

    def test_non_materialized_names_return_none(self):
        # A bare source table.
        assert version_from_materialized_table("pmts", "default.revenue") is None
        # A datasource for a different node.
        assert (
            version_from_materialized_table(
                "dj__other_v1_0_abcd1234",
                "default.revenue",
            )
            is None
        )
        # Matches the node stem but has no <version>_<hash> suffix.
        assert (
            version_from_materialized_table("dj__default_revenue_v1", "default.revenue")
            is None
        )

    def test_round_trip_multi_digit_versions(self):
        # Only the trailing hash token is peeled off, never a version digit.
        for version in ("v1.10", "v10.2", "v10.10"):
            table = materialized_table_name("a.b", version, "0011223344556677")
            assert version_from_materialized_table(table, "a.b") == version
            prefixed = get_settings().druid_datasource_prefix + table
            assert version_from_materialized_table(prefixed, "a.b") == version

    def test_round_trip_node_name_with_version_like_suffix(self):
        # Anchoring on the full node stem handles node names that themselves
        # look version-ish or contain underscores.
        node_name = "default.foo_v2"
        table = get_settings().druid_datasource_prefix + materialized_table_name(
            node_name,
            "v1.0",
            "abcd1234abcd1234",
        )
        assert version_from_materialized_table(table, node_name) == "v1.0"

    def test_cube_planner_datasource(self):
        # `POST /cubes/{name}/materialize` names its datasource
        # `dj_<cube>_<version>`: one underscore after `dj` and no hash. An old
        # planner workflow that posts to it must land on its own revision.
        assert (
            version_from_materialized_table(
                "dj_local_s10_cube_v2_v1_0",
                "local_s10.cube_v2",
            )
            == "v1.0"
        )
        assert version_from_materialized_table("dj_a_b_v10_2", "a.b") == "v10.2"
        # A custom `druid_datasource`, or a tail that is not a version, is not
        # guessed at.
        assert version_from_materialized_table("my_datasource", "a.b") is None
        assert version_from_materialized_table("dj_a_b_latest", "a.b") is None
        assert version_from_materialized_table("dj_a_b_", "a.b") is None

    def test_boundary_inputs_return_none(self):
        prefix = get_settings().druid_datasource_prefix
        # Just the prefix, nothing else.
        assert version_from_materialized_table(prefix, "default.x") is None
        # Node stem present but nothing after it.
        assert (
            version_from_materialized_table(f"{prefix}default_x_", "default.x") is None
        )
