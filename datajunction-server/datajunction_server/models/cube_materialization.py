"""Models related to cube materialization"""

import hashlib
import re
from collections.abc import Iterable
from typing import Any, Literal

from pydantic import (
    BaseModel,
    Field,
    SerializerFunctionWrapHandler,
    computed_field,
    field_validator,
    model_serializer,
)

from datajunction_server.errors import DJInvalidInputException, DJWarning
from datajunction_server.models.column import SemanticType
from datajunction_server.models.decompose import (
    Aggregability,
    AggregationRule,
    DecomposedMetric,
    MetricComponent,
)
from datajunction_server.models.materialization import (
    DEFAULT_CUBE_RETENTION,
    CoverageSpec,
    MaterializationJobTypeEnum,
    MaterializationStrategy,
    MaterializationTarget,
    SparkSpec,
    get_druid_aggregator_spec,
)
from datajunction_server.models.node_type import NodeNameVersion
from datajunction_server.models.partition import Granularity
from datajunction_server.models.query import ColumnMetadata

# The size settings of a Druid hashed partitionsSpec. Druid accepts at most one.
DRUID_PARTITION_SIZE_KEYS = (
    "targetRowsPerSegment",
    "targetPartitionSize",
    "maxRowsPerSegment",
    "numShards",
)

# Re-export for backward compatibility
__all__ = [
    "Aggregability",
    "AggregationRule",
    "DecomposedMetric",
    "MetricComponent",
]


def materialized_table_name(
    node_name: str,
    node_version: str,
    unique_hash: str,
) -> str:
    """Canonical output table name for a materialized node revision.

    Format: ``<node_name>_<node_version>_<hash>`` with dots replaced by
    underscores. The Druid datasource additionally carries the
    ``druid_datasource_prefix``. ``version_from_materialized_table`` is the
    inverse; keep the two in lock-step (a round-trip test enforces it).
    """
    return f"{node_name}_{node_version}_{unique_hash}".replace(".", "_")


def version_from_materialized_table(
    table: str,
    node_name: str,
) -> str | None:
    """Recover the node version encoded in a materialized table/datasource name.

    Inverse of ``materialized_table_name``. Tolerates an optional
    ``druid_datasource_prefix`` (Druid datasources are prefixed; other engines
    report the bare table). Also reads the cube planner's default datasource,
    ``dj_<node_name>_<node_version>`` with no hash (``POST
    /cubes/{name}/materialize``). Returns ``None`` when ``table`` is not a
    materialized name for ``node_name`` (e.g. a source table, another node, or
    a custom planner ``druid_datasource``), so callers can fall back safely.
    """
    from datajunction_server.utils import get_settings

    candidate = table
    prefix = get_settings().druid_datasource_prefix
    if prefix and candidate.startswith(prefix):
        candidate = candidate[len(prefix) :]
    stem = f"{node_name}_".replace(".", "_")
    planner_stem = f"dj_{stem}"
    if table.startswith(planner_stem):
        version_part = table[len(planner_stem) :]
        if re.fullmatch(r"v\d+(_\d+)*", version_part):
            return version_part.replace("_", ".")
    if not candidate.startswith(stem):
        return None
    version_part, sep, hash_part = candidate[len(stem) :].rpartition("_")
    if not sep or not version_part or not hash_part:
        return None
    return version_part.replace("_", ".")


class MetricMeasures(BaseModel):
    """
    Represent a metric as a set of measures, along with the expression for
    combining the measures to make the metric.
    """

    metric: str
    measures: list[MetricComponent]
    combiner: str


class DruidSpec(BaseModel):
    """
    Represents Druid-specific configuration for a MeasuresMaterialization.
    """

    datasource: str = Field(description="The Druid datasource name.")
    ingestion_spec: dict = Field(
        description="Druid ingestion spec for the materialization.",
    )


class MeasuresMaterialization(BaseModel):
    """
    Represents a single pre-aggregation transform query for materializing a partition.
    """

    node: NodeNameVersion = Field(description="The node being materialized")
    grain: list[str] = Field(
        description="The grain at which the node is being materialized.",
    )
    dimensions: list[str] = Field(
        description="List of dimensions included in this materialization.",
    )
    measures: list[MetricComponent] = Field(
        description="List of measures included in this materialization.",
    )
    query: str = Field(
        description="The query used for each materialization run.",
    )

    columns: list[ColumnMetadata]

    timestamp_column: str | None = Field(description="Timestamp column name")
    timestamp_format: str | None = Field(
        description="Timestamp format. Example: `yyyyMMdd`",
    )

    granularity: Granularity | None = Field(
        description="The time granularity for each materialization run. Examples: DAY, HOUR",
    )

    spark_conf: dict[str, str] | None = Field(
        description="Spark config for this materialization.",
    )
    upstream_tables: list[str] = Field(
        description="List of upstream tables used in this materialization.",
    )

    def table_ast(self):
        """
        Generate a unique output table name based on the parameters.
        """
        from datajunction_server.sql.parsing import ast

        return ast.Table(name=ast.Name(self.output_table_name))

    @computed_field  # type: ignore[misc]
    @property
    def output_table_name(self) -> str:
        """
        Generate a unique output table name based on the parameters.
        """
        unique_string = "|".join(
            [
                self.node.name,
                str(self.node.version),
                self.timestamp_column or "",
                ",".join(sorted(self.grain)),
                ",".join(sorted(self.dimensions)),
                ",".join(sorted([measure.name for measure in self.measures])),
            ],
        )
        unique_hash = hashlib.sha256(unique_string.encode()).hexdigest()[:16]
        return materialized_table_name(
            self.node.name,
            str(self.node.version),
            unique_hash,
        )

    def model_dump(self, **kwargs):  # pragma: no cover
        base = super().model_dump(**kwargs)
        base["output_table_name"] = self.output_table_name
        return base

    @classmethod
    def from_measures_query(cls, measures_query, temporal_partition, spark_conf=None):
        """
        Builds a MeasuresMaterialization object from a measures query.
        """
        metric_components = sorted(
            {
                component.name: component
                for metric, (components, combiner) in measures_query.metrics.items()
                for component in components
            }.values(),
            key=lambda c: c.name,
        )
        dimensional_metric_components = [
            component.name
            for component in metric_components
            if not component.aggregation
        ]
        # The cube column stores the role separately in ``dimension_column``
        # as ``[role]``. Reconstruct the role-qualified form to match the v3
        # measures-query ``semantic_entity`` (e.g. ``node.col[role]``).
        partition_ref = temporal_partition.cube_element_name
        partition_matches = [
            col.name
            for col in measures_query.columns
            if col.semantic_entity == partition_ref
        ]
        if not partition_matches:
            raise DJInvalidInputException(
                f"Could not find timestamp column for temporal partition "
                f"`{partition_ref}` in measures query columns. "
                f"Available semantic_entity values: "
                f"{[c.semantic_entity for c in measures_query.columns]}",
            )
        return MeasuresMaterialization(
            node=measures_query.node,
            grain=measures_query.grain,
            columns=measures_query.columns,
            timestamp_column=partition_matches[0],
            timestamp_format=temporal_partition.partition.format,
            granularity=temporal_partition.partition.granularity,
            query=measures_query.sql,
            dimensions=[
                col.name
                for col in measures_query.columns  # type: ignore
                if col.semantic_type == SemanticType.DIMENSION
            ]
            + dimensional_metric_components,
            measures=metric_components,
            spark_conf=spark_conf,
            upstream_tables=measures_query.upstream_tables,
        )


class MeasureKey(BaseModel):
    """
    Lookup key for a measure
    """

    node: NodeNameVersion
    measure_name: str


class CubeMetric(BaseModel):
    """
    Represents a metric belonging to a cube.
    """

    metric: NodeNameVersion = Field(description="The name and version of the metric.")
    required_measures: list[MeasureKey] = Field(
        description="List of measures required by this metric.",
    )
    derived_expression: str = Field(
        description=(
            "The query for rewriting the original metric query "
            "using the materialized measures."
        ),
    )
    metric_expression: str = Field(
        description=(
            "SQL expression for rewriting the original metric query "
            "using the materialized measures."
        ),
    )


class UpsertCubeMaterialization(BaseModel):
    """
    An upsert object for cube materializations
    """

    # For cubes this is the only materialization type we support
    job: Literal["druid_cube"]

    # Only FULL or INCREMENTAL_TIME is available for cubes
    strategy: MaterializationStrategy = MaterializationStrategy.INCREMENTAL_TIME

    # Cron schedule
    schedule: str

    # Configuration for the materialization (optional for compatibility)
    config: dict[str, Any] | None = None

    # Lookback window, only relevant if materialization strategy is INCREMENTAL_TIME
    lookback_window: str | None = "1 DAY"

    # How long the Druid datasource keeps ingested data. Applies under both strategies.
    retention: str | None = DEFAULT_CUBE_RETENTION

    coverage: CoverageSpec | None = None

    # Deep-merged into the Druid ingestion spec DJ generates.
    druid: dict[str, Any] | None = None

    # Spark config for this materialization's stages.
    spark: SparkSpec | None = None

    # Carried to the query service; druid_cluster also routes generated SQL.
    platform: dict[str, Any] | None = None

    # Materialize even when a cube dimension is joined through a fan-out link (see
    # construction/build_v3/fanout.py). Queries still use the cube only when they
    # include a dimension at or past each such link.
    allow_fanout: bool = False

    @field_validator("job")
    def validate_job(
        cls,
        job: str | MaterializationJobTypeEnum,
    ) -> MaterializationJobTypeEnum:
        """
        Validates the `job` field. Converts to an enum if `job` is a string.
        """
        if isinstance(job, str):  # pragma: no cover
            job_name = job.upper()
            options = MaterializationJobTypeEnum._member_names_
            if job_name not in options:
                raise DJInvalidInputException(
                    http_status_code=404,
                    message=f"Materialization job type `{job.upper()}` not found. "
                    f"Available job types: {[job.name for job in MaterializationJobTypeEnum]}",
                )
            return MaterializationJobTypeEnum[job_name]
        return job  # pragma: no cover


class CombineMaterialization(BaseModel):
    """
    Stage for combining measures datasets at their shared grain and ingesting to Druid.
    Note that if there is only one upstream measures dataset, the Spark combining stage will
    be skipped and we ingest the aggregated measures directly to Druid.
    """

    node: NodeNameVersion
    query: str | None = None
    columns: list[ColumnMetadata]
    grain: list[str] = Field(
        description="The grain at which the node is being materialized.",
    )
    dimensions: list[str] = Field(
        description="List of dimensions included in this materialization.",
    )
    measures: list[MetricComponent] = Field(
        description="List of measures included in this materialization.",
    )

    timestamp_column: str | None = Field(
        description="Timestamp column name",
        default=None,
    )
    timestamp_format: str | None = Field(
        description="Timestamp format. Example: `yyyyMMdd`",
        default=None,
    )

    granularity: Granularity | None = Field(
        description="The time granularity for each materialization run. Examples: DAY, HOUR",
        default=None,
    )
    upstream_tables: list[str] = Field(default_factory=list)

    spark_conf: dict[str, str] | None = Field(
        description="Spark config for this materialization.",
        default=None,
    )
    druid_overrides: dict[str, Any] | None = Field(
        description="Overrides merged into the generated Druid spec.",
        default=None,
    )

    @computed_field  # type: ignore[misc]
    @property
    def output_table_name(self) -> str:
        """
        Builds an output table name based on the node and a hash of its unique key.
        """
        unique_string = "|".join(
            [
                self.node.name,
                str(self.node.version),
                self.timestamp_column or "",
                ",".join(sorted(self.grain)),
                ",".join(sorted(self.dimensions)),
                ",".join(sorted([measure.name for measure in self.measures])),
            ],
        )
        unique_hash = hashlib.sha256(unique_string.encode()).hexdigest()[:16]
        return materialized_table_name(
            self.node.name,
            str(self.node.version),
            unique_hash,
        )

    def metrics_spec(self) -> list[dict[str, Any]]:
        """
        Returns the Druid metrics spec for ingestion
        """
        column_mapping = {col.name: col.type for col in self.columns}  # type: ignore
        specs = []
        for measure in self.measures:
            spec = get_druid_aggregator_spec(
                column_name=measure.name,
                column_type=column_mapping.get(measure.name),
                aggregation=measure.aggregation,
                merge=measure.merge,
                params=measure.params,
            )
            if spec is None and (
                measure.params or measure.serializes_for(MaterializationTarget.DRUID)
            ):
                raise DJInvalidInputException(
                    message=(
                        f"No Druid aggregator is registered for sketch measure "
                        f"`{measure.name}` with column type "
                        f"`{column_mapping.get(measure.name)}` and merge function "
                        f"`{measure.merge or measure.aggregation}`."
                    ),
                )
            if spec is not None:
                specs.append(spec)
        # Unmappable measures are omitted, as they always have been here -- the
        # cube API substitutes longSum instead. See get_druid_aggregator_spec.
        return specs

    @computed_field  # type: ignore[misc]
    @property
    def druid_spec(self) -> str:
        """
        Builds the Druid ingestion spec based on the materialization config.
        """
        return self.build_druid_spec()

    def build_druid_spec(self):
        """
        Builds the Druid ingestion spec from a materialization config.
        """
        # A temporal partition should be configured on the cube, raise an error if not
        if not self.timestamp_column:
            raise DJInvalidInputException(  # pragma: no cover
                "There must be at least one time-based partition configured"
                " on this cube or it cannot be materialized to Druid.",
            )

        from datajunction_server.utils import deep_merge, get_settings

        druid_datasource_name = (
            f"{get_settings().druid_datasource_prefix}{self.output_table_name}"
        )

        # if there are categorical partitions, we can additionally include one of them
        # in the partitionDimension field under partitionsSpec
        druid_spec: dict = {
            "dataSchema": {
                "dataSource": druid_datasource_name,
                "parser": {
                    "parseSpec": {
                        "format": "parquet",
                        "dimensionsSpec": {
                            "dimensions": sorted(
                                list(set(self.dimensions)),  # type: ignore
                            ),
                        },
                        "timestampSpec": {
                            "column": self.timestamp_column,
                            "format": self.timestamp_format,
                        },
                    },
                },
                "metricsSpec": self.metrics_spec(),
                "granularitySpec": {
                    "type": "uniform",
                    "segmentGranularity": str(self.granularity).upper(),
                    "intervals": [],  # this should be set at runtime
                },
            },
            "tuningConfig": {
                "partitionsSpec": {
                    "targetPartitionSize": 5000000,
                    "type": "hashed",
                },
                "useCombiner": True,
                "type": "hadoop",
            },
        }
        if self.druid_overrides:
            # Druid accepts at most one size setting in a hashed partitionsSpec. When
            # the override sets one, drop the generated targetPartitionSize, or the
            # merged spec has two and Druid rejects it.
            partitions = (self.druid_overrides.get("tuningConfig") or {}).get(
                "partitionsSpec",
            ) or {}
            if any(key in partitions for key in DRUID_PARTITION_SIZE_KEYS):
                del druid_spec["tuningConfig"]["partitionsSpec"]["targetPartitionSize"]
            druid_spec = deep_merge(druid_spec, self.druid_overrides)
        return druid_spec

    def model_dump(self, **kwargs):  # pragma: no cover
        base = super().model_dump(**kwargs)
        base["druid_spec"] = self.build_druid_spec()
        base["output_table_name"] = self.output_table_name
        return base


class DruidCubeConfig(BaseModel):
    """
    Represents a DruidCube job that contains multiple MeasuresMaterialization configurations.
    """

    cube: NodeNameVersion

    dimensions: list[str]
    metrics: list[CubeMetric]

    # List of MeasuresMaterialization configurations.
    measures_materializations: list[MeasuresMaterialization]

    # List of materializations used to combine measures outputs. For hyper efficient
    # Druid queries, there should ideally only be a single one, but this may not be
    # possible for metrics at different levels.
    combiners: list[CombineMaterialization]

    # Lookback window, only relevant if materialization strategy is INCREMENTAL_TIME
    lookback_window: str | None = "1 DAY"

    # How long the Druid datasource keeps ingested data. Applies under both strategies.
    # Configs persisted before this field existed pick up the default on their next build.
    retention: str | None = DEFAULT_CUBE_RETENTION

    coverage: CoverageSpec | None = None

    # Deep-merged into the Druid ingestion spec DJ generates.
    druid: dict[str, Any] | None = None

    # Spark config for this materialization's stages.
    spark: SparkSpec | None = None

    # Carried to the query service; druid_cluster also routes generated SQL.
    platform: dict[str, Any] | None = None

    # The author accepted fan-out links on the cube's dimensions.
    allow_fanout: bool = False

    @model_serializer(mode="wrap")
    def _omit_unset_allow_fanout(self, handler: SerializerFunctionWrapHandler):
        """
        Dump `allow_fanout` only when it is set. A stored config is compared with a
        rebuilt one to decide whether a deploy changed anything, and configs stored
        before this field existed do not have the key.
        """
        data = handler(self)
        if not self.allow_fanout:
            data.pop("allow_fanout", None)
        return data


class PrincipalRef(BaseModel):
    """
    A principal on a materialization payload.
    """

    username: str
    kind: Literal["user", "service_account", "group"] = "user"


def principal_refs(owners: Iterable[Any]) -> list[PrincipalRef]:
    """
    The owners of a node, in the shape a materialization payload carries them.

    Every path that hands a materialization to the query service goes through here,
    so the attribution the query service reads is identical no matter whether the
    materialization was scheduled fresh or refreshed in place.
    """
    return [
        PrincipalRef(username=owner.username, kind=owner.kind)
        for owner in sorted(owners, key=lambda owner: owner.username)
    ]


class DruidCubeMaterializationInput(BaseModel):
    """
    Materialization info as passed to the query service.
    """

    name: str

    # Frozen cube info at the time of materialization
    cube: NodeNameVersion
    dimensions: list[str]
    metrics: list[CubeMetric]

    # Materialization metadata
    strategy: MaterializationStrategy
    schedule: str
    job: str
    lookback_window: str | None = "1 DAY"

    # Retention for the target Druid datasource, applied by the query service through
    # Druid's coordinator API.
    retention: str | None = DEFAULT_CUBE_RETENTION

    owners: list[PrincipalRef] = Field(default_factory=list)

    # Passed through verbatim; DJ does not read keys out of it.
    custom_metadata: dict | None = None

    # Also passed through verbatim, declared per materialization.
    platform: dict[str, Any] | None = None

    # List of measures materializations
    measures_materializations: list[MeasuresMaterialization]

    # List of materializations used to combine measures outputs. For hyper efficient
    # Druid queries, there should ideally only be a single one, but this may not be
    # possible for metrics at different levels.
    combiners: list[CombineMaterialization]

    # True when scheduled against a branch-preview deployment rather than main,
    # so the query service can decide how to target its run (e.g. avoid
    # gap-closing backfills against today's date).
    is_branch_deploy: bool = False


# =============================================================================
# V2: Pre-agg based cube materialization
# =============================================================================


class CubeMaterializeRequest(BaseModel):
    """
    Request for creating a cube materialization workflow.

    This creates a Druid workflow that:
    1. Waits for pre-agg tables to be available (VTTS)
    2. Runs combined SQL that reads from pre-agg tables
    3. Ingests the combined data into Druid
    """

    schedule: str = Field(
        description="Cron schedule for the materialization (e.g., '0 0 * * *' for daily)",
    )
    strategy: MaterializationStrategy = Field(
        default=MaterializationStrategy.INCREMENTAL_TIME,
        description="Materialization strategy (FULL or INCREMENTAL_TIME)",
    )
    lookback_window: str | None = Field(
        default="1 DAY",
        description="Lookback window for incremental materialization. Accepts null for FULL strategy.",
    )
    druid_datasource: str | None = Field(
        default=None,
        description="Custom Druid datasource name. Defaults to 'dj__{cube_name}'",
    )
    run_backfill: bool = Field(
        default=True,
        description="Whether to run an initial backfill",
    )
    platform: dict[str, Any] | None = Field(
        default=None,
        description="Platform settings passed through verbatim, e.g. druid_cluster.",
    )
    allow_fanout: bool = Field(
        default=False,
        description=(
            "Materialize even when a cube dimension is joined through a fan-out "
            "link. Queries still use the cube only when they include a dimension "
            "at or past each such link."
        ),
    )


class PreAggTableInfo(BaseModel):
    """Information about a pre-agg table used by the cube."""

    table_ref: str = Field(
        description="Full table reference (catalog.schema.table)",
    )
    parent_node: str = Field(
        description="Parent node name this pre-agg is derived from",
    )
    grain: list[str] = Field(
        description="Grain columns for this pre-agg",
    )
    strategy: MaterializationStrategy | None = Field(
        default=None,
        description=(
            "Materialization strategy of the pre-agg. Used by the cube "
            "workflow generator to pick the right wait dependency: "
            "partition-keyed signal for INCREMENTAL_TIME, VTTS-based for FULL."
        ),
    )


class CubeMaterializeResponse(BaseModel):
    """
    Response from cube materialization endpoint.

    Contains all information needed to create and execute the Druid cube workflow:
    - Pre-agg table dependencies for VTTS waits
    - Combined SQL for Druid ingestion
    - Druid spec for ingestion configuration
    """

    # Cube info
    cube: NodeNameVersion
    druid_datasource: str

    # Pre-agg dependencies - the Druid workflow should wait for these
    preagg_tables: list[PreAggTableInfo]

    # Combined SQL that reads from pre-agg tables
    combined_sql: str
    combined_columns: list[ColumnMetadata]
    combined_grain: list[str]

    # Druid ingestion spec
    druid_spec: dict

    # Materialization config
    strategy: MaterializationStrategy
    schedule: str
    lookback_window: str | None = None

    # Metric combiner expressions (metric_name -> combiner SQL)
    metric_combiners: dict[str, str] = Field(
        default_factory=dict,
        description="Mapping of metric names to their combiner SQL expressions",
    )

    # Workflow info
    workflow_urls: list[str] = Field(
        default_factory=list,
        description="URLs to the created workflows (if any)",
    )

    # Status
    message: str

    warnings: list[DJWarning] = []


class CubeMaterializationV2Input(BaseModel):
    """
    Input for creating a v2 cube materialization workflow (sent to query service).

    This creates a workflow that:
    1. Waits for pre-agg tables to be available (via VTTS)
    2. Runs combined SQL that reads from pre-agg tables
    3. Ingests the result to Druid
    """

    # Cube identity
    cube_name: str = Field(description="Full cube name (e.g., 'default.my_cube')")
    cube_version: str = Field(description="Cube version")

    # Pre-agg table dependencies
    preagg_tables: list[PreAggTableInfo] = Field(
        description="List of pre-agg tables the Druid ingestion depends on",
    )

    # Combined SQL
    combined_sql: str = Field(
        description="SQL that combines pre-agg tables (FULL OUTER JOIN + COALESCE)",
    )
    combined_columns: list[ColumnMetadata] = Field(
        description="Output columns of the combined SQL",
    )
    combined_grain: list[str] = Field(
        description="Shared grain of the combined query",
    )

    # Druid config
    druid_datasource: str = Field(
        description="Target Druid datasource name",
    )
    druid_spec: dict = Field(
        description="Druid ingestion spec",
    )

    # Temporal partition info (only set for INCREMENTAL_TIME)
    timestamp_column: str | None = Field(
        default=None,
        description="Name of the timestamp/partition column. None for FULL strategy without a temporal partition.",
    )
    timestamp_format: str | None = Field(
        default=None,
        description="Format of the timestamp column. None when timestamp_column is None.",
    )

    # Materialization config
    strategy: MaterializationStrategy = Field(
        default=MaterializationStrategy.INCREMENTAL_TIME,
    )
    schedule: str = Field(
        description="Cron schedule (e.g., '0 0 * * *' for daily)",
    )
    lookback_window: str | None = Field(
        default=None,
        description="Lookback window for incremental. None for FULL strategy.",
    )
    platform: dict[str, Any] | None = Field(
        default=None,
        description="Platform settings passed through verbatim, e.g. druid_cluster.",
    )


# The name every cube planner materialization row is stored under. The two cube
# dialects share a job class, so this -- and the `version` discriminator on the
# config below -- is what tells a planner row apart from a fused one.
DRUID_CUBE_V3_MATERIALIZATION_NAME = "druid_cube_v3"


class DruidCubeV3Config(BaseModel):
    """
    V3 Druid cube materialization config.

    This config is stored in Materialization.config for cubes using the V3
    build path (pre-aggregation based). It's distinct from V2's DruidMeasuresCubeConfig.

    Key differences from V2:
    - Uses pre-aggregation tables as intermediate storage
    - Stores metric components with their merge functions
    - Includes the combined SQL that joins pre-agg tables

    Backwards compatibility:
    - `dimensions` computed property aliases `combined_grain`
    - `metrics` computed property transforms measure components
    - `combiners` computed property wraps columns
    """

    version: Literal["v3"] = Field(
        default="v3",
        description="Config version discriminator",
    )

    # Druid target
    druid_datasource: str = Field(
        description="Target Druid datasource name",
    )

    # Pre-agg table dependencies
    preagg_tables: list[PreAggTableInfo] = Field(
        description="Pre-agg tables the Druid ingestion reads from",
    )

    # Combined SQL info
    combined_sql: str = Field(
        description="SQL that combines pre-agg tables",
    )
    combined_columns: list[ColumnMetadata] = Field(
        description="Output columns of the combined SQL",
    )
    combined_grain: list[str] = Field(
        description="Shared grain columns of the cube",
    )

    # Metric components for Druid metricsSpec
    measure_components: list[MetricComponent] = Field(
        default_factory=list,
        description="Metric components with aggregation/merge info",
    )
    component_aliases: dict[str, str] = Field(
        default_factory=dict,
        description="Mapping from component name to output column alias",
    )

    # Cube's metric node names (deprecated - use metrics field instead)
    cube_metrics: list[str] = Field(
        default_factory=list,
        description="List of metric node names in the cube",
    )

    # Metrics with their combiner expressions
    # This replaces the computed `metrics` property with stored values
    metrics: list[dict[str, Any]] = Field(
        default_factory=list,
        description="List of metrics with metric_expression for querying the materialized cube",
    )

    # Temporal partition info (only set for INCREMENTAL_TIME)
    timestamp_column: str | None = Field(
        default=None,
        description="Name of the timestamp/partition column. None for FULL strategy without a temporal partition.",
    )
    timestamp_format: str | None = Field(
        default=None,
        description="Format of the timestamp column. None when timestamp_column is None.",
    )

    # Workflow tracking
    workflow_urls: list[str] = Field(
        default_factory=list,
        description="URLs for the materialization workflow",
    )
    workflow_names: list[str] = Field(
        default_factory=list,
        description="Workflow names for deactivation",
    )

    platform: dict[str, Any] | None = Field(
        default=None,
        description="Platform settings the workflow was built with.",
    )

    @computed_field  # type: ignore[misc]
    @property
    def dimensions(self) -> list[str]:
        """
        Backwards compatibility: Returns dimensions (alias for combined_grain).

        DruidCubeConfig expects `config.dimensions` to get the list of
        dimension columns for the cube.
        """
        return self.combined_grain

    @computed_field  # type: ignore[misc]
    @property
    def combiners(self) -> list[dict[str, Any]]:
        """
        Returns combiners with columns in expected format.

        DruidCubeConfig expects `config.combiners[0].columns` to get column
        metadata for building the options.columns mapping.
        """
        return [
            {
                "columns": [
                    {
                        "name": col.name,
                        "column": col.semantic_entity or col.name,
                    }
                    for col in self.combined_columns
                ],
            },
        ]

    # =========================================================================
    # Old UI Compatibility: Alias for workflow_urls
    # =========================================================================

    @computed_field  # type: ignore[misc]
    @property
    def urls(self) -> list[str]:
        """
        Old UI compatibility: Alias for workflow_urls.

        The old materialization UI looks for `config.urls` to display workflow links.
        This computed property provides backwards compatibility.
        """
        return self.workflow_urls
