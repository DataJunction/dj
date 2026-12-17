"""Node materialization helper functions"""

import logging
import zlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, timedelta
from typing import Any

from pydantic import ValidationError
from sqlalchemy import inspect as sa_inspect
from sqlalchemy import select
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.construction.build import get_default_criteria
from datajunction_server.construction.build_v2 import QueryBuilder
from datajunction_server.database.availabilitystate import AvailabilityState
from datajunction_server.database.backfill import Backfill
from datajunction_server.database.column import Column
from datajunction_server.database.history import (
    ActivityType,
    EntityType,
    History,
)
from datajunction_server.database.materialization import Materialization
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.database.user import User
from datajunction_server.errors import DJException, DJInvalidInputException
from datajunction_server.internal.access.authorization import AccessChecker
from datajunction_server.internal.cube_materializations import (
    build_cube_materialization,
)
from datajunction_server.internal.sql import (
    build_sql_for_multiple_metrics,
    get_measures_query,
)
from datajunction_server.materialization.jobs import MaterializationJob
from datajunction_server.models.column import SemanticType
from datajunction_server.models.cube_materialization import UpsertCubeMaterialization
from datajunction_server.models.deployment import MaterializationSpec
from datajunction_server.models.materialization import (
    DEFAULT_CUBE_RETENTION,
    DruidCubeConfigInput,
    DruidMeasuresCubeConfig,
    DruidMetricsCubeConfig,
    GenericMaterializationConfig,
    MaterializationInfo,
    MaterializationJobTypeEnum,
    MaterializationStrategy,
    Measure,
    MetricMeasures,
    UpsertMaterialization,
)
from datajunction_server.models.metric import TranslatedSQL
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.partition import (
    PartitionBackfill,
    parse_partition_value,
)
from datajunction_server.models.preaggregation import CubeBackfillInput
from datajunction_server.models.query import ColumnMetadata
from datajunction_server.naming import amenable_name
from datajunction_server.service_clients import QueryServiceClient
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.ast import CompileContext
from datajunction_server.sql.parsing.backends.antlr4 import parse
from datajunction_server.sql.parsing.types import TimestampType
from datajunction_server.typing import UTCDatetime
from datajunction_server.utils import SEPARATOR, session_context

MAX_COLUMN_NAME_LENGTH = 128
_logger = logging.getLogger(__name__)


async def rewrite_metrics_expressions(
    session: AsyncSession,
    current_revision: NodeRevision,
    measures_query: TranslatedSQL,
) -> dict[str, MetricMeasures]:
    """
    Map each metric to a rewritten version of the metric expression with the measures from
    the materialized measures table.
    """
    context = CompileContext(session, DJException())
    metrics_expressions = {}
    measures_to_output_columns_lookup = {
        column.semantic_entity: column.name
        for column in measures_query.columns  # type: ignore
    }
    for metric in current_revision.cube_metrics():
        measures_for_metric = []
        metric_ast = parse(metric.current.query)
        await metric_ast.compile(context)
        for col in metric_ast.select.find_all(ast.Column):
            full_column_name = (
                col.table.dj_node.name + SEPARATOR + col.alias_or_name.name  # type: ignore
            )
            if (
                full_column_name in measures_to_output_columns_lookup
            ):  # pragma: no cover
                measures_for_metric.append(
                    Measure(
                        name=full_column_name,
                        field_name=measures_to_output_columns_lookup[full_column_name],
                        type=str(col.type),
                        agg="sum",
                    ),
                )

                col._table = None
                col.name = ast.Name(
                    measures_to_output_columns_lookup[full_column_name],
                )
        if (
            hasattr(metric_ast.select.projection[0], "alias")
            and metric_ast.select.projection[0].alias  # type: ignore
        ):
            metric_ast.select.projection[0].alias.name = ""  # type: ignore
        if measures_for_metric:
            metrics_expressions[metric.name] = MetricMeasures(
                metric=metric.name,
                measures=measures_for_metric,
                combiner=str(metric_ast.select.projection[0]),
            )
    return metrics_expressions


async def build_cube_materialization_config(
    session: AsyncSession,
    current_revision: NodeRevision,
    upsert_input: UpsertMaterialization,
    access_checker: AccessChecker,
    current_user: User,
) -> DruidMeasuresCubeConfig:
    """
    Builds the materialization config for a cube.

    If the job type is DRUID_METRICS_CUBE, we build an aggregation query with all metric
    aggregations and ingest this aggregated table to Druid.

    Alternatively, we build a measures query where we ingest the referenced measures for all
    selected metrics at the level of dimensions provided. This query is used to create
    an intermediate table for ingestion into an OLAP database like Druid.

    We additionally provide a metric to measures mapping that tells us both which measures
    in the query map to each selected metric and how to rewrite each metric expression
    based on the materialized measures table.
    """
    try:
        # Druid Metrics Cube (Post-Agg)
        if upsert_input.job == MaterializationJobTypeEnum.DRUID_METRICS_CUBE:
            metrics_query, _, _ = await build_sql_for_multiple_metrics(
                session=session,
                metrics=[node.name for node in current_revision.cube_metrics()],
                dimensions=current_revision.cube_dimensions(),
                use_materialized=False,
                access_checker=access_checker,
            )
            generic_config = DruidMetricsCubeConfig(
                lookback_window=upsert_input.config.lookback_window,
                node_name=current_revision.name,
                query=metrics_query.sql,
                dimensions=[
                    col.name
                    for col in metrics_query.columns  # type: ignore
                    if col.semantic_type != SemanticType.METRIC
                ],
                metrics=[
                    col
                    for col in metrics_query.columns  # type: ignore
                    if col.semantic_type == SemanticType.METRIC
                ],
                spark=upsert_input.config.spark,
                upstream_tables=metrics_query.upstream_tables,
                columns=metrics_query.columns,
            )
            return generic_config

        # Druid Measures Cube (Pre-Agg)
        measures_queries = await get_measures_query(
            session=session,
            metrics=[node.name for node in current_revision.cube_metrics()],
            dimensions=current_revision.cube_dimensions(),
            filters=[],
            access_checker=access_checker,
        )
        for measures_query in measures_queries:
            metrics_expressions = await rewrite_metrics_expressions(
                session,
                current_revision,
                measures_query,
            )
            generic_config = DruidMeasuresCubeConfig(
                node_name=current_revision.name,
                query=measures_query.sql,
                dimensions=[
                    col.name
                    for col in measures_query.columns  # type: ignore
                    if col.semantic_type == SemanticType.DIMENSION
                ],
                measures=metrics_expressions,
                spark=(
                    getattr(getattr(upsert_input.config, "spark", None), "root", {})
                    if upsert_input.config
                    else {}
                ),
                upstream_tables=measures_query.upstream_tables,
                columns=measures_query.columns,
                lookback_window=getattr(upsert_input, "lookback_window", None),
            )
        return generic_config
    except (KeyError, ValidationError, AttributeError) as exc:  # pragma: no cover
        _logger.exception(exc)
        raise DJInvalidInputException(  # pragma: no cover
            message=(
                "No change has been made to the materialization config for "
                f"node `{current_revision.name}` and job "
                f"`{upsert_input.job.name}` as"  # type: ignore
                " the config does not have valid configuration for "
                f"engine `{upsert_input.job.name}`."  # type: ignore
            ),
        ) from exc


async def build_non_cube_materialization_config(
    session: AsyncSession,
    current_revision: NodeRevision,
    upsert: UpsertMaterialization,
) -> GenericMaterializationConfig:
    """
    Build materialization config for non-cube nodes (transforms and dimensions).
    """
    _logger.info(
        "Building materialization config for node=%s node_type=%s %s",
        current_revision.name,
        current_revision.type,
        upsert,
    )
    build_criteria = get_default_criteria(
        node=current_revision,
    )
    query_builder = await QueryBuilder.create(session, current_revision)
    materialization_ast = await (
        query_builder.ignore_errors().with_build_criteria(build_criteria).build()
    )
    generic_config = GenericMaterializationConfig(
        lookback_window=getattr(upsert.config, "lookback_window", None),
        query=str(materialization_ast),
        spark=getattr(upsert.config, "spark", None) if upsert.config else {},
        upstream_tables=[
            f"{current_revision.catalog.name}.{tbl.identifier()}"
            for tbl in materialization_ast.find_all(ast.Table)
        ],
        columns=[
            ColumnMetadata(name=col.name, type=str(col.type))
            for col in current_revision.columns
        ],
    )
    return generic_config


async def create_new_materialization(
    session: AsyncSession,
    current_revision: NodeRevision,
    upsert: UpsertCubeMaterialization | UpsertMaterialization,
    access_checker: AccessChecker,
    current_user: User,
) -> Materialization:
    """
    Create a new materialization based on the input values.

    Returns an unpersisted row whose `node_revision` backref is set but which is not
    added to the session. Callers depend on both halves of that: they `session.add()`
    the ones they mean to keep, and clear `node_revision` on the ones they do not, to
    keep the backref from cascading in a row they are about to discard or fold into an
    existing one. Adding the row here would insert those too.
    """
    generic_config = None
    try:
        await session.refresh(current_revision, ["columns"])
    except InvalidRequestError:  # pragma: no cover
        pass
    temporal_partition = current_revision.temporal_partition_columns()
    timestamp_columns = [
        col for col in current_revision.columns if col.type == TimestampType()
    ]
    if current_revision.type in (
        NodeType.DIMENSION,
        NodeType.TRANSFORM,
    ):
        generic_config = await build_non_cube_materialization_config(
            session,
            current_revision,
            upsert,
        )

    categorical_partitions = current_revision.categorical_partition_columns()
    if current_revision.type == NodeType.CUBE:
        if not temporal_partition and not timestamp_columns:
            raise DJInvalidInputException(
                "The cube materialization cannot be configured if there is no "
                "temporal partition specified on the cube. Please make sure at "
                "least one cube element has a temporal partition defined",
            )

        # Druid Cube (this job will subsume all existing cube materialization types)
        if upsert.job == MaterializationJobTypeEnum.DRUID_CUBE:
            generic_config = await build_cube_materialization(
                session=session,
                current_revision=current_revision,
                upsert_input=upsert,
            )
        else:
            generic_config = await build_cube_materialization_config(
                session,
                current_revision,
                upsert,
                access_checker,
                current_user=current_user,
            )
    materialization_name = _materialization_name(
        upsert,
        current_revision,
        temporal_partition,
        categorical_partitions,
    )
    return Materialization(
        name=materialization_name,
        node_revision=current_revision,
        config=generic_config.model_dump(),  # type: ignore
        schedule=upsert.schedule or "@daily",
        strategy=upsert.strategy,
        job=upsert.job.value.job_class,  # type: ignore
    )


def _materialization_name(
    upsert: UpsertCubeMaterialization | UpsertMaterialization,
    current_revision: NodeRevision,
    temporal_partitions: list,
    categorical_partitions: list,
) -> str:
    """Build a materialization identity that preserves cube partition roles."""
    partition_names = [
        partition.cube_element_name
        if current_revision.type == NodeType.CUBE
        else partition.name
        for partition in temporal_partitions + categorical_partitions
    ]
    return (
        f"{upsert.job.name.lower()}__{upsert.strategy.name.lower()}"  # type: ignore
        + (f"__{partition_names[0]}" if temporal_partitions else "")
        + ("__" if categorical_partitions else "")
        + ("__".join(partition_names[len(temporal_partitions) :]))
    )


async def get_declared_cube_materialization(
    session: AsyncSession,
    node_revision_id: int,
) -> Materialization | None:
    """
    The first active fused Druid cube materialization of a cube revision, by id.

    A cube planner row is left out: it does not come from a declared block.
    """
    rows = (
        (
            await session.execute(
                select(Materialization)
                .where(
                    Materialization.node_revision_id == node_revision_id,
                    Materialization.deactivated_at.is_(None),
                    Materialization.job
                    == MaterializationJobTypeEnum.DRUID_CUBE.value.job_class,
                )
                .order_by(Materialization.id),
            )
        )
        .scalars()
        .all()
    )
    return next((row for row in rows if not row.is_cube_planner), None)


def _upsert_from_materialization(
    materialization: Materialization,
) -> UpsertCubeMaterialization | UpsertMaterialization:
    """
    Recover the user's materialization intent from a persisted materialization.
    """
    config = materialization.config if isinstance(materialization.config, dict) else {}
    lookback_window = config.get("lookback_window")
    job_type = MaterializationJobTypeEnum.find_match(materialization.job)
    if job_type == MaterializationJobTypeEnum.DRUID_CUBE:
        return UpsertCubeMaterialization(
            job=job_type.value.name,  # type: ignore
            strategy=materialization.strategy,
            schedule=materialization.schedule,
            lookback_window=lookback_window,
            retention=config.get("retention", DEFAULT_CUBE_RETENTION),
            coverage=config.get("coverage"),
            druid=config.get("druid"),
            spark=config.get("spark"),
            platform=config.get("platform"),
            allow_fanout=bool(config.get("allow_fanout")),
        )
    return UpsertMaterialization(
        job=job_type.value.name,  # type: ignore
        strategy=materialization.strategy,
        schedule=materialization.schedule,
        config=DruidCubeConfigInput(
            spark=config.get("spark") or {},
            lookback_window=lookback_window,
        ),
    )


def _upsert_from_block(block: MaterializationSpec) -> UpsertCubeMaterialization:
    """The materialization intent that a declared block asks for."""
    return UpsertCubeMaterialization(
        job=MaterializationJobTypeEnum.DRUID_CUBE.value.name,  # type: ignore
        strategy=block.strategy,
        schedule=block.schedule,
        lookback_window=block.lookback_window,
        retention=block.retention,
        coverage=block.coverage,
        druid=block.druid,
        spark=block.spark,
        platform=block.platform,
        allow_fanout=bool(block.allow_fanout),
    )


def _block_matches(
    materialization: Materialization,
    block: MaterializationSpec,
) -> bool:
    """Whether a declared block asks for what a persisted materialization does."""
    return _upsert_from_materialization(materialization) == _upsert_from_block(block)


def _built_for_version(materialization: Materialization) -> str | None:
    """The cube version that a fused cube materialization's config was built for."""
    config = materialization.config if isinstance(materialization.config, dict) else {}
    cube = config.get("cube")
    return cube.get("version") if isinstance(cube, dict) else None


def adopted_materialization_of(revision: NodeRevision, version: str) -> bool:
    """
    Whether `revision` has an active materialization that was built for the cube
    version `version`, that is, one it adopted from that revision. Its workflow
    still writes a table named for `version`.
    """
    return any(
        materialization.deactivated_at is None
        and _built_for_version(materialization) == version
        for materialization in revision.materializations
    )


@dataclass
class CoverageBackfill:
    """
    The days a cube's declared coverage asks for, and where DJ writes them down
    once the query service takes the request.
    """

    span: tuple[date, date]
    materialization_id: int
    column_name: str


@dataclass
class CubeMaterializationSwap:
    """
    The query service work a cube materialization swap still owes, once DJ's own
    record of the swap is durable.
    """

    cube_name: str
    previous_version: str
    new_revision_id: int
    new_version: str
    rebuilt_names: list[str]
    superseded: list[Materialization]

    # The days to fill once the materialization is scheduled, resolved from the
    # cube's declared coverage against what its datasource already holds.
    backfill: CoverageBackfill | None = None

    # Whether this swap belongs to a branch-preview deploy, so the query service
    # can be told at schedule time rather than re-deriving it.
    is_branch_deploy: bool = False


@dataclass
class CubeMaterializationSwapOutcome:
    """
    What the query service made of a cube materialization swap.

    Only the scheduling half is reported. Stopping a superseded workflow can fail
    without the cube losing anything it was promised -- the replacement is already
    running -- so that failure stays where `stop_cube_materialization_workflows`
    puts it, and calling it a materialization failure here would point an operator
    at the wrong cube.
    """

    cube_name: str
    materialization_names: list[str]
    scheduled: bool
    error: str | None = None

    # The span a coverage backfill was launched over, and why it was not.
    backfill_span: tuple[date, date] | None = None
    backfill_error: str | None = None

    # Why a launched backfill was not written down.
    backfill_record_error: str | None = None


@dataclass
class ReconciledMaterialization:
    """
    One declared block and the materialization row it now owns.

    `changed` says whether DJ-side state actually moved for this row, so a deploy
    that re-declares what is already configured can skip the query service entirely.
    """

    block: MaterializationSpec
    materialization: Materialization
    changed: bool


async def reconcile_declared_materializations(
    session: AsyncSession,
    revision: NodeRevision,
    declared: Sequence[MaterializationSpec],
    *,
    access_checker: AccessChecker,
    current_user: User,
) -> tuple[list[ReconciledMaterialization], list[Materialization]]:
    """
    Bring a cube revision's materializations in line with its declared blocks.

    Returns what each declared block resolved to, and the materializations the
    blocks together superseded.

    A cube may declare more than one block -- typically an `incremental_time` build
    for freshness beside a periodic `full` rebuild that corrects late-arriving data
    -- and each is reconciled the same way. They cannot collide: the row name is
    derived from job, strategy and partition, the job is fixed for a cube and the
    strategies are unique by validation, so every declared block owns a row of its
    own.

    Mirrors what `POST /nodes/{name}/materialization/` does -- build the config, then
    update the row of the same name in place rather than inserting a second one,
    since `(name, node_revision_id)` is unique -- with one deliberate difference. The
    endpoint decides "unchanged" on `config` alone, but `schedule` and `strategy` are
    columns rather than config keys, so by that test a schedule-only edit compares
    equal and is silently dropped. Rescheduling is the whole point of a declared
    block, so all three are compared here.

    The declared blocks describe *the* materializations for their cube, so every
    other active row on the revision is deactivated. The rule is "any active row
    whose name no block built" rather than "any row of the same job type", because a
    cube's materializations are all writing one Druid datasource and a full rebuild
    replaces that datasource wholesale -- so a legacy `druid_measures_cube` row is
    just as much a competing writer as a second `druid_cube` row, and matching on job
    type would leave it running. The name is what carries the difference: it is
    derived from job, strategy and partition, so declaring a strategy the cube was
    not already materialized with builds a differently named row, and without this
    the cube ends up with two live workflows deleting each other's data.

    A cube planner row is the one thing left alone. It writes a datasource of its own
    and DJ cannot rebuild it from a declared block, so superseding it would stop a
    workflow nothing here can replace.
    """
    # Snapshotted before the builds, each of which sets the new materialization's
    # backref and so appends it to this very collection -- searching afterwards would
    # find the build itself, call it unchanged, and then detach it.
    before = list(revision.materializations)
    builds = [
        (
            block,
            await create_new_materialization(
                session,
                revision,
                _upsert_from_block(block),
                access_checker,
                current_user=current_user,
            ),
        )
        for block in declared
    ]
    built_names = {built.name for _, built in builds}
    superseded = [
        mat
        for mat in before
        if mat.name not in built_names
        and not mat.deactivated_at
        and not mat.is_cube_planner
    ]
    for materialization in superseded:
        materialization.deactivated_at = UTCDatetime.now(UTC)  # type: ignore

    reconciled = []
    for block, built in builds:
        existing = next((mat for mat in before if mat.name == built.name), None)
        if existing is None:
            session.add(built)
            reconciled.append(ReconciledMaterialization(block, built, True))
            continue

        # `create_new_materialization` sets the backref, which would insert a
        # duplicate row alongside the one being updated.
        built.node_revision = None  # type: ignore
        # A row adopted from an earlier revision keeps the config built for that
        # revision, so its config never equals a fresh build. It is unchanged when
        # the block asks for what the row already does.
        unchanged = (
            (
                existing.config == built.config
                or (
                    _built_for_version(existing) not in (None, revision.version)
                    and _block_matches(existing, block)
                )
            )
            and existing.schedule == built.schedule
            and existing.strategy == built.strategy
            and existing.deactivated_at is None
            and not superseded
        )
        if unchanged:
            reconciled.append(ReconciledMaterialization(block, existing, False))
            continue
        existing.config = built.config
        existing.schedule = built.schedule
        existing.strategy = built.strategy
        existing.deactivated_at = None
        reconciled.append(ReconciledMaterialization(block, existing, True))
    return reconciled, superseded


def _can_adopt(
    old_revision: NodeRevision,
    new_revision: NodeRevision,
    superseded: Sequence[Materialization],
    declared: Sequence[MaterializationSpec],
) -> bool:
    """
    Whether a new cube revision can take over the superseded revision's
    materializations as they are.

    The caller has already decided that the old table is still valid. This adds the
    conditions for keeping the config unchanged:
    - The metrics and dimensions are in the same order. A reorder can give two
      columns that share a short name each other's alias, and the adopted config
      keeps the old aliases.
    - Every row is a fused cube materialization that records its workflow names, so
      a later swap or teardown stops the workflow that really runs.
    - A declared block asks for what the row already does. Otherwise the push
      changes the schedule (or another setting) and the row must be rebuilt.
    """
    if (
        old_revision.cube_node_metrics != new_revision.cube_node_metrics
        or old_revision.cube_node_dimensions != new_revision.cube_node_dimensions
    ):
        return False
    for materialization in superseded:
        if (
            _built_for_version(materialization) is None
            or not materialization.workflow_names
        ):
            return False
        if declared and not any(
            _block_matches(materialization, block) for block in declared
        ):
            return False
    return True


async def _adopt_cube_materializations(
    session: AsyncSession,
    old_revision: NodeRevision,
    new_revision: NodeRevision,
    superseded: Sequence[Materialization],
    *,
    current_user: User,
) -> CubeMaterializationSwap:
    """
    Move the superseded revision's materializations to the new revision unchanged.

    Each row is copied with its config, so it keeps the table, the datasource and
    the workflow it was built with, and the old row is deactivated. The availability
    is copied too, so the new revision serves the same data at once. Nothing is
    scheduled and nothing is stopped: the workflow keeps running, and the
    availability it posts follows its table to the new revision
    (`api/data.py`). The returned swap carries no query service work.
    """
    for materialization in superseded:
        session.add(
            Materialization(
                name=materialization.name,
                node_revision=new_revision,
                config=materialization.config,
                schedule=materialization.schedule,
                strategy=materialization.strategy,
                job=materialization.job,
                workflow_names=materialization.workflow_names,
            ),
        )
        materialization.deactivated_at = UTCDatetime.now(UTC)  # type: ignore
    await session.refresh(old_revision, ["availability"])
    availability = old_revision.availability
    new_revision.availability = (
        _copy_availability(availability) if availability is not None else None
    )
    names = [mat.name for mat in superseded]
    session.add(
        History(
            entity_type=EntityType.MATERIALIZATION,
            entity_name=old_revision.name,
            node=old_revision.name,
            activity_type=ActivityType.STATUS_CHANGE,
            details={
                "message": (
                    f"Cube updated to {new_revision.version}. The previous "
                    "version's table is still valid, so the new version adopted "
                    "its materializations and availability. The workflows keep "
                    "running."
                ),
                "previous_version": old_revision.version,
                "new_version": new_revision.version,
                "adopted_materializations": names,
                "previous_table_usable": True,
            },
            user=current_user.username,
        ),
    )
    await session.flush()
    return CubeMaterializationSwap(
        cube_name=old_revision.name,
        previous_version=old_revision.version,
        new_revision_id=new_revision.id,
        new_version=new_revision.version,
        rebuilt_names=[],
        superseded=[],
    )


def _copy_availability(state: AvailabilityState) -> AvailabilityState:
    """A new availability state with the same values as `state`."""
    return AvailabilityState(
        **{
            attr.key: getattr(state, attr.key)
            for attr in sa_inspect(AvailabilityState).column_attrs
            if attr.key not in ("id", "updated_at")
        },
    )


async def swap_cube_materializations(
    session: AsyncSession,
    old_revision: NodeRevision,
    new_revision: NodeRevision,
    *,
    access_checker: AccessChecker,
    current_user: User,
    previous_table_usable: bool,
    declared: Sequence[MaterializationSpec] = (),
) -> CubeMaterializationSwap | None:
    """
    Rebuild a cube's materializations against a new revision and retire the old ones.

    Materializations belong to a single `NodeRevision` and availability is scoped to
    the revision encoded in the materialized table name, so without this a new cube
    revision -- including a metadata-only one -- has neither: the cube silently falls
    back to live queries while the superseded revision's workflow keeps posting
    availability for a table built from the old definition. Every new revision
    therefore swaps, no matter how insignificant the change was.

    Rebuilt rather than copied: a stored config embeds the cube version plus combiner
    SQL and a Druid spec derived from the old definition, so the new revision goes
    back through `create_new_materialization`. The old materialization is the default
    source of the user's intent because it is often the only record of it -- a cube
    materialized through the UI has no YAML to read it from. A cube that does declare
    `materialization:` passes it as `declared`, which wins, so a push that edits both
    a metric and the schedule rebuilds with the new schedule rather than the old.

    `previous_table_usable` is the caller's answer to whether the superseded
    revision's materialized table is still valid (`is_non_trivial_cube_change`
    inverted). When it is, and `_can_adopt` agrees, the new revision adopts the
    materializations instead (`_adopt_cube_materializations`): the same table, the
    same datasource and the same running workflow, with nothing to schedule or stop.
    The answer is also recorded on the history event.

    Touches only DJ-side state, and returns the query service work still owed --
    `None` when the cube had nothing materialized and there is no work at all. The
    caller commits and then hands the result to `apply_cube_materialization_swap`, so
    a query service that is slow or unreachable can neither hold the transaction open
    nor leave DJ's record of what is active disagreeing with what was requested.
    """
    # A cube planner row is stopped but not rebuilt. It is written by `POST
    # /cubes/{name}/materialize` in a dialect this rebuild cannot produce -- and,
    # since both dialects are stored under the same job class, feeding one through
    # here recovers it as a fused materialization, with a name that collides with
    # the fused row of a cube that has both. Its workflow is stopped all the same:
    # left running, it keeps building the old definition, and its availability
    # posts can land on the new revision. The planner builds the new revision when
    # it is asked to materialize it.
    superseded = [
        mat for mat in old_revision.materializations if not mat.deactivated_at
    ]
    if not superseded:
        return None
    rebuildable = [mat for mat in superseded if not mat.is_cube_planner]

    # The rebuild reads the new revision's columns, partitions and cube elements.
    # Neither caller is guaranteed to have those loaded -- the API path has just
    # committed the revision -- and a lazy load from async code would fail, so pull
    # them in up front. The result is reassigned rather than discarded: the query
    # would otherwise look dead, when what it is doing is populating the very
    # instance the rest of this function walks.
    loaded = (
        (
            await session.execute(
                select(NodeRevision)
                .where(NodeRevision.id == new_revision.id)
                .options(*NodeRevision.cube_load_options()),
            )
        )
        .unique()
        .scalar_one_or_none()
    )
    new_revision = loaded or new_revision

    if previous_table_usable and _can_adopt(
        old_revision,
        new_revision,
        superseded,
        declared,
    ):
        return await _adopt_cube_materializations(
            session,
            old_revision,
            new_revision,
            superseded,
            current_user=current_user,
        )

    rebuilt: list[Materialization] = []
    for materialization in rebuildable:
        try:
            upsert = _upsert_from_materialization(materialization)
            if declared and isinstance(upsert, UpsertCubeMaterialization):
                # The declared block wins over the recovered intent: a cube that
                # declares `materialization:` has its config in the repo, so a
                # rebuild triggered by the same deploy must build what the YAML now
                # says. Only cube materializations can be declared; anything else
                # keeps what was recovered.
                #
                # Which block, when the cube declares several: the one naming the
                # strategy this row was built with, since that is what identifies a
                # declared entry. A row whose strategy nothing declares falls to the
                # first block, which is what a cube declaring exactly one has always
                # done -- and is the only sensible answer, since a rebuild has to
                # produce something for a row that is being retired either way.
                block = next(
                    (
                        candidate
                        for candidate in declared
                        if candidate.strategy == upsert.strategy
                    ),
                    declared[0],
                )
                upsert = upsert.model_copy(
                    update={
                        "schedule": block.schedule,
                        "strategy": block.strategy,
                        "lookback_window": block.lookback_window,
                        "retention": block.retention,
                        "coverage": block.coverage,
                        "allow_fanout": bool(block.allow_fanout),
                    },
                )
            new_materialization = await create_new_materialization(
                session,
                new_revision,
                upsert,
                access_checker,
                current_user=current_user,
            )
            if new_materialization.name in {mat.name for mat in rebuilt}:
                # Two superseded rows can rebuild to one name -- a cube left with both
                # a `full` and an `incremental_time` materialization, rebuilt under a
                # declared block that names one strategy for both. `(name,
                # node_revision_id)` is unique, so the second is dropped rather than
                # failing the whole cube edit on an integrity error.
                new_materialization.node_revision = None  # type: ignore
                continue
            # `create_new_materialization` only sets the backref, and `new_revision`
            # is already persisted here, so nothing cascades the new row in for us.
            session.add(new_materialization)
            rebuilt.append(new_materialization)
        except Exception as exc:
            # A rebuild can become impossible -- e.g. the new revision no longer has
            # the temporal partition a cube materialization needs. The superseded
            # workflow still has to be stopped, and the cube edit that triggered the
            # swap must not fail because its materialization could not be carried
            # forward, so nothing here is allowed to propagate. Logged with the
            # traceback, since this is also where a genuine bug would land silently.
            _logger.warning(
                "Cannot rebuild materialization %s for cube=%s version=%s: %s",
                materialization.name,
                new_revision.name,
                new_revision.version,
                str(exc),
                exc_info=True,
            )
    for materialization in superseded:
        materialization.deactivated_at = UTCDatetime.now(UTC)  # type: ignore
    session.add(
        History(
            entity_type=EntityType.MATERIALIZATION,
            entity_name=old_revision.name,
            node=old_revision.name,
            activity_type=ActivityType.STATUS_CHANGE,
            details={
                "message": (
                    f"Cube updated to {new_revision.version}. Materializations were "
                    "rebuilt against the new version and the previous version's "
                    "workflows were stopped."
                ),
                "previous_version": old_revision.version,
                "new_version": new_revision.version,
                "stopped_materializations": [mat.name for mat in superseded],
                "rebuilt_materializations": [mat.name for mat in rebuilt],
                "previous_table_usable": previous_table_usable,
            },
            user=current_user.username,
        ),
    )
    await session.flush()
    return CubeMaterializationSwap(
        cube_name=old_revision.name,
        previous_version=old_revision.version,
        new_revision_id=new_revision.id,
        new_version=new_revision.version,
        rebuilt_names=[mat.name for mat in rebuilt],
        superseded=superseded,
    )


async def apply_cube_materialization_swap(
    session: AsyncSession,
    swap: CubeMaterializationSwap,
    query_service_client: QueryServiceClient | None,
    request_headers: dict[str, str] | None = None,
) -> CubeMaterializationSwapOutcome:
    """
    Hand a committed cube materialization swap to the query service.

    The replacement is scheduled before the superseded workflow is stopped, so the
    cube is never knowingly left with nothing running. The stop happens either way:
    DJ has already recorded the superseded materializations as inactive, and leaving
    their workflow running would keep posting availability for a table the current
    revision cannot use.

    A swap carrying a `backfill` span then fills the days the cube's datasource
    is missing, whether the swap just minted it or it was already there.

    Never raises. With no query service configured there is nothing to do at all.
    Returns what became of the scheduling instead, so a caller holding a report the
    author will read can say the materialization did not happen: the query service
    rejects a push for reasons DJ cannot anticipate -- ownership, data project
    authorization, table access -- and a log line is not where the person who ran
    the deploy is looking.
    """
    outcome = CubeMaterializationSwapOutcome(
        cube_name=swap.cube_name,
        materialization_names=list(swap.rebuilt_names),
        scheduled=True,
    )
    if not query_service_client:
        return outcome
    if swap.rebuilt_names:
        try:
            await schedule_materialization_jobs(
                session,
                node_revision_id=swap.new_revision_id,
                materialization_names=swap.rebuilt_names,
                query_service_client=query_service_client,
                request_headers=request_headers,
                is_branch_deploy=swap.is_branch_deploy,
            )
        except Exception as exc:
            _logger.warning(
                "Failed to schedule rebuilt materializations for cube=%s version=%s: "
                "%s (continuing)",
                swap.cube_name,
                swap.new_version,
                str(exc),
                exc_info=True,
            )
            outcome.scheduled = False
            # Verbatim: the query service names the user, the job and the table it
            # refused, and paraphrasing that would cost the reader the only part of
            # the message that says what to do about it.
            outcome.error = str(exc)
    if swap.backfill and outcome.scheduled:
        await _launch_backfill(
            session,
            query_service_client,
            swap,
            swap.backfill,
            outcome,
            request_headers,
        )
    if swap.superseded:
        stop_cube_materialization_workflows(
            query_service_client=query_service_client,
            cube_name=swap.cube_name,
            cube_version=swap.previous_version,
            materializations=swap.superseded,
            request_headers=request_headers,
            survivors=await _swap_survivors(session, swap),
        )
    return outcome


async def _active_materializations(
    session: AsyncSession,
    node_revision_id: int,
) -> list[Materialization]:
    """The materializations still active on a node revision."""
    return list(
        (
            await session.execute(
                select(Materialization)
                .where(
                    Materialization.node_revision_id == node_revision_id,
                    Materialization.deactivated_at.is_(None),
                )
                .order_by(Materialization.id),
            )
        )
        .scalars()
        .all(),
    )


async def _swap_survivors(
    session: AsyncSession,
    swap: CubeMaterializationSwap,
) -> list[Materialization]:
    """
    The cube's materializations a swap leaves running beside the ones it stops.

    Only a swap within one revision has any: a version bump supersedes every row
    of the old revision, and no row of the new one shares a workflow with it.
    """
    if swap.previous_version != swap.new_version:
        return []
    superseded = {id(mat) for mat in swap.superseded}
    try:
        return [
            mat
            for mat in await _active_materializations(session, swap.new_revision_id)
            if id(mat) not in superseded
        ]
    except Exception as exc:  # pragma: no cover
        _logger.warning(
            "Cannot read the active materializations of cube=%s: %s (continuing)",
            swap.cube_name,
            str(exc),
        )
        return []


async def _launch_backfill(
    session: AsyncSession,
    query_service_client: QueryServiceClient,
    swap: CubeMaterializationSwap,
    backfill: CoverageBackfill,
    outcome: CubeMaterializationSwapOutcome,
    request_headers: dict[str, str] | None = None,
) -> None:
    """
    Fill the days the cube declares but its Druid datasource does not hold.

    Launched and left: the workflow runs one job per partition, long past this
    deploy. The span is written down only once the query service takes it, so a
    refused launch is asked for again next deploy. Never raises, and records on
    the outcome what the caller reports.

    The recorded backfill workflow goes with the request when the materialization
    has one. Without it the query service derives a name of its own, which is what
    a row written before DJ recorded any has to fall back on.
    """
    span = backfill.span
    materialization = await session.get(
        Materialization,
        backfill.materialization_id,
    )
    try:
        result = query_service_client.run_cube_backfill(
            CubeBackfillInput(
                cube_name=swap.cube_name,
                cube_version=swap.new_version,
                start_date=span[0],
                end_date=span[1],
                workflow_name=materialization.backfill_workflow
                if materialization
                else None,
            ),
            request_headers=request_headers,
        )
    except Exception as exc:
        _logger.warning(
            "Failed to backfill cube=%s version=%s over %s to %s: %s (continuing)",
            swap.cube_name,
            swap.new_version,
            span[0],
            span[1],
            str(exc),
            exc_info=True,
        )
        outcome.backfill_error = str(exc)
        return
    outcome.backfill_span = span
    try:
        await record_backfill(session, backfill, result.get("job_url"))
    except Exception as exc:
        _logger.warning(
            "Failed to record backfill for cube=%s over %s to %s: %s (continuing)",
            swap.cube_name,
            span[0],
            span[1],
            str(exc),
            exc_info=True,
        )
        outcome.backfill_record_error = str(exc)


def coverage_partition(revision: NodeRevision) -> Column | None:
    """
    The one temporal partition a coverage backfill runs over.

    Coverage is a span of days on a single axis. A cube partitioned on more than
    one temporal column, or on none, has no such axis, so nothing here can say
    which days it holds or which column a backfill would name.
    """
    partitions = revision.temporal_partition_columns()
    return partitions[0] if len(partitions) == 1 else None


def coverage_gap(
    span: tuple[date, date],
    revision: NodeRevision,
) -> tuple[date, date] | None:
    """
    The leading days of `span` a cube's datasource does not hold yet.

    Availability is a bounding box -- min of mins, max of maxes -- so the only
    knowably missing days are the ones before its earliest. A hole inside the
    span cannot be seen from here, and the trailing edge is the schedule's job.

    A cube with no availability holds nothing, so the whole span is missing.
    `None` when the cube already reaches back far enough, or when its
    availability cannot be read against the partition format.
    """
    start, end = span
    availability = revision.availability
    if availability is None:
        return span
    partition = coverage_partition(revision)
    values = availability.min_temporal_partition or []
    if partition is None or len(values) != 1:
        return None
    # Availability may hold a number.
    covered = parse_partition_value(str(values[0]), partition.partition.format)
    if covered is None or covered <= start:
        return None
    return start, min(covered - timedelta(days=1), end)


async def backfill_recorded(
    session: AsyncSession,
    materialization: Materialization,
    start: date,
) -> bool:
    """
    Whether DJ already launched a backfill reaching back to `start`.

    Availability does not move until a backfill lands, so the deploy after one
    sees the same gap and would ask for all of it again. A launch the query
    service refused writes nothing, so the next deploy asks again. Only DJ's own
    records count: it writes ISO dates, while a backfill run from the API carries
    partition-format values that do not mean the same thing.

    Read by query rather than off `materialization.backfills`, which a cube
    materialized for the first time has not loaded.
    """
    specs = (
        (
            await session.execute(
                select(Backfill.spec).where(
                    Backfill.materialization_id == materialization.id,
                ),
            )
        )
        .scalars()
        .all()
    )
    for spec in specs:
        for entry in spec or []:
            span = entry.get("range") if isinstance(entry, dict) else None
            recorded = _as_day(span[0]) if span else None
            if recorded and recorded <= start:
                return True
    return False


def coverage_backfill(
    materialization: Materialization,
    column: Column,
    span: tuple[date, date],
) -> CoverageBackfill:
    """
    The record a launched coverage backfill will write.
    """
    return CoverageBackfill(
        span=span,
        materialization_id=materialization.id,
        column_name=amenable_name(column.cube_element_name),
    )


async def record_backfill(
    session: AsyncSession,
    backfill: CoverageBackfill,
    url: str | None = None,
) -> None:
    """
    Note the span DJ launched, beside the cube's other backfills.

    Written after the deploy commits, so it commits on its own. The workflow's
    url goes with it, so a person can check what the row stands for.
    """
    span = backfill.span
    session.add(
        Backfill(
            materialization_id=backfill.materialization_id,
            spec=[
                PartitionBackfill(
                    column_name=backfill.column_name,
                    range=[span[0].isoformat(), span[1].isoformat()],
                ).model_dump(),
            ],
            urls=[url] if url else [],
        ),
    )
    await session.commit()


def _as_day(value: Any) -> date | None:
    """A recorded range bound, if DJ wrote it."""
    try:
        return date.fromisoformat(value)
    except (TypeError, ValueError):
        return None


def recorded_workflow_names(materialization: Materialization) -> list[str]:
    """
    The workflow names DJ wrote down for a materialization.

    Kept on the row, except for a cube planner row, which keeps them in its config.
    """
    config = materialization.config if isinstance(materialization.config, dict) else {}
    return list(materialization.workflow_names or config.get("workflow_names") or [])


def stop_cube_materialization_workflows(
    query_service_client: QueryServiceClient,
    cube_name: str,
    cube_version: str,
    materializations: list[Materialization],
    request_headers: dict[str, str] | None = None,
    survivors: Sequence[Materialization] = (),
) -> str | None:
    """
    Ask the query service to stop the workflows behind cube materializations.

    Workflow names recorded on the materialization rows are stopped together in one
    call. A cube planner row keeps its names in its config instead, which nothing
    rebuilds, so those are read too. Materializations predating persisted workflow
    names fall back to the cube name + version endpoint, whose arguments are
    identical for every materialization on a revision, so it is called at most once.

    `survivors` are the cube's materializations that stay active. A cube can have
    one materialization per strategy, so stopping one must not stop another: a
    name a survivor also recorded is not stopped, and the fallback is told which
    strategies to stop rather than stopping the whole cube version. Before each
    strategy had its own workflow, two rows could record the same name.

    Never raises: a query service that is unreachable, or that has already forgotten
    the workflow, must not block the DJ-side operation that triggered the teardown.
    Returns a message describing the failure instead, `None` when there was none, so
    a caller with somewhere to report it does not have to settle for a log line: DJ
    has already dropped its own record of the materialization, and a workflow left
    running past that point is one nothing will ever clean up.
    """
    kept = {
        name for survivor in survivors for name in recorded_workflow_names(survivor)
    }
    workflow_names: list[str] = []
    legacy_strategies: list[str | None] = []
    for materialization in materializations:
        recorded = recorded_workflow_names(materialization)
        if recorded:
            for name in recorded:
                if name not in kept and name not in workflow_names:
                    workflow_names.append(name)
            continue
        strategy = (
            # Scoped only when something else on the cube keeps running, and only
            # for a `druid_cube` row: the query service names only those per
            # strategy, and an older job's workflow name tells no strategy.
            MaterializationStrategy(materialization.strategy).value
            if survivors
            and materialization.strategy
            and materialization.job
            == MaterializationJobTypeEnum.DRUID_CUBE.value.job_class
            else None
        )
        if strategy not in legacy_strategies:
            legacy_strategies.append(strategy)
    try:
        if workflow_names:
            query_service_client.deactivate_workflows(
                workflow_names=workflow_names,
                request_headers=request_headers,
            )
            _logger.info(
                "Deactivated workflows for cube=%s: %s",
                cube_name,
                workflow_names,
            )
        for strategy in legacy_strategies:
            query_service_client.deactivate_cube_workflow(
                cube_name,
                version=cube_version,
                request_headers=request_headers,
                **({"strategy": strategy} if strategy else {}),
            )
            _logger.info(
                "Deactivated workflow for cube=%s version=%s strategy=%s (legacy)",
                cube_name,
                cube_version,
                strategy,
            )
    except Exception as exc:
        _logger.warning(
            "Failed to deactivate workflows for cube=%s version=%s: %s (continuing)",
            cube_name,
            cube_version,
            str(exc),
        )
        names = ", ".join(f"`{mat.name}`" for mat in materializations)
        return (
            f"Cube `{cube_name}`: DJ retired the materialization {names} at version "
            f"{cube_version}, but the query service did not stop its workflow: {exc}. "
            f"The workflow may still be running."
        )
    return None


@dataclass
class NodeMaterializationTeardown:
    """
    The workflows one node revision still has running, and everything needed to
    stop them once the rows recording them are gone.

    ``materializations`` are detached copies, not rows: they outlive the delete.
    """

    node_name: str
    node_version: str
    node_type: NodeType
    materializations: list[Materialization]


async def collect_materialization_teardowns(
    session: AsyncSession,
    node_names: list[str],
) -> list[NodeMaterializationTeardown]:
    """
    Read what the query service is still running for a set of nodes about to be
    deleted, before deleting them takes the answer away.

    Deleting a node cascades its materialization rows away, so the workflow names
    they carry have to be read first: afterwards DJ no longer knows what to stop,
    and the workflow keeps firing on schedule against a table nobody reads.

    Every active materialization on every revision counts, not just the current
    one. A superseded revision's rows are marked deactivated when their workflow is
    stopped, so a row that is still active is a workflow that is still running.

    Cube planner rows are included, unlike during a revision swap where DJ spares
    them because it cannot rebuild what it stops. A deletion rebuilds nothing, and
    the planner's row is the only place its workflow names are written down.

    What comes back are copies holding just the fields the teardown reads,
    never rows attached to the session: the workflows are stopped after the commit
    that deleted them, where a real row would either be expired and unable to answer
    or gone from the database entirely.
    """
    if not node_names:
        return []
    rows = (
        await session.execute(
            select(
                Materialization.name,
                Materialization.config,
                Materialization.workflow_names,
                NodeRevision.name.label("node_name"),
                NodeRevision.version,
                Node.type,
            )
            .join(NodeRevision, Materialization.node_revision_id == NodeRevision.id)
            .join(Node, Node.id == NodeRevision.node_id)
            .where(
                Node.name.in_(node_names),
                Materialization.deactivated_at.is_(None),
            )
            .order_by(NodeRevision.name, NodeRevision.version, Materialization.name),
        )
    ).all()
    teardowns: dict[tuple[str, str], NodeMaterializationTeardown] = {}
    for row in rows:
        teardown = teardowns.setdefault(
            (row.node_name, row.version),
            NodeMaterializationTeardown(
                node_name=row.node_name,
                node_version=row.version,
                node_type=row.type,
                materializations=[],
            ),
        )
        teardown.materializations.append(
            Materialization(
                name=row.name,
                config=row.config,
                workflow_names=row.workflow_names,
            ),
        )
    return list(teardowns.values())


def stop_materialization_workflows(
    query_service_client: QueryServiceClient | None,
    teardowns: list[NodeMaterializationTeardown],
    request_headers: dict[str, str] | None = None,
) -> list[str]:
    """
    Stop the workflows behind materializations that a deletion has erased.

    Call this only after the deletion has committed: the query service is a remote
    call that must not hold the transaction open, and telling it to stop a workflow
    for a deletion that then rolls back is worse than not telling it at all.

    Cubes go through the cube teardown, which knows about persisted workflow names
    and the cube-name fallback for rows written before them. Everything else is a
    node-and-materialization-name deactivation, the same call node deactivation
    makes.

    Never raises: a query service that is unreachable must not turn a deletion the
    user already asked for -- and that has already happened -- into an error.
    Returns one message per failure for the caller to report.
    """
    if not query_service_client:
        return []
    failures: list[str] = []
    for teardown in teardowns:
        if teardown.node_type == NodeType.CUBE:
            failure = stop_cube_materialization_workflows(
                query_service_client=query_service_client,
                cube_name=teardown.node_name,
                cube_version=teardown.node_version,
                materializations=teardown.materializations,
                request_headers=request_headers,
            )
            if failure:
                failures.append(failure)
            continue
        for materialization in teardown.materializations:
            try:
                query_service_client.deactivate_materialization(
                    teardown.node_name,
                    materialization.name,
                    node_version=teardown.node_version,
                    request_headers=request_headers,
                )
                _logger.info(
                    "Deactivated materialization %s for node=%s version=%s",
                    materialization.name,
                    teardown.node_name,
                    teardown.node_version,
                )
            except Exception as exc:
                _logger.warning(
                    "Failed to deactivate materialization %s for node=%s version=%s: "
                    "%s (continuing)",
                    materialization.name,
                    teardown.node_name,
                    teardown.node_version,
                    str(exc),
                )
                failures.append(
                    f"Node `{teardown.node_name}`: DJ deleted the materialization "
                    f"`{materialization.name}` at version {teardown.node_version}, "
                    f"but the query service did not stop its workflow: {exc}. The "
                    f"workflow may still be running.",
                )
    return failures


async def schedule_materialization_jobs(
    session: AsyncSession,
    node_revision_id: int,
    materialization_names: list[str],
    query_service_client: QueryServiceClient,
    request_headers: dict[str, str] | None = None,
    is_branch_deploy: bool = False,
) -> dict[str, MaterializationInfo]:
    """
    Schedule recurring materialization jobs
    """
    if not query_service_client:
        return {}  # No query service configured, skip scheduling

    materializations = await Materialization.get_by_names(
        session,
        node_revision_id,
        materialization_names,
    )
    materialization_jobs = {
        cls.__name__: cls for cls in MaterializationJob.__subclasses__()
    }
    previous = {
        materialization.name: recorded_workflow_names(materialization)
        for materialization in materializations
    }
    materialization_to_output = {}
    for materialization in materializations:
        clazz = materialization_jobs.get(materialization.job)
        if clazz and materialization.name:  # pragma: no cover
            materialization_to_output[materialization.name] = clazz().schedule(  # type: ignore
                materialization,
                query_service_client,
                request_headers=request_headers,
                is_branch_deploy=is_branch_deploy,
            )
    await record_workflow_names(session, materializations, materialization_to_output)
    await retire_dropped_workflows(
        session,
        node_revision_id,
        previous,
        materialization_to_output,
        query_service_client,
        request_headers,
    )
    return materialization_to_output


async def retire_dropped_workflows(
    session: AsyncSession,
    node_revision_id: int,
    previous: dict[str, list[str]],
    scheduled: dict[str, MaterializationInfo],
    query_service_client: QueryServiceClient,
    request_headers: dict[str, str] | None = None,
) -> list[str]:
    """
    Stop the workflows a rescheduled materialization no longer runs on.

    The query service can move a materialization to a new workflow name. When a
    cube got one workflow per strategy, a cube whose only materialization was
    `full` moved off the shared name. The old workflow is still active and runs on
    its schedule, and once the new names are recorded nothing else knows of it.
    So a name the row recorded before and does not record now is stopped, unless
    another active materialization of the revision still records it: before each
    strategy had its own workflow, two rows could record the same name.

    Never raises, and returns the names it stopped.
    """
    dropped = [
        name
        for mat_name, before in previous.items()
        if (info := scheduled.get(mat_name)) and info.workflow_names
        for name in before
        if name not in info.workflow_names
    ]
    if not dropped:
        return []
    try:
        claimed = {
            name
            for mat in await _active_materializations(session, node_revision_id)
            for name in recorded_workflow_names(mat)
        }
        retired = list(dict.fromkeys(name for name in dropped if name not in claimed))
        if retired:
            query_service_client.deactivate_workflows(
                workflow_names=retired,
                request_headers=request_headers,
            )
            _logger.info("Deactivated workflows no longer scheduled: %s", retired)
        return retired
    except Exception as exc:
        _logger.warning(
            "Failed to deactivate workflows %s that are no longer scheduled: %s "
            "(continuing)",
            dropped,
            str(exc),
        )
        return []


async def record_workflow_names(
    session: AsyncSession,
    materializations: list[Materialization],
    scheduled: dict[str, MaterializationInfo],
) -> None:
    """
    Write down the workflows the query service just started.

    Kept on the row rather than in the config, which every deploy rebuilds from the
    revision and compares to decide whether anything moved. Runs after the deploy
    commits, so it commits on its own, and never raises: a name DJ failed to record
    costs the next teardown its precision, not the deploy its result.
    """
    recorded = False
    for materialization in materializations:
        info = scheduled.get(materialization.name)
        if info and info.workflow_names:
            materialization.workflow_names = list(info.workflow_names)
            recorded = True
    if not recorded:
        return
    try:
        await session.commit()
    except Exception as exc:
        _logger.warning(
            "Failed to record workflow names for %s: %s (continuing)",
            [mat.name for mat in materializations],
            str(exc),
            exc_info=True,
        )
        await session.rollback()


async def schedule_materialization_jobs_bg(
    node_revision_id: int,
    materialization_names: list[str],
    query_service_client: QueryServiceClient,
    request_headers: dict[str, str] | None = None,
) -> None:
    """
    Schedule a materialization job in the background.
    """
    try:
        async with session_context() as session:
            await schedule_materialization_jobs(
                session=session,
                node_revision_id=node_revision_id,
                materialization_names=materialization_names,
                query_service_client=query_service_client,
                request_headers=request_headers,
            )
    except Exception:
        _logger.exception(
            "Error scheduling materialization jobs for node revision %s",
            node_revision_id,
        )


def _get_readable_name(expr):
    """
    Returns a readable name based on the columns in the expression. This is used
    if we want to represent the expression as a single measure, which needs a name
    """
    columns = [col for arg in expr.args for col in arg.find_all(ast.Column)]
    readable_name = "_".join(
        str(col.alias_or_name).rsplit(".", maxsplit=1)[-1] for col in columns
    )
    return (
        readable_name[: MAX_COLUMN_NAME_LENGTH - 28]
        + str(zlib.crc32(readable_name.encode("utf-8")))
        if columns
        else "placeholder"
    )


def decompose_expression(
    expr: ast.Aliasable | ast.Expression,
) -> tuple[ast.Expression, list[ast.Alias]]:
    """
    Takes a metric expression and (a) determines the measures needed to evaluate
    the metric and (b) includes the query expression needed to recombine these
    measures into the metric, given a materialized cube.

    Simple aggregations are operations that can be computed incrementally as new
    data is ingested, without relying on the results of other aggregations.
    Examples include SUM, COUNT, MIN, MAX.

    Some complex aggregations can be decomposed to simple aggregations: i.e., AVG(x) can
    be decomposed to SUM(x)/COUNT(x).
    """
    if isinstance(expr, ast.Alias):
        expr = expr.child  # pragma: no cover

    if isinstance(expr, ast.Number):
        return expr, []  # type: ignore

    if not expr.is_aggregation():  # type: ignore  # pragma: no cover
        return expr, [expr]  # type: ignore

    simple_aggregations = {"sum", "count", "min", "max"}
    if isinstance(expr, ast.Function):
        function_name = expr.alias_or_name.name.lower()
        readable_name = _get_readable_name(expr)

        if function_name in simple_aggregations:
            measure_name = ast.Name(f"{readable_name}_{function_name}")
            if not expr.args[0].is_aggregation():
                combiner: ast.Expression = ast.Function(
                    name=ast.Name(function_name),
                    args=[ast.Column(name=measure_name)],
                )
                return combiner, [expr.set_alias(measure_name)]

            combiner, measures = decompose_expression(expr.args[0])
            return (
                ast.Function(
                    name=ast.Name(function_name),
                    args=[combiner],
                ),
                measures,
            )

        if function_name == "avg":  # pragma: no cover
            numerator_measure_name = ast.Name(f"{readable_name}_sum")
            denominator_measure_name = ast.Name(f"{readable_name}_count")
            combiner = ast.BinaryOp(
                left=ast.Function(
                    ast.Name("sum"),
                    args=[ast.Column(name=numerator_measure_name)],
                ),
                right=ast.Function(
                    ast.Name("NULLIF"),
                    args=[
                        ast.Function(
                            ast.Name("count"),
                            args=[ast.Column(name=denominator_measure_name)],
                        ),
                        ast.Number(value=0),
                    ],
                ),
                op=ast.BinaryOpKind.Divide,
            )
            return combiner, [
                (
                    ast.Function(ast.Name("sum"), args=expr.args).set_alias(
                        numerator_measure_name,
                    )
                ),
                (
                    ast.Function(ast.Name("count"), args=expr.args).set_alias(
                        denominator_measure_name,
                    )
                ),
            ]
    acceptable_binary_ops = {
        ast.BinaryOpKind.Plus,
        ast.BinaryOpKind.Minus,
        ast.BinaryOpKind.Multiply,
        ast.BinaryOpKind.Divide,
    }
    if isinstance(expr, ast.BinaryOp):
        if expr.op in acceptable_binary_ops:  # pragma: no cover
            measures_combiner_left, measures_left = decompose_expression(expr.left)
            measures_combiner_right, measures_right = decompose_expression(expr.right)
            if expr.op == ast.BinaryOpKind.Divide and not (
                isinstance(measures_combiner_right, ast.Function)
                and measures_combiner_right.alias_or_name.name.lower() == "nullif"
            ):
                measures_combiner_right = ast.Function(
                    ast.Name("NULLIF"),
                    args=[measures_combiner_right, ast.Number(value=0)],
                )
            combiner = ast.BinaryOp(
                left=measures_combiner_left,
                right=measures_combiner_right,
                op=expr.op,
            )
            return combiner, measures_left + measures_right

    if isinstance(expr, ast.Cast):
        return decompose_expression(expr.expression)

    raise DJInvalidInputException(  # pragma: no cover
        f"Metric expression {expr} cannot be decomposed into its constituent measures",
    )
