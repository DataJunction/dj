import asyncio
import logging
import re
import time
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import cached_property
from typing import cast

from sqlalchemy import func, or_, select
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer, joinedload, load_only, noload, selectinload
from sqlalchemy.orm.attributes import flag_modified

from datajunction_server.api.helpers import (
    COLUMN_NAME_REGEX,
    _resolve_required_dimensions,
    dedupe_cube_elements,
    get_node_namespace,
)
from datajunction_server.construction.build_v2 import FullColumnName
from datajunction_server.database import Node, NodeRevision
from datajunction_server.database.attributetype import AttributeType
from datajunction_server.database.catalog import Catalog
from datajunction_server.database.column import Column, ColumnAttribute
from datajunction_server.database.dimensionlink import DimensionLink, JoinType
from datajunction_server.database.hierarchy import Hierarchy, HierarchyLevel
from datajunction_server.database.history import History
from datajunction_server.database.materialization import Materialization
from datajunction_server.database.metricmetadata import MetricMetadata
from datajunction_server.database.namespace import NodeNamespace
from datajunction_server.database.node import MissingParent, NodeRelationship
from datajunction_server.database.partition import Partition
from datajunction_server.database.tag import Tag, TagNodeRelationship
from datajunction_server.database.tag_type_claim import TagTypeClaim
from datajunction_server.database.user import OAuthProvider, User
from datajunction_server.errors import (
    DJError,
    DJException,
    DJInvalidDeploymentConfig,
    DJInvalidInputException,
    DJWarning,
    ErrorCode,
)
from datajunction_server.instrumentation.provider import get_metrics_provider
from datajunction_server.internal.access.authorization import (
    AccessChecker,
    AccessDenialMode,
)
from datajunction_server.internal.access.authorization.context import AuthContext
from datajunction_server.internal.checks.context import OwnerKinds, TagTypes
from datajunction_server.internal.checks.engine import CheckResult
from datajunction_server.internal.checks.engine import evaluate as evaluate_checks
from datajunction_server.internal.checks.manifest import (
    ManifestChecks,
    to_manifest_checks,
)
from datajunction_server.internal.checks.validator import (
    CheckGate,
    LoadedChecks,
    load_checks,
)
from datajunction_server.internal.custom_metadata import upsert_schema_specs
from datajunction_server.internal.deployment.checks import (
    DeclaredSchemas,
    build_bindings,
    build_fixtures,
    checks_match_last_deployment,
    resolve_declared_schemas,
    resolve_owner_kinds,
    resolve_tag_types,
    roll_up,
    unsupported_ruleset_guards,
)
from datajunction_server.internal.deployment.dimension_reachability import (
    DimensionReachability,
)
from datajunction_server.internal.deployment.fingerprints import (
    FingerprintMap,
    build_deployment_fingerprints,
)
from datajunction_server.internal.deployment.utils import (
    DeploymentContext,
    classify_parents,
    creates_cycle,
    extract_dimension_attribute_nodes,
    extract_dimension_refs_from_filters,
    extract_node_graph,
    topological_levels,
)
from datajunction_server.internal.deployment.validation import (
    CubeValidationData,
    NodeValidationResult,
    bulk_validate_node_data,
    parent_link_inputs,
    require_valid_published_nodes,
)
from datajunction_server.internal.history import EntityType
from datajunction_server.internal.impact import ReusableQuery, propagate_impact
from datajunction_server.internal.materializations import (
    CubeMaterializationSwap,
    CubeMaterializationSwapOutcome,
    NodeMaterializationTeardown,
    ReconciledMaterialization,
    apply_cube_materialization_swap,
    backfill_recorded,
    collect_materialization_teardowns,
    coverage_backfill,
    coverage_gap,
    coverage_partition,
    reconcile_declared_materializations,
    stop_materialization_workflows,
    swap_cube_materializations,
)
from datajunction_server.internal.namespace_locks import advisory_xact_lock
from datajunction_server.internal.namespaces import (
    authorize_namespace_deletions,
    get_git_info_for_namespace,
)
from datajunction_server.internal.nodes import (
    derive_frozen_measures_bulk,
    is_non_trivial_cube_change,
)
from datajunction_server.internal.tag_type_claims import (
    is_within,
    resolve_claim_namespace,
    upsert_tag_type_claims,
)
from datajunction_server.models.access import ResourceAction
from datajunction_server.models.base import labelize
from datajunction_server.models.deployment import (
    ChangeTier,
    CheckVerdict,
    ColumnSpec,
    CubeSpec,
    DeploymentResult,
    DeploymentSpec,
    DeploymentStatus,
    DimensionJoinLinkSpec,
    DimensionReferenceLinkSpec,
    LinkableNodeSpec,
    MaterializationAction,
    MaterializationSpec,
    MetricSpec,
    NodeCheckResults,
    NodeCheckVerdict,
    NodeRulesetVerdict,
    NodeSpec,
    SourceSpec,
    TagSpec,
    bump_version,
    change_tier_name,
    declared_materialization_blocks,
    eq_or_fallback,
    render_prefixes,
)
from datajunction_server.models.dimensionlink import (
    JoinLinkInput,
    LinkType,
    default_value_key,
    default_values_key,
    misplaced_node_column_message,
    missing_join_on_message,
)
from datajunction_server.models.filter_requirements import dump_filter_requirements
from datajunction_server.models.hierarchy import HierarchyLevelInput
from datajunction_server.models.history import ActivityType
from datajunction_server.models.materialization import MaterializationStrategy
from datajunction_server.models.node import (
    DEFAULT_DRAFT_VERSION,
    DEFAULT_PUBLISHED_VERSION,
    MetricUnit,
    NodeMode,
    NodeStatus,
    NodeType,
)
from datajunction_server.models.reaggregate import dump_reaggregate_spec
from datajunction_server.models.unit import (
    AtomicUnit,
    CompoundUnit,
    _get_unit_adapter,
    legacy_unit_to_structured,
    structured_to_legacy_unit,
)
from datajunction_server.sql.dag import get_metric_parents_map
from datajunction_server.sql.parsing.backends.exceptions import DJParseException
from datajunction_server.typing import UTCDatetime
from datajunction_server.utils import (
    SEPARATOR,
    Version,
    get_namespace_from_name,
    get_settings,
)

logger = logging.getLogger(__name__)

# A ruleset verdict reports only; what blocks is the member checks' gates.


def _version_key(version: str) -> tuple[int, int]:
    """A version as a sortable pair, so v10.0 outranks v9.0."""
    parsed = Version.parse(version)
    return parsed.major, parsed.minor


def _diff_column_metadata(
    new_cols: "list | None",
    old_cols: "list | None",
) -> list[str]:
    """Return human-readable notes for column metadata changes (attributes, display_name, etc.).

    Ignores type differences since column types are inferred by DJ, not user-specified.
    Returns an empty list when nothing changed.
    """

    new_map = {c.name: c for c in (new_cols or [])}
    old_map = {c.name: c for c in (old_cols or [])}
    notes: list[str] = []

    added = sorted(set(new_map) - set(old_map))
    removed = sorted(set(old_map) - set(new_map))
    if added:
        notes.append(f"Column added: {', '.join(added)}")
    if removed:
        notes.append(f"Column removed: {', '.join(removed)}")

    for col_name in sorted(set(new_map) & set(old_map)):
        new_col = new_map[col_name]
        old_col = old_map[col_name]
        col_notes: list[str] = []

        new_attrs = set(new_col.attributes or []) - {"primary_key"}
        old_attrs = set(old_col.attributes or []) - {"primary_key"}
        if new_attrs != old_attrs:
            added_a = sorted(new_attrs - old_attrs)
            removed_a = sorted(old_attrs - new_attrs)
            parts = []
            if added_a:
                parts.append(f"+{', '.join(added_a)}")
            if removed_a:
                parts.append(f"-{', '.join(removed_a)}")
            col_notes.append("attributes " + " ".join(parts))

        new_dn = new_col.display_name or ""
        old_dn = old_col.display_name or ""
        if new_dn != old_dn:
            col_notes.append(f"display_name {old_dn!r} → {new_dn!r}")

        new_desc = new_col.description or ""
        old_desc = old_col.description or ""
        if new_desc != old_desc:
            col_notes.append("description changed")

        if col_notes:
            notes.append(f"Column '{col_name}': {'; '.join(col_notes)}")

    return notes


def _blocks_by_strategy(
    blocks: list[MaterializationSpec],
) -> dict[MaterializationStrategy, MaterializationSpec]:
    """
    Declared blocks keyed by the strategy that identifies them.

    Comparing two declarations this way ignores the order they were written in,
    which carries no meaning: what a cube pulled from the server lists in name
    order, an author is free to write the other way round, and reading that as a
    change would report an update on every deploy of an untouched cube.
    """
    return {block.strategy: block for block in blocks}


class _DryRunRollback(Exception):
    """Sentinel exception that triggers a SAVEPOINT rollback in dry_run mode."""


class DeploymentTimer:
    """Accumulates phase timings and logs a summary table at the end."""

    def __init__(self):
        self._phases: list[tuple[str, float, str]] = []  # (name, ms, detail)
        self._start = time.perf_counter()

    def record(self, name: str, elapsed_ms: float, detail: str = ""):
        self._phases.append((name, elapsed_ms, detail))

    @contextmanager
    def phase(self, name: str):
        """Context manager that records the elapsed time for a named phase.

        Yields a mutable list — append a single string to set the detail:
            with timer.phase("deploy nodes") as p:
                results = await do_work()
                p.append(f"{len(results)} nodes")
        """
        detail: list[str] = []
        t = time.perf_counter()
        yield detail
        self.record(name, (time.perf_counter() - t) * 1000, detail[0] if detail else "")

    def log_summary(self, namespace: str, deployment_id: str):
        total_ms = (time.perf_counter() - self._start) * 1000
        accounted = sum(ms for _, ms, _ in self._phases)
        overhead = total_ms - accounted

        lines = [f"Deployment timing summary for {namespace} [{deployment_id}]:"]
        lines.append(f"  {'Phase':<40} {'Time':>10}  {'Detail'}")
        lines.append(f"  {'─' * 40} {'─' * 10}  {'─' * 30}")
        for name, ms, detail in self._phases:
            pct = (ms / total_ms * 100) if total_ms > 0 else 0
            lines.append(
                f"  {name:<40} {ms:>8.0f}ms  {detail}  ({pct:.0f}%)",
            )
        if overhead > 100:  # Only show if meaningful
            pct = (overhead / total_ms * 100) if total_ms > 0 else 0
            lines.append(
                f"  {'(unaccounted overhead)':<40} {overhead:>8.0f}ms  ({pct:.0f}%)",
            )
        lines.append(f"  {'─' * 40} {'─' * 10}")
        lines.append(f"  {'TOTAL':<40} {total_ms:>8.0f}ms")
        logger.info("\n".join(lines))


def _check_verdict(result: CheckResult) -> CheckVerdict:
    if result.skipped:
        return CheckVerdict.SKIPPED
    return CheckVerdict.PASSED if result.passed else CheckVerdict.FAILED


@dataclass
class DeploymentExecuteResult:
    """Return value of DeploymentOrchestrator.execute()."""

    results: list  # list[DeploymentResult]
    downstream_impacts: list  # list[ImpactedNode]
    warnings: list = field(default_factory=list)  # list[DJError]
    # One entry per node the governance checks ran on.
    check_results: list = field(default_factory=list)  # list[NodeCheckResults]


@dataclass
class ResourceRegistry:
    """
    Tracks all resources created/used during deployment
    """

    namespaces: list[NodeNamespace] = field(default_factory=list)
    tags: dict[str, Tag] = field(default_factory=dict)
    owners: dict[str, User] = field(default_factory=dict)
    catalogs: dict[str, Catalog] = field(default_factory=dict)
    nodes: dict[str, Node] = field(default_factory=dict)
    attributes: dict[str, AttributeType] = field(default_factory=dict)

    def add_tags(self, tags: dict[str, Tag]):
        self.tags.update(tags)

    def add_owners(self, owners: dict[str, User]):
        self.owners.update(owners)

    def add_catalogs(self, catalogs: dict[str, Catalog]):
        self.catalogs.update(catalogs)

    def add_nodes(self, nodes: dict[str, Node]):
        self.nodes.update(nodes)

    def set_namespaces(self, namespaces: list[NodeNamespace]):
        self.namespaces = namespaces

    def add_attributes(self, attributes: dict[str, AttributeType]):
        self.attributes.update(attributes)


@dataclass
class DeploymentPlan:
    to_deploy: list[NodeSpec]
    to_skip: list[NodeSpec]
    to_delete: list[NodeSpec]
    existing_specs: dict[str, NodeSpec]
    node_graph: dict[str, list[str]]
    external_deps: set[str]
    to_delete_namespaces: list[str] = field(default_factory=list)
    delete_references: dict[str, list[str]] = field(default_factory=dict)

    def is_empty(self) -> bool:
        return (
            not self.to_deploy and not self.to_delete and not self.to_delete_namespaces
        )

    @property
    def deletable_specs(self) -> list[NodeSpec]:
        return [
            spec
            for spec in self.to_delete
            if spec.rendered_name not in self.delete_references
        ]

    @property
    def linked_dimension_nodes(self) -> set[str]:
        return {
            link.rendered_dimension_node
            for node_spec in self.to_deploy
            if isinstance(node_spec, LinkableNodeSpec) and node_spec.dimension_links
            for link in node_spec.dimension_links
        }


class DeploymentOrchestrator:
    """
    Handles validation and deployment of all resources in a deployment specification
    """

    def __init__(
        self,
        deployment_spec: DeploymentSpec,
        deployment_id: str,
        session: AsyncSession,
        context: DeploymentContext,
        dry_run: bool = False,
        semantic_fingerprints: bool = True,
    ):
        # Deployment context
        self.deployment_spec = deployment_spec
        self.deployment_id = deployment_id
        self.session = session
        self.context = context
        self.dry_run = dry_run
        self.semantic_fingerprints = semantic_fingerprints

        # Deployment state tracking
        self.registry = ResourceRegistry()
        self.errors: list[DJError] = []
        self.warnings: list[DJError] = []
        self.deployed_results: list[DeploymentResult] = []
        self.check_results: list[NodeCheckResults] = []
        self._timer = DeploymentTimer()
        self._cube_materialization_swaps: list[CubeMaterializationSwap] = []
        self._materialization_teardowns: list[NodeMaterializationTeardown] = []
        # Cubes rebuilt onto a new, empty datasource.
        self._rebuilt_cubes: set[str] = set()
        self._branch_deploy: bool | None = None
        # Cube name -> the changed upstreams that pulled it into this deploy.
        self._cubes_bumped_by_upstream: dict[str, list[str]] = {}
        # Node name -> the tier its change earned, for those cubes to inherit.
        self._change_tiers: dict[str, ChangeTier] = {}
        # Unchanged nodes re-deployed only to retry a pre-existing failure.
        self._revalidation_only: set[str] = set()
        self._current_semantic_fingerprints: FingerprintMap = {}
        self._proposed_semantic_fingerprints: FingerprintMap = {}
        self._proposed_inferred_columns: dict[str, list[ColumnSpec]] = {}

    @property
    def _history_user(self) -> str:
        """
        Returns the username to record in History events.

        For git-backed deployments, uses the commit author (name or email) so that
        node revision history reflects the person who edited the YAML, not the CI
        service account that ran `dj push`.  Falls back to the authenticated user.
        """
        source = self.deployment_spec.source
        if source is not None and source.type == "git":
            author = source.commit_author_email or source.commit_author_name
            if author:
                return author
        return self.context.current_user.username

    def _warn_about_unmatched_cube_columns(self) -> None:
        """
        Warn about `columns:` entries naming no column of the cube. The comparison
        ignores them; without this the partition the author declared would just
        silently do nothing.
        """
        for spec in self.deployment_spec.nodes:
            if not isinstance(spec, CubeSpec):
                continue
            for unmatched in spec.unmatched_column_names:
                message = (
                    f"Cube '{spec.rendered_name}' declares column '{unmatched}', "
                    f"which is not one of its columns, so the settings on "
                    f"it have no effect. A cube's columns are its metrics "
                    f"and dimensions, named exactly as they appear there."
                )
                self.warnings.append(
                    DJError(
                        code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                        message=message,
                    ),
                )
                self.deployed_results.append(
                    DeploymentResult(
                        name=spec.rendered_name,
                        deploy_type=DeploymentResult.Type.NODE,
                        status=DeploymentResult.Status.WARNING,
                        operation=DeploymentResult.Operation.NOOP,
                        message=message,
                    ),
                )

    async def execute(self) -> DeploymentExecuteResult:
        """Execute a deployment and record its outcome, including failed attempts."""
        start = time.perf_counter()
        status = "failed"
        try:
            result = await self._execute()
            status = (
                "failed"
                if any(
                    r.status == DeploymentResult.Status.FAILED for r in result.results
                )
                else "success"
            )
            return result
        except asyncio.CancelledError:
            status = "cancelled"
            raise
        finally:
            try:
                source = self.deployment_spec.source
                tags = {
                    "namespace": self.deployment_spec.namespace,
                    "dry_run": str(self.dry_run),
                    "source_type": source.type.value if source else "local",
                    "status": status,
                }
                provider = get_metrics_provider()
                provider.timer(
                    "dj.deployments.execute_latency_ms",
                    (time.perf_counter() - start) * 1000,
                    tags,
                )
                provider.counter("dj.deployments.execute", tags=tags)
            except Exception:
                logger.exception("Failed to record deployment execution metrics")

    async def _execute(self) -> DeploymentExecuteResult:
        """
        Validate and deploy all resources and nodes into the specified namespace.

        A single SAVEPOINT wraps setup, plan, and execution so that for
        ``dry_run=True`` every DB write is rolled back — including setup-phase
        writes (namespaces, tags, owners, catalogs, attributes) that would
        otherwise leak. The outer transaction is committed only for wet-runs.

        Returned ``results`` and ``downstream_impacts`` are populated inside
        the SAVEPOINT; Python references stay live after rollback, so dry-run
        callers still get the full impact analysis.

        Cube materialization swaps are the one piece of remote work deferred past
        the commit, so a deploy that rolls back has asked the query service to
        neither schedule nor stop anything.
        """
        start_total = time.perf_counter()
        self._timer = DeploymentTimer()
        logger.info(
            "Starting deployment of %d nodes in namespace %s",
            len(self.deployment_spec.nodes),
            self.deployment_spec.namespace,
        )

        self._warn_about_unmatched_cube_columns()

        result = DeploymentExecuteResult(results=[], downstream_impacts=[])
        try:
            async with self.session.begin_nested():
                await self._lock_namespace()
                result = await self._plan_and_execute()
                if self.dry_run:  # pragma: no branch
                    raise _DryRunRollback()
        except _DryRunRollback:
            pass
        else:
            # `else` only fires when no _DryRunRollback was raised, which
            # implies wet-run — commit the outer transaction.
            await self.session.commit()
            await self._apply_cube_materialization_swaps()
            result.results.extend(self._stop_deleted_node_materializations())

        # Warnings are only surfaced by the failure path (they ride along on
        # DJInvalidDeploymentConfig), so hand them back here too — otherwise a
        # deploy that succeeds with warnings silently drops them.
        result.warnings = list(self.warnings)

        elapsed_ms = (time.perf_counter() - start_total) * 1000
        _metrics_tags = {
            "namespace": self.deployment_spec.namespace,
            "dry_run": str(self.dry_run),
        }
        get_metrics_provider().gauge(
            "dj.deployments.node_count",
            len(self.deployed_results),
            _metrics_tags,
        )
        self._timer.log_summary(self.deployment_spec.namespace, self.deployment_id)
        logger.info(
            "Completed deployment for %s [%s] in %.3fs",
            self.deployment_spec.namespace,
            self.deployment_id,
            elapsed_ms / 1000,
        )
        return result

    async def _lock_namespace(self) -> None:
        """Queue overlapping deployments, dry runs included, behind each other.

        A deployment locks its namespace exclusively and its ancestors shared,
        root first, so ``team`` and ``team.sub`` queue but ``team.a`` and
        ``team.b`` do not. A dry run locks its own namespace shared too, so it
        waits for real deployments but not for other dry runs. The locks last
        until the commit or SAVEPOINT rollback.
        """
        namespace = self.deployment_spec.namespace
        parts = namespace.split(SEPARATOR)
        for depth in range(1, len(parts)):
            await advisory_xact_lock(
                self.session,
                f"dj:deploy:{SEPARATOR.join(parts[:depth])}",
                shared=True,
            )
        await advisory_xact_lock(
            self.session,
            f"dj:deploy:{namespace}",
            shared=self.dry_run,
        )

    async def _plan_and_execute(self) -> DeploymentExecuteResult:
        """Inner body of ``execute`` — runs inside the orchestrator's SAVEPOINT.

        Split out so that the caller (``execute``) owns transaction control:
        wrapping setup + plan + execute in one ``begin_nested()`` ensures
        dry-runs roll back all DB writes, including setup-phase writes
        (namespaces, tags, owners, catalogs, attributes).
        """
        with self._timer.phase("setup resources"):
            await self._setup_deployment_resources()

        with self._timer.phase("validate resources"):
            await self._validate_deployment_resources()

        if await self._is_copy_fast_path():
            with self._timer.phase("build plan (copy fast-path)"):
                deployment_plan = await self._build_copy_plan()
        else:
            with self._timer.phase("build plan") as p:
                deployment_plan, pre_results = await self._create_deployment_plan()
                p.append(
                    f"{len(deployment_plan.to_deploy)} to deploy, "
                    f"{len(deployment_plan.to_delete)} to delete",
                )
            self.deployed_results.extend(pre_results)

        self._guard_against_accidental_wipe(deployment_plan)

        # Authorize before any of the plan is applied; a denial raises inside the
        # SAVEPOINT, so setup-phase writes roll back too.
        await self._authorize_deployment_plan(deployment_plan)

        if deployment_plan.is_empty() and not self.deployment_spec.hierarchies:
            # Pre-aggregations still need reconciling on an otherwise-empty
            # deploy: to register specs, or to delete external pre-aggs that were
            # dropped from the spec.
            from datajunction_server.database.preaggregation import PreAggregation

            needs_preagg_reconcile = bool(
                self.deployment_spec.preaggregations,
            ) or bool(
                await PreAggregation.get_external_by_namespace(
                    self.session,
                    self.deployment_spec.namespace,
                ),
            )
            # Cube materializations still need reconciling too. A push that edits
            # only a `materialization:` block leaves every cube comparing equal, so
            # the plan this short-circuit is testing is exactly the one such a push
            # produces.
            declares_cube = any(
                isinstance(spec, CubeSpec) for spec in self.deployment_spec.nodes
            )
            if not needs_preagg_reconcile and not declares_cube:
                with self._timer.phase("governance checks"):
                    await self._run_governance_checks(deployment_plan)
                if self.semantic_fingerprints:
                    with self._timer.phase("build semantic fingerprints"):
                        await self._build_and_apply_semantic_fingerprints(
                            deployment_plan,
                            [],
                        )
                # A push that only drops a tag from the manifest changes no
                # nodes, so the reconcile has to run on this path too.
                self.deployed_results.extend(await self._reconcile_claimed_tags())
                return DeploymentExecuteResult(
                    results=await self._handle_no_changes(),
                    downstream_impacts=[],
                )

        downstream = await self._execute_deployment_plan(deployment_plan)
        # After the apply, so every node's output columns are known. A blocking
        # failure raises inside the SAVEPOINT, which undoes the deploy.
        with self._timer.phase("governance checks"):
            await self._run_governance_checks(deployment_plan)
        return DeploymentExecuteResult(
            results=self.deployed_results,
            downstream_impacts=downstream,
            check_results=self.check_results,
        )

    async def _authorize_deployment_plan(self, plan: DeploymentPlan) -> None:
        """
        Fail-closed authorization for the mutations this deploy will perform.

        Deploys run in a detached background task and bulk-create/update/delete
        nodes and namespaces, so re-authorize here against the deploying user,
        matching how the HTTP endpoints govern each resource: WRITE on the
        namespace a node is written into, DELETE on nodes and namespaces being
        removed, and explicit MANAGE on governed namespace boundaries being
        removed. Names are the rendered (fully-qualified) names, since that is
        what the deploy mutates and what RBAC scopes match against.
        """
        auth_context = await AuthContext.from_user(
            self.session,
            self.context.current_user,
        )
        access_checker = AccessChecker(auth_context)

        # WRITE: the deployment root plus the namespace each deployed node lands in.
        namespaces_to_write = {self.deployment_spec.namespace}
        for node_spec in plan.to_deploy:
            namespaces_to_write.add(get_namespace_from_name(node_spec.rendered_name))
        for namespace in sorted(namespaces_to_write):
            access_checker.add_namespace(namespace, ResourceAction.WRITE)

        # DELETE: nodes and namespaces removed by this deploy.
        for node_spec in plan.to_delete:
            access_checker.add_request_by_node_name(
                node_spec.rendered_name,
                ResourceAction.DELETE,
            )
        for namespace in plan.to_delete_namespaces:
            access_checker.add_namespace(namespace, ResourceAction.DELETE)

        await access_checker.check(on_denied=AccessDenialMode.RAISE)
        await authorize_namespace_deletions(
            self.session,
            plan.to_delete_namespaces,
            self.context.current_user,
            lock_lifecycle=False,
        )

    async def _run_governance_checks(self, plan: DeploymentPlan) -> None:
        """
        Compile the manifest's checks once, then evaluate them against every node
        the deploy declares or removes. Runs after the plan is applied, so a
        blocking failure undoes the deploy.
        """
        if not self.deployment_spec.checks:
            return

        manifest = to_manifest_checks(
            self.deployment_spec.checks,
            self.deployment_spec.rulesets,
        )
        entities = self._checked_entities(plan)
        # Only check affected nodes
        if await checks_match_last_deployment(
            self.session,
            self.deployment_spec.namespace,
            self.deployment_spec.checks,
            self.deployment_spec.rulesets,
        ):
            entities = self._affected_entities(plan, entities)
        node_types = {spec.node_type for spec, _ in entities}
        declared = await resolve_declared_schemas(
            self.session,
            self.deployment_spec.namespace,
            node_types,
        )
        tag_types = await resolve_tag_types(
            self.session,
            self.deployment_spec.tags,
            {tag for spec, _ in entities for tag in spec.tags},
        )
        owner_kinds = await resolve_owner_kinds(
            self.session,
            {
                owner
                for spec in [
                    *plan.to_deploy,
                    *plan.existing_specs.values(),
                ]
                for owner in spec.owners
            },
        )
        loaded = load_checks(manifest.checks, build_fixtures(declared, node_types))
        malformed = loaded.malformed + unsupported_ruleset_guards(manifest.rulesets)
        if malformed:
            for problem in malformed:
                self.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                        message=(
                            f"Check '{problem.check}': its `{problem.clause}` "
                            f"clause {problem.problem}."
                        ),
                    ),
                )
            raise DJInvalidDeploymentConfig(
                message="Invalid governance checks",
                errors=self.errors,
                warnings=self.warnings,
            )
        deployed_columns = await self._load_deployed_columns(entities)
        # Projecting and evaluating is pure CPU for as long as it takes, and on
        # the event loop it stops the worker answering its arbiter, which kills
        # the worker mid-deploy and leaves the deployment with no final status.
        blocked = await asyncio.to_thread(
            self._evaluate_checks,
            plan,
            manifest,
            loaded,
            declared,
            tag_types,
            owner_kinds,
            entities,
            deployed_columns,
        )

        if blocked:
            raise DJInvalidDeploymentConfig(
                message=f"Deployment blocked by {len(blocked)} failing check(s)",
                errors=self.errors,
                warnings=self.warnings,
            )

    def _evaluate_checks(
        self,
        plan: DeploymentPlan,
        manifest: ManifestChecks,
        loaded: LoadedChecks,
        declared: DeclaredSchemas,
        tag_types: TagTypes,
        owner_kinds: OwnerKinds,
        entities: list[tuple[NodeSpec, DeploymentResult.Operation]],
        deployed_columns: dict[str, list[ColumnSpec]],
    ) -> list[str]:
        """
        Evaluate every node against the compiled checks, returning the blocking
        failures. Synchronous so the caller can hand it to a worker thread.
        """
        in_flight = {spec.rendered_name: spec for spec in plan.to_deploy}
        # The spec this deploy will write wins over the one already deployed.
        current_specs = {**plan.existing_specs, **in_flight}
        # Only block_on_regression reads it, and projecting is not free.
        wants_previous = any(
            check.gate == CheckGate.BLOCK_ON_REGRESSION for check in loaded.checks
        )
        # A deploy can change a node's upstreams, so the deployed state has its
        # own graph. Building it parses a query per node, so parse only the
        # nodes being checked rather than everything already deployed.
        checked = {spec.rendered_name for spec, _ in entities}
        previous_graph = (
            extract_node_graph(
                [spec for name, spec in plan.existing_specs.items() if name in checked],
            )
            if wants_previous
            else {}
        )
        blocked: list[str] = []

        for spec, operation in entities:
            name = spec.rendered_name
            previous = plan.existing_specs.get(name)
            bindings = build_bindings(
                spec,
                previous=previous,
                dependencies=self._checked_dependencies(
                    plan.node_graph,
                    current_specs,
                    name,
                ),
                operation=operation,
                declared=declared.properties,
                tag_types=tag_types,
                owner_kinds=owner_kinds,
                outputs=self._deployed_columns(
                    plan,
                    name,
                    operation,
                    deployed_columns,
                ),
            )
            previous_bindings = None
            if wants_previous and previous is not None:
                previous_bindings = build_bindings(
                    previous,
                    previous=previous,
                    dependencies=self._checked_dependencies(
                        previous_graph,
                        plan.existing_specs,
                        name,
                    ),
                    operation=DeploymentResult.Operation.NOOP,
                    declared=declared.properties,
                    tag_types=tag_types,
                    owner_kinds=owner_kinds,
                )
            results = evaluate_checks(loaded.checks, bindings, previous_bindings)
            for result in results:
                if result.skipped:
                    continue
                message = self._check_message(name, result)
                if result.blocked:
                    blocked.append(message)
                    self.errors.append(
                        DJError(
                            code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                            message=message,
                        ),
                    )
                elif not result.passed:
                    self.warnings.append(
                        DJError(
                            code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                            message=message,
                        ),
                    )

            outcomes = roll_up(manifest.rulesets, results)
            node_results = NodeCheckResults(
                node=name,
                checks=[
                    NodeCheckVerdict(
                        check=result.check,
                        verdict=_check_verdict(result),
                        gate=str(result.gate),
                        description=result.description,
                    )
                    for result in results
                ],
                rulesets=[
                    NodeRulesetVerdict(
                        ruleset=outcome.ruleset,
                        verdict=outcome.verdict,
                        checks=list(outcome.ran),
                    )
                    for outcome in outcomes
                ],
            )
            self.check_results.append(node_results)
            self.deployed_results.append(
                DeploymentResult(
                    name=name,
                    deploy_type=DeploymentResult.Type.CHECK,
                    status=self._node_check_status(results),
                    operation=DeploymentResult.Operation.NOOP,
                    message=self._node_check_message(results),
                ),
            )

        return blocked

    async def _load_deployed_columns(
        self,
        entities: list[tuple[NodeSpec, DeploymentResult.Operation]],
    ) -> dict[str, list[ColumnSpec]]:
        """
        Each checked node's output columns as saved, by node name. Removed nodes
        are left out; their last deployed spec stands in.
        """
        names = [
            spec.rendered_name
            for spec, operation in entities
            if operation is not DeploymentResult.Operation.DELETE
        ]
        rows = await self.session.execute(
            select(Node.name, Column.name, Column.type, Column.order)
            .join(
                NodeRevision,
                (NodeRevision.node_id == Node.id)
                & (NodeRevision.version == Node.current_version),
            )
            .join(Column, Column.node_revision_id == NodeRevision.id)
            .where(Node.name.in_(names), Node.deactivated_at.is_(None))
            .order_by(Node.name, Column.order),
        )
        columns: dict[str, list[ColumnSpec]] = {}
        for node_name, column_name, column_type, order in rows:
            columns.setdefault(node_name, []).append(
                ColumnSpec(name=column_name, type=str(column_type), order=order),
            )
        return columns

    @staticmethod
    def _deployed_columns(
        plan: DeploymentPlan,
        name: str,
        operation: DeploymentResult.Operation,
        deployed_columns: dict[str, list[ColumnSpec]],
    ) -> list[ColumnSpec] | None:
        """
        A node's output columns once the deploy is applied. A node not saved
        yet falls back to its last deployed columns when it was skipped.
        """
        if name in deployed_columns:
            return deployed_columns[name]
        existing = plan.existing_specs.get(name)
        if operation is not DeploymentResult.Operation.NOOP or existing is None:
            return None
        return getattr(existing, "columns", None) or []

    @staticmethod
    def _checked_entities(
        plan: DeploymentPlan,
    ) -> list[tuple[NodeSpec, DeploymentResult.Operation]]:
        """Every node the deploy touches, with what it is doing to each."""
        operation = DeploymentResult.Operation
        return [
            *(
                (
                    spec,
                    operation.UPDATE
                    if spec.rendered_name in plan.existing_specs
                    else operation.CREATE,
                )
                for spec in plan.to_deploy
            ),
            *((spec, operation.NOOP) for spec in plan.to_skip),
            *((spec, operation.DELETE) for spec in plan.to_delete),
        ]

    @staticmethod
    def _affected_entities(
        plan: DeploymentPlan,
        entities: list[tuple[NodeSpec, DeploymentResult.Operation]],
    ) -> list[tuple[NodeSpec, DeploymentResult.Operation]]:
        """The nodes this deploy affects"""
        changed = {
            spec.rendered_name
            for spec, operation in entities
            if operation is not DeploymentResult.Operation.NOOP
        }
        if not changed:
            return []
        affected = set(changed)
        for name, upstreams in plan.node_graph.items():
            if changed.intersection(upstreams):
                affected.add(name)
        return [
            (spec, operation)
            for spec, operation in entities
            if spec.rendered_name in affected
        ]

    @staticmethod
    def _checked_dependencies(
        graph: dict[str, list[str]],
        specs: Mapping[str, NodeSpec],
        node_name: str,
    ) -> list[tuple[str, NodeSpec | None]]:
        """Upstreams as (name, spec). An upstream outside the deploy has no spec."""
        return [
            (upstream, specs.get(upstream)) for upstream in graph.get(node_name, [])
        ]

    @staticmethod
    def _node_check_status(
        results: Sequence[CheckResult],
    ) -> DeploymentResult.Status:
        """The worst verdict across a node's checks."""
        ran = [result for result in results if not result.skipped]
        if any(result.blocked for result in ran):
            return DeploymentResult.Status.FAILED
        if any(not result.passed for result in ran):
            return DeploymentResult.Status.WARNING
        if not ran:
            return DeploymentResult.Status.SKIPPED
        return DeploymentResult.Status.SUCCESS

    @staticmethod
    def _node_check_message(results: Sequence[CheckResult]) -> str:
        ran = [result for result in results if not result.skipped]
        if not ran:
            return f"No check applied here; {len(results)} skipped."
        failed = [result.check for result in ran if not result.passed]
        if not failed:
            return f"{len(ran)} check(s) passed."
        return (
            f"{len(failed)} of {len(ran)} check(s) failed: {', '.join(sorted(failed))}."
        )

    @staticmethod
    def _check_message(node: str, result: CheckResult) -> str:
        return f"Check '{result.check}' failed on {node}."

    async def _update_deployment_status(self):
        """
        Update deployment status with current results (skipped for dry runs).
        """
        if self.dry_run:
            return
        from datajunction_server.api.deployments import InProcessExecutor

        await InProcessExecutor.update_status(
            self.deployment_id,
            DeploymentStatus.RUNNING,
            self.deployed_results,
        )

    async def _setup_deployment_resources(self):
        """
        Setup all deployment-level resources
        """
        self.registry.set_namespaces(await self._setup_namespaces())
        if self.deployment_spec.managed_tag_types is not None:
            await upsert_tag_type_claims(
                self.session,
                self.deployment_spec.namespace,
                self.deployment_spec.managed_tag_types,
                current_user_id=self.context.current_user.id,
            )
        self.registry.add_tags(await self._setup_tags())
        self.registry.add_owners(await self._setup_owners())
        self.registry.add_catalogs(await self._setup_catalogs())
        self.registry.add_attributes(await self._setup_attributes())
        # `is not None`, not truthiness: an empty list is a manifest that manages
        # schemas and declares none, which retires them. Omitting the section
        # leaves them alone.
        if self.deployment_spec.custom_metadata_schemas is not None:
            await upsert_schema_specs(
                self.session,
                self.deployment_spec.namespace,
                self.deployment_spec.custom_metadata_schemas,
                current_user_id=self.context.current_user.id,
                # Index DDL is the one part a rolled-back SAVEPOINT would do for
                # nothing, and a dry run needs no index to report impact.
                build_indexes=not self.dry_run,
                shared_lock=self.dry_run,
            )
        logger.info(
            "Set up deployment resources: %d namespaces, %d tags, %d owners, %d catalogs, %d attributes",
            len(self.registry.namespaces),
            len(self.registry.tags),
            len(self.registry.owners),
            len(self.registry.catalogs),
            len(self.registry.attributes),
        )

    async def _validate_deployment_resources(self):
        """Validate deployment configuration and fail fast if invalid"""
        # Check for duplicate node specs
        node_names = [node.rendered_name for node in self.deployment_spec.nodes]
        if len(node_names) != len(set(node_names)):  # pragma: no branch
            duplicates = [
                name for name, count in Counter(node_names).items() if count > 1
            ]
            self.errors.append(
                DJError(
                    code=ErrorCode.ALREADY_EXISTS,
                    message=f"Duplicate nodes in deployment spec: {', '.join(duplicates)}",
                ),
            )

        if self.errors:
            raise DJInvalidDeploymentConfig(
                message="Invalid deployment configuration",
                errors=self.errors,
                warnings=self.warnings,
            )

    async def _auto_register_sources(
        self,
        missing_nodes: list[str],
    ) -> list[SourceSpec]:
        """
        Auto-register missing source nodes by introspecting catalog tables.

        This method takes a list of missing node names and attempts to register
        any that match the catalog.schema.table pattern by introspecting the
        catalog to get the table schema.

        Args:
            missing_nodes: List of node names that are missing from both
                          the deployment and the existing system

        Returns:
            List of SourceSpec objects that were successfully auto-registered
        """
        if not self.deployment_spec.auto_register_sources:
            return []

        if not missing_nodes:
            return []

        settings = get_settings()
        source_prefix = settings.source_node_namespace

        logger.info("Attempting to auto-register missing sources...")
        auto_registered_sources: list[SourceSpec] = []

        # Filter to only nodes that look like [source.]catalog.schema.table.
        # The catalog.schema.table parts are used for catalog lookup and column introspection;
        # the registered source node name preserves the original reference (including any prefix).
        missing_nodes_to_check: list[str] = []
        # Maps (catalog, schema, table) -> original full node name (may include source prefix)
        original_node_names: dict[tuple, str] = {}
        for original_name in missing_nodes:
            parts = original_name.split(".")
            stripped_parts = parts
            if source_prefix and parts[0] == source_prefix:
                stripped_parts = parts[1:]

            # Only consider tables that look like catalog.schema.table (3 parts)
            if len(stripped_parts) == 3:
                stripped_name = ".".join(stripped_parts)
                missing_nodes_to_check.append(stripped_name)
                original_node_names[tuple(stripped_parts)] = original_name

        if not missing_nodes_to_check:
            logger.info("No missing nodes match catalog.schema.table pattern")
            return []

        # Check if query service client is available
        if not self.context.query_service_client:
            logger.warning(
                "Query service client not available, cannot auto-register sources",
            )
            return []

        # Load all catalogs that match the first part of each candidate name.
        # Only attempt auto-registration for nodes whose catalog actually exists.
        candidate_catalog_names = {
            name.split(".")[0] for name in missing_nodes_to_check
        }
        available_catalogs = await Catalog.get_by_names(
            self.session,
            list(candidate_catalog_names),
        )
        available_catalog_map = {
            catalog.name: catalog for catalog in available_catalogs
        }
        missing_nodes_to_check = [
            name
            for name in missing_nodes_to_check
            if name.split(".")[0] in available_catalog_map
        ]

        if not missing_nodes_to_check:
            return []

        # Each SQL query runs against a single engine, so all missing source tables
        # must belong to the same catalog. If multiple catalogs are referenced, that
        # indicates a cross-catalog query which no engine can execute.
        if len(available_catalog_map) > 1:
            self.errors.append(
                DJError(
                    code=ErrorCode.UNKNOWN_ERROR,
                    message=(
                        "Auto-registration requires all missing source tables to belong to "
                        "the same catalog, but found tables from multiple catalogs: "
                        + ", ".join(sorted(available_catalog_map))
                        + ". Each SQL query runs against a single engine and cannot "
                        "reference tables from different catalogs."
                    ),
                ),
            )
            return []

        catalog_name = next(iter(available_catalog_map))
        _catalog = available_catalog_map[catalog_name]

        logger.info(
            "Found %d potential sources to auto-register in catalog %s: %s",
            len(missing_nodes_to_check),
            catalog_name,
            ", ".join(sorted(missing_nodes_to_check)),
        )

        # Build the flat list of (catalog, schema, table) tuples and a lookup back to names.
        # Use the original name (with any source prefix) as the registered node name.
        tables = []
        node_info = {}
        for missing_node_name in missing_nodes_to_check:
            catalog, schema, table = missing_node_name.split(".")
            tables.append((catalog, schema, table))
            node_info[(catalog, schema, table)] = original_node_names.get(
                (catalog, schema, table),
                missing_node_name,
            )

        request_headers = (
            dict(self.context.request.headers) if self.context.request else {}
        )
        engine = _catalog.engines[0] if _catalog.engines else None

        try:
            # The system catalog points at the DJ metadata Postgres — the same
            # DB the server is already connected to. The query service often
            # can't reach that engine (or isn't configured for it), so reflect
            # the table directly via SQLAlchemy instead of going over the QSC.
            if catalog_name == settings.seed_setup.system_catalog_name:
                columns_by_table = await _reflect_columns_via_sqlalchemy(
                    self.session,
                    tables,
                )
            else:
                columns_by_table = await self.context.query_service_client.get_columns_for_tables_batch(
                    tables=tables,
                    request_headers=request_headers,
                    engine=engine,
                )

            for (catalog, schema, table), columns in columns_by_table.items():
                if not columns:
                    logger.warning(
                        "No columns found for %s.%s.%s, skipping auto-registration",
                        catalog,
                        schema,
                        table,
                    )
                    continue

                missing_node_name = node_info[(catalog, schema, table)]
                source_spec = SourceSpec(
                    name=missing_node_name,
                    catalog=catalog,
                    schema_=schema,
                    table=table,
                    columns=[
                        ColumnSpec(name=col.name, type=str(col.type)) for col in columns
                    ],
                    description=(
                        f"Auto-registered source from {catalog}.{schema}.{table}"
                    ),
                )
                auto_registered_sources.append(source_spec)
                logger.info(
                    "Auto-registered source %s with %d columns",
                    missing_node_name,
                    len(columns),
                )

        except Exception as exc:
            for catalog, schema, table in tables:
                missing_node_name = node_info[(catalog, schema, table)]
                self.errors.append(
                    DJError(
                        code=ErrorCode.UNKNOWN_ERROR,
                        message=(
                            f"Failed to auto-register source `{missing_node_name}`: {exc!s}"
                        ),
                    ),
                )
            logger.error(
                "Failed to auto-register sources in catalog %s: %s",
                catalog_name,
                exc,
            )

        if auto_registered_sources:
            logger.info(
                "Successfully auto-registered %d sources",
                len(auto_registered_sources),
            )

        return auto_registered_sources

    async def _handle_no_changes(self) -> list[DeploymentResult]:
        """Handle case where no deployment changes are needed"""
        logger.info("No changes detected, skipping deployment")
        await self._update_deployment_status()
        return self.deployed_results

    def _apply_semantic_fingerprints(self) -> None:
        for result in self.deployed_results:
            if result.deploy_type != DeploymentResult.Type.NODE:
                continue
            if result.operation == DeploymentResult.Operation.DELETE:
                result.semantic_fingerprint = self._current_semantic_fingerprints.get(
                    result.name,
                )
                continue
            # Unchanged nodes have no fresh proposed value; fall back.
            result.semantic_fingerprint = self._proposed_semantic_fingerprints.get(
                result.name,
            ) or self._current_semantic_fingerprints.get(result.name)

    async def _build_and_apply_semantic_fingerprints(
        self,
        plan: DeploymentPlan,
        downstream: list,
        reusable_queries: dict[str, ReusableQuery] | None = None,
        current_columns: Mapping[str, list[ColumnSpec]] | None = None,
        proposed_columns: Mapping[str, list[ColumnSpec]] | None = None,
        unknown_proposed_columns: set[str] | None = None,
    ) -> None:
        target_names = {impact.name for impact in downstream} | {
            spec.rendered_name for spec in plan.to_delete
        }
        version = self.deployment_spec.semantic_fingerprint_version
        proposed_inferred_columns = {
            **(proposed_columns or {}),
            **self._proposed_inferred_columns,
        }
        only_proposed_names = {spec.rendered_name for spec in plan.to_deploy}
        fingerprint_build = await build_deployment_fingerprints(
            self.session,
            plan.existing_specs,
            self.deployment_spec.nodes,
            plan.deletable_specs,
            additional_target_names=target_names,
            only_proposed_names=only_proposed_names,
            version=version,
            pre_parsed_queries=reusable_queries,
            proposed_inferred_columns=proposed_inferred_columns,
            current_target_columns=current_columns if version == 2 else None,
            unknown_proposed_columns=(
                (unknown_proposed_columns or ()) if version == 2 else ()
            ),
            comparison_target_names=(
                {impact.name for impact in downstream} if version == 2 else ()
            ),
        )
        current, proposed = fingerprint_build.current, fingerprint_build.proposed
        comparisons = fingerprint_build.comparisons
        self._current_semantic_fingerprints = current
        self._proposed_semantic_fingerprints = proposed
        self._apply_semantic_fingerprints()
        for impact in downstream:
            proposed_fingerprint = proposed.get(impact.name)
            if current.get(impact.name) != proposed_fingerprint:
                impact.semantic_fingerprint = proposed_fingerprint
            if impact.name in comparisons:
                impact.semantic_comparison = comparisons[impact.name]

    async def _find_namespaces_to_create(self) -> set[str]:
        """
        Identify all namespaces that need to be created based on nodes in the deployment.
        """
        deployment_namespace = self.deployment_spec.namespace
        all_namespaces = {deployment_namespace}  # Start with deployment namespace

        def add_namespace_hierarchy(node_name: str) -> bool:
            """
            Helper to add a node's namespace and all parent namespaces.
            Returns True if the node is under the deployment namespace, False otherwise.
            """
            if SEPARATOR not in node_name:
                return True  # Root-level nodes are considered valid

            # Get the node's direct namespace (everything except the leaf name)
            node_namespace = node_name.rsplit(SEPARATOR, 1)[0]

            # Ensure node is actually under deployment namespace
            if not node_namespace.startswith(deployment_namespace):
                return False

            # Add all parent namespaces from deployment root to node's namespace
            parts = node_namespace.split(SEPARATOR)
            deployment_parts = deployment_namespace.split(SEPARATOR)

            # Build all namespace levels from deployment root to node's namespace
            for i in range(len(deployment_parts), len(parts) + 1):
                if parent_namespace := SEPARATOR.join(parts[:i]):  # pragma: no branch
                    all_namespaces.add(parent_namespace)

            return True

        # Process each node in the deployment spec
        for node in self.deployment_spec.nodes:
            node_name = node.rendered_name
            if not add_namespace_hierarchy(node_name):
                self.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_NAMESPACE,
                        message=f"Node '{node_name}' is not under deployment namespace '{deployment_namespace}'",
                        context="namespace validation",
                    ),
                )
                continue

            # Also add namespaces for dimension link targets
            if isinstance(node, LinkableNodeSpec) and node.dimension_links:
                for link in node.dimension_links:
                    add_namespace_hierarchy(link.rendered_dimension_node)

        return all_namespaces

    async def _find_namespaces_to_delete(self) -> list[str]:
        """
        Identify child namespaces of the deployment namespace that no longer
        appear in the local spec (folder structure) and should be pruned.

        The root deployment namespace itself is never returned — ``dj push``
        syncs *contents* of the namespace, not the namespace itself.
        """
        deployment_namespace = self.deployment_spec.namespace
        desired = await self._find_namespaces_to_create()
        existing = (
            (
                await self.session.execute(
                    select(NodeNamespace.namespace).where(
                        NodeNamespace.namespace.like(f"{deployment_namespace}.%"),
                    ),
                )
            )
            .scalars()
            .all()
        )
        # Deepest-first so children are removed before their parents (the
        # parent_namespace FK is ON DELETE RESTRICT).
        return sorted(
            (ns for ns in existing if ns not in desired),
            key=lambda ns: (ns.count(SEPARATOR), ns),
            reverse=True,
        )

    async def _setup_namespaces(self) -> list[NodeNamespace]:
        namespace_start = time.perf_counter()
        to_create = await self._find_namespaces_to_create()
        node_namespaces = []
        for namespace in sorted(to_create):
            node_namespace = await get_node_namespace(  # pragma: no cover
                session=self.session,
                namespace=namespace,
                raise_if_not_exists=False,
            )
            if not node_namespace:
                logger.info("Creating namespace `%s`", namespace)
                node_namespace = NodeNamespace(namespace=namespace)
                self.session.add(node_namespace)
            node_namespaces.append(node_namespace)
        await self.session.flush()
        logger.info(
            "Created %d namespaces in %.3fs",
            len(to_create),
            time.perf_counter() - namespace_start,
        )
        return node_namespaces

    async def _setup_tags(
        self,
    ) -> dict[str, Tag]:
        """
        Validate and upsert all tags defined in the deployment spec and used by nodes.
        """
        deployment_tag_specs = {
            tag_spec.name: tag_spec for tag_spec in self.deployment_spec.tags
        }
        used_tag_names = {
            tag for spec in self.deployment_spec.nodes for tag in spec.tags
        }
        all_tag_names = deployment_tag_specs.keys() | used_tag_names
        tag_options = [
            load_only(
                Tag.id,
                Tag.name,
                Tag.tag_type,
                Tag.description,
                Tag.display_name,
                Tag.tag_metadata,
                Tag.created_by_id,
            ),
            noload(Tag.created_by),
            noload(Tag.nodes),
        ]
        existing_tags = {
            tag.name: tag
            for tag in (
                await Tag.find_tags(
                    self.session,
                    tag_names=list(all_tag_names),
                    options=tag_options,
                )
                if all_tag_names
                else []
            )
        }

        # Validate all used tags are defined, either in the deployment spec or already exist
        undefined_tags = (
            used_tag_names
            - set(deployment_tag_specs.keys())
            - set(existing_tags.keys())
        )
        if undefined_tags:
            self.errors.append(
                DJError(
                    code=ErrorCode.TAG_NOT_FOUND,
                    message=f"Tags used by nodes but not defined: {', '.join(undefined_tags)}",
                ),
            )

        new_specs = {
            name: spec
            for name, spec in deployment_tag_specs.items()
            if name not in existing_tags
        }
        claims = await TagTypeClaim.get_owners(
            self.session,
            [spec.tag_type for spec in new_specs.values()],
        )
        if claims:
            authority = await resolve_claim_namespace(
                self.session,
                self.deployment_spec.namespace,
            )
            for tag_name, tag_spec in new_specs.items():
                owner = claims.get(tag_spec.tag_type)
                if owner is not None and not is_within(authority, owner):
                    self.errors.append(
                        DJError(
                            code=ErrorCode.ALREADY_EXISTS,
                            message=(
                                f"Tag `{tag_name}` has tag type `{tag_spec.tag_type}`, "
                                f"which is claimed by namespace `{owner}`. Tags of this "
                                "type can only be created by a deployment of that "
                                "namespace."
                            ),
                        ),
                    )

        # Upsert tags
        created: list[str] = []
        updated: list[str] = []
        new_tags: dict[str, Tag] = {}
        for tag_name, tag_spec in deployment_tag_specs.items():
            if tag_name in existing_tags:
                tag = existing_tags[tag_name]
                if self._update_tag(tag, tag_spec):
                    updated.append(tag_name)
            else:
                logger.info(
                    "Creating tag `%s` of type `%s`",
                    tag_name,
                    tag_spec.tag_type,
                )
                new_tags[tag_name] = Tag(
                    name=tag_name,
                    tag_type=tag_spec.tag_type,
                    description=tag_spec.description,
                    display_name=tag_spec.display_name or labelize(tag_name),
                    tag_metadata=tag_spec.tag_metadata or {},
                    created_by_id=self.context.current_user.id,
                )

        inserted = await self._insert_new_tags(new_tags, tag_options)
        created.extend(inserted)
        for tag_name, tag in new_tags.items():
            existing_tags[tag_name] = tag
            # A concurrent deployment created it first; apply this manifest's values.
            if tag_name not in inserted and self._update_tag(
                tag,
                deployment_tag_specs[tag_name],
            ):
                updated.append(tag_name)

        if created or updated:
            logger.info(
                "Tags in %s: created %d, updated %d, unchanged %d",
                self.deployment_spec.namespace,
                len(created),
                len(updated),
                len(deployment_tag_specs) - len(created) - len(updated),
            )
            await self.session.flush()  # Get IDs but don't commit
        return existing_tags

    def _update_tag(self, tag: Tag, tag_spec: TagSpec) -> bool:
        """Make *tag* match *tag_spec*; return whether anything changed."""
        if not tag_needs_update(tag, tag_spec):
            return False
        logger.info("Updating tag `%s` of type `%s`", tag.name, tag_spec.tag_type)
        tag.tag_type = tag_spec.tag_type
        tag.description = tag_spec.description
        tag.display_name = tag_spec.display_name or labelize(tag.name)
        tag.tag_metadata = tag_spec.tag_metadata or {}
        self.session.add(tag)
        return True

    async def _insert_new_tags(
        self,
        new_tags: dict[str, Tag],
        tag_options: list,
    ) -> list[str]:
        """Insert tags that do not exist yet and return the names this call created.

        Tag names are global, and a tag is looked up before it is inserted, so two
        deployments creating the same new tag collide on the unique name. On
        Postgres the second insert is skipped and the first one's tag is used.
        """
        if not new_tags:
            return []
        if self.session.get_bind().dialect.name != "postgresql":
            self.session.add_all(new_tags.values())
            return list(new_tags)
        rows = [
            {
                "name": tag.name,
                "tag_type": tag.tag_type,
                "description": tag.description,
                "display_name": tag.display_name,
                "tag_metadata": tag.tag_metadata,
                "created_by_id": tag.created_by_id,
            }
            for tag in sorted(new_tags.values(), key=lambda t: t.name)
        ]
        inserted = (
            (
                await self.session.execute(
                    pg_insert(Tag)
                    .values(rows)
                    .on_conflict_do_nothing(index_elements=[Tag.name])
                    .returning(Tag.name),
                )
            )
            .scalars()
            .all()
        )
        stored = await Tag.find_tags(
            self.session,
            tag_names=list(new_tags),
            options=tag_options,
        )
        for tag in stored:
            new_tags[tag.name] = tag
        return list(inserted)

    async def _reconcile_claimed_tags(self) -> list[DeploymentResult]:
        """
        Delete tags of a claimed type that this manifest no longer declares.

        Runs after nodes are deployed and deleted, so a tag dropped and detached
        in one push is already unattached by the time it is checked.
        """
        if not self.deployment_spec.managed_tag_types:
            return []
        owners = await TagTypeClaim.get_owners(
            self.session,
            sorted(
                {claim.tag_type for claim in self.deployment_spec.managed_tag_types},
            ),
        )
        namespace = self.deployment_spec.namespace
        tag_types = sorted(
            tag_type
            for tag_type, owner in owners.items()
            if is_within(owner, namespace)
        )
        if not tag_types:
            return []
        logger.info(
            "Reconciling tags of claimed type(s) %s for %s",
            ", ".join(tag_types),
            namespace,
        )

        declared = {spec.name for spec in self.deployment_spec.tags}
        declared |= {tag for spec in self.deployment_spec.nodes for tag in spec.tags}
        existing = await Tag.find_tags(
            self.session,
            tag_types=tag_types,
            options=[load_only(Tag.id, Tag.name, Tag.tag_type), noload(Tag.nodes)],
        )
        obsolete = sorted(
            (tag for tag in existing if tag.name not in declared),
            key=lambda tag: tag.name,
        )
        if not obsolete:
            return []

        # Same guard as external pre-aggs: a manifest that claims a type and
        # declares no tags is far more often a partial push than a request to
        # drop the vocabulary.
        if not declared and not self.deployment_spec.allow_empty:
            message = (
                f"{len(obsolete)} tag(s) of claimed type(s) "
                f"{', '.join(tag_types)} were left intact because the deployment "
                f"declares no tags. Re-run with allow_empty to delete them."
            )
            logger.warning(
                "Kept %d tag(s) of claimed type(s): no tags declared and "
                "allow_empty not set",
                len(obsolete),
            )
            self.warnings.append(
                DJError(
                    code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                    message=message,
                ),
            )
            return [
                DeploymentResult(
                    name=namespace,
                    deploy_type=DeploymentResult.Type.TAG,
                    status=DeploymentResult.Status.WARNING,
                    operation=DeploymentResult.Operation.NOOP,
                    message=message,
                ),
            ]

        results: list[DeploymentResult] = []
        holders = await self._active_nodes_by_tag([tag.id for tag in obsolete])
        for tag in obsolete:
            blocking = holders.get(tag.id, [])
            if blocking:
                logger.info(
                    "Keeping tag `%s`: still on %d active node(s)",
                    tag.name,
                    len(blocking),
                )
                results.append(
                    DeploymentResult(
                        name=tag.name,
                        deploy_type=DeploymentResult.Type.TAG,
                        status=DeploymentResult.Status.WARNING,
                        operation=DeploymentResult.Operation.NOOP,
                        message=(
                            f"Tag '{tag.name}' is no longer declared but is still "
                            f"attached to {len(blocking)} node(s): "
                            f"{', '.join(blocking[:5])}"
                            f"{f' and {len(blocking) - 5} more' if len(blocking) > 5 else ''}"
                            ". Remove the tag from these nodes to delete it."
                        ),
                    ),
                )
                continue
            logger.info(
                "Deleting tag `%s` of claimed type `%s`",
                tag.name,
                tag.tag_type,
            )
            self.session.add(
                History(
                    entity_type=EntityType.TAG,
                    entity_name=tag.name,
                    activity_type=ActivityType.DELETE,
                    details={
                        "deployment_id": self.deployment_id,
                        "message": (
                            f"Tag of claimed type '{tag.tag_type}' deleted because "
                            f"namespace '{namespace}' no longer declares it."
                        ),
                    },
                    user=self._history_user,
                ),
            )
            await self.session.delete(tag)
            results.append(
                DeploymentResult(
                    name=tag.name,
                    deploy_type=DeploymentResult.Type.TAG,
                    status=DeploymentResult.Status.SUCCESS,
                    operation=DeploymentResult.Operation.DELETE,
                    message=(
                        f"Tag of claimed type '{tag.tag_type}' deleted: no longer "
                        f"declared by namespace '{namespace}'."
                    ),
                ),
            )
        await self.session.flush()
        deleted = sum(
            result.operation == DeploymentResult.Operation.DELETE for result in results
        )
        logger.info(
            "Reconciled claimed tags: deleted %d, kept %d still in use",
            deleted,
            len(results) - deleted,
        )
        return results

    async def _active_nodes_by_tag(self, tag_ids: list[int]) -> dict[int, list[str]]:
        """Names of the active nodes holding each of *tag_ids*."""
        rows = (
            await self.session.execute(
                select(TagNodeRelationship.tag_id, Node.name)
                .join(Node, Node.id == TagNodeRelationship.node_id)
                .where(TagNodeRelationship.tag_id.in_(tag_ids))
                .where(Node.deactivated_at.is_(None))
                .order_by(Node.name),
            )
        ).all()
        holders: dict[int, list[str]] = defaultdict(list)
        for tag_id, node_name in rows:
            holders[tag_id].append(node_name)
        return holders

    async def _setup_hierarchies(self) -> None:
        """
        Upsert all hierarchies defined in the deployment spec.
        Hierarchies are namespace-scoped: their stored name is rendered_name
        (i.e., namespace.hierarchy_name).
        This phase runs unconditionally (not gated on plan.to_deploy) so that
        hierarchy-only pushes — where no node changes are detected — are still applied.
        Runs after dimension links so referenced dimension nodes are guaranteed to exist.
        Validation delegates to Hierarchy.validate_levels so the same rules apply
        as the POST /hierarchies endpoint (including dimension-link cardinality checks).
        """
        if not self.deployment_spec.hierarchies:
            return

        specs = self.deployment_spec.hierarchies
        spec_rendered_names = {spec.rendered_name for spec in specs}

        # Scope existing-hierarchy fetch to the current namespace
        existing_hierarchies = {
            h.name: h
            for h in await Hierarchy.get_by_namespace(
                self.session,
                self.deployment_spec.namespace,
            )
        }

        # Bulk-fetch dimension node IDs for level insertion (scalars only — no full graph)
        all_dim_node_names = list(
            {
                lvl.rendered_dimension_node(spec.namespace)
                for spec in specs
                for lvl in spec.levels
            },
        )
        dimension_nodes = {
            node.name: node
            for node in await Node.get_by_names(
                self.session,
                all_dim_node_names,
                options=[load_only(Node.id, Node.name, Node.type)],
            )
        }

        # Validate using the same logic as POST /hierarchies (includes link cardinality).
        # Validation runs BEFORE any deletions so that a fully-invalid push does not
        # wipe existing hierarchies from the namespace.
        valid_specs = []
        for spec in specs:
            level_inputs = [
                HierarchyLevelInput(
                    name=lvl.name,
                    dimension_node=lvl.rendered_dimension_node(spec.namespace),
                    grain_columns=lvl.grain_columns,
                )
                for lvl in spec.levels
            ]
            # Pass the pre-fetched dimension_nodes to avoid N+1 DB round-trips
            validation_errors, _ = await Hierarchy.validate_levels(
                self.session,
                level_inputs,
                existing_nodes=dimension_nodes,
            )
            if validation_errors:
                self.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_DIMENSION,
                        message=f"Hierarchy '{spec.rendered_name}' validation failed: "
                        f"{'; '.join(validation_errors)}",
                    ),
                )
            else:
                valid_specs.append(spec)

        # Compute deletions after validation:
        # - Remove hierarchies that have been dropped from the spec entirely.
        # - Remove hierarchies whose spec passed validation (safe to replace).
        # - Keep hierarchies whose spec failed validation (preserve existing data).
        names_with_valid_specs = {spec.rendered_name for spec in valid_specs}
        to_delete = [
            h
            for name, h in existing_hierarchies.items()
            if name not in spec_rendered_names  # removed from repo
            or name in names_with_valid_specs  # has valid replacement
        ]
        for h in to_delete:
            await self.session.delete(h)

        # Upsert valid hierarchies, collecting (hierarchy_obj, spec) for level insertion
        to_add_levels = []
        for spec in valid_specs:
            existing = existing_hierarchies.get(spec.rendered_name)
            if existing:
                if spec.display_name is not None:
                    existing.display_name = spec.display_name
                if spec.description is not None:
                    existing.description = spec.description
                existing.levels.clear()
                self.session.add(existing)
                to_add_levels.append((existing, spec))
            else:
                hierarchy = Hierarchy(
                    name=spec.rendered_name,
                    display_name=spec.display_name,
                    description=spec.description,
                    created_by_id=self.context.current_user.id,
                )
                hierarchy.levels = []  # initialize collection to avoid lazy-load on append
                self.session.add(hierarchy)
                to_add_levels.append((hierarchy, spec))

        # Flush to issue DELETEs for cleared levels and get IDs for new hierarchies.
        # Then append new levels directly to the collection so that the ORM's
        # delete-orphan cascade does not interfere with the newly added objects.
        await self.session.flush()
        for hierarchy, spec in to_add_levels:
            for idx, lvl in enumerate(spec.levels):
                rendered_dim_node = lvl.rendered_dimension_node(spec.namespace)
                hierarchy.levels.append(
                    HierarchyLevel(
                        name=lvl.name,
                        dimension_node_id=dimension_nodes[rendered_dim_node].id,
                        level_order=idx,
                        grain_columns=lvl.grain_columns,
                    ),
                )

        await self.session.flush()
        logger.info("Upserted %d hierarchies", len(valid_specs))

    async def _reconcile_preaggregations(self) -> None:
        """
        Register externally-built pre-aggregations declared in the spec, and
        remove EXTERNAL pre-aggs in this namespace that were dropped from it.

        Runs after nodes/links/cubes so the referenced metrics and dimensions
        exist. Skipped during dry runs (registration introspects the external
        table and mutates state). Reuses the same core as POST /preaggs/register.
        """
        from datajunction_server.database.preaggregation import PreAggregation
        from datajunction_server.internal.preaggregations import (
            register_external_preaggregations,
        )
        from datajunction_server.models.preaggregation import ExternalPreAggTable

        specs = self.deployment_spec.preaggregations
        namespace = self.deployment_spec.namespace

        existing = await PreAggregation.get_external_by_namespace(
            self.session,
            namespace,
        )
        if not specs and not existing:
            return

        # Never mass-deregister external pre-aggs from a deploy that declares
        # none: they may be managed out of band (POST /preaggs/register), or the
        # pre-agg files may simply be absent from this push. Removing them all
        # requires an explicit ``allow_empty`` opt-in (mirrors the node wipe
        # guard). This is the real footgun -- the fully-empty-spec case is
        # already refused upstream because a pre-agg's parent node is deleted too.
        if not specs and not self.deployment_spec.allow_empty:
            message = (
                f"{len(existing)} external pre-aggregation(s) in "
                f"namespace '{namespace}' were left intact because the "
                f"deployment declares none. Re-run with allow_empty to "
                f"deregister them."
            )
            self.warnings.append(
                DJError(
                    code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                    message=message,
                ),
            )
            # Also emit a per-item result: the deploy succeeds, and per-item
            # results are what actually get rendered back to the user.
            self.deployed_results.append(
                DeploymentResult(
                    name=namespace,
                    deploy_type=DeploymentResult.Type.PREAGG,
                    status=DeploymentResult.Status.WARNING,
                    operation=DeploymentResult.Operation.NOOP,
                    message=message,
                ),
            )
            logger.info(
                "Skipped deregistering %d external pre-agg(s) in %s "
                "(no specs declared, allow_empty not set)",
                len(existing),
                namespace,
            )
            return

        declared_names = {spec.rendered_name for spec in specs}
        existing_ids = {preagg.id for preagg in existing}
        existing_names = {preagg.name for preagg in existing}

        # Dry run: report the planned register/delete without mutating anything
        # (no registration, so no external-table introspection either). Delete
        # planning is name-level here; the wet run below deletes by row identity.
        if self.dry_run:
            for spec in specs:
                self.deployed_results.append(
                    DeploymentResult(
                        name=spec.rendered_name,
                        deploy_type=DeploymentResult.Type.PREAGG,
                        status=DeploymentResult.Status.SUCCESS,
                        operation=(
                            DeploymentResult.Operation.UPDATE
                            if spec.rendered_name in existing_names
                            else DeploymentResult.Operation.CREATE
                        ),
                        message="externally-built pre-aggregation",
                    ),
                )
            for preagg in existing:
                if preagg.name not in declared_names:
                    self.deployed_results.append(
                        DeploymentResult(
                            name=preagg.name or f"preaggregation:{preagg.id}",
                            deploy_type=DeploymentResult.Type.PREAGG,
                            status=DeploymentResult.Status.SUCCESS,
                            operation=DeploymentResult.Operation.DELETE,
                            message="dropped from spec",
                        ),
                    )
            return

        query_service_client = self.context.query_service_client
        request_headers = (
            dict(self.context.request.headers) if self.context.request else {}
        )

        errors_before = len(self.errors)
        upserted_ids: set[int] = set()
        if specs and not query_service_client:
            self.errors.append(
                DJError(
                    code=ErrorCode.QUERY_SERVICE_ERROR,
                    message=(
                        "Registering pre-aggregations requires a configured query "
                        "service for column inference."
                    ),
                ),
            )
        else:
            # Upsert each spec; track which pre-agg rows this deploy touched.
            for spec in specs:
                # A non-empty spec list implies a configured query service
                # (guarded above). The assert narrows the Optional for mypy.
                assert query_service_client is not None
                try:
                    created = await register_external_preaggregations(
                        self.session,
                        query_service_client,
                        request_headers,
                        name=spec.rendered_name,
                        metrics=spec.rendered_metrics,
                        dimensions=spec.rendered_dimensions,
                        table=ExternalPreAggTable(
                            catalog=spec.catalog,
                            schema=spec.schema_,
                            table=spec.table,
                            valid_through_ts=spec.valid_through_ts,
                        ),
                        measure_columns=spec.rendered_measure_columns,
                        dimension_columns=spec.rendered_dimension_columns,
                    )
                    upserted_ids.update(preagg.id for preagg in created)
                    for preagg in created:
                        self.deployed_results.append(
                            DeploymentResult(
                                name=spec.rendered_name,
                                deploy_type=DeploymentResult.Type.PREAGG,
                                status=DeploymentResult.Status.SUCCESS,
                                operation=(
                                    DeploymentResult.Operation.UPDATE
                                    if preagg.id in existing_ids
                                    else DeploymentResult.Operation.CREATE
                                ),
                                message="externally-built pre-aggregation",
                            ),
                        )
                except DJException as exc:
                    self.errors.append(
                        DJError(
                            code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                            message=(
                                f"Pre-aggregation '{spec.rendered_name}': {exc.message}"
                            ),
                        ),
                    )

        # If any spec failed to register, abort before deleting anything: a
        # transient failure must not deregister a still-declared pre-agg, and
        # the error must surface (the outer SAVEPOINT rolls the deploy back).
        if len(self.errors) > errors_before:
            raise DJInvalidDeploymentConfig(
                message="Failed to reconcile pre-aggregations",
                errors=self.errors,
                warnings=self.warnings,
            )

        # Delete-on-removal: any EXTERNAL pre-agg in this namespace not (re)created
        # by this deploy has been dropped from the spec (or is a stale grain).
        for preagg in existing:
            if preagg.id not in upserted_ids:
                self.deployed_results.append(
                    DeploymentResult(
                        name=preagg.name or f"preaggregation:{preagg.id}",
                        deploy_type=DeploymentResult.Type.PREAGG,
                        status=DeploymentResult.Status.SUCCESS,
                        operation=DeploymentResult.Operation.DELETE,
                        message="dropped from spec",
                    ),
                )
                await self.session.delete(preagg)

        await self.session.flush()
        logger.info("Reconciled %d pre-aggregation spec(s)", len(specs))

    async def _setup_owners(self):
        """
        Validate that all owners defined in the deployment spec exist.
        """
        usernames = [
            owner
            for node_spec in self.deployment_spec.nodes
            for owner in node_spec.owners
            if node_spec.owners
        ]
        existing_users = await User.get_by_usernames(
            self.session,
            usernames,
            raise_if_not_exists=False,
            options=[
                load_only(User.id, User.username),
                noload(User.owned_nodes),
                noload(User.owned_associations),
                noload(User.created_by),
                noload(User.created_node_revisions),
                noload(User.group_members),
                noload(User.member_of),
                noload(User.role_assignments),
            ],
        )
        existing_usernames = {user.username for user in existing_users}
        missing_usernames = set(usernames) - existing_usernames
        new_users = []
        if missing_usernames:
            new_users = [
                User(username=username, oauth_provider=OAuthProvider.BASIC)
                for username in sorted(missing_usernames)
            ]
            self.session.add_all(new_users)
            self.warnings.append(
                DJWarning(
                    code=ErrorCode.USER_NOT_FOUND,
                    message=(
                        f"The following owners do not exist and will be created: "
                        f"{', '.join(missing_usernames)}"
                    ),
                ),
            )
            await self.session.flush()
        return {user.username: user for user in existing_users + new_users}

    async def _setup_attributes(self) -> dict[str, AttributeType]:
        """
        Load all attribute types from the database (built-in and custom).
        """
        all_attributes = (
            (await self.session.execute(select(AttributeType))).scalars().all()
        )
        return {attr.name: attr for attr in all_attributes}

    async def _setup_catalogs(self) -> dict[str, Catalog]:
        """
        Load all catalogs from the database and validate that any catalogs
        explicitly referenced by source nodes in the deployment spec exist.
        """
        all_catalogs = (
            (
                await self.session.execute(
                    select(Catalog).options(selectinload(Catalog.engines)),
                )
            )
            .scalars()
            .all()
        )
        all_catalogs_map = {catalog.name: catalog for catalog in all_catalogs}

        # Validate that catalogs explicitly named in the deployment spec are present
        spec_catalog_names = {
            node_spec.catalog
            for node_spec in self.deployment_spec.nodes
            if node_spec.node_type == NodeType.SOURCE and node_spec.catalog
        }

        # Also validate that configured default catalogs exist
        if self.deployment_spec.default_catalog:
            spec_catalog_names.add(self.deployment_spec.default_catalog)
        settings = get_settings()
        if settings.seed_setup.default_catalog_name:
            spec_catalog_names.add(settings.seed_setup.default_catalog_name)

        missing_catalogs = spec_catalog_names - all_catalogs_map.keys()
        if missing_catalogs:
            self.errors.append(
                DJError(
                    code=ErrorCode.CATALOG_NOT_FOUND,
                    message=(
                        f"The following catalogs do not exist: {', '.join(missing_catalogs)}"
                    ),
                ),
            )
        return all_catalogs_map

    async def _is_copy_fast_path(self) -> bool:
        """
        Return True when all specs are pre-validated copies targeted at an empty
        namespace. In that case we can skip the full planning phase (diff, external
        dep resolution) and go straight to bulk inserts.
        """
        if not self.deployment_spec.nodes:
            return False
        if not all(spec._skip_validation for spec in self.deployment_spec.nodes):
            return False
        count = await self.session.scalar(
            select(func.count())
            .select_from(Node)
            .where(
                or_(
                    Node.namespace == self.deployment_spec.namespace,
                    Node.namespace.like(f"{self.deployment_spec.namespace}.%"),
                ),
            ),
        )
        return (count or 0) == 0

    async def _build_copy_plan(self) -> DeploymentPlan:
        """
        Build a DeploymentPlan directly for a copy-into-empty-namespace operation.

        Skips ``check_external_deps`` and diff computation entirely — the specs
        are from already-validated nodes so there is nothing to validate or diff.
        External dependency nodes are loaded into the registry so that
        ``_create_node_revision`` can infer the correct catalog from parents.
        """
        non_cube_specs = [
            s for s in self.deployment_spec.nodes if not isinstance(s, CubeSpec)
        ]
        # Fast path: if all specs have pre-computed upstream names (populated during
        # export from source node DB parents), build the graph directly without
        # re-parsing SQL queries.
        if all(s._upstream_names is not None for s in non_cube_specs):
            node_graph = {
                spec.rendered_name: [
                    render_prefixes(n, spec.namespace)
                    for n in (spec._upstream_names or [])
                ]
                for spec in non_cube_specs
            }
        else:
            node_graph = await asyncio.to_thread(extract_node_graph, non_cube_specs)

        incoming_names = {s.rendered_name for s in self.deployment_spec.nodes}
        all_referenced = set(node_graph.keys()) | {
            dep for deps in node_graph.values() for dep in deps
        }
        external_dep_names = all_referenced - incoming_names

        if external_dep_names:
            # Need: catalog (for catalog inference in _create_node_revision) and
            # columns (with attributes) for the copy fast-path cube validation
            # in _build_copy_cube_validation_data — that function is sync and
            # would otherwise lazy-load columns, triggering MissingGreenlet.
            ext_nodes = await Node.get_by_names(
                self.session,
                list(external_dep_names),
                options=[
                    selectinload(Node.current).options(
                        joinedload(NodeRevision.catalog),
                        selectinload(NodeRevision.columns).options(
                            joinedload(Column.attributes).joinedload(
                                ColumnAttribute.attribute_type,
                            ),
                        ),
                    ),
                    selectinload(Node.tags),
                ],
            )
            self.registry.add_nodes({n.name: n for n in ext_nodes})

        logger.info(
            "Copy fast-path: deploying %d specs with %d external deps (skipping planning)",
            len(self.deployment_spec.nodes),
            len(external_dep_names),
        )
        return DeploymentPlan(
            to_deploy=list(self.deployment_spec.nodes),
            to_skip=[],
            to_delete=[],
            existing_specs={},
            node_graph=node_graph,
            external_deps=external_dep_names,
        )

    def _extract_plan_node_graph(
        self,
        nodes: list[NodeSpec],
    ) -> dict[str, list[str]]:
        if not self.dry_run:
            return extract_node_graph(nodes)

        node_graph = {}
        for node in nodes:
            try:
                node_graph.update(extract_node_graph([node]))
            except DJParseException:
                node_graph[node.rendered_name] = []
        return node_graph

    async def _create_deployment_plan(
        self,
    ) -> tuple[DeploymentPlan, list[DeploymentResult]]:
        """Analyze existing nodes and create deployment plan.

        Returns (plan, pre_results) where pre_results are skip/invalid results
        that should be added to deployed_results by the caller.
        """
        pre_results: list[DeploymentResult] = []

        with self._timer.phase("  plan: load existing nodes") as p:
            all_nodes = await NodeNamespace.list_all_nodes(
                self.session,
                self.deployment_spec.namespace,
                options=Node.cube_load_options(),
            )
            p.append(f"{len(all_nodes)} nodes")
        self.registry.add_nodes({node.name: node for node in all_nodes})

        with self._timer.phase("  plan: to_spec conversion") as p:
            existing_specs = {
                node.name: await node.to_spec(self.session) for node in all_nodes
            }
            p.append(f"{len(existing_specs)} specs")

        with self._timer.phase("  plan: diff/filter") as p:
            to_deploy, to_skip, to_delete = self.filter_nodes_to_deploy(existing_specs)
            p.append(
                f"{len(to_deploy)} deploy, {len(to_skip)} skip, {len(to_delete)} delete",
            )

        with self._timer.phase("  plan: diff namespaces") as p:
            to_delete_namespaces = await self._find_namespaces_to_delete()
            p.append(f"{len(to_delete_namespaces)} namespaces")

        # Add skipped nodes to results - flag nodes that are still invalid
        for node_spec in to_skip:
            existing_node = self.registry.nodes.get(node_spec.rendered_name)
            is_invalid = (
                existing_node
                and existing_node.current
                and existing_node.current.status == NodeStatus.INVALID
            )
            pre_results.append(
                DeploymentResult(
                    name=node_spec.rendered_name,
                    deploy_type=DeploymentResult.Type.NODE,
                    status=DeploymentResult.Status.INVALID
                    if is_invalid
                    else DeploymentResult.Status.SKIPPED,
                    operation=DeploymentResult.Operation.NOOP,
                    message="Unchanged, still INVALID" if is_invalid else "Unchanged",
                    change_tier=change_tier_name(ChangeTier.NONE),
                ),
            )

        # Build deployment graph if needed
        node_graph: dict[str, list[str]] = {}
        external_deps: set[str] = set()
        if to_deploy or to_delete:
            with self._timer.phase("  plan: extract node graph") as p:
                node_graph = await asyncio.to_thread(
                    self._extract_plan_node_graph,
                    [node for node in to_deploy if not isinstance(node, CubeSpec)],
                )
                p.append(f"{len(node_graph)} nodes in graph")
            with self._timer.phase("  plan: check external deps") as p:
                (
                    external_deps,
                    auto_registered_sources,
                    missing_nodes,
                ) = await self.check_external_deps(node_graph)
                p.append(f"{len(external_deps)} external")

            # Mark nodes whose deps or dimension links are missing as INVALID
            if missing_nodes:
                to_deploy, invalid_from_missing = self._mark_missing_dep_nodes_invalid(
                    to_deploy,
                    node_graph,
                    missing_nodes,
                )
                pre_results.extend(invalid_from_missing)

            if auto_registered_sources:
                logger.info(
                    "Checking if %d auto-registered sources already exist",
                    len(auto_registered_sources),
                )

                # Check which auto-registered sources actually need to be
                # created. `include_inactive=True` so soft-deleted matches
                # surface here — the (name, namespace) unique constraint
                # spans them, and INSERT-ing on top would crash. Reactivate
                # any deactivated matches and route them through the deploy
                # update path so the fresh column schema gets applied.
                auto_source_names = [
                    src.rendered_name for src in auto_registered_sources
                ]

                # Acquire a transaction-scoped advisory lock per source name
                # to serialize concurrent auto-register flows for the same
                # source. Without this, two deployments referencing the same
                # missing source race: each one's include_inactive lookup
                # misses the other's not-yet-committed write, both queue an
                # INSERT, and they collide on `unique_node_namespace_name`.
                # Sort the names so multiple sources are acquired in
                # deterministic order, preventing deadlocks across
                # transactions that reference overlapping sets of sources.
                # Locks auto-release at COMMIT/ROLLBACK.
                for source_name in sorted(auto_source_names):
                    await advisory_xact_lock(
                        self.session,
                        f"dj:autoreg:{source_name}",
                        shared=self.dry_run,
                    )

                existing_auto_sources = await Node.get_by_names(
                    self.session,
                    auto_source_names,
                    include_inactive=True,
                )
                existing_auto_source_names = {
                    node.name for node in existing_auto_sources
                }
                spec_by_name = {
                    src.rendered_name: src for src in auto_registered_sources
                }

                # Reactivate any soft-deleted matches. We hold the freshly
                # introspected columns in `spec_by_name`, so adding the spec
                # to `to_deploy` lets the deploy flow create a new revision
                # against the existing node row (no INSERT into `node` —
                # only `noderevision` — so the unique key on `node` is safe).
                # `spec_by_name` is keyed by the same names that produced
                # `auto_source_names`, so every existing_node.name is
                # guaranteed to be in it; no defensive `in` check needed.
                reactivated_specs: list[SourceSpec] = []
                for existing_node in existing_auto_sources:
                    if existing_node.deactivated_at is not None:
                        logger.info(
                            "Restoring previously-deactivated auto-registered source %s",
                            existing_node.name,
                        )
                        existing_node.deactivated_at = None
                        reactivated_specs.append(spec_by_name[existing_node.name])

                # Only include sources that don't already exist as nodes
                sources_to_create = [
                    src
                    for src in auto_registered_sources
                    if src.rendered_name not in existing_auto_source_names
                ]

                new_specs = sources_to_create + reactivated_specs
                if new_specs:
                    logger.info(
                        "Adding %d auto-registered source(s) to deployment "
                        "spec (%d new, %d reactivated); skipping %d that "
                        "are already active",
                        len(new_specs),
                        len(sources_to_create),
                        len(reactivated_specs),
                        len(auto_registered_sources) - len(new_specs),
                    )
                    # Prepend so sources are created/refreshed first.
                    self.deployment_spec.nodes = new_specs + self.deployment_spec.nodes
                    logger.info(
                        "Rebuilding deployment plan with auto-registered sources",
                    )
                    to_deploy = new_specs + to_deploy

                # Add existing auto-registered sources to existing_specs so
                # link validation finds them and the deploy plan routes
                # them through update instead of create.
                for existing_node in existing_auto_sources:
                    if existing_node.name not in existing_specs:  # pragma: no branch
                        existing_specs[
                            existing_node.name
                        ] = await existing_node.to_spec(self.session)
                        logger.info(
                            "Added existing auto-registered source %s to registry",
                            existing_node.name,
                        )

                node_graph = await asyncio.to_thread(
                    self._extract_plan_node_graph,
                    [node for node in to_deploy if not isinstance(node, CubeSpec)],
                )

                # Re-check external deps (should be empty now)
                (
                    external_deps,
                    more_auto_registered,
                    second_missing,
                ) = await self.check_external_deps(node_graph)
                if more_auto_registered:  # pragma: no cover
                    # This shouldn't happen, but handle it gracefully
                    raise DJInvalidDeploymentConfig(
                        message="Unexpected second round of auto-registration needed",
                    )
                if second_missing:  # pragma: no cover
                    to_deploy, invalid_from_missing = (
                        self._mark_missing_dep_nodes_invalid(
                            to_deploy,
                            node_graph,
                            second_missing,
                        )
                    )
                    pre_results.extend(invalid_from_missing)

        return (
            DeploymentPlan(
                to_deploy=to_deploy,
                to_skip=to_skip,
                to_delete=to_delete,
                existing_specs=existing_specs,
                node_graph=node_graph,
                external_deps=external_deps,
                to_delete_namespaces=to_delete_namespaces,
            ),
            pre_results,
        )

    async def _execute_deployment_plan(self, plan: DeploymentPlan) -> list:
        """Execute the actual deployment based on the plan.

        Runs inside the caller's SAVEPOINT (see ``execute``). The caller
        rolls back on dry-run and commits on wet-run.

        ``propagate_impact`` is called after nodes are deployed but before
        deletions, so it sees post-deploy DB state and deleted nodes'
        children are still reachable via NodeRelationship.

        Returns:
            Downstream impact list reflecting the post-deploy state.
        """
        downstream: list = []
        timer = self._timer
        if plan.to_deploy:
            with timer.phase("deploy nodes") as p:
                deployed_results, deployed_nodes = await self._deploy_nodes(plan)
                p.append(f"{len(deployed_nodes)} nodes")
            self.deployed_results.extend(deployed_results)
            self.registry.add_nodes(deployed_nodes)
            await self._update_deployment_status()

            with timer.phase("deploy links") as p:
                deployed_links = await self._deploy_links(plan)
                p.append(f"{len(deployed_links)} links")
            self.deployed_results.extend(deployed_links)
            await self._update_deployment_status()

            with timer.phase("deploy cubes") as p:
                deployed_cubes = await self._deploy_cubes(plan)
                p.append(f"{len(deployed_cubes)} cubes")
            self.deployed_results.extend(deployed_cubes)
            await self._update_deployment_status()

            # Derive frozen measures for deployed metrics inline so
            # derived_expression and FrozenMeasure rows are atomic with
            # the rest of the deployment.
            with timer.phase("derive measures") as p:
                derived = await self._derive_measures_for_deployed_metrics()
                p.append(f"{derived} metrics")

        # Hierarchies run unconditionally so that hierarchy-only pushes
        # (no node changes) are not silently dropped.
        with timer.phase("deploy hierarchies"):
            await self._setup_hierarchies()

        # Register/reconcile externally-built pre-aggregations after nodes exist.
        with timer.phase("reconcile preaggregations"):
            await self._reconcile_preaggregations()

        # Reconcile declared cube materializations. Runs unconditionally, for the
        # same reason hierarchies do: a push that edits only a schedule deploys no
        # nodes at all.
        with timer.phase("reconcile cube materializations"):
            await self._reconcile_cube_materializations(plan)

        # Run impact propagation before deletions so deleted nodes'
        # children are still reachable via NodeRelationship.
        changed_names = {
            r.name
            for r in self.deployed_results
            if r.deploy_type == DeploymentResult.Type.NODE
            and r.status != DeploymentResult.Status.SKIPPED
        }
        changed_link_names = {
            r.name.split(" -> ")[0]
            for r in self.deployed_results
            if r.deploy_type == DeploymentResult.Type.LINK
            and r.status != DeploymentResult.Status.SKIPPED
        }
        plan.delete_references = await self._validate_node_deletion(plan.to_delete)
        with timer.phase("propagate impact") as p:
            propagation_result = await propagate_impact(
                session=self.session,
                namespace=self.deployment_spec.namespace,
                changed_node_names=changed_names,
                deleted_node_names=frozenset(
                    spec.rendered_name for spec in plan.deletable_specs
                ),
                changed_link_node_names=changed_link_names,
            )
            downstream = propagation_result.impacts
            p.append(f"{len(downstream)} downstream")
        if self.semantic_fingerprints:
            with timer.phase("build downstream semantic fingerprints"):
                await self._build_and_apply_semantic_fingerprints(
                    plan,
                    downstream,
                    propagation_result.reusable_queries,
                    propagation_result.current_columns,
                    propagation_result.proposed_columns,
                    propagation_result.unknown_proposed_columns,
                )

        # Hard-delete after impact propagation (cascade-deletes
        # NodeRelationship rows that were needed for the BFS above).
        if plan.to_delete:
            with timer.phase("delete nodes") as p:
                delete_results = await self._delete_nodes(
                    plan.to_delete,
                    references=plan.delete_references,
                )
                p.append(f"{len(delete_results)} deleted")
            self.deployed_results.extend(delete_results)
            await self._update_deployment_status()

        # Prune child namespaces that no longer appear in the local spec.
        # Runs after node deletion so namespaces are empty by the time we
        # try to remove them.
        if plan.to_delete_namespaces:
            with timer.phase("delete namespaces") as p:
                ns_results = await self._delete_namespaces(
                    plan.to_delete_namespaces,
                )
                p.append(f"{len(ns_results)} namespaces")
            self.deployed_results.extend(ns_results)
            await self._update_deployment_status()

        # Last: a tag is deletable only once the nodes holding it are gone, and
        # this deploy may have just deleted or detached them.
        with timer.phase("reconcile claimed tags"):
            tag_results = await self._reconcile_claimed_tags()
        if tag_results:
            self.deployed_results.extend(tag_results)
            await self._update_deployment_status()

        return downstream

    async def _derive_measures_for_deployed_metrics(self) -> int:
        """Run ``derive_frozen_measures`` inline for every metric that was
        created or updated in this deployment.

        Single-node create/update schedules this as a FastAPI background task;
        bulk deployment has no such background-task machinery available for
        a durable post-commit gap (timeouts, restarts, disconnected clients
        drop the task). Running inline inside the orchestrator's SAVEPOINT
        makes derivation atomic with the rest of the deployment:

          * wet-run: committed with the deployment
          * dry-run: rolled back along with the SAVEPOINT

        Order matters: a derived metric's extractor reads its base metrics'
        already-derived measures. ``self.deployed_results`` is appended in the
        order ``_deploy_nodes`` processes topological levels, so iterating
        it in append order produces correct base-before-derived ordering
        within a single deployment.
        """
        metric_spec_names = {
            spec.rendered_name
            for spec in self.deployment_spec.nodes
            if spec.node_type == NodeType.METRIC
        }
        touched_metric_names = [
            r.name
            for r in self.deployed_results
            if r.deploy_type == DeploymentResult.Type.NODE
            and r.name in metric_spec_names
            and r.status != DeploymentResult.Status.SKIPPED
            and r.operation
            in (
                DeploymentResult.Operation.CREATE,
                DeploymentResult.Operation.UPDATE,
            )
        ]
        if not touched_metric_names:
            return 0

        nodes = await Node.get_by_names(
            self.session,
            touched_metric_names,
            options=[joinedload(Node.current)],
        )
        # Iterate in the deployed order (base metrics before derived metrics)
        # so a derived metric's extractor sees its upstream base metrics'
        # already-derived measures in-session.
        name_to_node = {n.name: n for n in nodes}
        revision_ids = [name_to_node[name].current.id for name in touched_metric_names]
        await derive_frozen_measures_bulk(self.session, revision_ids)
        return len(touched_metric_names)

    async def _deploy_nodes(
        self,
        plan: DeploymentPlan,
    ) -> tuple[list[DeploymentResult], dict[str, Node]]:
        """Deploy nodes in the plan"""
        start = time.perf_counter()
        timer = self._timer

        deployed_results, deployed_nodes = [], {}

        # Deploy-ordering graph: augment the dependency graph with each metric's
        # required-dimension nodes, so a dimension referenced only via
        # required_dimensions (not a query parent) still deploys before the metric
        # that needs it. Kept separate from plan.node_graph so it never leaks into
        # parent classification — these are ordering edges, not parents.
        ordering_graph = {name: list(deps) for name, deps in plan.node_graph.items()}
        for node_spec in plan.to_deploy:
            if not isinstance(node_spec, MetricSpec):
                continue
            # A fixed grain names dimensions the same way, and needs them to
            # exist for the same reason.
            ordering_dims = (
                list(node_spec.rendered_required_dimensions or [])
                + list(node_spec.rendered_fixed_grain or [])
                + node_spec.filter_requirement_dimensions
            )
            for required_dim in ordering_dims:
                if SEPARATOR not in required_dim:
                    continue
                dim_node = required_dim.rsplit(SEPARATOR, 1)[0]
                if dim_node == node_spec.rendered_name:  # pragma: no cover
                    continue
                deps = ordering_graph.setdefault(node_spec.rendered_name, [])
                if dim_node not in deps:
                    deps.append(dim_node)

        # A dimension attribute named in a metric's query types the metric, so
        # that dimension deploys first too.
        for node_spec in plan.to_deploy:
            if isinstance(node_spec, MetricSpec) and node_spec.query_ast is not None:
                deps = ordering_graph.setdefault(node_spec.rendered_name, [])
                for dim_node in sorted(
                    extract_dimension_attribute_nodes(node_spec.query_ast),
                ):
                    if dim_node != node_spec.rendered_name and dim_node not in deps:
                        deps.append(dim_node)

        # Each linked dimension is an ordering edge too, so a link onto a column
        # this same push adds to an existing dimension validates against the new
        # column set. Links can be cyclic where query lineage cannot (self-joins
        # with a role, mutually linked dimensions), so an edge that would close a
        # cycle is dropped and those nodes order by lineage alone.
        for node_spec in plan.to_deploy:
            if isinstance(node_spec, LinkableNodeSpec):
                for link in node_spec.dimension_links:
                    dim_node = link.rendered_dimension_node
                    deps = ordering_graph.setdefault(node_spec.rendered_name, [])
                    if dim_node in deps or creates_cycle(
                        ordering_graph,
                        node_spec.rendered_name,
                        dim_node,
                    ):
                        continue
                    deps.append(dim_node)

        # Order nodes topologically based on dependencies
        levels = topological_levels(ordering_graph, ascending=False)
        logger.info(
            "Deploying nodes in topological order with %d levels",
            len(levels),
        )

        # Load all dependencies once upfront (not per-level).
        # The registry is checked first, so only external deps hit the DB.
        # Uses ordering_graph, not plan.node_graph, so a required-dimension node
        # is preloaded here too -- otherwise apply_metric_spec's lookup misses it
        # and silently resolves required_dimensions to empty.
        t = time.perf_counter()
        is_copy = all(s._skip_validation for s in plan.to_deploy)
        dependency_nodes = await self.get_dependencies(
            ordering_graph,
            skip_type_reparsing=is_copy,
        )
        timer.record(
            "    nodes: load dependencies (once)",
            (time.perf_counter() - t) * 1000,
            f"{len(dependency_nodes)} deps",
        )

        # Deploy them level by level (excluding cubes which are handled separately)
        name_to_node_specs = {
            node_spec.rendered_name: node_spec
            for node_spec in plan.to_deploy
            if not isinstance(node_spec, CubeSpec)
        }
        for level in levels:
            node_specs = [
                name_to_node_specs[node_name]
                for node_name in level
                if node_name in name_to_node_specs
                and node_name not in plan.external_deps
            ]
            if node_specs:
                level_results, nodes = await self.bulk_deploy_nodes_in_level(
                    node_specs,
                    plan.node_graph,
                    dependency_nodes=dependency_nodes,
                )
                deployed_results.extend(level_results)
                deployed_nodes.update(nodes)
                self.registry.add_nodes(nodes)
                # Update dependency_nodes with freshly deployed nodes
                # so subsequent levels can see them
                dependency_nodes.update(nodes)

        logger.info("Finished deploying %d non-cube nodes", len(deployed_nodes))
        get_metrics_provider().timer(
            "dj.deployment.deploy_nodes_ms",
            (time.perf_counter() - start) * 1000,
        )
        get_metrics_provider().gauge(
            "dj.deployment.deploy_nodes_count",
            len(deployed_nodes),
        )
        return deployed_results, deployed_nodes

    async def _deploy_links(self, plan: DeploymentPlan) -> list[DeploymentResult]:
        """Deploy dimension links for nodes in the plan"""
        start = time.perf_counter()
        timer = self._timer
        deployed_links = []

        # Load dimension nodes — serve from registry if already deployed, DB otherwise
        missing_dim_names = [
            name
            for name in plan.linked_dimension_nodes
            if name not in self.registry.nodes
        ]
        if missing_dim_names:
            fetched = await Node.get_by_names(self.session, missing_dim_names)
            self.registry.add_nodes({n.name: n for n in fetched})

        with timer.phase("    links: process") as p:
            for node_spec in plan.to_deploy:
                if not isinstance(node_spec, LinkableNodeSpec):
                    continue
                existing_node_spec = cast(
                    LinkableNodeSpec,
                    plan.existing_specs.get(node_spec.rendered_name),
                )
                existing_node_links = (
                    existing_node_spec.links_mapping if existing_node_spec else {}
                )
                desired_node_links = node_spec.links_mapping

                # Delete removed links
                to_delete = {
                    existing_node_links[(dim, role)]
                    for (dim, role) in existing_node_links
                    if (dim, role) not in desired_node_links
                }
                deployed_links.extend(
                    await self._bulk_delete_links(to_delete, node_spec),
                )

                # Create or update links
                for link_spec in node_spec.dimension_links or []:
                    link_result = await self._process_node_dimension_link(
                        node_spec=node_spec,
                        link_spec=link_spec,
                    )
                    deployed_links.append(link_result)
            p.append(f"{len(deployed_links)} links")

        with timer.phase("    links: DB flush"):
            await self.session.flush()
        logger.info("Finished deploying %d dimension links", len(deployed_links))
        get_metrics_provider().timer(
            "dj.deployment.deploy_links_ms",
            (time.perf_counter() - start) * 1000,
        )
        get_metrics_provider().gauge(
            "dj.deployment.deploy_links_count",
            len(deployed_links),
        )
        return deployed_links

    async def _bulk_delete_links(self, to_delete, node_spec) -> list[DeploymentResult]:
        """Bulk delete dimension links"""
        link_ids_to_delete = []
        delete_results = []

        for delete_link in to_delete:
            node = self.registry.nodes.get(node_spec.rendered_name)
            if not node:
                continue  # pragma: no cover

            # Delete the dimension link if one exists
            for link in node.current.dimension_links:
                link_name = f"{node.name} -> {delete_link.rendered_dimension_node}"
                if (  # pragma: no cover
                    link.dimension.name == delete_link.rendered_dimension_node
                    and link.role == delete_link.role
                ):
                    link_ids_to_delete.append(link.id)  # type: ignore
                    delete_results.append(
                        DeploymentResult(
                            name=link_name,
                            deploy_type=DeploymentResult.Type.LINK,
                            status=DeploymentResult.Status.SUCCESS,
                            operation=DeploymentResult.Operation.DELETE,
                        ),
                    )

                    # Track history for link deletion
                    self.session.add(
                        History(
                            entity_type=EntityType.LINK,
                            entity_name=node.name,
                            node=node.name,
                            activity_type=ActivityType.DELETE,
                            details={
                                "dimension_node": delete_link.rendered_dimension_node,
                                "role": delete_link.role,
                                "deployment_id": self.deployment_id,
                            },
                            user=self._history_user,
                        ),
                    )

        if link_ids_to_delete:
            await self.session.execute(
                DimensionLink.__table__.delete().where(
                    DimensionLink.id.in_(link_ids_to_delete),
                ),
            )
            await self.session.flush()
        return delete_results

    async def _process_node_dimension_link(
        self,
        node_spec: NodeSpec,
        link_spec: DimensionJoinLinkSpec | DimensionReferenceLinkSpec,
    ) -> DeploymentResult:
        link_name = f"{node_spec.rendered_name} -> {link_spec.rendered_dimension_node}"
        node = self.registry.nodes.get(node_spec.rendered_name)
        dimension_node = self.registry.nodes.get(link_spec.rendered_dimension_node)

        if not node:  # pragma: no cover
            return self._create_missing_node_link_result(
                link_name,
                node_spec.rendered_name,
            )
        if not dimension_node:
            return self._create_missing_node_link_result(  # pragma: no cover
                link_name,
                link_spec.rendered_dimension_node,
            )

        if link_spec.type == LinkType.JOIN:
            problems = self._join_link_problems(
                cast(DimensionJoinLinkSpec, link_spec),
                node_spec.rendered_name,
            )
            if problems:
                return DeploymentResult(
                    name=link_name,
                    deploy_type=DeploymentResult.Type.LINK,
                    status=DeploymentResult.Status.FAILED,
                    operation=DeploymentResult.Operation.CREATE,
                    message="\n".join(problems),
                )

        if node.current and node.current.status == NodeStatus.INVALID:
            # Node is INVALID (no columns / bad SQL). Write the link aspirationally
            # so it's already present once the node is fixed.
            # Reference links can't be created without a real column to point at.
            if link_spec.type == LinkType.JOIN:
                result = await self._create_or_update_dimension_link(
                    link_spec=link_spec,
                    new_revision=node.current,
                    dimension_node=dimension_node,
                )
                result.message += (
                    f"\n[invalid] Node '{node.name}' is INVALID — "
                    "link may not function until the node is fixed"
                )
                return result
            return DeploymentResult(
                name=link_name,
                deploy_type=DeploymentResult.Type.LINK,
                status=DeploymentResult.Status.FAILED,
                operation=DeploymentResult.Operation.CREATE,
                message=(
                    f"Dimension link from {node.name} to {dimension_node.name} was not"
                    f" created because {node.name} is INVALID and has no columns"
                ),
            )

        return await self._create_or_update_dimension_link(
            link_spec=link_spec,
            new_revision=node.current,
            dimension_node=dimension_node,
        )

    @staticmethod
    def _join_link_problems(
        link_spec: DimensionJoinLinkSpec,
        node_name: str,
    ) -> list[str]:
        """List reasons a join link cannot be stored."""
        dimension_node = link_spec.rendered_dimension_node
        problems = []
        if link_spec.node_column:
            problems.append(
                misplaced_node_column_message(node_name, dimension_node),
            )
        if not link_spec.rendered_join_on and link_spec.join_type != JoinType.CROSS:
            problems.append(missing_join_on_message(node_name, dimension_node))
        return problems

    def _create_missing_node_link_result(
        self,
        link_name: str,
        missing_name: str,
    ) -> DeploymentResult:
        message = f"A node with name `{missing_name}` does not exist."
        return DeploymentResult(
            name=link_name,
            deploy_type=DeploymentResult.Type.LINK,
            status=DeploymentResult.Status.FAILED,
            operation=DeploymentResult.Operation.CREATE,
            message=message,
        )

    async def _create_or_update_dimension_link(
        self,
        link_spec: DimensionJoinLinkSpec | DimensionReferenceLinkSpec,
        new_revision: NodeRevision,
        dimension_node: Node,
    ) -> DeploymentResult:
        activity_type = ActivityType.CREATE
        if link_spec.type == LinkType.JOIN:
            join_link = cast(DimensionJoinLinkSpec, link_spec)
            link_input = JoinLinkInput(
                dimension_node=join_link.rendered_dimension_node,
                join_type=join_link.join_type,
                join_cardinality=join_link.join_cardinality,
                # A CROSS join has no ON clause, but join_sql is NOT NULL.
                join_on=join_link.rendered_join_on or "",
                role=join_link.role,
                default_value=join_link.default_value,
                default_values=join_link.default_values,
                spark_hints=join_link.spark_hints,
            )
            (
                dimension_link,
                activity_type,
            ) = await self.create_or_update_dimension_join_link(
                node_revision=new_revision,
                dimension_node=dimension_node,
                link_input=link_input,
                join_type=join_link.join_type,
            )
            self.session.add(dimension_link)
            self.session.add(new_revision)
        else:
            reference_link = cast(DimensionReferenceLinkSpec, link_spec)
            target_column = [
                col
                for col in new_revision.columns
                if col.name == reference_link.node_column
            ][0]
            if target_column.dimension_id is not None:
                activity_type = ActivityType.UPDATE  # pragma: no cover
            target_column.dimension_id = dimension_node.id  # type: ignore
            target_column.dimension_column = (
                f"{reference_link.dimension_attribute}[{reference_link.role}]"
                if reference_link.role
                else reference_link.dimension_attribute
            )
        role_suffix = f"[{link_spec.role}]" if link_spec.role else ""

        # Track history for dimension link create/update (skip REFRESH/NOOP)
        if activity_type in (ActivityType.CREATE, ActivityType.UPDATE):
            link_details = {
                "dimension_node": dimension_node.name,
                "link_type": link_spec.type,
                "role": link_spec.role,
                "deployment_id": self.deployment_id,
            }
            if link_spec.type == LinkType.JOIN:
                join_link = cast(DimensionJoinLinkSpec, link_spec)
                link_details["join_type"] = join_link.join_type
                # Cardinality drives fan-out warnings at query time, so a change to
                # it has to be visible in history alongside the join it describes.
                link_details["join_cardinality"] = join_link.join_cardinality
                link_details["join_on"] = join_link.rendered_join_on

            self.session.add(
                History(
                    entity_type=EntityType.LINK,
                    entity_name=new_revision.name,
                    node=new_revision.name,
                    activity_type=activity_type,
                    details=link_details,
                    user=self._history_user,
                ),
            )

        return DeploymentResult(
            name=f"{new_revision.name} -> {dimension_node.name}" + role_suffix,
            deploy_type=DeploymentResult.Type.LINK,
            status=DeploymentResult.Status.SUCCESS
            if activity_type in (ActivityType.CREATE, ActivityType.UPDATE)
            else DeploymentResult.Status.SKIPPED,
            operation=(
                DeploymentResult.Operation.CREATE
                if activity_type == ActivityType.CREATE
                else DeploymentResult.Operation.UPDATE
                if activity_type == ActivityType.UPDATE
                else DeploymentResult.Operation.NOOP
            ),
            message=(f"{link_spec.type.title()} link successfully deployed"),
        )

    async def _deploy_cubes(self, plan: DeploymentPlan) -> list[DeploymentResult]:
        """Deploy cubes for nodes in the plan using bulk approach"""
        cubes_to_deploy = [
            node for node in plan.to_deploy if isinstance(node, CubeSpec)
        ]

        if not cubes_to_deploy:
            return []

        logger.info("Starting bulk deployment of %d cubes", len(cubes_to_deploy))
        start = time.perf_counter()
        timer = self._timer

        with timer.phase("    cubes: validate"):
            if all(spec._skip_validation for spec in cubes_to_deploy):
                validation_results = [
                    self._build_copy_cube_validation_data(cube_spec)
                    for cube_spec in cubes_to_deploy
                ]
            else:
                validation_results = await self._bulk_validate_cubes(cubes_to_deploy)
        self._capture_proposed_inferred_columns(validation_results)

        # The superseded revision of every cube this deploy updates, captured before
        # `node.current` is repointed below.
        old_revisions = {
            spec.rendered_name: existing.current
            for spec in cubes_to_deploy
            if (existing := self.registry.nodes.get(spec.rendered_name)) is not None
        }

        with timer.phase("    cubes: create ORM objects"):
            (
                nodes,
                revisions,
                deployment_results,
            ) = await self._create_cubes_from_validation(validation_results)

        with timer.phase("    cubes: DB flush"):
            # Name order, so overlapping dry runs, which share locks, insert alike.
            self.session.add_all(sorted(nodes, key=lambda n: n.name))
            self.session.add_all(sorted(revisions, key=lambda r: r.name))
            await self.session.flush()

        # Wire node.current directly — no refresh needed since nothing
        # downstream accesses cube_elements from the registry.
        for node_obj, revision in zip(nodes, revisions):
            node_obj.current = revision
        self.registry.add_nodes({n.name: n for n in nodes})

        with timer.phase("    cubes: swap materializations"):
            await self._swap_cube_materializations(old_revisions, revisions)

        elapsed_ms = (time.perf_counter() - start) * 1000
        logger.info(
            "Deployed %d cubes in %.3fs",
            len(nodes),
            elapsed_ms / 1000,
        )
        get_metrics_provider().timer(
            "dj.deployment.deploy_cubes_ms",
            elapsed_ms,
        )
        get_metrics_provider().gauge(
            "dj.deployment.deploy_cubes_count",
            len(nodes),
        )
        return deployment_results

    async def _swap_cube_materializations(
        self,
        old_revisions: dict[str, NodeRevision],
        new_revisions: list[NodeRevision],
    ) -> None:
        """
        Rebuild each updated cube's materializations against its new revision and
        retire the old ones.

        Shares `swap_cube_materializations` with `PATCH /nodes/{name}/` so a cube
        edited through a deploy and the same edit applied through the API land on
        identical materialization state. Only the DJ-side half runs here; the query
        service calls are queued and made by `execute` once the deployment is
        committed. Skipped entirely during dry runs, which must schedule nothing and
        stop nothing.

        A cube that declares `materialization:` supplies it as the rebuild's source of
        intent, so one push that edits both the definition and the schedule rebuilds
        once, with the new schedule.
        """
        if self.dry_run:
            return
        swappable = [
            (old_revision, new_revision)
            for new_revision in new_revisions
            if (old_revision := old_revisions.get(new_revision.name)) is not None
        ]
        if not swappable:
            return
        access_checker = AccessChecker(
            await AuthContext.from_user(self.session, self.context.current_user),
        )
        declared_specs = self._declared_materializations()
        for old_revision, new_revision in swappable:
            declared = declared_specs.get(new_revision.name, [])
            swap = await swap_cube_materializations(
                self.session,
                old_revision,
                new_revision,
                access_checker=access_checker,
                current_user=self.context.current_user,
                # An upstream change can leave the cube's shape identical while
                # every row it serves differs, so the old table is not adoptable.
                previous_table_usable=(
                    new_revision.name not in self._cubes_bumped_by_upstream
                    and not await is_non_trivial_cube_change(
                        self.session,
                        old_revision,
                        new_revision,
                    )
                ),
                declared=declared,
            )
            if swap:
                if swap.rebuilt_names:
                    self._rebuilt_cubes.add(new_revision.name)
                swap.is_branch_deploy = await self._is_branch_deploy()
                self._cube_materialization_swaps.append(swap)

    def _declared_materializations(self) -> dict[str, list[MaterializationSpec]]:
        """
        The materialization blocks each declared cube carries, keyed by rendered name.

        A cube may declare one block or several -- see `CubeSpec.materialization` --
        and both arrive here as a list, so nothing downstream has to care which shape
        the manifest was written in.

        A cube that declares no block is absent from the mapping, which is distinct
        from one that declares `materialization: none` -- see
        `_cubes_declaring_no_materialization`. Absence means "not managed here, leave
        whatever exists alone"; the sentinel means "this cube should not be
        materialized".
        """
        return {
            spec.rendered_name: [
                block.rendered(spec.namespace)
                for block in spec.declared_materializations
            ]
            for spec in self.deployment_spec.nodes
            if isinstance(spec, CubeSpec) and spec.declared_materializations
        }

    def _cubes_declaring_no_materialization(self) -> set[str]:
        """
        Rendered names of cubes that declared `materialization: none`.

        Teardown is keyed on that sentinel rather than on the `materialization` key
        being present and null, so that it survives serialization: `model_dump` emits
        every optional field explicitly, and a spec round-tripped through it would
        otherwise read as every cube in the namespace asking to be torn down.
        """
        return {
            spec.rendered_name
            for spec in self.deployment_spec.nodes
            if isinstance(spec, CubeSpec)
            and spec.materialization is MaterializationAction.NONE
        }

    async def _reconcile_cube_materializations(self, plan: DeploymentPlan) -> None:
        """
        Bring every declared cube's materialization in line with its
        `materialization:` block.

        Driven off `deployment_spec.nodes` rather than the deploy's change list.
        `materialization` is excluded from `CubeSpec.__eq__`, so a push that edits
        only the schedule leaves the cube in the plan's skip list, and a reconciler
        keyed on updated nodes would drop exactly the edit this exists to support.
        Iterating every declared cube also corrects a materialization that was
        changed outside YAML.

        Only an explicit `materialization: none` removes anything. A cube that
        declares no block but has one materialized keeps it and earns a warning:
        the repo may simply not have caught up yet, and a live workflow must not be
        torn down by omission.

        What a cube has materialized is read from its rows, not from the declarative
        projection of them. `to_spec` only projects the fused cube dialect, so a cube
        materialized by any other job -- a legacy `druid_measures_cube`, say -- reads
        there as unmaterialized, and both the teardown and the warning would then
        answer for a workflow that is very much running.

        Remote work is queued onto `self._cube_materialization_swaps` and handed to
        the query service by `execute` after the commit, so a deploy that rolls back
        -- every dry run -- has asked it to schedule nothing and stop nothing.
        """
        cube_names = [
            spec.rendered_name
            for spec in self.deployment_spec.nodes
            if isinstance(spec, CubeSpec)
        ]
        if not cube_names:
            return

        declared = self._declared_materializations()
        removing = self._cubes_declaring_no_materialization()

        # What each cube's materialization looked like before this deploy, in the
        # same declarative shape the block is written in. Only ever used to report
        # the operation a declared block performs, and taken from the plan rather
        # than from the revision because a cube that got a new revision this deploy
        # has already had its materialization rebuilt onto it by
        # `_swap_cube_materializations`, and a dry run skips that rebuild entirely --
        # reading the revision would make the two disagree.
        persisted: dict[
            str,
            MaterializationSpec
            | list[MaterializationSpec]
            | MaterializationAction
            | None,
        ] = {
            name: existing.materialization
            for name in cube_names
            if isinstance(existing := plan.existing_specs.get(name), CubeSpec)
        }
        # A cube absent from the registry never made it into the deployment -- it
        # failed validation, say.
        revisions = {
            name: node.current
            for name in cube_names
            if (node := self.registry.nodes.get(name)) is not None
            and node.current is not None
        }
        active = await self._active_cube_materializations(revisions)
        # Only a rebuild reads a revision's columns, partitions and cube elements, so
        # only a declared cube pays for loading them. That keeps a no-change push over
        # a namespace full of cubes free of extra work.
        await self._load_cube_rebuild_state(
            [revisions[name] for name in declared if name in revisions],
        )
        access_checker = (
            AccessChecker(
                await AuthContext.from_user(self.session, self.context.current_user),
            )
            if declared and not self.dry_run
            else None
        )
        for name in cube_names:
            revision = revisions.get(name)
            if name in declared:
                if revision is not None:  # pragma: no branch
                    await self._declare_cube_materialization(
                        revision,
                        declared[name],
                        persisted.get(name),
                        access_checker,
                        {mat.name for mat in active.get(name, [])},
                    )
            elif name in removing:
                self._remove_cube_materialization(
                    name,
                    revision,
                    active.get(name, []),
                )
            elif name in active:
                self._warn_undeclared_materialization(name, active[name])

    async def _active_cube_materializations(
        self,
        revisions: dict[str, NodeRevision],
    ) -> dict[str, list[Materialization]]:
        """
        The active materializations of each named cube that has any.

        One query for the whole deployment, and a cheap one: what the teardown and
        the warning need to know is which rows exist, not what any revision they hang
        off looks like.
        """
        rows = (
            (
                await self.session.execute(
                    select(Materialization).where(
                        Materialization.node_revision_id.in_(
                            [revision.id for revision in revisions.values()],
                        ),
                        Materialization.deactivated_at.is_(None),
                    ),
                )
            )
            .scalars()
            .all()
        )
        by_revision: dict[int, list[Materialization]] = {}
        for row in rows:
            by_revision.setdefault(row.node_revision_id, []).append(row)
        return {
            name: by_revision[revision.id]
            for name, revision in revisions.items()
            if revision.id in by_revision
        }

    async def _load_cube_rebuild_state(
        self,
        revisions: list[NodeRevision],
    ) -> None:
        """
        Warm everything a materialization rebuild reads off the given revisions.

        A revision created moments ago has nothing loaded on it, and a lazy load from
        async code would fail, so the identity map is filled in a single query rather
        than one per cube.
        """
        if revisions:
            await self.session.execute(
                select(NodeRevision)
                .where(NodeRevision.id.in_([rev.id for rev in revisions]))
                .options(*NodeRevision.cube_load_options()),
            )

    async def _declare_cube_materialization(
        self,
        revision: NodeRevision,
        blocks: list[MaterializationSpec],
        persisted: MaterializationSpec
        | list[MaterializationSpec]
        | MaterializationAction
        | None,
        access_checker: AccessChecker | None,
        active_names: set[str],
    ) -> None:
        """
        Configure one cube's materializations from its declared blocks.

        A cube declares one block or several, and they are reconciled together: what
        the blocks name is what the cube ends up materialized by, and the operation
        is reported for the cube as a whole rather than per block, so that a cube
        that swapped one strategy for another reads as an update rather than as a
        creation beside an unmentioned removal.

        The reported operation compares the blocks against what the cube declared
        before this deploy, so it says the same thing on a dry run as on the wet run
        that follows. `reconcile_declared_materializations` decides separately whether
        any DJ-side state actually moved, and only then is the query service asked to
        schedule anything -- an unchanged re-declare, or a block a revision swap has
        already built from, costs no remote call at all.

        `active_names` is what the cube had materialized before reconciling, which
        says whether a block wrote a datasource the cube did not have. It is
        `_plan_coverage_backfill` that reads it, once the row is in hand.
        """
        operation = (
            DeploymentResult.Operation.CREATE
            if persisted is None
            else DeploymentResult.Operation.UPDATE
            if _blocks_by_strategy(declared_materialization_blocks(persisted))
            != _blocks_by_strategy(blocks)
            else DeploymentResult.Operation.NOOP
        )
        if not self.dry_run:
            # A declared block outside a dry run always comes with a checker; the
            # assert narrows the Optional for mypy.
            assert access_checker is not None
            try:
                reconciled, superseded = await reconcile_declared_materializations(
                    self.session,
                    revision,
                    blocks,
                    access_checker=access_checker,
                    current_user=self.context.current_user,
                )
            except DJException as exc:
                # A cube whose measures queries sit at different grains cannot be
                # materialized at all. That is this cube's failure, not the
                # deployment's, so it is recorded and the remaining cubes go on.
                message = f"Cube `{revision.name}`: {exc.message}"
                self.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                        message=message,
                    ),
                )
                # FAILED, not WARNING, even though every other node in the deployment
                # still deploys and commits. `api/deployments.py` derives the
                # aggregate status from these, so this is also what makes the
                # deployment `failed`: a materialization the author asked for and did
                # not get is exactly the silent gap this feature exists to close, and
                # reporting `success` for it would reopen it.
                self.deployed_results.append(
                    DeploymentResult(
                        name=revision.name,
                        deploy_type=DeploymentResult.Type.MATERIALIZATION,
                        status=DeploymentResult.Status.FAILED,
                        operation=DeploymentResult.Operation.UNKNOWN,
                        message=message,
                    ),
                )
                return

            changed = [entry for entry in reconciled if entry.changed]
            if changed:
                # A block can be unchanged while the built config is not -- a cube
                # materialized outside YAML, or one whose definition moved underneath
                # an untouched schedule.
                if operation == DeploymentResult.Operation.NOOP:
                    operation = DeploymentResult.Operation.UPDATE
                for entry in changed:
                    self.session.add(
                        History(
                            entity_type=EntityType.MATERIALIZATION,
                            entity_name=entry.materialization.name,
                            node=revision.name,
                            activity_type=(
                                ActivityType.CREATE
                                if operation == DeploymentResult.Operation.CREATE
                                else ActivityType.UPDATE
                            ),
                            details={
                                "materialization": entry.materialization.name,
                                "schedule": entry.block.schedule,
                                "strategy": entry.block.strategy.value,
                                "lookback_window": entry.block.lookback_window,
                                "superseded_materializations": [
                                    mat.name for mat in superseded
                                ],
                            },
                            user=self._history_user,
                        ),
                    )
                if superseded:
                    # Stopped before the declared materializations are scheduled, and
                    # as its own unit of work, because both sit on the same cube
                    # version: a superseded row with no workflow names of its own
                    # falls back to the stop-by-cube-and-version endpoint, which would
                    # take the replacements down with it if those had already been
                    # scheduled.
                    self._cube_materialization_swaps.append(
                        # No `rebuilt_names`, so this swap never reaches
                        # `.schedule()` -- it only stops the superseded workflow.
                        CubeMaterializationSwap(
                            cube_name=revision.name,
                            previous_version=revision.version,
                            new_revision_id=revision.id,
                            new_version=revision.version,
                            rebuilt_names=[],
                            superseded=superseded,
                        ),
                    )
                # The rows themselves were updated in place, so the workflows they
                # name are replaced by scheduling them again rather than stopped.
                self._cube_materialization_swaps.append(
                    CubeMaterializationSwap(
                        cube_name=revision.name,
                        previous_version=revision.version,
                        new_revision_id=revision.id,
                        new_version=revision.version,
                        rebuilt_names=[entry.materialization.name for entry in changed],
                        superseded=[],
                        is_branch_deploy=await self._is_branch_deploy(),
                    ),
                )
            for entry in reconciled:
                self._warn_unmatched_measures(revision.name, entry)
                await self._plan_coverage_backfill(
                    revision,
                    entry.block,
                    entry.materialization,
                    active_names,
                )
        for block in blocks:
            self.deployed_results.append(
                DeploymentResult(
                    name=revision.name,
                    deploy_type=DeploymentResult.Type.MATERIALIZATION,
                    status=DeploymentResult.Status.SUCCESS,
                    operation=operation,
                    message=f"cube materialization on schedule {block.schedule}",
                ),
            )

    async def _plan_coverage_backfill(
        self,
        revision: NodeRevision,
        block: MaterializationSpec,
        materialization: Materialization,
        active_names: set[str],
    ) -> None:
        """
        Queue the backfill a cube's declared coverage asks for.

        Two things leave a cube short of the span it declares. A datasource this
        deploy minted -- a rebuilt version, or a materialization the cube did not
        have -- is empty, so the whole span is missing. A datasource the cube
        already has can simply hold less history than the cube now declares, and
        `coverage_gap` reads how much less off availability.

        A span the query service takes is recorded beside the cube's other
        backfills and never asked for twice, since availability does not move
        until the backfill lands. A branch
        deploy asks for nothing: it previews what the push would give its author,
        and a preview does not spend hundreds of partition runs. It says so in
        the report, so the missing backfill reads as a choice.
        """
        coverage = block.coverage
        partition = coverage_partition(revision)
        if not coverage or partition is None:
            return
        if await self._is_branch_deploy():
            self.deployed_results.append(
                DeploymentResult(
                    name=revision.name,
                    deploy_type=DeploymentResult.Type.MATERIALIZATION,
                    status=DeploymentResult.Status.SKIPPED,
                    operation=DeploymentResult.Operation.NOOP,
                    message="no coverage backfill on a branch deploy",
                ),
            )
            return
        span = coverage.span(datetime.now(UTC).date())
        if span is None:
            self.warnings.append(
                DJError(
                    code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                    message=(
                        f"Cube `{revision.name}`: DJ counts a coverage window in "
                        "days or weeks only."
                    ),
                ),
            )
            return
        fresh = (
            revision.name in self._rebuilt_cubes
            or materialization.name not in active_names
        )
        if not fresh:
            span = coverage_gap(span, revision)
        if span is None:
            return
        # A backfill needs the materialization's id.
        await self.session.flush()
        if await backfill_recorded(self.session, materialization, span[0]):
            return
        self._cube_materialization_swaps.append(
            # No `rebuilt_names`; this call already returned above whenever
            # `_is_branch_deploy()` is true, so this swap is always main.
            CubeMaterializationSwap(
                cube_name=revision.name,
                previous_version=revision.version,
                new_revision_id=revision.id,
                new_version=revision.version,
                rebuilt_names=[],
                superseded=[],
                backfill=coverage_backfill(materialization, partition, span),
            ),
        )

    def _remove_cube_materialization(
        self,
        name: str,
        revision: NodeRevision | None,
        active: list[Materialization],
    ) -> None:
        """
        Tear down one cube's materialization because it declared
        `materialization: none`.

        Whatever the cube has active is what comes down, whichever job wrote it: the
        author asked for this cube not to be materialized, and answering that with a
        no-op because the rows happen to be of a dialect YAML cannot describe leaves
        a workflow running against the author's stated wish. No active rows -- and no
        revision, for a cube that never deployed -- is the only no-op.

        A cube planner row comes down here too, though nothing else in the deployment
        path touches one. Everywhere else the reason to leave it alone is that DJ
        cannot rebuild what it stops; a teardown asks for nothing to be rebuilt, and
        the row records the workflow names needed to stop it cleanly.

        The rows are deactivated and their workflows stopped after the commit, by the
        same drain that applies a revision swap: a swap with nothing rebuilt is
        exactly a teardown.
        """
        if revision is None or not active:
            self.deployed_results.append(
                DeploymentResult(
                    name=name,
                    deploy_type=DeploymentResult.Type.MATERIALIZATION,
                    status=DeploymentResult.Status.SUCCESS,
                    operation=DeploymentResult.Operation.NOOP,
                    message="cube declares no materialization",
                ),
            )
            return
        self.deployed_results.append(
            DeploymentResult(
                name=name,
                deploy_type=DeploymentResult.Type.MATERIALIZATION,
                status=DeploymentResult.Status.SUCCESS,
                operation=DeploymentResult.Operation.DELETE,
                message="cube materialization removed by `materialization: none`",
            ),
        )
        if self.dry_run:
            return
        for materialization in active:
            materialization.deactivated_at = UTCDatetime.now(UTC)  # type: ignore
        self.session.add(
            History(
                entity_type=EntityType.MATERIALIZATION,
                entity_name=revision.name,
                node=revision.name,
                activity_type=ActivityType.DELETE,
                details={
                    "message": (
                        "Cube materialization removed by `materialization: none` and "
                        "its workflows stopped."
                    ),
                    "deactivated_materializations": [mat.name for mat in active],
                },
                user=self._history_user,
            ),
        )
        self._cube_materialization_swaps.append(
            # No `rebuilt_names`, so this swap never reaches `.schedule()` --
            # a teardown only stops workflows, it does not start one.
            CubeMaterializationSwap(
                cube_name=revision.name,
                previous_version=revision.version,
                new_revision_id=revision.id,
                new_version=revision.version,
                rebuilt_names=[],
                superseded=active,
            ),
        )

    def _warn_unmatched_measures(
        self,
        name: str,
        entry: ReconciledMaterialization,
    ) -> None:
        """
        Flag a `spark.measures` key that names no parent of this cube.

        The key is a parent node name, so a typo matches nothing and the conf it
        carries is silently dropped. The deploy goes on: the cube is materialized,
        just not with the conf its author meant.
        """
        spark = entry.block.spark
        if not spark or not spark.measures:
            return
        config = entry.materialization.config or {}
        parents = {
            measures["node"]["name"]
            for measures in config.get("measures_materializations", [])
        }
        unmatched = sorted(set(spark.measures) - parents)
        if not unmatched:
            return
        message = (
            f"Cube `{name}`: `spark.measures` names "
            f"`{'`, `'.join(unmatched)}`, which no measures job of this cube is "
            "built on, so that config was ignored."
        )
        self.warnings.append(
            DJError(
                code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                message=message,
            ),
        )
        self.deployed_results.append(
            DeploymentResult(
                name=name,
                deploy_type=DeploymentResult.Type.MATERIALIZATION,
                status=DeploymentResult.Status.WARNING,
                operation=DeploymentResult.Operation.NOOP,
                message=message,
            ),
        )

    def _warn_undeclared_materialization(
        self,
        name: str,
        active: list[Materialization],
    ) -> None:
        """
        Flag a cube that is materialized but says nothing about it in YAML.

        Left running on purpose. The materialization may predate the repo, or have
        been configured through the UI, and a push that has not caught up yet must
        not silently stop a live workflow -- so the warning names the ways out
        instead. Which ways those are depends on the dialect: a cube materialized
        only by the cube planner cannot be adopted into YAML at all, since a
        `materialization:` block has no way to describe one.
        """
        message = (
            (
                f"Cube `{name}` is materialized but its spec declares no "
                "`materialization:` block, so the existing materialization was left "
                "running. Run `dj pull` to adopt it into YAML, or add "
                "`materialization: none` to remove it."
            )
            if any(not materialization.is_cube_planner for materialization in active)
            else (
                f"Cube `{name}` is materialized by the cube planner, which a "
                "`materialization:` block cannot describe, so the existing "
                "materialization was left running. Add `materialization: none` to "
                "remove it."
            )
        )
        self.warnings.append(
            DJError(
                code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                message=message,
            ),
        )
        self.deployed_results.append(
            DeploymentResult(
                name=name,
                deploy_type=DeploymentResult.Type.MATERIALIZATION,
                status=DeploymentResult.Status.WARNING,
                operation=DeploymentResult.Operation.NOOP,
                message=message,
            ),
        )

    async def _apply_cube_materialization_swaps(self) -> None:
        """
        Hand the deployment's committed cube materialization swaps to the query
        service. Called only after the outer transaction commits, so a deploy that
        rolls back has told the query service nothing.

        The push happens after the commit but before the result is handed back, so a
        rejection is still reportable -- and has to be. Reconciliation already
        recorded the materialization as a success on the strength of DJ's own state
        moving; if the query service then refuses to schedule it, that success is
        wrong in exactly the way that hid these failures until now.

        A swap carrying a coverage backfill is queued after the one that schedules
        the materialization, so the workflow the backfill runs on exists by then.
        """
        request_headers = (
            dict(self.context.request.headers) if self.context.request else {}
        )
        for swap in self._cube_materialization_swaps:
            outcome = await apply_cube_materialization_swap(
                self.session,
                swap,
                self.context.query_service_client,
                request_headers=request_headers,
            )
            if not outcome.scheduled:
                self._report_materialization_push_failure(outcome)
            elif swap.backfill:
                self._report_backfill(outcome)

    async def _is_branch_deploy(self) -> bool:
        """
        Whether this deploy targets a feature branch rather than the default one.

        A branch is a namespace of its own, linked to a git branch, so the target
        namespace is what says which. A namespace with no git root behind it -- a
        plain `dj deploy` -- is not a branch. Asked once per deploy.
        """
        if self._branch_deploy is None:
            git_info = await get_git_info_for_namespace(
                self.session,
                self.deployment_spec.namespace,
            )
            self._branch_deploy = (
                git_info is not None and not git_info["is_default_branch"]
            )
        return self._branch_deploy

    def _report_backfill(
        self,
        outcome: CubeMaterializationSwapOutcome,
    ) -> None:
        """
        Say what days the cube is being filled with, and what they cost.

        The run count is the point. A backfill runs one job per day of the span,
        and a mistyped `from` is worth seeing at deploy time rather than on a
        bill -- so the span is reported, never capped: two years of history is a
        thing authors legitimately ask for, and a cap is something they could not
        undo from YAML.

        A launch DJ could not record still ran, and warns: the next deploy sees
        no record and asks for the same days again.
        """
        if outcome.backfill_span is None:
            self.warnings.append(
                DJError(
                    code=ErrorCode.QUERY_SERVICE_ERROR,
                    message=(
                        f"Cube `{outcome.cube_name}`: the query service refused "
                        f"the backfill: {outcome.backfill_error}"
                    ),
                ),
            )
            return
        if outcome.backfill_record_error:
            self.warnings.append(
                DJError(
                    code=ErrorCode.QUERY_SERVICE_ERROR,
                    message=(
                        f"Cube `{outcome.cube_name}`: DJ could not record the "
                        f"backfill it launched: {outcome.backfill_record_error}"
                    ),
                ),
            )
        start, end = outcome.backfill_span
        runs = (end - start).days + 1
        self.deployed_results.append(
            DeploymentResult(
                name=outcome.cube_name,
                deploy_type=DeploymentResult.Type.MATERIALIZATION,
                status=DeploymentResult.Status.SUCCESS,
                operation=DeploymentResult.Operation.CREATE,
                message=f"backfilling {start} to {end}, {runs} partition runs",
            ),
        )

    def _report_materialization_push_failure(
        self,
        outcome: CubeMaterializationSwapOutcome,
    ) -> None:
        """
        Correct the deployment's report on a cube whose materialization the query
        service refused to schedule.

        FAILED, not WARNING, for the same reason a materialization the reconciler
        could not build is failed: the author asked for this cube to be materialized
        and it is not, `api/deployments.py` derives the aggregate status from these
        results, and reporting `success` for it is precisely the silent gap this
        feature exists to close.

        The query service's error goes in whole. Its messages name the user, the job,
        the data project and the table it refused, which is the only part that tells
        the reader what to do next.

        Matched against the results reconciliation already appended, by the cube's
        name -- what every materialization result here is keyed by -- and by the
        rebuilt materialization names, for a swap whose result was recorded under
        one of those instead. A failure with no result to correct gets a new one
        rather than going unmentioned.
        """
        message = (
            f"Cube `{outcome.cube_name}`: the query service rejected the request to "
            f"schedule its materialization: {outcome.error}"
        )
        names = {outcome.cube_name, *outcome.materialization_names}
        matched = [
            result
            for result in self.deployed_results
            if result.deploy_type == DeploymentResult.Type.MATERIALIZATION
            and result.name in names
        ]
        for result in matched:
            result.status = DeploymentResult.Status.FAILED
            result.message = message
        if not matched:
            self.deployed_results.append(
                DeploymentResult(
                    name=outcome.cube_name,
                    deploy_type=DeploymentResult.Type.MATERIALIZATION,
                    status=DeploymentResult.Status.FAILED,
                    operation=DeploymentResult.Operation.UNKNOWN,
                    message=message,
                ),
            )

    def _stop_deleted_node_materializations(self) -> list[DeploymentResult]:
        """
        Stop the workflows behind materializations that deleted nodes took with
        them, once the deletion has committed.

        A node dropped from the spec is hard-deleted, which cascades away the rows
        naming its workflows -- so unless they are stopped here, the query service
        keeps running jobs DJ can no longer identify. Reported rather than only
        logged: the deployment says the node is gone, and a workflow still firing
        against its table is not something a log line is enough for.
        """
        request_headers = (
            dict(self.context.request.headers) if self.context.request else {}
        )
        failures = stop_materialization_workflows(
            self.context.query_service_client,
            self._materialization_teardowns,
            request_headers=request_headers,
        )
        return [
            DeploymentResult(
                name=self.deployment_spec.namespace,
                deploy_type=DeploymentResult.Type.MATERIALIZATION,
                status=DeploymentResult.Status.WARNING,
                operation=DeploymentResult.Operation.DELETE,
                message=failure,
            )
            for failure in failures
        ]

    async def _bulk_validate_cubes(
        self,
        cube_specs: list[CubeSpec],
    ) -> list[NodeValidationResult]:
        """Bulk validate cube specifications with batched dimension reachability."""
        if not cube_specs:
            return []  # pragma: no cover

        # Collect all unique metrics and dimensions across all cubes
        all_metric_names, all_dimension_names = self._collect_cube_dependencies(
            cube_specs,
        )

        # Batch load (registry-first, DB fallback)
        metric_nodes_map, missing_metrics = await self._batch_load_metrics(
            all_metric_names,
        )
        dimension_mapping, missing_dimensions = await self._batch_load_dimensions(
            all_dimension_names,
        )

        # Resolve metric → non-metric parent mapping (batched).
        # Replace DB-returned nodes with registry versions where available
        # (registry nodes have .current eagerly loaded; DB nodes may not).
        all_metric_nodes = list(metric_nodes_map.values())
        raw_metric_to_parents = await get_metric_parents_map(
            self.session,
            all_metric_nodes,
        )
        metric_to_parents: dict[str, list[Node]] = {}
        parents_needing_current: list[str] = []
        for metric_name, parents in raw_metric_to_parents.items():
            resolved = []
            for p in parents:
                registry_node = self.registry.nodes.get(p.name)
                if registry_node:
                    resolved.append(registry_node)
                else:
                    parents_needing_current.append(p.name)
                    resolved.append(p)
            metric_to_parents[metric_name] = resolved

        # Batch-load .current for any parents not in the registry
        if parents_needing_current:
            loaded = await Node.get_by_names(
                self.session,
                parents_needing_current,
                options=[joinedload(Node.current)],
            )
            loaded_map = {n.name: n for n in loaded}
            for metric_name, parents in metric_to_parents.items():
                metric_to_parents[metric_name] = [
                    loaded_map.get(p.name, p) if p.name in loaded_map else p
                    for p in parents
                ]

        # One batched BFS for dimension reachability across ALL cubes.
        # local_names maps rev_id → node_name so each parent is always
        # reachable from itself (local dimensions like hard_hat.state).
        local_names: dict[int, str] = {}
        all_parent_rev_ids: set[int] = set()
        for parents in metric_to_parents.values():
            for p in parents:
                if p.current:  # pragma: no branch
                    all_parent_rev_ids.add(p.current.id)
                    local_names[p.current.id] = p.name
        all_dim_node_names = {
            dim.rsplit(SEPARATOR, 1)[0]
            for cube in cube_specs
            for dim in (cube.rendered_dimensions or [])
        }
        # Also include dimension nodes referenced in filters
        for cube in cube_specs:
            if cube.rendered_filters:
                all_dim_node_names |= {
                    node_name
                    for node_name, _ in extract_dimension_refs_from_filters(
                        cube.rendered_filters,
                    )
                }
        reachability = await DimensionReachability.build(
            self.session,
            all_parent_rev_ids,
            all_dim_node_names,
            local_names=local_names,
        )

        # Per-cube validation — dimension checks are now pure in-memory
        validation_results = []
        for cube_spec in cube_specs:
            validation_result = self._validate_single_cube(
                cube_spec,
                metric_nodes_map,
                missing_metrics,
                missing_dimensions,
                dimension_mapping,
                reachability,
                metric_to_parents,
            )
            validation_results.append(validation_result)
        return validation_results

    def _collect_cube_dependencies(
        self,
        cube_specs: list[CubeSpec],
    ) -> tuple[set[str], set[str]]:
        """Collect all unique metrics and dimensions across all cubes"""
        all_metric_names: set[str] = set()
        all_dimension_names: set[str] = set()

        for cube_spec in cube_specs:
            all_metric_names.update(cube_spec.rendered_metrics or [])
            all_dimension_names.update(cube_spec.rendered_dimensions or [])

        return all_metric_names, all_dimension_names

    async def _batch_load_metrics(
        self,
        all_metric_names: set[str],
    ) -> tuple[dict[str, Node], set[str]]:
        """Batch load all metrics, serving from registry when available."""
        metric_nodes_map: dict[str, Node] = {}
        names_to_fetch: list[str] = []

        for name in all_metric_names:
            if name in self.registry.nodes:
                metric_nodes_map[name] = self.registry.nodes[name]
            else:
                names_to_fetch.append(name)

        if names_to_fetch:
            db_nodes = await Node.get_by_names(
                self.session,
                names_to_fetch,
                options=[
                    joinedload(Node.current).options(
                        selectinload(NodeRevision.columns),
                        joinedload(NodeRevision.catalog),
                        selectinload(NodeRevision.parents),
                    ),
                ],
                include_inactive=False,
            )
            metric_nodes_map.update({node.name: node for node in db_nodes})

        missing_metrics = all_metric_names - set(metric_nodes_map.keys())
        return metric_nodes_map, missing_metrics

    async def _batch_load_dimensions(
        self,
        all_dimension_names: set[str],
    ) -> tuple[dict[str, Node], set[str]]:
        """Batch load all dimension attributes, serving from registry when available."""
        missing_dimensions = set()
        dimension_attributes: list[FullColumnName] = [
            FullColumnName(dimension_attribute)
            for dimension_attribute in all_dimension_names
        ]
        dimension_node_names = [attr.node_name for attr in dimension_attributes]

        # Serve from registry first, only fetch missing from DB
        dimension_nodes: dict[str, Node] = {}
        names_to_fetch: list[str] = []
        for name in dimension_node_names:
            if name in self.registry.nodes:
                dimension_nodes[name] = self.registry.nodes[name]
            elif name not in dimension_nodes:  # pragma: no branch
                names_to_fetch.append(name)

        if names_to_fetch:
            db_nodes = await Node.get_by_names(
                self.session,
                names_to_fetch,
                options=[
                    joinedload(Node.current).options(
                        selectinload(NodeRevision.columns).options(
                            selectinload(Column.node_revision),
                        ),
                        defer(NodeRevision.query_ast),
                    ),
                ],
            )
            dimension_nodes.update({node.name: node for node in db_nodes})
        for attr in dimension_attributes:
            if attr.node_name not in dimension_nodes:
                missing_dimensions.add(attr.name)
                continue
            if not any(
                col.name == attr.column_name
                for col in dimension_nodes[attr.node_name].current.columns
            ):
                missing_dimensions.add(attr.name)

        dimension_mapping = {
            attr.name: dimension_nodes[attr.node_name]
            for attr in dimension_attributes
            if attr.node_name in dimension_nodes
        }
        return dimension_mapping, missing_dimensions

    def _collect_cube_errors(
        self,
        cube_spec: CubeSpec,
        missing_metrics: set[str],
        missing_dimensions: set[str],
        catalogs: list[Catalog],
    ):
        errors = []
        if missing_for_cube := set(cube_spec.rendered_metrics).intersection(
            missing_metrics,
        ):
            errors.append(
                DJError(
                    code=ErrorCode.INVALID_CUBE,
                    message=(
                        f"One or more metrics not found for cube "
                        f"{cube_spec.rendered_name}: {', '.join(missing_for_cube)}"
                    ),
                ),
            )
        if missing_for_cube := set(cube_spec.rendered_dimensions).intersection(
            missing_dimensions,
        ):
            errors.append(
                DJError(
                    code=ErrorCode.INVALID_CUBE,
                    message=(
                        f"One or more dimensions not found for cube "
                        f"{cube_spec.rendered_name}: {', '.join(missing_for_cube)}"
                    ),
                ),
            )

        if len(set(catalogs)) > 1:
            errors.append(  # pragma: no cover
                DJError(
                    code=ErrorCode.INVALID_CUBE,
                    message=(
                        f"Metrics for cube {cube_spec.rendered_name} belong to "
                        f"different catalogs: {', '.join(cat.name for cat in catalogs if cat)}"
                    ),
                ),
            )
        return errors

    @staticmethod
    def _invalid_cube_metric_errors(
        cube_spec: CubeSpec,
        metric_nodes: list[Node],
    ) -> list[DJError]:
        """Check current metric validity for both parsed and copied cubes."""
        invalid_metrics = sorted(
            node.name
            for node in metric_nodes
            if node.current.status == NodeStatus.INVALID
        )
        if not invalid_metrics:
            return []
        return [
            DJError(
                code=ErrorCode.INVALID_CUBE,
                message=(
                    f"One or more metrics are INVALID for cube "
                    f"{cube_spec.rendered_name}: {', '.join(invalid_metrics)}"
                ),
            ),
        ]

    def _validate_single_cube(
        self,
        cube_spec: CubeSpec,
        metric_nodes_map: dict[str, Node],
        missing_metrics: set[str],
        missing_dimensions: set[str],
        dimension_mapping: dict[str, Node],
        reachability: "DimensionReachability",
        metric_to_parents: dict[str, list[Node]],
    ) -> NodeValidationResult:
        cube_metric_nodes = [
            metric_nodes_map[metric_name]
            for metric_name in cube_spec.rendered_metrics or []
            if metric_name in metric_nodes_map
        ]

        # Collect errors but continue building validation data so the cube
        # revision preserves its metrics/dimensions even when INVALID.
        early_errors = self._invalid_cube_metric_errors(cube_spec, cube_metric_nodes)

        # Check for INVALID metric nodes — filter them out for column
        # extraction but keep track of the error.
        valid_metric_nodes = [
            m for m in cube_metric_nodes if m.current.status != NodeStatus.INVALID
        ]
        # Extract metric columns and catalogs from valid metrics only
        metric_columns = [
            node.current.columns[0]
            for node in valid_metric_nodes
            if node.current.columns
        ]
        catalogs = [metric.current.catalog for metric in valid_metric_nodes]
        catalog = catalogs[0] if catalogs else None

        # Collect errors for missing metrics/dimensions or catalog mismatches
        early_errors.extend(
            self._collect_cube_errors(
                cube_spec,
                missing_metrics,
                missing_dimensions,
                catalogs,
            ),
        )

        # Collect parent revision IDs for this cube's metrics (used by both
        # dimension and filter reachability checks below).
        cube_parent_rev_ids = {
            p.current.id
            for metric_name in (cube_spec.rendered_metrics or [])
            for p in metric_to_parents.get(metric_name, [])
            if p.current
        }
        rev_id_to_parent = {
            p.current.id: p.name
            for parents in metric_to_parents.values()
            for p in parents
            if p.current
        }

        # Role-aware reachability (see DimensionReachability): mirrors the
        # revalidation availability check so a cube that would revalidate
        # INVALID is rejected here at deploy.
        dim_compat_errors: list[DJError] = []
        if cube_spec.rendered_dimensions:  # pragma: no branch
            requested_dim_roles = {
                (fcn.node_name, fcn.role)
                for dim in cube_spec.rendered_dimensions
                for fcn in (FullColumnName(dim),)
            }
            unreachable = reachability.unreachable_dimension_roles(
                cube_parent_rev_ids,
                requested_dim_roles,
            )
            for (dim_name, role), missing_from_ids in unreachable.items():
                parent_names = sorted(
                    rev_id_to_parent.get(rid, str(rid)) for rid in missing_from_ids
                )
                dim_label = dim_name + (f"[{role}]" if role else "")
                dim_compat_errors.append(
                    DJError(
                        code=ErrorCode.INVALID_DIMENSION,
                        message=(
                            f"The dimension attribute `{dim_label}` is not "
                            f"reachable from parent node(s): {', '.join(parent_names)}. "
                            f"Add a dimension link to make it available."
                        ),
                    ),
                )

        # Validate that dimensions referenced in filters are reachable
        # and that the specific columns exist on those dimension nodes.
        # TODO: filter reachability is still role-agnostic; a bare filter dim
        # reachable only under a role can deploy green and flip on revalidation,
        # the same gap just closed above for cube dimensions.
        if cube_spec.rendered_filters and cube_parent_rev_ids:
            filter_refs = extract_dimension_refs_from_filters(
                cube_spec.rendered_filters,
            )
            filter_dim_nodes = {node_name for node_name, _ in filter_refs}
            unreachable_filter_dims = reachability.unreachable_dimensions(
                cube_parent_rev_ids,
                filter_dim_nodes,
            )
            for dim_name, missing_from_ids in unreachable_filter_dims.items():
                parent_names = sorted(
                    rev_id_to_parent.get(rid, str(rid)) for rid in missing_from_ids
                )
                dim_compat_errors.append(
                    DJError(
                        code=ErrorCode.INVALID_DIMENSION,
                        message=(
                            f"Filter references dimension `{dim_name}` which is not "
                            f"reachable from parent node(s): {', '.join(parent_names)}. "
                            f"Add a dimension link to make it available."
                        ),
                    ),
                )
            # Check that filter columns exist on the dimension nodes
            for node_name, col_name in filter_refs:
                dim_node = self.registry.nodes.get(node_name) or dimension_mapping.get(
                    f"{node_name}{SEPARATOR}{col_name}",
                )
                if dim_node and dim_node.current:  # pragma: no branch
                    col_names = {c.name for c in dim_node.current.columns}
                    if col_name not in col_names:
                        dim_compat_errors.append(
                            DJError(
                                code=ErrorCode.INVALID_COLUMN,
                                message=(
                                    f"Filter references column `{col_name}` on "
                                    f"dimension `{node_name}`, but that column does "
                                    f"not exist. Available: {sorted(col_names)}"
                                ),
                            ),
                        )

        # Get dimensions for this cube from batch-loaded data.
        # cube_dimension_roles is kept strictly 1:1 with cube_dimensions so the
        # "[role]" suffix travels with each resolved column. References that don't
        # resolve are skipped, so downstream code must NOT recompute roles by
        # position from rendered_dimensions (that off-by-one drops/mis-binds roles
        # on cubes that reach one dimension via two FK roles).
        cube_dimension_nodes = []
        cube_dimensions = []
        cube_dimension_roles = []
        dimension_attributes = [
            dimension_attribute.rsplit(SEPARATOR, 1)
            for dimension_attribute in (cube_spec.rendered_dimensions or [])
        ]
        for node_name, column_name in dimension_attributes:
            full_key = f"{node_name}{SEPARATOR}{column_name}"
            dimension_node = dimension_mapping.get(full_key)
            if not dimension_node:
                continue
            if dimension_node not in cube_dimension_nodes:  # pragma: no cover
                cube_dimension_nodes.append(dimension_node)

            # Get the actual column
            columns = {col.name: col for col in dimension_node.current.columns}
            column_name_without_role = column_name
            role = None
            match = re.fullmatch(COLUMN_NAME_REGEX, column_name)
            # no branch: the regex matches every valid column identifier, so the
            # `not match` path is effectively unreachable — but the body (role
            # extraction) is exercised, so keep it under line coverage.
            if match:  # pragma: no branch
                column_name_without_role = match.groups()[0]
                role = match.groups()[1]

            # no branch: the resolve-succeeds path is exercised; the silent-skip
            # (column missing) path is a defensive guard that keeps
            # cube_dimension_roles 1:1 with cube_dimensions.
            if column_name_without_role in columns:  # pragma: no branch
                cube_dimensions.append(columns[column_name_without_role])
                cube_dimension_roles.append(role)

        invalid_dims = [
            d for d in cube_dimension_nodes if d.current.status == NodeStatus.INVALID
        ]
        dim_errors = (
            [
                DJError(
                    code=ErrorCode.INVALID_CUBE,
                    message=(
                        f"One or more dimensions are INVALID for cube "
                        f"{cube_spec.rendered_name}: "
                        + ", ".join(d.name for d in invalid_dims)
                    ),
                ),
            ]
            if invalid_dims
            else []
        )
        all_errors = early_errors + dim_compat_errors + dim_errors
        return NodeValidationResult(
            spec=cube_spec,
            status=NodeStatus.INVALID if all_errors else NodeStatus.VALID,
            inferred_columns=cube_spec.rendered_columns,
            errors=all_errors,
            dependencies=[],
            _cube_validation_data=CubeValidationData(
                metric_columns=metric_columns,
                metric_nodes=cube_metric_nodes,
                dimension_nodes=cube_dimension_nodes,
                dimension_columns=cube_dimensions,
                dimension_column_roles=cube_dimension_roles,
                catalog=catalog,
            ),
        )

    def _build_copy_cube_validation_data(
        self,
        cube_spec: CubeSpec,
    ) -> NodeValidationResult:
        """
        Build a NodeValidationResult for a copy fast-path cube entirely from the
        registry — no DB queries.

        Metric and dimension nodes are already in the registry with their columns set
        in-memory (via node.current = revision after flush).  All column attributes
        needed by _create_cube_node_revision_from_validation_data (type, display_name,
        attributes, attribute_type_id) are set on the in-session Column objects.
        validate_shared_dimensions is skipped because the source cube was already valid.
        Metric validity is checked again because earlier copy levels can invalidate
        metrics that were valid in the source namespace.
        """
        cube_metric_nodes = [
            self.registry.nodes[m]
            for m in (cube_spec.rendered_metrics or [])
            if m in self.registry.nodes
        ]

        metric_columns = [
            node.current.columns[0]
            for node in cube_metric_nodes
            if node.current and node.current.columns
        ]
        col_to_node: dict = {
            node.current.columns[0]: node
            for node in cube_metric_nodes
            if node.current and node.current.columns
        }

        # cube_dimension_roles stays 1:1 with cube_dimensions (see
        # _validate_single_cube / CubeValidationData) so the "[role]" suffix
        # travels with each resolved column instead of being aligned by position.
        cube_dimension_nodes: list[Node] = []
        cube_dimensions: list[Column] = []
        cube_dimension_roles: list = []
        for dim_attr in cube_spec.rendered_dimensions or []:
            node_name, col_name_raw = dim_attr.rsplit(SEPARATOR, 1)
            node = self.registry.nodes.get(node_name)
            if not (node and node.current):
                continue  # pragma: no cover
            if node not in cube_dimension_nodes:  # pragma: no branch
                cube_dimension_nodes.append(node)
            match = re.fullmatch(COLUMN_NAME_REGEX, col_name_raw)
            col_name = match.groups()[0] if match else col_name_raw
            role = match.groups()[1] if match else None
            for col in node.current.columns or []:  # pragma: no branch
                if col.name == col_name:  # pragma: no branch
                    cube_dimensions.append(col)
                    cube_dimension_roles.append(role)
                    col_to_node[col] = node
                    break

        catalogs = [m.current.catalog for m in cube_metric_nodes if m.current]
        catalog = catalogs[0] if catalogs else None

        errors = self._invalid_cube_metric_errors(cube_spec, cube_metric_nodes)
        return NodeValidationResult(
            spec=cube_spec,
            status=NodeStatus.INVALID
            if errors
            else cube_spec._source_status or NodeStatus.VALID,
            inferred_columns=cube_spec.rendered_columns,
            errors=errors,
            dependencies=[],
            _cube_validation_data=CubeValidationData(
                metric_columns=metric_columns,
                metric_nodes=cube_metric_nodes,
                dimension_nodes=cube_dimension_nodes,
                dimension_columns=cube_dimensions,
                dimension_column_roles=cube_dimension_roles,
                catalog=catalog,
                col_to_node=col_to_node,
            ),
        )

    async def _create_cubes_from_validation(
        self,
        validation_results: list[NodeValidationResult],
    ) -> tuple[list[Node], list[NodeRevision], list[DeploymentResult]]:
        """Create cube nodes and revisions from validation results without re-validation"""
        if not self.dry_run:
            require_valid_published_nodes(validation_results)
        nodes, revisions = [], []
        deployment_results = []
        await self._lock_versions(
            [
                node
                for result in validation_results
                if (node := self.registry.nodes.get(result.spec.rendered_name))
            ],
        )

        for result in validation_results:
            cube_spec = cast(CubeSpec, result.spec)
            existing = self.registry.nodes.get(cube_spec.rendered_name)
            operation = (
                DeploymentResult.Operation.UPDATE
                if existing
                else DeploymentResult.Operation.CREATE
            )

            # Get pre-computed validation data to avoid re-validation
            assert result._cube_validation_data is not None
            validation_data = result._cube_validation_data
            changelog, changed_fields, change_tier = await self._generate_changelog(
                result,
            )
            # A cube dragged in by an upstream change has an identical spec, so its
            # own diff earns nothing; the upstream's tier is the whole bump.
            change_tier = max(
                change_tier,
                self._inherited_change_tier(cube_spec.rendered_name),
            )
            if existing:
                new_node = existing
                new_node.current_version = self._deployed_version(
                    new_node.current_version,
                    change_tier,
                )
                new_node.display_name = cube_spec.display_name
                new_node.owners = [
                    self.registry.owners[owner_name]
                    for owner_name in cube_spec.owners
                    if owner_name in self.registry.owners
                ]
                new_node.tags = [
                    self.registry.tags[tag_name] for tag_name in cube_spec.tags
                ]
                # Create new revision for update
                # Use no_autoflush to prevent premature flushing of columns without node_revision_id
                with self.session.no_autoflush:
                    new_revision = (
                        await self._create_cube_node_revision_from_validation_data(
                            cube_spec=cube_spec,
                            validation_data=validation_data,
                            new_node=new_node,
                            status=result.status,
                        )
                    )
            else:
                namespace = get_namespace_from_name(cube_spec.rendered_name)

                # Use no_autoflush to prevent premature flushing of columns without node_revision_id
                # (columns will be created in _create_cube_node_revision_from_validation_data)
                with self.session.no_autoflush:
                    await get_node_namespace(
                        session=self.session,
                        namespace=namespace,
                    )

                    new_node = Node(
                        name=cube_spec.rendered_name,
                        namespace=namespace,
                        type=NodeType.CUBE,
                        display_name=cube_spec.display_name,
                        current_version=(
                            str(DEFAULT_DRAFT_VERSION)
                            if cube_spec.mode == NodeMode.DRAFT
                            else str(DEFAULT_PUBLISHED_VERSION)
                        ),
                        tags=[
                            self.registry.tags[tag_name] for tag_name in cube_spec.tags
                        ],
                        created_by_id=self.context.current_user.id,
                        owners=[
                            self.registry.owners[owner_name]
                            for owner_name in cube_spec.owners
                            if owner_name in self.registry.owners
                        ],
                    )

                    # Create node revision using pre-computed validation data (no re-validation)
                    new_revision = (
                        await self._create_cube_node_revision_from_validation_data(
                            cube_spec=cube_spec,
                            validation_data=validation_data,
                            new_node=new_node,
                            status=result.status,
                        )
                    )

            # Track history for cube create/update operations
            activity_type = ActivityType.UPDATE if existing else ActivityType.CREATE
            self.session.add(
                History(
                    entity_type=EntityType.NODE,
                    entity_name=cube_spec.rendered_name,
                    node=cube_spec.rendered_name,
                    activity_type=activity_type,
                    details={
                        "version": new_node.current_version,
                        "deployment_id": self.deployment_id,
                        "metrics": cube_spec.rendered_metrics,
                        "dimensions": cube_spec.rendered_dimensions,
                    },
                    user=self._history_user,
                ),
            )

            # Create deployment result
            invalid_note = (
                "\n[invalid] " + "; ".join(e.message for e in result.errors)
                if result.status == NodeStatus.INVALID
                else ""
            )
            deployment_result = DeploymentResult(
                name=cube_spec.rendered_name,
                deploy_type=DeploymentResult.Type.NODE,
                status=DeploymentResult.Status.INVALID
                if result.status == NodeStatus.INVALID
                else DeploymentResult.Status.SUCCESS,
                operation=operation,
                message=f"{operation.value.title()}d {new_node.type} ({new_node.current_version})"
                + ("\n".join([""] + changelog))
                + invalid_note,
                changed_fields=changed_fields,
                change_tier=change_tier_name(
                    change_tier if existing else ChangeTier.MAJOR,
                ),
                semantic_fingerprint=self._proposed_semantic_fingerprints.get(
                    cube_spec.rendered_name,
                ),
                revalidation_only=cube_spec.rendered_name in self._revalidation_only,
            )

            deployment_results.append(deployment_result)
            nodes.append(new_node)
            revisions.append(new_revision)

        return nodes, revisions, deployment_results

    async def _create_cube_node_revision_from_validation_data(
        self,
        cube_spec: CubeSpec,
        validation_data: CubeValidationData,
        new_node: Node,
        status: NodeStatus = NodeStatus.VALID,
    ) -> NodeRevision:
        """Create cube node revision using pre-computed validation data"""
        # Build the "columns" for this node based on the cube elements
        node_columns = []

        # Role suffix per cube element, aligned to metric_columns + dimension_columns.
        # Metrics never carry a role; each resolved dimension column carries the
        # "[role]" it was referenced under, which was captured 1:1 during validation
        # (dimension_column_roles). This must NOT be recomputed by position from
        # rendered_dimensions: unresolvable references are skipped during
        # validation, so a position-based alignment goes off-by-one and drops the
        # role on cubes that reach one dimension via two FK roles.
        dimension_roles = list(validation_data.dimension_column_roles)
        # Guard against legacy/partial validation data (e.g. built directly without
        # roles): pad so a missing role never IndexErrors the deploy — an unpaired
        # dimension column is simply treated as unroled. Production validation
        # paths always populate this 1:1 with dimension_columns.
        if len(dimension_roles) < len(validation_data.dimension_columns):
            dimension_roles += [None] * (
                len(validation_data.dimension_columns) - len(dimension_roles)
            )
        element_roles = [None] * len(validation_data.metric_columns) + dimension_roles

        # Build a mapping from column spec name to column spec for partition
        # lookups. col_spec.name keeps the "[role]" suffix (e.g.
        # "...dt_date_d.dateint[epoch_date]"), so the lookup below must key by the
        # same role-qualified identity.
        column_spec_map = {}
        if cube_spec.columns:
            for col_spec in cube_spec.rendered_columns:
                column_spec_map[col_spec.name] = col_spec

        for idx, col in enumerate(
            validation_data.metric_columns + validation_data.dimension_columns,
        ):
            # Fast path: use pre-built col→node map (avoids a DB round-trip per column).
            # Slow path: refresh the back-reference from DB (original behaviour).
            if col in validation_data.col_to_node:
                owning_node = validation_data.col_to_node[col]
                referenced_node = owning_node.current  # type: ignore
            else:
                await self.session.refresh(col, ["node_revision"])
                referenced_node = col.node_revision
            full_element_name = (
                referenced_node.name  # type: ignore
                if referenced_node.type == NodeType.METRIC  # type: ignore
                else f"{referenced_node.name}.{col.name}"  # type: ignore
            )
            node_column = Column(
                name=full_element_name,
                display_name=referenced_node.display_name
                if referenced_node.type == NodeType.METRIC
                else col.display_name,
                type=col.type,
                unit=col.unit,
                attributes=[
                    ColumnAttribute(attribute_type_id=attr.attribute_type_id)
                    for attr in col.attributes
                ],
                order=idx,
            )
            if element_roles[idx]:
                node_column.dimension_column = element_roles[idx]

            # Apply partition from column spec if specified. Key by the
            # role-qualified identity (bare element name + "[role]") — the same
            # identity DJ uses for cube elements — so a partition declared on a
            # role-played column (e.g. "...dateint[epoch_date]") lands on the right
            # role instead of being silently dropped.
            element_key = node_column.cube_element_name
            if element_key in column_spec_map:
                col_spec = column_spec_map[element_key]
                node_column.description = col_spec.description
                if col_spec.partition:  # pragma: no branch
                    node_column.partition = Partition(
                        type_=col_spec.partition.type,
                        granularity=col_spec.partition.granularity,
                        format=col_spec.partition.format,
                    )

            node_columns.append(node_column)

        node_revision = NodeRevision(
            name=cube_spec.rendered_name,
            display_name=cube_spec.display_name
            or labelize(cube_spec.rendered_name.split(SEPARATOR)[-1]),
            description=cube_spec.description,
            type=NodeType.CUBE,
            query="",
            columns=node_columns,
            cube_elements=dedupe_cube_elements(
                validation_data.metric_columns + validation_data.dimension_columns,
            ),
            parents=list(
                set(validation_data.dimension_nodes + validation_data.metric_nodes),
            ),
            status=status,
            catalog=validation_data.catalog,
            created_by_id=self.context.current_user.id,
            node=new_node,
            version=new_node.current_version,
            mode=cube_spec.mode,
            cube_filters=cube_spec.rendered_filters or [],
            custom_metadata=cube_spec.custom_metadata,
            # Initialize to empty so dimension_links can be appended without
            # triggering a lazy load on the in-session revision (MissingGreenlet).
            dimension_links=[],
        )
        return node_revision

    async def _validate_node_deletion(
        self,
        to_delete: list[NodeSpec],
    ) -> dict[str, list[str]]:
        """
        Check if nodes being deleted are referenced by other nodes.
        Checks both within the namespace and across all namespaces.
        Returns a dict mapping node names to lists of nodes that reference them.
        Empty dict means all nodes can be safely deleted.
        """
        if not to_delete:
            return {}

        nodes_to_delete = {node_spec.rendered_name for node_spec in to_delete}
        # Map of deleted_node to a list of nodes that reference it
        references: dict[str, list[str]] = {}

        # Query just IDs and names of nodes being deleted (more efficient than loading full objects)
        stmt = select(Node.id, Node.name).where(
            Node.name.in_(list(nodes_to_delete)),
        )
        if not self.dry_run:
            # Keep new foreign-key references from racing the delete.
            stmt = stmt.with_for_update()
        result = await self.session.execute(stmt)
        id_to_name = {node_id: node_name for node_id, node_name in result}
        deleted_node_ids = set(id_to_name.keys())
        if not deleted_node_ids:
            return {}  # No nodes found to delete

        # Find nodes that have any of the to-delete nodes as parents
        # NodeRelationship: parent_id -> Node.id, child_id -> NodeRevision.id
        # We need to find NodeRevisions that depend on deleted nodes, then get their Node
        from datajunction_server.database.node import NodeRevision

        stmt = (
            select(NodeRevision, NodeRelationship)
            .join(
                NodeRelationship,
                NodeRevision.id == NodeRelationship.child_id,
            )
            .options(joinedload(NodeRevision.node).joinedload(Node.current))
            .where(NodeRelationship.parent_id.in_(deleted_node_ids))
        )
        result = await self.session.execute(stmt)
        for child_revision, relationship in result:
            # Get the node that owns this revision
            child_node = child_revision.node
            # Only count if this is the current revision of the node
            if child_node.current != child_revision:
                continue  # pragma: no cover
            if child_node.name in nodes_to_delete:
                continue
            # Get the parent node name from id_to_name mapping
            parent_name = id_to_name.get(relationship.parent_id)
            if parent_name:  # pragma: no branch
                if parent_name not in references:
                    references[parent_name] = []
                references[parent_name].append(child_node.name)

        # Find dimension links that reference any of the to-delete nodes
        # DimensionLink: node_revision_id -> NodeRevision.id, dimension_id -> Node.id
        stmt = (
            select(NodeRevision, DimensionLink)
            .join(
                DimensionLink,
                NodeRevision.id == DimensionLink.node_revision_id,
            )
            .options(joinedload(NodeRevision.node).joinedload(Node.current))
            .where(DimensionLink.dimension_id.in_(deleted_node_ids))
        )
        result = await self.session.execute(stmt)
        for node_revision, link in result:
            # Get the node that owns this revision
            node = node_revision.node
            # Only count if this is the current revision of the node
            if node.current != node_revision:
                continue  # pragma: no cover
            if node.name in nodes_to_delete:
                continue  # pragma: no cover
            # Get the dimension node name from id_to_name mapping
            dim_name = id_to_name.get(link.dimension_id)
            if dim_name:  # pragma: no branch
                if dim_name not in references:
                    references[dim_name] = []
                references[dim_name].append(f"{node.name} (dimension link)")

        # Find hierarchy levels that reference any of the to-delete nodes.
        # HierarchyLevel.dimension_node_id -> Node.id has no ON DELETE CASCADE, so
        # a dimension still referenced by a hierarchy level cannot be hard-deleted
        # (the bulk delete would hit a ForeignKeyViolation). Treat it as a
        # reference that blocks deletion, like NodeRelationship / DimensionLink.
        stmt = (
            select(HierarchyLevel.dimension_node_id, Hierarchy.name)
            .join(Hierarchy, HierarchyLevel.hierarchy_id == Hierarchy.id)
            .where(HierarchyLevel.dimension_node_id.in_(deleted_node_ids))
        )
        result = await self.session.execute(stmt)
        for dimension_node_id, hierarchy_name in result:
            dim_name = id_to_name.get(dimension_node_id)
            if dim_name:  # pragma: no branch
                if dim_name not in references:
                    references[dim_name] = []
                references[dim_name].append(f"{hierarchy_name} (hierarchy)")

        return references

    async def _delete_nodes(
        self,
        to_delete: list[NodeSpec],
        references: dict[str, list[str]] | None = None,
    ) -> list[DeploymentResult]:
        logger.info("Starting deletion of %d nodes", len(to_delete))

        # Check which nodes have references that would prevent deletion
        if references is None:
            references = await self._validate_node_deletion(to_delete)

        # Bulk-delete every deletable node via the shared ``hard_delete_nodes``
        # helper (the same machinery ``hard_delete_namespace`` uses): it
        # attributes downstream + dimension-link impact in two bulk CTEs, stages
        # history, and removes the nodes in one statement (FK ``ON DELETE
        # CASCADE`` drops all child rows + noderelationship edges). This replaces
        # a per-node ``hard_delete_node`` loop that re-walked the downstream DAG
        # for each node — O(N) BFS traversals that dominated large deletions.
        # Downstream nodes were already revalidated/invalidated by
        # ``propagate_impact`` (run before deletion). Local import avoids a
        # module-level import cycle; runs inside the orchestrator SAVEPOINT so
        # the caller owns the commit and dry-runs still roll back.
        deletable_names = [
            spec.rendered_name
            for spec in to_delete
            if spec.rendered_name not in references
        ]
        deleted_names: set[str] = set()
        if deletable_names:
            from datajunction_server.internal.namespaces import hard_delete_nodes

            id_rows = (
                await self.session.execute(
                    select(Node.id, Node.name).where(Node.name.in_(deletable_names)),
                )
            ).all()
            deleted_names = {row.name for row in id_rows}
            node_ids = [row.id for row in id_rows]
            if node_ids:
                # Read the workflows these nodes still have running before the
                # delete cascades away the rows that name them. They are stopped
                # after the deployment commits.
                self._materialization_teardowns.extend(
                    await collect_materialization_teardowns(
                        self.session,
                        sorted(deleted_names),
                    ),
                )
                await hard_delete_nodes(
                    self.session,
                    node_ids,
                    self.context.current_user,
                )

        results = []
        for node_spec in to_delete:
            node_name = node_spec.rendered_name
            semantic_fingerprint = self._current_semantic_fingerprints.get(node_name)
            if node_name in references:
                # Node has references - skip deletion and return FAILED result
                referencing_nodes = references[node_name]
                error_msg = (
                    f"Cannot delete '{node_name}' - referenced by: "
                    f"{', '.join(referencing_nodes)}"
                )
                logger.warning(error_msg)
                results.append(
                    DeploymentResult(
                        name=node_name,
                        deploy_type=DeploymentResult.Type.NODE,
                        status=DeploymentResult.Status.FAILED,
                        operation=DeploymentResult.Operation.DELETE,
                        message=error_msg,
                        change_tier=change_tier_name(ChangeTier.MAJOR),
                        semantic_fingerprint=semantic_fingerprint,
                    ),
                )
            elif node_name in deleted_names:
                results.append(
                    DeploymentResult(
                        name=node_name,
                        deploy_type=DeploymentResult.Type.NODE,
                        status=DeploymentResult.Status.SUCCESS,
                        operation=DeploymentResult.Operation.DELETE,
                        message=f"Node {node_name} has been removed.",
                        change_tier=change_tier_name(ChangeTier.MAJOR),
                        semantic_fingerprint=semantic_fingerprint,
                    ),
                )
            else:
                # Requested for deletion but no longer present in the DB.
                results.append(
                    DeploymentResult(
                        name=node_name,
                        deploy_type=DeploymentResult.Type.NODE,
                        status=DeploymentResult.Status.FAILED,
                        operation=DeploymentResult.Operation.DELETE,
                        message=f"Node {node_name} not found.",
                        change_tier=change_tier_name(ChangeTier.MAJOR),
                        semantic_fingerprint=semantic_fingerprint,
                    ),
                )

        return results

    async def _delete_namespaces(
        self,
        namespaces: list[str],
    ) -> list[DeploymentResult]:
        """
        Hard-delete child ``NodeNamespace`` rows that are no longer referenced
        by the local spec. ``namespaces`` must be sorted deepest-first so the
        ``parent_namespace`` self-FK (ON DELETE RESTRICT) doesn't trip.

        Skips any namespace that still has nodes — that means a node delete
        was blocked earlier (e.g. external references). Per-result FAILED
        entries surface the reason to the caller.
        """
        await authorize_namespace_deletions(
            self.session,
            namespaces,
            self.context.current_user,
        )
        results: list[DeploymentResult] = []
        for ns in namespaces:
            remaining_nodes = (
                await self.session.execute(
                    select(func.count())
                    .select_from(Node)
                    .where(Node.namespace == ns)
                    .where(Node.deactivated_at.is_(None)),
                )
            ).scalar() or 0
            if remaining_nodes:
                results.append(
                    DeploymentResult(
                        name=ns,
                        deploy_type=DeploymentResult.Type.NAMESPACE,
                        status=DeploymentResult.Status.FAILED,
                        operation=DeploymentResult.Operation.DELETE,
                        message=(
                            f"Cannot delete namespace '{ns}' — {remaining_nodes} "
                            "node(s) remain (likely blocked by external references)."
                        ),
                    ),
                )
                continue

            ns_row = await get_node_namespace(
                session=self.session,
                namespace=ns,
                raise_if_not_exists=False,
            )
            if not ns_row:  # pragma: no cover
                continue
            try:
                await self.session.delete(ns_row)
                await self.session.flush()
                results.append(
                    DeploymentResult(
                        name=ns,
                        deploy_type=DeploymentResult.Type.NAMESPACE,
                        status=DeploymentResult.Status.SUCCESS,
                        operation=DeploymentResult.Operation.DELETE,
                        message=f"Namespace {ns} has been removed.",
                    ),
                )
            except Exception as exc:  # pragma: no cover
                logger.exception(exc)
                results.append(
                    DeploymentResult(
                        name=ns,
                        deploy_type=DeploymentResult.Type.NAMESPACE,
                        status=DeploymentResult.Status.FAILED,
                        operation=DeploymentResult.Operation.DELETE,
                        message=str(exc),
                    ),
                )
        return results

    def filter_nodes_to_deploy(
        self,
        existing_nodes_map: dict[str, NodeSpec],
    ):
        """Split the deployment's nodes into ones to process and ones to skip.

        Decides only whether to process a node, not how significant its change was
        -- `change_tier` decides that and `_deployed_version` turns it into a
        version. So `force` and the INVALID re-deploy below can re-process a node
        without that implying anything about what changed.

        Those re-deployed only for that retry are recorded in `_revalidation_only`
        and marked on their `DeploymentResult`.

        A cube whose own spec is unchanged is still processed when something
        upstream of it is changing, matching what `_propagate_update_downstream`
        does for a `PATCH`: the cube names the same metrics and dimensions, but
        they now resolve against new upstream revisions, so its materialized table
        was computed against a definition that no longer exists.
        """
        to_create: list[NodeSpec] = []
        to_update: list[NodeSpec] = []
        to_skip: list[NodeSpec] = []
        revalidation_only: set[str] = set()
        force = self.deployment_spec.force
        force_nodes = set(self.deployment_spec.force_nodes)
        unknown_force_nodes = force_nodes - {
            node_spec.rendered_name for node_spec in self.deployment_spec.nodes
        }
        if unknown_force_nodes:
            raise DJInvalidInputException(
                "`force_nodes` names nodes that are not in this deployment: "
                f"{', '.join(sorted(unknown_force_nodes))}",
            )
        for node_spec in self.deployment_spec.nodes:
            existing_spec = existing_nodes_map.get(node_spec.rendered_name)
            if not existing_spec:
                to_create.append(node_spec)
            else:
                if force or node_spec.rendered_name in force_nodes:
                    to_update.append(node_spec)
                    continue
                existing_spec.namespace = node_spec.namespace
                resolved_columns = None
                proposed_columns = None
                if isinstance(existing_spec, SourceSpec) and isinstance(
                    node_spec,
                    SourceSpec,
                ):
                    if not existing_spec.columns:
                        resolved_columns = node_spec.columns
                    if not node_spec.columns:
                        proposed_columns = existing_spec.columns
                changed_fields, reordered_fields = existing_spec.semantic_diff(
                    node_spec,
                    resolved_columns=resolved_columns,
                    other_resolved_columns=proposed_columns,
                )
                if changed_fields or reordered_fields:
                    to_update.append(node_spec)
                    continue
                # Re-deploy unchanged nodes that are stuck in INVALID state so
                # they get revalidated (e.g. after an upstream fix).
                existing_node = self.registry.nodes.get(node_spec.rendered_name)
                if (
                    existing_node
                    and existing_node.current
                    and existing_node.current.status == NodeStatus.INVALID
                ):
                    to_update.append(node_spec)
                    revalidation_only.add(node_spec.rendered_name)
                else:
                    to_skip.append(node_spec)

        self._revalidation_only = revalidation_only
        changed_names = {spec.rendered_name for spec in to_create + to_update}
        self._cubes_bumped_by_upstream = self._cubes_below_changed_nodes(
            to_skip,
            changed_names,
        )
        if self._cubes_bumped_by_upstream:
            to_update.extend(
                spec
                for spec in to_skip
                if spec.rendered_name in self._cubes_bumped_by_upstream
            )
            to_skip = [
                spec
                for spec in to_skip
                if spec.rendered_name not in self._cubes_bumped_by_upstream
            ]

        desired_node_names = {n.rendered_name for n in self.deployment_spec.nodes}
        to_delete = [
            existing
            for name, existing in existing_nodes_map.items()
            if name not in desired_node_names
        ]

        return to_create + to_update, to_skip, to_delete

    def _cubes_below_changed_nodes(
        self,
        candidates: list[NodeSpec],
        changed_names: set[str],
    ) -> dict[str, list[str]]:
        """Which unchanged cubes sit above a node this deploy is changing.

        Maps each such cube to the changed nodes above it, which is what
        `_inherited_change_tier` reads to give the cube a bump as significant as
        the change that caused it.

        The walk uses the parents already loaded with the namespace's nodes, so it
        costs no queries and no parsing. It is transitive: a transform three levels
        under a cube still reaches it, and no node between them has to have changed
        for that to count -- an unchanged metric over an edited transform serves
        different rows all the same.
        """
        parents = {
            name: [parent.name for parent in node.current.parents]
            for name, node in self.registry.nodes.items()
            if node.current
        }
        bumped: dict[str, list[str]] = {}
        for spec in candidates:
            if not isinstance(spec, CubeSpec):
                continue
            causes, seen = [], set()
            queue = list(parents.get(spec.rendered_name, []))
            while queue:
                ancestor = queue.pop()
                if ancestor in seen:
                    continue
                seen.add(ancestor)
                if ancestor in changed_names:
                    causes.append(ancestor)
                queue.extend(parents.get(ancestor, []))
            if causes:
                bumped[spec.rendered_name] = sorted(causes)
        return bumped

    def _inherited_change_tier(self, cube_name: str) -> ChangeTier:
        """The tier a cube inherits from the upstream changes that pulled it in.

        The most significant of them: over-rebuilding a cube costs compute, while
        under-rebuilding serves wrong numbers. An upstream that turned out not to
        change anything contributes nothing.
        """
        return max(
            (
                self._change_tiers.get(upstream, ChangeTier.NONE)
                for upstream in self._cubes_bumped_by_upstream.get(cube_name, [])
            ),
            default=ChangeTier.NONE,
        )

    def _guard_against_accidental_wipe(self, plan: "DeploymentPlan") -> None:
        """Refuse to wipe a populated namespace from a *fully empty* spec.

        A deployment that carries no content at all -- no nodes, hierarchies, or
        tags -- is the signature of an accidental empty push (e.g. a mistyped or
        empty ``directory`` that yielded nothing). Treating that as "delete
        everything" is a data-loss footgun, so it's refused unless the caller
        explicitly opts in with ``allow_empty``.

        A spec that carries *any* content (even just a hierarchy or a tag, as a
        ``sync-from-git`` push may) is an intentional diff and is never guarded --
        deleting nodes that are genuinely absent from a real spec is the expected
        sync behavior. Also fires on dry-run, so a preview surfaces the refusal
        instead of quietly listing deletions.

        Note: external pre-aggregations are protected transitively -- they hang
        off parent nodes, so a fully-empty spec that would deregister them also
        deletes those parents and is refused here. The case where a *content-ful*
        spec omits pre-aggs is handled in ``_reconcile_preaggregations``.
        """
        spec = self.deployment_spec
        if spec.allow_empty or spec.nodes or spec.hierarchies or spec.tags:
            # Opted in, or the spec carries content -> the deletions are a
            # genuine diff, not an accidental wipe.
            return
        if not plan.to_delete:
            return  # empty spec, nothing to delete -- harmless

        names = sorted(node.rendered_name for node in plan.to_delete)
        preview = ", ".join(names[:5]) + (", …" if len(names) > 5 else "")
        raise DJInvalidDeploymentConfig(
            message=(
                f"Refusing to deploy to namespace "
                f"`{self.deployment_spec.namespace}`: the deployment spec "
                f"contains no nodes, but this would soft-delete "
                f"{len(plan.to_delete)} existing node(s) ({preview}). This "
                f"usually means an empty or mistyped source directory. If you "
                f"really intend to remove all nodes, re-run with `allow_empty`."
            ),
        )

    async def check_external_deps(
        self,
        node_graph: dict[str, list[str]],
    ) -> tuple[set[str], list[SourceSpec], list[str]]:
        """
        Find any dependencies that are not in the deployment but are already in the system.
        If any dependencies are missing and auto_register_sources is enabled, attempt to
        register them. Otherwise return the missing nodes so the caller can mark affected
        nodes as INVALID rather than aborting the whole deployment.

        Returns:
            Tuple of (external_deps, auto_registered_sources, missing_nodes)
        """
        settings = get_settings()
        source_prefix = settings.source_node_namespace
        source_prefix_dot = f"{source_prefix}." if source_prefix else None

        # Dimension link targets are node names — track them separately so we can
        # apply stricter existence checks (no parent-node fallback).
        dim_link_dep_set: set[str] = {
            link.rendered_dimension_node
            for node in self.deployment_spec.nodes
            if isinstance(node, LinkableNodeSpec) and node.dimension_links
            for link in node.dimension_links
        }
        logger.info(
            "check_external_deps: %d dim link targets across all spec nodes: %s",
            len(dim_link_dep_set),
            sorted(dim_link_dep_set),
        )

        # Helper to check if a dependency is in the deployment, accounting for the
        # configured source namespace prefix (e.g. "source.catalog.schema.table").
        def is_in_deployment(dep: str) -> bool:
            if dep in node_graph:
                return True
            if source_prefix_dot and dep.startswith(source_prefix_dot):
                normalized = dep[len(source_prefix_dot) :]
                return normalized in node_graph
            return False

        sql_deps_not_in_deployment = {
            dep
            for deps in list(node_graph.values())
            for dep in deps
            if not is_in_deployment(dep)
        }
        dim_link_deps_not_in_deployment = {
            dep for dep in dim_link_dep_set if not is_in_deployment(dep)
        }
        logger.info(
            "check_external_deps: dim link deps not in deployment: %s",
            sorted(dim_link_deps_not_in_deployment),
        )
        deps_not_in_deployment = (
            sql_deps_not_in_deployment | dim_link_deps_not_in_deployment
        )

        if deps_not_in_deployment:
            logger.warning(
                "The following dependencies are not defined in the deployment: %s. "
                "They must pre-exist in the system before this deployment can succeed.",
                deps_not_in_deployment,
            )
            # Search for nodes with both original and normalized names
            names_to_search = list(deps_not_in_deployment)
            for dep in deps_not_in_deployment:
                if source_prefix_dot and dep.startswith(source_prefix_dot):
                    normalized = dep[len(source_prefix_dot) :]
                    if normalized not in names_to_search:
                        names_to_search.append(normalized)

            external_node_deps = await Node.get_by_names(
                self.session,
                names_to_search,
            )
            found_dep_names = {node.name for node in external_node_deps}
            logger.info(
                "check_external_deps: DB lookup for %d names → found %d: %s",
                len(names_to_search),
                len(found_dep_names),
                sorted(found_dep_names),
            )
            missing_nodes = []
            deployment_node_names = set(node_graph.keys())
            for dep in deps_not_in_deployment:
                is_dim_link = dep in dim_link_dep_set
                # Normalize by stripping the configured source namespace prefix if present
                normalized_dep = dep
                if source_prefix_dot and dep.startswith(source_prefix_dot):
                    normalized_dep = dep[len(source_prefix_dot) :]

                # Check against both original and normalized names
                if dep in found_dep_names or normalized_dep in found_dep_names:
                    continue

                # For SQL deps only: allow a `node.column` reference to pass if the
                # parent node exists.  Dimension link targets are full node names, so
                # this parent-node shortcut must NOT apply to them (it would mask typos).
                if not is_dim_link:
                    parent = normalized_dep.rsplit(SEPARATOR, 1)[0]
                    if SEPARATOR in parent and parent in found_dep_names:
                        continue

                # Check if this is a namespace prefix (some found node starts with dep.)
                # This happens when rsplit of a metric gives its namespace
                if (
                    dep == self.deployment_spec.namespace
                    or normalized_dep == self.deployment_spec.namespace
                    or any(
                        name.startswith(dep + SEPARATOR)
                        or name.startswith(normalized_dep + SEPARATOR)
                        for name in found_dep_names | deployment_node_names
                    )
                ):
                    continue  # pragma: no cover
                logger.warning(
                    "check_external_deps: dep %r NOT found — is_dim_link=%s → will mark INVALID",
                    dep,
                    is_dim_link,
                )
                missing_nodes.append(dep)

            if missing_nodes:
                # Try to auto-register missing sources
                auto_registered = await self._auto_register_sources(missing_nodes)

                if self.errors:
                    raise DJInvalidDeploymentConfig(
                        message="Failed to auto-register sources",
                        errors=self.errors,
                        warnings=self.warnings,
                    )

                if auto_registered:
                    # Successfully auto-registered, return them so caller can rebuild graph
                    return deps_not_in_deployment, auto_registered, []

                # Could not auto-register — return missing nodes so the caller can mark
                # affected nodes INVALID rather than aborting the whole deployment.
                logger.warning(
                    "The following dependencies are not in the deployment and do not"
                    " pre-exist in the system: %s — affected nodes will be marked INVALID",
                    missing_nodes,
                )
                return deps_not_in_deployment, [], missing_nodes

            logger.info(
                "All %d external dependencies pre-exist in the system",
                len(external_node_deps),
            )
        return deps_not_in_deployment, [], []

    def _mark_missing_dep_nodes_invalid(
        self,
        to_deploy: list,
        node_graph: dict[str, list[str]],
        missing_nodes: list[str],
    ) -> tuple[list, list[DeploymentResult]]:
        """Remove stale SKIPPED results for nodes with missing deps.

        Nodes that reference a missing dep (SQL or dimension link) will fail
        validation naturally in bulk_validate_node_data and be deployed to the DB
        as INVALID.  Keeping them in to_deploy ensures they appear as BFS roots in
        _compute_downstream_impact, so their downstream nodes are correctly shown as
        impacted and marked INVALID on wet runs.

        This method only clears any pre-added SKIPPED results so the actual
        deployment result (CREATE/UPDATE + INVALID) doesn't appear twice.
        """
        missing_set = set(missing_nodes)
        logger.info(
            "_mark_missing_dep_nodes_invalid: missing_set=%s, checking %d spec nodes",
            sorted(missing_set),
            len(self.deployment_spec.nodes),
        )
        affected_names: set[str] = set()

        for node_spec in self.deployment_spec.nodes:
            name = node_spec.rendered_name
            sql_deps = set(node_graph.get(name, []))
            link_deps = {
                link.rendered_dimension_node
                for link in getattr(node_spec, "dimension_links", None) or []
            }
            blocking = (sql_deps | link_deps) & missing_set
            if link_deps:
                logger.info(
                    "_mark_missing_dep_nodes_invalid: node %r link_deps=%s blocking=%s",
                    name,
                    sorted(link_deps),
                    sorted(blocking),
                )
            if blocking:
                affected_names.add(name)

        # Remove stale SKIPPED results so the deployment result isn't duplicated.
        self.deployed_results = [
            r for r in self.deployed_results if r.name not in affected_names
        ]

        return to_deploy, []

    @cached_property
    def _deployment_link_roles(self) -> dict[str, set[tuple[str, str | None]]]:
        """
        Map each linkable node to the (dimension node, role) pairs its links
        declare in this deployment.
        """
        roles: dict[str, set[tuple[str, str | None]]] = {}
        for node_spec in self.deployment_spec.nodes:
            if isinstance(node_spec, LinkableNodeSpec):
                for link in node_spec.dimension_links:
                    roles.setdefault(node_spec.rendered_name, set()).add(
                        (link.rendered_dimension_node, link.role),
                    )
        return roles

    @cached_property
    def _deployment_links(self) -> dict[str, list]:
        """Map each linkable node to the link specs it declares."""
        return {
            node_spec.rendered_name: list(node_spec.dimension_links)
            for node_spec in self.deployment_spec.nodes
            if isinstance(node_spec, LinkableNodeSpec) and node_spec.dimension_links
        }

    def _deployment_link_targets(self) -> dict[str, set[str]]:
        """Map each linkable node to the dimension nodes it links to, across the
        whole deployment (rendered names, to match node_graph).

        Links deploy only after every node level, so per-level validation can't
        see links on nodes in other levels via the committed graph. The
        cross-fact check uses this to avoid a false negative when base metrics
        share a dimension only through links this deployment will create.
        """
        targets: dict[str, set[str]] = {}
        for node_spec in self.deployment_spec.nodes:
            if isinstance(node_spec, LinkableNodeSpec) and node_spec.dimension_links:
                for link in node_spec.dimension_links:
                    targets.setdefault(node_spec.rendered_name, set()).add(
                        link.rendered_dimension_node,
                    )
        return targets

    async def bulk_deploy_nodes_in_level(
        self,
        node_specs: list[NodeSpec],
        node_graph: dict[str, list[str]],
        dependency_nodes: dict[str, Node] | None = None,
    ) -> tuple[list[DeploymentResult], dict[str, Node]]:
        """
        Bulk deploy a list of nodes in a single transaction.
        For these nodes, we know that:
        1. They do not have any dependencies on each other
        2. They are either new or have changes compared to existing nodes
        """
        start = time.perf_counter()
        logger.info("Starting bulk deployment of %d nodes", len(node_specs))
        timer = self._timer
        is_copy = all(s._skip_validation for s in node_specs)

        if dependency_nodes is None:
            with timer.phase("    nodes: load dependencies (once)"):
                dependency_nodes = await self.get_dependencies(
                    node_graph,
                    skip_type_reparsing=is_copy,
                )

        with timer.phase("    nodes: validate") as p:
            validation_results = await bulk_validate_node_data(
                node_specs,
                node_graph,
                self.session,
                dependency_nodes=dependency_nodes,
                deployment_namespace=self.deployment_spec.namespace,
                deployment_link_targets=self._deployment_link_targets(),
                deployment_link_roles=self._deployment_link_roles,
                deployment_links=self._deployment_links,
            )
            p.append(f"{len(validation_results)} results")
        self._capture_proposed_inferred_columns(validation_results)

        with timer.phase("    nodes: create ORM objects") as p:
            (
                nodes,
                revisions,
                deployment_results,
            ) = await self.create_nodes_from_validation(
                validation_results,
                dependency_nodes,
                node_graph,
            )
            p.append(f"{len(nodes)} nodes")

        # Check for duplicates
        node_keys = [(n.name, n.namespace) for n in nodes]
        if len(node_keys) != len(set(node_keys)):
            duplicates = [  # pragma: no cover
                k[0] for k, v in Counter(node_keys).items() if v > 1
            ]
            raise DJInvalidDeploymentConfig(  # pragma: no cover
                message=f"Duplicate nodes in deployment spec: {', '.join(duplicates)}",
            )

        with timer.phase("    nodes: DB flush") as p:
            # Name order, so overlapping dry runs, which share locks, insert alike.
            self.session.add_all(sorted(nodes, key=lambda n: n.name))
            self.session.add_all(sorted(revisions, key=lambda r: r.name))
            await self.session.flush()
            p.append(f"{len(nodes)} nodes + {len(revisions)} revisions")

        # Refresh dimension_links so the collection stays in sync after flush.
        for revision in revisions:
            await self.session.refresh(revision, ["dimension_links"])

        # Wire node.current directly from the just-flushed revisions — avoids a
        # SELECT + N refresh round-trips.  All attributes we need (columns, catalog,
        # status, parents) are already set on the in-session objects.
        for node_obj, revision in zip(nodes, revisions):
            node_obj.current = revision

        # Parse string column types into proper ColumnType objects so that
        # downstream impact propagation / type inference works correctly.
        # Without this, in-memory columns carry raw strings like 'bigint'
        # that haven't round-tripped through ColumnTypeDecorator.
        from datajunction_server.sql.parsing.backends.antlr4 import parse_rule

        for revision in revisions:
            for col in revision.columns:
                if isinstance(col.type, str):  # pragma: no cover
                    try:
                        col.type = parse_rule(col.type, "dataType")
                    except Exception:
                        pass

        all_nodes = {node_obj.name: node_obj for node_obj in nodes}

        logger.info(
            f"Deployed {len(nodes)} nodes in bulk in {time.perf_counter() - start:.2f}s",
        )
        return deployment_results, all_nodes

    def _capture_proposed_inferred_columns(
        self,
        validation_results: list[NodeValidationResult],
    ) -> None:
        self._proposed_inferred_columns.update(
            {
                result.spec.rendered_name: result.inferred_columns
                for result in validation_results
            },
        )

    async def get_dependencies(
        self,
        node_graph: dict[str, list[str]],
        skip_type_reparsing: bool = False,
    ) -> dict[str, Node]:
        all_required_nodes = node_graph.keys() | {
            dep for deps in node_graph.values() for dep in deps
        }
        # Serve nodes already in the registry without a DB round-trip.
        # Nodes from previous topological levels and preloaded external deps are
        # already there; only names missing from the registry hit the database.
        dependency_nodes: dict[str, Node] = {}
        missing_names: list[str] = []
        for name in all_required_nodes:
            if name in self.registry.nodes:
                dependency_nodes[name] = self.registry.nodes[name]
            else:
                missing_names.append(name)
        if missing_names:
            db_nodes = await Node.get_by_names(self.session, missing_names)
            dependency_nodes.update({n.name: n for n in db_nodes})
        if not skip_type_reparsing:
            for dep_node in dependency_nodes.values():
                if dep_node.current and dep_node.current.columns:  # pragma: no cover
                    for column in dep_node.current.columns:
                        if isinstance(column.type, str):
                            try:
                                from datajunction_server.sql.parsing.backends.antlr4 import (
                                    parse_rule,
                                )

                                column.type = parse_rule(column.type, "dataType")
                            except Exception:  # pragma: no cover
                                pass  # pragma: no cover
        return dependency_nodes

    async def create_nodes_from_validation(
        self,
        validation_results: list[NodeValidationResult],
        dependency_nodes: dict[str, Node],
        node_graph: dict[str, list[str]],
    ) -> tuple[list[Node], list[NodeRevision], list[DeploymentResult]]:
        if not self.dry_run:
            require_valid_published_nodes(validation_results)
        nodes, revisions = [], []
        deployment_results = []
        await self._lock_versions(
            [
                node
                for result in validation_results
                if (node := self.registry.nodes.get(result.spec.rendered_name))
            ],
        )
        # Use no_autoflush to prevent premature flushing mid-loop (columns without
        # node_revision_id, nodes without IDs). The caller (bulk_deploy_nodes_in_level)
        # does a single session.flush() after collecting all objects.
        with self.session.no_autoflush:
            for result in validation_results:
                if result.status == NodeStatus.INVALID:
                    logger.warning(
                        "Deploying node %s with INVALID status: %s",
                        result.spec.rendered_name,
                        "; ".join(e.message for e in result.errors),
                    )
                (
                    deployment_result,
                    new_node,
                    new_revision,
                ) = await self._process_valid_node_deploy(
                    result,
                    dependency_nodes,
                    node_graph,
                )
                deployment_results.append(deployment_result)
                nodes.append(new_node)
                revisions.append(new_revision)
        return nodes, revisions, deployment_results

    def _fallback_catalog(self) -> Catalog | None:
        """Return the deployment's configured default catalog, if any.

        Priority: deployment spec default_catalog > server default_catalog_name.
        Used when catalog can't be derived from parent nodes (e.g., invalid nodes
        whose parents are unresolvable). Callers should further fall back to the
        virtual catalog when this returns None.
        """
        if self.deployment_spec.default_catalog:
            return self.registry.catalogs.get(self.deployment_spec.default_catalog)
        settings = get_settings()
        if settings.seed_setup.default_catalog_name:
            return self.registry.catalogs.get(settings.seed_setup.default_catalog_name)
        return None

    def _infer_cube_catalog(
        self,
        cube_spec: "CubeSpec",
        existing: Node | None,
    ) -> Catalog | None:
        """Infer the catalog for a cube from its metrics (same logic as valid cube deployment).

        deployment_spec.default_catalog takes priority so an explicitly configured catalog
        wins even when metric nodes were previously deployed with the wrong catalog.
        Falls back to the first metric's catalog, then the existing node's catalog.
        """
        if fallback := self._fallback_catalog():
            return fallback
        for metric_name in cube_spec.rendered_metrics:
            metric_node = self.registry.nodes.get(metric_name)
            if metric_node and metric_node.current and metric_node.current.catalog:
                return metric_node.current.catalog
        if existing and existing.current and existing.current.catalog:
            return existing.current.catalog
        return None

    async def _process_valid_node_deploy(
        self,
        result: NodeValidationResult,
        dependency_nodes: dict[str, Node],
        node_graph: dict[str, list[str]],
    ) -> tuple[DeploymentResult, Node, NodeRevision]:
        existing = self.registry.nodes.get(result.spec.rendered_name)  # is not None
        operation = (
            DeploymentResult.Operation.UPDATE
            if existing
            else DeploymentResult.Operation.CREATE
        )
        changelog, changed_fields, change_tier = await self._generate_changelog(result)
        # Read back by `_inherited_change_tier` when the cubes above this node are
        # deployed, which happens after every non-cube node.
        self._change_tiers[result.spec.rendered_name] = change_tier
        new_node = self._create_or_update_node(result.spec, existing, change_tier)
        new_revision = await self._create_node_revision(
            new_node,
            result,
            dependency_nodes,
            node_graph,
        )
        self.session.add(new_node)
        self.session.add(new_revision)

        # Track history for create/update operations
        activity_type = ActivityType.UPDATE if existing else ActivityType.CREATE
        self.session.add(
            History(
                entity_type=EntityType.NODE,
                entity_name=result.spec.rendered_name,
                node=result.spec.rendered_name,
                activity_type=activity_type,
                details={
                    "version": new_node.current_version,
                    "deployment_id": self.deployment_id,
                },
                user=self._history_user,
            ),
        )

        invalid_note = (
            "\n[invalid] " + "; ".join(e.message for e in result.errors)
            if result.status == NodeStatus.INVALID
            else ""
        )
        deployment_result = DeploymentResult(
            name=result.spec.rendered_name,
            deploy_type=DeploymentResult.Type.NODE,
            status=DeploymentResult.Status.INVALID
            if result.status == NodeStatus.INVALID
            else DeploymentResult.Status.SUCCESS,
            operation=operation,
            message=f"{operation.value.title()}d {new_node.type} ({new_node.current_version})"
            + ("\n".join([""] + changelog))
            + invalid_note,
            changed_fields=changed_fields,
            change_tier=change_tier_name(
                change_tier if existing else ChangeTier.MAJOR,
            ),
            semantic_fingerprint=self._proposed_semantic_fingerprints.get(
                result.spec.rendered_name,
            ),
            revalidation_only=result.spec.rendered_name in self._revalidation_only,
        )
        return deployment_result, new_node, new_revision

    async def _generate_changelog(
        self,
        result: NodeValidationResult,
    ) -> tuple[list[str], list[str], ChangeTier]:
        """Generate changelog entries for a node update.

        Returns (changelog_lines, changed_fields, change_tier) where changelog_lines
        are human-readable strings for the deployment message, changed_fields are the
        raw field names (for structured display in the dry-run impact response), and
        change_tier says how significant the change is, i.e. what kind of version
        bump it earns. The tier is computed here because this is where the full set
        of changed fields is already known -- the same classification the PATCH path
        uses, so the two paths cannot drift apart.
        """
        changelog: list[str] = []
        changed_fields: list[str] = []

        # No changes if the node is new
        existing = self.registry.nodes.get(result.spec.rendered_name)
        if not existing:
            return changelog, changed_fields, ChangeTier.NONE

        # Track changes to node columns
        old_revision = existing.current if existing else None
        existing_columns_map = {
            (
                col.cube_element_name
                if old_revision and old_revision.type == NodeType.CUBE
                else col.name
            ): col
            for col in (old_revision.columns if old_revision else [])
        }
        changed_count = [
            column_changed(new_col, existing_columns_map.get(new_col.name))
            for new_col in result.inferred_columns
        ]
        if sum(changed_count) > 0:
            changelog.append(
                f"└─ Set properties for {sum(changed_count)} columns",
            )

        # Classify changes from the same normalized values used by fingerprints.
        existing_node_spec = await existing.to_spec(self.session)
        # to_spec() never sets namespace; semantic_diff() needs it to render ${prefix}.
        existing_node_spec.namespace = result.spec.namespace
        existing_columns: list[ColumnSpec] | None = None
        proposed_columns: list[ColumnSpec] | None = result.inferred_columns
        if isinstance(existing_node_spec, SourceSpec) and isinstance(
            result.spec,
            SourceSpec,
        ):
            if not existing_node_spec.columns:
                existing_columns = proposed_columns
            if not proposed_columns:
                proposed_columns = existing_node_spec.columns
        changed_fields, reordered_fields = existing_node_spec.semantic_diff(
            result.spec,
            resolved_columns=existing_columns,
            other_resolved_columns=proposed_columns,
        )

        # Keep detailed column notes for the human-readable changelog.
        from datajunction_server.models.deployment import LinkableNodeSpec as LNS

        if (
            "columns" in changed_fields
            and isinstance(result.spec, LNS)
            and isinstance(existing_node_spec, LNS)
        ):
            col_change_notes = _diff_column_metadata(
                result.spec.rendered_spec().columns,
                existing_node_spec.columns,
            )
            for note in col_change_notes:
                changelog.append(f"└─ {note}")

        if changed_fields:
            changelog.append("└─ Updated " + ", ".join(changed_fields))

        if reordered_fields:
            changelog.append("└─ Reordered " + ", ".join(reordered_fields))

        # If the node has dimension links and is being updated (even if link specs
        # didn't change), the links will be re-deployed — note this in the message.
        if (
            not changed_fields
            and isinstance(result.spec, LinkableNodeSpec)
            and result.spec.dimension_links
        ):
            changelog.append("└─ Updated dimension_links")

        change_tier = type(result.spec).change_tier(changed_fields, reordered_fields)
        return changelog, changed_fields, change_tier

    @staticmethod
    def _deployed_version(current_version: str, change_tier: ChangeTier) -> str:
        """The version an updated node's new revision should carry.

        Floored at MINOR because the deployment path always writes a new revision
        for a node it processes, and (node_id, version) is unique, so the revision
        needs a version of its own. A node re-processed without having changed --
        a forced re-deploy, or one stuck in INVALID being revalidated -- therefore
        earns a minor version rather than none. The PATCH path calls `bump_version`
        unfloored, since there a NONE tier can write nothing at all.
        """
        return bump_version(current_version, max(change_tier, ChangeTier.MINOR))

    async def _lock_versions(self, existing: list[Node]) -> None:
        """Refresh each node's `current_version` from committed state, under a lock.

        A deployment plans against a snapshot, so one that commits in between can
        take the versions this one planned and the revision insert then fails on
        `uq_noderevision_version`. Holding the row locks means a concurrent writer
        has either already committed, or waits behind this deployment.

        We take the highest of `current_version` and the node's revisions, so a
        node whose `current_version` lags its revisions still earns one of its own.
        `_version_key` does the comparing: as strings, v10.0 sorts below v9.0.
        """
        node_ids = [node.id for node in existing]
        if not node_ids or self.dry_run:
            return
        # no_autoflush: the caller is mid-build on revisions whose columns have no
        # node_revision_id yet, and a query would otherwise flush them.
        with self.session.no_autoflush:
            highest = dict(
                (
                    await self.session.execute(
                        select(Node.id, Node.current_version)
                        .where(Node.id.in_(node_ids))
                        .order_by(Node.id)  # a stable lock order between deploys
                        .with_for_update(),
                    )
                ).all(),
            )
            revisions = (
                await self.session.execute(
                    select(NodeRevision.node_id, NodeRevision.version).where(
                        NodeRevision.node_id.in_(node_ids),
                    ),
                )
            ).all()
        for node_id, version in revisions:
            # A node deleted between planning and the lock has no row to raise,
            # though its revisions can still come back from the query above.
            locked = highest.get(node_id)
            if locked is not None and _version_key(version) > _version_key(locked):
                highest[node_id] = version
        for node in existing:
            node.current_version = highest.get(node.id, node.current_version)

    def _create_or_update_node(
        self,
        node_spec: NodeSpec,
        existing: Node | None,
        change_tier: ChangeTier,
    ) -> Node:
        """Create or update a Node object based on the spec and existing node.

        `change_tier` drives the version bump on an update, via `_deployed_version`:
        a metadata-only edit earns a minor version rather than a major one.
        """
        new_node = (
            Node(
                name=node_spec.rendered_name,
                type=node_spec.node_type,
                display_name=node_spec.display_name,
                namespace=".".join(node_spec.rendered_name.split(".")[:-1]),
                current_version=(
                    str(DEFAULT_DRAFT_VERSION)
                    if node_spec.mode == NodeMode.DRAFT
                    else str(DEFAULT_PUBLISHED_VERSION)
                ),
                tags=[self.registry.tags[tag_name] for tag_name in node_spec.tags],
                created_by_id=self.context.current_user.id,
                owners=[
                    self.registry.owners[owner_name]
                    for owner_name in node_spec.owners
                    if owner_name in self.registry.owners
                ],
            )
            if not existing
            else existing
        )
        if existing:
            new_node.current_version = self._deployed_version(
                new_node.current_version,
                change_tier,
            )
            new_node.display_name = node_spec.display_name
            new_node.owners = [
                self.registry.owners[owner_name]
                for owner_name in node_spec.owners
                if owner_name in self.registry.owners
            ]
        if set(node_spec.tags) != {tag.name for tag in new_node.tags}:
            tags = [self.registry.tags.get(tag) for tag in node_spec.tags]
            new_node.tags = tags  # type: ignore
        return new_node

    @staticmethod
    def _classify_parents(
        spec: NodeSpec,
        dep_names: list[str],
        dependency_nodes: dict[str, Node],
    ) -> tuple[list[Node], list[str]]:
        """Split a spec's dependency names into resolved parents and missing names.

        Thin wrapper around the shared utils.classify_parents helper — derives
        the is_derived_metric flag from the spec so callers don't have to.
        """
        is_derived_metric = (
            spec.node_type == NodeType.METRIC
            and spec.query_ast is not None
            and spec.query_ast.select.from_ is None
        )
        return classify_parents(is_derived_metric, dep_names, dependency_nodes)

    async def _create_node_revision(
        self,
        new_node: Node,
        result: NodeValidationResult,
        dependency_nodes: dict[str, Node],
        node_graph: dict[str, list[str]],
    ):
        """Create node revision with inferred columns and dependencies"""
        existing = self.registry.nodes.get(result.spec.rendered_name)
        old_node_revision = existing.current if existing else None
        parents, missing_parent_names = self._classify_parents(
            result.spec,
            node_graph.get(result.spec.rendered_name, []),
            dependency_nodes,
        )
        if result.spec.node_type != NodeType.SOURCE:
            # Pick the first parent with a non-virtual catalog to assign as the
            # catalog inherited from source parents.
            virtual_catalog_name = get_settings().seed_setup.virtual_catalog_name
            parent_catalog = next(
                (
                    p.current.catalog  # type: ignore
                    for p in parents
                    if p
                    and p.current
                    and p.current.catalog  # type: ignore
                    and p.current.catalog.name != virtual_catalog_name  # type: ignore
                ),
                None,
            )
            # _fallback_catalog() (from deployment_spec.default_catalog) takes priority
            # over parent_catalog so that an explicitly configured catalog wins even when
            # parents were previously deployed with the wrong (e.g. virtual) catalog.
            catalog = (
                self._fallback_catalog()
                or parent_catalog
                or await Catalog.get_virtual_catalog(  # pragma: no cover
                    self.session,
                )
            )
        else:
            catalog = self.registry.catalogs.get(result.spec.catalog)

        new_revision = NodeRevision(
            name=result.spec.rendered_name,
            display_name=result.spec.display_name,
            type=result.spec.node_type,
            description=result.spec.description,
            mode=result.spec.mode,
            version=new_node.current_version,
            node=new_node,
            catalog=catalog,
            status=result.status,
            parents=parents,
            missing_parents=[MissingParent(name=n) for n in missing_parent_names],
            created_by_id=self.context.current_user.id,
            custom_metadata=result.spec.custom_metadata,
            # Initialize to empty so _deploy_links can append without triggering a
            # lazy load on the in-session revision (which would cause MissingGreenlet).
            dimension_links=[],
        )
        new_revision.version = new_node.current_version

        if isinstance(result.spec, LinkableNodeSpec) and old_node_revision:
            for link in old_node_revision.dimension_links:
                new_revision.dimension_links.append(
                    DimensionLink(
                        node_revision=new_revision,
                        dimension_id=link.dimension_id,
                        dimension=link.dimension,
                        join_sql=link.join_sql,
                        join_type=link.join_type,
                        join_cardinality=link.join_cardinality,
                        materialization_conf=link.materialization_conf,
                        role=link.role,
                        default_value=link.default_value,
                        default_values=link.default_values,
                        spark_hints=link.spark_hints,
                    ),
                )
        pk_columns = (
            result.spec.primary_key if isinstance(result.spec, LinkableNodeSpec) else []
        )

        if result.spec.node_type in (
            NodeType.TRANSFORM,
            NodeType.DIMENSION,
            NodeType.METRIC,
        ):
            new_revision.query = result.spec.rendered_query
            # Merge user-specified column metadata (display_name, description, attributes)
            # from the spec onto the inferred columns.  Inferred columns carry the type;
            # spec columns carry user intent.
            spec_col_map: dict[str, ColumnSpec] = {
                c.name: c for c in (result.spec.columns or [])
            }
            merged_cols: list[ColumnSpec] = []
            for idx, inferred in enumerate(result.inferred_columns):
                spec_col = spec_col_map.get(inferred.name)
                if spec_col:
                    merged = inferred.model_copy(
                        update={
                            "display_name": spec_col.display_name
                            if spec_col.display_name is not None
                            else inferred.display_name,
                            "description": spec_col.description
                            if spec_col.description is not None
                            else inferred.description,
                            "attributes": spec_col.attributes
                            if spec_col.attributes
                            else inferred.attributes,
                            "unit": spec_col.unit
                            if spec_col.unit is not None
                            else inferred.unit,
                            "order": spec_col.order
                            if spec_col.order is not None
                            else (
                                inferred.order if inferred.order is not None else idx
                            ),
                        },
                    )
                else:
                    merged = inferred
                merged_cols.append(merged)
            new_revision.columns = [
                self._create_column_from_spec(
                    col,
                    pk_columns,
                    order=col.order if col.order is not None else idx,
                )
                for idx, col in enumerate(merged_cols)
            ]

        if result.spec.node_type == NodeType.SOURCE:
            source_spec = cast(SourceSpec, result.spec)
            catalog, schema, table = (
                source_spec.catalog,
                source_spec.schema_,
                source_spec.table,
            )
            new_revision.schema_ = schema
            new_revision.table = table
            source_columns = source_spec.columns
            if not source_columns and new_node.current:
                source_columns = [
                    column.to_spec() for column in new_node.current.columns
                ]
            new_revision.columns = [
                self._create_column_from_spec(
                    col,
                    pk_columns,
                    order=col.order if col.order is not None else idx,
                )
                for idx, col in enumerate(source_columns or [])
            ]

        if result.spec.node_type == NodeType.METRIC:
            metric_spec = cast(MetricSpec, result.spec)
            output_col: Column | None = None
            if new_revision.columns:  # pragma: no branch
                col: Column = new_revision.columns[0]
                col.display_name = new_revision.display_name
                # Bridge legacy metric_metadata.unit and structured
                # columns[0].unit so users on either input shape end up
                # with both fields populated where expressible. See
                # `_resolve_metric_unit` for the precedence rules.
                col.unit = self._resolve_metric_unit(metric_spec, col.unit)
                output_col = col

            legacy_unit = self._derive_legacy_unit_for_storage(
                metric_spec,
                output_col,
            )
            if (
                legacy_unit
                or metric_spec.direction
                or metric_spec.significant_digits
                or metric_spec.max_decimal_exponent
                or metric_spec.min_decimal_exponent
            ):
                new_revision.metric_metadata = MetricMetadata(
                    unit=legacy_unit,
                    direction=metric_spec.direction,
                    significant_digits=metric_spec.significant_digits,
                    max_decimal_exponent=metric_spec.max_decimal_exponent,
                    min_decimal_exponent=metric_spec.min_decimal_exponent,
                )

            # Bind required dimensions. A required dim is either a bare column on a
            # parent, or a fully-qualified `node.column` path pointing at a node
            # elsewhere on the graph (e.g. a dimension linked to a parent). Resolve
            # both against the accumulated in-flight node map (dependency_nodes) —
            # the same context validation uses. `${prefix}` is rendered to the target
            # namespace so cross-namespace deploys bind to the right node.
            #
            # The referenced dim node is guaranteed to already be in dependency_nodes
            # because the deploy-ordering graph adds it as an ordering dependency, so
            # it deploys in an earlier topological level than this metric.
            if metric_spec.required_dimensions:
                parent_columns = [
                    col
                    for parent in new_revision.parents
                    if parent.current
                    for col in parent.current.columns
                ]
                parent_dimension_links, pending_link_roles = await parent_link_inputs(
                    self.session,
                    new_revision.parents,
                    self._deployment_link_roles,
                )
                _, resolved_required_dims = _resolve_required_dimensions(
                    metric_spec.rendered_required_dimensions,
                    parent_columns,
                    dependency_nodes,
                    parent_dimension_links,
                    pending_link_roles,
                )
                new_revision.required_dimensions = resolved_required_dims
            new_revision.reaggregate = dump_reaggregate_spec(
                metric_spec.rendered_reaggregate,
            )
            new_revision.fixed_grain = metric_spec.rendered_fixed_grain
            new_revision.required_filters = dump_filter_requirements(
                metric_spec.rendered_required_filters,
            )
            new_revision.recommended_filters = dump_filter_requirements(
                metric_spec.rendered_recommended_filters,
            )
        return new_revision

    def _resolve_metric_unit(
        self,
        metric_spec: MetricSpec,
        column_unit: "AtomicUnit | CompoundUnit | dict | None",
    ) -> "AtomicUnit | CompoundUnit | None":
        """
        Compute the canonical structured unit for a metric's output column,
        reconciling the three possible input surfaces. Pure: returns the
        value the caller should assign to `column.unit`; no mutation.

        Input surfaces (highest priority first):
          1. `metric_spec.unit_structured` — top-level structured `unit:`
             at the metric spec level. Authored shape for the new model.
          2. `column_unit` — structured value set via the explicit
             `columns[<output>].unit` form. Supported for uniformity with
             non-metric nodes, but unusual on metrics (where the column
             name is auto-derived).
          3. `metric_spec.unit_enum` — legacy flat-string `unit: dollar`
             form. Translated via the legacy → structured table.

        Conflict handling: if (1) is set together with (2) or (3) and the
        values disagree, a warning is logged naming the node.

        Accepts dict for `column_unit` (in-memory test paths assign dicts
        directly) and normalizes to Unit internally; returns Unit or None.
        """
        legacy = metric_spec.unit_enum
        spec_structured: AtomicUnit | CompoundUnit | None = metric_spec.unit_structured
        # column.unit may arrive as Unit (typed via the SQLAlchemy decorator)
        # or as a raw dict (test fixtures, fresh in-memory writes); normalize
        # to a Unit for direct equality comparisons.
        if isinstance(column_unit, dict):
            column_structured = _get_unit_adapter().validate_python(column_unit)
        else:
            column_structured = column_unit

        # (1) Metric-level structured input wins absolutely.
        if spec_structured is not None:
            if column_structured is not None and column_structured != spec_structured:
                logger.warning(
                    "Metric %s sets a structured unit at both the metric "
                    "spec level (%r) and on columns[].unit (%r); the "
                    "metric-level value wins. Remove one to silence this.",
                    metric_spec.rendered_name,
                    spec_structured,
                    column_structured,
                )
            if legacy is not None and legacy != MetricUnit.UNKNOWN:
                logger.warning(
                    "Metric %s sets both a structured unit (%r) and the "
                    "legacy unit_enum (%s); structured value wins.",
                    metric_spec.rendered_name,
                    spec_structured,
                    legacy.name,
                )
            return spec_structured

        # (2) columns[].unit fallback.
        if column_structured is not None:
            if legacy is not None and legacy != MetricUnit.UNKNOWN:
                logger.warning(
                    "Metric %s sets both metric_metadata.unit (%s) and "
                    "columns[].unit (%r); structured value wins.",
                    metric_spec.rendered_name,
                    legacy.name,
                    column_structured,
                )
            return column_structured

        # (3) Legacy translation.
        return legacy_unit_to_structured(legacy)

    def _derive_legacy_unit_for_storage(
        self,
        metric_spec: MetricSpec,
        output_col: Column | None,
    ) -> MetricUnit | None:
        """
        Compute the value to write to the legacy `metricmetadata.unit` DB
        column given the canonical structured `output_col.unit`. Dual-writing
        the legacy column keeps it in sync with `column.unit` so:
          - API consumers reading `metric_metadata.unit` keep seeing values.
          - A code rollback to a release that reads only the legacy column
            still finds the right data for everything the enum can express.

        Returns None when the structured value has no legacy equivalent
        (non-USD currencies, compound units, data sizes, count with code) —
        the caller writes NULL to `metricmetadata.unit` in that case.
        """
        structured = output_col.unit if output_col is not None else None
        if structured is not None:
            return structured_to_legacy_unit(structured)
        # No structured unit — fall back to whatever the legacy spec field
        # had (typically None at this point because the caller will have
        # already assigned the resolved column.unit from _resolve_metric_unit).
        return metric_spec.unit_enum

    def _create_column_from_spec(
        self,
        col: ColumnSpec,
        pk_columns: list[str],
        order: int = 0,
    ) -> Column:
        return Column(
            name=col.name,
            type=col.type,
            display_name=col.display_name,
            description=col.description,
            order=order,
            unit=col.unit,
            attributes=[
                ColumnAttribute(
                    attribute_type=self.registry.attributes.get(attr),
                )
                for attr in set(
                    list(
                        col.attributes
                        + (["primary_key"] if col.name in pk_columns else []),
                    ),
                )
                if attr in self.registry.attributes
            ],
            partition=Partition(
                type_=col.partition.type,
                format=col.partition.format,
                granularity=col.partition.granularity,
            )
            if col.partition
            else None,
        )

    async def create_or_update_dimension_join_link(
        self,
        node_revision: NodeRevision,
        dimension_node: Node,
        link_input: JoinLinkInput,
        join_type: JoinType,
    ) -> tuple[DimensionLink, ActivityType]:
        """
        Create or update a dimension link on a node revision.
        """
        # Find an existing dimension link. Use (dimension, role, join_sql) for an
        # exact match first — this correctly handles multiple links to the same
        # dimension with different join clauses (e.g., two date links with no role).
        # Fall back to (dimension, role) only when no exact match exists.
        candidates = [
            link  # type: ignore
            for link in node_revision.dimension_links  # type: ignore
            if link.dimension.name == dimension_node.name
            and link.role == link_input.role  # type: ignore
        ]
        activity_type = ActivityType.CREATE

        # Try exact match first (all fields identical → REFRESH/noop)
        exact_match = [
            link
            for link in candidates
            if link.join_sql == link_input.join_on
            and link.join_type == join_type
            and link.join_cardinality == link_input.join_cardinality
            and default_value_key(link.default_value)
            == default_value_key(link_input.default_value)
            and default_values_key(link.default_values)
            == default_values_key(link_input.default_values)
            and link.spark_hints == link_input.spark_hints
        ]
        if exact_match:
            return exact_match[0], ActivityType.REFRESH

        # No exact match — if there's exactly one candidate with the same
        # (dimension, role), treat it as an update to that link.
        if len(candidates) == 1:
            activity_type = ActivityType.UPDATE
            dimension_link = candidates[0]
            dimension_link.join_sql = link_input.join_on
            dimension_link.join_type = join_type
            dimension_link.join_cardinality = link_input.join_cardinality
            dimension_link.default_value = link_input.default_value
            dimension_link.default_values = link_input.default_values
            # SQLAlchemy compares old and new with ==, which counts 1 and True
            # as the same value and skips the column in the UPDATE.
            flag_modified(dimension_link, "default_value")
            flag_modified(dimension_link, "default_values")
            dimension_link.spark_hints = link_input.spark_hints
        else:
            # No single candidate to update — create a new dimension link object
            dimension_link = DimensionLink(
                node_revision_id=node_revision.id,  # type: ignore
                dimension_id=dimension_node.id,  # type: ignore
                dimension=dimension_node,  # populate relationship so checks work without flush
                join_sql=link_input.join_on,
                join_type=join_type,
                join_cardinality=link_input.join_cardinality,
                role=link_input.role,
                default_value=link_input.default_value,
                default_values=link_input.default_values,
                spark_hints=link_input.spark_hints,
            )
            node_revision.dimension_links.append(dimension_link)  # type: ignore
        return dimension_link, activity_type


def tag_needs_update(existing_tag: Tag, tag_spec: TagSpec) -> bool:
    """Check if tag actually needs updating"""
    return (
        existing_tag.tag_type != tag_spec.tag_type
        or existing_tag.description != tag_spec.description
        or existing_tag.display_name
        != (tag_spec.display_name or labelize(tag_spec.name))
        # A deployment is declarative, so the spec's metadata bag replaces the
        # stored one; an omitted bag is equivalent to an empty one, matching how
        # node-level custom_metadata is compared.
        or not eq_or_fallback(tag_spec.tag_metadata, existing_tag.tag_metadata, {})
    )


async def validate_reference_dimension_link(
    link: DimensionReferenceLinkSpec,
    node: Node,
    dim_node: Node,
) -> None:
    """
    Placeholder for validating reference dimension links
    """
    if not any(
        col.name == link.dimension_attribute for col in dim_node.current.columns
    ):
        raise DJInvalidInputException(
            message=(
                f"Dimension attribute '{link.dimension_attribute}' not found in"
                f" dimension node '{link.rendered_dimension_node}' for link in node"
                f" '{node.name}'."
            ),
        )


def column_changed(desired_col: ColumnSpec, col: Column | None) -> bool:
    if col is None:
        return False
    if (
        col.display_name != desired_col.display_name
        and desired_col.display_name is not None
    ):
        return True
    if col.description != desired_col.description:
        return True
    if (desired_col.partition or col.partition) and desired_col.partition != (
        col.partition.to_spec() if col.partition else None
    ):
        return True
    if (set(desired_col.attributes) - {"primary_key"}) != (
        set(col.attribute_names()) - {"primary_key"}
    ):
        return True
    return False


def _sqlalchemy_to_dj_type(sa_type) -> str:
    """
    Best-effort mapping of a SQLAlchemy column type to the string form the
    DJ type parser understands. Falls back to "string" for unknown types.
    """
    name = type(sa_type).__name__.lower()
    mapping = {
        "biginteger": "bigint",
        "integer": "int",
        "smallinteger": "int",
        "numeric": "double",
        "float": "double",
        "double": "double",
        "boolean": "boolean",
        "datetime": "timestamp",
        "date": "date",
        "time": "string",
        "interval": "string",
        "uuid": "string",
        "json": "string",
        "jsonb": "string",
        "text": "string",
        "varchar": "string",
        "string": "string",
        "char": "string",
        "enum": "string",
        "array": "string",
    }
    for key, dj_type in mapping.items():
        if key in name:
            return dj_type
    return "string"


async def _reflect_columns_via_sqlalchemy(
    session: AsyncSession,
    tables: list[tuple[str, str, str]],
) -> dict[tuple[str, str, str], list]:
    """
    Reflect column metadata for the given (catalog, schema, table) tuples
    directly through the active SQLAlchemy connection. Used for the system
    catalog where the underlying engine is the same DJ metadata DB the
    server is already attached to, so we don't need the query service.
    """
    from datajunction_server.service_clients import Column as _Column
    from datajunction_server.sql.parsing.types import ColumnType

    result: dict[tuple[str, str, str], list] = {}
    conn = await session.connection()

    def _reflect(sync_conn, schema_, table_):
        inspector = sa_inspect(sync_conn)
        return inspector.get_columns(table_, schema=schema_)

    for catalog, schema_, table_ in tables:
        try:
            cols = await conn.run_sync(_reflect, schema_, table_)
        except Exception as exc:  # pragma: no cover
            logger.warning(
                "SQLAlchemy reflection failed for %s.%s.%s: %s",
                catalog,
                schema_,
                table_,
                exc,
            )
            result[(catalog, schema_, table_)] = []
            continue
        result[(catalog, schema_, table_)] = [
            _Column(
                name=col["name"],
                type=ColumnType(_sqlalchemy_to_dj_type(col["type"])),
                order=idx,
            )
            for idx, col in enumerate(cols)
        ]
    return result
