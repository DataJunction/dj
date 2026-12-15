"""
Validation logic for node specifications during deployment
"""

import logging
import re
import time
from dataclasses import dataclass, field

from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from datajunction_server.api.helpers import (
    FilterGraph,
    FilterLink,
    _resolve_required_dimensions,
    attribute_nodes,
    link_keys,
    load_filter_graph,
    nodes_upstream,
)
from datajunction_server.construction.build_v3.loaders import find_upstream_node_names
from datajunction_server.database.dimensionlink import DimensionLink
from datajunction_server.database.node import Node, NodeRevision
from datajunction_server.errors import (
    DJError,
    DJInvalidInputException,
    DJInvalidDeploymentConfig,
    ErrorCode,
)
from datajunction_server.internal.deployment.type_inference import validate_node_query
from datajunction_server.internal.deployment.dimension_reachability import (
    reachable_dimensions_by_node,
    walk_links,
)
from datajunction_server.internal.deployment.utils import (
    extract_dimension_attribute_nodes,
)
from datajunction_server.internal.validation import (
    relational_metric_parent_error,
    filter_requirement_attributes,
    filter_requirement_errors,
    derived_metric_fixed_grain_error,
    derived_metric_reaggregate_error,
    invalid_reaggregate_dimension_references,
    validate_metric_query,
)
from datajunction_server.models.deployment import (
    ColumnSpec,
    DimensionJoinLinkSpec,
    DimensionReferenceLinkSpec,
    LinkableNodeSpec,
    MetricSpec,
    NodeSpec,
)
from datajunction_server.models.dimensionlink import (
    JoinType,
    misplaced_node_column_message,
    missing_join_on_message,
)
from datajunction_server.models.filter_requirements import dump_filter_requirements
from datajunction_server.models.node import NodeMode, NodeStatus, NodeType
from datajunction_server.models.reaggregate import (
    unsupported_dimension_reaggregate_functions,
)
from datajunction_server.sql.dag import (
    get_metric_parents_map,
    get_metrics_dimensions,
)
from datajunction_server.sql.decompose import validate_fixed_grain_shape
from datajunction_server.sql.parsing.ast import fast_parse_mode
from datajunction_server.sql.parsing.backends.antlr4 import ast, parse_rule
from datajunction_server.sql.parsing.types import ListType, MapType, StructType
from datajunction_server.utils import SEPARATOR

logger = logging.getLogger(__name__)


async def _revision_names(
    session: AsyncSession,
    versions: set[tuple[str, str]],
) -> dict[int, str]:
    """Node name by revision id, for these (name, version) pairs."""
    if not versions:
        return {}
    rows = await session.execute(
        select(NodeRevision.id, NodeRevision.name).where(
            or_(
                *[
                    and_(NodeRevision.name == name, NodeRevision.version == version)
                    for name, version in versions
                ],
            ),
        ),
    )
    return {revision_id: name for revision_id, name in rows}


async def parent_link_inputs(
    session: AsyncSession,
    parents: list[Node],
    deployment_link_roles: dict[str, set],
) -> tuple[list[DimensionLink], set[tuple[str, str | None]]]:
    """
    Saved links and links a deployment declares, for these parents and for the
    nodes beneath any metric among them. A derived metric's parents are metrics,
    which have no links of their own.
    """
    metric_parents = [parent for parent in parents if parent.type == NodeType.METRIC]
    base_parents = await get_metric_parents_map(session, metric_parents)
    revision_names = {
        parent.current.id: parent.name
        for parent in parents
        if parent.type != NodeType.METRIC and parent.current
    }
    revision_names.update(
        await _revision_names(
            session,
            {
                (base.name, base.current_version)
                for bases in base_parents.values()
                for base in bases
            },
        ),
    )
    names = set(revision_names.values())
    result = await session.execute(
        select(DimensionLink).where(
            DimensionLink.node_revision_id.in_(revision_names),
        ),
    )
    links = list(result.scalars().all())
    pending = {
        pair for name in names for pair in deployment_link_roles.get(name, set())
    }
    return links, pending


def _declared_link_keys(node: str, link: DimensionJoinLinkSpec) -> frozenset[str]:
    """Join keys of a declared link, or none when its join cannot be read."""
    try:
        return link_keys(
            node,
            link.rendered_dimension_node,
            link.rendered_join_on,
            link.join_type,
        )
    except Exception:
        return frozenset()


def _reparse_column_types(dependency_nodes: dict[str, Node]) -> None:
    """
    Re-parse column types for dependency nodes to ensure map/list/struct types are
    fully parsed before type inference. Mutates column types in place.

    Mirrors the logic in validate_node_data (internal/validation.py lines 114-130).
    """
    for node in dependency_nodes.values():
        if node.current:
            for col in node.current.columns:
                if isinstance(col.type, str) or (
                    type(col.type).__name__ == "ColumnType"
                    and not isinstance(col.type, (MapType, ListType, StructType))
                ):
                    try:
                        col.type = parse_rule(str(col.type), "dataType")
                    except Exception:
                        pass


@dataclass
class ValidationContext:
    """Shared context for validation operations"""

    session: AsyncSession
    node_graph: dict[str, list[str]]
    dependency_nodes: dict[str, Node]
    deployment_namespace: str | None = None
    # Source node name -> dimension nodes it links to, across the whole
    # deployment (rendered names). Links deploy after all node levels, so the
    # cross-fact check uses this to see dimensions the committed graph can't yet.
    # Empty for single-node validation.
    deployment_link_targets: dict[str, set] = field(default_factory=dict)
    # Linkable node name -> (dimension node, role) pairs its links declare in
    # this deployment, so role checks see links that aren't saved yet.
    deployment_link_roles: dict[str, set] = field(default_factory=dict)
    # Linkable node name -> the link specs it declares in this deployment.
    deployment_links: dict[str, list] = field(default_factory=dict)


@dataclass
class CubeValidationData:
    """Stores validation results for a cube to avoid re-validation"""

    metric_columns: list
    metric_nodes: list
    dimension_nodes: list
    dimension_columns: list
    catalog: object | None
    # Role suffix ("[role]" or None) for each entry in dimension_columns, kept
    # strictly 1:1 with it. The role must travel WITH its resolved column: a cube
    # can reference the same dimension column under two FK roles (e.g.
    # dt_date_d.dateint[epoch_date] and dt_date_d.dateint[region_date]), and
    # unresolvable references are skipped during validation, so aligning roles by
    # position against the original dimension list goes off-by-one and drops or
    # mis-binds them.
    dimension_column_roles: list = field(default_factory=list)
    # Optional: Column → Node mapping. When provided, _create_cube_node_revision...
    # uses it instead of session.refresh(col, ["node_revision"]) to get the owning
    # node. Populated by the copy fast-path to avoid per-column DB round-trips.
    col_to_node: dict = field(default_factory=dict)


@dataclass
class NodeValidationResult:
    """Validation result for a single node."""

    spec: NodeSpec  # Original unchanged spec
    status: NodeStatus
    inferred_columns: list[ColumnSpec]
    errors: list[DJError]
    dependencies: list[str]

    # Internal use only
    _cube_validation_data: CubeValidationData | None = None


def require_valid_published_nodes(results: list[NodeValidationResult]) -> None:
    """Reject publication errors before creating revisions, including copied ones."""
    invalid = [
        result
        for result in results
        if result.spec.mode == NodeMode.PUBLISHED
        and result.status == NodeStatus.INVALID
    ]
    if invalid:
        raise DJInvalidDeploymentConfig(
            message="Cannot publish invalid nodes: "
            + ", ".join(result.spec.rendered_name for result in invalid),
            errors=[
                error.model_copy(
                    update={
                        "message": f"{result.spec.rendered_name}: {error.message}",
                    },
                )
                for result in invalid
                for error in result.errors
            ],
        )


class NodeSpecBulkValidator:
    """Handles validation of node specifications"""

    def __init__(self, context: ValidationContext):
        self.context = context
        # Populated by _prefetch_required_dimension_nodes before per-node validation.
        # Keys: node name; values: Node objects (union of dependency_nodes + any
        # extra dimension nodes fetched from DB for required_dimensions resolution).
        self._all_dim_nodes: dict[str, Node] = {}
        # Populated by _prefetch_metric_dimensions before per-node validation.
        # Keys: base metric node name; values: set of dimension attribute names
        # available on that metric (via get_dimensions).  Only populated for
        # metric nodes that appear as parents of a cross-fact derived metric.
        self._metric_dimensions: dict[str, set] = {}
        # Populated by _prefetch_dimension_link_nodes before per-node validation.
        # Keys: dimension node name; values: Node objects for nodes referenced as
        # dimension link targets. Only includes nodes that are actually referenced,
        # not all dependency_nodes.
        self._dim_link_nodes: dict[str, Node] = {}
        # Pre-computed column name sets for dimension link target nodes.
        # Computed during _prefetch_dimension_link_nodes (async context) so that
        # the sync _validate_*_link methods never trigger ORM lazy loads.
        self._dim_link_col_names: dict[str, set] = {}
        # Populated by _prefetch_parent_dimension_links before per-node
        # validation. Keys: dependency node name; values: its DimensionLink
        # rows. Computed with a dedicated query (async context) rather than
        # read off `dep_node.current.dimension_links` -- that relationship's
        # eager-load state isn't reliable here (dependency_nodes can come
        # from the in-flight registry as well as the DB), so accessing it
        # directly risks a MissingGreenlet from this class's sync validation
        # methods.
        self._parent_dimension_links: dict[str, list[DimensionLink]] = {}
        # Derived metric parent -> the non-metric nodes it reads from, filled by
        # the same prefetch. Metrics have no links of their own.
        self._base_parents: dict[str, list[str]] = {}
        # Parent node name -> dimension nodes its links reach, filled by
        # _prefetch_reachable_dimensions for metrics that name dimension attributes.
        self._reachable_dimensions: dict[str, set[str]] = {}
        # Metric -> the nodes its filter requirements are checked from.
        self._filter_parents: dict[str, set[str]] = {}
        # Links and references for those checks.
        self._filter_graph = FilterGraph()

    async def validate(self, node_specs: list[NodeSpec]) -> list[NodeValidationResult]:
        """
        Validate a list of node specifications.

        For specs marked with _skip_validation (e.g., from branch copies),
        skips expensive SQL parsing and dependency extraction.
        """
        # Separate specs that need full validation from those that can skip
        specs_needing_parse = []
        specs_skip_validation = []
        spec_indices = []  # Track original indices

        for i, spec in enumerate(node_specs):
            if spec._skip_validation:
                specs_skip_validation.append((i, spec))
            else:
                specs_needing_parse.append(spec)
                spec_indices.append(i)

        # Pre-fetch dimension nodes for metric dimension-reference validation
        await self._prefetch_required_dimension_nodes(specs_needing_parse)

        # Pre-fetch dimension links for required_dimensions role validation
        await self._prefetch_parent_dimension_links(specs_needing_parse)
        await self._prefetch_filter_reachability(specs_needing_parse)

        # Pre-fetch dimension sets for cross-fact derived metric validation
        await self._prefetch_metric_dimensions(specs_needing_parse)

        # Pre-fetch dimension nodes referenced in dimension_links
        await self._prefetch_dimension_link_nodes(specs_needing_parse)

        # Pre-fetch which dimensions metric parents link to
        await self._prefetch_reachable_dimensions(specs_needing_parse)

        # Build results in original order.  Each spec's query_ast is lazily
        # parsed and cached (pre-populated by extract_node_graph).
        results: list[NodeValidationResult] = [None] * len(node_specs)  # type: ignore
        for idx, spec in zip(spec_indices, specs_needing_parse):
            results[idx] = self.process_validation(spec)

        # Process specs that can skip validation (fast path)
        for idx, spec in specs_skip_validation:
            results[idx] = self._validate_without_parsing(spec)

        self._validate_parents(results)

        # Lightweight link validation (no Query.compile) — checks column
        # existence using inferred columns. Uses fast_parse_mode to minimize
        # ANTLR overhead for join_on parsing.
        with fast_parse_mode():
            self._validate_dimension_link_specs(results)

        return results

    def _validate_dimension_link_specs(
        self,
        results: list["NodeValidationResult"],
    ) -> None:
        """Validate dimension links for all node results."""
        for result in results:
            spec = result.spec
            if not isinstance(spec, LinkableNodeSpec) or not spec.dimension_links:
                continue

            inferred_col_names = {col.name for col in result.inferred_columns}
            node_name = spec.rendered_name

            for link in spec.dimension_links:
                if isinstance(link, DimensionJoinLinkSpec):
                    if link.rendered_join_on:
                        self._validate_join_link(
                            result,
                            link,
                            node_name,
                            inferred_col_names,
                        )
                    if link.node_column:
                        # Only reference links use node_column; on a join link it is
                        # silently ignored, so accepting it invites a wrong mental model.
                        result.status = NodeStatus.INVALID
                        result.errors.append(
                            DJError(
                                code=ErrorCode.INVALID_COLUMN,
                                message=misplaced_node_column_message(
                                    node_name,
                                    link.rendered_dimension_node,
                                ),
                            ),
                        )
                    if not link.rendered_join_on and link.join_type != JoinType.CROSS:
                        # Without a clause the link is stored with no ON condition,
                        # which builds a cross join and silently multiplies rows.
                        result.status = NodeStatus.INVALID
                        result.errors.append(
                            DJError(
                                code=ErrorCode.INVALID_COLUMN,
                                message=missing_join_on_message(
                                    node_name,
                                    link.rendered_dimension_node,
                                ),
                            ),
                        )
                else:
                    self._validate_reference_link(
                        result,
                        link,
                        node_name,
                        inferred_col_names,
                    )

    def _validate_join_link(
        self,
        result: "NodeValidationResult",
        link: DimensionJoinLinkSpec,
        node_name: str,
        inferred_col_names: set,
    ) -> None:
        """
        Validate a single DimensionJoinLinkSpec.

        Checks (in order):
        - Dim node exists and is type DIMENSION (if not in _dim_link_nodes, skip dim-side
          checks gracefully — the dim node may be newly deployed in the same batch).
        - Self-join requires a role.
        - join_on SQL parses without error.
        - Column table references in the ON clause belong to either the node or the dim.
        - Node-side columns exist in the node's inferred columns.
        - Dim-side columns exist on the dim node (if loaded).
        """
        dim_name = link.rendered_dimension_node
        assert link.rendered_join_on  # guarded by caller

        dim_node = self._dim_link_nodes.get(dim_name)

        if dim_node is not None and dim_node.type != NodeType.DIMENSION:
            result.errors.append(
                DJError(
                    code=ErrorCode.INVALID_SQL_QUERY,
                    message=(
                        f"Cannot link dimension to node '{node_name}': '{dim_name}' is"
                        f" not a dimension node (type: {dim_node.type})."
                    ),
                ),
            )
            result.status = NodeStatus.INVALID
            return

        if node_name == dim_name and not link.role:
            result.errors.append(
                DJError(
                    code=ErrorCode.INVALID_SQL_QUERY,
                    message=(
                        f"Self-join dimension links require a role to distinguish the"
                        f" relationship. Please specify a role for the link from"
                        f" {node_name} to itself."
                    ),
                ),
            )
            result.status = NodeStatus.INVALID
            return

        try:
            with fast_parse_mode():
                tree = DimensionLink.parse_join_sql(
                    link.rendered_join_on,
                    link.join_type,
                    node_name,
                    dim_name,
                )
        except Exception as exc:
            result.errors.append(
                DJError(
                    code=ErrorCode.INVALID_SQL_QUERY,
                    message=f"Invalid join_on SQL for dimension link '{dim_name}': {exc}",
                ),
            )
            result.status = NodeStatus.INVALID
            return

        joins = tree.select.from_.relations[-1].extensions  # type: ignore[union-attr]
        if not (joins and joins[0].criteria and joins[0].criteria.on):
            return

        dim_col_names = self._dim_link_col_names.get(dim_name)

        valid_tables = {node_name, dim_name}
        for col in joins[0].criteria.on.find_all(ast.Column):
            if not col.name.namespace:  # type: ignore[union-attr]
                continue
            node_ref = col.name.namespace.identifier()  # type: ignore[union-attr]
            col_name = col.name.name  # type: ignore[union-attr]
            if node_ref not in valid_tables:
                result.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_SQL_QUERY,
                        message=(
                            f"join_on for dimension link '{dim_name}' references"
                            f" unknown node '{node_ref}' — expected"
                            f" '{node_name}' or '{dim_name}'"
                        ),
                    ),
                )
                result.status = NodeStatus.INVALID
            elif node_ref == node_name and col_name not in inferred_col_names:
                result.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_COLUMN,
                        message=(
                            f"Column '{col_name}' referenced in join_on"
                            f" for '{dim_name}' not found on node '{node_name}'"
                        ),
                    ),
                )
                result.status = NodeStatus.INVALID
            elif (
                node_ref == dim_name
                and dim_col_names is not None
                and col_name not in dim_col_names
            ):
                result.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_COLUMN,
                        message=(
                            f"Column '{col_name}' referenced in join_on"
                            f" for '{dim_name}' not found on dimension node '{dim_name}'"
                        ),
                    ),
                )
                result.status = NodeStatus.INVALID

    def _validate_reference_link(
        self,
        result: "NodeValidationResult",
        link: DimensionReferenceLinkSpec,
        node_name: str,
        inferred_col_names: set,
    ) -> None:
        """
        Validate a single DimensionReferenceLinkSpec.

        Checks (if the dim node is loaded):
        - Dim node is type DIMENSION.
        - link.dimension_attribute exists on the dim node's columns.
        - link.node_column exists on the origin node's inferred columns.

        If the dim node is not in _dim_link_nodes (newly deployed in same batch),
        dim-side checks are skipped gracefully.
        """
        dim_name = link.rendered_dimension_node
        dim_node = self._dim_link_nodes.get(dim_name)

        if dim_node is not None:
            if dim_node.type != NodeType.DIMENSION:
                result.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_SQL_QUERY,
                        message=(
                            f"Cannot link dimension to node '{node_name}': '{dim_name}' is"
                            f" not a dimension node (type: {dim_node.type})."
                        ),
                    ),
                )
                result.status = NodeStatus.INVALID
                return

            dim_col_names = self._dim_link_col_names.get(dim_name)
            if dim_col_names is not None:  # pragma: no branch
                if link.dimension_attribute not in dim_col_names:
                    result.errors.append(
                        DJError(
                            code=ErrorCode.INVALID_COLUMN,
                            message=(
                                f"Dimension attribute '{link.dimension_attribute}' not found in"
                                f" dimension node '{dim_name}' for link in node '{node_name}'."
                            ),
                        ),
                    )
                    result.status = NodeStatus.INVALID

        if link.node_column not in inferred_col_names:
            result.errors.append(
                DJError(
                    code=ErrorCode.INVALID_COLUMN,
                    message=(
                        f"Node column '{link.node_column}' referenced in reference link to"
                        f" '{dim_name}' not found on node '{node_name}'"
                    ),
                ),
            )
            result.status = NodeStatus.INVALID

    def _validate_parents(self, results: list[NodeValidationResult]) -> None:
        """Check structural dependencies for parsed and copied definitions alike."""
        for result in results:
            error = relational_metric_parent_error(
                result.spec.rendered_name,
                result.spec.node_type,
                (
                    (name, self.context.dependency_nodes[name].type)
                    for name in result.dependencies
                    if name in self.context.dependency_nodes
                ),
            )
            if error:
                result.errors.append(error)
                result.status = NodeStatus.INVALID

            invalid_parents = sorted(
                name
                for name in result.dependencies
                if name in self.context.dependency_nodes
                and self.context.dependency_nodes[name].type != NodeType.SOURCE
                and self.context.dependency_nodes[name].current.status
                == NodeStatus.INVALID
            )
            if invalid_parents:
                result.errors.append(
                    DJError(
                        code=ErrorCode.INVALID_PARENT,
                        message=f"References invalid parent node(s) {', '.join(invalid_parents)}",
                    ),
                )
                result.status = NodeStatus.INVALID

    def _validate_without_parsing(self, spec: NodeSpec) -> NodeValidationResult:
        """Reuse copied columns and validity without parsing the query again."""
        columns = spec.columns or []
        errors = []
        # Sources have no query output to infer, just as in process_validation.
        if spec.node_type != NodeType.SOURCE:
            errors = [
                err
                for err in [
                    self._check_inferred_columns(columns),
                    self._check_primary_key(columns, spec),
                ]
                if err is not None
            ]
        # Copied dependencies come from database parents, so every name must
        # resolve. Parsed queries check existence during SQL validation; their
        # preliminary name graph can also contain namespace prefixes.
        missing_parents = sorted(
            set(self.context.node_graph.get(spec.rendered_name, []))
            - self.context.dependency_nodes.keys(),
        )
        if missing_parents:
            errors.append(
                DJError(
                    code=ErrorCode.MISSING_PARENT,
                    message=f"References missing parent node(s) {', '.join(missing_parents)}",
                ),
            )
        return NodeValidationResult(
            spec=spec,
            status=NodeStatus.INVALID
            if errors
            else spec._source_status or NodeStatus.VALID,
            inferred_columns=columns,
            errors=errors,
            dependencies=self.context.node_graph.get(spec.rendered_name, []),
        )

    def validate_query_node(
        self,
        spec: NodeSpec,
    ) -> NodeValidationResult:
        """Validate nodes with queries (transform, dimension, metric).

        Uses the lightweight validate_node_query (no DB calls) for column
        type inference, then runs additional semantic checks.  The parsed AST
        is read from spec.query_ast (lazily cached by extract_node_graph).
        """
        try:
            # If _skip_validation is set (e.g., copying from validated source),
            # preserve the spec's columns to keep metadata like order
            skip_validation = getattr(spec, "_skip_validation", False)
            if skip_validation and spec.columns:
                inferred_columns = spec.columns
                errors = []
            else:
                parent_columns_map = self._build_parent_columns_map(spec)
                pre_parsed = spec.query_ast
                query_str = ""
                if pre_parsed is None:
                    raw_query = spec.rendered_query or ""
                    query_str = (
                        NodeRevision.format_metric_alias(
                            raw_query,
                            spec.rendered_name,
                        )
                        if spec.node_type == NodeType.METRIC
                        else raw_query
                    )
                validation = validate_node_query(
                    query_str,
                    parent_columns_map,
                    pre_parsed=pre_parsed,
                )
                type_inference_errors = [
                    DJError(
                        code=ErrorCode.TYPE_INFERENCE,
                        message=msg,
                    )
                    for msg in validation.errors
                ]
                inferred_columns = self._to_column_specs(
                    validation.output_columns,
                    spec,
                )
                errors = [
                    err
                    for err in [
                        self._check_inferred_columns(inferred_columns),
                        self._check_declared_columns_exist(
                            spec,
                            validation.output_columns,
                        ),
                        self._check_primary_key(inferred_columns, spec),
                        self._check_metric_query(spec, spec.query_ast),
                    ]
                    if err is not None
                ] + type_inference_errors

            req_dim_error = self._check_required_dimensions(spec)
            if req_dim_error is not None:
                errors.append(req_dim_error)

            reaggregate_error = self._check_reaggregate_dimension(spec)
            if reaggregate_error is not None:
                errors.append(reaggregate_error)

            fixed_grain_error = self._check_fixed_grain_dimensions(spec)
            if fixed_grain_error is not None:
                errors.append(fixed_grain_error)

            fixed_grain_shape_error = self._check_fixed_grain_shape(spec)
            if fixed_grain_shape_error is not None:
                errors.append(fixed_grain_shape_error)

            errors.extend(self._check_filter_requirements(spec))

            cross_fact_error = self._check_cross_fact_dimensions(spec)
            if cross_fact_error is not None:
                errors.append(cross_fact_error)  # pragma: no cover

            hardcoded_ref_error = self._check_hardcoded_namespace_ref(spec)
            if hardcoded_ref_error is not None:
                errors.append(hardcoded_ref_error)

            return NodeValidationResult(
                spec=spec,
                status=NodeStatus.VALID if not errors else NodeStatus.INVALID,
                inferred_columns=inferred_columns,
                errors=errors,
                dependencies=self.context.node_graph.get(spec.rendered_name, []),
            )
        except Exception as exc:
            return self._create_error_result(spec, exc)

    def _build_parent_columns_map(self, spec: NodeSpec) -> dict:
        """Build parent_columns_map for validate_node_query from dependency nodes."""
        from datajunction_server.sql.parsing.types import ColumnType

        parent_map: dict[str, dict[str, ColumnType]] = {}
        for parent_name in self.context.node_graph.get(spec.rendered_name, []):
            parent_node = self.context.dependency_nodes.get(parent_name)
            if parent_node and parent_node.current and parent_node.current.columns:
                parent_map[parent_name] = {
                    col.name: col.type for col in parent_node.current.columns
                }
        if spec.node_type == NodeType.METRIC and spec.query_ast is not None:
            reachable = set().union(
                *(
                    self._reachable_dimensions.get(name, set())
                    for name in self.context.node_graph.get(spec.rendered_name, [])
                ),
            )
            for dim_name in extract_dimension_attribute_nodes(spec.query_ast):
                dim_node = self.context.dependency_nodes.get(dim_name)
                if (
                    dim_name in reachable
                    and dim_name not in parent_map
                    and dim_node
                    and dim_node.current
                    and dim_node.current.columns
                ):
                    parent_map[dim_name] = {
                        col.name: col.type for col in dim_node.current.columns
                    }
        return parent_map

    @staticmethod
    def _to_column_specs(
        output_columns: list,
        spec: NodeSpec,
    ) -> list[ColumnSpec]:
        """Convert validate_node_query output to ColumnSpec list.

        Merges inferred types with existing spec column metadata
        (display_name, description, attributes, partition).
        """
        spec_map = {
            col.name: col
            for col in (
                spec.columns if hasattr(spec, "columns") and spec.columns else []
            )
        }
        result = []
        for name, col_type in output_columns:
            existing = spec_map.get(name)
            if existing and existing.type:
                # User-specified type takes precedence
                result.append(existing)
            elif existing:
                # Preserve metadata, use inferred type
                result.append(
                    ColumnSpec(
                        name=name,
                        type=str(col_type),
                        display_name=existing.display_name,
                        description=existing.description,
                        attributes=existing.attributes,
                        partition=existing.partition,
                    ),
                )
            else:
                result.append(ColumnSpec(name=name, type=str(col_type)))
        return result

    def _check_inferred_columns(self, columns: list[ColumnSpec]) -> DJError | None:
        """Check that inferred columns are not empty"""
        if not columns:
            return DJError(
                code=ErrorCode.INVALID_SQL_QUERY,
                message="No columns could be inferred from the SQL query.",
            )
        return None

    @staticmethod
    def _check_declared_columns_exist(
        spec: NodeSpec,
        output_columns: list,
    ) -> DJError | None:
        """
        Check that every declared column in the spec actually appears in the
        query's output. A declared column that doesn't match any output column
        is silently dropped (its metadata is never applied), so this is
        surfaced as an error instead.
        """
        declared_names = {
            col.name
            for col in (
                spec.columns if hasattr(spec, "columns") and spec.columns else []
            )
        }
        output_names = {name for name, _ in output_columns}
        unmatched = sorted(declared_names - output_names)
        if unmatched:
            return DJError(
                code=ErrorCode.INVALID_COLUMN,
                message=(
                    f"Declared column(s) {unmatched} on node {spec.rendered_name} "
                    "do not match any column produced by the query. Check for a "
                    "missing or mismatched column alias."
                ),
            )
        return None

    def _check_primary_key(
        self,
        inferred_columns: list[ColumnSpec],
        spec: LinkableNodeSpec,
    ) -> DJError | None:
        """
        Check the spec's declared primary key: dimensions must have one, and every
        column named in a primary key must exist among the node's columns.
        """
        columns_map = {col.name: col for col in inferred_columns}
        if isinstance(spec, LinkableNodeSpec):
            # Dimensions are joined through their primary key; sources and
            # transforms are not, so for them it stays optional.
            if spec.node_type == NodeType.DIMENSION and not spec.primary_key:
                return DJError(
                    code=ErrorCode.INVALID_SQL_QUERY,
                    message=(
                        f"Dimension node {spec.rendered_name} has no primary key. "
                        "Add a primary_key listing the column(s) that uniquely "
                        "identify a row in this dimension, so that links to it can "
                        "be joined correctly."
                    ),
                )
            if not_in_pk := [
                key_col for key_col in spec.primary_key if key_col not in columns_map
            ]:
                return DJError(
                    code=ErrorCode.INVALID_SQL_QUERY,
                    message=(
                        f"Some columns in the primary key {not_in_pk} "
                        "were not found in the list of available columns for the "
                        f"node {spec.rendered_name}."
                    ),
                )
        return None

    def _check_metric_query(
        self,
        spec: NodeSpec,
        parsed_ast: ast.Query,
    ) -> DJError | None:
        """Check that a metric query has aggregation in projections"""
        try:
            if spec.node_type == NodeType.METRIC:
                validate_metric_query(parsed_ast, spec.rendered_name)
            return None
        except Exception as exc:
            return DJError(
                code=ErrorCode.INVALID_SQL_QUERY,
                message=str(exc),
            )

    async def _prefetch_required_dimension_nodes(
        self,
        specs: list[NodeSpec],
    ) -> None:
        """
        Collect all dimension node names referenced via metric-only dimension
        declarations across the batch, fetch any not already in dependency_nodes in a
        single DB query, and store the combined map in self._all_dim_nodes.
        """
        req_dim_node_names: set[str] = set()
        for spec in specs:
            # Use rendered (${prefix}-resolved) paths so the dim node names match
            # the deployed/target namespace, not the parameterized export form.
            for req_dim in getattr(spec, "rendered_required_dimensions", None) or []:
                if SEPARATOR in req_dim:
                    dim_node_name = req_dim.rsplit(SEPARATOR, 1)[0]
                    req_dim_node_names.add(dim_node_name)
            reaggregate = getattr(spec, "rendered_reaggregate", None)
            if reaggregate:
                for rule in reaggregate.rules:
                    if SEPARATOR in rule.dimension:
                        dim_node_name = rule.dimension.rsplit(SEPARATOR, 1)[0]
                        req_dim_node_names.add(dim_node_name)
            for grain_dim in getattr(spec, "rendered_fixed_grain", None) or []:
                if SEPARATOR in grain_dim:
                    dim_node_name = grain_dim.rsplit(SEPARATOR, 1)[0]
                    req_dim_node_names.add(dim_node_name)
            for attribute in getattr(spec, "filter_requirement_dimensions", None) or []:
                if SEPARATOR in attribute:
                    req_dim_node_names.add(attribute.rsplit(SEPARATOR, 1)[0])

        self._all_dim_nodes = dict(self.context.dependency_nodes)

        missing = req_dim_node_names - set(self._all_dim_nodes)
        if missing:
            result = await self.context.session.execute(
                select(Node)
                .filter(Node.name.in_(missing))
                .options(
                    selectinload(Node.current).options(
                        selectinload(NodeRevision.columns),
                    ),
                ),
            )
            for node in result.scalars().all():
                self._all_dim_nodes[node.name] = node

    async def _prefetch_dimension_link_nodes(
        self,
        specs: list[NodeSpec],
    ) -> None:
        """
        Collect all dimension node names referenced via dimension_links across the
        batch, fetch any not already in dependency_nodes in a single DB query, and
        store the results in self._dim_link_nodes and self._dim_link_col_names.

        Only stores nodes that are actually referenced as dimension link targets
        (not all dependency_nodes).  Column name sets are pre-computed here in the
        async context so that the sync _validate_*_link methods never trigger ORM
        lazy loads.

        Nodes not found in the DB (newly deployed in the same batch) are simply
        absent from _dim_link_nodes; callers skip dim-side checks for those.
        """
        dim_link_node_names: set[str] = set()
        for spec in specs:
            if isinstance(spec, LinkableNodeSpec) and spec.dimension_links:
                for link in spec.dimension_links:
                    dim_link_node_names.add(link.rendered_dimension_node)

        if not dim_link_node_names:
            return

        # Start with any already-loaded dependency nodes that are dim link targets.
        for name in dim_link_node_names:
            if name in self.context.dependency_nodes:
                self._dim_link_nodes[name] = self.context.dependency_nodes[name]

        missing = dim_link_node_names - set(self._dim_link_nodes)
        if missing:
            result = await self.context.session.execute(
                select(Node)
                .filter(Node.name.in_(missing))
                .options(
                    selectinload(Node.current).options(
                        selectinload(NodeRevision.columns),
                    ),
                ),
            )
            for node in result.scalars().all():
                self._dim_link_nodes[node.name] = node

        # Pre-compute column name sets while we are still in async context so
        # that _validate_join_link / _validate_reference_link (sync) never need
        # to touch ORM relationships directly.
        for name, node in self._dim_link_nodes.items():
            if node.current:  # pragma: no branch
                self._dim_link_col_names[name] = {
                    col.name for col in node.current.columns
                }

    async def _prefetch_reachable_dimensions(self, specs: list[NodeSpec]) -> None:
        """
        For metrics naming dimension attributes, find the dimensions their
        parents link to, through saved links and links this deployment declares.
        """
        sources: dict[str, int] = {}
        candidates: set[str] = set()
        for spec in specs:
            if spec.node_type != NodeType.METRIC or spec.query_ast is None:
                continue
            parent_names = self.context.node_graph.get(spec.rendered_name, [])
            named = extract_dimension_attribute_nodes(spec.query_ast) - set(
                parent_names,
            )
            if not named:
                continue
            candidates |= named
            sources.update(
                {
                    name: parent.current.id
                    for name in parent_names
                    for parent in [self.context.dependency_nodes.get(name)]
                    if parent and parent.type != NodeType.METRIC and parent.current
                },
            )
        if sources:
            self._reachable_dimensions = await reachable_dimensions_by_node(
                self.context.session,
                sources,
                candidates,
                self.context.deployment_link_targets,
            )

    async def _prefetch_parent_dimension_links(
        self,
        specs: list[NodeSpec],
    ) -> None:
        """
        Batch-fetch DimensionLink rows for every dependency node referenced by
        a metric spec with required_dimensions, reaggregate, fixed_grain or
        filter requirements, keyed by dependency node name.
        """
        dep_names: set[str] = set()
        for spec in specs:
            if not isinstance(spec, MetricSpec) or not (
                spec.required_dimensions
                or spec.rendered_reaggregate
                or spec.rendered_fixed_grain
                or spec.required_filters
                or spec.recommended_filters
            ):
                continue
            dep_names.update(self.context.node_graph.get(spec.rendered_name, []))

        metric_parents = [
            node
            for dep_name in sorted(dep_names)
            for node in [self.context.dependency_nodes.get(dep_name)]
            if node and node.type == NodeType.METRIC
        ]
        base_parents = await get_metric_parents_map(
            self.context.session,
            metric_parents,
        )
        self._base_parents = {
            metric: [parent.name for parent in parents]
            for metric, parents in base_parents.items()
        }

        revision_id_to_name: dict[int, str] = {}
        for dep_name in dep_names:
            dep_node = self.context.dependency_nodes.get(dep_name)
            if dep_node and dep_node.current:  # pragma: no branch
                revision_id_to_name[dep_node.current.id] = dep_name

        revision_id_to_name.update(
            {
                revision_id: name
                for revision_id, name in (
                    await _revision_names(
                        self.context.session,
                        {
                            (parent.name, parent.current_version)
                            for parents in base_parents.values()
                            for parent in parents
                        },
                    )
                ).items()
                if revision_id not in revision_id_to_name
            },
        )

        if not revision_id_to_name:
            return

        result = await self.context.session.execute(
            select(DimensionLink).where(
                DimensionLink.node_revision_id.in_(revision_id_to_name),
            ),
        )
        for link in result.scalars().all():
            # The query above already filters on node_revision_id IN
            # revision_id_to_name, so this is always a hit -- .get() only
            # satisfies mypy's nullable-column typing, not a real runtime case.
            resolved_dep_name = revision_id_to_name.get(link.node_revision_id)
            if resolved_dep_name:  # pragma: no branch
                self._parent_dimension_links.setdefault(resolved_dep_name, []).append(
                    link,
                )

    async def _prefetch_filter_reachability(self, specs: list[NodeSpec]) -> None:
        """
        Load what can_filter_on needs for metrics with filter requirements.

        Upstream nodes come from this deployment's node graph and, for saved
        nodes, their saved parents. Nodes in this deployment use only the
        links and references it declares, so a removed link does not count.
        """
        targets: set[str] = set()
        for spec in specs:
            if not isinstance(spec, MetricSpec):
                continue
            names = filter_requirement_attributes(
                dump_filter_requirements(spec.rendered_required_filters),
                dump_filter_requirements(spec.rendered_recommended_filters),
            )
            if not names:
                continue
            dep_names = self.context.node_graph.get(spec.rendered_name, [])
            self._filter_parents[spec.rendered_name] = set(
                self._parent_names(dep_names),
            )
            targets |= attribute_nodes(names)
        parents = {name for names in self._filter_parents.values() for name in names}
        if not parents:
            return
        upstream = await self._upstream_by_parent(parents)
        ancestors = {name for names in upstream.values() for name in names}
        self._filter_graph = await load_filter_graph(
            self.context.session,
            upstream,
            targets,
            self._declared_filter_graph(ancestors, targets),
            set(self.context.node_graph),
        )

    async def _upstream_by_parent(self, parents: set[str]) -> dict[str, set[str]]:
        """
        Every node upstream of each parent.

        Nodes in this deployment use its node graph, and saved nodes use
        their saved parents, loaded in one query.
        """
        graph = self.context.node_graph
        in_graph = {
            name: nodes_upstream(name, lambda child: graph.get(child, []))
            for name in parents
        }
        saved_names = {
            name
            for parent, upstream in in_graph.items()
            for name in upstream | {parent}
            if name not in graph
        }
        _, parent_map = (
            await find_upstream_node_names(self.context.session, sorted(saved_names))
            if saved_names
            else (set(), {})
        )
        return {
            name: nodes_upstream(
                name,
                lambda child: graph.get(child, []) + parent_map.get(child, []),
            )
            for name in parents
        }

    def _declared_filter_graph(
        self,
        ancestors: set[str],
        targets: set[str],
    ) -> FilterGraph:
        """
        Links and references this deployment declares. Join keys are read
        only for upstream links to a target, as for saved links.
        """
        declared = FilterGraph()
        for name, links in self.context.deployment_links.items():
            for link in links:
                dimension = link.rendered_dimension_node
                if isinstance(link, DimensionReferenceLinkSpec):
                    declared.references.setdefault(name, set()).add(
                        (dimension, link.dimension_attribute),
                    )
                    continue
                keys: frozenset[str] = frozenset()
                if name in ancestors and dimension in targets:
                    keys = _declared_link_keys(name, link)
                declared.links.setdefault(name, set()).add(
                    FilterLink(dimension, link.role or None, keys),
                )
        return declared

    def _parent_names(self, dep_names: list[str]) -> list[str]:
        """Parents, with a derived metric's parents read through."""
        return list(
            dict.fromkeys(
                name
                for dep_name in dep_names
                for name in self._base_parents.get(dep_name, [dep_name])
            ),
        )

    def _parent_link_inputs(
        self,
        dep_names: list[str],
    ) -> tuple[list[DimensionLink], set[tuple[str, str | None]]]:
        """
        Saved links and links declared in this deployment, for these parents.
        """
        names = self._parent_names(dep_names)
        links = [
            link
            for name in names
            for link in self._parent_dimension_links.get(name, [])
        ]
        pending = {
            pair
            for name in names
            for pair in self.context.deployment_link_roles.get(name, set())
        }
        return links, pending

    def _check_required_dimensions(self, spec: NodeSpec) -> DJError | None:
        """
        Validate that every entry in required_dimensions resolves to a real column.

        Delegates resolution to _resolve_required_dimensions (api/helpers.py).
        The only bulk-validator-specific part is that self._all_dim_nodes was
        pre-populated in a single batch query by _prefetch_required_dimension_nodes
        rather than per-node.
        """
        # Rendered (${prefix}-resolved) paths so full-path required dims resolve
        # against the deployed namespace's nodes rather than the export form.
        required_dimensions = getattr(spec, "rendered_required_dimensions", None) or []
        if not required_dimensions:
            return None

        dep_names = self.context.node_graph.get(spec.rendered_name, [])
        parent_columns = [
            col
            for dep_name in dep_names
            for dep_node in [self.context.dependency_nodes.get(dep_name)]
            if dep_node and dep_node.current
            for col in dep_node.current.columns
        ]
        parent_dimension_links, pending_link_roles = self._parent_link_inputs(
            dep_names,
        )

        invalid, _ = _resolve_required_dimensions(
            required_dimensions,
            parent_columns,
            self._all_dim_nodes,
            parent_dimension_links,
            pending_link_roles,
        )

        if not invalid:
            return None

        return DJError(
            code=ErrorCode.INVALID_COLUMN,
            message=(
                "Node definition contains references to columns as "
                "required dimensions that are not on parent nodes."
            ),
            debug={"invalid_required_dimensions": list(invalid)},
        )

    def _check_reaggregate_dimension(self, spec: NodeSpec) -> DJError | None:
        """
        Validate that reaggregate rule dimensions resolve to real columns.
        """
        reaggregate = getattr(spec, "rendered_reaggregate", None)
        if not reaggregate or not reaggregate.rules:
            return None

        metric_type_error = derived_metric_reaggregate_error(
            spec.rendered_name,
            spec.node_type == NodeType.METRIC
            and spec.query_ast is not None
            and spec.query_ast.select.from_ is None,
            reaggregate,
        )
        if metric_type_error:
            return metric_type_error

        invalid_functions = unsupported_dimension_reaggregate_functions(reaggregate)
        if invalid_functions:
            return DJError(
                code=ErrorCode.INVALID_ARGUMENTS_TO_FUNCTION,
                message=(
                    "Node definition contains unsupported dimension "
                    "reaggregate function(s)."
                ),
                debug={
                    "invalid_reaggregate_functions": invalid_functions,
                },
            )

        dep_names = self.context.node_graph.get(spec.rendered_name, [])
        parent_columns = [
            col
            for dep_name in dep_names
            for dep_node in [self.context.dependency_nodes.get(dep_name)]
            if dep_node and dep_node.current
            for col in dep_node.current.columns
        ]

        reaggregate_dimensions = [rule.dimension for rule in reaggregate.rules]
        parent_dimension_links, pending_link_roles = self._parent_link_inputs(
            dep_names,
        )
        invalid, _ = _resolve_required_dimensions(
            reaggregate_dimensions,
            parent_columns,
            self._all_dim_nodes,
            parent_dimension_links,
            pending_link_roles,
        )
        invalid.update(
            invalid_reaggregate_dimension_references(reaggregate_dimensions),
        )

        if not invalid:
            return None

        return DJError(
            code=ErrorCode.INVALID_COLUMN,
            message=(
                "Node definition contains references to columns as "
                "reaggregate dimensions that are not on parent nodes."
            ),
            debug={"invalid_reaggregate_dimensions": list(invalid)},
        )

    def _check_fixed_grain_dimensions(self, spec: NodeSpec) -> DJError | None:
        """
        Validate that a declared fixed grain resolves to real dimensions.

        `[]` is a legitimate declaration (the global grain) with nothing to
        resolve.
        """
        fixed_grain = getattr(spec, "rendered_fixed_grain", None)
        if not fixed_grain:
            return None

        dep_names = self.context.node_graph.get(spec.rendered_name, [])
        parent_columns = [
            col
            for dep_name in dep_names
            for dep_node in [self.context.dependency_nodes.get(dep_name)]
            if dep_node and dep_node.current
            for col in dep_node.current.columns
        ]

        parent_dimension_links, pending_link_roles = self._parent_link_inputs(
            dep_names,
        )
        invalid, _ = _resolve_required_dimensions(
            list(fixed_grain),
            parent_columns,
            self._all_dim_nodes,
            parent_dimension_links,
            pending_link_roles,
        )

        if not invalid:
            return None

        return DJError(
            code=ErrorCode.INVALID_COLUMN,
            message=(
                "Node definition declares a fixed grain referencing "
                "dimension columns that could not be resolved."
            ),
            debug={"invalid_fixed_grain_dimensions": list(invalid)},
        )

    def _check_filter_requirements(self, spec: NodeSpec) -> list[DJError]:
        """
        Validate filter requirements, including that attributes resolve.
        """
        required = dump_filter_requirements(
            getattr(spec, "rendered_required_filters", None),
        )
        recommended = dump_filter_requirements(
            getattr(spec, "rendered_recommended_filters", None),
        )
        if not required and not recommended:
            return []
        errors = filter_requirement_errors(required, recommended, spec.rendered_name)
        dep_names = self.context.node_graph.get(spec.rendered_name, [])
        parent_columns = [
            col
            for dep_name in dep_names
            for dep_node in [self.context.dependency_nodes.get(dep_name)]
            if dep_node and dep_node.current
            for col in dep_node.current.columns
        ]
        parent_dimension_links, pending_link_roles = self._parent_link_inputs(
            dep_names,
        )
        invalid, _ = _resolve_required_dimensions(
            filter_requirement_attributes(required, recommended),
            parent_columns,
            self._all_dim_nodes,
            parent_dimension_links,
            pending_link_roles,
            filter_parents=self._filter_parents.get(spec.rendered_name),
            filter_graph=(
                self._filter_graph
                if spec.rendered_name in self._filter_parents
                else None
            ),
        )
        if invalid:
            errors.append(
                DJError(
                    code=ErrorCode.INVALID_COLUMN,
                    message=(
                        "Node definition declares filter requirements that "
                        "name attributes that could not be resolved."
                    ),
                    debug={"invalid_filter_requirement_attributes": sorted(invalid)},
                ),
            )
        return errors

    def _check_fixed_grain_shape(self, spec: NodeSpec) -> DJError | None:
        """
        Validate that a declared fixed grain can attach to the metric's own
        aggregate (e.g. rejects `COUNT(DISTINCT ...)` with a fixed_grain).

        `is not None`, not truthiness: `[]` still needs its shape checked --
        it has no dimension to resolve but can still name an unsupported
        aggregate. A derived metric's query has no aggregate of its own, so
        it is left to query time (see `validate_fixed_grain_shape`).
        """
        fixed_grain = getattr(spec, "rendered_fixed_grain", None)
        query = getattr(spec, "rendered_query", None)
        if fixed_grain is None or not query:
            return None

        metric_type_error = derived_metric_fixed_grain_error(
            spec.rendered_name,
            spec.node_type == NodeType.METRIC
            and spec.query_ast is not None
            and spec.query_ast.select.from_ is None,
            fixed_grain,
        )
        if metric_type_error:
            return metric_type_error

        try:
            validate_fixed_grain_shape(query, list(fixed_grain))
        except DJInvalidInputException as exc:
            return DJError(code=ErrorCode.INVALID_METRIC, message=str(exc))
        return None

    async def _prefetch_metric_dimensions(
        self,
        specs: list[NodeSpec],
    ) -> None:
        """
        For every cross-fact derived metric spec (one whose node_graph entry
        contains >1 metric parent), look up dimensions for all unique base
        metrics in one batch and store the result in self._metric_dimensions.

        Deduplication: if 10 derived metrics all reference the same 2 base
        metrics, each base metric is looked up once.

        Metric parents that are not in dependency_nodes (e.g. being deployed
        for the first time with no DB record yet) are silently skipped — the
        check falls back to VALID for those specs.
        """
        base_metric_names: set[str] = set()
        for spec in specs:
            if spec.node_type != NodeType.METRIC:
                continue
            dep_names = self.context.node_graph.get(spec.rendered_name, [])
            metric_parents = [
                name
                for name in dep_names
                if name in self.context.dependency_nodes
                and self.context.dependency_nodes[name].type == NodeType.METRIC
            ]
            if len(metric_parents) > 1:
                base_metric_names.update(metric_parents)

        if not base_metric_names:
            return
        metric_dims = await get_metrics_dimensions(
            self.context.session,
            [self.context.dependency_nodes[name] for name in base_metric_names],
            with_attributes=True,
        )
        for name, dims in metric_dims.items():
            self._metric_dimensions[name] = {d.name for d in dims}

    def _check_cross_fact_dimensions(self, spec: NodeSpec) -> DJError | None:
        """
        For cross-fact derived metrics (>1 metric parent), verify the base
        metrics share at least one dimension.  Returns a DJError if not.

        Mirrors the check in validate_node_data (internal/validation.py lines
        169-207) but uses the pre-fetched self._metric_dimensions rather than
        calling get_dimensions per node.
        """
        if spec.node_type != NodeType.METRIC:
            return None

        dep_names = self.context.node_graph.get(spec.rendered_name, [])
        metric_parents = [
            self.context.dependency_nodes[name]
            for name in dep_names
            if name in self.context.dependency_nodes
            and self.context.dependency_nodes[name].type == NodeType.METRIC
        ]
        if len(metric_parents) <= 1:
            return None

        # Only check parents whose dimension sets were actually fetched.
        # Parents absent from _metric_dimensions (no DB record yet) are skipped.
        dim_sets = [
            self._metric_dimensions[node.name]
            for node in metric_parents
            if node.name in self._metric_dimensions
        ]
        if len(dim_sets) < 2:
            return None

        shared = dim_sets[0]
        for ds in dim_sets[1:]:
            shared = shared & ds

        if shared:
            return None

        # Fail-open: links deploy after nodes, so get_dimensions can't yet see
        # links created in this same deployment and the intersection above is
        # spuriously empty. Suppress the error if the base metrics can reach a
        # common dimension node once those links land; a genuine offender (no
        # common dimension even then) still fails below.
        reachable = [
            self._reachable_dimension_nodes(node.name) for node in metric_parents
        ]
        reachable = [nodes for nodes in reachable if nodes]
        if len(reachable) >= 2:
            common = reachable[0]
            for nodes in reachable[1:]:
                common = common & nodes
            if common:
                return None

        metric_names = [m.name for m in metric_parents]
        return DJError(
            code=ErrorCode.INVALID_PARENT,
            message=(
                f"Cannot create derived metric from base metrics with no shared "
                f"dimensions. The following metrics have no dimensions in common: "
                f"{', '.join(metric_names)}. Cross-fact derived metrics require "
                f"at least one shared dimension for joining."
            ),
        )

    def _reachable_dimension_nodes(self, base_metric_name: str) -> set[str]:
        """
        Dimension nodes a base metric can be sliced by: committed dimensions
        (from get_dimensions, reduced from ``<dim_node>.<col>[role]`` to the node
        name) unioned with dimension nodes reachable from the metric's parent(s)
        via this deployment's links (walked transitively for multi-hop chains).

        Node-level granularity is what join-feasibility needs. Used only as a
        fail-open guard for the cross-fact check while links are still pending.
        """
        nodes: set[str] = set()
        for dim_name in self._metric_dimensions.get(base_metric_name, set()):
            base = dim_name.split("[", 1)[0]
            if "." in base:
                nodes.add(base.rsplit(".", 1)[0])

        # Walk this deployment's links from the base metric's parent node(s).
        nodes |= walk_links(
            self.context.deployment_link_targets,
            list(self.context.node_graph.get(base_metric_name, [])),
        )
        return nodes

    def _create_error_result(
        self,
        spec: NodeSpec,
        error: Exception,
    ) -> NodeValidationResult:
        """
        Create a validation result for errors
        """
        logger.exception(
            "Error validating node %s: %s",
            spec.rendered_name,
            error,
        )

        return NodeValidationResult(
            spec=spec,
            status=NodeStatus.INVALID,
            inferred_columns=[],
            errors=[DJError(code=ErrorCode.INVALID_SQL_QUERY, message=str(error))],
            dependencies=[],
        )

    def _check_hardcoded_namespace_ref(self, spec: NodeSpec) -> DJError | None:
        """Detect hardcoded references to the current deployment namespace.

        A correctly-written query references other nodes via ${prefix}, which is
        substituted with the deployment namespace at render time. If the raw
        query instead embeds the literal deployment namespace, that reference is
        hardcoded and will break once the namespace is cleaned up (e.g. after a
        branch is merged and its temporary namespace is removed).

        We check the RAW query (with ${prefix} placeholders intact), not the
        rendered query or extracted dependencies: after rendering, a correct
        ${prefix}-based reference is indistinguishable from a hardcoded one
        (both become "<namespace>.<...>"). The distinction only survives in the
        raw query, where a correct reference contains "${prefix}" while a
        hardcoded one contains the literal namespace.

        Example: a metric deployed to myteam.feature_branch whose raw query says
        FROM myteam.feature_branch.transforms.some_transform (instead of
        FROM ${prefix}transforms.some_transform) breaks once
        myteam.feature_branch is removed post-merge.
        """
        ns = self.context.deployment_namespace
        raw_query = getattr(spec, "query", None)
        if not ns or not raw_query:
            return None
        # Match the namespace literal followed by SEPARATOR, only at an
        # identifier boundary so a namespace like "team_a" doesn't match
        # "team_abc". The preceding char must not be an identifier char or dot.
        pattern = re.compile(
            r"(?<![A-Za-z0-9_.])" + re.escape(ns) + re.escape(SEPARATOR),
        )
        if not pattern.search(raw_query):
            return None
        return DJError(
            code=ErrorCode.INVALID_NAMESPACE,
            message=(
                f"Node {spec.rendered_name!r} contains a hardcoded reference to "
                f"the current deployment namespace ({ns!r}). Use ${{prefix}} "
                f"instead so the reference survives branch merges."
            ),
        )

    def process_validation(
        self,
        spec: NodeSpec,
    ) -> NodeValidationResult:
        """Route a spec to the appropriate validation method."""
        if spec.node_type == NodeType.SOURCE:
            return NodeValidationResult(
                spec=spec,
                status=NodeStatus.VALID,
                inferred_columns=spec.columns or [],
                errors=[],
                dependencies=[],
            )
        return self.validate_query_node(spec)


async def bulk_validate_node_data(
    node_specs: list[NodeSpec],
    node_graph: dict[str, list[str]],
    session: AsyncSession,
    dependency_nodes: dict[str, Node],
    deployment_namespace: str | None = None,
    deployment_link_targets: dict[str, set] | None = None,
    deployment_link_roles: dict[str, set] | None = None,
    deployment_links: dict[str, list] | None = None,
) -> list[NodeValidationResult]:
    """
    Bulk validate node specifications.

    For specs with pre-typed columns (from copying valid nodes), uses a fast
    path that skips SQL parsing and dependency extraction.

    Reuses ASTs cached on spec._query_ast (set by extract_node_graph)
    instead of re-parsing queries.
    """
    validate_start = time.perf_counter()
    # Skip column type reparsing for copy fast-path: all specs are pre-validated,
    # so column types on dependency nodes are never used for type inference.
    # This also avoids MissingGreenlet from lazy-loading node.current.columns on
    # dependency nodes that were loaded with catalog-only options.
    if not all(spec._skip_validation for spec in node_specs):
        _reparse_column_types(dependency_nodes)
    context = ValidationContext(
        session=session,
        node_graph=node_graph,
        dependency_nodes=dependency_nodes,
        deployment_namespace=deployment_namespace,
        deployment_link_targets=deployment_link_targets or {},
        deployment_link_roles=deployment_link_roles or {},
        deployment_links=deployment_links or {},
    )
    validator = NodeSpecBulkValidator(context)

    # Count specs that can skip validation for logging
    skip_count = sum(1 for spec in node_specs if spec._skip_validation)
    if skip_count > 0:
        logger.info(
            "Validating %d node queries (%d skip validation, %d need parsing)",
            len(node_specs),
            skip_count,
            len(node_specs) - skip_count,
        )
    else:
        logger.info("Validating %d node queries", len(node_specs))

    validation_results = await validator.validate(node_specs)
    logger.info(
        "Validated %d node queries in %.2fs",
        len(node_specs),
        time.perf_counter() - validate_start,
    )
    return validation_results
