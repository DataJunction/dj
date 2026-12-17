"""
Dimension + join path resolution and building functions
"""

from __future__ import annotations

import difflib
import logging
from collections.abc import Callable
from dataclasses import dataclass
from functools import lru_cache
from http import HTTPStatus
from typing import cast

from datajunction_server.construction.build_v3.materialization import (
    get_table_reference_parts_with_materialization,
)
from datajunction_server.construction.build_v3.decomposition import (
    get_base_metrics_for_derived,
    is_derived_metric,
)
from datajunction_server.construction.build_v3.dimension_refs import (
    split_dimension_ref,
)
from datajunction_server.construction.build_v3.types import (
    BuildContext,
    DecomposedMetricInfo,
    DimensionRef,
    DimensionUse,
    GrainGroup,
    JoinPath,
    ResolvedDimension,
)
from datajunction_server.construction.build_v3.utils import (
    get_short_name,
    iter_namespaced_columns,
    make_name,
)
from datajunction_server.database.dimensionlink import DimensionLink
from datajunction_server.database.node import Node, NodeType
from datajunction_server.errors import (
    DJError,
    DJException,
    DJInvalidInputException,
    DJWarning,
    ErrorCode,
)
from datajunction_server.models.dimensionlink import JoinCardinality
from datajunction_server.sql.decompose import (
    is_metric_duplication_sensitive,
    merge_inflates,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.antlr4 import parse
from datajunction_server.utils import SEPARATOR

logger = logging.getLogger(__name__)


def parse_dimension_ref(dim_ref: str) -> DimensionRef:
    """
    Parse a dimension reference string.

    Formats:
    - "v3.customer.name" -> node=v3.customer, col=name, role=None
    - "v3.customer.name[order]" -> node=v3.customer, col=name, role=order
    - "v3.date.month[customer->registration]" -> node=v3.date, col=month, role=customer->registration

    A reference without an extractable node (e.g. a bare ``status``) is
    rejected — DJ can't route the reference to a CTE without knowing the
    owning node.
    """
    from datajunction_server.errors import DJInvalidInputException

    dim_part, role = split_dimension_ref(dim_ref)

    # Split into node and column
    parts = dim_part.rsplit(SEPARATOR, 1)
    if len(parts) != 2:
        raise DJInvalidInputException(
            f"Reference `{dim_ref}` is not fully qualified. Use the "
            f"`node.column` form (e.g., `v3.order_details.status`) so DJ "
            f"can route the reference to the correct node.",
        )
    node_name, column_name = parts

    return DimensionRef(node_name=node_name, column_name=column_name, role=role)


def find_join_path(
    ctx: BuildContext,
    from_node: Node,
    target_dim_name: str,
    role: str | None = None,
    any_role: bool = False,
) -> JoinPath | None:
    """
    Find the join path from a node to a target dimension.

    Uses preloaded join paths from ctx.join_paths (populated by load_nodes).
    This is a pure in-memory lookup - no database queries.

    For single-hop joins:
        fact -> dimension (direct link)

    For multi-hop joins (role like "customer->home"):
        fact -> customer -> location

    No role means the null role: it matches only a role-free link, never a link
    that has a role. Pass ``any_role`` to take the best path whatever its role.
    A named role that no link has is never replaced by another role.

    Returns None if no path found.
    """
    if not from_node.current:  # pragma: no cover
        return None

    source_revision_id = from_node.current.id
    role_path = role or ""

    # Look up preloaded path with exact role match
    key = (source_revision_id, target_dim_name, role_path)
    links = ctx.join_paths.get(key)

    if links:
        # Path found in preloaded cache
        return JoinPath(
            links=links,
            target_dimension=links[-1].dimension,
            role=role,
        )

    # No link has this role. Only ``any_role`` takes the best path whatever
    # its role; a named role is never replaced by another.
    if not any_role:
        return None

    fallback_paths = []
    for (src_id, dim_name, stored_role), path_links in ctx.join_paths.items():
        if src_id == source_revision_id and dim_name == target_dim_name:
            fallback_paths.append((stored_role, path_links))

    if fallback_paths:
        # Prefer paths with no role (empty string) as they're the "default" link
        # Also prefer shorter paths (fewer hops) over longer ones
        fallback_paths.sort(
            key=lambda x: (len(x[1]), x[0] != "", x[0]),
        )  # Shortest path, then empty role, then alphabetical
        stored_role, path_links = fallback_paths[0]

        return JoinPath(
            links=path_links,
            target_dimension=path_links[-1].dimension,
            role=stored_role or None,
        )

    return None  # pragma: no cover


def roles_reaching_dimension(
    ctx: BuildContext,
    node_rev_id: int,
    dim_node_name: str,
) -> set[str]:
    """
    Role paths from a node revision to a dimension node, ``""`` for a role-free
    link. Read from the join paths preloaded for this build.
    """
    return {
        stored_role
        for (src_id, dim_name, stored_role) in ctx.join_paths
        if src_id == node_rev_id and dim_name == dim_node_name
    }


def can_skip_join_for_dimension(
    dim_ref: DimensionRef,
    join_path: JoinPath | None,
    parent_node: Node,
) -> tuple[bool, str | None, int]:
    """
    Check whether the trailing hops of a join path can be skipped because the
    requested column is foreign-key-aligned with a column on a closer node.

    Walks backwards through the join path, threading the requested column
    through each link's `foreign_keys_reversed` mapping. As long as the lookup
    succeeds, the corresponding join can be skipped: the column is already
    available on the previous node via FK alignment.

    Behaviors:
    - **Full skip** (single-hop or multi-hop): every hop's FK chain succeeds
      back to the parent node. The requested column resolves to a local column
      on the fact; no joins needed.
    - **Partial skip**: the chain breaks after some number of trailing hops.
      We can skip those trailing hops; the column lives on the deepest dim we
      still join to. The caller emits a reduced join path.

    Examples:
    - Single-hop full: requesting v3.customer.customer_id where the only link
      is v3.order_details.customer_id = v3.customer.customer_id. Returns
      (True, "customer_id", 1) and the caller observes 1 == len(links) → full.
    - Two-hop full: requesting v3.account.account_id where each link is on
      account_id and the fact has account_id directly. Returns (True,
      "account_id", 2) and the caller treats it as a full skip.
    - Two-hop partial: order_details -> customer -> location[home], requesting
      v3.location.location_id[home]. The link customer -> location[home]
      aligns v3.location.location_id with v3.customer.location_id, but the
      link order_details -> customer is keyed on customer_id and does not
      carry location_id further. Returns (True, "location_id", 1): skip only
      the last hop; the column lives on the customer CTE.

    Args:
        dim_ref: The parsed dimension reference
        join_path: The join path to the dimension (if any)
        parent_node: The parent/fact node

    Returns:
        ``(can_skip, local_column_short_name, num_hops_skipped)``. When
        ``can_skip`` is False, the other two values are ``None``/``0``.
        When ``num_hops_skipped == len(join_path.links)`` the column lives on
        ``parent_node`` (full skip); otherwise it lives on the dim at
        ``join_path.links[-num_hops_skipped - 1].dimension`` (partial skip).
    """
    if not join_path or not join_path.links:  # pragma: no cover
        return False, None, 0

    # Peel off trailing hops as long as the FK alignment carries the requested
    # column to the previous node. Stop as soon as a hop's FK map doesn't
    # contain the column we currently need.
    current_col_fqn = f"{dim_ref.node_name}{SEPARATOR}{dim_ref.column_name}"
    hops_skipped = 0
    for link in reversed(join_path.links):
        prev_col_fqn = link.foreign_keys_reversed.get(current_col_fqn)
        if prev_col_fqn is None:
            break
        current_col_fqn = prev_col_fqn
        hops_skipped += 1

    if hops_skipped == 0:
        return False, None, 0

    return True, get_short_name(current_col_fqn), hops_skipped


def _format_column_validation_error(
    node: Node,
    column_name: str,
    original_ref: str,
) -> str | None:
    """
    Return an error message string when ``column_name`` is not on ``node``,
    or ``None`` when the column is valid (or the node has no loaded columns).

    This batches multiple validation errors into a single exception instead
    of raising on the first failure.
    """
    if not node.current or not node.current.columns:  # pragma: no cover
        return None

    available = [col.name for col in node.current.columns]
    if column_name in available:
        return None

    suggestions = difflib.get_close_matches(column_name, available, n=3, cutoff=0.6)
    suffix = f" Did you mean: {', '.join(suggestions)}?" if suggestions else ""
    return (
        f"Column `{column_name}` does not exist on node `{node.name}` "
        f"(referenced as `{original_ref}`).{suffix}"
    )


def _resolve_filter_only_dim(
    ctx: BuildContext,
    parent_node: Node,
    dim_ref: DimensionRef,
    original_ref: str,
) -> str | None:
    """
    Resolve a filter-only dim ref via the parent's upstream lineage in a
    single BFS walk over ``ctx.parent_map``. Returns one of:

    - A column name on ``parent_node`` if the dim is resolvable there:
      either via a column-level ``dimension``/``dimension_column`` annotation
      on the parent, or via an upstream's FK link whose FK column survives
      unchanged on the parent's projection. Caller treats this as a
      full-skip (no join, filter lands on the parent CTE).

    - ``None`` if no local match. In that case, when at least one upstream's
      dim link aligns the requested column to an FK column, this function
      also *registers* a pushdown filter into the deepest reachable CTE
      (the linked transform, or the immediate transform child of a linked
      source) and marks the originating filter string consumed in
      ``ctx.pushdown_consumed_by_fact``. Caller emits no
      ``ResolvedDimension`` for the dim and skips the unreachable-dim
      error.

    Performance notes:
    - One BFS over the parent_map. No AST traversal of unrelated nodes.
    - Parsed queries are only inspected for nodes we actually need to
      inject into (linked transform, or a direct child of a linked source).
      ``ctx.get_parsed_query`` is cached.
    """
    if not parent_node.current or not parent_node.current.columns:
        return None  # pragma: no cover
    parent_cols = {col.name for col in parent_node.current.columns}
    target_fqn = f"{dim_ref.node_name}{SEPARATOR}{dim_ref.column_name}"

    # (Reference/denormalized dimensions are resolved earlier in resolve_dimensions
    # via _local_reference_dimension_column, so they never reach this function.)

    # BFS up parent_map in sorted order so resolution is deterministic across
    # processes (never set/hash order). Passthrough is only valid for DIRECT
    # parents — a transitive upstream may share a column name without sharing
    # lineage, so it goes to pushdown_candidates instead.
    direct_parents_set: set[str] = set(ctx.parent_map.get(parent_node.name, []))
    visited: set[str] = {parent_node.name}
    queue: list[str] = sorted(direct_parents_set)
    passthrough: list[tuple[Node, str]] = []
    pushdown_candidates: list[tuple[Node, str]] = []
    while queue:
        up_name = queue.pop(0)
        if up_name in visited:
            continue  # pragma: no cover
        visited.add(up_name)
        up_node = ctx.nodes.get(up_name)
        if up_node and up_node.current:  # pragma: no branch
            for link in up_node.current.dimension_links:
                if link.dimension.name != dim_ref.node_name:
                    continue
                if (link.role or None) != (dim_ref.role or None):
                    continue
                fk_fqn = link.foreign_keys_reversed.get(target_fqn)
                if fk_fqn is None:  # pragma: no cover
                    continue
                fk_col = get_short_name(fk_fqn)
                if fk_col in parent_cols and up_name in direct_parents_set:
                    passthrough.append((up_node, fk_col))
                else:
                    pushdown_candidates.append((up_node, fk_col))
        queue.extend(sorted(ctx.parent_map.get(up_name, [])))

    # One passthrough col → resolve locally. Multiple → a filter-only dim has
    # no output-column ambiguity, so apply to all: push each into its owning CTE.
    passthrough_cols = sorted({fk_col for _, fk_col in passthrough})
    if len(passthrough_cols) == 1:
        return passthrough_cols[0]
    if len(passthrough_cols) > 1:
        if _register_pushdown_into_upstream(  # pragma: no branch
            ctx,
            parent_node,
            original_ref,
            passthrough,
        ):
            ctx.pushdown_resolved_dims.add(original_ref)
        return None

    if pushdown_candidates and _register_pushdown_into_upstream(
        ctx,
        parent_node,
        original_ref,
        pushdown_candidates,
    ):
        ctx.pushdown_resolved_dims.add(original_ref)
    return None


def _register_pushdown_into_upstream(
    ctx: BuildContext,
    parent_node: Node,
    original_ref: str,
    candidates: list[tuple[Node, str]],
) -> bool:
    """
    Push each user filter referencing ``original_ref`` into the deepest
    reachable CTE for every (linked_node, fk_col) candidate. Consumed
    filter strings are recorded in ``ctx.pushdown_consumed_by_fact`` under
    ``parent_node``.

    For a linked SOURCE (no CTE of its own), the target CTE is the
    immediate child transform that selects from it; the FK column is
    aliased using that child's alias for the source. For a linked
    transform, the filter goes into that transform's own CTE on the bare
    FK column.
    """
    from datajunction_server.construction.build_v3.cte import inject_filter_into_select
    from datajunction_server.construction.build_v3.filters import parse_filter

    consumed_here = ctx.pushdown_consumed_by_fact.setdefault(parent_node.name, set())

    # Find filter strings that reference exactly this dim ref, role included.
    matching: list[str] = []
    for filter_str in ctx.dimension_filters:
        if filter_str in consumed_here:  # pragma: no cover
            continue
        try:
            f_ast = parse_filter(filter_str)
        except Exception:  # pragma: no cover
            continue
        if _filter_nodes_for_ref(f_ast, original_ref):
            matching.append(filter_str)
    if not matching:
        return False  # pragma: no cover

    # Build a children-of map lazily, only for sources we actually need.
    children_cache: dict[str, list[str]] = {}

    def children_of(node_name: str) -> list[str]:
        cached = children_cache.get(node_name)
        if cached is not None:
            return cached
        result = [
            child for child, parents in ctx.parent_map.items() if node_name in parents
        ]
        children_cache[node_name] = result
        return result

    for filter_str in matching:
        consumed = False
        for linked_node, fk_col in candidates:  # pragma: no branch
            targets = _resolve_pushdown_targets(
                ctx,
                linked_node,
                fk_col,
                children_of,
            )
            if not targets:
                continue  # pragma: no cover
            for target_name, qualifier, arm_select in targets:
                rewritten = _rewrite_filter_col_refs(
                    filter_str,
                    original_ref,
                    fk_col,
                    qualifier,
                )
                if rewritten is None:
                    continue  # pragma: no cover
                if arm_select is not None:
                    # Source lives in a scope where the normal CTE-WHERE
                    # injection wouldn't see the alias — set-op arm, CTE
                    # body, or subquery in WHERE.  Bake the filter
                    # directly into that Select.
                    inject_filter_into_select(arm_select, rewritten)
                else:
                    registered = ctx.upstream_pushdown_filters.setdefault(
                        target_name,
                        [],
                    )
                    if all(str(rewritten) != str(e) for e in registered):
                        registered.append(rewritten)
            consumed = True
        if consumed:  # pragma: no branch
            consumed_here.add(filter_str)
    return bool(consumed_here)


def _resolve_pushdown_targets(
    ctx: BuildContext,
    linked_node: Node,
    fk_col: str,
    children_of: Callable[[str], list[str]],
) -> list[tuple[str, str | None, ast.Select | None]]:
    """
    Return one ``(target_cte_name, qualifier, arm_select)`` triple per
    Table reference to the linked source in the child transform's query.

    The caller rewrites the filter once per triple (using ``qualifier``)
    and injects it at the right scope — so a self-join with two
    references to the same source produces two filter injections (one
    per alias), each landing in the Select that scans that instance.

    ``arm_select`` is ``None`` only when there's a single match in the
    top-level Select of a non-set-op body — that's the one case where
    the normal CTE-WHERE injection path can handle it.
    """
    if linked_node.type != NodeType.SOURCE:
        return [(linked_node.name, None, None)]
    all_targets: list[tuple[str, str | None, ast.Select | None]] = []
    for child_name in children_of(linked_node.name):
        child = ctx.nodes.get(child_name)
        if (
            child is None
            or child.type == NodeType.SOURCE
            or not child.current
            or not child.current.query
        ):
            continue  # pragma: no cover
        try:
            child_query = ctx.get_parsed_query(child)
        except Exception:  # pragma: no cover
            continue
        top_select = child_query.select
        if not isinstance(top_select, ast.Select):
            continue  # pragma: no cover
        # Walk every Table anywhere in the parsed query — set-op arms,
        # CTE bodies, subqueries inside WHERE/HAVING.  Collect every
        # match so a self-join (two refs to the same source) produces
        # two filter injections, one per alias.
        matches: list[tuple[str, ast.Select]] = []
        for tbl in child_query.find_all(ast.Table):
            try:
                tbl_name = tbl.name.identifier(quotes=False)
            except Exception:  # pragma: no cover
                continue
            if tbl_name != linked_node.name:
                continue
            alias = (
                tbl.alias.name if tbl.alias else linked_node.name.split(SEPARATOR)[-1]
            )
            containing_select = _enclosing_select(tbl)
            if containing_select is None:
                continue  # pragma: no cover
            matches.append((alias, containing_select))
        if not matches:
            continue  # pragma: no cover
        # Optimization: a single match in the top-level Select of a
        # non-set-op body can reuse the normal CTE-WHERE injection path
        # (it targets that same Select).
        if len(matches) == 1:
            alias, sel = matches[0]
            if sel is top_select and top_select.set_op is None:
                all_targets.append((child.name, alias, None))
                continue
        all_targets.extend((child.name, alias, sel) for alias, sel in matches)
    return all_targets


def _enclosing_select(node: ast.Node) -> ast.Select | None:
    """Walk up ``node.parent`` until a :class:`ast.Select` is reached.

    Returns the nearest enclosing Select, or ``None`` if none is found.
    Used to figure out which subquery's WHERE clause a filter must be
    injected into for a deeply nested Table reference to be addressable.
    """
    cur: ast.Node | None = getattr(node, "parent", None)
    while cur is not None:
        if isinstance(cur, ast.Select):
            return cur
        cur = getattr(cur, "parent", None)
    return None  # pragma: no cover


def _filter_nodes_for_ref(
    filter_ast: ast.Expression,
    ref: str,
) -> list[ast.Expression]:
    """Nodes in a filter naming dimension ref ``ref``, role included."""
    from datajunction_server.construction.build_v3.cte import get_column_full_name
    from datajunction_server.construction.build_v3.filters import (
        dimension_ref_of_expression,
    )

    nodes: list[ast.Expression] = [
        sub
        for sub in filter_ast.find_all(ast.Subscript)
        if dimension_ref_of_expression(sub) == ref
    ]
    for col in filter_ast.find_all(ast.Column):
        under_subscript = isinstance(col.parent, ast.Subscript)
        if not under_subscript and get_column_full_name(col) == ref:
            nodes.append(col)
    return nodes


def _rewrite_filter_col_refs(
    filter_str: str,
    ref: str,
    fk_col: str,
    qualifier: str | None,
) -> ast.Expression | None:
    """
    Parse ``filter_str`` and replace every reference to dimension ref ``ref``
    (role included, so ``v3.date.date_id[measure]`` as a whole) with
    ``[qualifier.]fk_col``. Returns the rewritten AST or ``None`` on parse
    failure.
    """
    from datajunction_server.construction.build_v3.filters import parse_filter

    try:
        rewritten = parse_filter(filter_str)
    except Exception:  # pragma: no cover
        return None
    for node in _filter_nodes_for_ref(rewritten, ref):
        new_name = (
            ast.Name(fk_col, namespace=ast.Name(qualifier))
            if qualifier
            else ast.Name(fk_col)
        )
        if node.parent is not None:  # pragma: no branch
            node.parent.replace(node, ast.Column(name=new_name), copy=False)
    return rewritten


def _local_reference_dimension_column(
    ctx: BuildContext,
    parent_node: Node,
    dim_ref: DimensionRef,
    match_role: bool = False,
) -> str | None:
    """
    Return the parent column that supplies dim_ref via a column-level dimension
    annotation (a reference / denormalized dimension), or None.

    A column tagged with a dimension node carries that dimension's attribute
    directly on the parent, so it needs no join. This mirrors the column-to-dimension
    edge that commonDimensions traverses, so discovery and the builder agree.
    Resolution uses the reliably-loaded dimension_id / dimension_column scalars plus
    the ctx id-to-name map, since the Column.dimension relationship doesn't reliably
    eager-load in this build.
    """
    if not parent_node.current or not parent_node.current.columns:  # pragma: no cover
        return None
    for col in parent_node.current.columns:
        if col.dimension_id is None:
            continue
        if ctx.reference_dimension_names.get(col.dimension_id) != dim_ref.node_name:
            continue
        # dimension_column may carry a "[role]" suffix; fall back to the column's
        # own name when unset.
        column_name, stored_role = split_dimension_ref(
            col.dimension_column or col.name,
        )
        if column_name != dim_ref.column_name:
            continue
        if match_role and stored_role != dim_ref.role:
            continue
        return col.name
    return None


def resolve_dimensions(
    ctx: BuildContext,
    parent_node: Node,
) -> list[ResolvedDimension]:
    """
    Resolve all requested dimensions to their join paths.

    Includes optimization: if the requested dimension is the join key itself,
    we skip the join and use the local column instead.

    Returns a list of ResolvedDimension objects with join path information.
    """
    resolved = []
    column_errors: list[str] = []
    role_errors: list[str] = []

    for dim in ctx.dimensions:
        dim_ref = parse_dimension_ref(dim)

        # Check if it's a local dimension (column on the parent node itself)
        # Note: A dimension with a role is not local, even if the node name matches
        # (e.g., employee[manager] requires a self-join, not a local column)
        is_local = False
        if dim_ref.node_name == parent_node.name and not dim_ref.role:
            is_local = True
        elif not dim_ref.node_name:  # pragma: no cover
            # No node specified, assume it's local
            is_local = True
            dim_ref.node_name = parent_node.name

        if is_local:
            err = _format_column_validation_error(
                parent_node,
                dim_ref.column_name,
                dim,
            )
            if err is not None:
                column_errors.append(err)
                continue
            resolved.append(
                ResolvedDimension(
                    original_ref=dim,
                    node_name=dim_ref.node_name,
                    column_name=dim_ref.column_name,
                    role=dim_ref.role,
                    join_path=None,
                    is_local=True,
                ),
            )
        else:
            # Need to find join path
            join_path = find_join_path(
                ctx,
                parent_node,
                dim_ref.node_name,
                dim_ref.role,
            )

            if not join_path and dim_ref.role:  # pragma: no cover
                # Try finding via role path
                # For "v3.date.month[customer->registration]", the target is v3.date
                # but the role path is through customer first
                role_parts = dim_ref.role.split("->")
                if len(role_parts) > 1:
                    # Multi-hop: find path through intermediate dimensions
                    join_path = find_join_path(
                        ctx,
                        parent_node,
                        dim_ref.node_name,
                        dim_ref.role,
                    )

            # Validate that we found a join path
            if not join_path:
                # Reference (denormalized) dimension: the parent may carry the
                # attribute directly on a column tagged with the dimension node, so
                # no join is needed. commonDimensions advertises these, so the
                # builder must serve them too.
                ref_col = _local_reference_dimension_column(ctx, parent_node, dim_ref)
                if ref_col is not None:
                    resolved.append(
                        ResolvedDimension(
                            original_ref=dim,
                            node_name=parent_node.name,
                            column_name=ref_col,
                            role=dim_ref.role,
                            join_path=None,
                            is_local=True,
                        ),
                    )
                    continue

                # Upstream filter-only resolution: the fact may not link to
                # this dim, but an upstream of the fact might — and if the
                # upstream's FK is preserved on the parent's projection, the
                # filter can be pushed down without any join.
                if dim in ctx.input_dimensions:
                    upstream_col = _resolve_filter_only_dim(
                        ctx,
                        parent_node,
                        dim_ref,
                        dim,
                    )
                    if upstream_col is not None:
                        ctx.skip_join_column_mapping[dim] = upstream_col
                        resolved.append(
                            ResolvedDimension(
                                original_ref=dim,
                                node_name=parent_node.name,
                                column_name=upstream_col,
                                role=dim_ref.role,
                                join_path=None,
                                is_local=True,
                            ),
                        )
                        continue
                    if dim in ctx.pushdown_resolved_dims:
                        continue
                # No role means the null role, which only a role-free link
                # satisfies. Say which roles would, instead of calling the
                # dimension unlinked.
                roles = (
                    roles_reaching_dimension(
                        ctx,
                        parent_node.current.id,
                        dim_ref.node_name,
                    )
                    if parent_node.current and not dim_ref.role
                    else set()
                )
                if roles:
                    role_errors.append(
                        f"{dim} has no role, but {dim_ref.node_name} is reachable "
                        f"from {parent_node.name} only through roles: "
                        f"{', '.join(sorted(roles))}. "
                        f"Specify one, e.g. "
                        f"{dim_ref.node_name}.{dim_ref.column_name}"
                        f"[{sorted(roles)[0]}].",
                    )
                    continue
                raise DJException(
                    http_status_code=HTTPStatus.UNPROCESSABLE_ENTITY,
                    message=f"Cannot find join path from {parent_node.name} to dimension {dim_ref.node_name}. "
                    f"Please create a dimension link between these nodes.",
                )

            # Validate column exists on the target dimension node before we
            # commit to a column reference that might never resolve.
            err = _format_column_validation_error(
                join_path.target_dimension,
                dim_ref.column_name,
                dim,
            )
            if err is not None:
                column_errors.append(err)
                continue

            # Optimization: when the requested column is FK-aligned with a
            # column on a closer node, skip the trailing joins.
            can_skip, local_col, hops_skipped = can_skip_join_for_dimension(
                dim_ref,
                join_path,
                parent_node,
            )
            ref_col = (
                None
                if dim_ref.role
                else _local_reference_dimension_column(
                    ctx,
                    parent_node,
                    dim_ref,
                    match_role=True,
                )
            )
            full_skip = hops_skipped == len(join_path.links)
            if ref_col is not None:
                # Reference (denormalized) dimension: the parent carries the
                # attribute directly, so it wins over the dimension link.
                # Keep the join path when the reference is also the join key.
                resolved.append(
                    ResolvedDimension(
                        original_ref=dim,
                        node_name=parent_node.name,
                        column_name=ref_col,
                        role=dim_ref.role,
                        join_path=None,
                        is_local=True,
                        pre_skip_join_path=(
                            join_path
                            if can_skip and full_skip and local_col == ref_col
                            else None
                        ),
                    ),
                )
            elif can_skip and local_col and full_skip:
                # Full skip: column lives on the parent fact/transform.
                # Filters referencing the dim resolve to the parent's local
                # column.
                ctx.skip_join_column_mapping[dim] = local_col
                resolved.append(
                    ResolvedDimension(
                        original_ref=dim,
                        node_name=parent_node.name,
                        column_name=local_col,
                        role=dim_ref.role,
                        join_path=None,
                        is_local=True,
                        pre_skip_join_path=join_path,
                    ),
                )
            elif can_skip and local_col and hops_skipped > 0:
                # Partial skip: keep only the leading links of the join
                # path; the column lives on the dim we stop at. We rewrite the
                # ResolvedDimension to point at that intermediate node.
                kept_links = join_path.links[:-hops_skipped]
                intermediate_dim = kept_links[-1].dimension
                reduced_path = JoinPath(
                    links=kept_links,
                    target_dimension=intermediate_dim,
                    role=join_path.role,
                )
                resolved.append(
                    ResolvedDimension(
                        original_ref=dim,
                        node_name=intermediate_dim.name,
                        column_name=local_col,
                        role=dim_ref.role,
                        join_path=reduced_path,
                        is_local=False,
                    ),
                )
            else:
                resolved.append(
                    ResolvedDimension(
                        original_ref=dim,
                        node_name=dim_ref.node_name,
                        column_name=dim_ref.column_name,
                        role=dim_ref.role,
                        join_path=join_path,
                        is_local=False,
                    ),
                )

    if column_errors or role_errors:
        raise DJInvalidInputException(
            errors=[
                DJError(code=ErrorCode.INVALID_COLUMN, message=msg)
                for msg in column_errors
            ]
            + [
                DJError(code=ErrorCode.INVALID_DIMENSION, message=msg)
                for msg in role_errors
            ],
        )

    return resolved


def resolve_metric_expression_dimensions(
    ctx: BuildContext,
    parent_node: Node,
    expressions: list[ast.Expression],
    requested_dimensions: list[ResolvedDimension],
) -> list[ResolvedDimension]:
    """
    Resolve dimension-node column refs that appear *inside* metric expressions.

    A metric's aggregate expression may reference a column on a joined
    dimension node via the fully-qualified ``<dim_node>.<column>`` form, e.g.
    ``COUNT(DISTINCT CASE WHEN ... THEN customer.days_since ELSE NULL END)``.
    When that dimension node is *not* also part of the requested grain, no join
    is generated for it, so the reference leaks into the SQL as a raw,
    unresolved node path and the engine fails with "column does not exist".

    This resolves each such dimension node as a *join-only* dimension (one per
    referenced node): it is joined and CTE-projected, but excluded from the
    SELECT projection and GROUP BY by registering its ref in
    ``ctx.input_dimensions``. The namespace rewrite in measures'
    ``_resolve_dim_namespace_refs`` then resolves the reference to the join
    alias.

    Dimension nodes already joined for the requested grain are skipped — their
    aliases are already available for the rewrite.

    Returns the list of newly resolved join-only ResolvedDimensions (empty when
    no metric expression references an unjoined dimension node).
    """
    # Dimension nodes already joined for the requested grain. A local /
    # skip-joined requested dim does not produce an alias, so only non-local
    # requested dims count as "already joined".
    already_joined: set[str] = {parent_node.name}
    for rdim in requested_dimensions:
        if not rdim.is_local:
            already_joined.add(parse_dimension_ref(rdim.original_ref).node_name)

    requested_local = {
        rdim.original_ref for rdim in requested_dimensions if rdim.is_local
    }
    extra: list[ResolvedDimension] = []
    handled_nodes: set[str] = set()
    for expr in expressions:
        for nc in iter_namespaced_columns(expr):
            if nc.node in already_joined or nc.node in handled_nodes:
                continue
            if f"{nc.node}{SEPARATOR}{nc.name}" in requested_local:
                continue  # read from the parent column
            handled_nodes.add(nc.node)

            # The referenced column itself is validated against the dimension
            # node at metric-creation time, so we only need the join path here.
            join_path = find_join_path(ctx, parent_node, nc.node, None, any_role=True)
            if not join_path:
                raise DJException(
                    http_status_code=HTTPStatus.UNPROCESSABLE_ENTITY,
                    message=(
                        f"Cannot find join path from {parent_node.name} to "
                        f"dimension {nc.node} referenced in a metric expression. "
                        f"Please create a dimension link between these nodes."
                    ),
                )

            original_ref = f"{nc.node}{SEPARATOR}{nc.name}"
            # Join the dim, but keep it out of the projection and GROUP BY.
            ctx.require_dimension(original_ref, DimensionUse.AGGREGATE_INPUT)
            extra.append(
                ResolvedDimension(
                    original_ref=original_ref,
                    node_name=nc.node,
                    column_name=nc.name,
                    role=None,
                    join_path=join_path,
                    is_local=False,
                ),
            )

    return extra


def _rewrite_column_refs_with_aliases(
    expr: ast.Node,
    left_node_name: str,
    right_node_name: str,
    left_alias: str,
    right_alias: str,
    is_self_join: bool,
    occurrence_count: list[int],
) -> None:
    """
    Recursively rewrite column references in a JOIN condition to use table aliases.

    This function walks an AST expression tree and replaces fully-qualified column
    references (e.g., "node.column") with aliased references (e.g., "t1.column").

    For regular joins where left and right nodes are different:
        - Columns matching left_node_name get rewritten with left_alias
        - Columns matching right_node_name get rewritten with right_alias

    For self-joins where both nodes are the same:
        - Uses occurrence order to assign aliases
        - First occurrence of the node name gets left_alias
        - Second occurrence gets right_alias
        - Example: "employee.manager_id = employee.employee_id"
          becomes "t1.manager_id = manager.employee_id"

    Args:
        expr: AST expression to rewrite (typically a JOIN ON clause)
        left_node_name: Full name of the left/source node (e.g., "default.orders")
        right_node_name: Full name of the right/dimension node (e.g., "default.customer")
        left_alias: Alias to use for left node columns (e.g., "t1")
        right_alias: Alias to use for right node columns (e.g., "t2" or role like "manager")
        is_self_join: True if joining a node to itself
        occurrence_count: Mutable counter for self-join occurrence tracking (modified in-place)
    """
    if isinstance(expr, ast.Column):
        if expr.name and expr.name.namespace:  # pragma: no branch
            full_name = expr.identifier()

            if is_self_join:
                # Self-join: both left and right node names are the same
                # Use occurrence order to determine which alias to apply
                if full_name.startswith(
                    left_node_name + SEPARATOR,
                ):  # pragma: no branch
                    col_name = full_name[len(left_node_name) + 1 :]
                    # First occurrence -> left_alias, subsequent -> right_alias
                    if occurrence_count[0] == 0:
                        expr.name = ast.Name(col_name, namespace=ast.Name(left_alias))
                        occurrence_count[0] += 1
                    else:
                        expr.name = ast.Name(
                            col_name,
                            namespace=ast.Name(right_alias),
                        )
            else:
                # Regular join: use node name matching to determine alias
                if full_name.startswith(left_node_name + SEPARATOR):
                    col_name = full_name[len(left_node_name) + 1 :]
                    expr.name = ast.Name(col_name, namespace=ast.Name(left_alias))
                elif full_name.startswith(
                    right_node_name + SEPARATOR,
                ):  # pragma: no branch
                    col_name = full_name[len(right_node_name) + 1 :]
                    expr.name = ast.Name(col_name, namespace=ast.Name(right_alias))

    # Recurse into child expressions
    for child in expr.children if hasattr(expr, "children") else []:
        if child:  # pragma: no branch
            _rewrite_column_refs_with_aliases(
                child,
                left_node_name,
                right_node_name,
                left_alias,
                right_alias,
                is_self_join,
                occurrence_count,
            )


def build_join_clause(
    ctx: BuildContext,
    link: DimensionLink,
    left_alias: str,
    right_alias: str,
) -> ast.Join:
    """
    Build a JOIN clause AST from a dimension link.

    Args:
        ctx: Build context
        link: The dimension link defining the join
        left_alias: Alias for the left (source) table
        right_alias: Alias for the right (dimension) table

    Returns:
        AST Join node
    """
    # Parse the join SQL to get the ON clause
    # link.join_sql looks like: "v3.order_details.customer_id = v3.customer.customer_id"
    join_sql = link.join_sql

    # Replace the original node names with aliases in the join condition
    left_node_name = link.node_revision.name
    right_node_name = link.dimension.name

    # Build a simple ON clause by parsing the join SQL
    # We'll create a binary comparison
    # CROSS JOINs have no ON condition, so join_sql may be empty/None
    on_clause = parse(f"SELECT 1 WHERE {join_sql}").select.where if join_sql else None

    # Detect self-join: when joining a dimension to itself
    is_self_join = left_node_name == right_node_name

    # Rewrite column references to use table aliases
    # For self-joins: track occurrence order (first occurrence -> left, second -> right)
    # For regular joins: match by node name (left node -> left alias, right node -> right alias)
    occurrence_count = [0]  # Mutable counter for self-join occurrence tracking
    if on_clause:  # pragma: no branch
        _rewrite_column_refs_with_aliases(
            on_clause,
            left_node_name,
            right_node_name,
            left_alias,
            right_alias,
            is_self_join,
            occurrence_count,
        )

    # Determine join type (as string for ast.Join)
    from datajunction_server.models.dimensionlink import JoinType

    join_type_str = "LEFT OUTER"  # Default
    if link.join_type == JoinType.INNER:  # pragma: no cover
        join_type_str = "INNER"
    elif link.join_type == JoinType.LEFT:
        join_type_str = "LEFT OUTER"
    elif link.join_type == JoinType.RIGHT:  # pragma: no cover
        join_type_str = "RIGHT OUTER"
    elif link.join_type == JoinType.FULL:  # pragma: no cover
        join_type_str = "FULL OUTER"
    elif link.join_type == JoinType.CROSS:  # pragma: no cover
        join_type_str = "CROSS"

    # Build the right table reference (use materialized table if available)
    # Look up full node from ctx.nodes to avoid lazy loading
    dim_node = ctx.nodes.get(link.dimension.name, link.dimension)
    right_table_parts, _ = get_table_reference_parts_with_materialization(
        ctx,
        dim_node,
    )
    right_table_name = make_name(SEPARATOR.join(right_table_parts))

    # Create the join
    right_expr: ast.Expression = cast(
        ast.Expression,
        ast.Alias(
            child=ast.Table(name=right_table_name),
            alias=ast.Name(right_alias),
        ),
    )
    join = ast.Join(
        join_type=join_type_str,
        right=right_expr,
        criteria=ast.JoinCriteria(on=on_clause) if on_clause else None,
    )

    return join


# Declared cardinalities that fan out. The default MANY_TO_ONE is not proof that a
# link is safe (it is the default, not a statement), so a link is also checked for
# whether its join binds the dimension's full primary key. See link_fanout.
UNSAFE_JOIN_CARDINALITIES = frozenset(
    {JoinCardinality.ONE_TO_MANY, JoinCardinality.MANY_TO_MANY},
)


@dataclass(frozen=True)
class FanoutLink:
    """
    A join-path link that can match one row of its node to many dimension rows.

    A link fans out when its declared cardinality says so, or when its join does not
    bind every primary key column of the dimension: then one join key value can
    match many dimension rows (a bridge joined on one side of its key is the usual
    case).
    """

    link: DimensionLink
    # The dimension's primary key columns that the join does not bind. Empty when
    # only the declared cardinality makes the link fan out.
    uncovered_key: tuple[str, ...] = ()

    @property
    def cardinality(self) -> str:
        """The declared cardinality, as its enum value."""
        return JoinCardinality(self.link.join_cardinality).value

    @property
    def key(self) -> tuple[str, str, str]:
        """(node, dimension, role) of the link; role is "" for none."""
        return (
            self.link.node_revision.name,
            self.link.dimension.name,
            self.link.role or "",
        )

    def details(self) -> dict:
        """The link and why it fans out, for warning and error debug payloads."""
        node_name, dimension_name, role = self.key
        return {
            "node": node_name,
            "dimension": dimension_name,
            "role": role or None,
            "join_cardinality": self.cardinality,
            "uncovered_primary_key": list(self.uncovered_key),
        }

    def describe(self) -> str:
        """`node -> dimension[role] (why)` for messages."""
        return describe_fanout_link(self.details())


def describe_fanout_link(details: dict) -> str:
    """`node -> dimension[role] (why)` from FanoutLink.details()."""
    role = details.get("role")
    reasons = []
    if JoinCardinality(details["join_cardinality"]) in UNSAFE_JOIN_CARDINALITIES:
        reasons.append(details["join_cardinality"])
    if details.get("uncovered_primary_key"):
        reasons.append(
            "join does not cover primary key column(s) "
            + ", ".join(details["uncovered_primary_key"]),
        )
    return (
        f"{details['node']} -> {details['dimension']}"
        f"{'[' + role + ']' if role else ''} ({'; '.join(reasons)})"
    )


def _column_of(expr: ast.Node, node_name: str) -> str | None:
    """The column name if `expr` is a column of `node_name`, else None."""
    if (
        isinstance(expr, ast.Column)
        and expr.name.namespace is not None
        and expr.name.namespace.identifier() == node_name
    ):
        return expr.name.name
    return None


def _mentions_node(expr: ast.Node, node_name: str) -> bool:
    """Whether `expr` reads any column of `node_name`."""
    return any(
        _column_of(col, node_name) is not None
        for col in [expr, *expr.find_all(ast.Column)]
    )


@lru_cache(maxsize=4096)
def join_bound_dimension_columns(
    join_sql: str,
    node_name: str,
    dimension_name: str,
) -> frozenset[str]:
    """
    The dimension columns that a link's join condition binds to one value per row
    of the joining node: an equality to an expression that does not read the
    dimension (a column of the node, or a constant).

    Only equalities in the top-level AND chain count. An equality under OR binds
    nothing, and a range condition (BETWEEN, <, >) can match many rows. For a
    self-join the right operand is the dimension side, the same occurrence rule
    build_join_clause uses to alias the two sides.
    """
    if not join_sql:
        return frozenset()
    on_clause = parse(f"SELECT 1 WHERE {join_sql}").select.where
    self_join = node_name == dimension_name
    bound: set[str] = set()
    pending: list[ast.Node | None] = [on_clause]
    while pending:
        expr = pending.pop()
        if not isinstance(expr, ast.BinaryOp):
            continue
        if expr.op in (ast.BinaryOpKind.And, ast.BinaryOpKind.LogicalAnd):
            pending.extend([expr.left, expr.right])
            continue
        if expr.op not in (ast.BinaryOpKind.Eq, ast.BinaryOpKind.NullSafeEq):
            continue
        sides = (
            [(expr.right, expr.left)]
            if self_join
            else [(expr.right, expr.left), (expr.left, expr.right)]
        )
        for dimension_side, other_side in sides:
            column = _column_of(dimension_side, dimension_name)
            if column and (self_join or not _mentions_node(other_side, dimension_name)):
                bound.add(column)
    return frozenset(bound)


def uncovered_primary_key(ctx: BuildContext, link: DimensionLink) -> tuple[str, ...]:
    """
    The primary key columns of the link's dimension that its join does not bind.

    Empty when the join binds the full key, or when the dimension declares no
    primary key (nothing to check against).
    """
    dimension = ctx.nodes.get(link.dimension.name, link.dimension)
    if dimension.current is None:  # pragma: no cover
        return ()
    primary_key = [col.name for col in dimension.current.primary_key()]
    if not primary_key:
        return ()
    bound = join_bound_dimension_columns(
        link.join_sql or "",
        link.node_revision.name,
        link.dimension.name,
    )
    return tuple(col for col in primary_key if col not in bound)


def link_fanout(ctx: BuildContext, link: DimensionLink) -> FanoutLink | None:
    """The link as a FanoutLink if it can fan out, else None."""
    uncovered = uncovered_primary_key(ctx, link)
    if uncovered or link.join_cardinality in UNSAFE_JOIN_CARDINALITIES:
        return FanoutLink(link=link, uncovered_key=uncovered)
    return None


def find_fanout_links(
    ctx: BuildContext,
    resolved_dimensions: list[ResolvedDimension],
) -> list[FanoutLink]:
    """Return the emitted join-path links that can fan out."""
    fanout: list[FanoutLink] = []
    for resolved_dim in resolved_dimensions:
        if resolved_dim.is_local or not resolved_dim.join_path:
            continue
        for link in resolved_dim.join_path.links:
            if found := link_fanout(ctx, link):
                fanout.append(found)
    return fanout


def decomposed_metric_inflates(info: DecomposedMetricInfo) -> bool:
    """
    Whether duplicated rows inflate this base metric: a component that re-adds
    duplicates on merge, or, for a metric with no components, an aggregation that
    is sensitive to duplication. The same rule check_fanout_safety applies per
    grain group.
    """
    if info.components:
        return any(merge_inflates(component.merge) for component in info.components)
    return is_metric_duplication_sensitive(info.derived_ast)


def requested_metrics_for(ctx: BuildContext, metric_names: set[str]) -> list[str]:
    """
    Map metric names found in a grain group back to the metrics the caller asked for.

    A derived metric is decomposed into its base metrics before grain grouping, so a
    grain group holds base metric nodes the caller never named. Report the requested
    metric instead. A requested base metric maps to itself, and anything that can't be
    traced back to a request is kept as-is rather than dropped.
    """
    requested: set[str] = set()
    covered: set[str] = set()
    for requested_name in ctx.metrics:
        metric_node = ctx.get_metric_node(requested_name)
        names = {requested_name}
        if is_derived_metric(ctx, metric_node):
            names.update(
                base.name for base in get_base_metrics_for_derived(ctx, metric_node)
            )
        covered.update(names)
        if names & metric_names:
            requested.add(requested_name)
    return sorted(requested | (metric_names - covered))


def check_fanout_safety(
    ctx: BuildContext,
    grain_group: GrainGroup,
    unsafe_links: list[FanoutLink],
) -> DJWarning | None:
    """
    Return a fan-out warning if this grain group aggregates a metric that row
    duplication would inflate across a fanning join.

    A fan-out link (see FanoutLink) duplicates fact rows; whether that inflates a
    given metric is decided per aggregation (see is_duplication_invariant). We warn
    rather than error: the user may know the data does not fan out. Cube
    materialization turns this warning into an error (see
    construction/build_v3/fanout.py).
    """
    if not unsafe_links:
        return None

    inflated_metrics: set[str] = {
        metric_node.name
        for metric_node, component in grain_group.components
        if merge_inflates(component.merge)
    }

    # Non-decomposable metrics have no component merge to read; their derived_ast is
    # the untouched metric query, so inspect its aggregations directly.
    inflated_metrics.update(
        info.metric_node.name
        for info in grain_group.non_decomposable_metrics
        if is_metric_duplication_sensitive(info.derived_ast)
    )

    if not inflated_metrics:
        return None

    base_metric_names = sorted(inflated_metrics)
    # Name what the caller asked for; the base metrics stay in debug for detail.
    metric_names = requested_metrics_for(ctx, inflated_metrics)
    # Role disambiguates two links to the same dimension, which would otherwise
    # collapse into one entry here.
    unique_links = {fanout.describe(): fanout for fanout in unsafe_links}
    ordered = [unique_links[text] for text in sorted(unique_links)]
    link_details = [fanout.details() for fanout in ordered]
    link_descriptions = [fanout.describe() for fanout in ordered]
    metrics_str = ", ".join(metric_names)
    links_str = "; ".join(link_descriptions)
    # The join isn't necessarily one the caller asked for -- a filter or the metric
    # expression itself can pull it in -- so name the link rather than blaming the
    # requested dimensions.
    message = (
        f"Possible fan-out: metric(s) {metrics_str} aggregate across a fan-out "
        f"link [{links_str}]. One {grain_group.parent_node.name} row matches many "
        f"dimension rows, so the result may be inflated by duplicated fact rows. "
        f"The join may come from a requested dimension, a filter, or the metric "
        f"expression itself. If a filter constrains the relationship to be "
        f"effectively one-to-one this result is correct; otherwise drop the "
        f"reference to the offending dimension(s), or correct the link: set its "
        f"cardinality if the relationship is not actually one-to-many or "
        f"many-to-many, and join on the dimension's full primary key."
    )
    return DJWarning(
        code=ErrorCode.FANOUT_RISK,
        message=message,
        debug={
            # Requested metrics; base_metrics names the aggregations that actually
            # inflate, which differs from metrics for a derived metric.
            "metrics": metric_names,
            "base_metrics": base_metric_names,
            "links": link_details,
            "parent": grain_group.parent_node.name,
        },
    )
