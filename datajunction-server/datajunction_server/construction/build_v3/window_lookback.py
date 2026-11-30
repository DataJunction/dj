from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, cast

from datajunction_server.errors import DJInvalidInputException
from datajunction_server.models.node import NodeType
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.antlr4 import parse

if TYPE_CHECKING:
    from datajunction_server.construction.build_v3.types import (
        BuildContext,
        GeneratedSQL,
    )


@dataclass
class WindowLookback:
    """Extent + order column read off a window-frame metric expression."""

    extent: int  # N from "N PRECEDING"
    order_column: ast.Column  # the OVER(ORDER BY <col>) column
    agg_name: str  # upper-cased window aggregation function name


@dataclass
class WindowLookbackPlan:
    """State produced by apply_live_window_lookback for post-build consumers."""

    # (output_col_name, low_expr, high_expr) — the original narrow predicate to
    # re-apply above the window so lookback seed rows don't leak into the result.
    output_restrictions: list[tuple[str, ast.Expression, ast.Expression]]
    # (output_col, spine_physical, spine_key_col, offset_low_ref, high_expr) —
    # each drives a base_metrics densification in densify_window_base_metrics.
    densify_specs: list[tuple[str, str, str, ast.Expression, ast.Expression]]
    # Named scalar CTEs (one per order column) to prepend to result.ctes so
    # the ranked offset subquery is evaluated once, shared by both the fact scan
    # and the densify spine.
    offset_ctes: list[ast.Query]


def read_window_lookback(expr: ast.Function) -> WindowLookback | None:
    """
    Read the lookback extent + order column from a window-frame function.
    Returns None if `expr` has no OVER clause with a row/range frame whose
    start is "<N> PRECEDING" over a single ORDER BY column.
    """
    over = getattr(expr, "over", None)
    if over is None or over.window_frame is None or not over.order_by:
        return None
    frame = over.window_frame
    if frame.start is None or frame.start.stop != "PRECEDING":
        return None
    try:
        extent = int(frame.start.start)
    except (TypeError, ValueError):
        return None
    order_expr = over.order_by[0].expr
    if not isinstance(order_expr, ast.Column):
        return None
    return WindowLookback(
        extent=extent,
        order_column=order_expr,
        agg_name=expr.name.name.upper(),
    )


def validate_window_lookback(wl: WindowLookback, order_is_sequence_dim: bool) -> None:
    """Raise DJInvalidInputException if this window metric is unsupported in v1."""
    if not order_is_sequence_dim:
        raise DJInvalidInputException(
            message=(
                f"Window metric orders by '{wl.order_column.name.name}', which is not an "
                "orderable sequence dimension. Window metrics must order by an orderable "
                "sequence dimension (e.g. a date dimension)."
            ),
        )


def build_densify_join(
    agg_query: ast.Expression,
    on: ast.Expression,
) -> ast.Join:
    """
    LEFT JOIN the original per-grain aggregation (``agg_query``, the join's right
    side) onto the dense spine so every spine cell gets a row -- gap cells have a
    NULL right side, later 0-filled. ``on`` is the full join predicate equating
    the spine's grain columns (order column + any cohort columns) to the
    aggregation's matching columns.
    """
    return ast.Join(
        join_type="LEFT",
        right=agg_query,
        criteria=ast.JoinCriteria(on=on),
    )


def _agg_copy(select: ast.Select, alias: str) -> ast.Query:
    """
    A fresh parenthesized subquery over a DEEP COPY of the aggregation select,
    used as the FROM of a cohort's DISTINCT-domain query. Copying avoids sharing
    the AST node with the LEFT join's ``__agg`` right side (which would corrupt
    re-parenting / printing).
    """
    sub = ast.Query(select=select.copy(), ctes=[])
    sub.parenthesized = True
    sub.alias = ast.Name(alias)
    sub.as_ = True
    return sub


def zero_fill(measure_expr: ast.Expression) -> ast.Function:
    """Wrap an additive measure in COALESCE(measure, 0) for densified gap rows."""
    return ast.Function(ast.Name("COALESCE"), args=[measure_expr, ast.Number(0)])


def build_scan_bounds(
    col_ref: ast.Expression,
    high_expr: ast.Expression,
    offset_low_expr: ast.Expression,
) -> ast.Between:
    """
    Scan filter for the densified series: BETWEEN (lower − N) AND upper.
    `offset_low_expr` is the value N positions before the requested lower,
    resolved by the caller against the sequence dimension's order.
    """
    return ast.Between(expr=col_ref, low=offset_low_expr, high=high_expr)


def build_output_restriction(
    col_ref: ast.Expression,
    low_expr: ast.Expression,
    high_expr: ast.Expression,
) -> ast.Between:
    """The originally-requested predicate, re-applied ABOVE the window so the
    lookback rows used to seed the frame do not leak into the result."""
    return ast.Between(expr=col_ref, low=low_expr, high=high_expr)


def resolve_offset_low(
    dim_table: ast.Table,
    order_col_name: str,
    lower_expr: ast.Expression,
    extent: int,
) -> ast.Expression:
    """
    Scalar expression for "the value `extent` positions before `lower`" in the
    sequence dimension's order, built as a ranked scalar subquery so it works for
    any orderable sequence dimension (not just arithmetic ones):

        (SELECT MIN(__o.<col>) FROM (
            SELECT <col> FROM <dim> WHERE <col> <= <lower>
            ORDER BY <col> DESC LIMIT <extent + 1>
         ) __o)
    """
    tbl = dim_table.name.name
    sql = (
        f"SELECT (SELECT MIN(__o.{order_col_name}) FROM ("
        f"SELECT {order_col_name} FROM {tbl} "
        f"WHERE {order_col_name} <= {lower_expr!s} "
        f"ORDER BY {order_col_name} DESC LIMIT {extent + 1}"
        f") __o)"
    )
    return cast(ast.Expression, parse(sql).select.projection[0])


def _build_offset_cte(
    dim_table: ast.Table,
    order_col_name: str,
    lower_expr: ast.Expression,
    extent: int,
) -> tuple[ast.Query, ast.Expression]:
    """
    Build a named scalar CTE ``__wl_low_<col>`` that computes the offset once,
    and a scalar subquery reference to read it back.

    The CTE wraps the ranked subquery from :func:`resolve_offset_low` so the
    offset is evaluated a single time at runtime; both the fact scan filter and
    the densify spine share the same CTE reference.
    """
    tbl = dim_table.name.name
    cte_name = f"__wl_low_{order_col_name}"
    body_sql = (
        f"SELECT (SELECT MIN(__o.{order_col_name}) FROM ("
        f"SELECT {order_col_name} FROM {tbl} "
        f"WHERE {order_col_name} <= {lower_expr!s} "
        f"ORDER BY {order_col_name} DESC LIMIT {extent + 1}"
        f") __o) AS low_val"
    )
    cte_q = ast.Query(select=parse(body_sql).select, ctes=[])
    cte_q.to_cte(ast.Name(cte_name))
    ref_expr = cast(
        ast.Expression,
        parse(f"SELECT (SELECT low_val FROM {cte_name})").select.projection[0],
    )
    return cte_q, ref_expr


def _read_lookback_role_aware(
    func: ast.Function,
) -> tuple[WindowLookback, str | None] | None:
    """
    Wrap :func:`read_window_lookback` so a role-qualified order column
    (``ORDER BY v3.date.date_id[order]``, parsed as a ``Subscript`` over a
    ``Column``) is read correctly, returning the resolved ``WindowLookback``
    plus the role string (``"order"``) when present.

    The contract :func:`read_window_lookback` only recognizes a bare
    ``ast.Column`` order expression; the live query path routinely carries a
    role subscript, so this adapter normalizes that shape without changing the
    contract.
    """
    over = getattr(func, "over", None)
    if over is None or not over.order_by:
        return None
    order_expr = over.order_by[0].expr

    role: str | None = None
    if isinstance(order_expr, ast.Subscript) and isinstance(
        order_expr.expr,
        ast.Column,
    ):
        # Re-parent the inner Column onto a temporary copy of the function so
        # read_window_lookback sees a bare Column, then restore.
        role = str(order_expr.index)
        original = over.order_by[0].expr
        over.order_by[0].expr = order_expr.expr
        try:
            wl = read_window_lookback(func)
        finally:
            over.order_by[0].expr = original
        return (wl, role) if wl else None

    wl = read_window_lookback(func)
    return (wl, None) if wl else None


class _UnboundableFilter(Exception):
    """A filter on the order column that cannot become a window bound."""


_FLIPPED_OPS = {
    ast.BinaryOpKind.Eq: ast.BinaryOpKind.Eq,
    ast.BinaryOpKind.Gt: ast.BinaryOpKind.Lt,
    ast.BinaryOpKind.GtEq: ast.BinaryOpKind.LtEq,
    ast.BinaryOpKind.Lt: ast.BinaryOpKind.Gt,
    ast.BinaryOpKind.LtEq: ast.BinaryOpKind.GtEq,
}


def _column_ref(expr: ast.Node) -> tuple[str, str | None] | None:
    """Read ``(node.column, role)`` from ``col`` or ``col[role]``."""
    role = None
    if isinstance(expr, ast.Subscript):
        role = str(expr.index)
        expr = expr.expr
    if isinstance(expr, ast.Column):
        return expr.identifier(False), role
    return None


def _step_strict_bound(value: ast.Expression, step: int) -> ast.Number:
    """Turn a strict integer bound into the equivalent inclusive one."""
    if isinstance(value, ast.Number) and isinstance(value.value, int):
        return ast.Number(value.value + step)
    raise _UnboundableFilter()


def _order_filter_bounds(
    filter_ast: ast.Expression,
    order_ref: tuple[str, str | None],
) -> tuple[ast.Expression | None, ast.Expression | None] | None:
    """
    Read (low, high) inclusive bounds off a filter on the order column, or
    None if the filter does not mention it. ``order_ref`` is the order
    column's ``(node.column, role)``; a filter on another role of the same
    column is not a bound.

    Supports the shapes the live path needs to expand:
      - ``col = R``             -> (R, R)            (a self-contained point)
      - ``col BETWEEN A AND B`` -> (A, B)            (a self-contained range)
      - ``col >= A`` / ``col > A`` -> (A, None)      (a low-only partial bound)
      - ``col <= B`` / ``col < B`` -> (None, B)      (a high-only partial bound)

    A strict integer bound moves by one to stay inclusive. Raises
    :class:`_UnboundableFilter` for a strict non-integer bound or a comparison
    that buries the column in a larger expression.

    Partial bounds (one side ``None``) let the caller stitch a range expressed
    as two separate filter strings (``col >= A`` and ``col <= B``) into a single
    ``[A, B]`` extent. The caller is responsible for combining them.
    """
    # Columns inside a role subscript belong to the roled reference.
    subscripts = list(filter_ast.find_all(ast.Subscript))
    inside_subscript = {id(n.expr) for n in subscripts} | {
        id(n.index) for n in subscripts
    }
    mentions = (
        _column_ref(node) == order_ref
        for node in [
            *subscripts,
            *(
                c
                for c in filter_ast.find_all(ast.Column)
                if id(c) not in inside_subscript
            ),
        ]
    )
    if not any(mentions):
        return None

    if (
        isinstance(filter_ast, ast.Between)
        and _column_ref(filter_ast.expr) == order_ref
    ):
        return filter_ast.low, filter_ast.high

    if isinstance(filter_ast, ast.BinaryOp) and filter_ast.op in _FLIPPED_OPS:
        left_is_col = _column_ref(filter_ast.left) == order_ref
        if not left_is_col and _column_ref(filter_ast.right) != order_ref:
            # The column sits inside a larger expression, e.g. ``f(col) = R``.
            raise _UnboundableFilter()
        # Read the filter as ``col <op> value``.
        op = filter_ast.op if left_is_col else _FLIPPED_OPS[filter_ast.op]
        value = filter_ast.right if left_is_col else filter_ast.left
        if op == ast.BinaryOpKind.Eq:
            return value, value
        if op == ast.BinaryOpKind.Gt:
            value = _step_strict_bound(value, 1)
        if op == ast.BinaryOpKind.Lt:
            value = _step_strict_bound(value, -1)
        if op in (ast.BinaryOpKind.Gt, ast.BinaryOpKind.GtEq):
            return value, None
        return None, value

    return None


def _is_static_literal_bound(expr: ast.Expression | None) -> bool:
    """
    True when ``expr`` is a static literal we can safely interpolate into the
    offset subquery (see :func:`resolve_offset_low`, which renders the lower
    bound via ``str(...)``) and reason about for reconciliation.

    Only numbers and strings qualify. A non-literal bound (``func(col) = R``, a
    column reference, an arithmetic expression, etc.) must NOT be stitched: we
    cannot statically compare it against another bound nor splice it into the
    ranked offset subquery, so the caller bails on expansion and leaves the
    user's filters untouched.
    """
    return isinstance(expr, (ast.Number, ast.String))


def _tighter_bound(
    current: ast.Expression | None,
    candidate: ast.Expression,
    *,
    keep_max: bool,
) -> ast.Expression | None:
    """
    Reconcile two same-side bounds to the TIGHTEST one. For a lower bound keep
    the MAX (``keep_max=True``); for an upper bound keep the MIN. Comparison is
    only defined for two ``ast.Number`` literals (compared on ``.value``).

    Returns the retained bound, or ``None`` to signal "cannot compare
    statically -> bail" when either side is not a comparable numeric literal.
    The first observed bound (``current is None``) is accepted as-is, but only
    if it is itself a comparable literal.
    """
    if current is None:
        return candidate if isinstance(candidate, ast.Number) else None
    if not isinstance(current, ast.Number) or not isinstance(candidate, ast.Number):
        return None
    if keep_max:
        return current if current.value >= candidate.value else candidate
    return current if current.value <= candidate.value else candidate


def _dimension_physical_table(
    ctx: BuildContext,
    dim_node,
) -> str | None:
    """
    Resolve the physical (``catalog.schema.table``) source for a sequence
    dimension so the offset subquery can reference it directly.

    Returns the dimension's own physical table when it is itself a source, or
    the physical table of the single source its query reads from. Returns None
    when the dimension's domain cannot be reduced to one physical table.
    """
    from datajunction_server.construction.build_v3.cte import (
        get_table_references_from_ast,
    )
    from datajunction_server.construction.build_v3.materialization import (
        get_physical_table_name,
    )
    from datajunction_server.models.node import NodeType as _NT

    if dim_node.type == _NT.SOURCE:  # pragma: no cover
        return get_physical_table_name(dim_node)

    if not dim_node.current or not dim_node.current.query:  # pragma: no cover
        return None

    query_ast = ctx.get_parsed_query(dim_node)
    refs = get_table_references_from_ast(query_ast)
    source_tables = []
    for ref in refs:
        ref_node = ctx.nodes.get(ref)
        if ref_node and ref_node.type == _NT.SOURCE:
            physical = get_physical_table_name(ref_node)
            if physical:  # pragma: no branch
                source_tables.append(physical)
    if len(source_tables) == 1:
        return source_tables[0]
    return None  # pragma: no cover


def apply_live_window_lookback(ctx: BuildContext) -> WindowLookbackPlan | None:
    """
    Live frame-aware lookback adapter (mirror of the cube-side
    :func:`build_temporal_filter`).

    When a requested metric carries a row/range window frame
    (``... OVER (ORDER BY <date> ROWS BETWEEN N PRECEDING AND CURRENT ROW)``)
    *and* the query is filtered to a narrow range on that order dimension, a
    naive build pushes the narrow predicate into the scan — starving the frame
    of its N preceding rows and producing wrong results.

    This adapter rewrites the build so that:

    1. The *scan* is expanded to ``[R - N, R]``: a
       ``fk_col BETWEEN <offset_low> AND <high>`` predicate (``offset_low`` =
       the value N positions before the requested low, resolved against the
       order dimension via :func:`resolve_offset_low`) is injected directly
       into the fact's scan CTE through ``ctx.upstream_pushdown_filters``. The
       original narrow predicate is marked consumed so neither the scan nor the
       windowed query re-applies it.
    2. The originally-requested predicate is recorded on ``ctx`` so it can be
       re-applied ABOVE the window (in a wrapper SELECT) — never in the
       windowed query's own WHERE, which SQL evaluates *before* the window and
       would re-starve the frame.

    The requested range may arrive as a single self-contained filter
    (``= R`` or ``BETWEEN A AND B``) or as several one-sided filters
    (``>= A`` and ``<= B``) on the same order column. Multiple bounds on the
    same side are reconciled to the tightest (max of lows, min of highs).

    Several conditions cause this adapter to **bail** for an order column —
    leaving every one of its filters intact and *un-consumed* so the standard
    pushdown re-enforces them (the window may then be starved, the documented
    safe fallback, rather than silently dropping a constraint):

    - any matching bound on the order column is a non-literal expression
      (it must not be interpolated into the offset subquery), or
    - two same-side bounds are not both statically comparable literals.

    The invariant: a filter is consumed only when its constraint is guaranteed
    to be re-applied by the output restriction. All ``ctx`` mutation is deferred
    until after the bail/validation gates so a bail never leaves partial state.

    No-op when no requested metric has a window frame, or when no filter
    constrains the frame's order column.
    """
    from datajunction_server.construction.build_v3.cte import has_window_function
    from datajunction_server.construction.build_v3.dimensions import (
        can_skip_join_for_dimension,
        find_join_path,
        parse_dimension_ref,
    )
    from datajunction_server.construction.build_v3.filters import parse_filter
    from datajunction_server.construction.build_v3.utils import make_column_ref

    # Collect window-frame lookbacks across all decomposed metrics, keyed by the
    # order dimension ref. Multiple frames on the same order column collapse to
    # the maximum extent (the widest scan that satisfies every frame).
    max_extent_by_order: dict[str, int] = {}
    sample_wl_by_order: dict[str, WindowLookback] = {}
    for decomposed in ctx.decomposed_metrics.values():
        combiner = decomposed.combiner_ast
        if not has_window_function(combiner):
            continue
        for func in combiner.find_all(ast.Function):
            if not func.over:
                continue
            read = _read_lookback_role_aware(func)
            if read is None:
                continue
            # COUNT DISTINCT and other semi-additive measures can't be pre-aggregated
            # and then windowed — the trailing-window expansion collapses to one row
            # per grain before applying the window, which double-counts entities that
            # appear on multiple days. LAG/LEAD metrics are fine because they don't
            # go through scan expansion.
            if not decomposed.is_fully_decomposable:
                raise DJInvalidInputException(
                    message=(
                        f"Window metric '{decomposed.metric_node.name}' is not yet supported "
                        "on the live path. The trailing-window expansion pre-aggregates to one "
                        "row per grain before applying the window; metrics like COUNT DISTINCT "
                        "require operating on raw rows instead."
                    ),
                )
            wl, role = read
            # Build the order dimension ref (node.column[role]) so downstream
            # resolution matches the user's filter/dimension reference.
            order_ref = str(wl.order_column)
            if role:
                order_ref = f"{order_ref}[{role}]"
            max_extent_by_order[order_ref] = max(
                max_extent_by_order.get(order_ref, 0),
                wl.extent,
            )
            sample_wl_by_order.setdefault(order_ref, wl)

    if not max_extent_by_order:
        return None

    output_restrictions: list[tuple[str, ast.Expression, ast.Expression]] = []
    densify_specs: list[tuple[str, str, str, ast.Expression, ast.Expression]] = []
    offset_ctes: list[ast.Query] = []

    for order_ref, extent in max_extent_by_order.items():
        parsed_order = parse_dimension_ref(order_ref)
        order_node_name = parsed_order.node_name
        order_col_name = parsed_order.column_name
        wl = sample_wl_by_order[order_ref]

        # Validate: the order column must resolve to a loaded dimension node
        # (an orderable sequence dimension) and the agg must be additive.
        order_node = ctx.nodes.get(order_node_name)
        order_is_sequence_dim = (
            order_node is not None and order_node.type == NodeType.DIMENSION
        )
        validate_window_lookback(wl, order_is_sequence_dim)

        # Find the dimension filter(s) constraining the order column. We match
        # on the *column* name since the user expresses the filter on the
        # dimension ref (e.g. "v3.date.date_id = 20240131"). A range may be
        # expressed as TWO separate filter strings (``col >= A`` and
        # ``col <= B``); we collect partial bounds across all matching filters
        # and stitch them into a single ``[low, high]`` extent.
        #
        # Reconcile (rather than last-write-wins) across every matching filter:
        # keep the TIGHTEST lower bound (MAX) and the TIGHTEST upper bound (MIN).
        # If any bound is a non-literal expression, or two same-side literal
        # bounds cannot be statically compared, BAIL on expansion for this order
        # column -- leaving ALL its filters intact and un-consumed so the normal
        # filter pushdown still enforces every constraint. We never pop a filter
        # whose constraint we are not going to re-apply above the window.
        target_indices: list[int] = []
        low_expr: ast.Expression | None = None
        high_expr: ast.Expression | None = None
        bail = False
        for idx, filter_str in enumerate(ctx.dimension_filters):
            filter_ast = parse_filter(filter_str)
            try:
                found = _order_filter_bounds(
                    filter_ast,
                    (f"{order_node_name}.{order_col_name}", parsed_order.role),
                )
            except _UnboundableFilter:
                bail = True
                break
            if found is None:
                continue
            found_low, found_high = found
            # Any non-literal bound on the order column poisons expansion: we
            # cannot interpolate it into the offset subquery nor compare it.
            if (found_low is not None and not _is_static_literal_bound(found_low)) or (
                found_high is not None and not _is_static_literal_bound(found_high)
            ):
                bail = True
                break
            if found_low is not None:
                reconciled = _tighter_bound(low_expr, found_low, keep_max=True)
                if reconciled is None:
                    bail = True
                    break
                low_expr = reconciled
            if found_high is not None:
                reconciled = _tighter_bound(high_expr, found_high, keep_max=False)
                if reconciled is None:
                    bail = True
                    break
                high_expr = reconciled
            target_indices.append(idx)

        if bail:
            # Leave every filter on this order column intact and un-consumed.
            continue

        if not target_indices or low_expr is None or high_expr is None:
            # No fully-bounded predicate on the order column -> nothing to
            # expand; the unbounded scan already feeds the frame correctly.
            # (A lone one-sided predicate, e.g. only ``col >= A``, has no upper
            # bound to anchor the expansion and is left untouched.)
            continue

        # Resolve the order dimension's physical source table so the offset
        # subquery is self-contained (mirrors build_temporal_filter referencing
        # the dimension's table directly rather than depending on CTE emission
        # order -- the dimension's own CTE is typically elided when the request
        # resolves the order column to the fact's join key).
        assert order_node is not None  # validated above
        dim_physical = _dimension_physical_table(ctx, order_node)
        if dim_physical is None:
            continue  # pragma: no cover
        dim_table = ast.Table(name=ast.Name(dim_physical))

        offset_cte, offset_low = _build_offset_cte(
            dim_table,
            order_col_name,
            low_expr,
            extent,
        )
        offset_ctes.append(offset_cte)

        # Map the order dimension to each fact's foreign-key column and the
        # scan node that exposes it (mirror build_temporal_filter). The expanded
        # scan predicate is injected directly into that scan CTE as raw AST via
        # ctx.upstream_pushdown_filters -- NOT as a dimension-ref filter string,
        # because the offset subquery's internal columns (e.g. __o.<col>) are not
        # routable by the dimension-filter resolver.
        injected_any = False
        for metric_group in ctx.metric_groups:
            fact_node = metric_group.parent_node
            order_path = find_join_path(
                ctx,
                fact_node,
                order_node_name,
                parsed_order.role,
            )
            if order_path is None:
                continue
            # Resolve the sequence column along the selected path, just as
            # dimension planning does. A different date role must never add a
            # second scan predicate; non-key columns cannot filter the fact.
            _, fk_col_name, skipped = can_skip_join_for_dimension(
                parsed_order,
                order_path,
                fact_node,
            )
            if fk_col_name is None or skipped != len(order_path.links):
                continue
            scan_filter = build_scan_bounds(
                make_column_ref(fk_col_name),
                high_expr,
                offset_low,
            )
            ctx.upstream_pushdown_filters.setdefault(
                fact_node.name,
                [],
            ).append(scan_filter)
            injected_any = True

        if not injected_any:
            # Could not reach the order dimension from any fact -> leave the
            # original filter in place (no expansion, no restriction).
            continue

        # The original narrow predicate(s) must NOT be pushed into the scan or
        # the windowed query's WHERE (both would re-starve the frame). Remove
        # them from the dimension filters and mark them consumed so the measures
        # layer skips them. Pop in descending index order so earlier indices stay
        # valid as we mutate the list.
        for idx in sorted(target_indices, reverse=True):
            consumed = ctx.dimension_filters.pop(idx)
            ctx.pushdown_consumed_filters.add(consumed)

        # Record the original predicate to be applied ABOVE the window. The
        # windowed projection aliases a role-qualified order dimension as
        # ``<column>_<role>`` (e.g. ``date_id_order``); plain dimensions keep
        # the bare column name. The wrapper re-qualifies this to the inner
        # subquery alias.
        output_col_name = (
            f"{order_col_name}_{parsed_order.role}"
            if parsed_order.role
            else order_col_name
        )
        output_restrictions.append((output_col_name, low_expr, high_expr))

        # Record a densification spec so the per-date grain relation the window
        # reads (the ``base_metrics`` CTE) can be rewritten into a DENSE series:
        # the existing per-date aggregation LEFT-joined onto the sequence
        # dimension's complete date domain over [offset_low, high], with additive
        # measures 0-filled on gap rows. Without this, ``ROWS BETWEEN N PRECEDING``
        # counts physical fact rows, so a sparse fact gives wrong trailing values.
        densify_specs.append(
            (output_col_name, dim_physical, order_col_name, offset_low, high_expr),
        )

    return (
        WindowLookbackPlan(output_restrictions, densify_specs, offset_ctes)
        if output_restrictions
        else None
    )


def densify_window_base_metrics(
    result: GeneratedSQL,
    plan: WindowLookbackPlan | None,
) -> None:
    """
    Rewrite the retained window-input CTE (the per-date grain relation the live
    window reads from) into a DENSE series so ``ROWS BETWEEN N PRECEDING``
    counts calendar positions rather than physical fact rows.

    For each densification spec recorded by :func:`apply_live_window_lookback`,
    the existing ``base_metrics`` SELECT (the per-grain aggregation) is wrapped as
    an inner ``__agg`` subquery and LEFT-joined onto a spine -- the dense grain.

    When the only group-by dimension is the order column, the spine is the
    sequence dimension's complete date domain over the expanded scan range
    ``[offset_low, high]``::

        base_metrics AS (
          SELECT __spine.<key> AS <order_col>, COALESCE(__agg.<m>, 0) AS <m>, ...
          FROM (SELECT DISTINCT <key> FROM <dim>
                WHERE <key> BETWEEN <offset_low> AND <high>) __spine
          LEFT JOIN (<original base_metrics select>) __agg
                 ON __spine.<key> = __agg.<order_col>
        )

    When the window is grouped by the order column AND one or more cohort
    dimensions (e.g. ``(date x category)``), the spine is the CROSS PRODUCT of the
    date domain with the DISTINCT cohort values present in the aggregation, so
    every ``(date, cohort)`` cell exists and each ``PARTITION BY <cohort>`` frame
    counts calendar positions per cohort. Cohort dimensions pass through from the
    spine (they are NOT 0-filled); only the additive measures are
    ``COALESCE(measure, 0)``::

        base_metrics AS (
          SELECT __spine.<key> AS <order_col>,
                 __spine.<cohort> AS <cohort>,
                 COALESCE(__agg.<m>, 0) AS <m>, ...
          FROM (
            SELECT __d.<key>, __c.<cohort>
            FROM (SELECT DISTINCT <key> FROM <dim>
                  WHERE <key> BETWEEN <offset_low> AND <high>) __d
            CROSS JOIN (SELECT DISTINCT <cohort>
                        FROM (<original base_metrics select>)) __c
          ) __spine
          LEFT JOIN (<original base_metrics select>) __agg
                 ON __spine.<key> = __agg.<order_col>
                AND __spine.<cohort> = __agg.<cohort>
        )

    Dimensions vs measures are classified off the aggregation's own projection:
    a projection that wraps an aggregate (``is_aggregation()``) is a measure to
    0-fill; every non-aggregation projection is a group-by dimension (the one
    aliased ``output_col_name`` is the order column; the rest are cohort dims).

    The generator supplies the CTE directly; its allocated alias may differ
    from ``base_metrics`` when that name is already occupied.

    No-op when no densification spec or window-input CTE was registered.
    """
    if plan is None or not plan.densify_specs:
        return

    # Prepend the offset CTEs so the ranked subquery is defined before the fact
    # scan CTEs that reference it (CTE forward-references are not legal in Trino).
    result.query.ctes = plan.offset_ctes + list(result.query.ctes)

    base_metrics_cte = result.window_base_metrics_cte
    if base_metrics_cte is None:
        return

    spine_alias = "__spine"
    agg_alias = "__agg"

    for (
        output_col_name,
        spine_physical,
        spine_key_col,
        offset_low,
        high_expr,
    ) in plan.densify_specs:
        original_select = base_metrics_cte.select

        # Classify the aggregation's projections off its OWN shape: a projection
        # that wraps an aggregate is a measure to 0-fill; every non-aggregation
        # projection is a group-by dimension. Among the dimensions, the one
        # aliased ``output_col_name`` is the order column; the rest are cohort
        # dimensions that must be cross-producted and passed through (NOT 0-filled).
        cohort_cols: list[str] = []
        measure_cols: list[str] = []
        for proj in original_select.projection:
            alias_name = proj.alias_or_name.name  # type: ignore[union-attr]
            if alias_name == output_col_name:
                continue  # the order column, handled explicitly
            if proj.is_aggregation():  # type: ignore[union-attr]
                measure_cols.append(alias_name)
            else:
                cohort_cols.append(alias_name)

        # The inner per-grain aggregation becomes the right side of the LEFT join,
        # aliased ``__agg``.  A second copy feeds each cohort's DISTINCT domain.
        agg_query = ast.Query(select=original_select, ctes=[])
        agg_query.parenthesized = True
        agg_query.alias = ast.Name(agg_alias)
        agg_query.as_ = True

        # The date axis: DISTINCT domain values of the sequence dimension over the
        # expanded scan range.  Built with the dimension's physical table so it is
        # self-contained (mirrors resolve_offset_low / the scan injection).
        date_axis = parse(
            f"SELECT DISTINCT {spine_key_col} FROM {spine_physical}",
        ).select
        date_axis.where = build_scan_bounds(
            ast.Column(name=ast.Name(spine_key_col)),
            high_expr,
            offset_low,
        )

        if cohort_cols:
            # Cross-product spine: the date axis CROSS JOIN'd with the DISTINCT
            # cohort tuple actually present in the aggregation, so every
            # (date x cohort) cell exists. Each cohort domain reads from a fresh
            # copy of the aggregation select.
            date_axis_sub = ast.Query(select=date_axis, ctes=[])
            date_axis_sub.parenthesized = True
            date_axis_sub.alias = ast.Name("__d")
            date_axis_sub.as_ = True

            cohort_distinct = ast.Select(
                projection=[ast.Column(name=ast.Name(c)) for c in cohort_cols],
                from_=ast.From(
                    relations=[
                        ast.Relation(
                            primary=_agg_copy(
                                cast(ast.Select, original_select),
                                agg_alias,
                            ),
                        ),
                    ],
                ),
            )
            cohort_distinct.quantifier = "DISTINCT"
            cohort_sub = ast.Query(select=cohort_distinct, ctes=[])
            cohort_sub.parenthesized = True
            cohort_sub.alias = ast.Name("__c")
            cohort_sub.as_ = True

            cross_join = ast.Join(join_type="CROSS", right=cohort_sub)
            spine_inner = ast.Select(
                projection=[
                    ast.Column(
                        name=ast.Name(spine_key_col),
                        _table=ast.Table(name=ast.Name("__d")),
                    ),
                    *[
                        ast.Column(
                            name=ast.Name(c),
                            _table=ast.Table(name=ast.Name("__c")),
                        )
                        for c in cohort_cols
                    ],
                ],
                from_=ast.From(
                    relations=[
                        ast.Relation(
                            primary=date_axis_sub,
                            extensions=[cross_join],
                        ),
                    ],
                ),
            )
            spine_select: ast.SelectExpression = spine_inner
        else:
            spine_select = date_axis

        spine_subquery = ast.Query(select=spine_select, ctes=[])
        spine_subquery.parenthesized = True
        spine_subquery.alias = ast.Name(spine_alias)
        spine_subquery.as_ = True

        # LEFT JOIN agg onto the spine on the order column AND every cohort column:
        # __spine.<key> = __agg.<order_col> AND __spine.<cohort> = __agg.<cohort>.
        on_expr: ast.Expression = ast.BinaryOp.Eq(
            ast.Column(
                name=ast.Name(spine_key_col),
                _table=ast.Table(name=ast.Name(spine_alias)),
            ),
            ast.Column(
                name=ast.Name(output_col_name),
                _table=ast.Table(name=ast.Name(agg_alias)),
            ),
        )
        for c in cohort_cols:
            on_expr = cast(
                ast.Expression,
                ast.BinaryOp.And(
                    on_expr,
                    ast.BinaryOp.Eq(
                        ast.Column(
                            name=ast.Name(c),
                            _table=ast.Table(name=ast.Name(spine_alias)),
                        ),
                        ast.Column(
                            name=ast.Name(c),
                            _table=ast.Table(name=ast.Name(agg_alias)),
                        ),
                    ),
                ),
            )
        join = build_densify_join(agg_query, on_expr)

        # Rebuild the projection: the order column + cohort dims come from the
        # spine (so gap cells survive and cohort dims keep their real type);
        # every measure is 0-filled from agg.
        new_projection: list[ast.Aliasable | ast.Expression | ast.Column] = []
        for proj in original_select.projection:
            alias_name = proj.alias_or_name.name  # type: ignore[union-attr]
            if alias_name == output_col_name:
                col = ast.Column(
                    name=ast.Name(spine_key_col),
                    _table=ast.Table(name=ast.Name(spine_alias)),
                )
                aliased = col.set_alias(ast.Name(output_col_name))
                aliased.set_as(True)
                new_projection.append(aliased)
            elif alias_name in measure_cols:
                measure_ref = ast.Column(
                    name=ast.Name(alias_name),
                    _table=ast.Table(name=ast.Name(agg_alias)),
                )
                filled = zero_fill(measure_ref).set_alias(ast.Name(alias_name))
                filled.set_as(True)
                new_projection.append(filled)
            else:
                # Cohort dimension: pass through from the spine, NOT 0-filled.
                col = ast.Column(
                    name=ast.Name(alias_name),
                    _table=ast.Table(name=ast.Name(spine_alias)),
                )
                aliased = col.set_alias(ast.Name(alias_name))
                aliased.set_as(True)
                new_projection.append(aliased)

        dense_select = ast.Select(
            projection=new_projection,
            from_=ast.From(
                relations=[
                    ast.Relation(primary=spine_subquery, extensions=[join]),
                ],
            ),
        )
        base_metrics_cte.select = dense_select


def apply_output_restriction(
    result: ast.Query,
    plan: WindowLookbackPlan | None,
) -> None:
    """
    Move the windowed SELECT into a ``__windowed`` CTE and replace the main
    SELECT with ``SELECT * FROM __windowed WHERE <output_restriction>``.

    This re-applies the originally-requested predicate ABOVE the window so the
    lookback seed rows (``[R - N, requested_low)``) do not leak into the result.
    ORDER BY / LIMIT are lifted from the windowed SELECT onto the outer query so
    they apply after the restriction, not before.

    No-op when the plan has no output restrictions.
    """
    if plan is None or not plan.output_restrictions:
        return

    where_expr: ast.Expression | None = None
    for output_col, low_expr, high_expr in plan.output_restrictions:
        between = ast.Between(
            expr=ast.Column(name=ast.Name(output_col)),
            low=low_expr,
            high=high_expr,
        )
        where_expr = (
            between if where_expr is None else ast.BinaryOp.And(where_expr, between)
        )

    # Lift ORDER BY / LIMIT off the windowed select so they apply above the
    # restriction, not inside the CTE where they would order/limit the wider
    # [R - N, R] scan before the seed rows are stripped.
    lifted_organization = result.select.organization
    lifted_limit = result.select.limit
    result.select.organization = None
    result.select.limit = None

    # Append the windowed SELECT as a named CTE, then replace the main SELECT
    # with a simple ``SELECT * FROM __windowed WHERE ...``.  Using a CTE (rather
    # than an inline subquery) keeps the WITH clause flat and avoids nesting the
    # existing CTEs inside the wrapper.
    windowed_cte = ast.Query(select=result.select, ctes=[])
    windowed_cte.to_cte(ast.Name("__windowed"), result)
    result.ctes.append(windowed_cte)

    result.select = ast.Select(
        projection=[ast.Wildcard()],
        from_=ast.From(
            relations=[ast.Relation(primary=ast.Table(name=ast.Name("__windowed")))],
        ),
        where=where_expr,
        organization=lifted_organization,
        limit=lifted_limit,
    )
