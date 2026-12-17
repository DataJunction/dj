"""
Utilities to parse and resolve filter expressions
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta
from functools import reduce
from collections.abc import Mapping
from typing import TYPE_CHECKING

from datajunction_server.errors import (
    DJError,
    DJInvalidInputException,
    ErrorCode,
)
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.antlr4 import parse
from datajunction_server.utils import SEPARATOR

if TYPE_CHECKING:
    from datajunction_server.construction.build_v3.types import BuildContext
    from datajunction_server.database.node import Node


def parse_filter(filter_str: str) -> ast.Expression:
    """
    Parse a filter string into an AST expression.

    The filter string is a SQL expression like:
    - "v3.product.category = 'Electronics'"
    - "v3.date.year[order] >= 2024"
    - "status IN ('active', 'pending')"

    Args:
        filter_str: A SQL predicate expression

    Returns:
        The parsed AST expression

    Example::

        expr = parse_filter("v3.product.category = 'Electronics'")
        # Returns ast.BinaryOp with comparison
    """
    # Parse as "SELECT 1 WHERE <filter>" and extract the WHERE clause
    query = parse(f"SELECT 1 WHERE {filter_str}", from_request=True)
    if query.select.where is None:  # pragma: no cover
        raise DJInvalidInputException(f"Failed to parse filter: {filter_str}")
    return query.select.where


def extract_subscript_role(subscript: ast.Subscript) -> str | None:
    """
    Extract the role string from a subscript index node.

    Handles the three forms that can appear as a subscript index:
    - ast.Column: simple role like "order" (e.g., "v3.date.year[order]")
    - ast.Name: simple role like "order" (fallback if parser produces Name instead of Column)
    - ast.Lambda: multi-hop role (e.g., "v3.user[customer->home]")

    Returns the role string, or None if the index is not a recognised form.
    """
    # simple role like "dim.attr[order]"
    if isinstance(subscript.index, ast.Column):
        return subscript.index.name.name if subscript.index.name else None
    # simple role like "dim.attr[order]"
    if isinstance(subscript.index, ast.Name):  # pragma: no cover
        return subscript.index.name
    # multi-hop role like "dim.attr[customer->home]"
    if isinstance(subscript.index, ast.Lambda):
        return str(subscript.index)
    return None  # pragma: no cover


def _raise_for_unresolved_filter_refs(
    refs: list[str],
    nodes: dict[str, Node] | None,
) -> None:
    """
    Raise a single DJInvalidInputException covering every unresolved filter ref.

    When ``nodes`` is provided, each ref that decomposes into a known
    ``node.column`` pair gets the rich "Column X does not exist on node Y
    (Did you mean: ...?)" message from ``_format_column_validation_error``.
    Refs that don't have a matching node fall back to a generic message.

    All ref-level messages are joined with newlines so the user sees every
    bad reference at once rather than fixing them one round-trip at a time.
    """
    # Local import: ``dimensions`` -> ``utils`` -> ``filters`` is an existing
    # import chain, so importing ``dimensions`` at module top would cycle.
    from datajunction_server.construction.build_v3.dimensions import (
        _format_column_validation_error,
        parse_dimension_ref,
    )

    unique = list(dict.fromkeys(refs))
    errors: list[DJError] = []
    fallback_refs: list[str] = []

    for ref in unique:
        rich_message: str | None = None
        if nodes:
            try:
                dim_ref = parse_dimension_ref(ref)
            except DJInvalidInputException:
                dim_ref = None
            if dim_ref is not None:
                node = nodes.get(dim_ref.node_name)
                if node is not None:
                    rich_message = _format_column_validation_error(
                        node,
                        dim_ref.column_name,
                        ref,
                    )
        if rich_message is not None:
            errors.append(
                DJError(code=ErrorCode.INVALID_COLUMN_IN_FILTER, message=rich_message),
            )
        else:
            fallback_refs.append(ref)

    if fallback_refs:
        joined = ", ".join(f"`{r}`" for r in fallback_refs)
        errors.append(
            DJError(
                code=ErrorCode.INVALID_COLUMN_IN_FILTER,
                message=(
                    f"Filter references unknown column(s): {joined}. "
                    f"Make sure each reference uses the `node.column` form and that "
                    f"the column exists on the referenced node."
                ),
            ),
        )

    raise DJInvalidInputException(errors=errors)


def resolve_filter_references(
    filter_ast: ast.Expression,
    column_aliases: Mapping[str, str | ast.Name],
    cte_alias: str | None = None,
    nodes: dict[str, Node] | None = None,
) -> ast.Expression:
    """
    Resolve dimension/column references in a filter AST to their actual column aliases.

    This replaces references like "v3.product.category" with the appropriate
    table-qualified column reference like "t2.category".

    A mapping value may be an ``ast.Name`` rather than a bare column name, in
    which case it is used verbatim -- letting a caller qualify each reference
    with its own table instead of sharing one ``cte_alias``. Names read off two
    different relations can then collide without being confused.

    Also handles role-suffixed dimensions expressed as subscript syntax, e.g.:
    "v3.date.month[order] >= 2024" where [order] is the role indicator.
    The SQL parser interprets [order] as an array subscript (ast.Subscript).

    Any column reference that does not resolve to an entry in ``column_aliases``
    raises ``DJInvalidInputException``. This is the last line of defense
    against typos that would otherwise leak into the generated SQL and only
    surface as engine-level errors at execution time.

    Args:
        filter_ast: The parsed filter expression (will be mutated!)
        column_aliases: Map from dimension ref (e.g., "v3.product.category") to alias (e.g., "category")
        cte_alias: Optional CTE alias to prefix column refs with (e.g., "order_details_0")

    Returns:
        The modified filter AST (same object, mutated in place)

    Example::

        filter_ast = parse_filter("v3.product.category = 'Electronics'")
        aliases = {"v3.product.category": "category"}
        resolve_filter_references(filter_ast, aliases, "t2")
        # Now filter_ast contains "t2.category = 'Electronics'"
    """
    # Track Column nodes that appear inside Subscript indexes — these are
    # role markers (e.g., "order" in "dim.col[order]"), not real column refs,
    # and must be excluded from the unresolved-ref check below.
    role_marker_ids: set[int] = set()

    # Track Column nodes inserted by the subscript pass below. Their names
    # already point at the resolved alias (not a known column_aliases key),
    # so the second-pass walk must skip them rather than re-resolve or flag.
    already_resolved_ids: set[int] = set()

    # First pass: handle Subscript nodes that represent role-suffixed dimension refs.
    # The SQL parser interprets "dim.col[role]" as Subscript(Column("dim.col"), Column("role")).
    # We need to reconstruct the full dim ref with role and replace the entire Subscript.
    for subscript in list(filter_ast.find_all(ast.Subscript)):
        if not isinstance(subscript.expr, ast.Column):
            continue  # pragma: no cover

        base_col_ref = _extract_full_column_ref(subscript.expr)
        if not base_col_ref:
            continue  # pragma: no cover

        dim_ref_with_role = dimension_ref_of_expression(subscript)
        if dim_ref_with_role is None:
            continue  # pragma: no cover

        # Mark every Column under the index as a role marker so it isn't
        # later flagged as an unresolved reference.
        if isinstance(subscript.index, ast.Column):
            role_marker_ids.add(id(subscript.index))
        if hasattr(subscript.index, "find_all"):  # pragma: no branch
            for inner_col in subscript.index.find_all(ast.Column):
                role_marker_ids.add(id(inner_col))

        # A named role must resolve exactly; never fall back to the bare ref.
        alias_to_use = column_aliases.get(dim_ref_with_role)

        if alias_to_use:
            if cte_alias:
                # Outer query: reference the grain group CTE column by registered alias
                # (e.g., "order_details_0.year_order")
                col_name_for_replacement = alias_to_use
            else:
                # Inner query: use the resolved alias directly. For regular dimensions
                # this is the raw column name (e.g., "year"), which _add_table_prefixes_to_filter
                # maps to the dimension's table alias. For skip-join (local) dimensions this is
                # the FK column on the fact table (e.g., "utc_date_id").
                col_name_for_replacement = alias_to_use
            replacement = (
                ast.Column(name=deepcopy(col_name_for_replacement))
                if isinstance(col_name_for_replacement, ast.Name)
                else ast.Column(
                    name=ast.Name(col_name_for_replacement),
                    _table=ast.Table(ast.Name(cte_alias)) if cte_alias else None,
                )
            )
            already_resolved_ids.add(id(replacement))
            subscript.swap(replacement)
        else:
            _raise_for_unresolved_filter_refs([dim_ref_with_role], nodes)

    # Second pass: handle regular Column references (no subscript role syntax)
    unresolved: list[str] = []

    def resolve_refs(node: ast.Expression) -> None:
        """Recursively resolve column references in the AST."""
        if (
            isinstance(node, ast.Column)
            and id(node) not in role_marker_ids
            and id(node) not in already_resolved_ids
        ):
            # Reconstruct the full reference from the column name
            # Column names may be namespaced (e.g., v3.product.category)
            full_ref = _extract_full_column_ref(node)

            if full_ref in column_aliases:
                col_alias = column_aliases[full_ref]
                # Replace with table-aliased reference
                if isinstance(col_alias, ast.Name):
                    node.name = deepcopy(col_alias)
                elif cte_alias:
                    node.name = ast.Name(col_alias, namespace=ast.Name(cte_alias))
                else:
                    node.name = ast.Name(col_alias)
            elif full_ref:  # pragma: no branch
                unresolved.append(full_ref)

        # Recursively process children
        if hasattr(node, "children"):  # pragma: no branch
            for child in node.children:
                if child and isinstance(child, ast.Expression):
                    resolve_refs(child)

    resolve_refs(filter_ast)

    if unresolved:
        _raise_for_unresolved_filter_refs(unresolved, nodes)

    return filter_ast


def _extract_full_column_ref(col: ast.Column) -> str:
    """
    Extract the full reference string from a Column AST node.

    Handles both simple columns (e.g., "category") and namespaced columns
    (e.g., "v3.product.category").
    """
    parts: list[str] = []

    def collect_names(name_node: ast.Name | None) -> None:
        if name_node is None:  # pragma: no branch
            return  # pragma: no cover
        if name_node.namespace:
            collect_names(name_node.namespace)
        parts.append(name_node.name)

    collect_names(col.name)
    return SEPARATOR.join(parts)


def combine_filters(filters: list[ast.Expression]) -> ast.Expression | None:
    """
    Combine multiple filter expressions with AND.

    Args:
        filters: List of filter AST expressions

    Returns:
        Combined expression or None if empty list

    Example::

        f1 = parse_filter("status = 'active'")
        f2 = parse_filter("year >= 2024")
        combined = combine_filters([f1, f2])
        # Returns (status = 'active') AND (year >= 2024)
    """
    if not filters:  # pragma: no cover
        return None

    if len(filters) == 1:
        return filters[0]

    def _and(a: ast.Expression, b: ast.Expression) -> ast.Expression:
        result = ast.BinaryOp.And(a, b)
        assert result is not None  # two non-None args guarantee non-None result
        return result

    return reduce(_and, filters)


def parse_and_resolve_filters(
    filter_strs: list[str],
    column_aliases: Mapping[str, str | ast.Name],
    cte_alias: str | None = None,
    nodes: dict[str, Node] | None = None,
) -> ast.Expression | None:
    """
    Parse filter strings and resolve references, returning combined WHERE clause.

    This is a convenience function that combines parse_filter, resolve_filter_references,
    and combine_filters.

    Args:
        filter_strs: List of filter strings
        column_aliases: Map from dimension ref to alias
        cte_alias: Optional CTE alias to prefix column refs with
        nodes: Optional ``ctx.nodes`` map.

    Returns:
        Combined filter expression or None if no filters

    Example::

        filters = ["v3.product.category = 'Electronics'", "status = 'active'"]
        aliases = {"v3.product.category": "category", "status": "status"}
        where_clause = parse_and_resolve_filters(filters, aliases, "t1")
    """
    if not filter_strs:  # pragma: no cover
        return None

    parsed_filters = []
    for f in filter_strs:
        filter_ast = parse_filter(f)
        resolved = resolve_filter_references(
            deepcopy(filter_ast),  # Make a copy to avoid mutating cache
            column_aliases,
            cte_alias,
            nodes=nodes,
        )
        parsed_filters.append(resolved)

    return combine_filters(parsed_filters)


def get_filter_column_references(filter_str: str) -> list[str]:
    """
    Extract all column references from a filter string.

    Args:
        filter_str: A SQL predicate expression

    Returns:
        List of full column reference strings (e.g., ["v3.product.category", "v3.status"])

    Example::

        refs = get_filter_column_references("v3.product.category = 'Electronics'")
        # Returns: ["v3.product.category"]

        refs = get_filter_column_references("v3.total_revenue > 10000 AND v3.order_count > 100")
        # Returns: ["v3.total_revenue", "v3.order_count"]
    """
    filter_ast = parse_filter(filter_str)
    references = []

    for col in filter_ast.find_all(ast.Column):
        full_ref = _extract_full_column_ref(col)
        if full_ref and full_ref not in references:  # pragma: no branch
            references.append(full_ref)

    return references


# Comparisons under which the left operand is bounded above by the right.
_CEILING_OPS = {
    ast.BinaryOpKind.Lt,
    ast.BinaryOpKind.LtEq,
    ast.BinaryOpKind.Eq,
}
# Mirror image: the left operand is bounded below by the right.
_FLOOR_OPS = {
    ast.BinaryOpKind.Gt,
    ast.BinaryOpKind.GtEq,
    ast.BinaryOpKind.Eq,
}
# Only these join predicates the query definitely asserts.
_CONJUNCTION_OPS = {ast.BinaryOpKind.And, ast.BinaryOpKind.LogicalAnd}


def dimension_ref_of_expression(expression: ast.Expression) -> str | None:
    """
    Dimension reference an expression names, if it names one directly.

    ``v3.date.date_id`` and ``v3.date.date_id[order]`` both resolve; anything
    wrapped in a function or arithmetic does not.
    """
    # Local import: ``cte`` imports from this module, so importing it at module
    # top would cycle. ``get_column_full_name`` is the package's public helper
    # for this and is a pure AST function -- it would sit more naturally here,
    # but moving it means updating its callers in ``cte``/``utils``/``metrics``.
    from datajunction_server.construction.build_v3.cte import get_column_full_name

    if isinstance(expression, ast.Subscript):
        role = extract_subscript_role(expression)
        if not isinstance(expression.expr, ast.Column) or not role:
            return None
        return f"{get_column_full_name(expression.expr)}[{role}]"
    if isinstance(expression, ast.Column):
        return get_column_full_name(expression)
    return None


def _int_literal(expression: ast.Expression) -> int | None:
    """
    The integer a literal expression holds, or None if it isn't one.

    An integer number, or a quoted string of ASCII digits (``'20261101'``).
    ``CAST(...)``, date strings such as ``'2026-11-01'`` and anything else give
    None: no bound is read from them.
    """
    if isinstance(expression, ast.Number) and isinstance(expression.value, int):
        return expression.value
    if isinstance(expression, ast.String):
        # The parsed value keeps its surrounding quotes.
        digits = expression.value[1:-1]
        # The length cap keeps int() far below Python's digit limit for str -> int.
        if digits.isascii() and digits.isdigit() and len(digits) <= 18:
            return int(digits)
    return None


def _step_inward(value: int, step: int) -> int:
    """
    The bound a strict comparison against ``value`` states, ``step`` is +1 or -1.

    A value that is a valid ``yyyyMMdd`` date moves one calendar day, so
    ``< 20261201`` reads as ``<= 20261130``. Any other value moves one integer
    step: exact for a contiguous partition ordinal, merely conservative
    otherwise.

    The partition format is not known here, so any 8-digit value that parses
    as a valid ``yyyyMMdd`` date steps by calendar day, even when the partition
    is not a date. For such a partition the calendar step can make the bound
    tighter than the real one: ``< 20260301`` on a plain integer ordinal reads
    as ``<= 20260228``, not ``<= 20260300``. That is the unsafe direction: the
    query seems to ask for less data than it does, so the gate can pass a cube
    that is missing data (here, one that ends at ``20260250``). This is rare:
    it needs an 8-digit partition that is not a date, and a strict bound whose
    value is also a valid date.
    """
    text = str(value)
    if len(text) == 8:
        try:
            moved = datetime.strptime(text, "%Y%m%d") + timedelta(days=step)
        except (ValueError, OverflowError):
            pass
        else:
            return int(moved.strftime("%Y%m%d"))
    return value + step


def _expression_bounds(expression: ast.Expression, *, upper: bool) -> dict[str, int]:
    """
    Tightest bound on one side that each dimension reference carries in one
    predicate, keyed by canonical reference.

    An AND keeps the tighter bound of its two sides. An OR keeps the looser
    bound, and only for a reference that every branch bounds: a branch with no
    bound on a reference leaves that reference unbounded. Anything else that is
    not a comparison, ``BETWEEN`` or ``IN`` against integer literals -- a
    negation, ``NOT IN``, ``NOT BETWEEN``, a comparison inside ``CASE`` -- gives
    no bound, since reading one out of it could invert its meaning.
    """
    tighter = min if upper else max
    if isinstance(expression, ast.BinaryOp) and expression.op in _CONJUNCTION_OPS:
        left = _expression_bounds(expression.left, upper=upper)
        right = _expression_bounds(expression.right, upper=upper)
        return {
            ref: tighter(v for v in (left.get(ref), right.get(ref)) if v is not None)
            for ref in left.keys() | right.keys()
        }
    if isinstance(expression, ast.BinaryOp) and expression.op == ast.BinaryOpKind.Or:
        looser = max if upper else min
        left = _expression_bounds(expression.left, upper=upper)
        right = _expression_bounds(expression.right, upper=upper)
        return {
            ref: looser(left[ref], right[ref]) for ref in left.keys() & right.keys()
        }

    candidates: list[tuple[str | None, int | None]] = []
    if isinstance(expression, ast.BinaryOp):
        # The ref sits on the left of a ceiling comparison, or on the right of a
        # floor one, to be bounded above; the two sets swap for a lower bound.
        step = -1 if upper else 1
        sides = (
            (
                _CEILING_OPS if upper else _FLOOR_OPS,
                ast.BinaryOpKind.Lt if upper else ast.BinaryOpKind.Gt,
                expression.left,
                expression.right,
            ),
            (
                _FLOOR_OPS if upper else _CEILING_OPS,
                ast.BinaryOpKind.Gt if upper else ast.BinaryOpKind.Lt,
                expression.right,
                expression.left,
            ),
        )
        for ops, strict, ref_side, literal_side in sides:
            if expression.op in ops:
                value = _int_literal(literal_side)
                if value is not None and expression.op == strict:
                    value = _step_inward(value, step)
                candidates.append((dimension_ref_of_expression(ref_side), value))
    elif isinstance(expression, ast.Between) and not expression.negated:
        candidates.append(
            (
                dimension_ref_of_expression(expression.expr),
                _int_literal(expression.high if upper else expression.low),
            ),
        )
    elif (
        isinstance(expression, ast.In)
        and not expression.negated
        and isinstance(expression.source, list)
        and expression.source
    ):
        literals = [_int_literal(value) for value in expression.source]
        values = [value for value in literals if value is not None]
        if len(values) == len(literals):
            candidates.append(
                (
                    dimension_ref_of_expression(expression.expr),
                    (max if upper else min)(values),
                ),
            )

    bounds: dict[str, int] = {}
    for ref, value in candidates:
        if ref is not None and value is not None:
            bounds[ref] = tighter(bounds.get(ref, value), value)
    return bounds


def bounds_from_filters(filters: list[str], *, upper: bool) -> dict[str, int]:
    """
    Tightest bound on one side that each dimension reference carries, over all
    the given filters, keyed by canonical reference.

    Reads ``<``, ``<=``, ``>``, ``>=``, ``=``, ``BETWEEN`` and ``IN`` against
    integer literals (or quoted digit strings), in either operand order, which
    is the shape a partition-format temporal filter takes, and ORs of these on
    one reference. A strict inequality moves the bound one step inward (one
    calendar day for a ``yyyyMMdd`` value). Filters are ANDed, so the tightest
    bound wins. A reference absent from the result carries no readable bound on
    this side, which callers must treat as an open-ended request rather than as
    permission. A filter on a coarser attribute (a month or a year) bounds that
    attribute's own reference, not the partition's.
    """
    tighter = min if upper else max
    bounds: dict[str, int] = {}
    for filter_str in filters:
        for ref, value in _expression_bounds(
            parse_filter(filter_str),
            upper=upper,
        ).items():
            bounds[ref] = tighter(bounds.get(ref, value), value)
    return bounds


def _bounds_by_ref(
    ctx: BuildContext,
    node_rev_id: int,
    *,
    upper: bool,
) -> dict[str, int]:
    """
    Tightest bound on one side that each dimension reference carries, over all
    the query's filters. See :func:`bounds_from_filters`.

    Computed once per build per node revision per side -- parsing every filter
    for every candidate pre-aggregation would re-parse the same strings N times.
    """
    cached = ctx._filter_bound_cache.get((node_rev_id, upper))
    if cached is not None:
        return cached
    bounds = bounds_from_filters(ctx.dimension_filters, upper=upper)
    ctx._filter_bound_cache[(node_rev_id, upper)] = bounds
    return bounds


def upper_bounds_by_ref(ctx: BuildContext, node_rev_id: int) -> dict[str, int]:
    """
    Tightest ceiling each dimension reference carries, over all the query's
    filters. See :func:`_bounds_by_ref`.
    """
    return _bounds_by_ref(ctx, node_rev_id, upper=True)


def lower_bounds_by_ref(ctx: BuildContext, node_rev_id: int) -> dict[str, int]:
    """
    Tightest floor each dimension reference carries, over all the query's
    filters. See :func:`_bounds_by_ref`.
    """
    return _bounds_by_ref(ctx, node_rev_id, upper=False)
