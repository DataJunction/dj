"""Aggregation semantics shared by decomposition and query planning.

These records describe logical values, independently of their physical SQL aliases.
They are compiler metadata and are never part of persisted measure identity.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, replace

from datajunction_server.errors import DJInvalidInputException
from datajunction_server.models.decompose import Aggregability, MetricComponent
from datajunction_server.sql import functions as dj_functions
from datajunction_server.sql.parsing import ast


def raw_merge_duplication_sensitive(merge: str | None) -> bool:
    """Preserve the raw-fact fanout warning policy for registered merges.

    This is deliberately distinct from the stricter accumulated-value policy:
    sketches and pick-one merges do not produce raw-fact warnings, but are not
    yet supported by the cross-fact SQL-window planner.
    """
    return merge == "SUM"


@dataclass(frozen=True)
class AggregationCapabilities:
    """The aggregation contract of one owner's logical component."""

    aggregability: Aggregability
    merge: str | None
    merge_args: tuple[str, ...]
    distinct_operators: frozenset[str]
    distinct_fallback: str
    membership_grain: tuple[str, ...]
    fixed_grain: tuple[str, ...] | None
    requires_dimension_collapse: bool

    @classmethod
    def from_component(
        cls,
        component: MetricComponent,
        distinct_operators: Iterable[str] = (),
    ) -> AggregationCapabilities:
        return cls(
            aggregability=component.rule.type,
            merge=component.merge,
            merge_args=tuple(component.merge_args),
            distinct_operators=frozenset(distinct_operators),
            distinct_fallback=component.aggregation or "COUNT",
            membership_grain=tuple(component.rule.level or ()),
            fixed_grain=(
                tuple(component.rule.fixed_grain)
                if component.rule.fixed_grain is not None
                else None
            ),
            requires_dimension_collapse=component.rule.reaggregate is not None,
        )

    @property
    def raw_duplication_sensitive(self) -> bool:
        """Whether duplicate raw facts produce the existing fanout warning."""
        return raw_merge_duplication_sensitive(self.merge)

    @property
    def supports_cross_fact_window_fanout(self) -> bool:
        """Whether cross-fact windows currently support duplicating this input.

        Raw exact membership ignores copies. Only MIN/MAX are currently
        supported for accumulated FULL values by this planner. This is a
        support policy, not a claim that every other merge is non-idempotent.
        Unknown merges fail closed without changing the raw-fact warning policy.
        """
        return self.aggregability != Aggregability.FULL or (
            self.merge or ""
        ).upper() in {"MIN", "MAX"}

    @property
    def can_merge(self) -> bool:
        """Whether an accumulated value has a supported merge operation."""
        return self.aggregability == Aggregability.FULL and bool(self.merge)

    @property
    def can_collapse_extra_grain(self) -> bool:
        """Whether ordinary pre-join aggregation may discard private grain."""
        return (
            self.aggregability in (Aggregability.FULL, Aggregability.LIMITED)
            and self.fixed_grain is None
        )

    def distinct_operator(self, component_name: str) -> str:
        """Select one wrapper operator, retaining the legacy helper fallback."""
        if len(self.distinct_operators) > 1:
            raise DJInvalidInputException(
                f"Conflicting DISTINCT operators for component `{component_name}`: "
                f"{sorted(self.distinct_operators)} cannot share a pre-aggregated output. "
                "Query these metrics separately.",
            )
        return next(iter(self.distinct_operators), self.distinct_fallback)


def resolve_metric_capabilities(
    components: list[MetricComponent],
    combiner: ast.Node,
) -> dict[str, AggregationCapabilities]:
    """Read exact operators once, before any physical projection rewrites."""
    operators: dict[str, set[str]] = {}
    for func in combiner.find_all(ast.Function):
        if func.quantifier == ast.SetQuantifier.Distinct:
            for col in func.find_all(ast.Column):
                operators.setdefault(col.name.name, set()).add(func.name.name.upper())
    return {
        comp.name: AggregationCapabilities.from_component(
            comp,
            operators.get(comp.name, ()),
        )
        for comp in components
    }


def combine_component_capabilities(
    capabilities: Iterable[dict[str, AggregationCapabilities]],
) -> dict[str, AggregationCapabilities]:
    """Combine owners within one fact, retaining DISTINCT operator conflicts.

    Component names alone are not identities across facts. Callers must scope
    this operation to the base owners of a single grain group.
    """
    combined: dict[str, AggregationCapabilities] = {}
    for owner in capabilities:
        for name, capability in owner.items():
            previous = combined.get(name)
            combined[name] = replace(
                capability,
                distinct_operators=capability.distinct_operators
                | (previous.distinct_operators if previous else frozenset()),
            )
    return combined


@dataclass(frozen=True)
class GroupAggregationCapabilities:
    """Capabilities of values at one physical join input."""

    components: tuple[AggregationCapabilities, ...]
    aggregability: Aggregability
    requires_dimension_collapse: bool
    is_pre_aggregated: bool
    can_collapse_extra_grain: bool

    @property
    def supports_cross_fact_window_fanout(self) -> bool:
        return self.aggregability != Aggregability.NONE and all(
            comp.supports_cross_fact_window_fanout for comp in self.components
        )

    @property
    def supports_dimension_collapse_join(self) -> bool:
        """Preserve the dedicated semi-additive join validation policy.

        A wrapper's finalized DISTINCT value uses MAX passthrough. A mixed
        wrapper can still expose additive merge operands and is not safe.
        """
        return self.requires_dimension_collapse or (
            self.aggregability == Aggregability.LIMITED
            and self.is_pre_aggregated
            and all(c.aggregability == Aggregability.LIMITED for c in self.components)
        )


# Aggregations that duplicate rows cannot inflate, but that have no decomposition to
# read a merge from. The bar is "extra copies of a row cannot change the answer", not
# "the answer is deterministic": a pick-one-row aggregation qualifies even though which
# row it picks is arbitrary, matching the verdict ANY_VALUE already gets from its
# ANY_VALUE merge. Anything sensitive to how many times a row appears -- ARRAY_AGG,
# COLLECT_LIST, MEDIAN, PERCENTILE, COUNT_MIN_SKETCH, the moment-based stats -- stays
# off the list and is treated as sensitive by default.
DUPLICATION_INVARIANT_AGGREGATIONS = frozenset(
    {
        # Picks a single row. dj_functions.Last is deliberately absent: LAST is a
        # grammar keyword (ORDER BY ... NULLS LAST), so LAST(x) doesn't parse and
        # can never reach a metric query.
        dj_functions.MaxBy,
        dj_functions.MinBy,
        dj_functions.First,
        dj_functions.FirstValue,
        dj_functions.LastValue,
        # Reads a set of distinct values
        dj_functions.CollectSet,
        dj_functions.ApproxCountDistinctDsHll,
        dj_functions.ApproxCountDistinctDsTheta,
        dj_functions.HllSketchAgg,
        dj_functions.HllUnionAgg,
        # Sketch merges: row-wise in Spark/Druid rather than true aggregates, but
        # idempotent either way, so duplication can't move them.
        dj_functions.HllUnion,
        dj_functions.HllSketchUnion,
        # Idempotent boolean AND
        dj_functions.Every,
    },
)


def is_duplication_invariant(func: ast.Function) -> bool:
    """
    Whether row duplication (e.g. from a fan-out join) leaves this aggregation call's
    result unchanged.

    DISTINCT reads a set, so it's invariant whatever the function. Otherwise the merge
    decides, for the aggregations that decompose. The rest have no merge to read, so
    the ones known to survive duplication are listed in
    DUPLICATION_INVARIANT_AGGREGATIONS and the remainder are assumed sensitive
    (fail closed).
    """
    if func.quantifier == ast.SetQuantifier.Distinct:
        return True
    func_class = func.function()
    if func_class in DUPLICATION_INVARIANT_AGGREGATIONS:
        return True
    # The registry owns decomposition recipes; import only when evaluating a
    # call so the registry can itself use these capabilities during extraction.
    from datajunction_server.sql.decompose import get_decomposition

    decomposition = get_decomposition(func_class)
    if decomposition is None:
        return False
    return not any(
        raw_merge_duplication_sensitive(component.merge)
        for component in decomposition.components
    )


def is_metric_duplication_sensitive(query_ast: ast.Query) -> bool:
    """
    Whether row duplication (e.g. from a fan-out join) changes this metric's result:
    true if any aggregation it applies inflates under duplication.
    """
    for func in query_ast.find_all(ast.Function):
        if not func.function().is_aggregation:
            continue
        if not is_duplication_invariant(func):
            return True
    return False
