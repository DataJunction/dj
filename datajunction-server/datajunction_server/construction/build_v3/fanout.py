"""
Fan-out safety for materialized cubes.

A cube materialization writes one table at the grain of every cube dimension. When
a dimension's join path crosses a fan-out link (see `FanoutLink`), each fact row is
written once per matching dimension row. A query that groups by that dimension gets
the same rows the warehouse would join, but a query without it sums the copies of an
additive metric.

Two guards use this module:

- Materialization: `raise_for_fanout` rejects a cube materialization whose build
  reported a fan-out warning, unless the author set `allow_fanout`.
- Routing: `cube_fanout_risks` and `fanout_blockers` keep the planner from answering
  a query from a cube that has fan-out links the query does not cross. This also
  covers cubes materialized before the materialization guard existed.
"""

from __future__ import annotations

import logging
from collections import OrderedDict
from dataclasses import dataclass
from typing import cast

from sqlalchemy import inspect as sa_inspect
from sqlalchemy.ext.asyncio import AsyncSession

from datajunction_server.construction.build_v3.dimensions import (
    decomposed_metric_inflates,
    describe_fanout_link,
    link_fanout,
    requested_metrics_for,
    resolve_dimensions,
    resolve_metric_expression_dimensions,
)
from datajunction_server.database.node import NodeRevision
from datajunction_server.errors import (
    DJError,
    DJInvalidInputException,
    DJWarning,
    ErrorCode,
)
from datajunction_server.models.dialect import Dialect
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.backends.antlr4 import parse

logger = logging.getLogger(__name__)


def raise_for_fanout(
    cube_name: str,
    warnings: list[DJWarning],
    *,
    allow_fanout: bool,
) -> None:
    """
    Reject a cube materialization whose build crossed a fan-out link with a metric
    that duplicated rows inflate.

    `warnings` are the build warnings of the cube's measures SQL. The check reuses
    the FANOUT_RISK warnings that the build emits per grain group, so it decides per
    metric exactly as the ad-hoc warning does.
    """
    fanout = [warning for warning in warnings if warning.code == ErrorCode.FANOUT_RISK]
    if not fanout or allow_fanout:
        return
    links = {
        describe_fanout_link(link): link
        for warning in fanout
        for link in (warning.debug or {}).get("links", [])
    }
    metrics = sorted(
        {
            metric
            for warning in fanout
            for metric in (warning.debug or {}).get("metrics", [])
        },
    )
    message = (
        f"Cube `{cube_name}` cannot be materialized: its dimensions are joined "
        f"through fan-out link(s) [{'; '.join(sorted(links))}], and duplicated "
        f"rows inflate metric(s) {', '.join(metrics)}. The materialized table "
        f"repeats each fact row once per matching dimension row, so a query that "
        f"does not group or filter by those dimensions returns inflated values. "
        f"Make the link join on the dimension's full primary key (or set its "
        f"join_cardinality if it is wrong), or remove the dimension(s) from the "
        f"cube. To materialize anyway, set `allow_fanout: true` on the "
        f"materialization: DJ then answers from the cube only the queries that "
        f"include a dimension at or past each fan-out link, and sends the other "
        f"queries to the warehouse."
    )
    raise DJInvalidInputException(
        message=message,
        errors=[
            DJError(
                code=ErrorCode.FANOUT_RISK,
                message=message,
                debug={
                    "cube": cube_name,
                    "links": [links[text] for text in sorted(links)],
                    "metrics": metrics,
                },
            ),
        ],
    )


@dataclass(frozen=True)
class CubeFanoutRisk:
    """
    One fan-out link on the join path of a cube's dimensions.

    A query can use the cube only if it includes one of `dimensions` (the cube
    dimensions at or past the link, so the warehouse joins the link too), or if it
    asks for none of `metrics` (the cube metrics that the duplicated rows inflate).
    `dimensions` is empty when only a metric expression joins the link: then no
    query that asks for one of `metrics` can use the cube.
    """

    parent: str
    link: str
    dimensions: frozenset[str]
    metrics: frozenset[str]


# Risks per materialized cube, keyed by the cube revision and its availability. A
# materialization run posts availability, so the key changes when the cube's data
# is rebuilt with the links of that time. Bounded, oldest entry out first.
_RISK_CACHE: OrderedDict[tuple, tuple[CubeFanoutRisk, ...]] = OrderedDict()
_RISK_CACHE_SIZE = 1024


def _risk_cache_key(cube: NodeRevision) -> tuple | None:
    """The cache key of a cube, or None when its availability is not loaded."""
    if "availability" in sa_inspect(cube).unloaded or cube.availability is None:
        return None
    return (
        cube.id,
        cube.version,
        cube.availability.id,
        cube.availability.updated_at,
    )


async def cube_fanout_risks(
    session: AsyncSession,
    cube: NodeRevision,
) -> tuple[CubeFanoutRisk, ...]:
    """
    The fan-out links on the join paths of the cube's dimensions, each with the cube
    dimensions that cross it and the cube metrics it inflates.

    Builds the cube's own context (its metrics at its dimensions) once per cube
    revision and availability, then serves repeat lookups from memory. A failure to
    build is logged and treated as no risk, which keeps the routing of today.
    """
    key = _risk_cache_key(cube)
    if key is not None and key in _RISK_CACHE:
        _RISK_CACHE.move_to_end(key)
        return _RISK_CACHE[key]
    try:
        risks = await _compute_cube_fanout_risks(session, cube)
    except Exception:  # pragma: no cover
        logger.warning(
            "Cannot compute the fan-out risks of cube %s",
            cube.name,
            exc_info=True,
        )
        return ()
    if key is not None:
        _RISK_CACHE[key] = risks
        while len(_RISK_CACHE) > _RISK_CACHE_SIZE:
            _RISK_CACHE.popitem(last=False)
    return risks


async def _compute_cube_fanout_risks(
    session: AsyncSession,
    cube: NodeRevision,
) -> tuple[CubeFanoutRisk, ...]:
    from datajunction_server.construction.build_v3.builder import (
        setup_build_context,
    )

    cube_dimensions = set(cube.cube_dimensions())
    ctx = await setup_build_context(
        session=session,
        metrics=[rev.name for rev in cube.metric_node_revisions() if rev],
        dimensions=sorted(cube_dimensions),
        dialect=Dialect.SPARK,
        use_materialized=False,
    )
    risks: dict[tuple[str, str], tuple[set[str], set[str]]] = {}
    for group in ctx.metric_groups:
        inflating = {
            info.metric_node.name
            for info in group.decomposed_metrics
            if decomposed_metric_inflates(info)
        }
        if not inflating:
            continue
        metrics = requested_metrics_for(ctx, inflating)
        # Every join the cube's own build makes, including the joins that a metric
        # expression needs. Those have no cube dimension to cover them: the
        # materialized rows repeat across them for every query.
        resolved = resolve_dimensions(ctx, group.parent_node)
        resolved += resolve_metric_expression_dimensions(
            ctx,
            group.parent_node,
            [
                cast(ast.Expression, expression)
                for info in group.decomposed_metrics
                for expression in parse(
                    info.metric_node.current.query,
                ).select.projection
            ],
            resolved,
        )
        for dim in resolved:
            if dim.is_local or not dim.join_path:
                continue
            for link in dim.join_path.links:
                fanout = link_fanout(ctx, link)
                if fanout is None:
                    continue
                dims, inflated = risks.setdefault(
                    (group.parent_node.name, fanout.describe()),
                    (set(), set()),
                )
                if dim.original_ref in cube_dimensions:
                    dims.add(dim.original_ref)
                inflated.update(metrics)
    return tuple(
        CubeFanoutRisk(
            parent=parent,
            link=link,
            dimensions=frozenset(dims),
            metrics=frozenset(inflated),
        )
        for (parent, link), (dims, inflated) in sorted(risks.items())
    )


def fanout_blockers(
    risks: tuple[CubeFanoutRisk, ...],
    metrics: list[str],
    required_dimensions: set[str],
) -> list[CubeFanoutRisk]:
    """
    The risks that make a cube give inflated values for this query: the query asks
    for a metric the link inflates, and includes (groups or filters by) no cube
    dimension at or past the link.
    """
    requested = set(metrics)
    return [
        risk
        for risk in risks
        if risk.metrics & requested and not risk.dimensions & required_dimensions
    ]
