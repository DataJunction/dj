"""Tests for preagg_freshness.py - freshness gating for pre-aggregations."""

from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest

from datajunction_server.config import Settings
from datajunction_server.construction.build_v3.filters import (
    dimension_ref_of_expression,
    lower_bounds_by_ref,
    upper_bounds_by_ref,
)
from datajunction_server.construction.build_v3.preagg_freshness import (
    TemporalAxis,
    cube_covers_query_range,
    preagg_is_fresh,
    temporal_grain_axis,
)
from datajunction_server.models.partition import (
    parse_partition_value,
    render_partition_value,
)
from datajunction_server.construction.build_v3.types import BuildContext
from datajunction_server.database.availabilitystate import AvailabilityState
from datajunction_server.database.column import Column
from datajunction_server.database.node import NodeRevision
from datajunction_server.database.partition import Partition
from datajunction_server.database.preaggregation import (
    PreAggregation,
    compute_expression_hash,
)
from datajunction_server.models.decompose import (
    Aggregability,
    AggregationRule,
    PreAggMeasure,
)
from datajunction_server.models.node_type import NodeType
from datajunction_server.models.partition import Granularity, PartitionType
from datajunction_server.sql.parsing import ast
from datajunction_server.sql.parsing.types import IntegerType

SETTINGS_PATH = (
    "datajunction_server.construction.build_v3.preagg_freshness.get_settings"
)


def configure(mocker, *, gating: bool, max_staleness: int | None = None) -> None:
    """Point the module's settings lookup at an explicit gating configuration."""
    # A real Settings instance, so renaming a setting fails here loudly rather
    # than leaving these tests green while the feature stops working.
    mocker.patch(
        SETTINGS_PATH,
        return_value=Settings(
            preagg_freshness_gating=gating,
            preagg_max_staleness_seconds=max_staleness,
        ),
    )


def make_context(
    filters: list[str],
    build_timestamp: datetime | None = None,
) -> BuildContext:
    """A build context carrying nothing but the query's dimension filters."""
    return BuildContext(
        session=None,
        metrics=[],
        dimensions=[],
        dimension_filters=filters,
        build_timestamp=build_timestamp or datetime.now(timezone.utc),
    )


def upper_bound_for(filters: list[str], ref: str = "v3.date.date_id") -> int | None:
    """Tightest upper bound the filters place on a dimension reference."""
    return upper_bounds_by_ref(make_context(filters), 1).get(ref)


def lower_bound_for(filters: list[str], ref: str = "v3.date.date_id") -> int | None:
    """Tightest lower bound the filters place on a dimension reference."""
    return lower_bounds_by_ref(make_context(filters), 1).get(ref)


def make_preagg(
    grain_columns: list[str],
    valid_through_ts: int,
    node_revision: NodeRevision | None = None,
    *,
    temporal_partitions: list[str] | None = None,
    min_temporal_partition: list[str] | None = None,
    max_temporal_partition: list[str] | None = None,
) -> PreAggregation:
    """A pre-agg with availability, detached from any session."""
    preagg = PreAggregation(
        id=7,
        node_revision_id=1,
        grain_columns=grain_columns,
        measures=[
            PreAggMeasure(
                name="line_total_sum",
                expression="line_total",
                aggregation="SUM",
                merge="SUM",
                rule=AggregationRule(type=Aggregability.FULL),
                expr_hash=compute_expression_hash("line_total"),
            ),
        ],
        sql="SELECT 1",
        grain_group_hash="hash",
        preagg_hash="fresh001",
    )
    preagg.availability = AvailabilityState(
        catalog="default",
        schema_="analytics",
        table="preagg",
        valid_through_ts=valid_through_ts,
        temporal_partitions=temporal_partitions or [],
        min_temporal_partition=min_temporal_partition or [],
        max_temporal_partition=max_temporal_partition or [],
    )
    if node_revision is not None:
        preagg.node_revision = node_revision
    return preagg


def make_partitioned_revision(
    column_name: str = "order_date",
    format_: str | None = "yyyyMMdd",
) -> NodeRevision:
    """A detached node revision with one temporal partition column."""
    column = Column(name=column_name, type=IntegerType(), order=0)
    column.partition = Partition(
        type_=PartitionType.TEMPORAL,
        granularity=Granularity.DAY,
        format=format_,
    )
    return NodeRevision(
        name="v3.order_details",
        type=NodeType.TRANSFORM,
        version="v1.0",
        columns=[column],
    )


def make_two_axis_revision() -> NodeRevision:
    """A revision partitioned on both a date and an hour column."""
    revision = make_partitioned_revision()
    hour_col = Column(name="order_hour", type=IntegerType(), order=1)
    hour_col.partition = Partition(
        type_=PartitionType.TEMPORAL,
        granularity=Granularity.HOUR,
        format="HH",
    )
    revision.columns = list(revision.columns) + [hour_col]
    return revision


DATE_GRAIN = ["v3.order_details.order_date"]


class TestRenderPartitionValue:
    """Rendering a moment into an integer partition format."""

    @pytest.mark.parametrize(
        "format_, expected",
        [
            ("yyyyMMdd", 20260731),
            ("yyyyMMddHH", 2026073114),
            ("yyyyMM", 202607),
            ("yyyy", 2026),
            # Separators can't produce an integer.
            ("yyyy-MM-dd", None),
            # Out of order, so the integer's ordering isn't chronological.
            ("ddMMyyyy", None),
            ("", None),
            (None, None),
        ],
    )
    def test_render(self, format_, expected):
        moment = datetime(2026, 7, 31, 14, 5, 9, tzinfo=timezone.utc)
        assert render_partition_value(moment, format_) == expected


class TestParsePartitionValue:
    """Reading a partition value back as the day it names."""

    @pytest.mark.parametrize(
        "value, format_, expected",
        [
            ("20260731", "yyyyMMdd", date(2026, 7, 31)),
            # Separators name a day even though they render no integer.
            ("2026-07-31", "yyyy-MM-dd", date(2026, 7, 31)),
            # An hourly value names the day it falls in.
            ("2026073114", "yyyyMMddHH", date(2026, 7, 31)),
            # The value does not match the format.
            ("2026-07-31", "yyyyMMdd", None),
            # No format to read it against.
            ("20260731", None, None),
        ],
    )
    def test_parse(self, value, format_, expected):
        assert parse_partition_value(value, format_) == expected


class TestUpperBounds:
    """Reading the query's ceiling on a dimension out of its filters."""

    @pytest.mark.parametrize(
        "filters, expected",
        [
            ([], None),
            (["v3.date.date_id <= 20250101"], 20250101),
            # A strict < is lowered by one.
            (["v3.date.date_id < 20250102"], 20250101),
            (["v3.date.date_id = 20250101"], 20250101),
            (["v3.date.date_id BETWEEN 20240101 AND 20250101"], 20250101),
            # Either operand order reads the same.
            (["20250101 >= v3.date.date_id"], 20250101),
            (["20250102 > v3.date.date_id"], 20250101),
            # Filters are ANDed, so the tightest ceiling wins.
            (["v3.date.date_id <= 20250601", "v3.date.date_id <= 20250101"], 20250101),
            # No ceiling to read.
            (["v3.date.date_id >= 20250101"], None),
            (["v3.order_details.status = 'shipped'"], None),
            (["v3.date.date_id NOT BETWEEN 20240101 AND 20250101"], None),
            (["v3.date.date_id <= '2025-01-01'"], None),
            (["v3.date.date_id BETWEEN 20240101 AND '2025-01-01'"], None),
            (["DATE_TRUNC('day', v3.date.date_id) <= 20250101"], None),
            # An OR on one reference keeps the looser bound.
            (["v3.date.date_id <= 20250101 OR v3.date.date_id <= 20990101"], 20990101),
            (["v3.date.date_id = 20250101 OR v3.date.date_id = 20250105"], 20250105),
            # An OR with a branch that does not bound the reference bounds nothing.
            (["v3.date.date_id <= 20250101 OR v3.order_details.status = 'a'"], None),
            (["v3.date.date_id <= 20250101 OR v3.date.date_id >= 20250105"], None),
            # IN with integer or digit-string literals reads its largest value.
            (["v3.date.date_id IN (20250103, 20250101, '20250102')"], 20250103),
            (["v3.date.date_id NOT IN (20250101, 20250102)"], None),
            (["v3.date.date_id IN (20250101, 'x')"], None),
            (["v3.date.date_id IN (20250101, '')"], None),
            (["v3.date.date_id IN (SELECT 20250101)"], None),
            # A quoted digit literal reads as its integer.
            (["v3.date.date_id <= '20250101'"], 20250101),
            (['v3.date.date_id <= "20250101"'], 20250101),
            # A strict bound on a yyyyMMdd value steps one calendar day.
            (["v3.date.date_id < 20261201"], 20261130),
            (["v3.date.date_id < 20270101"], 20261231),
            (["v3.date.date_id < 20240301"], 20240229),
            (["v3.date.date_id < '20261201'"], 20261130),
            # Any other value steps one integer.
            (["v3.date.date_id < 2026120100"], 2026120099),
            (["v3.date.date_id < 20261300"], 20261299),
            (["v3.date.date_id < 202612"], 202611),
            # Casts are not read.
            (["v3.date.date_id <= CAST('20250101' AS INT)"], None),
        ],
    )
    def test_upper_bound(self, filters, expected):
        assert upper_bound_for(filters) == expected

    @pytest.mark.parametrize(
        "filters",
        [
            # A negated comparison asserts the opposite of what it reads as.
            ["NOT v3.date.date_id <= 20200101"],
            ["NOT (v3.date.date_id <= 20200101)"],
            # A comparison inside CASE is not asserted by the query at all.
            ["CASE WHEN v3.date.date_id < 20200101 THEN 0 ELSE 1 END = 1"],
            ["NOT (v3.date.date_id <= 20200101 OR v3.date.date_id <= 20990101)"],
            ["v3.date.date_id NOT IN (20200101, 20990101)"],
        ],
    )
    def test_bounds_are_only_read_from_asserted_predicates(self, filters):
        """Reading a bound out of a negation would invert its meaning."""
        ctx = make_context(filters)
        assert upper_bounds_by_ref(ctx, 1) == {}
        assert lower_bounds_by_ref(ctx, 1) == {}

    def test_conjuncts_beside_a_disjunction_still_count(self):
        """An AND-ed bound holds regardless of what the other conjunct says."""
        ctx = make_context(
            ["v3.date.date_id <= 20250101 AND (status = 'a' OR status = 'b')"],
        )
        assert upper_bounds_by_ref(ctx, 1) == {"v3.date.date_id": 20250101}

    def test_role_qualified_reference(self):
        assert (
            upper_bound_for(
                ["v3.date.date_id[order] <= 20250101"],
                "v3.date.date_id[order]",
            )
            == 20250101
        )

    def test_bounds_are_computed_once_per_node_revision(self):
        ctx = make_context(["v3.date.date_id <= 20250101"])
        first = upper_bounds_by_ref(ctx, 1)
        assert upper_bounds_by_ref(ctx, 1) is first

    def test_subscript_over_a_non_column_is_not_a_reference(self):
        subscript = ast.Subscript(
            expr=ast.Number(value=1),
            index=ast.Column(name=ast.Name("order")),
        )
        assert dimension_ref_of_expression(subscript) is None

    def test_non_column_expression_is_not_a_reference(self):
        assert dimension_ref_of_expression(ast.Number(value=1)) is None


class TestLowerBounds:
    """The mirror image: reading the query's floor on a dimension."""

    @pytest.mark.parametrize(
        "filters, expected",
        [
            ([], None),
            (["v3.date.date_id >= 20250101"], 20250101),
            # A strict > is raised by one.
            (["v3.date.date_id > 20250100"], 20250101),
            (["v3.date.date_id = 20250101"], 20250101),
            (["v3.date.date_id BETWEEN 20250101 AND 20260101"], 20250101),
            # Either operand order reads the same.
            (["20250101 <= v3.date.date_id"], 20250101),
            (["20250100 < v3.date.date_id"], 20250101),
            # Filters are ANDed, so the tightest floor wins.
            (["v3.date.date_id >= 20240101", "v3.date.date_id >= 20250101"], 20250101),
            # No floor to read.
            (["v3.date.date_id <= 20250101"], None),
            (["v3.order_details.status = 'shipped'"], None),
            (["v3.date.date_id NOT BETWEEN 20240101 AND 20250101"], None),
            (["v3.date.date_id >= '2025-01-01'"], None),
            (["v3.date.date_id BETWEEN '2025-01-01' AND 20260101"], None),
            (["DATE_TRUNC('day', v3.date.date_id) >= 20250101"], None),
            # An OR on one reference keeps the looser bound.
            (["v3.date.date_id >= 20250101 OR v3.date.date_id >= 20200101"], 20200101),
            (
                [
                    "(v3.date.date_id BETWEEN 20250101 AND 20250105"
                    " AND v3.order_details.status = 'a')"
                    " OR v3.date.date_id = 20250110",
                ],
                20250101,
            ),
            (["v3.date.date_id >= 20250101 OR v3.order_details.status = 'a'"], None),
            # IN reads its smallest value.
            (["v3.date.date_id IN (20250103, '20250101', 20250102)"], 20250101),
            (["v3.date.date_id NOT IN (20250101)"], None),
            (["v3.date.date_id >= '20250101'"], 20250101),
            # A quoted digit string too long for a partition value is not a bound.
            ([f"v3.date.date_id >= '{'1' * 5000}'"], None),
            # A strict bound on a yyyyMMdd value steps one calendar day.
            (["v3.date.date_id > 20261031"], 20261101),
            (["v3.date.date_id > 20240228"], 20240229),
            (["v3.date.date_id > 20261231"], 20270101),
            (["20261031 < v3.date.date_id"], 20261101),
            # The last day a date can name steps one integer instead.
            (["v3.date.date_id > 99991231"], 99991232),
        ],
    )
    def test_lower_bound(self, filters, expected):
        assert lower_bound_for(filters) == expected

    def test_bounds_are_computed_once_per_node_revision(self):
        ctx = make_context(["v3.date.date_id >= 20250101"])
        first = lower_bounds_by_ref(ctx, 1)
        assert lower_bounds_by_ref(ctx, 1) is first

    def test_both_sides_are_cached_separately(self):
        ctx = make_context(["v3.date.date_id BETWEEN 20240101 AND 20250101"])
        assert lower_bounds_by_ref(ctx, 1) == {"v3.date.date_id": 20240101}
        assert upper_bounds_by_ref(ctx, 1) == {"v3.date.date_id": 20250101}


class TestTemporalGrainAxis:
    """Finding the single temporal axis the availability range describes."""

    def test_no_node_revision(self):
        assert temporal_grain_axis(make_preagg(["v3.order_details.status"], 1)) is None

    def test_source_column_directly_in_grain(self):
        preagg = make_preagg(
            DATE_GRAIN,
            20250101,
            node_revision=make_partitioned_revision(),
        )
        assert temporal_grain_axis(preagg) == TemporalAxis(
            "v3.order_details.order_date",
            "yyyyMMdd",
            "order_date",
        )

    def test_temporal_column_absent_from_grain(self):
        preagg = make_preagg(
            ["v3.order_details.status"],
            20250101,
            node_revision=make_partitioned_revision(),
        )
        assert temporal_grain_axis(preagg) is None

    def test_no_temporal_partition_at_all(self):
        revision = NodeRevision(
            name="v3.order_details",
            type=NodeType.TRANSFORM,
            version="v1.0",
            columns=[Column(name="order_date", type=IntegerType(), order=0)],
        )
        preagg = make_preagg(DATE_GRAIN, 20250101, node_revision=revision)
        assert temporal_grain_axis(preagg) is None

    def test_two_temporal_axes_are_not_judged(self):
        """A single covered range can't say which of two axes it belongs to."""
        preagg = make_preagg(
            ["v3.order_details.order_date", "v3.order_details.order_hour"],
            20250101,
            node_revision=make_two_axis_revision(),
        )
        assert temporal_grain_axis(preagg) is None


class TestPreaggIsFresh:
    """The gate itself."""

    def test_gating_off_allows_anything(self, mocker):
        configure(mocker, gating=False)
        preagg = make_preagg(
            DATE_GRAIN,
            20200101,
            node_revision=make_partitioned_revision(),
            max_temporal_partition=["20200101"],
        )
        ctx = make_context(["v3.order_details.order_date <= 20250101"])
        assert preagg_is_fresh(ctx, preagg) is True

    def test_no_temporal_grain_is_not_judged(self, mocker):
        configure(mocker, gating=True)
        preagg = make_preagg(["v3.order_details.status"], 20200101)
        assert preagg_is_fresh(make_context([]), preagg) is True

    def test_query_inside_the_covered_range(self, mocker):
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_partitioned_revision(),
            min_temporal_partition=["20240101"],
            max_temporal_partition=["20250601"],
        )
        ctx = make_context(
            ["v3.order_details.order_date BETWEEN 20250101 AND 20250201"],
        )
        assert preagg_is_fresh(ctx, preagg) is True

    def test_query_reaching_above_the_covered_range(self, mocker):
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_partitioned_revision(),
            min_temporal_partition=["20240101"],
            max_temporal_partition=["20250601"],
        )
        ctx = make_context(["v3.order_details.order_date <= 20251231"])
        assert preagg_is_fresh(ctx, preagg) is False

    def test_query_reaching_below_the_covered_range(self, mocker):
        """A table backfilled only to 2024 can't answer a query about 2020."""
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_partitioned_revision(),
            min_temporal_partition=["20240101"],
            max_temporal_partition=["20250601"],
        )
        ctx = make_context(["v3.order_details.order_date >= 20200101"])
        assert preagg_is_fresh(ctx, preagg) is False

    def test_floor_after_the_covered_end(self, mocker):
        """A query for dates after the table's end asks for nothing it holds."""
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_partitioned_revision(),
            min_temporal_partition=["20240101"],
            max_temporal_partition=["20250601"],
        )
        ctx = make_context(["v3.order_details.order_date >= 20250701"])
        assert preagg_is_fresh(ctx, preagg) is False

    def test_ceiling_before_the_covered_start(self, mocker):
        """A query for dates before the table's start asks for nothing it holds."""
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_partitioned_revision(),
            min_temporal_partition=["20240101"],
            max_temporal_partition=["20250601"],
        )
        ctx = make_context(["v3.order_details.order_date <= 20231231"])
        assert preagg_is_fresh(ctx, preagg) is False

    def test_in_list_outside_the_covered_range(self, mocker):
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_partitioned_revision(),
            min_temporal_partition=["20250104"],
            max_temporal_partition=["20250601"],
        )
        rejected = make_context(
            ["v3.order_details.order_date IN (20250101, 20250102)"],
        )
        assert preagg_is_fresh(rejected, preagg) is False
        covered = make_context(["v3.order_details.order_date IN ('20250104')"])
        assert preagg_is_fresh(covered, preagg) is True

    def test_strict_month_bounds_on_a_month_of_data(self, mocker):
        """``< 20251201`` asks through 20251130, which the table holds."""
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20251130,
            node_revision=make_partitioned_revision(),
            min_temporal_partition=["20251101"],
            max_temporal_partition=["20251130"],
        )
        ctx = make_context(
            [
                "v3.order_details.order_date > 20251031",
                "v3.order_details.order_date < 20251201",
            ],
        )
        assert preagg_is_fresh(ctx, preagg) is True

    def test_lower_bound_in_another_encoding_is_not_judged(self, mocker):
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_partitioned_revision(),
            min_temporal_partition=["1704067200"],
            max_temporal_partition=["20250601"],
        )
        ctx = make_context(["v3.order_details.order_date >= 20240101"])
        assert preagg_is_fresh(ctx, preagg) is True

    def test_another_encoding_is_reported_once(self, mocker, caplog):
        """Four pairs in another encoding give one warning, not four."""
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            1767225600,
            node_revision=make_partitioned_revision(),
            min_temporal_partition=["1704067200"],
            max_temporal_partition=["1767225600"],
        )
        ctx = make_context(
            [
                "v3.order_details.order_date >= 20240101",
                "v3.order_details.order_date <= 20250601",
            ],
        )
        with caplog.at_level("WARNING"):
            assert preagg_is_fresh(ctx, preagg) is True
        warnings = [r for r in caplog.records if r.levelname == "WARNING"]
        assert len(warnings) == 1
        assert "not in the same encoding" in warnings[0].getMessage()

    def test_rejected_preagg_logs_no_encoding_warning(self, mocker, caplog):
        """A pre-agg that one end rejects is judged, so no warning is logged."""
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_partitioned_revision(),
            min_temporal_partition=["1704067200"],
            max_temporal_partition=["20250601"],
        )
        ctx = make_context(["v3.order_details.order_date <= 20251231"])
        with caplog.at_level("WARNING"):
            assert preagg_is_fresh(ctx, preagg) is False
        assert not [r for r in caplog.records if r.levelname == "WARNING"]

    def test_no_recorded_lower_bound_is_not_judged(self, mocker):
        """Without a min there is nothing to reject a historical query against."""
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_partitioned_revision(),
            max_temporal_partition=["20250601"],
        )
        ctx = make_context(["v3.order_details.order_date >= 20200101"])
        assert preagg_is_fresh(ctx, preagg) is True

    def test_unparseable_partition_value_falls_back_to_the_watermark(self, mocker):
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_partitioned_revision(),
            max_temporal_partition=["2025-06-01"],
        )
        ctx = make_context(["v3.order_details.order_date <= 20251231"])
        assert preagg_is_fresh(ctx, preagg) is False

    def test_watermark_stands_in_for_a_missing_max(self, mocker):
        """Externally registered pre-aggs report only the scalar."""
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250101,
            node_revision=make_partitioned_revision(),
        )
        ctx = make_context(["v3.order_details.order_date <= 20250601"])
        assert preagg_is_fresh(ctx, preagg) is False

    def test_epoch_watermark_is_not_compared_with_a_lower_bound(
        self,
        mocker,
        caplog,
    ):
        """
        A pre-agg that reports only an epoch-ms watermark is not judged on the
        query's lower bound, so it logs no encoding warning and is fresh.
        """
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            1767225600000,
            node_revision=make_partitioned_revision(),
        )
        ctx = make_context(["v3.order_details.order_date >= 20250701"])
        with caplog.at_level("WARNING"):
            assert preagg_is_fresh(ctx, preagg) is True
        assert not [r for r in caplog.records if r.levelname == "WARNING"]

    def test_watermark_is_not_compared_with_a_lower_bound(self, mocker):
        """The watermark stands in for the max only against the upper bound."""
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250101,
            node_revision=make_partitioned_revision(),
        )
        ctx = make_context(
            [
                "v3.order_details.order_date >= 20250601",
                "v3.order_details.order_date <= 20250101",
            ],
        )
        assert preagg_is_fresh(ctx, preagg) is True

    def test_min_partition_rejects_before_the_watermark_is_read(self, mocker):
        """A real min partition still rejects when only the watermark is reported."""
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_partitioned_revision(),
            min_temporal_partition=["20240101"],
        )
        ctx = make_context(["v3.order_details.order_date <= 20230101"])
        assert preagg_is_fresh(ctx, preagg) is False

    def test_watermark_in_another_encoding_is_not_judged(self, mocker):
        """An epoch watermark can't be compared to a partition-format bound."""
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            1767225600000,
            node_revision=make_partitioned_revision(),
        )
        ctx = make_context(["v3.order_details.order_date <= 20250601"])
        assert preagg_is_fresh(ctx, preagg) is True

    def test_open_ended_query_without_a_budget(self, mocker):
        configure(mocker, gating=True)
        preagg = make_preagg(
            DATE_GRAIN,
            20200101,
            node_revision=make_partitioned_revision(),
            max_temporal_partition=["20200101"],
        )
        assert preagg_is_fresh(make_context([]), preagg) is True

    def test_open_ended_query_within_the_budget(self, mocker):
        configure(mocker, gating=True, max_staleness=86400 * 7)
        now = datetime(2025, 1, 10, tzinfo=timezone.utc)
        preagg = make_preagg(
            DATE_GRAIN,
            20250108,
            node_revision=make_partitioned_revision(),
            max_temporal_partition=["20250108"],
        )
        assert preagg_is_fresh(make_context([], build_timestamp=now), preagg) is True

    def test_open_ended_query_past_the_budget(self, mocker):
        configure(mocker, gating=True, max_staleness=86400)
        now = datetime(2025, 1, 10, tzinfo=timezone.utc)
        preagg = make_preagg(
            DATE_GRAIN,
            20240101,
            node_revision=make_partitioned_revision(),
            max_temporal_partition=["20240101"],
        )
        assert preagg_is_fresh(make_context([], build_timestamp=now), preagg) is False

    def test_open_ended_query_with_an_unrenderable_format(self, mocker):
        configure(mocker, gating=True, max_staleness=86400)
        preagg = make_preagg(
            DATE_GRAIN,
            20200101,
            node_revision=make_partitioned_revision(format_="yyyy-MM-dd"),
            max_temporal_partition=["20200101"],
        )
        assert preagg_is_fresh(make_context([]), preagg) is True

    def test_open_ended_watermark_in_another_encoding(self, mocker):
        configure(mocker, gating=True, max_staleness=86400)
        now = datetime(2025, 1, 10, tzinfo=timezone.utc)
        preagg = make_preagg(
            DATE_GRAIN,
            1767225600000,
            node_revision=make_partitioned_revision(),
        )
        assert preagg_is_fresh(make_context([], build_timestamp=now), preagg) is True

    def test_the_whole_build_is_judged_against_one_instant(self, mocker):
        """build_timestamp is fixed per request, not read per pre-agg."""
        configure(mocker, gating=True, max_staleness=86400)
        ctx = make_context([])
        assert ctx.build_timestamp is ctx.build_timestamp


class TestMultiColumnTemporalPartitions:
    """
    Placing the axis's entry in a multi-column min/max list.

    ``min_temporal_partition`` runs parallel to ``temporal_partitions``, so a
    table partitioned by date and hour reports ``["20250101", "00"]``.
    """

    def _preagg(self, mocker, **availability):
        configure(mocker, gating=True)
        # Only order_date is in the grain, so it is the single axis; order_hour
        # is a partition column of the parent that the grain doesn't carry.
        return make_preagg(
            DATE_GRAIN,
            20250601,
            node_revision=make_two_axis_revision(),
            **availability,
        )

    def test_aligned_by_column_name(self, mocker):
        preagg = self._preagg(
            mocker,
            temporal_partitions=["order_date", "order_hour"],
            max_temporal_partition=["20250601", "23"],
        )
        ctx = make_context(["v3.order_details.order_date <= 20251231"])
        assert preagg_is_fresh(ctx, preagg) is False

    def test_axis_absent_from_the_declared_columns(self, mocker):
        """Nothing places the values, so the max is declined and the scalar used."""
        preagg = self._preagg(
            mocker,
            temporal_partitions=["dt", "hr"],
            max_temporal_partition=["20991231", "23"],
        )
        ctx = make_context(["v3.order_details.order_date <= 20251231"])
        assert preagg_is_fresh(ctx, preagg) is False

    def test_list_length_contradicts_the_declared_columns(self, mocker):
        preagg = self._preagg(
            mocker,
            temporal_partitions=["order_date", "order_hour"],
            max_temporal_partition=["20991231"],
        )
        ctx = make_context(["v3.order_details.order_date <= 20251231"])
        assert preagg_is_fresh(ctx, preagg) is False

    def test_a_lone_value_needs_no_placing(self, mocker):
        preagg = self._preagg(
            mocker,
            temporal_partitions=["order_date"],
            max_temporal_partition=["20991231"],
        )
        ctx = make_context(["v3.order_details.order_date <= 20251231"])
        assert preagg_is_fresh(ctx, preagg) is True


class TestCubeCoversQueryRange:
    """The availability range check for cubes, on its own."""

    REF = "v3.date.date_id[order]"

    def _cube(
        self,
        min_: list[str] | None = None,
        max_: list[str] | None = None,
        *,
        partitions: int = 1,
        available: bool = True,
    ):
        availability = AvailabilityState(
            catalog="default",
            schema_="analytics",
            table="cube_table",
            valid_through_ts=20261110,
            min_temporal_partition=min_,
            max_temporal_partition=max_,
        )
        return SimpleNamespace(
            name="v3.some_cube",
            availability=availability if available else None,
            temporal_partition_columns=lambda: (
                [SimpleNamespace(cube_element_name=self.REF)] * partitions
            ),
        )

    def test_covered(self):
        cube = self._cube(["20261101"], ["20261110"])
        lower, upper = {self.REF: 20261101}, {self.REF: 20261110}
        assert cube_covers_query_range(cube, lower, upper) is True

    def test_below_the_range(self):
        cube = self._cube(["20261104"], ["20261104"])
        lower, upper = {self.REF: 20261101}, {self.REF: 20261103}
        assert cube_covers_query_range(cube, lower, upper) is False

    def test_above_the_range(self):
        cube = self._cube(["20261101"], ["20261104"])
        assert cube_covers_query_range(cube, {}, {self.REF: 20261105}) is False

    def test_floor_after_the_range(self):
        cube = self._cube(["20261101"], ["20261110"])
        assert cube_covers_query_range(cube, {self.REF: 20261120}, {}) is False

    def test_ceiling_before_the_range(self):
        cube = self._cube(["20261101"], ["20261110"])
        assert cube_covers_query_range(cube, {}, {self.REF: 20261020}) is False

    def test_bound_on_another_dimension_is_ignored(self):
        cube = self._cube(["20261104"], ["20261104"])
        other = {"v3.date.date_id[ship]": 20261101}
        assert cube_covers_query_range(cube, other, other) is True

    @staticmethod
    def _warnings(caplog) -> list[str]:
        return [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]

    def test_no_availability_is_not_judged(self, caplog):
        cube = self._cube(["20261104"], ["20261104"], available=False)
        with caplog.at_level("WARNING"):
            assert cube_covers_query_range(cube, {self.REF: 20261101}, {}) is True
        assert self._warnings(caplog) == []

    @pytest.mark.parametrize(
        ("min_", "max_", "partitions", "reason"),
        [
            (["20261104"], ["20261104"], 2, "it has 2 temporal partitions, not 1"),
            (None, ["20261104"], 1, "min_temporal_partition is missing"),
            (["20261104"], [], 1, "max_temporal_partition is missing"),
            (
                ["20261104", "00"],
                ["20261104"],
                1,
                "min_temporal_partition has 2 values",
            ),
            (
                ["20261104"],
                ["2026-11-04"],
                1,
                "max_temporal_partition '2026-11-04' is not an integer",
            ),
        ],
    )
    def test_unjudged_cube_warns_once_for_a_bounded_query(
        self,
        caplog,
        min_,
        max_,
        partitions,
        reason,
    ):
        """The gate passes a cube it cannot judge, and says which and why."""
        cube = self._cube(min_, max_, partitions=partitions)
        with caplog.at_level("WARNING"):
            assert cube_covers_query_range(cube, {self.REF: 20261104}, {}) is True
        warnings = self._warnings(caplog)
        assert len(warnings) == 1
        assert "v3.some_cube" in warnings[0]
        assert reason in warnings[0]

    def test_no_temporal_partition_logs_at_debug(self, caplog):
        """
        A cube with no temporal partition is normal, so a bounded query logs
        it at DEBUG, once per gate call, and no warning.
        """
        cube = self._cube(["20261104"], ["20261104"], partitions=0)
        with caplog.at_level("DEBUG"):
            assert cube_covers_query_range(cube, {self.REF: 20261104}, {}) is True
        assert self._warnings(caplog) == []
        debug = [
            r.getMessage()
            for r in caplog.records
            if r.levelname == "DEBUG" and "v3.some_cube" in r.getMessage()
        ]
        assert len(debug) == 1
        assert "has no temporal partition" in debug[0]

    @pytest.mark.parametrize(
        ("min_", "max_", "partitions"),
        [
            (["20261104"], ["20261104"], 0),
            (["20261104"], ["20261104"], 2),
            (None, None, 1),
            (["20261104", "00"], ["20261104", "23"], 1),
            (["x"], ["y"], 1),
        ],
    )
    def test_unjudged_cube_is_silent_for_an_unbounded_query(
        self,
        caplog,
        min_,
        max_,
        partitions,
    ):
        cube = self._cube(min_, max_, partitions=partitions)
        with caplog.at_level("WARNING"):
            assert cube_covers_query_range(cube, {}, {}) is True
        assert self._warnings(caplog) == []

    def test_bound_on_another_dimension_is_silent(self, caplog):
        """A bound on a dimension other than the temporal partition is not one."""
        other = {"v3.date.date_id[ship]": 20261101}
        with caplog.at_level("WARNING"):
            for partitions in (1, 2):
                cube = self._cube(None, None, partitions=partitions)
                assert cube_covers_query_range(cube, other, other) is True
        assert self._warnings(caplog) == []

    def test_rejected_cube_logs_no_warning(self, caplog):
        """A cube that one end rejects is judged, even if the other is missing."""
        cube = self._cube(None, ["20261104"])
        with caplog.at_level("WARNING"):
            assert cube_covers_query_range(cube, {}, {self.REF: 20261110}) is False
        assert self._warnings(caplog) == []

    def test_another_encoding_is_declined(self, caplog):
        """A bound in another encoding cannot be judged, so it is not gated."""
        cube = self._cube(["2026110400"], ["2026110423"])
        with caplog.at_level("WARNING"):
            assert cube_covers_query_range(cube, {self.REF: 20261101}, {}) is True
        assert "not in the same encoding" in caplog.text

    def test_all_problems_share_one_warning(self, caplog):
        """Four pairs in another encoding and a bad end give one warning."""
        cube = self._cube(["2026110400"], ["2026110423", "x"])
        lower, upper = {self.REF: 20261101}, {self.REF: 20261102}
        with caplog.at_level("WARNING"):
            assert cube_covers_query_range(cube, lower, upper) is True
        warnings = self._warnings(caplog)
        assert len(warnings) == 1
        assert "max_temporal_partition has 2 values" in warnings[0]
        assert "coverage 2026110400 is not in the same encoding" in warnings[0]
