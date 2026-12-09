"""Regressions for precise SQL expression dependencies."""

import asyncio
import copy

import pytest

import datajunction_server.database  # noqa: F401
from datajunction_server.models.deployment import (
    ColumnSpec,
    CubeSpec,
    MetricSpec,
    SourceSpec,
    TransformSpec,
)
from datajunction_server.semantic_fingerprints.v2 import (
    ComponentKey,
    SemanticGraphSnapshot,
    compare_components,
)
from datajunction_server.semantic_fingerprints.v2_configured import (
    compute_configured_v2_fingerprints,
)
from datajunction_server.semantic_fingerprints.v2_dependencies import (
    _BoundInput,
    _BoundOutput,
    _BoundSource,
    _Unsupported,
    _bind_expression,
    _compile_pass_through_ctes,
    _numeric_literals,
)
from datajunction_server.sql.parsing import ast


def _evaluate(specs):
    return asyncio.run(
        compute_configured_v2_fingerprints(
            SemanticGraphSnapshot(specs),
        ),
    )


def _rollup_specs(
    *,
    first_adjustment: int = 0,
    having_threshold: int = 0,
    group_employee: bool = False,
    reverse_group_order: bool = False,
    cte_name: str = "base",
):
    source_columns = [
        ColumnSpec(name="department", type="string"),
        ColumnSpec(name="employee_id", type="bigint"),
        *[
            ColumnSpec(name=f"amount_{index:02d}", type="double")
            for index in range(1, 13)
        ],
    ]
    source = SourceSpec(
        name="ns.payroll_source",
        catalog="warehouse",
        schema_="payroll",
        table="payroll",
        columns=source_columns,
        primary_key=["employee_id"],
    )
    cte_projection = ["department", "employee_id"]
    for index in range(1, 13):
        amount = f"amount_{index:02d}"
        cte_projection.append(
            f"{amount} + {first_adjustment} AS {amount}" if index == 1 else amount,
        )
    cte_sql = ", ".join(cte_projection)
    aggregate_projection = ["department"] + [
        f"SUM(amount_{index:02d}) AS total_{index:02d}" for index in range(1, 13)
    ]
    group_by = (
        "employee_id, department"
        if group_employee and reverse_group_order
        else "department, employee_id"
        if group_employee
        else "department"
    )
    query = (
        f"WITH {cte_name} AS ("
        f"SELECT {cte_sql} FROM ns.payroll_source"
        ") SELECT "
        f"{', '.join(aggregate_projection)} FROM {cte_name} "
        f"GROUP BY {group_by} "
        f"HAVING COUNT(*) > {having_threshold}"
    )
    rollup_columns = [
        ColumnSpec(name="department", type="string"),
        *[
            ColumnSpec(name=f"total_{index:02d}", type="double")
            for index in range(1, 13)
        ],
    ]
    rollup = TransformSpec(
        name="ns.payroll_rollup",
        query=query,
        columns=rollup_columns,
        primary_key=["department"],
    )
    metrics = [
        MetricSpec(
            name=f"ns.payroll_total_{index:02d}",
            query=f"SELECT SUM(total_{index:02d}) FROM ns.payroll_rollup",
        )
        for index in range(1, 13)
    ]
    cubes = [
        CubeSpec(
            name=f"ns.payroll_cube_{index:02d}",
            metrics=[metric.rendered_name],
        )
        for index, metric in enumerate(metrics, start=1)
    ]
    nodes = [source, rollup, *metrics, *cubes]
    return {node.rendered_name: node for node in nodes}


def test_pass_through_cte_grouping_prunes_unrelated_aggregate_outputs():
    before = _evaluate(_rollup_specs(first_adjustment=0))
    after = _evaluate(_rollup_specs(first_adjustment=1))

    assert before.nodes["ns.payroll_rollup"].precision == "precise"
    assert after.nodes["ns.payroll_rollup"].precision == "precise"
    assert (
        compare_components(
            before.nodes["ns.payroll_rollup"].outputs["total_01"],
            after.nodes["ns.payroll_rollup"].outputs["total_01"],
        )
        == "changed"
    )
    for index in range(2, 13):
        output = f"total_{index:02d}"
        metric = f"ns.payroll_total_{index:02d}"
        assert (
            compare_components(
                before.nodes["ns.payroll_rollup"].outputs[output],
                after.nodes["ns.payroll_rollup"].outputs[output],
            )
            == "unchanged"
        )
        assert (
            compare_components(before.nodes[metric].full, after.nodes[metric].full)
            == "unchanged"
        )
    assert (
        compare_components(
            before.nodes["ns.payroll_total_01"].full,
            after.nodes["ns.payroll_total_01"].full,
        )
        == "changed"
    )
    changed_metrics = {
        name
        for name in (f"ns.payroll_total_{index:02d}" for index in range(1, 13))
        if compare_components(before.nodes[name].full, after.nodes[name].full)
        == "changed"
    }
    changed_cubes = {
        name
        for name in (f"ns.payroll_cube_{index:02d}" for index in range(1, 13))
        if compare_components(before.nodes[name].full, after.nodes[name].full)
        == "changed"
    }
    assert changed_metrics == {"ns.payroll_total_01"}
    assert changed_cubes == {"ns.payroll_cube_01"}


def test_group_by_and_having_change_the_population_dependencies():
    before = _evaluate(_rollup_specs(having_threshold=0))
    after = _evaluate(_rollup_specs(having_threshold=1))

    assert (
        compare_components(
            before.nodes["ns.payroll_rollup"].rows,
            after.nodes["ns.payroll_rollup"].rows,
        )
        == "changed"
    )
    for index in range(1, 13):
        metric = f"ns.payroll_total_{index:02d}"
        assert (
            compare_components(before.nodes[metric].full, after.nodes[metric].full)
            == "changed"
        )


def test_group_key_change_invalidates_aggregate_populations():
    before = _evaluate(_rollup_specs())
    after = _evaluate(_rollup_specs(group_employee=True))

    assert (
        compare_components(
            before.nodes["ns.payroll_rollup"].rows,
            after.nodes["ns.payroll_rollup"].rows,
        )
        == "changed"
    )
    for index in range(1, 13):
        metric = f"ns.payroll_total_{index:02d}"
        assert (
            compare_components(before.nodes[metric].full, after.nodes[metric].full)
            == "changed"
        )


def test_group_key_order_is_irrelevant():
    before = _evaluate(
        _rollup_specs(group_employee=True, reverse_group_order=False),
    )
    after = _evaluate(
        _rollup_specs(group_employee=True, reverse_group_order=True),
    )

    for name in ("ns.payroll_rollup", "ns.payroll_total_01", "ns.payroll_cube_01"):
        assert compare_components(before.nodes[name].full, after.nodes[name].full) == (
            "unchanged"
        )


def test_simple_cte_alias_rename_is_normalized():
    before = _evaluate(_rollup_specs())
    after = _evaluate(_rollup_specs(cte_name="staged"))

    for name in (
        "ns.payroll_rollup",
        "ns.payroll_total_01",
        "ns.payroll_cube_01",
    ):
        assert (
            compare_components(before.nodes[name].full, after.nodes[name].full)
            == "unchanged"
        )


@pytest.mark.parametrize(
    "query,precision",
    [
        (
            "WITH t AS (SELECT payload FROM ns.source) SELECT payload.id AS result FROM t",
            "precise",
        ),
        (
            "WITH t AS (SELECT amount FROM ns.source) "
            "SELECT unsupported_function(amount) AS result FROM t",
            "conservative",
        ),
    ],
    ids=["struct-output", "unknown-function"],
)
def test_cte_provider_dependencies_resolve_without_synthetic_components(
    query,
    precision,
):
    source = SourceSpec(
        name="ns.source",
        catalog="warehouse",
        schema_="sales",
        table="source",
        columns=[
            ColumnSpec(name="payload", type="struct<id:double,other:double>"),
            ColumnSpec(name="amount", type="double"),
        ],
    )
    transform = TransformSpec(
        name="ns.cte_transform",
        query=query,
        columns=[ColumnSpec(name="result", type="double")],
    )
    metric = MetricSpec(
        name="ns.cte_metric",
        query="SELECT COUNT(*) FROM ns.cte_transform",
    )
    cube = CubeSpec(name="ns.cte_cube", metrics=[metric.rendered_name])
    specs = {spec.rendered_name: spec for spec in (source, transform, metric, cube)}

    before = _evaluate(specs)
    repeated = _evaluate(copy.deepcopy(specs))

    assert before.nodes["ns.cte_transform"].precision == precision
    assert all(
        dependency.node != "__inline_cte__"
        for dependencies in before.bindings.values()
        for _, dependency in dependencies
    )
    for name in ("ns.cte_transform", "ns.cte_metric", "ns.cte_cube"):
        assert before.nodes[name].full.digest is not None
        assert (
            compare_components(before.nodes[name].full, repeated.nodes[name].full)
            == "unchanged"
        )

    if precision == "precise":
        renamed_specs = copy.deepcopy(specs)
        renamed_specs["ns.cte_transform"].query = (
            "WITH t AS (SELECT payload AS contents FROM ns.source) "
            "SELECT contents.id AS result FROM t"
        )
        renamed = _evaluate(renamed_specs)
        assert (
            compare_components(
                before.nodes["ns.cte_transform"].full,
                renamed.nodes["ns.cte_transform"].full,
            )
            == "unchanged"
        )
        renamed_specs["ns.cte_transform"].query = query.replace(
            "payload.id",
            "payload.other",
        )
        assert (
            compare_components(
                before.nodes["ns.cte_transform"].full,
                _evaluate(renamed_specs).nodes["ns.cte_transform"].full,
            )
            == "changed"
        )

    changed_specs = copy.deepcopy(specs)
    changed_specs["ns.source"].table = "source_v2"
    changed = _evaluate(changed_specs)
    for name in ("ns.cte_transform", "ns.cte_metric", "ns.cte_cube"):
        assert (
            compare_components(before.nodes[name].full, changed.nodes[name].full)
            == "changed"
        )


def test_unsupported_cte_shape_keeps_conservative_fallback():
    unsupported = _rollup_specs()
    unsupported["ns.payroll_rollup"].query = unsupported[
        "ns.payroll_rollup"
    ].query.replace(
        "SELECT department, employee_id, amount_01 + 0 AS amount_01",
        "SELECT DISTINCT department, employee_id, amount_01 + 0 AS amount_01",
    )
    result = _evaluate(unsupported)

    assert result.nodes["ns.payroll_rollup"].precision != "precise"


@pytest.mark.parametrize(
    "rewrite",
    [
        lambda query: query.replace("WITH base AS", 'WITH "base" AS').replace(
            " FROM base ",
            ' FROM "base" ',
        ),
        lambda query: query.replace(
            "amount_01 + 0 AS amount_01",
            "amount_01 + 0",
        ),
    ],
    ids=["quoted-cte-name", "unaliased-computed-output"],
)
def test_ambiguous_cte_identifiers_and_output_names_fallback(rewrite):
    unsupported = _rollup_specs()
    unsupported["ns.payroll_rollup"].query = rewrite(
        unsupported["ns.payroll_rollup"].query,
    )
    result = _evaluate(unsupported)

    assert result.nodes["ns.payroll_rollup"].precision != "precise"


def test_numeric_literal_binding_follows_sql_order_across_cte_and_grouping():
    query = (
        "WITH prepared AS ("
        "SELECT amount + 0.25 AS adjusted FROM ns.numeric_source "
        "WHERE amount > 1.5) "
        "SELECT SUM(adjusted) AS total FROM prepared "
        "GROUP BY adjusted / 2.75 HAVING SUM(adjusted) > 3.5"
    )
    source = SourceSpec(
        name="ns.numeric_source",
        catalog="warehouse",
        schema_="payroll",
        table="numeric_source",
        columns=[ColumnSpec(name="amount", type="double")],
    )
    rollup = TransformSpec(
        name="ns.numeric_rollup",
        query=query,
        columns=[ColumnSpec(name="total", type="double")],
    )
    numeric_ast = rollup.query_ast
    literal_map = _numeric_literals(numeric_ast, rollup.rendered_query)

    assert sorted(literal_map.values()) == ["0.25", "1.5", "2.75", "3.5"]
    assert all(
        str(number) == literal_map[id(number)]
        for number in numeric_ast.find_all(ast.Number)
    )

    graph = _evaluate(
        {
            source.rendered_name: source,
            rollup.rendered_name: rollup,
        },
    )
    assert graph.nodes["ns.numeric_rollup"].precision == "precise"

    for old, new in (
        ("0.25", "0.5"),
        ("1.5", "1.6"),
        ("2.75", "2.8"),
        ("3.5", "3.6"),
    ):
        changed_rollup = TransformSpec(
            name="ns.numeric_rollup",
            query=query.replace(old, new),
            columns=[ColumnSpec(name="total", type="double")],
        )
        after = _evaluate(
            {
                source.rendered_name: source,
                changed_rollup.rendered_name: changed_rollup,
            },
        )
        assert after.nodes["ns.numeric_rollup"].precision == "precise"
        assert (
            compare_components(
                graph.nodes["ns.numeric_rollup"].full,
                after.nodes["ns.numeric_rollup"].full,
            )
            == "changed"
        )


def test_exponential_cte_expansion_falls_back_within_a_fixed_budget():
    ctes = ["base AS (SELECT value FROM ns.source)"]
    previous = "base"
    for index in range(1, 12):
        current = f"stage_{index}"
        ctes.append(
            f"{current} AS (SELECT value + value AS value FROM {previous})",
        )
        previous = current
    source = SourceSpec(
        name="ns.source",
        catalog="warehouse",
        schema_="payroll",
        table="source",
        columns=[ColumnSpec(name="value", type="double")],
    )
    transform = TransformSpec(
        name="ns.expanding",
        query=f"WITH {', '.join(ctes)} SELECT value FROM {previous}",
    )

    result = _evaluate(
        {source.rendered_name: source, transform.rendered_name: transform},
    )

    assert result.nodes["ns.expanding"].precision != "precise"
    assert "cte_expansion_limit" in result.nodes["ns.expanding"].reasons

    repeated_cte_expression = " + ".join(["value"] * 250)
    repeated_output_expression = " + ".join(["prepared_value"] * 10)
    top_level = TransformSpec(
        name="ns.top_level_expanding",
        query=(
            "WITH prepared AS ("
            f"SELECT {repeated_cte_expression} AS prepared_value FROM ns.source) "
            f"SELECT {repeated_output_expression} AS total FROM prepared"
        ),
    )
    top_level_result = _evaluate(
        {
            source.rendered_name: source,
            top_level.rendered_name: top_level,
        },
    )

    assert top_level_result.nodes["ns.top_level_expanding"].precision != "precise"
    assert (
        "cte_expansion_limit"
        in top_level_result.nodes["ns.top_level_expanding"].reasons
    )

    linear_ctes = ["base AS (SELECT value FROM ns.source)"]
    previous = "base"
    for index in range(1, 33):
        current = f"pass_{index}"
        linear_ctes.append(f"{current} AS (SELECT value FROM {previous})")
        previous = current
    linear = TransformSpec(
        name="ns.deep_ctes",
        query=f"WITH {', '.join(linear_ctes)} SELECT value FROM {previous}",
    )
    linear_result = _evaluate(
        {source.rendered_name: source, linear.rendered_name: linear},
    )

    assert linear_result.nodes["ns.deep_ctes"].precision != "precise"
    assert "cte_count_limit" in linear_result.nodes["ns.deep_ctes"].reasons


@pytest.mark.parametrize(
    ("query", "reason"),
    [
        (
            "SELECT SUM(amount) AS total FROM ns.source GROUP BY SUM(amount)",
            "unsupported_group_by",
        ),
        (
            "WITH base AS (SELECT amount FROM ns.source), "
            "base AS (SELECT amount FROM ns.source) SELECT amount FROM base",
            "unsupported_cte_declaration",
        ),
        (
            "WITH base AS (SELECT 1 AS amount) SELECT amount FROM base",
            "unsupported_cte_source",
        ),
        (
            "WITH base AS (SELECT `amount` FROM ns.source) SELECT amount FROM base",
            "unsupported_cte_identifier",
        ),
        (
            "WITH base AS (SELECT column1 FROM VALUES (1) AS v) "
            "SELECT column1 FROM base",
            "unsupported_cte_source",
        ),
        (
            "WITH first_cte AS (SELECT amount FROM later_cte), "
            "later_cte AS (SELECT amount FROM ns.source) "
            "SELECT amount FROM first_cte",
            "unsupported_cte_reference",
        ),
        (
            "WITH base AS (SELECT amount FROM ns.source), "
            "later AS (SELECT amount FROM `base`) SELECT amount FROM later",
            "unsupported_cte_identifier",
        ),
        (
            "WITH base AS (SELECT amount AS `value` FROM ns.source) "
            "SELECT value FROM base",
            "unsupported_cte_identifier",
        ),
        (
            "WITH base AS (SELECT amount AS value, amount AS VALUE FROM ns.source) "
            "SELECT value FROM base",
            "unsupported_cte_outputs",
        ),
        (
            "WITH base AS (SELECT SUM(amount) AS value FROM ns.source) "
            "SELECT value FROM base",
            "unsupported_cte_aggregate",
        ),
        (
            "WITH base AS (SELECT amount FROM ns.source), "
            "next AS (SELECT missing + 1 AS value FROM base) "
            "SELECT value FROM next",
            "resolved_column_schema_missing",
        ),
        (
            "WITH base AS (SELECT amount FROM ns.source) SELECT amount FROM `base`",
            "unsupported_cte_identifier",
        ),
        (
            "WITH base AS (SELECT amount FROM ns.source) "
            "SELECT amount FROM base AS staged",
            None,
        ),
    ],
)
def test_unsupported_cte_shapes_keep_conservative_fallback(query, reason):
    source = SourceSpec(
        name="ns.source",
        catalog="warehouse",
        schema_="sales",
        table="source",
        columns=[ColumnSpec(name="amount", type="double")],
    )
    transform = TransformSpec(name="ns.unsupported", query=query)
    result = _evaluate(
        {source.rendered_name: source, transform.rendered_name: transform},
    )

    if reason is not None:
        assert result.nodes["ns.unsupported"].precision != "precise"
        assert reason in result.nodes["ns.unsupported"].reasons
    else:
        assert result.nodes["ns.unsupported"].precision == "precise"


def test_nested_cte_declarations_fall_back():
    source = SourceSpec(
        name="ns.source",
        catalog="warehouse",
        schema_="sales",
        table="source",
        columns=[ColumnSpec(name="amount", type="double")],
    )
    spec = TransformSpec(
        name="ns.nested_cte",
        query="WITH base AS (SELECT amount FROM ns.source) SELECT amount FROM base",
    )
    query = copy.deepcopy(spec.query_ast)
    query.ctes[0].ctes.append(copy.deepcopy(query.ctes[0]))
    specs = {source.rendered_name: source}

    with pytest.raises(_Unsupported, match="unsupported_cte_shape"):
        _compile_pass_through_ctes(
            query,
            specs,
            SemanticGraphSnapshot(specs),
            {},
            {},
            [0],
        )


def test_joined_cte_columns_are_inlined_and_checked(monkeypatch):
    output = _BoundOutput(
        expression={"source": "amount"},
        dependencies=(("amount", ComponentKey("ns.source", "output", "amount")),),
        expansion_cost=1,
    )
    cte = _BoundInput(
        provider="__inline_cte__",
        schema={"amount": ColumnSpec(name="amount", type="struct<value:string>")},
        aliases=frozenset({"c"}),
        is_source=False,
        output_bindings={"amount": output},
    )
    other = _BoundInput(
        provider="ns.other",
        schema={"value": ColumnSpec(name="value", type="double")},
        aliases=frozenset({"o"}),
        is_source=False,
    )
    source = _BoundSource(
        provider=cte.provider,
        schema=cte.schema,
        aliases=frozenset({"c", "o"}),
        is_source=False,
        numeric_literals={},
        inputs=(cte, other),
    )
    projection = TransformSpec(name="ns.projection", query="SELECT c.amount").query_ast
    expression = projection.select.projection[0]
    shape, _, _ = _bind_expression(expression, source)
    assert shape["ast"] == {"inline_expression": output.expression}

    for query, reason, outputs in (
        ("SELECT c.amount.value", "unsupported_cte_column_path", {"amount": output}),
        (
            "SELECT c.`amount`",
            "unsupported_cte_identifier",
            {"amount": output},
        ),
        ("SELECT c.amount", "resolved_column_schema_missing", {}),
    ):
        cte_with_outputs = _BoundInput(
            provider=cte.provider,
            schema=cte.schema,
            aliases=cte.aliases,
            is_source=False,
            output_bindings=outputs,
        )
        joined_source = _BoundSource(
            provider=cte.provider,
            schema=cte.schema,
            aliases=frozenset({"c", "o"}),
            is_source=False,
            numeric_literals={},
            inputs=(cte_with_outputs, other),
        )
        expression = TransformSpec(
            name="ns.invalid",
            query=query,
        ).query_ast.select.projection[0]
        if "`" in query:
            with monkeypatch.context() as patch:
                patch.setattr(
                    "datajunction_server.semantic_fingerprints.v2_dependencies._resolve_join_column",
                    lambda *_args: (cte_with_outputs, ["amount"], True),
                )
                with pytest.raises(_Unsupported, match=reason):
                    _bind_expression(expression, joined_source)
        else:
            with pytest.raises(_Unsupported, match=reason):
                _bind_expression(expression, joined_source)


def test_non_joined_cte_columns_are_inlined_and_checked():
    output = _BoundOutput(
        expression={"source": "amount"},
        dependencies=(("amount", ComponentKey("ns.source", "output", "amount")),),
        expansion_cost=1,
    )
    provider = _BoundInput(
        provider="__inline_cte__",
        schema={"amount": ColumnSpec(name="amount", type="double")},
        aliases=frozenset({"base"}),
        is_source=False,
        output_bindings={"amount": output},
    )
    source = _BoundSource(
        provider=provider.provider,
        schema=provider.schema,
        aliases=provider.aliases,
        is_source=False,
        numeric_literals={},
        inputs=(provider,),
    )
    expression = TransformSpec(
        name="ns.projection",
        query="SELECT amount",
    ).query_ast.select.projection[0]
    shape, _, _ = _bind_expression(expression, source)
    assert shape["ast"] == {"inline_expression": output.expression}

    quoted = TransformSpec(
        name="ns.quoted",
        query="SELECT `amount`",
    ).query_ast.select.projection[0]
    with pytest.raises(_Unsupported, match="unsupported_cte_identifier"):
        _bind_expression(quoted, source)

    missing_provider = _BoundInput(
        provider=provider.provider,
        schema=provider.schema,
        aliases=provider.aliases,
        is_source=False,
        output_bindings={},
    )
    missing_source = _BoundSource(
        provider=missing_provider.provider,
        schema=missing_provider.schema,
        aliases=missing_provider.aliases,
        is_source=False,
        numeric_literals={},
        inputs=(missing_provider,),
    )
    with pytest.raises(_Unsupported, match="resolved_column_schema_missing"):
        _bind_expression(expression, missing_source)
