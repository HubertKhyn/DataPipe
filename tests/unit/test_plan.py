"""Unit tests for plan validation and output schema derivation (E02, E04, T01, T02, T07, T08)."""

from __future__ import annotations

import pytest

from datapipe.errors import PlanError
from datapipe.plan import (
    PlanBuilder,
    create_builtin_registry,
    derive_output_schema,
)


@pytest.mark.parametrize(
    ("steps", "message"),
    [
        pytest.param(
            [{"aggregate": {"operation": "count"}}],
            "step 'aggregate' must immediately follow 'group'",
            id="aggregate-without-group",
        ),
        pytest.param(
            [{"group": {"by": "dept"}}],
            "trailing 'group' step must be followed by 'aggregate'",
            id="group-without-aggregate",
        ),
        pytest.param(
            [
                {"group": {"by": "dept"}},
                {"limit": {"count": 5}},
            ],
            "step 'group' must be immediately followed by 'aggregate'",
            id="non-aggregate-after-group",
        ),
    ],
)
def test_b1_e02_rejects_invalid_group_aggregate_sequences(
    steps: list[dict[str, object]],
    message: str,
) -> None:
    builder = PlanBuilder()
    registry = create_builtin_registry()

    with pytest.raises(PlanError, match=message):
        builder.build(steps, registry)


@pytest.mark.parametrize(
    "raw_steps",
    [
        pytest.param("not-a-list", id="steps-not-list"),
        pytest.param([{}], id="empty-step-mapping"),
        pytest.param([{"limit": {"count": 1}, "select": {"columns": ["a"]}}], id="multi-key-step"),
        pytest.param([{"unknown_step": {}}], id="unknown-step-name"),
        pytest.param([{"limit": {"count": 1, "extra": 2}}], id="unknown-param-key"),
        pytest.param([{"rename": {"column": "a"}}], id="missing-required-key"),
        pytest.param([{"select": "not-a-mapping"}], id="params-not-mapping"),
    ],
)
def test_b1_e02_rejects_unknown_steps_and_malformed_step_shapes(
    raw_steps: object,
) -> None:
    builder = PlanBuilder()
    registry = create_builtin_registry()

    with pytest.raises(PlanError):
        builder.build(raw_steps, registry)


def test_b1_e02_accepts_empty_steps_list() -> None:
    plan = PlanBuilder().build([], create_builtin_registry())
    assert plan.steps == ()
    assert derive_output_schema(("a", "b"), plan.steps) == ("a", "b")
    assert derive_output_schema(None, plan.steps) is None


@pytest.mark.parametrize(
    "filter_params",
    [
        pytest.param({"column": "x", "operator": "approx", "value": 1}, id="unknown-operator"),
        pytest.param({"column": "x", "operator": "is_null", "value": None}, id="is-null-with-value"),
        pytest.param({"column": "x", "operator": "is_not_null", "value": 1}, id="is-not-null-with-value"),
        pytest.param({"column": "x", "operator": "eq"}, id="eq-missing-value"),
        pytest.param({"column": "x", "operator": "lt"}, id="lt-missing-value"),
    ],
)
def test_b1_t01_rejects_invalid_filter_configs(filter_params: dict[str, object]) -> None:
    with pytest.raises(PlanError):
        PlanBuilder().build([{"filter": filter_params}], create_builtin_registry())


@pytest.mark.parametrize(
    "columns",
    [
        pytest.param([], id="empty-select-columns"),
        pytest.param(["a", "a"], id="duplicate-select-columns"),
        pytest.param([""], id="empty-column-name"),
    ],
)
def test_b1_t02_rejects_empty_or_duplicate_select_columns(columns: list[str]) -> None:
    with pytest.raises(PlanError):
        PlanBuilder().build([{"select": {"columns": columns}}], create_builtin_registry())


@pytest.mark.parametrize(
    "sort_params",
    [
        pytest.param({"by": ["a"], "direction": "up"}, id="invalid-direction-str"),
        pytest.param({"by": ["a"], "direction": 1}, id="invalid-direction-int"),
        pytest.param({"by": []}, id="empty-sort-by"),
        pytest.param({"by": ["a", "a"]}, id="duplicate-sort-by"),
    ],
)
def test_b1_t07_rejects_invalid_sort_configs(sort_params: dict[str, object]) -> None:
    with pytest.raises(PlanError):
        PlanBuilder().build([{"sort": sort_params}], create_builtin_registry())


@pytest.mark.parametrize("count", [True, False, -1, -10, 1.5, "2", None])
def test_b1_e04_t08_rejects_invalid_limit_count(count: object) -> None:
    builder = PlanBuilder()
    registry = create_builtin_registry()

    with pytest.raises(PlanError):
        builder.build([{"limit": {"count": count}}], registry)


def test_b1_t08_derives_output_schema() -> None:
    builder = PlanBuilder()
    registry = create_builtin_registry()
    plan = builder.build(
        [
            {"rename": {"column": "amount", "to": "price"}},
            {"map": {"column": "price", "operation": "to_float"}},
            {"calculate": {"column": "total", "expression": "price * 2"}},
            {"select": {"columns": ["id", "total"]}},
            {"limit": {"count": 10}},
        ],
        registry,
    )

    assert derive_output_schema(("id", "amount"), plan.steps) == ("id", "total")
