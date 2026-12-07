"""Unit tests for B3 grouping and aggregation transform (group_steps.py)."""

from __future__ import annotations

import pytest

from datapipe.errors import DataError
from datapipe.model import Origin, Record
from datapipe.plan.steps import AggregateStep, AggregationSpec, GroupStep
from datapipe.runtime import RunContext
from datapipe.transforms.group_step import make_group_aggregate_transform


def _ctx(
    mode: str = "strict",
    step_index: int = 1,
    step_name: str = "group_aggregate",
) -> RunContext:
    root = RunContext.create(mode=mode)  # type: ignore[arg-type]
    return root.child_for_step(step_index, step_name)


def test_group_aggregate_operations_and_synthetic_records() -> None:
    ctx = _ctx()
    group_step = GroupStep(by=("dept",))
    agg_step = AggregateStep(
        aggregations=(
            AggregationSpec(operation="count", column=None, alias="total_rows"),
            AggregationSpec(operation="count", column="salary", alias="non_null_salaries"),
            AggregationSpec(operation="sum", column="salary", alias="sum_salary"),
            AggregationSpec(operation="average", column="salary", alias="avg_salary"),
            AggregationSpec(operation="min", column="salary", alias="min_salary"),
            AggregationSpec(operation="max", column="salary", alias="max_salary"),
        )
    )

    rows = [
        Record({"dept": "eng", "salary": 100}, origin=Origin("src", 1)),
        Record({"dept": "eng", "salary": 200}, origin=Origin("src", 2)),
        Record({"dept": "eng", "salary": None}, origin=Origin("src", 3)),
        Record({"dept": "hr", "salary": None}, origin=Origin("src", 4)),
    ]

    t_agg = make_group_aggregate_transform(group_step, agg_step, step_index=2)
    out = list(t_agg(iter(rows), ctx))

    assert len(out) == 2
    assert out[0].origin == Origin(source="step:2:aggregate", position=1)
    assert out[0].data == {
        "dept": "eng",
        "total_rows": 3,
        "non_null_salaries": 2,
        "sum_salary": 300,
        "avg_salary": 150.0,
        "min_salary": 100,
        "max_salary": 200,
    }
    assert out[1].origin == Origin(source="step:2:aggregate", position=2)
    assert out[1].data == {
        "dept": "hr",
        "total_rows": 1,
        "non_null_salaries": 0,
        "sum_salary": 0,
        "avg_salary": None,
        "min_salary": None,
        "max_salary": None,
    }


def test_group_aggregate_rejects_non_numeric_sum_and_missing_group_col() -> None:
    t_agg = make_group_aggregate_transform(
        GroupStep(by=("dept",)),
        AggregateStep(aggregations=(AggregationSpec(operation="sum", column="val", alias="s"),)),
        step_index=1,
    )

    with pytest.raises(DataError) as exc_non_num:
        list(t_agg(iter([Record({"dept": "a", "val": "oops"}, origin=Origin("src", 1))]), _ctx()))
    assert exc_non_num.value.reason == "invalid_number"

    with pytest.raises(DataError) as exc_missing:
        list(t_agg(iter([Record({"other": "a", "val": 1}, origin=Origin("src", 2))]), _ctx()))
    assert exc_missing.value.reason == "missing_column"