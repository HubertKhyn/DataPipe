"""Unit tests for B2 row-level structural and filtering transforms (T01-T03)."""

from __future__ import annotations

from pathlib import Path

import pytest

from datapipe.errors import DataError
from datapipe.model import Origin, Record, Scalar
from datapipe.plan import FilterStep, LimitStep, RenameStep, SelectStep
from datapipe.runtime import Mode, RunContext
from datapipe.transforms.row_steps import (
    make_filter_transform,
    make_limit_transform,
    make_rename_transform,
    make_select_transform,
)


def _ctx(
    mode: Mode = "strict",
    step_index: int = 1,
    step_name: str = "step",
) -> RunContext:
    root = RunContext.create(mode=mode)
    return root.child_for_step(step_index, step_name)


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(True, id="bool-vs-int"),
        pytest.param("1", id="string-vs-int"),
        pytest.param(None, id="null"),
    ],
)
def test_b2_t01_filter_rejects_invalid_comparisons_in_strict_mode(
    value: Scalar,
) -> None:
    context = _ctx(step_name="filter")
    transform = make_filter_transform(
        FilterStep(column="flag", operator="eq", value=1, has_value=True),
        step_index=1,
    )
    record = Record({"flag": value}, origin=Origin("src", 1))

    with pytest.raises(DataError) as exc_info:
        list(transform(iter([record]), context))

    assert exc_info.value.reason == "invalid_comparison"
    assert exc_info.value.origin == record.origin


def test_b2_t01_filter_skips_invalid_comparisons_in_skip_mode() -> None:
    context = _ctx("skip", step_name="filter")
    transform = make_filter_transform(
        FilterStep(column="flag", operator="eq", value=1, has_value=True),
        step_index=1,
    )
    invalid_records = [
        Record({"flag": True}, origin=Origin("src", 1)),
        Record({"flag": "1"}, origin=Origin("src", 2)),
    ]
    valid_record = Record({"flag": 1}, origin=Origin("src", 3))

    output = list(transform(iter([*invalid_records, valid_record]), context))
    summary = context.finish_summary(Path("out.json"), written=len(output))

    assert output == [valid_record]
    assert summary.skipped == 2
    assert summary.by_reason == {"invalid_comparison": 2}


def test_b2_t02_rename_and_select_preserve_data_and_origin() -> None:
    context_rename = _ctx(step_name="rename")
    context_select = _ctx(step_index=2, step_name="select")
    record = Record(
        {"a": 1, "b": 2, "c": 3},
        origin=Origin("src", 1),
    )

    renamed = list(
        make_rename_transform(
            RenameStep(column="b", to="b_new"),
            step_index=1,
        )(iter([record]), context_rename)
    )
    selected = list(
        make_select_transform(
            SelectStep(columns=("b_new", "a")),
            step_index=2,
        )(iter(renamed), context_select)
    )

    assert dict(renamed[0].data) == {"a": 1, "b_new": 2, "c": 3}
    assert dict(selected[0].data) == {"b_new": 2, "a": 1}
    assert renamed[0].origin == record.origin
    assert selected[0].origin == record.origin
    assert dict(record.data) == {"a": 1, "b": 2, "c": 3}


def test_b2_t03_limit_keeps_at_most_the_requested_records() -> None:
    context = _ctx(step_name="limit")
    records = [
        Record({"i": index}, origin=Origin("src", index))
        for index in range(1, 6)
    ]

    limited = make_limit_transform(LimitStep(count=2), step_index=1)
    empty = make_limit_transform(LimitStep(count=0), step_index=1)

    assert list(limited(iter(records), context)) == records[:2]
    assert list(empty(iter(records), context)) == []