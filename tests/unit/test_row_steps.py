"""Unit tests for B2/B3 row-level structural and filtering transforms (T01-T03, T08)."""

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
    ("operator", "record_val", "filter_val", "expected_match"),
    [
        # eq / ne with int, float (1 == 1.0), bool, str
        pytest.param("eq", 1, 1.0, True, id="eq-int-equals-float"),
        pytest.param("eq", 1.0, 1, True, id="eq-float-equals-int"),
        pytest.param("eq", True, True, True, id="eq-bool-true"),
        pytest.param("eq", True, False, False, id="eq-bool-mismatch"),
        pytest.param("eq", "cz", "cz", True, id="eq-str-match"),
        pytest.param("ne", 1, 1.0, False, id="ne-int-float-equal"),
        pytest.param("ne", 1, 2.5, True, id="ne-int-float-diff"),
        pytest.param("ne", True, False, True, id="ne-bool-diff"),
        pytest.param("ne", "a", "b", True, id="ne-str-diff"),
        # lt / le / gt / ge with numbers and strings
        pytest.param("lt", 1, 1.5, True, id="lt-num-true"),
        pytest.param("lt", 2, 2.0, False, id="lt-num-equal-false"),
        pytest.param("lt", "apple", "banana", True, id="lt-str-true"),
        pytest.param("le", 2, 2.0, True, id="le-num-equal-true"),
        pytest.param("le", "b", "a", False, id="le-str-false"),
        pytest.param("gt", 3.5, 3, True, id="gt-num-true"),
        pytest.param("gt", "z", "a", True, id="gt-str-true"),
        pytest.param("ge", 3, 3.0, True, id="ge-num-equal-true"),
        pytest.param("ge", "a", "b", False, id="ge-str-false"),
    ],
)
def test_b3_t01_filter_all_binary_operators_and_type_categories(
    operator: str,
    record_val: Scalar,
    filter_val: Scalar,
    expected_match: bool,
) -> None:
    record = Record({"v": record_val}, origin=Origin("src", 1))
    transform = make_filter_transform(
        FilterStep(
            column="v",
            operator=operator,  # type: ignore[arg-type]
            value=filter_val,
            has_value=True,
        ),
        step_index=1,
    )
    out = list(transform(iter([record]), _ctx(step_name="filter")))
    assert out == ([record] if expected_match else [])


@pytest.mark.parametrize(
    ("operator", "record_val", "expected_match"),
    [
        pytest.param("is_null", None, True, id="is-null-on-none"),
        pytest.param("is_null", "", False, id="is-null-on-empty-str"),
        pytest.param("is_null", 0, False, id="is-null-on-zero"),
        pytest.param("is_null", False, False, id="is-null-on-false"),
        pytest.param("is_not_null", None, False, id="is-not-null-on-none"),
        pytest.param("is_not_null", "", True, id="is-not-null-on-empty-str"),
        pytest.param("is_not_null", 0, True, id="is-not-null-on-zero"),
    ],
)
def test_b3_t01_filter_is_null_and_is_not_null(
    operator: str,
    record_val: Scalar,
    expected_match: bool,
) -> None:
    record = Record({"v": record_val}, origin=Origin("src", 1))
    transform = make_filter_transform(
        FilterStep(
            column="v",
            operator=operator,  # type: ignore[arg-type]
            value=None,
            has_value=False,
        ),
        step_index=1,
    )
    out = list(transform(iter([record]), _ctx(step_name="filter")))
    assert out == ([record] if expected_match else [])


@pytest.mark.parametrize(
    ("operator", "record_val", "filter_val"),
    [
        pytest.param("eq", True, 1, id="bool-vs-int"),
        pytest.param("eq", "1", 1, id="string-vs-int"),
        pytest.param("eq", None, 1, id="eq-null"),
        pytest.param("ne", None, "a", id="ne-null"),
        pytest.param("lt", True, False, id="lt-bool"),
        pytest.param("le", True, True, id="le-bool"),
        pytest.param("gt", "10", 5, id="gt-str-vs-int"),
        pytest.param("ge", None, 0, id="ge-null"),
    ],
)
def test_b2_t01_filter_rejects_invalid_comparisons_in_strict_mode(
    operator: str,
    record_val: Scalar,
    filter_val: Scalar,
) -> None:
    context = _ctx(step_name="filter")
    transform = make_filter_transform(
        FilterStep(
            column="flag",
            operator=operator,  # type: ignore[arg-type]
            value=filter_val,
            has_value=True,
        ),
        step_index=1,
    )
    record = Record({"flag": record_val}, origin=Origin("src", 1))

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
    assert list(renamed[0].data.keys()) == ["a", "b_new", "c"]
    assert dict(selected[0].data) == {"b_new": 2, "a": 1}
    assert list(selected[0].data.keys()) == ["b_new", "a"]
    assert renamed[0].origin == record.origin
    assert selected[0].origin == record.origin
    assert dict(record.data) == {"a": 1, "b": 2, "c": 3}


def test_b2_t02_select_rejects_missing_column_strict_and_skip() -> None:
    transform = make_select_transform(SelectStep(columns=("a", "missing")), 1)
    bad = Record({"a": 1}, origin=Origin("src", 1))
    good = Record({"a": 2, "missing": 3}, origin=Origin("src", 2))

    with pytest.raises(DataError) as exc_info:
        list(transform(iter([bad]), _ctx(step_name="select")))
    assert exc_info.value.reason == "missing_column"
    assert exc_info.value.origin == bad.origin

    ctx_skip = _ctx("skip", step_name="select")
    out = list(transform(iter([bad, good]), ctx_skip))
    assert out == [good]
    assert ctx_skip.finish_summary(Path("out.json"), written=1).skipped == 1


def test_b2_t03_rename_noop_and_collision_and_missing_column() -> None:
    record = Record({"a": 1, "b": 2}, origin=Origin("src", 1))

    # No-op rename (old == new) returns equivalent Record with same order and origin.
    noop = make_rename_transform(RenameStep(column="a", to="a"), 1)
    out_noop = list(noop(iter([record]), _ctx(step_name="rename")))
    assert out_noop == [record]
    assert list(out_noop[0].data.keys()) == ["a", "b"]
    assert out_noop[0] is not record

    # Collision when target already exists raises DataError in strict and skips in skip mode.
    collide = make_rename_transform(RenameStep(column="a", to="b"), 1)
    with pytest.raises(DataError) as exc_col:
        list(collide(iter([record]), _ctx(step_name="rename")))
    assert exc_col.value.reason == "column_collision"
    assert exc_col.value.origin == record.origin

    ctx_skip = _ctx("skip", step_name="rename")
    ok_record = Record({"a": 9}, origin=Origin("src", 2))
    out_skip = list(collide(iter([record, ok_record]), ctx_skip))
    assert out_skip == [Record({"b": 9}, origin=Origin("src", 2))]
    assert ctx_skip.finish_summary(Path("out.json"), written=1).skipped == 1

    # Missing source column raises missing_column.
    missing = make_rename_transform(RenameStep(column="nope", to="x"), 1)
    with pytest.raises(DataError) as exc_missing:
        list(missing(iter([record]), _ctx(step_name="rename")))
    assert exc_missing.value.reason == "missing_column"


def test_b2_t03_t08_limit_keeps_at_most_requested_and_handles_n_greater_than_length() -> None:
    context = _ctx(step_name="limit")
    records = [
        Record({"i": index}, origin=Origin("src", index))
        for index in range(1, 6)
    ]

    limited = make_limit_transform(LimitStep(count=2), step_index=1)
    empty = make_limit_transform(LimitStep(count=0), step_index=1)
    larger = make_limit_transform(LimitStep(count=50), step_index=1)

    assert list(limited(iter(records), context)) == records[:2]
    assert list(empty(iter(records), context)) == []
    assert list(larger(iter(records), context)) == records
