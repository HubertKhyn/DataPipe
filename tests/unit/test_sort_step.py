"""Unit tests for B3 sorting transform (sort_step.py)."""

from __future__ import annotations

from pathlib import Path
import pytest

from datapipe.errors import DataError
from datapipe.model import Origin, Record
from datapipe.plan.steps import SortStep
from datapipe.runtime import RunContext
from datapipe.transforms.sort_step import make_sort_transform
from tests.harness import CountingIterator


def _ctx(mode: str = "strict", step_index: int = 1, step_name: str = "sort") -> RunContext:
    root = RunContext.create(mode=mode)  # type: ignore[arg-type]
    return root.child_for_step(step_index, step_name)


def test_sort_asc_and_desc_with_stability() -> None:
    ctx = _ctx("strict", 1, "sort")
    r1 = Record({"k": 2, "id": "a"}, origin=Origin("src", 1))
    r2 = Record({"k": 1, "id": "b"}, origin=Origin("src", 2))
    r3 = Record({"k": 2, "id": "c"}, origin=Origin("src", 3))
    r4 = Record({"k": 1.5, "id": "d"}, origin=Origin("src", 4))

    t_asc = make_sort_transform(SortStep(by=("k",), direction="asc"), 1)
    out_asc = list(t_asc(iter([r1, r2, r3, r4]), ctx))
    assert [r.data["id"] for r in out_asc] == ["b", "d", "a", "c"]
    assert [r.origin for r in out_asc] == [r2.origin, r4.origin, r1.origin, r3.origin]

    t_desc = make_sort_transform(SortStep(by=("k",), direction="desc"), 1)
    out_desc = list(t_desc(iter([r1, r2, r3, r4]), _ctx("strict", 1, "sort")))
    assert [r.data["id"] for r in out_desc] == ["a", "c", "d", "b"]


def test_sort_rejects_null_bool_mixed_types_and_missing_column_in_strict_and_skip() -> None:
    t_sort = make_sort_transform(SortStep(by=("x",), direction="asc"), 1)

    rec_null = Record({"x": None}, origin=Origin("src", 1))
    with pytest.raises(DataError) as exc_null:
        list(t_sort(iter([rec_null]), _ctx("strict")))
    assert exc_null.value.reason == "invalid_sort_value"

    rec_bool = Record({"x": True}, origin=Origin("src", 2))
    with pytest.raises(DataError) as exc_bool:
        list(t_sort(iter([rec_bool]), _ctx("strict")))
    assert exc_bool.value.reason == "invalid_sort_value"

    rec_missing = Record({"other": 1}, origin=Origin("src", 3))
    with pytest.raises(DataError) as exc_missing:
        list(t_sort(iter([rec_missing]), _ctx("strict")))
    assert exc_missing.value.reason == "missing_column"

    valid_num = Record({"x": 5}, origin=Origin("src", 4))
    rec_mixed = Record({"x": "oops"}, origin=Origin("src", 5))
    with pytest.raises(DataError) as exc_mixed:
        list(t_sort(iter([valid_num, rec_mixed]), _ctx("strict")))
    assert exc_mixed.value.reason == "invalid_sort_value"

    ctx_skip = _ctx("skip")
    valid_num_2 = Record({"x": 2}, origin=Origin("src", 6))
    out = list(
        t_sort(
            iter([rec_null, rec_bool, rec_missing, valid_num, rec_mixed, valid_num_2]),
            ctx_skip,
        )
    )
    assert out == [valid_num_2, valid_num]
    summary = ctx_skip.finish_summary(Path("out.json"), written=len(out))
    assert summary.skipped == 4


def test_sort_multi_key_lexicographic_order_and_empty_input() -> None:
    rows = [
        Record({"dept": "eng", "score": 20, "id": "e1"}, origin=Origin("s", 1)),
        Record({"dept": "hr", "score": 10, "id": "h1"}, origin=Origin("s", 2)),
        Record({"dept": "eng", "score": 10, "id": "e2"}, origin=Origin("s", 3)),
        Record({"dept": "eng", "score": 20, "id": "e3"}, origin=Origin("s", 4)),
    ]

    t_asc = make_sort_transform(SortStep(by=("dept", "score"), direction="asc"), 1)
    assert [r.data["id"] for r in t_asc(iter(rows), _ctx())] == ["e2", "e1", "e3", "h1"]

    t_desc = make_sort_transform(SortStep(by=("dept", "score"), direction="desc"), 1)
    assert [r.data["id"] for r in t_desc(iter(rows), _ctx())] == ["h1", "e1", "e3", "e2"]

    # Empty input produces empty output without error.
    assert list(t_asc(iter([]), _ctx())) == []


def test_sort_l04_exhausts_counting_iterator_before_first_yield() -> None:
    rows = [
        Record({"k": 3}, origin=Origin("s", 1)),
        Record({"k": 1}, origin=Origin("s", 2)),
        Record({"k": 2}, origin=Origin("s", 3)),
    ]
    counting = CountingIterator(rows)
    stream = make_sort_transform(SortStep(by=("k",), direction="asc"), 1)(
        counting, _ctx()
    )
    assert counting.next_count == 0
    assert counting.exhausted is False

    first = next(stream)
    assert first.data["k"] == 1
    assert counting.exhausted is True
    assert counting.next_count == 4

    stream.close()
    assert counting.closed is True
