"""Unit tests for B3 sorting transform (sort_step.py)."""

from __future__ import annotations

from pathlib import Path
import pytest

from datapipe.errors import DataError
from datapipe.model import Origin, Record
from datapipe.plan.steps import SortStep
from datapipe.runtime import RunContext
from datapipe.transforms.sort_step import make_sort_transform


def _ctx(mode: str = "strict", step_index: int = 1, step_name: str = "sort") -> RunContext:
    root = RunContext.create(mode=mode)  # type: ignore[arg-type]
    return root.child_for_step(step_index, step_name)


def test_sort_asc_and_desc_with_stability() -> None:
    ctx = _ctx("strict", 1, "sort")
    r1 = Record({"k": 2, "id": "a"}, origin=Origin("src", 1))
    r2 = Record({"k": 1, "id": "b"}, origin=Origin("src", 2))
    r3 = Record({"k": 2, "id": "c"}, origin=Origin("src", 3))
    r4 = Record({"k": None, "id": "d"}, origin=Origin("src", 4))

    t_asc = make_sort_transform(SortStep(by=("k",), direction="asc"), 1)
    out_asc = list(t_asc(iter([r1, r2, r3, r4]), ctx))
    assert [r.data["id"] for r in out_asc] == ["d", "b", "a", "c"]
    assert [r.origin for r in out_asc] == [r4.origin, r2.origin, r1.origin, r3.origin]

    t_desc = make_sort_transform(SortStep(by=("k",), direction="desc"), 1)
    out_desc = list(t_desc(iter([r1, r2, r3, r4]), _ctx("strict", 1, "sort")))
    assert [r.data["id"] for r in out_desc] == ["a", "c", "b", "d"]


def test_sort_rejects_bool_and_missing_column_in_strict_and_skip() -> None:
    t_sort = make_sort_transform(SortStep(by=("x",), direction="asc"), 1)

    rec_bool = Record({"x": True}, origin=Origin("src", 1))
    with pytest.raises(DataError) as exc_bool:
        list(t_sort(iter([rec_bool]), _ctx("strict")))
    assert exc_bool.value.reason == "invalid_sort_value"

    rec_missing = Record({"other": 1}, origin=Origin("src", 2))
    with pytest.raises(DataError) as exc_missing:
        list(t_sort(iter([rec_missing]), _ctx("strict")))
    assert exc_missing.value.reason == "missing_column"

    ctx_skip = _ctx("skip")
    valid = Record({"x": 5}, origin=Origin("src", 3))
    out = list(t_sort(iter([rec_bool, rec_missing, valid]), ctx_skip))
    assert out == [valid]
    summary = ctx_skip.finish_summary(Path("out.json"), written=len(out))
    assert summary.skipped == 2