"""Unit tests for datapipe.runtime (RunContext, summaries, process_records)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
import pytest

from datapipe.errors import DataError, InputError
from datapipe.model import Origin, Record
from datapipe.runtime import (
    RunContext,
    SkipEvent,
    StepSummary,
    process_records,
)


class SpyReporter:
    def __init__(self) -> None:
        self.events: list[SkipEvent] = []

    def report_skip(self, event: SkipEvent) -> None:
        self.events.append(event)


class InstrumentedUpstream(Iterator[Record]):
    def __init__(self, items: list[Record | Exception]) -> None:
        self._items = list(items)
        self._index = 0
        self.next_calls = 0
        self.close_calls = 0

    def __iter__(self) -> InstrumentedUpstream:
        return self

    def __next__(self) -> Record:
        self.next_calls += 1
        if self._index >= len(self._items):
            raise StopIteration
        item = self._items[self._index]
        self._index += 1
        if isinstance(item, Exception):
            raise item
        return item

    def close(self) -> None:
        self.close_calls += 1


def test_two_skip_runs_have_isolated_statistics_and_reporters() -> None:
    rep1 = SpyReporter()
    rep2 = SpyReporter()
    run1 = RunContext.create("skip", reporter=rep1)
    run2 = RunContext.create("skip", reporter=rep2)

    step1 = run1.child_for_step(1, "map")
    step2 = run2.child_for_step(0, "input")

    step1.report_skip_once(
        DataError("bad int", reason="invalid_int"),
        record=Record({"x": "bad"}, origin=Origin("a.csv", 2)),
    )
    step2.report_skip_once(
        DataError("bad row", reason="bad_length", origin=Origin("b.csv", 5)),
        record=None,
    )

    s1 = run1.finish_summary(Path("out1.json"), written=3)
    s2 = run2.finish_summary(Path("out2.json"), written=1)

    assert len(rep1.events) == 1
    assert rep1.events[0] == SkipEvent(
        step_index=1,
        step_name="map",
        origin=Origin("a.csv", 2),
        reason="invalid_int",
    )
    assert s1.skipped == 1
    assert s1.by_step == (StepSummary(step_index=1, step_name="map", skipped=1),)
    assert dict(s1.by_reason) == {"invalid_int": 1}

    assert len(rep2.events) == 1
    assert rep2.events[0] == SkipEvent(
        step_index=0,
        step_name="input",
        origin=Origin("b.csv", 5),
        reason="bad_length",
    )
    assert s2.skipped == 1
    assert s2.by_step == (
        StepSummary(step_index=0, step_name="input", skipped=1),
    )
    assert dict(s2.by_reason) == {"bad_length": 1}


def test_child_contexts_share_stats_and_sort_by_step_stably() -> None:
    reporter = SpyReporter()
    root = RunContext.create("skip", reporter=reporter)
    step_out = root.child_for_step(0, "output")
    step_in = root.child_for_step(0, "input")
    step_map = root.child_for_step(2, "map")
    step_calc = root.child_for_step(1, "calculate")

    step_map.report_skip_once(
        DataError("e1", reason="invalid_int", origin=Origin("f.csv", 2))
    )
    step_out.report_skip_once(
        DataError("e2", reason="schema_mismatch", origin=Origin("f.csv", 3))
    )
    step_in.report_skip_once(
        DataError("e3", reason="bad_length", origin=Origin("f.csv", 4))
    )
    step_calc.report_skip_once(
        DataError("e4", reason="division_by_zero", origin=Origin("f.csv", 5))
    )
    step_map.report_skip_once(
        DataError("e5", reason="invalid_int", origin=Origin("f.csv", 6))
    )

    summary = root.finish_summary(Path("result.csv"), written=10)
    assert summary.output == Path("result.csv")
    assert summary.written == 10
    assert summary.skipped == 5
    assert summary.by_step == (
        StepSummary(step_index=0, step_name="input", skipped=1),
        StepSummary(step_index=0, step_name="output", skipped=1),
        StepSummary(step_index=1, step_name="calculate", skipped=1),
        StepSummary(step_index=2, step_name="map", skipped=2),
    )
    assert dict(summary.by_reason) == {
        "bad_length": 1,
        "division_by_zero": 1,
        "invalid_int": 2,
        "schema_mismatch": 1,
    }

    with pytest.raises(TypeError):
        summary.by_reason["extra"] = 1  # type: ignore[index]

    step_in.report_skip_once(
        DataError("later", reason="bad_length", origin=Origin("f.csv", 9))
    )
    assert summary.skipped == 5
    assert summary.by_reason["bad_length"] == 1


def test_run_context_validation_and_guardrails() -> None:
    with pytest.raises(ValueError):
        RunContext.create("invalid")  # type: ignore[arg-type]

    with pytest.raises(TypeError):
        RunContext.create("skip", reporter=object())  # type: ignore[arg-type]

    strict_root = RunContext.create("strict")
    strict_step = strict_root.child_for_step(1, "map")
    with pytest.raises(RuntimeError):
        strict_step.report_skip_once(DataError("err", reason="bad"))

    skip_root = RunContext.create("skip")
    assert skip_root.mode == "skip"
    assert skip_root.step_index is None
    assert skip_root.step_name is None
    with pytest.raises(RuntimeError):
        skip_root.report_skip_once(DataError("err", reason="bad"))

    with pytest.raises(TypeError):
        skip_root.child_for_step(True, "map")
    with pytest.raises(ValueError):
        skip_root.child_for_step(-1, "map")
    with pytest.raises(ValueError):
        skip_root.child_for_step(1, "   ")

    with pytest.raises(TypeError):
        skip_root.finish_summary("out.json", written=0)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        skip_root.finish_summary(Path("out.json"), written=True)
    with pytest.raises(ValueError):
        skip_root.finish_summary(Path("out.json"), written=-1)


def test_reporter_exception_is_not_swallowed() -> None:
    class FailingReporter:
        def report_skip(self, event: SkipEvent) -> None:
            raise RuntimeError("stderr broken")

    ctx = RunContext.create("skip", reporter=FailingReporter()).child_for_step(
        1, "map"
    )
    upstream = InstrumentedUpstream([Record({"x": "bad"}, Origin("f.csv", 2))])

    def fail_data(record: Record) -> Record:
        raise DataError("bad", reason="invalid_int")

    stream = process_records(upstream, ctx, fail_data)
    with pytest.raises(RuntimeError, match="stderr broken"):
        next(stream)


def test_process_records_is_lazy_and_handles_filter_none_and_skip() -> None:
    reporter = SpyReporter()
    ctx = RunContext.create("skip", reporter=reporter).child_for_step(2, "op")
    records = [
        Record({"v": 1}, Origin("f.csv", 2)),
        Record({"v": "drop"}, Origin("f.csv", 3)),
        Record({"v": "bad"}, Origin("f.csv", 4)),
        Record({"v": 2}, Origin("f.csv", 5)),
    ]
    upstream = InstrumentedUpstream(records)
    op_calls: list[object] = []

    def op(record: Record) -> Record | None:
        value = record.data["v"]
        op_calls.append(value)
        if value == "drop":
            return None
        if value == "bad":
            raise DataError("cannot process", reason="bad_value")
        assert isinstance(value, int)
        return record.with_data({"v": value * 10})

    stream = process_records(upstream, ctx, op)
    assert upstream.next_calls == 0
    assert op_calls == []

    first = next(stream)
    assert first == Record({"v": 10}, Origin("f.csv", 2))
    assert upstream.next_calls == 1
    assert op_calls == [1]

    second = next(stream)
    assert second == Record({"v": 20}, Origin("f.csv", 5))
    assert upstream.next_calls == 4
    assert op_calls == [1, "drop", "bad", 2]

    with pytest.raises(StopIteration):
        next(stream)

    assert upstream.close_calls == 1
    assert len(reporter.events) == 1
    assert reporter.events[0] == SkipEvent(
        step_index=2,
        step_name="op",
        origin=Origin("f.csv", 4),
        reason="bad_value",
    )
    summary = ctx.finish_summary(Path("out.json"), written=2)
    assert summary.skipped == 1


def test_process_records_strict_propagates_data_error_without_skip_stats() -> None:
    reporter = SpyReporter()
    ctx = RunContext.create("strict", reporter=reporter).child_for_step(1, "map")
    upstream = InstrumentedUpstream(
        [
            Record({"v": "bad"}, Origin("f.csv", 2)),
            Record({"v": 1}, Origin("f.csv", 3)),
        ]
    )

    def op(record: Record) -> Record:
        raise DataError("invalid", reason="invalid_int")

    stream = process_records(upstream, ctx, op)
    with pytest.raises(DataError, match="invalid"):
        next(stream)

    assert upstream.next_calls == 1
    assert upstream.close_calls == 1
    assert reporter.events == []
    assert ctx.finish_summary(Path("out.json"), written=0).skipped == 0


def test_process_records_propagates_upstream_data_error_without_local_skip() -> None:
    reporter = SpyReporter()
    ctx = RunContext.create("skip", reporter=reporter).child_for_step(2, "map")
    upstream = InstrumentedUpstream(
        [
            DataError("unhandled upstream", reason="upstream_err", origin=Origin("f.csv", 2)),
            Record({"v": 1}, Origin("f.csv", 3)),
        ]
    )
    op_called = False

    def op(record: Record) -> Record:
        nonlocal op_called
        op_called = True
        return record

    stream = process_records(upstream, ctx, op)
    with pytest.raises(DataError, match="unhandled upstream"):
        next(stream)

    assert op_called is False
    assert upstream.next_calls == 1
    assert upstream.close_calls == 1
    assert reporter.events == []
    assert ctx.finish_summary(Path("out.json"), written=0).skipped == 0


@pytest.mark.parametrize(
    "exc",
    [
        ValueError("bug"),
        TypeError("bug"),
        ZeroDivisionError("raw div0"),
        InputError("fatal input"),
    ],
)
def test_process_records_never_skips_non_data_errors(exc: Exception) -> None:
    reporter = SpyReporter()
    ctx = RunContext.create("skip", reporter=reporter).child_for_step(1, "op")
    upstream = InstrumentedUpstream([Record({"v": 1}, Origin("f.csv", 2))])

    def op(record: Record) -> Record:
        raise exc

    stream = process_records(upstream, ctx, op)
    with pytest.raises(type(exc)):
        next(stream)

    assert reporter.events == []
    assert upstream.close_calls == 1


def test_process_records_rejects_invalid_operation_return_type() -> None:
    reporter = SpyReporter()
    ctx = RunContext.create("skip", reporter=reporter).child_for_step(1, "op")
    upstream = InstrumentedUpstream([Record({"v": 1}, Origin("f.csv", 2))])

    def bad_op(record: Record) -> Record:
        return {"v": 1}  # type: ignore[return-value]

    stream = process_records(upstream, ctx, bad_op)
    with pytest.raises(TypeError, match="Record or None"):
        next(stream)

    assert reporter.events == []
    assert upstream.close_calls == 1


def test_process_records_early_close_and_consumer_throw_into_yield() -> None:
    reporter = SpyReporter()
    ctx = RunContext.create("skip", reporter=reporter).child_for_step(1, "op")
    upstream = InstrumentedUpstream(
        [
            Record({"v": 1}, Origin("f.csv", 2)),
            Record({"v": 2}, Origin("f.csv", 3)),
        ]
    )

    stream = process_records(upstream, ctx, lambda rec: rec)
    assert next(stream) == Record({"v": 1}, Origin("f.csv", 2))
    stream.close()  # type: ignore[attr-defined]
    assert upstream.next_calls == 1
    assert upstream.close_calls == 1
    assert reporter.events == []

    upstream2 = InstrumentedUpstream(
        [
            Record({"v": 1}, Origin("f.csv", 2)),
            Record({"v": 2}, Origin("f.csv", 3)),
        ]
    )
    stream2 = process_records(upstream2, ctx, lambda rec: rec)
    assert next(stream2) == Record({"v": 1}, Origin("f.csv", 2))
    with pytest.raises(DataError, match="downstream error"):
        stream2.throw(  # type: ignore[attr-defined]
            DataError("downstream error", reason="sink_err")
        )

    assert upstream2.next_calls == 1
    assert upstream2.close_calls == 1
    assert reporter.events == []
    assert ctx.finish_summary(Path("out.json"), written=0).skipped == 0
