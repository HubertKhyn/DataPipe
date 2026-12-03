"""Unit tests for C1 test instrumentation and comparison helpers (no datapipe import)."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest

from tests.harness import (
    CountingIterator,
    FakeSource,
    RaiseOnNext,
    SpyReporter,
    SpySink,
    assert_csv_matches_expected,
    assert_json_data_equal,
    assert_json_matches_expected,
    normalize_report_text,
)


class _DummyUpstreamError(RuntimeError):
    """Simulated upstream error for testing exception propagation."""


class _DummyOpenError(OSError):
    """Simulated fatal open error."""


@dataclass(frozen=True)
class _DummySkipEvent:
    step_index: int
    step_name: str
    origin: object
    reason: str


def test_counting_iterator_tracks_pulls_and_idempotent_close() -> None:
    underlying_closed = 0

    def _gen():
        nonlocal underlying_closed
        try:
            yield "a"
            yield "b"
            yield "c"
        finally:
            underlying_closed += 1

    it = CountingIterator(_gen())
    assert next(it) == "a"
    assert next(it) == "b"
    assert it.next_count == 2
    assert it.yielded_items == ["a", "b"]
    assert it.exhausted is False

    it.close()
    it.close()
    assert it.closed is True
    assert it.close_count == 2
    assert underlying_closed == 1

    with pytest.raises(StopIteration):
        next(it)


def test_counting_iterator_propagates_upstream_error_without_wrapping() -> None:
    def _failing():
        yield 1
        raise _DummyUpstreamError("boom")

    it = CountingIterator(_failing())
    assert next(it) == 1
    with pytest.raises(_DummyUpstreamError, match="boom"):
        next(it)

    assert it.next_count == 2
    assert len(it.upstream_errors) == 1
    assert isinstance(it.upstream_errors[0], _DummyUpstreamError)


def test_counting_iterator_marks_exhausted_on_stop_iteration() -> None:
    it = CountingIterator([10])
    assert next(it) == 10
    assert it.exhausted is False
    with pytest.raises(StopIteration):
        next(it)
    assert it.exhausted is True
    assert it.next_count == 2


def test_fake_source_separates_header_from_lazy_data_reads() -> None:
    src = FakeSource(["r1", "r2", "r3"], schema=("col",))

    assert src.header() == ("col",)
    assert src.header_calls == 1
    assert src.open_count == 0
    assert src.data_next_count == 0

    stream = src.read()
    assert src.read_calls == 1
    assert src.open_count == 0

    assert next(stream) == "r1"
    assert src.open_count == 1
    assert src.data_next_count == 1

    stream.close()
    stream.close()
    assert src.closed is True
    assert src.close_count == 2
    assert src.data_next_count == 1


def test_fake_source_raises_unhandled_error_and_open_error() -> None:
    failing_open = FakeSource([], open_error=_DummyOpenError("cannot open"))
    stream = failing_open.read()
    assert failing_open.open_count == 0
    with pytest.raises(_DummyOpenError, match="cannot open"):
        next(stream)
    assert failing_open.open_count == 1

    failing_item = FakeSource(["ok", RaiseOnNext(_DummyUpstreamError("bad row"))])
    item_stream = failing_item.read()
    assert next(item_stream) == "ok"
    with pytest.raises(_DummyUpstreamError, match="bad row"):
        next(item_stream)
    assert failing_item.yielded_items == ["ok"]
    assert failing_item.data_next_count == 2


def test_spy_reporter_records_skip_events_in_order(spy_reporter: SpyReporter) -> None:
    ev1 = _DummySkipEvent(0, "input", ("a.csv", 2), "bad_length")
    ev2 = _DummySkipEvent(2, "map", ("a.csv", 3), "invalid_int")

    spy_reporter.report_skip(ev1)
    spy_reporter.report_skip(ev2)

    assert spy_reporter.call_count == 2
    assert spy_reporter.events == [ev1, ev2]
    assert spy_reporter.as_tuples() == [
        (0, "input", ("a.csv", 2), "bad_length"),
        (2, "map", ("a.csv", 3), "invalid_int"),
    ]


def test_spy_sink_tracks_schema_consumption_and_close() -> None:
    upstream = CountingIterator([{"a": 1}, {"a": 2}, {"a": 3}])
    sink = SpySink(max_items=2)

    result = sink.write_stream(upstream, ("a",))
    assert result.written == 2
    assert result.schema == ("a",)
    assert sink.call_count == 1
    assert sink.received_schemas == [("a",)]
    assert sink.consumed_items == [{"a": 1}, {"a": 2}]
    assert sink.closed is True
    assert upstream.next_count == 2
    assert upstream.closed is True


def test_json_comparison_enforces_strict_types_and_order(tmp_path: Path) -> None:
    assert_json_data_equal([{"product": "A", "total": 600}], [{"product": "A", "total": 600}])

    with pytest.raises(AssertionError, match="Type mismatch"):
        assert_json_data_equal([{"flag": True}], [{"flag": 1}])

    with pytest.raises(AssertionError, match="Type mismatch"):
        assert_json_data_equal([{"total": "600"}], [{"total": 600}])

    with pytest.raises(AssertionError, match="Type mismatch"):
        assert_json_data_equal([{"total": 600.0}], [{"total": 600}])

    actual = tmp_path / "actual.json"
    expected = tmp_path / "expected.json"
    actual.write_text('[{"product":"A","total":600}]', encoding="utf-8")
    expected.write_text('[\n  {\n    "product": "A",\n    "total": 600\n  }\n]\n', encoding="utf-8")
    assert_json_matches_expected(actual, expected)


def test_csv_comparison_ignores_newline_style(tmp_path: Path) -> None:
    actual = tmp_path / "actual.csv"
    expected = tmp_path / "expected.csv"
    actual.write_bytes(b"name,email\r\nJohn Doe,john.doe@example.com\r\n")
    expected.write_bytes(b"name,email\nJohn Doe,john.doe@example.com\n")
    assert_csv_matches_expected(actual, expected)


def test_normalize_report_text_replaces_tmp_root(tmp_path: Path) -> None:
    raw = f"ERROR input: missing {tmp_path / 'sales.csv'}\r\n"
    assert normalize_report_text(raw, tmp_root=tmp_path) == "ERROR input: missing <TMP>/sales.csv\n" or (
        normalize_report_text(raw, tmp_root=tmp_path) == "ERROR input: missing <TMP>\\sales.csv\n"
    )
