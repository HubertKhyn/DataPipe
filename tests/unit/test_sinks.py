"""Unit tests for CsvSink and JsonSink (D2: A08, A10, E15, E12 at sink level)."""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

import pytest

from datapipe.errors import DataError, InputError, OutputError
from datapipe.model import Origin, Record, Scalar
from datapipe.runtime import RunContext, RunSummary, StepSummary
from datapipe.sinks import CsvSink, DataSink, JsonSink
from datapipe.sinks.atomic import TEMP_SUFFIX
from tests.harness import CountingIterator, SpyReporter, assert_json_data_equal, read_csv_rows


def rec(data: dict[str, Scalar], line: int = 1) -> Record:
    return Record(data, origin=Origin(source="input.jsonl", position=line))


def temp_files(directory: Path) -> list[Path]:
    return [p for p in directory.iterdir() if p.name.endswith(TEMP_SUFFIX)]


def failing_after(records: list[Record], error: BaseException) -> Iterator[Record]:
    """Yield ``records`` and then raise ``error`` from upstream (not from the sink)."""
    yield from records
    raise error


# --- shared contract --------------------------------------------------------


@pytest.mark.parametrize("sink_cls", [CsvSink, JsonSink])
def test_sinks_satisfy_protocol_and_return_summary_after_commit(
    tmp_path: Path, sink_cls: type[CsvSink] | type[JsonSink]
) -> None:
    target = tmp_path / "out"
    sink: DataSink = sink_cls(target)
    upstream = CountingIterator([rec({"a": 1}), rec({"a": 2}, line=2)])

    summary = sink.write_stream(upstream, ("a",), RunContext.create("strict"))

    assert isinstance(summary, RunSummary)
    assert summary.output == target
    assert summary.written == 2
    assert summary.skipped == 0
    assert target.is_file()
    assert temp_files(tmp_path) == []
    assert upstream.close_count >= 1


@pytest.mark.parametrize("sink_cls", [CsvSink, JsonSink])
def test_upstream_input_error_propagates_and_keeps_old_target(
    tmp_path: Path, sink_cls: type[CsvSink] | type[JsonSink]
) -> None:
    target = tmp_path / "out"
    target.write_text("old", encoding="utf-8")
    error = InputError("disk failed while reading input")

    with pytest.raises(InputError) as caught:
        sink_cls(target).write_stream(
            failing_after([rec({"a": 1})], error), ("a",), RunContext.create("skip")
        )

    assert caught.value is error
    assert target.read_text(encoding="utf-8") == "old"
    assert temp_files(tmp_path) == []


@pytest.mark.parametrize("sink_cls", [CsvSink, JsonSink])
def test_upstream_data_error_is_not_swallowed_by_sink_skip(
    tmp_path: Path, sink_cls: type[CsvSink] | type[JsonSink]
) -> None:
    # A DataError escaping from upstream iteration is not an output row problem.
    target = tmp_path / "out"
    reporter = SpyReporter()
    error = DataError("unhandled upstream", reason="upstream")

    with pytest.raises(DataError) as caught:
        sink_cls(target).write_stream(
            failing_after([rec({"a": 1})], error),
            ("a",),
            RunContext.create("skip", reporter),
        )

    assert caught.value is error
    assert reporter.events == []
    assert not target.exists()


@pytest.mark.parametrize("sink_cls", [CsvSink, JsonSink])
def test_invalid_arguments_are_programming_errors(
    tmp_path: Path, sink_cls: type[CsvSink] | type[JsonSink]
) -> None:
    with pytest.raises(TypeError):
        sink_cls(str(tmp_path / "out"))  # type: ignore[arg-type]
    sink = sink_cls(tmp_path / "out")
    ctx = RunContext.create("strict")
    with pytest.raises(TypeError):
        sink.write_stream(iter([]), ["a"], ctx)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        sink.write_stream(iter([]), ("a", "a"), ctx)
    with pytest.raises(TypeError):
        sink.write_stream(iter([{"a": 1}]), ("a",), ctx)  # type: ignore[list-item]
    assert not (tmp_path / "out").exists()


# --- CSV --------------------------------------------------------------------


def test_csv_known_schema_defines_header_and_column_order(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"
    records = [
        rec({"name": "John", "email": "j@x.cz"}),
        rec({"email": "a@x.cz", "name": "Ann"}, line=2),  # same keys, other order
    ]

    CsvSink(target).write_stream(iter(records), ("name", "email"), RunContext.create("strict"))

    assert read_csv_rows(target) == [
        ["name", "email"],
        ["John", "j@x.cz"],
        ["Ann", "a@x.cz"],
    ]


def test_csv_empty_stream_with_known_schema_is_header_only(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"
    upstream = CountingIterator[Record]([])

    summary = CsvSink(target).write_stream(upstream, ("product", "total"), RunContext.create("strict"))

    assert target.read_bytes() == b"product,total\n"
    assert summary.written == 0
    assert upstream.next_count == 1


def test_csv_unknown_schema_takes_header_from_first_record(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"
    records = [
        rec({"name": "John", "email": "j@x.cz"}),
        rec({"email": "a@x.cz", "name": "Ann"}, line=2),
    ]

    CsvSink(target).write_stream(iter(records), None, RunContext.create("strict"))

    assert read_csv_rows(target) == [["name", "email"], ["John", "j@x.cz"], ["Ann", "a@x.cz"]]


def test_csv_empty_stream_with_unknown_schema_is_output_error_without_file(
    tmp_path: Path,
) -> None:
    target = tmp_path / "result.csv"
    target.write_text("old", encoding="utf-8")

    with pytest.raises(OutputError, match="no header"):
        CsvSink(target).write_stream(iter([]), None, RunContext.create("strict"))

    assert target.read_text(encoding="utf-8") == "old"
    assert temp_files(tmp_path) == []


def test_csv_all_records_skipped_with_unknown_schema_is_output_error(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"

    with pytest.raises(OutputError):
        CsvSink(target).write_stream(iter([rec({})]), None, RunContext.create("skip"))

    assert not target.exists()


@pytest.mark.parametrize(
    "bad_record",
    [
        rec({"name": "Ann"}, line=2),  # missing column
        rec({"name": "Ann", "email": "a@x.cz", "age": 30}, line=2),  # extra column
    ],
)
def test_csv_changed_columns_after_first_record_fail_in_strict(
    tmp_path: Path, bad_record: Record
) -> None:
    target = tmp_path / "result.csv"
    target.write_text("old", encoding="utf-8")
    records = [rec({"name": "John", "email": "j@x.cz"}), bad_record]

    with pytest.raises(DataError) as caught:
        CsvSink(target).write_stream(iter(records), None, RunContext.create("strict"))

    assert caught.value.reason == "schema_mismatch"
    assert caught.value.origin == bad_record.origin
    assert target.read_text(encoding="utf-8") == "old"
    assert temp_files(tmp_path) == []


def test_csv_skip_mode_reports_each_bad_record_once_and_keeps_header(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"
    reporter = SpyReporter()
    records = [
        rec({"name": "John", "email": "j@x.cz"}, line=1),
        rec({"name": "Missing"}, line=2),
        rec({"name": "Extra", "email": "e@x.cz", "age": 1}, line=3),
        rec({"email": "a@x.cz", "name": "Ann"}, line=4),
    ]

    summary = CsvSink(target).write_stream(
        iter(records), None, RunContext.create("skip", reporter)
    )

    assert read_csv_rows(target) == [["name", "email"], ["John", "j@x.cz"], ["Ann", "a@x.cz"]]
    assert reporter.as_tuples() == [
        (0, "output", Origin(source="input.jsonl", position=2), "schema_mismatch"),
        (0, "output", Origin(source="input.jsonl", position=3), "schema_mismatch"),
    ]
    assert summary.written == 2
    assert summary.skipped == 2
    assert summary.by_step == (StepSummary(step_index=0, step_name="output", skipped=2),)
    assert dict(summary.by_reason) == {"schema_mismatch": 2}


def test_csv_known_schema_rejects_record_with_other_columns(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"
    reporter = SpyReporter()

    summary = CsvSink(target).write_stream(
        iter([rec({"a": 1}), rec({"b": 2}, line=2)]), ("a",), RunContext.create("skip", reporter)
    )

    assert read_csv_rows(target) == [["a"], ["1"]]
    assert summary.skipped == 1


def test_csv_formats_flat_scalars(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"
    record = rec(
        {
            "none": None,
            "yes": True,
            "no": False,
            "zero": 0,
            "int": 600,
            "float": 2.5,
            "text": "Žluťoučký, \"kůň\"\nnový řádek",
            "empty": "",
        }
    )

    CsvSink(target).write_stream(iter([record]), None, RunContext.create("strict"))

    header, row = read_csv_rows(target)
    assert header == ["none", "yes", "no", "zero", "int", "float", "text", "empty"]
    assert row == ["", "true", "false", "0", "600", "2.5", "Žluťoučký, \"kůň\"\nnový řádek", ""]


def test_csv_uses_lf_line_endings(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"

    CsvSink(target).write_stream(iter([rec({"a": 1})]), ("a",), RunContext.create("strict"))

    assert target.read_bytes() == b"a\n1\n"


def test_csv_value_that_cannot_be_text_is_data_error(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"
    reporter = SpyReporter()
    huge = 10**5000  # Python refuses to convert ints over 4300 digits to str

    summary = CsvSink(target).write_stream(
        iter([rec({"n": huge}), rec({"n": 1}, line=2)]), ("n",), RunContext.create("skip", reporter)
    )

    assert read_csv_rows(target) == [["n"], ["1"]]
    assert reporter.as_tuples()[0][3] == "unserializable_value"
    assert summary.skipped == 1


# --- JSON -------------------------------------------------------------------


def test_json_empty_stream_is_exactly_empty_array(tmp_path: Path) -> None:
    target = tmp_path / "result.json"

    summary = JsonSink(target).write_stream(iter([]), None, RunContext.create("strict"))

    assert target.read_text(encoding="utf-8") == "[]"
    assert summary.written == 0


def test_json_keeps_native_types_and_unicode(tmp_path: Path) -> None:
    target = tmp_path / "result.json"
    records = [
        rec({"product": "A", "total": 600}),
        rec({"product": "Č", "total": 2.5, "ok": True, "note": None}, line=2),
    ]

    JsonSink(target).write_stream(iter(records), None, RunContext.create("strict"))

    assert "Č" in target.read_text(encoding="utf-8")  # not escaped as Č
    assert_json_data_equal(
        json.loads(target.read_text(encoding="utf-8")),
        [
            {"product": "A", "total": 600},
            {"product": "Č", "total": 2.5, "ok": True, "note": None},
        ],
    )


def test_json_key_order_follows_record_not_schema(tmp_path: Path) -> None:
    target = tmp_path / "result.json"

    JsonSink(target).write_stream(
        iter([rec({"total": 600, "product": "A"})]), ("product", "total"), RunContext.create("strict")
    )

    assert list(json.loads(target.read_text(encoding="utf-8"))[0]) == ["total", "product"]


def test_json_known_schema_mismatch_fails_in_strict_and_keeps_old_target(tmp_path: Path) -> None:
    target = tmp_path / "result.json"
    target.write_text("old", encoding="utf-8")

    with pytest.raises(DataError) as caught:
        JsonSink(target).write_stream(
            iter([rec({"product": "A"})]), ("product", "total"), RunContext.create("strict")
        )

    assert caught.value.reason == "schema_mismatch"
    assert target.read_text(encoding="utf-8") == "old"
    assert temp_files(tmp_path) == []


@pytest.mark.parametrize("bad_position", [0, 1, 2])
def test_json_skipped_element_leaves_valid_array(tmp_path: Path, bad_position: int) -> None:
    target = tmp_path / "result.json"
    reporter = SpyReporter()
    good = [rec({"a": 1}), rec({"a": 2}, line=2)]
    records = list(good)
    records.insert(bad_position, rec({"b": 9}, line=9))

    summary = JsonSink(target).write_stream(
        iter(records), ("a",), RunContext.create("skip", reporter)
    )

    assert json.loads(target.read_text(encoding="utf-8")) == [{"a": 1}, {"a": 2}]
    assert reporter.as_tuples() == [
        (0, "output", Origin(source="input.jsonl", position=9), "schema_mismatch")
    ]
    assert summary.written == 2
    assert summary.skipped == 1


def test_json_unknown_schema_allows_different_objects(tmp_path: Path) -> None:
    target = tmp_path / "result.json"

    JsonSink(target).write_stream(
        iter([rec({"a": 1}), rec({"b": 2}, line=2)]), None, RunContext.create("strict")
    )

    assert json.loads(target.read_text(encoding="utf-8")) == [{"a": 1}, {"b": 2}]


def test_json_value_that_cannot_be_encoded_is_data_error(tmp_path: Path) -> None:
    target = tmp_path / "result.json"

    with pytest.raises(DataError) as caught:
        JsonSink(target).write_stream(
            iter([rec({"n": 10**5000})]), None, RunContext.create("strict")
        )

    assert caught.value.reason == "unserializable_value"
    assert not target.exists()
