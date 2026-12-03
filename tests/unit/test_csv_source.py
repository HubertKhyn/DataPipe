"""Unit and boundary tests for streaming CsvSource (C2, A04/A06/A08/E06/E09/L07/L08)."""

from __future__ import annotations

import csv
from collections.abc import Generator, Iterator
from pathlib import Path

import pytest

from datapipe.errors import DataError, InputError
from datapipe.model import Origin, Record
from datapipe.runtime import RunContext, SkipEvent, StepSummary, process_records
from datapipe.sources import CsvSource, DataSource
from tests.harness import CountingIterator, FakeSource, RaiseOnNext, SpyReporter


def test_csv_source_conforms_to_protocol_and_is_lazy_on_construct_and_read(
    tmp_path: Path,
) -> None:
    missing = tmp_path / "does_not_exist_yet.csv"
    source = CsvSource(missing)
    ctx = RunContext.create("strict")

    stream = source.read(ctx)
    assert isinstance(stream, Generator)
    # No file open or read occurred before first next(); closing early is safe/idempotent.
    stream.close()
    stream.close()


def test_csv_source_header_caches_tuple_and_separates_from_data_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    csv_path = tmp_path / "data.csv"
    csv_path.write_text("id,name\n1,Alice\n2,Bob\n", encoding="utf-8")

    open_calls = 0
    real_open = Path.open

    def tracked_open(self: Path, *args: object, **kwargs: object):
        nonlocal open_calls
        if self == csv_path:
            open_calls += 1
        return real_open(self, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(Path, "open", tracked_open)

    source: DataSource = CsvSource(csv_path)
    assert open_calls == 0

    first_header = source.header()
    assert first_header == ("id", "name")
    assert type(first_header) is tuple
    assert open_calls == 1

    # Cached header must not reopen the file.
    assert source.header() == ("id", "name")
    assert open_calls == 1

    # Simulates limit: 0 where output_schema() calls header() and read() is never pulled.
    ctx = RunContext.create("strict")
    stream = source.read(ctx)
    assert isinstance(stream, Generator)
    assert open_calls == 1
    stream.close()
    assert open_calls == 1


def test_csv_source_streams_without_materializing_and_closes_handle_early(
    tmp_path: Path,
) -> None:
    csv_path = tmp_path / "stream.csv"
    csv_path.write_text("n,val\n1,a\n2,b\n3,c\n4,d\n", encoding="utf-8")

    source = CsvSource(csv_path)
    ctx = RunContext.create("strict")
    stream = source.read(ctx)
    counted = CountingIterator(stream)

    first = next(counted)
    assert first.data == {"n": "1", "val": "a"}
    assert counted.next_count == 1

    counted.close()
    assert counted.closed is True

    # Replacing/removing the file succeeds only if the OS handle was closed.
    csv_path.unlink()
    assert not csv_path.exists()


def test_csv_source_parses_quotes_delimiters_multiline_unicode_and_empty_cells(
    tmp_path: Path,
) -> None:
    csv_path = tmp_path / "complex.csv"
    csv_path.write_text(
        'id,note,flag,empty_col\n'
        '001,"hello, ""world""",true,\n'
        '002,"line1\nline2",false, \n'
        '003,Příliš žluťoučký kůň,100,\n',
        encoding="utf-8",
        newline="\n",
    )

    source = CsvSource(csv_path)
    ctx = RunContext.create("strict")
    records = list(source.read(ctx))

    assert len(records) == 3

    assert dict(records[0].data) == {
        "id": "001",
        "note": 'hello, "world"',
        "flag": "true",
        "empty_col": None,
    }
    assert records[0].origin == Origin(source=str(csv_path), position=2)

    assert dict(records[1].data) == {
        "id": "002",
        "note": "line1\nline2",
        "flag": "false",
        "empty_col": " ",
    }
    assert records[1].origin == Origin(source=str(csv_path), position=(3, 4))

    assert dict(records[2].data) == {
        "id": "003",
        "note": "Příliš žluťoučký kůň",
        "flag": "100",
        "empty_col": None,
    }
    assert records[2].origin == Origin(source=str(csv_path), position=5)
    # No implicit numeric/bool inference on CSV strings.
    assert type(records[2].data["flag"]) is str


def test_csv_source_header_only_is_empty_stream(tmp_path: Path) -> None:
    csv_path = tmp_path / "header_only.csv"
    csv_path.write_text("col_a,col_b\n", encoding="utf-8")

    source = CsvSource(csv_path)
    assert source.header() == ("col_a", "col_b")
    assert list(source.read(RunContext.create("strict"))) == []


@pytest.mark.parametrize(
    "content",
    [
        "",
        "\n1,2\n",
        "a,,b\n1,2,3\n",
        "a,   ,b\n1,2,3\n",
        "a,b,a\n1,2,3\n",
    ],
)
def test_csv_source_invalid_or_empty_header_is_fatal_input_error(
    tmp_path: Path, content: str
) -> None:
    csv_path = tmp_path / "bad_header.csv"
    csv_path.write_text(content, encoding="utf-8")

    source = CsvSource(csv_path)
    with pytest.raises(InputError, match=str(csv_path.name)):
        source.header()

    # Even in skip mode, invalid headers are fatal InputError with 0 skips reported.
    reporter = SpyReporter()
    skip_ctx = RunContext.create("skip", reporter=reporter)
    with pytest.raises(InputError, match=str(csv_path.name)):
        list(source.read(skip_ctx))
    assert reporter.call_count == 0


def test_csv_source_bad_row_length_strict_vs_skip(tmp_path: Path) -> None:
    csv_path = tmp_path / "bad_rows.csv"
    csv_path.write_text(
        "a,b\n"
        "1,ok\n"
        "2\n"
        "3,too,many\n"
        "\n"
        "4,good\n",
        encoding="utf-8",
    )

    source = CsvSource(csv_path)

    # strict mode fails on the first bad row with localized Origin.
    strict_ctx = RunContext.create("strict")
    strict_stream = source.read(strict_ctx)
    assert isinstance(strict_stream, Generator)
    first = next(strict_stream)
    assert dict(first.data) == {"a": "1", "b": "ok"}
    with pytest.raises(DataError) as exc_info:
        next(strict_stream)
    assert exc_info.value.reason == "bad_length"
    assert exc_info.value.origin == Origin(source=str(csv_path), position=3)
    strict_stream.close()

    # skip mode skips short, long, and blank rows, reports 0:input once each, and continues.
    reporter = SpyReporter()
    skip_ctx = RunContext.create("skip", reporter=reporter)
    results = list(source.read(skip_ctx))

    assert [dict(r.data) for r in results] == [
        {"a": "1", "b": "ok"},
        {"a": "4", "b": "good"},
    ]
    assert results[1].origin == Origin(source=str(csv_path), position=6)

    assert reporter.events == [
        SkipEvent(
            step_index=0,
            step_name="input",
            origin=Origin(source=str(csv_path), position=3),
            reason="bad_length",
        ),
        SkipEvent(
            step_index=0,
            step_name="input",
            origin=Origin(source=str(csv_path), position=4),
            reason="bad_length",
        ),
        SkipEvent(
            step_index=0,
            step_name="input",
            origin=Origin(source=str(csv_path), position=5),
            reason="bad_length",
        ),
    ]
    summary = skip_ctx.finish_summary(tmp_path / "out.json", written=2)
    assert summary.skipped == 3
    assert summary.by_step == (StepSummary(step_index=0, step_name="input", skipped=3),)
    assert dict(summary.by_reason) == {"bad_length": 3}


def test_csv_source_fatal_io_utf8_and_csv_errors_not_skipped(
    tmp_path: Path,
) -> None:
    reporter = SpyReporter()

    # Missing file -> InputError chained from OSError
    missing = tmp_path / "missing.csv"
    missing_ctx = RunContext.create("skip", reporter=reporter)
    with pytest.raises(InputError) as missing_exc:
        list(CsvSource(missing).read(missing_ctx))
    assert isinstance(missing_exc.value.__cause__, OSError)

    # Invalid UTF-8 -> InputError chained from UnicodeDecodeError
    bad_utf8 = tmp_path / "bad_utf8.csv"
    bad_utf8.write_bytes(b"a,b\n1,\xff\xfe\n")
    utf8_ctx = RunContext.create("skip", reporter=reporter)
    with pytest.raises(InputError) as utf8_exc:
        list(CsvSource(bad_utf8).read(utf8_ctx))
    assert isinstance(utf8_exc.value.__cause__, UnicodeDecodeError)

    # Unclosed quote at EOF -> csv.Error -> fatal InputError
    unclosed = tmp_path / "unclosed.csv"
    unclosed.write_text('a,b\n1,"unclosed\n2,3\n', encoding="utf-8")
    unclosed_ctx = RunContext.create("skip", reporter=reporter)
    with pytest.raises(InputError) as unclosed_exc:
        list(CsvSource(unclosed).read(unclosed_ctx))
    assert isinstance(unclosed_exc.value.__cause__, csv.Error)

    # Malformed inner quote -> csv.Error (strict=True) -> fatal InputError
    bad_quote = tmp_path / "bad_quote.csv"
    bad_quote.write_text('a,b\n"bad"quote,2\n', encoding="utf-8")
    quote_ctx = RunContext.create("skip", reporter=reporter)
    with pytest.raises(InputError) as quote_exc:
        list(CsvSource(bad_quote).read(quote_ctx))
    assert isinstance(quote_exc.value.__cause__, csv.Error)

    # Field size limit exceeded -> csv.Error -> fatal InputError
    oversized = tmp_path / "oversized.csv"
    oversized.write_text("a\n1234567890\n", encoding="utf-8")
    previous_limit = csv.field_size_limit(5)
    try:
        oversized_ctx = RunContext.create("skip", reporter=reporter)
        with pytest.raises(InputError) as limit_exc:
            list(CsvSource(oversized).read(oversized_ctx))
        assert isinstance(limit_exc.value.__cause__, csv.Error)
    finally:
        csv.field_size_limit(previous_limit)

    assert reporter.call_count == 0


def test_l08_separates_local_csv_skip_unhandled_upstream_and_yield_throw(
    tmp_path: Path,
) -> None:
    # (1) Real CsvSource handles its own bad_length row locally as 0:input;
    # downstream process_records (1:map) must not re-report or alter it.
    csv_path = tmp_path / "l08.csv"
    csv_path.write_text("v\n1\nbad,extra\n2\n", encoding="utf-8")
    reporter_1 = SpyReporter()
    root_1 = RunContext.create("skip", reporter=reporter_1)
    step_map = root_1.child_for_step(1, "map")

    upstream_csv = CsvSource(csv_path).read(root_1)
    mapped = list(process_records(upstream_csv, step_map, lambda r: r))

    assert [dict(r.data) for r in mapped] == [{"v": "1"}, {"v": "2"}]
    assert reporter_1.events == [
        SkipEvent(
            step_index=0,
            step_name="input",
            origin=Origin(source=str(csv_path), position=3),
            reason="bad_length",
        )
    ]

    # (2) Unhandled DataError raised directly by next(upstream) propagates
    # without being caught/reported by downstream 1:map or pulling further items.
    reporter_2 = SpyReporter()
    root_2 = RunContext.create("skip", reporter=reporter_2)
    step_map_2 = root_2.child_for_step(1, "map")
    fake = FakeSource(
        [
            Record({"v": "1"}, origin=Origin("fake.csv", 2)),
            RaiseOnNext(DataError("upstream leaked", reason="upstream_err", origin=Origin("fake.csv", 3))),
            Record({"v": "2"}, origin=Origin("fake.csv", 4)),
        ]
    )
    stream_2 = process_records(fake.read(root_2), step_map_2, lambda r: r)
    assert dict(next(stream_2).data) == {"v": "1"}
    with pytest.raises(DataError, match="upstream leaked"):
        next(stream_2)
    assert reporter_2.call_count == 0
    assert fake.data_next_count == 2
    assert len(fake.yielded_items) == 1

    # (3) Exception thrown into yield by consumer propagates without skip and closes file.
    reporter_3 = SpyReporter()
    root_3 = RunContext.create("skip", reporter=reporter_3)
    csv_stream = CsvSource(csv_path).read(root_3)
    assert isinstance(csv_stream, Generator)
    first = next(csv_stream)
    assert dict(first.data) == {"v": "1"}
    with pytest.raises(DataError, match="consumer failed"):
        csv_stream.throw(DataError("consumer failed", reason="sink_err"))
    assert reporter_3.call_count == 0
    csv_path.unlink()
    assert not csv_path.exists()
