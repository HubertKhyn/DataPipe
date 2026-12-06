"""Unit and boundary tests for streaming JsonlSource (C3, A05/A07/A08/E06/E09/L07/L08)."""

from __future__ import annotations

from collections.abc import Generator
from pathlib import Path

import pytest

from datapipe.errors import DataError, InputError
from datapipe.model import Origin, Record
from datapipe.runtime import RunContext, SkipEvent, StepSummary, process_records
from datapipe.sources import DataSource, JsonlSource
from tests.harness import CountingIterator, FakeSource, RaiseOnNext, SpyReporter


def test_jsonl_source_header_returns_none_without_opening_and_read_is_lazy(
    tmp_path: Path,
) -> None:
    missing = tmp_path / "missing.jsonl"
    source: DataSource = JsonlSource(missing)

    assert source.header() is None

    stream = source.read(RunContext.create("strict"))
    assert isinstance(stream, Generator)
    stream.close()
    stream.close()


def test_jsonl_source_empty_file_yields_zero_records(tmp_path: Path) -> None:
    jsonl_path = tmp_path / "empty.jsonl"
    jsonl_path.write_text("", encoding="utf-8")

    source = JsonlSource(jsonl_path)
    assert source.header() is None
    assert list(source.read(RunContext.create("strict"))) == []


def test_jsonl_source_preserves_native_types_unicode_and_dynamic_schemas(
    tmp_path: Path,
) -> None:
    jsonl_path = tmp_path / "native.jsonl"
    jsonl_path.write_text(
        '{"i": 1, "f": 1.0, "b": true, "n": null, "s": "Příliš žluťoučký kůň"}\n'
        '{"b": false, "extra": 42}\n'
        '{}\n',
        encoding="utf-8",
        newline="\n",
    )

    source = JsonlSource(jsonl_path)
    records = list(source.read(RunContext.create("strict")))

    assert len(records) == 3

    r0 = records[0]
    assert dict(r0.data) == {
        "i": 1,
        "f": 1.0,
        "b": True,
        "n": None,
        "s": "Příliš žluťoučký kůň",
    }
    assert type(r0.data["i"]) is int
    assert type(r0.data["f"]) is float
    assert type(r0.data["b"]) is bool
    assert r0.data["n"] is None
    assert type(r0.data["s"]) is str
    assert r0.origin == Origin(source=str(jsonl_path), position=1)

    assert dict(records[1].data) == {"b": False, "extra": 42}
    assert type(records[1].data["b"]) is bool
    assert records[1].origin == Origin(source=str(jsonl_path), position=2)

    assert dict(records[2].data) == {}
    assert records[2].origin == Origin(source=str(jsonl_path), position=3)


def test_jsonl_source_reads_golden_people_file(examples_dir: Path) -> None:
    people_path = examples_dir / "people" / "people.jsonl"
    records = list(JsonlSource(people_path).read(RunContext.create("strict")))

    assert len(records) == 3
    assert [r.data["name"] for r in records] == [
        "Petr Novak",
        "John Doe",
        "Jana Svobodova",
    ]
    assert [r.data["age"] for r in records] == [17, 25, 31]
    assert all(type(r.data["age"]) is int for r in records)
    assert [r.origin for r in records] == [
        Origin(source=str(people_path), position=1),
        Origin(source=str(people_path), position=2),
        Origin(source=str(people_path), position=3),
    ]


def test_jsonl_source_streams_and_closes_handle_on_early_stop(tmp_path: Path) -> None:
    jsonl_path = tmp_path / "stream.jsonl"
    jsonl_path.write_text('{"n":1}\n{"n":2}\n{"n":3}\n', encoding="utf-8", newline="\n")

    stream = JsonlSource(jsonl_path).read(RunContext.create("strict"))
    counted = CountingIterator(stream)

    first = next(counted)
    assert dict(first.data) == {"n": 1}
    assert counted.next_count == 1

    counted.close()
    assert counted.closed is True

    # On Windows, unlinking proves the underlying file handle is closed.
    jsonl_path.unlink()
    assert not jsonl_path.exists()


@pytest.mark.parametrize(
    ("bad_line", "expected_reason"),
    [
        ("", "empty_line"),
        ("   \t  ", "empty_line"),
        ("{not valid json", "invalid_json"),
        ("[1, 2, 3]", "non_object_root"),
        ('"just a string"', "non_object_root"),
        ("123", "non_object_root"),
        ("true", "non_object_root"),
        ("null", "non_object_root"),
        ('{"a": 1, "a": 2}', "duplicate_key"),
        ('{"": 1}', "invalid_key"),
        ('{"   ": 1}', "invalid_key"),
        ('{"nested": {"x": 1}}', "nested_value"),
        ('{"arr": [1, 2]}', "nested_value"),
        ('{"x": NaN}', "invalid_json_constant"),
        ('{"x": Infinity}', "invalid_json_constant"),
        ('{"x": -Infinity}', "invalid_json_constant"),
    ],
)
def test_jsonl_source_invalid_lines_strict_vs_skip(
    tmp_path: Path, bad_line: str, expected_reason: str
) -> None:
    jsonl_path = tmp_path / "invalid_line.jsonl"
    jsonl_path.write_text(
        f'{{"ok": 1}}\n{bad_line}\n{{"ok": 2}}\n',
        encoding="utf-8",
        newline="\n",
    )

    source = JsonlSource(jsonl_path)

    # strict mode fails on line 2 with localized Origin and reason.
    strict_stream = source.read(RunContext.create("strict"))
    assert isinstance(strict_stream, Generator)
    assert dict(next(strict_stream).data) == {"ok": 1}
    with pytest.raises(DataError) as exc_info:
        next(strict_stream)
    assert exc_info.value.reason == expected_reason
    assert exc_info.value.origin == Origin(source=str(jsonl_path), position=2)
    strict_stream.close()

    # skip mode skips line 2, reports 0:input once, and yields line 3 with position=3.
    reporter = SpyReporter()
    skip_ctx = RunContext.create("skip", reporter=reporter)
    records = list(source.read(skip_ctx))

    assert [dict(r.data) for r in records] == [{"ok": 1}, {"ok": 2}]
    assert [r.origin for r in records] == [
        Origin(source=str(jsonl_path), position=1),
        Origin(source=str(jsonl_path), position=3),
    ]
    assert reporter.events == [
        SkipEvent(
            step_index=0,
            step_name="input",
            origin=Origin(source=str(jsonl_path), position=2),
            reason=expected_reason,
        )
    ]
    summary = skip_ctx.finish_summary(tmp_path / "out.json", written=2)
    assert summary.skipped == 1
    assert summary.by_step == (StepSummary(step_index=0, step_name="input", skipped=1),)
    assert dict(summary.by_reason) == {expected_reason: 1}


def test_jsonl_source_fatal_io_and_utf8_errors_not_skipped(tmp_path: Path) -> None:
    reporter = SpyReporter()

    missing = tmp_path / "missing.jsonl"
    missing_ctx = RunContext.create("skip", reporter=reporter)
    with pytest.raises(InputError) as missing_exc:
        list(JsonlSource(missing).read(missing_ctx))
    assert isinstance(missing_exc.value.__cause__, OSError)

    bad_utf8 = tmp_path / "bad_utf8.jsonl"
    bad_utf8.write_bytes(b'{"a":1}\n{"a":"\xff\xfe"}\n')
    utf8_ctx = RunContext.create("skip", reporter=reporter)
    with pytest.raises(InputError) as utf8_exc:
        list(JsonlSource(bad_utf8).read(utf8_ctx))
    assert isinstance(utf8_exc.value.__cause__, UnicodeDecodeError)

    assert reporter.call_count == 0


def test_l08_separates_local_jsonl_skip_unhandled_upstream_and_yield_throw(
    tmp_path: Path,
) -> None:
    # (1) Real JsonlSource handles its own bad JSON line locally as 0:input;
    # downstream process_records (1:map) must not re-report or alter it.
    jsonl_path = tmp_path / "l08.jsonl"
    jsonl_path.write_text(
        '{"v": 1}\n{broken\n{"v": 2}\n',
        encoding="utf-8",
        newline="\n",
    )
    reporter_1 = SpyReporter()
    root_1 = RunContext.create("skip", reporter=reporter_1)
    step_map = root_1.child_for_step(1, "map")

    mapped = list(process_records(JsonlSource(jsonl_path).read(root_1), step_map, lambda r: r))

    assert [dict(r.data) for r in mapped] == [{"v": 1}, {"v": 2}]
    assert [r.origin for r in mapped] == [
        Origin(source=str(jsonl_path), position=1),
        Origin(source=str(jsonl_path), position=3),
    ]
    assert reporter_1.events == [
        SkipEvent(
            step_index=0,
            step_name="input",
            origin=Origin(source=str(jsonl_path), position=2),
            reason="invalid_json",
        )
    ]

    # (2) Unhandled DataError raised directly by next(upstream) propagates
    # without being caught/reported by downstream 1:map or pulling further items.
    reporter_2 = SpyReporter()
    root_2 = RunContext.create("skip", reporter=reporter_2)
    step_map_2 = root_2.child_for_step(1, "map")
    fake = FakeSource(
        [
            Record({"v": 1}, origin=Origin("fake.jsonl", 1)),
            RaiseOnNext(
                DataError("upstream leaked", reason="upstream_err", origin=Origin("fake.jsonl", 2))
            ),
            Record({"v": 2}, origin=Origin("fake.jsonl", 3)),
        ]
    )
    stream_2 = process_records(fake.read(root_2), step_map_2, lambda r: r)
    assert dict(next(stream_2).data) == {"v": 1}
    with pytest.raises(DataError, match="upstream leaked"):
        next(stream_2)
    assert reporter_2.call_count == 0
    assert fake.data_next_count == 2
    assert len(fake.yielded_items) == 1

    # (3) Exception thrown into yield by consumer propagates without skip and closes file.
    reporter_3 = SpyReporter()
    root_3 = RunContext.create("skip", reporter=reporter_3)
    jsonl_stream = JsonlSource(jsonl_path).read(root_3)
    assert isinstance(jsonl_stream, Generator)
    assert dict(next(jsonl_stream).data) == {"v": 1}
    with pytest.raises(DataError, match="consumer failed"):
        jsonl_stream.throw(DataError("consumer failed", reason="sink_err"))
    assert reporter_3.call_count == 0
    jsonl_path.unlink()
    assert not jsonl_path.exists()
