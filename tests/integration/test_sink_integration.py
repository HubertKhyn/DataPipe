"""Sinks inside the real A3 runner (D3: A08, A10, E12, E15 at runner level).

Every test writes its own pipeline.yaml and data into ``tmp_path`` and runs it
through ``load_config`` + ``Runner.execute``: the same path the CLI takes,
only without a subprocess (process-level checks belong to D6/C5).
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from pathlib import Path

import pytest
import yaml

from datapipe.config import load_config
from datapipe.errors import ConfigError, DataError, InputError, OutputError
from datapipe.execution import Runner
from datapipe.model import Record
from datapipe.runtime import RunContext, RunSummary
from datapipe.sinks import atomic
from datapipe.sinks.atomic import TEMP_SUFFIX
from datapipe.sources import CsvSource, JsonlSource
from tests.harness import SpyReporter, read_csv_rows

CSV_INPUT = "name,country\nAnna,CZ\nBob,DE\nCyril,CZ\n"


def write_pipeline(
    directory: Path,
    *,
    source: dict[str, str],
    output: dict[str, str],
    steps: list[object],
    files: dict[str, str],
    mode: str = "strict",
) -> Path:
    """Create a scenario directory with data files and pipeline.yaml."""
    directory.mkdir(parents=True, exist_ok=True)
    for name, content in files.items():
        (directory / name).write_text(content, encoding="utf-8")
    config = {"source": source, "mode": mode, "steps": steps, "output": output}
    path = directory / "pipeline.yaml"
    path.write_text(
        yaml.safe_dump(config, allow_unicode=True, sort_keys=False), encoding="utf-8"
    )
    return path


def run(config_path: Path, reporter: SpyReporter | None = None) -> RunSummary:
    return Runner.execute(load_config(config_path), reporter=reporter)


def jsonl(*rows: dict[str, object]) -> str:
    return "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows)


def temp_files(directory: Path) -> list[Path]:
    return [p for p in directory.rglob(f"*{TEMP_SUFFIX}")]


NO_MATCH = {"filter": {"column": "country", "operator": "eq", "value": "XX"}}


# --- paths ---------------------------------------------------------------------


def test_same_input_and_output_file_is_rejected_before_reading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "data.csv"},
        output={"type": "csv", "file": "./sub/../data.csv"},
        steps=[],
        files={"data.csv": CSV_INPUT},
    )
    (tmp_path / "sub").mkdir()

    def must_not_read(self: CsvSource) -> tuple[str, ...]:
        raise AssertionError("source must not be opened")

    monkeypatch.setattr(CsvSource, "header", must_not_read)

    with pytest.raises(ConfigError, match="same file"):
        run(config)

    assert (tmp_path / "data.csv").read_text(encoding="utf-8") == CSV_INPUT
    assert temp_files(tmp_path) == []


def test_relative_paths_resolve_from_config_directory_not_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    scenario = tmp_path / "scenario"
    config = write_pipeline(
        scenario,
        source={"type": "csv", "file": "data.csv"},
        output={"type": "json", "file": "out/result.json"},
        steps=[],
        files={"data.csv": CSV_INPUT},
    )
    (scenario / "out").mkdir()
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)

    summary = run(config)

    assert summary.output == (scenario / "out" / "result.json").resolve()
    assert summary.written == 3
    assert list(elsewhere.iterdir()) == []


def test_missing_output_directory_is_output_error_and_is_not_created(tmp_path: Path) -> None:
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "data.csv"},
        output={"type": "csv", "file": "missing/result.csv"},
        steps=[],
        files={"data.csv": CSV_INPUT},
    )

    with pytest.raises(OutputError, match="does not exist"):
        run(config)

    assert not (tmp_path / "missing").exists()


# --- empty results (A08) ------------------------------------------------------------


def test_csv_empty_result_with_known_schema_is_header_only(tmp_path: Path) -> None:
    # CSV source: the schema comes from the input header even if no row survives.
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "data.csv"},
        output={"type": "csv", "file": "result.csv"},
        steps=[NO_MATCH],
        files={"data.csv": CSV_INPUT},
    )

    summary = run(config)

    assert (tmp_path / "result.csv").read_bytes() == b"name,country\n"
    assert summary.written == 0


def test_limit_zero_writes_header_from_known_schema(tmp_path: Path) -> None:
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "data.csv"},
        output={"type": "csv", "file": "result.csv"},
        steps=[{"select": {"columns": ["country"]}}, {"limit": {"count": 0}}],
        files={"data.csv": CSV_INPUT},
    )

    run(config)

    assert (tmp_path / "result.csv").read_bytes() == b"country\n"


def test_csv_empty_result_with_unknown_schema_is_output_error(tmp_path: Path) -> None:
    # JSONL has no header, so with no record there is no honest CSV header.
    target = tmp_path / "result.csv"
    config = write_pipeline(
        tmp_path,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "csv", "file": "result.csv"},
        steps=[NO_MATCH],
        files={"data.jsonl": jsonl({"name": "Anna", "country": "CZ"})},
    )
    target.write_text("old", encoding="utf-8")

    with pytest.raises(OutputError, match="no header"):
        run(config)

    assert target.read_text(encoding="utf-8") == "old"
    assert temp_files(tmp_path) == []


def test_json_empty_result_is_empty_array(tmp_path: Path) -> None:
    config = write_pipeline(
        tmp_path,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "json", "file": "result.json"},
        steps=[NO_MATCH],
        files={"data.jsonl": jsonl({"name": "Anna", "country": "CZ"})},
    )

    summary = run(config)

    assert (tmp_path / "result.json").read_text(encoding="utf-8") == "[]"
    assert summary.written == 0


# --- types (A10) ---------------------------------------------------------------------

TYPED_ROW = {"text": "Žluťoučký", "zero": 0, "num": 2.5, "flag": True, "missing": None}


def test_jsonl_to_csv_writes_flat_scalars_as_text(tmp_path: Path) -> None:
    config = write_pipeline(
        tmp_path,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "csv", "file": "result.csv"},
        steps=[],
        files={"data.jsonl": jsonl(TYPED_ROW)},
    )

    run(config)

    assert read_csv_rows(tmp_path / "result.csv") == [
        ["text", "zero", "num", "flag", "missing"],
        ["Žluťoučký", "0", "2.5", "true", ""],
    ]


def test_jsonl_to_json_keeps_native_types(tmp_path: Path) -> None:
    config = write_pipeline(
        tmp_path,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "json", "file": "result.json"},
        steps=[],
        files={"data.jsonl": jsonl(TYPED_ROW)},
    )

    run(config)

    text = (tmp_path / "result.json").read_text(encoding="utf-8")
    assert "Žluťoučký" in text
    (loaded,) = json.loads(text)
    assert loaded == TYPED_ROW
    assert type(loaded["zero"]) is int and type(loaded["flag"]) is bool


# --- changed columns after the first record (E15) ------------------------------------

CHANGING_ROWS = jsonl(
    {"a": 1, "b": 2},
    {"a": 3},  # missing b
    {"b": 4, "a": 5},  # same keys, other order: fine
    {"a": 6, "b": 7, "c": 8},  # extra c
)


def test_changed_columns_in_strict_fail_and_keep_old_target(tmp_path: Path) -> None:
    target = tmp_path / "result.csv"
    config = write_pipeline(
        tmp_path,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "csv", "file": "result.csv"},
        steps=[],
        files={"data.jsonl": CHANGING_ROWS},
    )
    target.write_text("old", encoding="utf-8")

    with pytest.raises(DataError) as caught:
        run(config)

    assert caught.value.reason == "schema_mismatch"
    assert caught.value.origin is not None and caught.value.origin.position == 2
    assert target.read_text(encoding="utf-8") == "old"
    assert temp_files(tmp_path) == []


def test_changed_columns_in_skip_are_skipped_once_at_output(tmp_path: Path) -> None:
    config = write_pipeline(
        tmp_path,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "csv", "file": "result.csv"},
        steps=[],
        files={"data.jsonl": CHANGING_ROWS},
        mode="skip",
    )
    reporter = SpyReporter()

    summary = run(config, reporter)

    assert read_csv_rows(tmp_path / "result.csv") == [["a", "b"], ["1", "2"], ["5", "4"]]
    assert [(e.step_index, e.step_name, e.origin.position, e.reason) for e in reporter.events] == [
        (0, "output", 2, "schema_mismatch"),
        (0, "output", 4, "schema_mismatch"),
    ]
    assert (summary.written, summary.skipped) == (2, 2)


# --- strict/skip with an upstream row error, both formats ---------------------------

BAD_NUMBER_CSV = "name,price\nA,100\nB,abc\nC,300\n"
TO_INT = {"map": {"column": "price", "operation": "to_int"}}


@pytest.mark.parametrize("output_type", ["csv", "json"])
def test_strict_row_error_keeps_old_target(tmp_path: Path, output_type: str) -> None:
    target = tmp_path / f"result.{output_type}"
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "data.csv"},
        output={"type": output_type, "file": target.name},
        steps=[TO_INT],
        files={"data.csv": BAD_NUMBER_CSV},
    )
    target.write_text("old", encoding="utf-8")

    with pytest.raises(DataError):
        run(config)

    assert target.read_text(encoding="utf-8") == "old"
    assert temp_files(tmp_path) == []


@pytest.mark.parametrize("output_type", ["csv", "json"])
def test_skip_row_error_is_reported_at_its_step_and_rest_is_written(
    tmp_path: Path, output_type: str
) -> None:
    target = tmp_path / f"result.{output_type}"
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "data.csv"},
        output={"type": output_type, "file": target.name},
        steps=[TO_INT],
        files={"data.csv": BAD_NUMBER_CSV},
        mode="skip",
    )
    reporter = SpyReporter()

    summary = run(config, reporter)

    assert [(e.step_index, e.step_name) for e in reporter.events] == [(1, "map")]
    assert (summary.written, summary.skipped) == (2, 1)
    if output_type == "csv":
        assert read_csv_rows(target) == [["name", "price"], ["A", "100"], ["C", "300"]]
    else:
        assert json.loads(target.read_text(encoding="utf-8")) == [
            {"name": "A", "price": 100},
            {"name": "C", "price": 300},
        ]


# --- atomic commit inside the runner (E12) -----------------------------------------


def test_replace_gets_complete_temp_file_next_to_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "result.csv"
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "data.csv"},
        output={"type": "csv", "file": "result.csv"},
        steps=[],
        files={"data.csv": CSV_INPUT},
    )
    target.write_text("old", encoding="utf-8")
    real_replace = os.replace
    seen: list[tuple[Path, Path, str, str]] = []

    def spy_replace(src: Path, dst: Path) -> None:
        seen.append(
            (
                Path(src),
                Path(dst),
                Path(src).read_text(encoding="utf-8"),
                Path(dst).read_text(encoding="utf-8"),
            )
        )
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", spy_replace)

    run(config)

    ((src, dst, temp_content, target_before),) = seen
    assert dst == target.resolve()
    assert src.parent == dst.parent
    assert src not in (dst, (tmp_path / "data.csv").resolve())
    assert temp_content == CSV_INPUT  # complete and flushed before the swap
    assert target_before == "old"  # target untouched until the swap
    assert target.read_text(encoding="utf-8") == CSV_INPUT
    assert temp_files(tmp_path) == []


def test_replace_failure_keeps_old_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "result.json"
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "data.csv"},
        output={"type": "json", "file": "result.json"},
        steps=[],
        files={"data.csv": CSV_INPUT},
    )
    target.write_text("old", encoding="utf-8")

    def failing_replace(src: Path, dst: Path) -> None:
        raise PermissionError(13, "Access is denied")

    monkeypatch.setattr(os, "replace", failing_replace)

    with pytest.raises(OutputError, match="replace"):
        run(config)

    assert target.read_text(encoding="utf-8") == "old"
    assert temp_files(tmp_path) == []


# --- order: schema before temp file, temp file before data --------------------------


@pytest.fixture
def order_log(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record when the header is read, the temp file is created and data is pulled."""
    log: list[str] = []
    real_header = CsvSource.header
    real_read = CsvSource.read
    real_create = atomic._create_temp_file

    def spy_header(self: CsvSource) -> tuple[str, ...]:
        log.append("header")
        return real_header(self)

    def spy_read(self: CsvSource, context: RunContext) -> Iterator[Record]:
        def pulled() -> Iterator[Record]:
            for record in real_read(self, context):
                log.append("record")
                yield record

        return pulled()

    def spy_create(target: Path) -> tuple[Path, int]:
        log.append("temp")
        return real_create(target)

    monkeypatch.setattr(CsvSource, "header", spy_header)
    monkeypatch.setattr(CsvSource, "read", spy_read)
    monkeypatch.setattr(atomic, "_create_temp_file", spy_create)
    return log


def test_schema_is_known_before_temp_file_and_before_first_record(
    tmp_path: Path, order_log: list[str]
) -> None:
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "data.csv"},
        output={"type": "csv", "file": "result.csv"},
        steps=[],
        files={"data.csv": CSV_INPUT},
    )

    run(config)

    assert order_log[:3] == ["header", "temp", "record"]
    assert order_log.count("temp") == 1


def test_header_error_stops_before_temp_file_and_data(
    tmp_path: Path, order_log: list[str]
) -> None:
    target = tmp_path / "result.csv"
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "data.csv"},
        output={"type": "csv", "file": "result.csv"},
        steps=[],
        files={"data.csv": "a,a\n1,2\n"},  # duplicate column in header
    )
    target.write_text("old", encoding="utf-8")

    with pytest.raises(InputError, match="Duplicate"):
        run(config)

    assert order_log == ["header"]
    assert target.read_text(encoding="utf-8") == "old"
    assert temp_files(tmp_path) == []


def test_jsonl_schema_is_not_taken_from_the_first_data_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Without a header the schema stays unknown; the sink takes the header from
    # the first record it receives instead of the runner peeking at the data.
    calls: list[str] = []
    real_header = JsonlSource.header

    def spy_header(self: JsonlSource) -> None:
        calls.append("header")
        return real_header(self)

    monkeypatch.setattr(JsonlSource, "header", spy_header)
    config = write_pipeline(
        tmp_path,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "csv", "file": "result.csv"},
        steps=[],
        files={"data.jsonl": jsonl({"b": 1, "a": 2})},
    )

    run(config)

    assert calls == ["header"]
    assert read_csv_rows(tmp_path / "result.csv") == [["b", "a"], ["1", "2"]]
