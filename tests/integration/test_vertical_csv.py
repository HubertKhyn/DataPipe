"""First real CSV vertical integration tests (A4 / M2: L01, strict/skip, CSV & JSON outputs)."""

from __future__ import annotations

from collections.abc import Iterator
import json
from pathlib import Path
import subprocess
import sys
import pytest
import yaml

from datapipe.config import load_config
from datapipe.errors import DataError, OutputError
from datapipe.execution import Runner, SourceFactory
from datapipe.model import Origin, Record
from datapipe.runtime import RunContext, StepSummary
from datapipe.sinks.atomic import TEMP_SUFFIX
from datapipe.sources import CsvSource
from tests.harness import (
    FakeSource,
    SpyReporter,
    assert_json_data_equal,
    read_csv_rows,
)


def _write_yaml_pipeline(
    directory: Path,
    *,
    source: dict[str, str],
    output: dict[str, str],
    steps: list[object],
    mode: str = "strict",
) -> Path:
    cfg_path = directory / "pipeline.yaml"
    payload = {
        "source": source,
        "mode": mode,
        "steps": steps,
        "output": output,
    }
    cfg_path.write_text(
        yaml.safe_dump(payload, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return cfg_path


def _temp_files(directory: Path) -> list[Path]:
    return [p for p in directory.rglob(f"*{TEMP_SUFFIX}")]


class _InstrumentedCsvSource(CsvSource):
    """Real CsvSource recording header(), data next(), open(), and close() counts."""

    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.header_calls = 0
        self.open_count = 0
        self.data_next_count = 0
        self.close_count = 0

    def _open_utf8(self):  # type: ignore[override]
        self.open_count += 1
        return super()._open_utf8()

    def header(self) -> tuple[str, ...]:
        self.header_calls += 1
        return super().header()

    def read(self, context: RunContext) -> Iterator[Record]:
        inner = super().read(context)
        try:
            for record in inner:
                self.data_next_count += 1
                yield record
        finally:
            self.close_count += 1
            inner.close()  # type: ignore[attr-defined]


VERTICAL_CSV = (
    "item,country,price,quantity\n"
    "alpha,CZ,100,2\n"
    "beta,DE,150,3\n"
    "gamma,CZ,250,4\n"
    "delta,CZ,50,1\n"
)

VERTICAL_STEPS: list[object] = [
    {"map": {"column": "price", "operation": "to_int"}},
    {"map": {"column": "quantity", "operation": "to_int"}},
    {"filter": {"column": "country", "operator": "eq", "value": "CZ"}},
    {"calculate": {"column": "total", "expression": "price * quantity"}},
    {"select": {"columns": ["item", "total"]}},
    {"limit": {"count": 2}},
]


def test_csv_vertical_to_json_exact_data_and_types(tmp_path: Path) -> None:
    (tmp_path / "orders.csv").write_text(VERTICAL_CSV, encoding="utf-8", newline="\n")
    cfg = _write_yaml_pipeline(
        tmp_path,
        source={"type": "csv", "file": "orders.csv"},
        output={"type": "json", "file": "result.json"},
        steps=VERTICAL_STEPS,
    )

    summary = Runner.execute(load_config(cfg))

    out_path = (tmp_path / "result.json").resolve()
    assert summary.output == out_path
    assert summary.written == 2
    assert summary.skipped == 0
    assert summary.by_step == ()
    assert dict(summary.by_reason) == {}

    actual = json.loads(out_path.read_text(encoding="utf-8"))
    assert_json_data_equal(
        actual,
        [
            {"item": "alpha", "total": 200},
            {"item": "gamma", "total": 1000},
        ],
    )
    assert _temp_files(tmp_path) == []


def test_csv_vertical_to_csv_from_foreign_cwd_via_cli(tmp_path: Path) -> None:
    scenario_dir = tmp_path / "scenario"
    scenario_dir.mkdir()
    foreign_cwd = tmp_path / "other_cwd"
    foreign_cwd.mkdir()

    (scenario_dir / "orders.csv").write_text(
        VERTICAL_CSV, encoding="utf-8", newline="\n"
    )
    cfg = _write_yaml_pipeline(
        scenario_dir,
        source={"type": "csv", "file": "orders.csv"},
        output={"type": "csv", "file": "result.csv"},
        steps=VERTICAL_STEPS,
    )

    proc = subprocess.run(
        [sys.executable, "-m", "datapipe", str(cfg)],
        cwd=foreign_cwd,
        capture_output=True,
        text=True,
        check=False,
    )

    out_path = (scenario_dir / "result.csv").resolve()
    assert proc.returncode == 0
    assert proc.stderr == ""
    assert proc.stdout.strip() == f"OK output={out_path} written=2 skipped=0"
    assert read_csv_rows(out_path) == [
        ["item", "total"],
        ["alpha", "200"],
        ["gamma", "1000"],
    ]
    assert list(foreign_cwd.iterdir()) == []


def test_l01_lazy_limit_2_stops_without_exhausting_upstream(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fake_source_factory: type[FakeSource[Record]],
) -> None:
    records = [
        Record({"item": "r1", "country": "CZ", "price": "10", "quantity": "2"}, Origin("in.csv", 2)),
        Record({"item": "r2", "country": "DE", "price": "99", "quantity": "9"}, Origin("in.csv", 3)),
        Record({"item": "r3", "country": "CZ", "price": "20", "quantity": "3"}, Origin("in.csv", 4)),
        Record({"item": "r4", "country": "CZ", "price": "30", "quantity": "4"}, Origin("in.csv", 5)),
        Record({"item": "r5", "country": "CZ", "price": "40", "quantity": "5"}, Origin("in.csv", 6)),
        Record({"item": "r6", "country": "CZ", "price": "50", "quantity": "6"}, Origin("in.csv", 7)),
    ]
    source = fake_source_factory(
        records, schema=("item", "country", "price", "quantity")
    )
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda c, p: source))

    cfg = _write_yaml_pipeline(
        tmp_path,
        source={"type": "csv", "file": "ignored.csv"},
        output={"type": "json", "file": "out.json"},
        steps=VERTICAL_STEPS,
    )

    summary = Runner.execute(load_config(cfg))

    assert summary.written == 2
    assert source.data_next_count == 3
    assert source.exhausted is False
    assert source.closed is True
    assert source.close_count == 1
    assert_json_data_equal(
        json.loads((tmp_path / "out.json").read_text(encoding="utf-8")),
        [
            {"item": "r1", "total": 20},
            {"item": "r3", "total": 60},
        ],
    )


def test_l01_limit_0_reads_zero_data_rows_and_allows_csv_header(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fake_source_factory: type[FakeSource[Record]],
) -> None:
    records = [
        Record({"item": "r1", "price": "10"}, Origin("in.csv", 2)),
        Record({"item": "r2", "price": "20"}, Origin("in.csv", 3)),
    ]
    # Case 1: No static select -> CSV header() is allowed, data rows must NOT be pulled.
    source_header_needed = fake_source_factory(records, schema=("item", "price"))
    monkeypatch.setattr(
        SourceFactory, "create", staticmethod(lambda c, p: source_header_needed)
    )
    cfg1 = _write_yaml_pipeline(
        tmp_path,
        source={"type": "csv", "file": "in.csv"},
        output={"type": "csv", "file": "empty_from_header.csv"},
        steps=[{"limit": {"count": 0}}],
    )
    summary1 = Runner.execute(load_config(cfg1))

    assert summary1.written == 0
    assert source_header_needed.header_calls == 1
    assert source_header_needed.open_count == 0
    assert source_header_needed.data_next_count == 0
    assert source_header_needed.closed is True
    assert read_csv_rows(tmp_path / "empty_from_header.csv") == [["item", "price"]]

    # Case 2: Static select -> neither header() nor any data row is read.
    source_static = fake_source_factory(records, schema=("item", "price"))
    monkeypatch.setattr(
        SourceFactory, "create", staticmethod(lambda c, p: source_static)
    )
    cfg2 = _write_yaml_pipeline(
        tmp_path,
        source={"type": "csv", "file": "in.csv"},
        output={"type": "csv", "file": "empty_from_select.csv"},
        steps=[
            {"select": {"columns": ["price", "item"]}},
            {"limit": {"count": 0}},
        ],
    )
    summary2 = Runner.execute(load_config(cfg2))

    assert summary2.written == 0
    assert source_static.header_calls == 0
    assert source_static.open_count == 0
    assert source_static.data_next_count == 0
    assert read_csv_rows(tmp_path / "empty_from_select.csv") == [["price", "item"]]


def test_l01_real_csv_source_limit_2_does_not_read_remaining_rows(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    csv_path = tmp_path / "many.csv"
    rows = ["item,country,price,quantity"] + [
        f"item_{i},CZ,{10 * i},1" for i in range(1, 21)
    ]
    csv_path.write_text("\n".join(rows) + "\n", encoding="utf-8", newline="\n")

    instrumented = _InstrumentedCsvSource(csv_path)
    monkeypatch.setattr(
        SourceFactory, "create", staticmethod(lambda c, p: instrumented)
    )

    cfg = _write_yaml_pipeline(
        tmp_path,
        source={"type": "csv", "file": "many.csv"},
        output={"type": "json", "file": "out.json"},
        steps=VERTICAL_STEPS,
    )
    summary = Runner.execute(load_config(cfg))

    assert summary.written == 2
    assert instrumented.data_next_count == 2
    assert instrumented.close_count == 1
    assert_json_data_equal(
        json.loads((tmp_path / "out.json").read_text(encoding="utf-8")),
        [
            {"item": "item_1", "total": 10},
            {"item": "item_2", "total": 20},
        ],
    )


def test_source_and_map_errors_strict_vs_skip_preserve_existing_target(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    spy_reporter: SpyReporter,
) -> None:
    csv_path = tmp_path / "mixed.csv"
    csv_path.write_text(
        "item,price\n"
        "good1,10\n"
        "bad_len,20,extra\n"
        "bad_int,not_a_number\n"
        "good2,30\n",
        encoding="utf-8",
        newline="\n",
    )
    out_path = tmp_path / "result.json"
    sentinel_bytes = b'[{"keep": "original"}]\n'
    out_path.write_bytes(sentinel_bytes)

    steps: list[object] = [{"map": {"column": "price", "operation": "to_int"}}]

    # Strict mode: fails on bad CSV row length, preserves existing target byte-identically.
    strict_cfg = _write_yaml_pipeline(
        tmp_path,
        source={"type": "csv", "file": "mixed.csv"},
        output={"type": "json", "file": "result.json"},
        steps=steps,
        mode="strict",
    )
    with pytest.raises(DataError):
        Runner.execute(load_config(strict_cfg))

    assert out_path.read_bytes() == sentinel_bytes
    assert _temp_files(tmp_path) == []

    # Skip mode: skips bad CSV length (0:input) and bad int (1:map) without reopening CSV.
    instrumented = _InstrumentedCsvSource(csv_path)
    monkeypatch.setattr(
        SourceFactory, "create", staticmethod(lambda c, p: instrumented)
    )
    skip_cfg = _write_yaml_pipeline(
        tmp_path,
        source={"type": "csv", "file": "mixed.csv"},
        output={"type": "json", "file": "result.json"},
        steps=steps,
        mode="skip",
    )
    summary = Runner.execute(load_config(skip_cfg), reporter=spy_reporter)

    assert summary.written == 2
    assert summary.skipped == 2
    assert summary.by_step == (
        StepSummary(step_index=0, step_name="input", skipped=1),
        StepSummary(step_index=1, step_name="map", skipped=1),
    )
    assert [(e.step_index, e.step_name) for e in spy_reporter.events] == [
        (0, "input"),
        (1, "map"),
    ]
    # Header read + single data stream read (no reopen after skipping bad rows).
    assert instrumented.open_count == 2
    assert instrumented.close_count == 1
    assert_json_data_equal(
        json.loads(out_path.read_text(encoding="utf-8")),
        [
            {"item": "good1", "price": 10},
            {"item": "good2", "price": 30},
        ],
    )
    assert _temp_files(tmp_path) == []


def test_skip_rejecting_all_rows_and_empty_dynamic_jsonl_to_csv(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    csv_path = tmp_path / "all_bad.csv"
    csv_path.write_text(
        "item,price\na,x\nb,y\nc,z\n",
        encoding="utf-8",
        newline="\n",
    )
    steps: list[object] = [{"map": {"column": "price", "operation": "to_int"}}]

    # 1. All rows skipped -> JSON output is exact [] and source is closed cleanly.
    src_json = _InstrumentedCsvSource(csv_path)
    monkeypatch.setattr(
        SourceFactory, "create", staticmethod(lambda c, p: src_json)
    )
    cfg_json = _write_yaml_pipeline(
        tmp_path,
        source={"type": "csv", "file": "all_bad.csv"},
        output={"type": "json", "file": "empty.json"},
        steps=steps,
        mode="skip",
    )
    reporter_json = SpyReporter()
    summary_json = Runner.execute(load_config(cfg_json), reporter=reporter_json)

    assert summary_json.written == 0
    assert summary_json.skipped == 3
    assert reporter_json.call_count == 3
    assert src_json.close_count == 1
    assert (tmp_path / "empty.json").read_text(encoding="utf-8") == "[]"

    # 2. All rows skipped -> CSV output keeps known header and zero data rows.
    src_csv = _InstrumentedCsvSource(csv_path)
    monkeypatch.setattr(
        SourceFactory, "create", staticmethod(lambda c, p: src_csv)
    )
    cfg_csv = _write_yaml_pipeline(
        tmp_path,
        source={"type": "csv", "file": "all_bad.csv"},
        output={"type": "csv", "file": "empty.csv"},
        steps=steps,
        mode="skip",
    )
    summary_csv = Runner.execute(load_config(cfg_csv))

    assert summary_csv.written == 0
    assert summary_csv.skipped == 3
    assert src_csv.close_count == 1
    assert read_csv_rows(tmp_path / "empty.csv") == [["item", "price"]]

    # 3. Empty dynamic JSONL -> CSV without static schema has no fallback header (A08).
    monkeypatch.undo()
    (tmp_path / "empty.jsonl").write_text("", encoding="utf-8")
    cfg_dyn = _write_yaml_pipeline(
        tmp_path,
        source={"type": "jsonl", "file": "empty.jsonl"},
        output={"type": "csv", "file": "should_not_exist.csv"},
        steps=[],
        mode="skip",
    )
    with pytest.raises(OutputError):
        Runner.execute(load_config(cfg_dyn))
    assert not (tmp_path / "should_not_exist.csv").exists()
    assert _temp_files(tmp_path) == []
