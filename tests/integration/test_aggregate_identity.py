"""Integration proofs for L09: synthetic aggregate identity and empty stream after skip (A5.4)."""

from __future__ import annotations

from collections.abc import Callable, Iterator
import json
from pathlib import Path
import pytest
import yaml

from datapipe.config import load_config, parse_config
from datapipe.errors import DataError, OutputError
from datapipe.execution import Runner, SinkFactory
from datapipe.model import Origin, Record
from datapipe.runtime import RunContext, RunSummary, StepSummary
from datapipe.sinks.base import close_iterator, output_context, prepared_rows
from tests.harness import (
    CliRunResult,
    SpyReporter,
    SpySink,
    assert_json_data_equal,
    read_csv_rows,
)


def _write_yaml(
    directory: Path,
    *,
    source: dict[str, str],
    output: dict[str, str],
    steps: list[object],
    mode: str = "skip",
    filename: str = "pipeline.yaml",
) -> Path:
    cfg = directory / filename
    cfg.write_text(
        yaml.safe_dump(
            {
                "source": source,
                "mode": mode,
                "steps": steps,
                "output": output,
            },
            allow_unicode=True,
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    return cfg


class _RejectSecondGroupSink:
    """Specialized sink using D's output_context/prepared_rows to fail group 2 at 0:output."""

    def __init__(self, target: Path, rejected_product: str) -> None:
        self._target = target
        self._rejected_product = rejected_product
        self.written_records: list[Record] = []

    def write_stream(
        self,
        records: Iterator[Record],
        schema: tuple[str, ...] | None,
        context: RunContext,
    ) -> RunSummary:
        del schema
        ctx = output_context(context)

        def _prepare(record: Record) -> Record:
            if record.data.get("product") == self._rejected_product:
                raise DataError(
                    f"Output serialization rejected group {self._rejected_product!r}",
                    reason="output_rejected",
                    origin=record.origin,
                )
            return record

        rows = prepared_rows(records, ctx, _prepare)
        try:
            for row in rows:
                self.written_records.append(row)
        finally:
            rows.close()
            close_iterator(records)
        return ctx.finish_summary(self._target, len(self.written_records))


def test_l09_two_groups_carry_synthetic_identity_not_source_line(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    spy_sink_factory: type[SpySink],
) -> None:
    src_file = tmp_path / "sales.csv"
    src_file.write_text(
        "product,amount\n"
        "A,10\n"
        "A,20\n"
        "B,5\n"
        "B,15\n"
        "B,30\n",
        encoding="utf-8",
        newline="\n",
    )

    out_path = tmp_path / "out.json"
    spy_sink = spy_sink_factory(
        summary_factory=lambda written, ctx: ctx.finish_summary(out_path, written)
    )
    monkeypatch.setattr(SinkFactory, "create", staticmethod(lambda c, p: spy_sink))

    # Step 1: map, Step 2: group, Step 3: aggregate -> synthetic source must be step:3:aggregate.
    cfg = parse_config(
        {
            "source": {"type": "csv", "file": "sales.csv"},
            "mode": "strict",
            "steps": [
                {"map": {"column": "amount", "operation": "to_int"}},
                {"group": {"by": "product"}},
                {
                    "aggregate": {
                        "column": "amount",
                        "operation": "sum",
                        "as": "total",
                    }
                },
            ],
            "output": {"type": "json", "file": "out.json"},
        },
        tmp_path / "pipeline.yaml",
    )

    summary = Runner.execute(cfg)

    assert summary.written == 2
    assert summary.skipped == 0
    assert spy_sink.consumed_items == [
        Record({"product": "A", "total": 30}, Origin("step:3:aggregate", 1)),
        Record({"product": "B", "total": 50}, Origin("step:3:aggregate", 2)),
    ]
    for record in spy_sink.consumed_items:
        assert record.origin is not None
        assert record.origin.source == "step:3:aggregate"
        assert "sales.csv" not in record.origin.source


def test_l09_second_group_error_counts_as_one_skip_in_downstream_and_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Group A has 2 contributing rows (sum=10); Group B has 3 contributing rows (sum=0).
    src_file = tmp_path / "groups.csv"
    src_file.write_text(
        "product,amount\n"
        "A,4\n"
        "A,6\n"
        "B,5\n"
        "B,-2\n"
        "B,-3\n",
        encoding="utf-8",
        newline="\n",
    )

    # 1. Downstream calculate step (step 4) fails on Group B (total == 0 -> /0):
    # must count as EXACTLY 1 skip with synthetic origin step:3:aggregate:2 (not 3 skips).
    calc_reporter = SpyReporter()
    out_calc = tmp_path / "after_calc.json"
    cfg_calc = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "groups.csv"},
        output={"type": "json", "file": out_calc.name},
        mode="skip",
        filename="calc_pipeline.yaml",
        steps=[
            {"map": {"column": "amount", "operation": "to_int"}},
            {"group": {"by": "product"}},
            {"aggregate": {"column": "amount", "operation": "sum", "as": "total"}},
            {"calculate": {"column": "inv", "expression": "100 / total"}},
        ],
    )
    summary_calc = Runner.execute(load_config(cfg_calc), reporter=calc_reporter)

    assert summary_calc.written == 1
    assert summary_calc.skipped == 1
    assert summary_calc.by_step == (
        StepSummary(step_index=4, step_name="calculate", skipped=1),
    )
    assert calc_reporter.call_count == 1
    assert calc_reporter.events[0].origin == Origin("step:3:aggregate", 2)
    assert calc_reporter.events[0].reason == "division_by_zero"
    assert_json_data_equal(
        json.loads(out_calc.read_text(encoding="utf-8")),
        [{"product": "A", "total": 10, "inv": 10.0}],
    )

    # 2. Output stage (0:output) rejects Group B:
    # must count as EXACTLY 1 skip at 0:output with synthetic origin step:3:aggregate:2.
    out_reporter = SpyReporter()
    reject_sink = _RejectSecondGroupSink(tmp_path / "out_sink.json", "B")
    monkeypatch.setattr(SinkFactory, "create", staticmethod(lambda c, p: reject_sink))
    cfg_out = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": "groups.csv"},
        output={"type": "json", "file": "out_sink.json"},
        mode="skip",
        filename="out_pipeline.yaml",
        steps=[
            {"map": {"column": "amount", "operation": "to_int"}},
            {"group": {"by": "product"}},
            {"aggregate": {"column": "amount", "operation": "sum", "as": "total"}},
        ],
    )
    summary_out = Runner.execute(load_config(cfg_out), reporter=out_reporter)

    assert summary_out.written == 1
    assert summary_out.skipped == 1
    assert summary_out.by_step == (
        StepSummary(step_index=0, step_name="output", skipped=1),
    )
    assert out_reporter.call_count == 1
    assert out_reporter.events[0].step_index == 0
    assert out_reporter.events[0].step_name == "output"
    assert out_reporter.events[0].origin == Origin("step:3:aggregate", 2)
    assert reject_sink.written_records == [
        Record({"product": "A", "total": 10}, Origin("step:3:aggregate", 1))
    ]


def test_l09_all_rows_skipped_json_csv_static_and_a08_dynamic_jsonl(
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
) -> None:
    csv_all_bad = tmp_path / "all_bad.csv"
    csv_all_bad.write_text(
        "product,amount\nA,bad1\nB,bad2\nC,bad3\n",
        encoding="utf-8",
        newline="\n",
    )
    jsonl_all_bad = tmp_path / "all_bad.jsonl"
    jsonl_all_bad.write_text(
        '{"product": "A", "amount": "bad1"}\n'
        '{"product": "B", "amount": "bad2"}\n',
        encoding="utf-8",
        newline="\n",
    )

    # 1. All rows skipped -> JSON output is exact [], CLI exit 0 with warnings.
    cfg_json = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": csv_all_bad.name},
        output={"type": "json", "file": "empty.json"},
        steps=[{"map": {"column": "amount", "operation": "to_int"}}],
        mode="skip",
        filename="p_json.yaml",
    )
    res_json = run_cli([cfg_json], cwd=tmp_path)
    assert res_json.returncode == 0
    assert f"OK output={(tmp_path / 'empty.json').resolve()} written=0 skipped=3" in res_json.stdout
    assert "SKIPPED total=3 by_step=1:map:3" in res_json.stderr
    assert (tmp_path / "empty.json").read_text(encoding="utf-8") == "[]"

    # 2. All rows skipped -> CSV output keeps known header, CLI exit 0 with warnings.
    cfg_csv = _write_yaml(
        tmp_path,
        source={"type": "csv", "file": csv_all_bad.name},
        output={"type": "csv", "file": "empty_known.csv"},
        steps=[{"map": {"column": "amount", "operation": "to_int"}}],
        mode="skip",
        filename="p_csv.yaml",
    )
    res_csv = run_cli([cfg_csv], cwd=tmp_path)
    assert res_csv.returncode == 0
    assert "written=0 skipped=3" in res_csv.stdout
    assert "SKIPPED total=3 by_step=1:map:3" in res_csv.stderr
    assert read_csv_rows(tmp_path / "empty_known.csv") == [["product", "amount"]]

    # 3. All JSONL rows skipped before group+aggregate -> CSV still has static aggregate schema.
    cfg_agg_csv = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": jsonl_all_bad.name},
        output={"type": "csv", "file": "empty_agg.csv"},
        steps=[
            {"map": {"column": "amount", "operation": "to_int"}},
            {"group": {"by": "product"}},
            {"aggregate": {"column": "amount", "operation": "sum", "as": "total"}},
        ],
        mode="skip",
        filename="p_agg_csv.yaml",
    )
    res_agg = run_cli([cfg_agg_csv], cwd=tmp_path)
    assert res_agg.returncode == 0
    assert "written=0 skipped=2" in res_agg.stdout
    assert "SKIPPED total=2 by_step=1:map:2" in res_agg.stderr
    assert read_csv_rows(tmp_path / "empty_agg.csv") == [["product", "total"]]

    # 4. All JSONL rows skipped -> CSV WITHOUT static schema fails with A08 OutputError, exit 1, no file.
    cfg_dyn_csv = _write_yaml(
        tmp_path,
        source={"type": "jsonl", "file": jsonl_all_bad.name},
        output={"type": "csv", "file": "must_not_exist.csv"},
        steps=[{"map": {"column": "amount", "operation": "to_int"}}],
        mode="skip",
        filename="p_dyn_csv.yaml",
    )
    res_dyn = run_cli([cfg_dyn_csv], cwd=tmp_path)
    assert res_dyn.returncode == 1
    assert res_dyn.stdout == ""
    assert "ERROR OutputError:" in res_dyn.stderr
    assert "Traceback" not in res_dyn.stderr
    assert not (tmp_path / "must_not_exist.csv").exists()

    with pytest.raises(OutputError):
        Runner.execute(load_config(cfg_dyn_csv))
