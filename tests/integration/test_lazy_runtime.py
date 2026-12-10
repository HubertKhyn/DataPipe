"""Integration proofs for L03: deterministic resource closing across all 4 endings (A5.1)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import TextIO
import pytest
import yaml

from datapipe.config import load_config, parse_config
from datapipe.errors import DataError, OutputError
from datapipe.execution import Execution, Runner, SinkFactory, SourceFactory
from datapipe.model import Origin, Record
from datapipe.plan import PlanBuilder, create_builtin_registry
from datapipe.runtime import RunContext, RunSummary
from datapipe.sinks.atomic import TEMP_SUFFIX
from datapipe.sources import CsvSource, JsonlSource
from tests.harness import FakeSource


def _write_cfg(
    directory: Path,
    *,
    source_type: str,
    source_file: str,
    output_type: str,
    output_file: str,
    steps: list[object],
    mode: str = "strict",
) -> Path:
    cfg = directory / "pipeline.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "source": {"type": source_type, "file": source_file},
                "mode": mode,
                "steps": steps,
                "output": {"type": output_type, "file": output_file},
            },
            allow_unicode=True,
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    return cfg


class _FailingOutputSink:
    """Sink failing with OutputError after pulling one record from the stream."""

    def __init__(self, *, pull_before_fail: bool = True) -> None:
        self.pull_before_fail = pull_before_fail

    def write_stream(
        self,
        records: Iterator[Record],
        schema: tuple[str, ...] | None,
        context: RunContext,
    ) -> RunSummary:
        del schema, context
        if self.pull_before_fail:
            next(records, None)
        raise OutputError("simulated sink failure")


@pytest.mark.parametrize(
    ("ending", "steps", "expected_exc", "expected_exhausted", "expected_nexts"),
    [
        (
            "eof_success",
            [{"map": {"column": "n", "operation": "to_int"}}],
            None,
            True,
            4,
        ),
        (
            "early_limit",
            [
                {"map": {"column": "n", "operation": "to_int"}},
                {"limit": {"count": 1}},
            ],
            None,
            False,
            1,
        ),
        (
            "data_error",
            [{"map": {"column": "n", "operation": "to_int"}}],
            DataError,
            False,
            2,
        ),
        (
            "sink_output_error",
            [{"map": {"column": "n", "operation": "to_int"}}],
            OutputError,
            False,
            1,
        ),
    ],
)
def test_l03_runner_closes_instrumented_source_for_all_four_endings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fake_source_factory: type[FakeSource[Record]],
    ending: str,
    steps: list[object],
    expected_exc: type[Exception] | None,
    expected_exhausted: bool,
    expected_nexts: int,
) -> None:
    items = [
        Record({"n": "10"}, Origin("in.csv", 2)),
        Record({"n": "bad" if ending == "data_error" else "20"}, Origin("in.csv", 3)),
        Record({"n": "30"}, Origin("in.csv", 4)),
    ]
    source = fake_source_factory(items, schema=("n",))
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda c, p: source))

    if ending == "sink_output_error":
        monkeypatch.setattr(
            SinkFactory,
            "create",
            staticmethod(lambda c, p: _FailingOutputSink(pull_before_fail=True)),
        )

    config = parse_config(
        {
            "source": {"type": "csv", "file": "in.csv"},
            "mode": "strict",
            "steps": steps,
            "output": {"type": "json", "file": "out.json"},
        },
        tmp_path / "pipeline.yaml",
    )

    if expected_exc is None:
        summary = Runner.execute(config)
        assert summary.written == (3 if ending == "eof_success" else 1)
    else:
        with pytest.raises(expected_exc):
            Runner.execute(config)
        assert not (tmp_path / "out.json").exists()

    assert source.open_count == 1
    assert source.data_next_count == expected_nexts
    assert source.exhausted is expected_exhausted
    assert source.closed is True
    assert source.close_count == 1
    assert list(tmp_path.rglob(f"*{TEMP_SUFFIX}")) == []


class _HandleTrackingCsvSource(CsvSource):
    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.opened_handles: list[TextIO] = []

    def _open_utf8(self) -> TextIO:
        handle = super()._open_utf8()
        self.opened_handles.append(handle)
        return handle


class _HandleTrackingJsonlSource(JsonlSource):
    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.opened_handles: list[TextIO] = []

    def _open_utf8(self) -> TextIO:
        handle = super()._open_utf8()
        self.opened_handles.append(handle)
        return handle


@pytest.mark.parametrize("source_type", ["csv", "jsonl"])
@pytest.mark.parametrize(
    "ending",
    ["eof_success", "early_limit", "data_error", "sink_output_error"],
)
def test_l03_real_file_handles_close_across_four_endings_and_repeated_runs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_type: str,
    ending: str,
) -> None:
    if source_type == "csv":
        data_file = tmp_path / "data.csv"
        second_val = "bad" if ending == "data_error" else "20"
        data_file.write_text(
            f"n\n10\n{second_val}\n30\n",
            encoding="utf-8",
            newline="\n",
        )
    else:
        data_file = tmp_path / "data.jsonl"
        second_line = '{"n": "bad"}' if ending == "data_error" else '{"n": "20"}'
        data_file.write_text(
            f'{{"n": "10"}}\n{second_line}\n{{"n": "30"}}\n',
            encoding="utf-8",
            newline="\n",
        )

    steps: list[object] = [{"map": {"column": "n", "operation": "to_int"}}]
    if ending == "early_limit":
        steps.append({"limit": {"count": 1}})

    cfg = _write_cfg(
        tmp_path,
        source_type=source_type,
        source_file=data_file.name,
        output_type="json",
        output_file="out.json",
        steps=steps,
        mode="strict",
    )

    if ending == "sink_output_error":
        monkeypatch.setattr(
            SinkFactory,
            "create",
            staticmethod(lambda c, p: _FailingOutputSink(pull_before_fail=True)),
        )

    # Run twice to confirm repeated executions never depend on a leaked handle.
    for _ in range(2):
        tracked = (
            _HandleTrackingCsvSource(data_file)
            if source_type == "csv"
            else _HandleTrackingJsonlSource(data_file)
        )
        monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda c, p: tracked))

        if ending in {"eof_success", "early_limit"}:
            summary = Runner.execute(load_config(cfg))
            assert summary.written == (3 if ending == "eof_success" else 1)
        elif ending == "data_error":
            with pytest.raises(DataError):
                Runner.execute(load_config(cfg))
        else:
            with pytest.raises(OutputError):
                Runner.execute(load_config(cfg))

        assert tracked.opened_handles
        assert all(handle.closed for handle in tracked.opened_handles)


def test_l03_execution_close_is_idempotent_before_and_after_iteration(
    fake_source_factory: type[FakeSource[Record]],
) -> None:
    registry = create_builtin_registry()
    plan = PlanBuilder().build(
        [{"map": {"column": "n", "operation": "to_int"}}],
        registry,
    )

    # 1. Close twice after consuming 1 record.
    src_started = fake_source_factory(
        [Record({"n": "1"}, Origin("a.csv", 2)), Record({"n": "2"}, Origin("a.csv", 3))],
        schema=("n",),
    )
    exec_started = Execution(src_started, plan)
    stream = exec_started.records(RunContext.create("strict"))
    assert next(stream) == Record({"n": 1}, Origin("a.csv", 2))
    exec_started.close()
    exec_started.close()
    assert src_started.closed is True
    assert src_started.close_count == 1

    # 2. Close twice when records() was built but never started (0 next calls).
    src_unstarted = fake_source_factory(
        [Record({"n": "1"}, Origin("a.csv", 2))],
        schema=("n",),
    )
    exec_unstarted = Execution(src_unstarted, plan)
    _ = exec_unstarted.records(RunContext.create("strict"))
    exec_unstarted.close()
    exec_unstarted.close()
    assert src_unstarted.open_count == 0
    assert src_unstarted.data_next_count == 0
    assert src_unstarted.closed is True
    assert src_unstarted.close_count == 1
