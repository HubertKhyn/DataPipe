"""Integration proofs for L06 (exact skip->limit trace) and L08 (DataError boundaries) (A5.2, A5.3)."""

from __future__ import annotations

from collections.abc import Callable
import json
from pathlib import Path
from typing import TextIO
import pytest
import yaml

from datapipe.config import load_config, parse_config
from datapipe.errors import DataError
from datapipe.execution import Execution, Runner, SourceFactory
from datapipe.model import Origin, Record
from datapipe.plan import PlanBuilder, create_builtin_registry
from datapipe.runtime import RunContext, StepSummary
from datapipe.sources import CsvSource, JsonlSource
from tests.harness import (
    CliRunResult,
    FakeSource,
    RaiseOnNext,
    SpyReporter,
    assert_json_data_equal,
)


class _LoggingTextHandle:
    """Wrap a real TextIO file handle to log every physical line actually read."""

    def __init__(self, inner: TextIO, log: list[str]) -> None:
        self._inner = inner
        self._log = log

    def __iter__(self) -> _LoggingTextHandle:
        return self

    def __next__(self) -> str:
        line = next(self._inner)
        self._log.append(line.rstrip("\r\n"))
        return line

    def readline(self, size: int = -1) -> str:
        line = self._inner.readline(size)
        if line != "":
            self._log.append(line.rstrip("\r\n"))
        return line

    def close(self) -> None:
        self._inner.close()

    @property
    def closed(self) -> bool:
        return self._inner.closed

    def __enter__(self) -> _LoggingTextHandle:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


class _LineSpyCsvSource(CsvSource):
    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.pulled_raw_lines: list[str] = []
        self.opened_handles: list[TextIO] = []

    def _open_utf8(self) -> TextIO:
        raw = super()._open_utf8()
        self.opened_handles.append(raw)
        return _LoggingTextHandle(raw, self.pulled_raw_lines)  # type: ignore[return-value]


class _LineSpyJsonlSource(JsonlSource):
    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.pulled_raw_lines: list[str] = []
        self.opened_handles: list[TextIO] = []

    def _open_utf8(self) -> TextIO:
        raw = super()._open_utf8()
        self.opened_handles.append(raw)
        return _LoggingTextHandle(raw, self.pulled_raw_lines)  # type: ignore[return-value]


L06_STEPS: list[object] = [
    {"map": {"column": "age", "operation": "to_int"}},
    {"filter": {"column": "age", "operator": "ge", "value": 18}},
    {"calculate": {"column": "score", "expression": "age + 0"}},
    {"select": {"columns": ["age", "score"]}},
    {"limit": {"count": 2}},
]


def _write_l06_scenario(
    directory: Path,
    *,
    source_type: str,
    mode: str,
) -> tuple[Path, Path, Path]:
    if source_type == "csv":
        src_path = directory / "ages.csv"
        src_path.write_text(
            "age\n"
            "18\n"
            "19,extra_column\n"
            "bad\n"
            "25\n"
            "26\n",
            encoding="utf-8",
            newline="\n",
        )
    else:
        src_path = directory / "ages.jsonl"
        src_path.write_text(
            '{"age": "18"}\n'
            '{"age": malformed_json\n'
            '{"age": "bad"}\n'
            '{"age": "25"}\n'
            '{"age": "26"}\n',
            encoding="utf-8",
            newline="\n",
        )

    out_path = directory / "result.json"
    cfg_path = directory / "pipeline.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "source": {"type": source_type, "file": src_path.name},
                "mode": mode,
                "steps": L06_STEPS,
                "output": {"type": "json", "file": out_path.name},
            },
            allow_unicode=True,
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    return cfg_path, src_path, out_path


# --- A5.2 L06: exact skip -> limit trace ---------------------------------------


@pytest.mark.parametrize("source_type", ["csv", "jsonl"])
def test_l06_skip_to_limit_exact_pull_trace_and_no_duplicate_skips(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    spy_reporter: SpyReporter,
    source_type: str,
) -> None:
    cfg_path, src_path, out_path = _write_l06_scenario(
        tmp_path, source_type=source_type, mode="skip"
    )
    spy_source = (
        _LineSpyCsvSource(src_path)
        if source_type == "csv"
        else _LineSpyJsonlSource(src_path)
    )
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda c, p: spy_source))

    summary = Runner.execute(load_config(cfg_path), reporter=spy_reporter)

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
    assert_json_data_equal(
        json.loads(out_path.read_text(encoding="utf-8")),
        [
            {"age": 18, "score": 18},
            {"age": 25, "score": 25},
        ],
    )

    if source_type == "csv":
        # Static select means header() is not called separately; data stream reads header + 4 rows, NEVER "26".
        assert spy_source.pulled_raw_lines == [
            "age",
            "18",
            "19,extra_column",
            "bad",
            "25",
        ]
    else:
        assert spy_source.pulled_raw_lines == [
            '{"age": "18"}',
            '{"age": malformed_json',
            '{"age": "bad"}',
            '{"age": "25"}',
        ]
    assert spy_source.opened_handles
    assert all(handle.closed for handle in spy_source.opened_handles)


@pytest.mark.parametrize("source_type", ["csv", "jsonl"])
def test_l06_strict_mode_fails_with_exit_1_no_target_and_closed_source(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    run_cli: Callable[..., CliRunResult],
    source_type: str,
) -> None:
    cfg_path, src_path, out_path = _write_l06_scenario(
        tmp_path, source_type=source_type, mode="strict"
    )

    # 1. Process-level strict proof via real python -m datapipe CLI.
    cli_result = run_cli([cfg_path], cwd=tmp_path)
    assert cli_result.returncode == 1
    assert cli_result.stdout == ""
    assert cli_result.stderr.startswith("ERROR DataError:")
    assert "Traceback" not in cli_result.stderr
    assert not out_path.exists()

    # 2. In-process proof confirming the real file handle closes cleanly on strict DataError.
    spy_source = (
        _LineSpyCsvSource(src_path)
        if source_type == "csv"
        else _LineSpyJsonlSource(src_path)
    )
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda c, p: spy_source))
    with pytest.raises(DataError):
        Runner.execute(load_config(cfg_path))
    assert spy_source.opened_handles
    assert all(handle.closed for handle in spy_source.opened_handles)
    assert not out_path.exists()


# --- A5.3 L08 Case 1: Real C2 CSV and C3 JSONL local raw errors ----------------


@pytest.mark.parametrize("source_type", ["csv", "jsonl"])
def test_l08_case1_real_sources_handle_own_raw_row_error_locally(
    tmp_path: Path,
    spy_reporter: SpyReporter,
    source_type: str,
) -> None:
    if source_type == "csv":
        data_file = tmp_path / "rows.csv"
        data_file.write_text(
            "name,age\n"
            "Ada,30\n"
            "Broken,40,unexpected\n"
            "Linus,50\n",
            encoding="utf-8",
            newline="\n",
        )
    else:
        data_file = tmp_path / "rows.jsonl"
        data_file.write_text(
            '{"name": "Ada", "age": "30"}\n'
            '{"name": "Broken", invalid}\n'
            '{"name": "Linus", "age": "50"}\n',
            encoding="utf-8",
            newline="\n",
        )

    out_skip = tmp_path / "skip_out.json"
    cfg_skip = parse_config(
        {
            "source": {"type": source_type, "file": data_file.name},
            "mode": "skip",
            "steps": [{"map": {"column": "age", "operation": "to_int"}}],
            "output": {"type": "json", "file": out_skip.name},
        },
        tmp_path / "pipeline.yaml",
    )
    summary = Runner.execute(cfg_skip, reporter=spy_reporter)

    assert summary.written == 2
    assert summary.skipped == 1
    assert summary.by_step == (StepSummary(step_index=0, step_name="input", skipped=1),)
    assert spy_reporter.call_count == 1
    assert spy_reporter.events[0].step_index == 0
    assert spy_reporter.events[0].step_name == "input"
    assert_json_data_equal(
        json.loads(out_skip.read_text(encoding="utf-8")),
        [
            {"name": "Ada", "age": 30},
            {"name": "Linus", "age": 50},
        ],
    )

    out_strict = tmp_path / "strict_out.json"
    cfg_strict = parse_config(
        {
            "source": {"type": source_type, "file": data_file.name},
            "mode": "strict",
            "steps": [{"map": {"column": "age", "operation": "to_int"}}],
            "output": {"type": "json", "file": out_strict.name},
        },
        tmp_path / "pipeline.yaml",
    )
    strict_reporter = SpyReporter()
    with pytest.raises(DataError):
        Runner.execute(cfg_strict, reporter=strict_reporter)
    assert strict_reporter.call_count == 0
    assert not out_strict.exists()


# --- A5.3 L08 Case 2: Unhandled upstream DataError from next(source) -----------


@pytest.mark.parametrize(
    ("case_name", "steps"),
    [
        ("map", [{"map": {"column": "amount", "operation": "to_int"}}]),
        (
            "sort",
            [
                {"map": {"column": "amount", "operation": "to_int"}},
                {"sort": {"by": ["amount"], "direction": "asc"}},
            ],
        ),
        (
            "group_aggregate",
            [
                {"map": {"column": "amount", "operation": "to_int"}},
                {"group": {"by": "group"}},
                {
                    "aggregate": {
                        "column": "amount",
                        "operation": "sum",
                        "as": "total",
                    }
                },
            ],
        ),
    ],
)
def test_l08_case2_unhandled_upstream_data_error_propagates_without_local_skip(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fake_source_factory: type[FakeSource[Record]],
    spy_reporter: SpyReporter,
    case_name: str,
    steps: list[object],
) -> None:
    del case_name
    upstream_error = DataError(
        "unhandled upstream failure",
        reason="upstream_boom",
        origin=Origin("fake.csv", 3),
    )
    source = fake_source_factory(
        [
            Record({"group": "A", "amount": "10"}, Origin("fake.csv", 2)),
            RaiseOnNext(upstream_error),
            Record({"group": "A", "amount": "20"}, Origin("fake.csv", 4)),
        ],
        schema=("group", "amount"),
    )
    monkeypatch.setattr(SourceFactory, "create", staticmethod(lambda c, p: source))

    out_path = tmp_path / "out.json"
    cfg = parse_config(
        {
            "source": {"type": "csv", "file": "fake.csv"},
            "mode": "skip",
            "steps": steps,
            "output": {"type": "json", "file": out_path.name},
        },
        tmp_path / "pipeline.yaml",
    )

    with pytest.raises(DataError) as exc_info:
        Runner.execute(cfg, reporter=spy_reporter)

    assert exc_info.value is upstream_error
    assert spy_reporter.call_count == 0
    assert source.data_next_count == 2
    assert source.exhausted is False
    assert source.closed is True
    assert not out_path.exists()


# --- A5.3 L08 Case 3: Consumer exception thrown directly into yield ------------


@pytest.mark.parametrize(
    ("steps", "expected_pulls_before_throw"),
    [
        ([{"map": {"column": "amount", "operation": "to_int"}}], 1),
        (
            [
                {"map": {"column": "amount", "operation": "to_int"}},
                {"calculate": {"column": "doubled", "expression": "amount * 2"}},
            ],
            1,
        ),
        (
            [
                {"map": {"column": "amount", "operation": "to_int"}},
                {"sort": {"by": ["amount"], "direction": "asc"}},
            ],
            3,
        ),
        (
            [
                {"map": {"column": "amount", "operation": "to_int"}},
                {"group": {"by": "group"}},
                {
                    "aggregate": {
                        "column": "amount",
                        "operation": "sum",
                        "as": "total",
                    }
                },
            ],
            3,
        ),
    ],
)
@pytest.mark.parametrize(
    "thrown_exc",
    [
        DataError("consumer data failure", reason="downstream_boom"),
        RuntimeError("consumer runtime failure"),
    ],
)
def test_l08_case3_consumer_throw_into_yield_propagates_without_skip(
    fake_source_factory: type[FakeSource[Record]],
    spy_reporter: SpyReporter,
    steps: list[object],
    expected_pulls_before_throw: int,
    thrown_exc: Exception,
) -> None:
    source = fake_source_factory(
        [
            Record({"group": "A", "amount": "10"}, Origin("fake.csv", 2)),
            Record({"group": "B", "amount": "20"}, Origin("fake.csv", 3)),
        ],
        schema=("group", "amount"),
    )
    plan = PlanBuilder().build(steps, create_builtin_registry())
    execution = Execution(source, plan)
    ctx = RunContext.create("skip", reporter=spy_reporter)
    stream = execution.records(ctx)

    first = next(stream)
    assert first is not None
    assert source.data_next_count == expected_pulls_before_throw

    with pytest.raises(type(thrown_exc)) as exc_info:
        stream.throw(thrown_exc)  # type: ignore[attr-defined]

    assert exc_info.value is thrown_exc
    execution.close()
    assert spy_reporter.call_count == 0
    assert source.data_next_count == expected_pulls_before_throw
    assert source.closed is True
    assert ctx.finish_summary(Path("out.json"), written=0).skipped == 0
