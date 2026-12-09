"""Integration tests for the reference ``logs`` scenario (C4 / A02)."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

import pytest
import yaml

from datapipe.cli import main as cli_main
from datapipe.config import load_config
from datapipe.execution import Runner
from tests.harness import SpyReporter, assert_json_matches_expected


def test_logs_scenario_runner_produces_exact_golden_json(
    scenario_copy: Callable[[str], Path],
    examples_dir: Path,
    spy_reporter: SpyReporter,
) -> None:
    logs_dir = scenario_copy("logs")
    config_path = logs_dir / "pipeline.yaml"
    expected_path = logs_dir / "expected.json"
    output_path = logs_dir / "result.json"

    summary = Runner.execute(load_config(config_path), reporter=spy_reporter)

    assert summary.output == output_path.resolve()
    assert summary.written == 2
    assert summary.skipped == 0
    assert summary.by_step == ()
    assert dict(summary.by_reason) == {}
    assert spy_reporter.call_count == 0

    assert output_path.is_file()
    assert_json_matches_expected(output_path, expected_path)

    actual = json.loads(output_path.read_text(encoding="utf-8"))
    assert actual == [
        {"service": "api", "count": 2},
        {"service": "worker", "count": 2},
    ]
    assert [row["service"] for row in actual] == ["api", "worker"]
    assert all(type(row["count"]) is int for row in actual)

    # Golden examples directory remains untouched.
    assert not (examples_dir / "logs" / "result.json").exists()


def test_logs_scenario_cli_from_foreign_cwd(
    scenario_copy: Callable[[str], Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    logs_dir = scenario_copy("logs")
    config_path = logs_dir / "pipeline.yaml"
    expected_path = logs_dir / "expected.json"
    output_path = logs_dir / "result.json"

    foreign_cwd = tmp_path / "elsewhere"
    foreign_cwd.mkdir()
    monkeypatch.chdir(foreign_cwd)

    exit_code = cli_main([str(config_path)])
    captured = capsys.readouterr()

    assert exit_code == 0
    assert captured.err == ""
    assert captured.out.splitlines() == [
        f"OK output={output_path.resolve()} written=2 skipped=0"
    ]
    assert_json_matches_expected(output_path, expected_path)


def test_logs_with_no_matching_rows_writes_empty_json_array(
    scenario_copy: Callable[[str], Path],
) -> None:
    logs_dir = scenario_copy("logs")
    output_path = logs_dir / "result.json"
    no_match_config = logs_dir / "pipeline_empty.yaml"
    no_match_config.write_text(
        yaml.safe_dump(
            {
                "source": {"type": "csv", "file": "logs.csv"},
                "mode": "strict",
                "steps": [
                    {
                        "filter": {
                            "column": "level",
                            "operator": "eq",
                            "value": "FATAL",
                        }
                    },
                    {"group": {"by": "service"}},
                    {"aggregate": {"operation": "count", "as": "count"}},
                ],
                "output": {"type": "json", "file": "result.json"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    summary = Runner.execute(load_config(no_match_config))

    assert summary.written == 0
    assert summary.skipped == 0
    assert output_path.read_text(encoding="utf-8").strip() == "[]"
