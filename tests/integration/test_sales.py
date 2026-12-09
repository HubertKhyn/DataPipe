"""Integration tests for the reference ``sales`` scenario (C4 / A01)."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

import pytest
import yaml

from datapipe.cli import main as cli_main
from datapipe.config import load_config
from datapipe.errors import DataError
from datapipe.execution import Runner
from tests.harness import SpyReporter, assert_json_matches_expected


def test_sales_scenario_runner_produces_exact_golden_json(
    scenario_copy: Callable[[str], Path],
    examples_dir: Path,
    spy_reporter: SpyReporter,
) -> None:
    sales_dir = scenario_copy("sales")
    config_path = sales_dir / "pipeline.yaml"
    expected_path = sales_dir / "expected.json"
    output_path = sales_dir / "result.json"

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
        {"product": "A", "total": 600},
        {"product": "B", "total": 600},
    ]
    assert [row["product"] for row in actual] == ["A", "B"]
    assert all(type(row["total"]) is int for row in actual)

    # Golden examples directory remains untouched.
    assert not (examples_dir / "sales" / "result.json").exists()


def test_sales_scenario_cli_from_foreign_cwd(
    scenario_copy: Callable[[str], Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    sales_dir = scenario_copy("sales")
    config_path = sales_dir / "pipeline.yaml"
    expected_path = sales_dir / "expected.json"
    output_path = sales_dir / "result.json"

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


def test_sales_without_explicit_int_conversion_fails_with_data_error(
    scenario_copy: Callable[[str], Path],
) -> None:
    sales_dir = scenario_copy("sales")
    output_path = sales_dir / "result.json"
    no_map_config = sales_dir / "pipeline_no_map.yaml"
    no_map_config.write_text(
        yaml.safe_dump(
            {
                "source": {"type": "csv", "file": "sales.csv"},
                "mode": "strict",
                "steps": [
                    {
                        "filter": {
                            "column": "country",
                            "operator": "eq",
                            "value": "CZ",
                        }
                    },
                    {
                        "calculate": {
                            "column": "total",
                            "expression": "price * quantity",
                        }
                    },
                ],
                "output": {"type": "json", "file": "result.json"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    with pytest.raises(DataError):
        Runner.execute(load_config(no_map_config))

    assert not output_path.exists()
