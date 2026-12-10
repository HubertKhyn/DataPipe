"""Subprocess CLI acceptance tests for A01/A02, A09, E13, R01, and R02 (C5)."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

import pytest
import yaml

from datapipe.config import load_config
from datapipe.errors import PlanError
from datapipe.execution import Runner
from tests.harness import (
    CliRunResult,
    assert_json_data_equal,
    assert_json_matches_expected,
    normalize_report_text,
    read_csv_rows,
)


def _write_yaml(path: Path, payload: dict[str, object]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        yaml.safe_dump(payload, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return path


def test_a01_sales_subprocess_from_foreign_cwd(
    scenario_copy: Callable[[str], Path],
    examples_dir: Path,
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
) -> None:
    sales_dir = scenario_copy("sales")
    config_path = sales_dir / "pipeline.yaml"
    output_path = sales_dir / "result.json"
    expected_path = sales_dir / "expected.json"

    foreign_cwd = tmp_path / "foreign_cwd"
    foreign_cwd.mkdir()

    result = run_cli([config_path], cwd=foreign_cwd)

    assert result.returncode == 0
    assert result.stderr == ""
    assert result.stdout_lines == [
        f"OK output={output_path.resolve()} written=2 skipped=0"
    ]
    assert_json_matches_expected(output_path, expected_path)

    parsed = json.loads(output_path.read_text(encoding="utf-8"))
    assert all(type(row["total"]) is int for row in parsed)
    assert not (examples_dir / "sales" / "result.json").exists()


def test_a02_logs_subprocess_from_foreign_cwd(
    scenario_copy: Callable[[str], Path],
    examples_dir: Path,
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
) -> None:
    logs_dir = scenario_copy("logs")
    config_path = logs_dir / "pipeline.yaml"
    output_path = logs_dir / "result.json"
    expected_path = logs_dir / "expected.json"

    foreign_cwd = tmp_path / "foreign_cwd"
    foreign_cwd.mkdir()

    result = run_cli([config_path], cwd=foreign_cwd)

    assert result.returncode == 0
    assert result.stderr == ""
    assert result.stdout_lines == [
        f"OK output={output_path.resolve()} written=2 skipped=0"
    ]
    assert_json_matches_expected(output_path, expected_path)

    parsed = json.loads(output_path.read_text(encoding="utf-8"))
    assert all(type(row["count"]) is int for row in parsed)
    assert not (examples_dir / "logs" / "result.json").exists()


def test_a09_relative_source_output_and_plugins_dir_from_foreign_cwd(
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
) -> None:
    project = tmp_path / "project"
    configs_dir = project / "configs"
    inputs_dir = project / "inputs"
    plugins_dir = project / "custom_plugins"
    out_dir = project / "out"
    unrelated_cwd = tmp_path / "unrelated_cwd"

    for directory in (configs_dir, inputs_dir, plugins_dir, out_dir, unrelated_cwd):
        directory.mkdir(parents=True, exist_ok=True)

    (inputs_dir / "users.jsonl").write_text(
        '{"name":"Petr","email":"  PETR@Example.COM ","age":17}\n'
        '{"name":"John","email":"  John.Doe@Example.COM ","age":25}\n'
        '{"name":"Jana","email":"Jana@EXAMPLE.com","age":31}\n',
        encoding="utf-8",
        newline="\n",
    )

    (plugins_dir / "clean_email.py").write_text(
        "from datapipe.errors import DataError\n"
        "from datapipe.model import Record\n"
        "from datapipe.plugins import register\n\n"
        "@register('clean_email')\n"
        "def clean_email(record: Record, *, column: str) -> Record:\n"
        "    if column not in record.data:\n"
        "        raise DataError(f'missing {column}', reason='missing_column', origin=record.origin)\n"
        "    val = record.data[column]\n"
        "    if not isinstance(val, str):\n"
        "        raise DataError('not str', reason='invalid_type', origin=record.origin)\n"
        "    updated = dict(record.data)\n"
        "    updated[column] = val.strip().lower()\n"
        "    return record.with_data(updated)\n",
        encoding="utf-8",
        newline="\n",
    )

    config_path = _write_yaml(
        configs_dir / "pipeline.yaml",
        {
            "source": {"type": "jsonl", "file": "../inputs/users.jsonl"},
            "mode": "strict",
            "plugins_dir": "../custom_plugins",
            "steps": [
                {"filter": {"column": "age", "operator": "ge", "value": 18}},
                {"select": {"columns": ["name", "email"]}},
                {"clean_email": {"column": "email"}},
            ],
            "output": {"type": "csv", "file": "../out/result.csv"},
        },
    )

    result = run_cli([config_path], cwd=unrelated_cwd)
    expected_output = (out_dir / "result.csv").resolve()

    assert result.returncode == 0
    assert result.stderr == ""
    assert result.stdout_lines == [
        f"OK output={expected_output} written=2 skipped=0"
    ]
    assert expected_output.is_file()
    assert not (unrelated_cwd / "result.csv").exists()
    assert read_csv_rows(expected_output) == [
        ["name", "email"],
        ["John", "john.doe@example.com"],
        ["Jana", "jana@example.com"],
    ]


def test_e13_exit_codes_0_skip_1_expected_error_and_2_argparse(
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
) -> None:
    # Exit code 0 with mode: skip -> stdout OK + stderr SKIP and SKIPPED summary.
    skip_dir = tmp_path / "skip_case"
    skip_dir.mkdir()
    (skip_dir / "data.csv").write_text(
        "id,val\n1,10\n2,bad_int\n3,30\n",
        encoding="utf-8",
        newline="\n",
    )
    skip_cfg = _write_yaml(
        skip_dir / "pipeline.yaml",
        {
            "source": {"type": "csv", "file": "data.csv"},
            "mode": "skip",
            "steps": [{"map": {"column": "val", "operation": "to_int"}}],
            "output": {"type": "json", "file": "out.json"},
        },
    )
    skip_res = run_cli([skip_cfg], cwd=tmp_path)
    assert skip_res.returncode == 0
    assert skip_res.stdout_lines == [
        f"OK output={(skip_dir / 'out.json').resolve()} written=2 skipped=1"
    ]
    assert len(skip_res.stderr_lines) == 2
    assert skip_res.stderr_lines[0].startswith("SKIP step=1:map at=")
    assert "reason=" in skip_res.stderr_lines[0]
    assert skip_res.stderr_lines[1] == "SKIPPED total=1 by_step=1:map:1"
    assert_json_data_equal(
        json.loads((skip_dir / "out.json").read_text(encoding="utf-8")),
        [{"id": "1", "val": 10}, {"id": "3", "val": 30}],
    )

    # Exit code 1 for missing YAML config -> ERROR on stderr, no traceback.
    missing_cfg = tmp_path / "nonexistent.yaml"
    err_res = run_cli([missing_cfg], cwd=tmp_path)
    assert err_res.returncode == 1
    assert err_res.stdout == ""
    assert err_res.stderr.startswith("ERROR ConfigError:")
    assert "Traceback" not in err_res.stderr

    # Exit code 2 for argparse syntax errors (missing arg, unknown flag, extra arg).
    for bad_args in ([], ["--verbose", str(skip_cfg)], [str(skip_cfg), "extra"]):
        usage_res = run_cli(bad_args, cwd=tmp_path)
        assert usage_res.returncode == 2
        assert usage_res.stdout == ""
        assert "usage:" in usage_res.stderr.lower()


def test_r01_determinism_across_pythonhashseed_and_repeated_runs(
    scenario_copy: Callable[[str], Path],
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
) -> None:
    baseline_sales = json.loads(
        (scenario_copy("sales") / "expected.json").read_text(encoding="utf-8")
    )

    # Explicit PYTHONHASHSEED values.
    normalized_stdouts: list[str] = []
    for seed in ("0", "1", "42", "987654"):
        run_root = tmp_path / f"seed_{seed}"
        run_root.mkdir()
        sales_copy = run_root / "sales"
        sales_copy.mkdir()
        # Copy files from tmp_path/sales created by scenario_copy above.
        for name in ("pipeline.yaml", "sales.csv"):
            (sales_copy / name).write_bytes((tmp_path / "sales" / name).read_bytes())

        res = run_cli(
            [sales_copy / "pipeline.yaml"],
            cwd=run_root,
            env={"PYTHONHASHSEED": seed},
        )
        assert res.returncode == 0
        assert res.stderr == ""
        output_data = json.loads(
            (sales_copy / "result.json").read_text(encoding="utf-8")
        )
        assert_json_data_equal(output_data, baseline_sales)
        normalized_stdouts.append(normalize_report_text(res.stdout, tmp_root=sales_copy))

    assert len(set(normalized_stdouts)) == 1

    # 10 repeated standard runs produce identical results and ordering.
    repeat_dir = tmp_path / "repeat_runs"
    repeat_dir.mkdir()
    for name in ("pipeline.yaml", "sales.csv"):
        (repeat_dir / name).write_bytes((tmp_path / "sales" / name).read_bytes())

    for _ in range(10):
        res = run_cli([repeat_dir / "pipeline.yaml"], cwd=tmp_path)
        assert res.returncode == 0
        assert res.stderr == ""
        actual = json.loads((repeat_dir / "result.json").read_text(encoding="utf-8"))
        assert_json_data_equal(actual, baseline_sales)


def test_r02_isolated_runner_executions_do_not_leak_plugins_or_skip_stats(
    tmp_path: Path,
) -> None:
    run1_dir = tmp_path / "run1"
    run2_dir = tmp_path / "run2"
    plugins_dir = run1_dir / "plugins"
    plugins_dir.mkdir(parents=True)
    run2_dir.mkdir()

    (plugins_dir / "tag_only_run1.py").write_text(
        "from datapipe.model import Record\n"
        "from datapipe.plugins import register\n\n"
        "@register('only_in_run_1')\n"
        "def only_in_run_1(record: Record) -> Record:\n"
        "    updated = dict(record.data)\n"
        "    updated['tag'] = 'r1'\n"
        "    return record.with_data(updated)\n",
        encoding="utf-8",
        newline="\n",
    )

    (run1_dir / "in1.csv").write_text(
        "x\n1\nnot_an_int\n",
        encoding="utf-8",
        newline="\n",
    )
    cfg1 = _write_yaml(
        run1_dir / "pipeline.yaml",
        {
            "source": {"type": "csv", "file": "in1.csv"},
            "mode": "skip",
            "plugins_dir": "plugins",
            "steps": [
                {"map": {"column": "x", "operation": "to_int"}},
                {"only_in_run_1": {}},
            ],
            "output": {"type": "json", "file": "out1.json"},
        },
    )

    summary1 = Runner.execute(load_config(cfg1))
    assert summary1.written == 1
    assert summary1.skipped == 1

    # Run 2 in the same process without plugins_dir must NOT see 'only_in_run_1'.
    (run2_dir / "in2.csv").write_text("x\n5\n", encoding="utf-8", newline="\n")
    cfg2_leak = _write_yaml(
        run2_dir / "leak.yaml",
        {
            "source": {"type": "csv", "file": "in2.csv"},
            "mode": "strict",
            "steps": [{"only_in_run_1": {}}],
            "output": {"type": "json", "file": "out_leak.json"},
        },
    )
    with pytest.raises(PlanError, match="only_in_run_1"):
        Runner.execute(load_config(cfg2_leak))
    assert not (run2_dir / "out_leak.json").exists()

    # Run 2 clean execution must have zero skips (no shared counter leakage from Run 1).
    cfg2_clean = _write_yaml(
        run2_dir / "clean.yaml",
        {
            "source": {"type": "csv", "file": "in2.csv"},
            "mode": "skip",
            "steps": [{"map": {"column": "x", "operation": "to_int"}}],
            "output": {"type": "json", "file": "out2.json"},
        },
    )
    summary2 = Runner.execute(load_config(cfg2_clean))
    assert summary2.written == 1
    assert summary2.skipped == 0
    assert summary2.by_step == ()
    assert dict(summary2.by_reason) == {}
