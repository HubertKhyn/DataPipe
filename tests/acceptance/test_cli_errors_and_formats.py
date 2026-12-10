"""Subprocess CLI acceptance tests for C6: A05, E06, E09, L07, and E01-E04/E07/E14."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

import pytest
import yaml

from tests.harness import (
    CliRunResult,
    assert_json_data_equal,
    read_csv_rows,
)


def _write_yaml(path: Path, payload: dict[str, object]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        yaml.safe_dump(payload, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return path


def test_a05_csv_to_json_and_jsonl_to_csv_native_types_subprocess(
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
) -> None:
    # CSV -> JSON: non-empty cells stay str (no implicit inference), empty cell -> null.
    csv_dir = tmp_path / "csv_to_json"
    csv_dir.mkdir()
    (csv_dir / "in.csv").write_text(
        "code,amount,flag,empty_val,note\n"
        "001,100,true,,Příliš\n",
        encoding="utf-8",
        newline="\n",
    )
    csv_cfg = _write_yaml(
        csv_dir / "pipeline.yaml",
        {
            "source": {"type": "csv", "file": "in.csv"},
            "mode": "strict",
            "steps": [],
            "output": {"type": "json", "file": "out.json"},
        },
    )
    res_json = run_cli([csv_cfg], cwd=tmp_path)
    assert res_json.returncode == 0
    assert res_json.stderr == ""
    assert res_json.stdout_lines == [
        f"OK output={(csv_dir / 'out.json').resolve()} written=1 skipped=0"
    ]
    actual_json = json.loads((csv_dir / "out.json").read_text(encoding="utf-8"))
    assert_json_data_equal(
        actual_json,
        [
            {
                "code": "001",
                "amount": "100",
                "flag": "true",
                "empty_val": None,
                "note": "Příliš",
            }
        ],
    )

    # JSONL -> CSV: native int/float/bool/null serialized per contract (true/false, "" for None).
    jsonl_dir = tmp_path / "jsonl_to_csv"
    jsonl_dir.mkdir()
    (jsonl_dir / "in.jsonl").write_text(
        '{"i": 1, "f": 2.5, "t": true, "fa": false, "n": null, "s": "ok"}\n',
        encoding="utf-8",
        newline="\n",
    )
    jsonl_cfg = _write_yaml(
        jsonl_dir / "pipeline.yaml",
        {
            "source": {"type": "jsonl", "file": "in.jsonl"},
            "mode": "strict",
            "steps": [],
            "output": {"type": "csv", "file": "out.csv"},
        },
    )
    res_csv = run_cli([jsonl_cfg], cwd=tmp_path)
    assert res_csv.returncode == 0
    assert res_csv.stderr == ""
    assert res_csv.stdout_lines == [
        f"OK output={(jsonl_dir / 'out.csv').resolve()} written=1 skipped=0"
    ]
    assert read_csv_rows(jsonl_dir / "out.csv") == [
        ["i", "f", "t", "fa", "n", "s"],
        ["1", "2.5", "true", "false", "", "ok"],
    ]


def test_e06_csv_bad_length_and_jsonl_bad_line_strict_vs_skip_subprocess(
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
) -> None:
    # --- CSV bad row length ---
    csv_dir = tmp_path / "e06_csv"
    csv_dir.mkdir()
    (csv_dir / "data.csv").write_text(
        "a,b\n1,ok\n2\n3,extra,col\n4,good\n",
        encoding="utf-8",
        newline="\n",
    )
    csv_strict_cfg = _write_yaml(
        csv_dir / "strict.yaml",
        {
            "source": {"type": "csv", "file": "data.csv"},
            "mode": "strict",
            "steps": [],
            "output": {"type": "json", "file": "strict_out.json"},
        },
    )
    res_csv_strict = run_cli([csv_strict_cfg], cwd=tmp_path)
    assert res_csv_strict.returncode == 1
    assert res_csv_strict.stdout == ""
    assert res_csv_strict.stderr.startswith("ERROR DataError:")
    assert "Traceback" not in res_csv_strict.stderr
    assert not (csv_dir / "strict_out.json").exists()

    csv_skip_cfg = _write_yaml(
        csv_dir / "skip.yaml",
        {
            "source": {"type": "csv", "file": "data.csv"},
            "mode": "skip",
            "steps": [],
            "output": {"type": "json", "file": "skip_out.json"},
        },
    )
    res_csv_skip = run_cli([csv_skip_cfg], cwd=tmp_path)
    assert res_csv_skip.returncode == 0
    assert res_csv_skip.stdout_lines == [
        f"OK output={(csv_dir / 'skip_out.json').resolve()} written=2 skipped=2"
    ]
    assert len(res_csv_skip.stderr_lines) == 3
    assert res_csv_skip.stderr_lines[0].startswith("SKIP step=0:input at=")
    assert "reason=bad_length" in res_csv_skip.stderr_lines[0]
    assert res_csv_skip.stderr_lines[1].startswith("SKIP step=0:input at=")
    assert res_csv_skip.stderr_lines[2] == "SKIPPED total=2 by_step=0:input:2"
    assert_json_data_equal(
        json.loads((csv_dir / "skip_out.json").read_text(encoding="utf-8")),
        [{"a": "1", "b": "ok"}, {"a": "4", "b": "good"}],
    )

    # --- JSONL malformed and nested lines ---
    jsonl_dir = tmp_path / "e06_jsonl"
    jsonl_dir.mkdir()
    (jsonl_dir / "data.jsonl").write_text(
        '{"id": 1}\n{not json\n{"id": {"nested": true}}\n{"id": 2}\n',
        encoding="utf-8",
        newline="\n",
    )
    jsonl_strict_cfg = _write_yaml(
        jsonl_dir / "strict.yaml",
        {
            "source": {"type": "jsonl", "file": "data.jsonl"},
            "mode": "strict",
            "steps": [],
            "output": {"type": "json", "file": "strict_out.json"},
        },
    )
    res_jsonl_strict = run_cli([jsonl_strict_cfg], cwd=tmp_path)
    assert res_jsonl_strict.returncode == 1
    assert res_jsonl_strict.stdout == ""
    assert res_jsonl_strict.stderr.startswith("ERROR DataError:")
    assert "Traceback" not in res_jsonl_strict.stderr
    assert not (jsonl_dir / "strict_out.json").exists()

    jsonl_skip_cfg = _write_yaml(
        jsonl_dir / "skip.yaml",
        {
            "source": {"type": "jsonl", "file": "data.jsonl"},
            "mode": "skip",
            "steps": [],
            "output": {"type": "json", "file": "skip_out.json"},
        },
    )
    res_jsonl_skip = run_cli([jsonl_skip_cfg], cwd=tmp_path)
    assert res_jsonl_skip.returncode == 0
    assert res_jsonl_skip.stdout_lines == [
        f"OK output={(jsonl_dir / 'skip_out.json').resolve()} written=2 skipped=2"
    ]
    assert len(res_jsonl_skip.stderr_lines) == 3
    assert res_jsonl_skip.stderr_lines[0].startswith("SKIP step=0:input at=")
    assert res_jsonl_skip.stderr_lines[1].startswith("SKIP step=0:input at=")
    assert res_jsonl_skip.stderr_lines[2] == "SKIPPED total=2 by_step=0:input:2"
    assert_json_data_equal(
        json.loads((jsonl_dir / "skip_out.json").read_text(encoding="utf-8")),
        [{"id": 1}, {"id": 2}],
    )


def test_e09_fatal_missing_input_invalid_utf8_and_unwritable_output_even_in_skip(
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
) -> None:
    # Missing source file in skip mode -> fatal InputError (code 1).
    missing_dir = tmp_path / "missing_src"
    missing_cfg = _write_yaml(
        missing_dir / "pipeline.yaml",
        {
            "source": {"type": "csv", "file": "nope.csv"},
            "mode": "skip",
            "steps": [],
            "output": {"type": "json", "file": "out.json"},
        },
    )
    res_missing = run_cli([missing_cfg], cwd=tmp_path)
    assert res_missing.returncode == 1
    assert res_missing.stdout == ""
    assert res_missing.stderr.startswith("ERROR InputError:")
    assert "Traceback" not in res_missing.stderr
    assert not (missing_dir / "out.json").exists()

    # Invalid UTF-8 in CSV and JSONL in skip mode -> fatal InputError (code 1).
    utf8_dir = tmp_path / "bad_utf8"
    utf8_dir.mkdir()
    (utf8_dir / "bad.csv").write_bytes(b"a,b\n1,\xff\xfe\n")
    (utf8_dir / "bad.jsonl").write_bytes(b'{"a": 1}\n{"a": "\xff\xfe"}\n')
    for src_type, filename in (("csv", "bad.csv"), ("jsonl", "bad.jsonl")):
        cfg = _write_yaml(
            utf8_dir / f"{src_type}.yaml",
            {
                "source": {"type": src_type, "file": filename},
                "mode": "skip",
                "steps": [],
                "output": {"type": "json", "file": f"{src_type}_out.json"},
            },
        )
        res = run_cli([cfg], cwd=tmp_path)
        assert res.returncode == 1
        assert res.stdout == ""
        assert res.stderr.startswith("ERROR InputError:")
        assert "Traceback" not in res.stderr
        assert not (utf8_dir / f"{src_type}_out.json").exists()

    # Unwritable output (non-existent parent directory) in skip mode -> fatal OutputError (code 1).
    out_dir = tmp_path / "unwritable_out"
    out_dir.mkdir()
    (out_dir / "ok.csv").write_text("a\n1\n", encoding="utf-8", newline="\n")
    unwritable_cfg = _write_yaml(
        out_dir / "pipeline.yaml",
        {
            "source": {"type": "csv", "file": "ok.csv"},
            "mode": "skip",
            "steps": [],
            "output": {"type": "json", "file": "no_such_parent/out.json"},
        },
    )
    res_out = run_cli([unwritable_cfg], cwd=tmp_path)
    assert res_out.returncode == 1
    assert res_out.stdout == ""
    assert res_out.stderr.startswith("ERROR OutputError:")
    assert "Traceback" not in res_out.stderr
    assert not (out_dir / "no_such_parent").exists()


def test_l07_skip_bad_rows_into_sort_and_fatal_unclosed_quote_and_utf8(
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
) -> None:
    # JSONL valid -> bad -> valid followed by blocking sort.
    jsonl_dir = tmp_path / "l07_jsonl"
    jsonl_dir.mkdir()
    (jsonl_dir / "data.jsonl").write_text(
        '{"k": 20}\nnot-json\n{"k": 10}\n',
        encoding="utf-8",
        newline="\n",
    )
    jsonl_cfg = _write_yaml(
        jsonl_dir / "pipeline.yaml",
        {
            "source": {"type": "jsonl", "file": "data.jsonl"},
            "mode": "skip",
            "steps": [{"sort": {"by": ["k"], "direction": "asc"}}],
            "output": {"type": "json", "file": "out.json"},
        },
    )
    res_jsonl = run_cli([jsonl_cfg], cwd=tmp_path)
    assert res_jsonl.returncode == 0
    assert res_jsonl.stdout_lines == [
        f"OK output={(jsonl_dir / 'out.json').resolve()} written=2 skipped=1"
    ]
    assert res_jsonl.stderr_lines[-1] == "SKIPPED total=1 by_step=0:input:1"
    assert_json_data_equal(
        json.loads((jsonl_dir / "out.json").read_text(encoding="utf-8")),
        [{"k": 10}, {"k": 20}],
    )

    # CSV valid -> bad length -> valid followed by blocking sort.
    csv_dir = tmp_path / "l07_csv"
    csv_dir.mkdir()
    (csv_dir / "data.csv").write_text(
        "k\n20\n15,extra\n10\n",
        encoding="utf-8",
        newline="\n",
    )
    csv_cfg = _write_yaml(
        csv_dir / "pipeline.yaml",
        {
            "source": {"type": "csv", "file": "data.csv"},
            "mode": "skip",
            "steps": [
                {"map": {"column": "k", "operation": "to_int"}},
                {"sort": {"by": ["k"], "direction": "asc"}},
            ],
            "output": {"type": "json", "file": "out.json"},
        },
    )
    res_csv = run_cli([csv_cfg], cwd=tmp_path)
    assert res_csv.returncode == 0
    assert res_csv.stdout_lines == [
        f"OK output={(csv_dir / 'out.json').resolve()} written=2 skipped=1"
    ]
    assert res_csv.stderr_lines[-1] == "SKIPPED total=1 by_step=0:input:1"
    assert_json_data_equal(
        json.loads((csv_dir / "out.json").read_text(encoding="utf-8")),
        [{"k": 10}, {"k": 20}],
    )

    # Unclosed CSV quote ending in csv.Error at EOF is always fatal even in skip mode.
    quote_dir = tmp_path / "l07_unclosed_quote"
    quote_dir.mkdir()
    (quote_dir / "broken.csv").write_text(
        'a,b\n1,"unclosed\n2,3\n',
        encoding="utf-8",
        newline="\n",
    )
    quote_cfg = _write_yaml(
        quote_dir / "pipeline.yaml",
        {
            "source": {"type": "csv", "file": "broken.csv"},
            "mode": "skip",
            "steps": [],
            "output": {"type": "json", "file": "out.json"},
        },
    )
    res_quote = run_cli([quote_cfg], cwd=tmp_path)
    assert res_quote.returncode == 1
    assert res_quote.stdout == ""
    assert res_quote.stderr.startswith("ERROR InputError:")
    assert "Traceback" not in res_quote.stderr
    assert not (quote_dir / "out.json").exists()


@pytest.mark.parametrize(
    ("name", "yaml_text", "expected_prefix"),
    [
        ("e01_invalid_yaml", "source: [unclosed\n", "ERROR ConfigError:"),
        (
            "e01_unknown_root_key",
            yaml.safe_dump(
                {
                    "source": {"type": "csv", "file": "missing.csv"},
                    "steps": [],
                    "output": {"type": "json", "file": "out.json"},
                    "extra_key": 1,
                }
            ),
            "ERROR ConfigError:",
        ),
        (
            "e02_unknown_step",
            yaml.safe_dump(
                {
                    "source": {"type": "csv", "file": "missing.csv"},
                    "mode": "skip",
                    "steps": [{"nonexistent_op": {}}],
                    "output": {"type": "json", "file": "out.json"},
                }
            ),
            "ERROR PlanError:",
        ),
        (
            "e03_forbidden_expression",
            yaml.safe_dump(
                {
                    "source": {"type": "csv", "file": "missing.csv"},
                    "mode": "skip",
                    "steps": [
                        {
                            "calculate": {
                                "column": "x",
                                "expression": "__import__('os').system('echo nope')",
                            }
                        }
                    ],
                    "output": {"type": "json", "file": "out.json"},
                }
            ),
            "ERROR PlanError:",
        ),
        (
            "e04_aggregate_without_group",
            yaml.safe_dump(
                {
                    "source": {"type": "csv", "file": "missing.csv"},
                    "mode": "skip",
                    "steps": [
                        {"aggregate": {"operation": "count", "as": "count"}}
                    ],
                    "output": {"type": "json", "file": "out.json"},
                }
            ),
            "ERROR PlanError:",
        ),
    ],
)
def test_e01_to_e04_config_and_plan_errors_fail_before_source_open(
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
    name: str,
    yaml_text: str,
    expected_prefix: str,
) -> None:
    case_dir = tmp_path / name
    case_dir.mkdir()
    cfg = case_dir / "pipeline.yaml"
    cfg.write_text(yaml_text, encoding="utf-8")

    res = run_cli([cfg], cwd=tmp_path)
    assert res.returncode == 1
    assert res.stdout == ""
    assert res.stderr.startswith(expected_prefix)
    assert "Traceback" not in res.stderr
    assert not (case_dir / "out.json").exists()


def test_e07_conversion_and_division_by_zero_strict_vs_skip_subprocess(
    tmp_path: Path,
    run_cli: Callable[..., CliRunResult],
) -> None:
    case_dir = tmp_path / "e07"
    case_dir.mkdir()
    (case_dir / "nums.csv").write_text(
        "a,b\n10,2\nabc,2\n10,0\n20,4\n",
        encoding="utf-8",
        newline="\n",
    )
    steps = [
        {"map": {"column": "a", "operation": "to_int"}},
        {"map": {"column": "b", "operation": "to_int"}},
        {"calculate": {"column": "q", "expression": "a / b"}},
    ]

    strict_cfg = _write_yaml(
        case_dir / "strict.yaml",
        {
            "source": {"type": "csv", "file": "nums.csv"},
            "mode": "strict",
            "steps": steps,
            "output": {"type": "json", "file": "strict.json"},
        },
    )
    res_strict = run_cli([strict_cfg], cwd=tmp_path)
    assert res_strict.returncode == 1
    assert res_strict.stdout == ""
    assert res_strict.stderr.startswith("ERROR DataError:")
    assert "Traceback" not in res_strict.stderr
    assert not (case_dir / "strict.json").exists()

    skip_cfg = _write_yaml(
        case_dir / "skip.yaml",
        {
            "source": {"type": "csv", "file": "nums.csv"},
            "mode": "skip",
            "steps": steps,
            "output": {"type": "json", "file": "skip.json"},
        },
    )
    res_skip = run_cli([skip_cfg], cwd=tmp_path)
    assert res_skip.returncode == 0
    assert res_skip.stdout_lines == [
        f"OK output={(case_dir / 'skip.json').resolve()} written=2 skipped=2"
    ]
    assert res_skip.stderr_lines[-1] == "SKIPPED total=2 by_step=1:map:1,3:calculate:1"
    assert_json_data_equal(
        json.loads((case_dir / "skip.json").read_text(encoding="utf-8")),
        [
            {"a": 10, "b": 2, "q": 5.0},
            {"a": 20, "b": 4, "q": 5.0},
        ],
    )
