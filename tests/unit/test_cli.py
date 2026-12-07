"""Unit and subprocess tests for datapipe.cli and python -m datapipe (A3: E01, E13, E14)."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import pytest

from datapipe.cli import main
from datapipe.execution import Runner


def test_cli_help_and_argparse_usage_errors_return_0_and_2(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["--help"]) == 0
    captured = capsys.readouterr()
    assert "datapipe" in captured.out

    assert main([]) == 2
    err_missing = capsys.readouterr().err
    assert "usage:" in err_missing

    assert main(["a.yaml", "extra.yaml"]) == 2
    err_extra = capsys.readouterr().err
    assert "unrecognized arguments" in err_extra


def test_cli_e01_invalid_config_returns_1_without_traceback_or_output(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_file = tmp_path / "out.json"
    cfg_file = tmp_path / "bad.yaml"
    cfg_file.write_text(
        "source:\n  type: csv\n  fil: missing.csv\n"
        "steps: []\n"
        f"output:\n  type: json\n  file: {out_file.name}\n",
        encoding="utf-8",
    )

    code = main([str(cfg_file)])
    captured = capsys.readouterr()

    assert code == 1
    assert captured.out == ""
    assert captured.err.startswith("ERROR ConfigError:")
    assert "source.fil" in captured.err
    assert "Traceback" not in captured.err
    assert not out_file.exists()


def test_cli_success_and_skip_reporting_format_e13(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    src_file = tmp_path / "data.csv"
    src_file.write_text("price\n10\nbad\n20\n", encoding="utf-8")
    out_file = tmp_path / "result.json"
    cfg_file = tmp_path / "pipeline.yaml"
    cfg_file.write_text(
        "\n".join(
            [
                "source:",
                "  type: csv",
                "  file: data.csv",
                "mode: skip",
                "steps:",
                "  - map:",
                "      column: price",
                "      operation: to_int",
                "output:",
                "  type: json",
                "  file: result.json",
            ]
        ),
        encoding="utf-8",
    )

    code = main([str(cfg_file)])
    captured = capsys.readouterr()

    assert code == 0
    assert captured.out.strip() == f"OK output={out_file.resolve()} written=2 skipped=1"
    stderr_lines = captured.err.strip().splitlines()
    assert len(stderr_lines) == 2
    assert stderr_lines[0].startswith("SKIP step=1:map at=")
    assert "reason=" in stderr_lines[0]
    assert stderr_lines[1] == "SKIPPED total=1 by_step=1:map:1"
    assert json.loads(out_file.read_text(encoding="utf-8")) == [
        {"price": 10},
        {"price": 20},
    ]


def test_cli_e14_does_not_swallow_unexpected_internal_exception(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_file = tmp_path / "pipeline.yaml"
    cfg_file.write_text(
        "source:\n  type: csv\n  file: in.csv\n"
        "steps: []\n"
        "output:\n  type: json\n  file: out.json\n",
        encoding="utf-8",
    )

    def _boom(*args: object, **kwargs: object) -> object:
        raise RuntimeError("unexpected internal bug")

    monkeypatch.setattr(Runner, "execute", staticmethod(_boom))

    with pytest.raises(RuntimeError, match="unexpected internal bug"):
        main([str(cfg_file)])


def test_python_m_datapipe_subprocess_from_foreign_cwd(tmp_path: Path) -> None:
    cfg_dir = tmp_path / "cfg"
    cfg_dir.mkdir()
    other_cwd = tmp_path / "foreign_cwd"
    other_cwd.mkdir()

    (cfg_dir / "items.csv").write_text("name,qty\napple,2\n", encoding="utf-8")
    cfg_file = cfg_dir / "pipeline.yaml"
    cfg_file.write_text(
        "source:\n  type: csv\n  file: items.csv\n"
        "steps:\n"
        "  - map:\n      column: qty\n      operation: to_int\n"
        "output:\n  type: json\n  file: out.json\n",
        encoding="utf-8",
    )

    help_proc = subprocess.run(
        [sys.executable, "-m", "datapipe", "--help"],
        cwd=other_cwd,
        capture_output=True,
        text=True,
        check=False,
    )
    assert help_proc.returncode == 0
    assert "datapipe" in help_proc.stdout

    usage_proc = subprocess.run(
        [sys.executable, "-m", "datapipe"],
        cwd=other_cwd,
        capture_output=True,
        text=True,
        check=False,
    )
    assert usage_proc.returncode == 2

    ok_proc = subprocess.run(
        [sys.executable, "-m", "datapipe", str(cfg_file)],
        cwd=other_cwd,
        capture_output=True,
        text=True,
        check=False,
    )
    assert ok_proc.returncode == 0
    assert ok_proc.stderr == ""
    assert f"OK output={(cfg_dir / 'out.json').resolve()} written=1 skipped=0" in ok_proc.stdout
    assert json.loads((cfg_dir / "out.json").read_text(encoding="utf-8")) == [
        {"name": "apple", "qty": 2}
    ]
