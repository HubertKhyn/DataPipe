"""Process-level acceptance of sink and plugin boundaries (D6: E10, E11, E12, E15, E16, P02, P03, A08, A10, E08/L09 output side).

Every test runs ``python -m datapipe <config>`` in a fresh process from a foreign
working directory and checks the exit code, stdout/stderr and the files on disk.
A fatal error is never checked by its exit code alone: each such test also proves
that an existing old target is byte-for-byte unchanged and no temporary file is left.

Until C5 provides the shared subprocess harness, the small helpers below start
the CLI with ``src/`` on ``PYTHONPATH``, so the tests also work without
``pip install -e .``.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
import yaml

from datapipe.sinks.atomic import TEMP_SUFFIX
from tests.harness import read_csv_rows

SRC_DIR = Path(__file__).resolve().parents[2] / "src"

PLUGIN_HEADER = """\
from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.plugins import register
"""

# Runs the real CLI ``main`` in a separate process after replacing one OS call,
# so a failing disk or a locked target can be simulated without root rights.
FAULT_DRIVER = '''\
"""Run the DataPipe CLI with one injected output fault: replace | disk_full."""
import os
import sys

from datapipe.cli import main

fault, *argv = sys.argv[1:]
if fault == "replace":
    def failing_replace(src, dst):
        raise PermissionError(13, "injected: target is locked")
    os.replace = failing_replace
elif fault == "disk_full":
    real_fdopen = os.fdopen

    class FullDisk:
        """Text handle that accepts the first write and then reports a full disk."""

        def __init__(self, inner):
            self._inner = inner
            self._writes = 0

        def write(self, text):
            self._writes += 1
            if self._writes > 1:
                raise OSError(28, "injected: No space left on device")
            return self._inner.write(text)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    def fdopen(*args, **kwargs):
        return FullDisk(real_fdopen(*args, **kwargs))

    os.fdopen = fdopen
else:
    raise SystemExit(f"unknown fault {fault!r}")
raise SystemExit(main(argv))
'''

ORDERS_CSV = "order,product,quantity\n1,A,2\n2,B,3\n3,A,5\n"
BAD_ORDERS_CSV = "order,product,quantity\n1,A,2\n2,B,dva\n3,A,5\n"
TO_INT = {"map": {"column": "quantity", "operation": "to_int"}}
OLD = "old content that must survive\n"


# --- helpers ---------------------------------------------------------------------


def cli_env() -> dict[str, str]:
    env = dict(os.environ)
    parts = [str(SRC_DIR), env.get("PYTHONPATH", "")]
    env["PYTHONPATH"] = os.pathsep.join(part for part in parts if part)
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def run_process(args: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, *args],
        cwd=cwd,
        env=cli_env(),
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
        timeout=120,
    )


def datapipe(config: Path, cwd: Path) -> subprocess.CompletedProcess[str]:
    return run_process(["-m", "datapipe", str(config)], cwd)


def datapipe_with_fault(fault: str, config: Path, cwd: Path) -> subprocess.CompletedProcess[str]:
    driver = cwd / "fault_driver.py"
    driver.write_text(FAULT_DRIVER, encoding="utf-8")
    return run_process([str(driver), fault, str(config)], cwd)


def write_pipeline(
    directory: Path,
    *,
    source: dict[str, str],
    output: dict[str, str],
    steps: list[object],
    files: dict[str, str] | None = None,
    mode: str = "strict",
    plugins_dir: str | None = None,
) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    for name, content in (files or {}).items():
        (directory / name).write_text(content, encoding="utf-8")
    config: dict[str, object] = {"source": source, "mode": mode, "steps": steps, "output": output}
    if plugins_dir is not None:
        config["plugins_dir"] = plugins_dir
    path = directory / "pipeline.yaml"
    path.write_text(yaml.safe_dump(config, allow_unicode=True, sort_keys=False), encoding="utf-8")
    return path


def write_plugin(directory: Path, filename: str, body: str) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / filename).write_text(PLUGIN_HEADER + textwrap.dedent(body), encoding="utf-8")


def jsonl(*rows: dict[str, object]) -> str:
    return "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows)


def temp_files(directory: Path) -> list[Path]:
    return list(directory.rglob(f"*{TEMP_SUFFIX}"))


def assert_fatal(
    result: subprocess.CompletedProcess[str], category: str, target: Path, root: Path
) -> None:
    """Exit 1, one ERROR line of the category, no success line, old target intact."""
    assert result.returncode == 1, result.stderr
    assert result.stdout == ""
    assert result.stderr.startswith(f"ERROR {category}: "), result.stderr
    assert "Traceback" not in result.stderr
    assert "SKIP" not in result.stderr
    assert target.read_text(encoding="utf-8") == OLD
    assert temp_files(root) == []


@pytest.fixture
def elsewhere(tmp_path: Path) -> Path:
    """A working directory unrelated to the scenario (paths come from the YAML)."""
    path = tmp_path / "elsewhere"
    path.mkdir()
    return path


@pytest.fixture
def scenario(tmp_path: Path) -> Path:
    return tmp_path / "scenario"


# --- E12: the old target survives every failure, success replaces it fully -------


@pytest.mark.parametrize("output_type", ["csv", "json"])
def test_success_replaces_old_target_completely(
    scenario: Path, elsewhere: Path, output_type: str
) -> None:
    target = scenario / f"result.{output_type}"
    config = write_pipeline(
        scenario,
        source={"type": "csv", "file": "orders.csv"},
        output={"type": output_type, "file": target.name},
        steps=[TO_INT],
        files={"orders.csv": ORDERS_CSV},
    )
    target.write_text(OLD, encoding="utf-8")

    result = datapipe(config, elsewhere)

    assert result.returncode == 0, result.stderr
    assert result.stdout == f"OK output={target.resolve()} written=3 skipped=0\n"
    assert result.stderr == ""
    if output_type == "json":
        assert json.loads(target.read_text(encoding="utf-8")) == [
            {"order": "1", "product": "A", "quantity": 2},
            {"order": "2", "product": "B", "quantity": 3},
            {"order": "3", "product": "A", "quantity": 5},
        ]
    else:
        assert read_csv_rows(target) == [
            ["order", "product", "quantity"],
            ["1", "A", "2"],
            ["2", "B", "3"],
            ["3", "A", "5"],
        ]
    assert temp_files(scenario) == []


@pytest.mark.parametrize("output_type", ["csv", "json"])
def test_data_error_in_strict_keeps_old_target(
    scenario: Path, elsewhere: Path, output_type: str
) -> None:
    target = scenario / f"result.{output_type}"
    config = write_pipeline(
        scenario,
        source={"type": "csv", "file": "orders.csv"},
        output={"type": output_type, "file": target.name},
        steps=[TO_INT],
        files={"orders.csv": BAD_ORDERS_CSV},
    )
    target.write_text(OLD, encoding="utf-8")

    assert_fatal(datapipe(config, elsewhere), "DataError", target, scenario)


def test_value_that_cannot_be_written_keeps_old_target(scenario: Path, elsewhere: Path) -> None:
    # The aggregated sum has more than 4300 digits, so serialization fails in the sink.
    target = scenario / "result.json"
    huge = "9" * 3000
    config = write_pipeline(
        scenario,
        source={"type": "csv", "file": "sales.csv"},
        output={"type": "json", "file": "result.json"},
        steps=[
            {"map": {"column": "price", "operation": "to_int"}},
            {"calculate": {"column": "total", "expression": "price * price"}},
            {"group": {"by": "product"}},
            {"aggregate": {"column": "total", "operation": "sum", "as": "total"}},
        ],
        files={"sales.csv": f"product,price\nA,1\nB,{huge}\n"},
    )
    target.write_text(OLD, encoding="utf-8")

    result = datapipe(config, elsewhere)

    assert_fatal(result, "DataError", target, scenario)
    assert "cannot be written" in result.stderr


@pytest.mark.parametrize(("fault", "operation"), [("replace", "replace"), ("disk_full", "write")])
@pytest.mark.parametrize("output_type", ["csv", "json"])
def test_injected_output_fault_keeps_old_target(
    scenario: Path, elsewhere: Path, fault: str, operation: str, output_type: str
) -> None:
    target = scenario / f"result.{output_type}"
    config = write_pipeline(
        scenario,
        source={"type": "csv", "file": "orders.csv"},
        output={"type": output_type, "file": target.name},
        steps=[TO_INT],
        files={"orders.csv": ORDERS_CSV},
    )
    target.write_text(OLD, encoding="utf-8")

    result = datapipe_with_fault(fault, config, elsewhere)

    assert_fatal(result, "OutputError", target, scenario)
    assert f"{operation} failed" in result.stderr
    assert "injected" in result.stderr


def test_missing_output_directory_is_fatal_and_not_created(scenario: Path, elsewhere: Path) -> None:
    config = write_pipeline(
        scenario,
        source={"type": "csv", "file": "orders.csv"},
        output={"type": "csv", "file": "missing/result.csv"},
        steps=[],
        files={"orders.csv": ORDERS_CSV},
    )

    result = datapipe(config, elsewhere)

    assert result.returncode == 1
    assert result.stderr.startswith("ERROR OutputError: ")
    assert not (scenario / "missing").exists()


# --- A10: input and output must differ -----------------------------------------------


def test_same_input_and_output_is_rejected_and_input_kept(scenario: Path, elsewhere: Path) -> None:
    config = write_pipeline(
        scenario,
        source={"type": "csv", "file": "orders.csv"},
        output={"type": "csv", "file": "./orders.csv"},
        steps=[],
        files={"orders.csv": ORDERS_CSV},
    )

    result = datapipe(config, elsewhere)

    assert result.returncode == 1
    assert result.stderr.startswith("ERROR ConfigError: ")
    assert (scenario / "orders.csv").read_text(encoding="utf-8") == ORDERS_CSV
    assert temp_files(scenario) == []


# --- E15: JSONL -> CSV with changing columns ------------------------------------------

CHANGING_ROWS = jsonl(
    {"a": 1, "b": 2},
    {"a": 3},  # missing b
    {"b": 4, "a": 5},  # same columns, other order: accepted
    {"a": 6, "b": 7, "c": 8},  # extra c
)


@pytest.mark.parametrize("old_target", [True, False])
def test_changed_columns_in_strict_create_no_new_target(
    scenario: Path, elsewhere: Path, old_target: bool
) -> None:
    target = scenario / "result.csv"
    config = write_pipeline(
        scenario,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "csv", "file": "result.csv"},
        steps=[],
        files={"data.jsonl": CHANGING_ROWS},
    )
    if old_target:
        target.write_text(OLD, encoding="utf-8")

    result = datapipe(config, elsewhere)

    if old_target:
        assert_fatal(result, "DataError", target, scenario)
    else:
        assert result.returncode == 1
        assert result.stderr.startswith("ERROR DataError: ")
        assert not target.exists()
        assert temp_files(scenario) == []


def test_changed_columns_in_skip_skip_exactly_those_records(scenario: Path, elsewhere: Path) -> None:
    target = scenario / "result.csv"
    config = write_pipeline(
        scenario,
        source={"type": "jsonl", "file": "data.jsonl"},
        output={"type": "csv", "file": "result.csv"},
        steps=[],
        files={"data.jsonl": CHANGING_ROWS},
        mode="skip",
    )
    source = (scenario / "data.jsonl").resolve()

    result = datapipe(config, elsewhere)

    assert result.returncode == 0, result.stderr
    assert result.stdout == f"OK output={target.resolve()} written=2 skipped=2\n"
    assert result.stderr.splitlines() == [
        f"SKIP step=0:output at={source}:2 reason=schema_mismatch",
        f"SKIP step=0:output at={source}:4 reason=schema_mismatch",
        "SKIPPED total=2 by_step=0:output:2",
    ]
    assert read_csv_rows(target) == [["a", "b"], ["1", "2"], ["5", "4"]]


# --- A08 and E08/L09: empty and failing groups at the output ---------------------------

GROUP_STEPS = [
    {"map": {"column": "price", "operation": "to_int"}},
    {"calculate": {"column": "total", "expression": "price * price"}},
    {"group": {"by": "product"}},
    {"aggregate": {"column": "total", "operation": "sum", "as": "total"}},
]


@pytest.mark.parametrize(("output_type", "expected"), [("json", "[]"), ("csv", "product,total\n")])
def test_empty_groups_give_empty_output(
    scenario: Path, elsewhere: Path, output_type: str, expected: str
) -> None:
    target = scenario / f"result.{output_type}"
    config = write_pipeline(
        scenario,
        source={"type": "csv", "file": "sales.csv"},
        output={"type": output_type, "file": target.name},
        steps=[{"filter": {"column": "product", "operator": "eq", "value": "Z"}}, *GROUP_STEPS],
        files={"sales.csv": "product,price\nA,1\n"},
    )

    result = datapipe(config, elsewhere)

    assert result.returncode == 0, result.stderr
    assert result.stdout == f"OK output={target.resolve()} written=0 skipped=0\n"
    assert target.read_text(encoding="utf-8") == expected


def test_failing_group_is_one_skip_at_output_not_one_per_member(
    scenario: Path, elsewhere: Path
) -> None:
    huge = "9" * 3000
    target = scenario / "result.csv"
    config = write_pipeline(
        scenario,
        source={"type": "csv", "file": "sales.csv"},
        output={"type": "csv", "file": "result.csv"},
        steps=GROUP_STEPS,
        files={"sales.csv": f"product,price\nA,1\nB,{huge}\nA,2\nB,{huge}\nC,5\n"},
        mode="skip",
    )

    result = datapipe(config, elsewhere)

    assert result.returncode == 0, result.stderr
    assert result.stdout == f"OK output={target.resolve()} written=2 skipped=1\n"
    skip_line, summary_line = result.stderr.splitlines()
    assert re.fullmatch(
        r"SKIP step=0:output at=step:\d+:aggregate:2 reason=unserializable_value", skip_line
    ), skip_line
    assert summary_line == "SKIPPED total=1 by_step=0:output:1"
    assert read_csv_rows(target) == [["product", "total"], ["A", "5"], ["C", "25"]]


# --- plugins: E10, E11, E16, P02, P03 -------------------------------------------------

PEOPLE_JSONL = jsonl(
    {"name": "Ann", "email": " ANN@X.CZ "},
    {"name": "Bob", "email": "bob@x.cz"},
    {"name": "Cyril", "email": " Cyril@X.cz"},
)

LOWER_EMAIL = """
@register("lower_email")
def lower_email(record: Record) -> Record:
    return record.with_data({**record.data, "email": record.data["email"].strip().lower()})
"""


def plugin_pipeline(
    scenario: Path, steps: list[object], *, mode: str = "strict", source_file: str = "people.jsonl"
) -> Path:
    return write_pipeline(
        scenario,
        source={"type": "jsonl", "file": source_file},
        output={"type": "csv", "file": "result.csv"},
        steps=steps,
        files={"people.jsonl": PEOPLE_JSONL},
        mode=mode,
        plugins_dir="../plugins",
    )


BAD_RETURNS = {
    "returns_dict": "return dict(record.data)",
    "returns_same_record": "return record",
    "drops_origin": "return Record(dict(record.data))",
    "raises_bug": "raise ValueError('bug in plugin')",
}


@pytest.mark.parametrize("mode", ["strict", "skip"])
@pytest.mark.parametrize("body", list(BAD_RETURNS.values()), ids=list(BAD_RETURNS))
def test_plugin_contract_violation_is_fatal_in_both_modes(
    tmp_path: Path, scenario: Path, elsewhere: Path, body: str, mode: str
) -> None:
    write_plugin(
        tmp_path / "plugins",
        "bad.py",
        f"""
@register("bad")
def bad(record: Record):
    {body}
""",
    )
    config = plugin_pipeline(scenario, [{"bad": {}}], mode=mode)
    target = scenario / "result.csv"
    target.write_text(OLD, encoding="utf-8")

    result = datapipe(config, elsewhere)

    assert_fatal(result, "PluginError", target, scenario)
    assert "'bad' (step 1)" in result.stderr


def test_plugin_data_error_follows_strict(tmp_path: Path, scenario: Path, elsewhere: Path) -> None:
    write_plugin(tmp_path / "plugins", "picky.py", PICKY)
    config = plugin_pipeline(scenario, [{"no_spaces": {}}])
    target = scenario / "result.csv"
    target.write_text(OLD, encoding="utf-8")

    assert_fatal(datapipe(config, elsewhere), "DataError", target, scenario)


PICKY = """
@register("no_spaces")
def no_spaces(record: Record) -> Record:
    if record.data["email"] != record.data["email"].strip():
        raise DataError("email has spaces", reason="email_spaces", origin=record.origin)
    return record.with_data(dict(record.data))
"""


def test_plugin_data_error_in_skip_reports_plugin_step_and_input_line(
    tmp_path: Path, scenario: Path, elsewhere: Path
) -> None:
    write_plugin(tmp_path / "plugins", "picky.py", PICKY)
    config = plugin_pipeline(scenario, [{"no_spaces": {}}], mode="skip")
    source = (scenario / "people.jsonl").resolve()

    result = datapipe(config, elsewhere)

    assert result.returncode == 0, result.stderr
    assert "written=1 skipped=2" in result.stdout
    # at=<input file>:<line> proves the plugin kept the record's origin.
    assert result.stderr.splitlines() == [
        f"SKIP step=1:no_spaces at={source}:1 reason=email_spaces",
        f"SKIP step=1:no_spaces at={source}:3 reason=email_spaces",
        "SKIPPED total=2 by_step=1:no_spaces:2",
    ]


@pytest.mark.parametrize(
    ("files", "message"),
    [
        ({"a_good.py": LOWER_EMAIL, "z_broken.py": "def oops(:\n"}, "z_broken.py"),
        ({"a.py": LOWER_EMAIL, "b.py": LOWER_EMAIL}, "Duplicate"),
        ({"evil.py": LOWER_EMAIL.replace('"lower_email"', '"filter"')}, "built-in"),
    ],
    ids=["broken_unused_file", "duplicate_name", "overrides_builtin"],
)
def test_plugin_loading_errors_stop_before_the_source_is_opened(
    tmp_path: Path, scenario: Path, elsewhere: Path, files: dict[str, str], message: str
) -> None:
    for filename, body in files.items():
        write_plugin(tmp_path / "plugins", filename, body)
    # The source does not exist: opening it would give InputError instead.
    config = plugin_pipeline(scenario, [], source_file="missing.jsonl")

    result = datapipe(config, elsewhere)

    assert result.returncode == 1
    assert result.stderr.startswith("ERROR PluginError: "), result.stderr
    assert message in result.stderr


def test_missing_plugins_dir_is_plugin_error(scenario: Path, elsewhere: Path) -> None:
    config = plugin_pipeline(scenario, [])

    result = datapipe(config, elsewhere)

    assert result.returncode == 1
    assert result.stderr.startswith("ERROR PluginError: ")


def test_plugin_inside_group_is_plan_error_before_the_source_is_opened(
    tmp_path: Path, scenario: Path, elsewhere: Path
) -> None:
    write_plugin(tmp_path / "plugins", "lower.py", LOWER_EMAIL)
    config = plugin_pipeline(
        scenario,
        [{"group": {"by": "name"}}, {"lower_email": {}}, {"aggregate": {"operation": "count"}}],
        source_file="missing.jsonl",
    )

    result = datapipe(config, elsewhere)

    assert result.returncode == 1
    assert result.stderr.startswith("ERROR PlanError: ")


def test_only_public_top_level_plugin_files_are_loaded(
    tmp_path: Path, scenario: Path, elsewhere: Path
) -> None:
    plugins = tmp_path / "plugins"
    write_plugin(plugins, "lower.py", LOWER_EMAIL)
    for ignored in ("__init__.py", "_helper.py", "sub/nested.py", "notes.txt"):
        path = plugins / ignored
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("raise RuntimeError('must not be imported')\n", encoding="utf-8")
    config = plugin_pipeline(scenario, [{"lower_email": {}}])

    result = datapipe(config, elsewhere)

    assert result.returncode == 0, result.stderr
    assert read_csv_rows(scenario / "result.csv") == [
        ["name", "email"],
        ["Ann", "ann@x.cz"],
        ["Bob", "bob@x.cz"],
        ["Cyril", "cyril@x.cz"],
    ]
