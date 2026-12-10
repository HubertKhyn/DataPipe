"""People scenario: JSONL -> filter -> select -> normalize_email plugin -> CSV (D5: A03, P01).

The scenario runs through the real runner and, once, through ``python -m
datapipe`` in a subprocess. Everything works on copies in ``tmp_path`` so the
golden files in ``examples/`` are never written.
"""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

from datapipe.config import load_config
from datapipe.errors import DataError
from datapipe.execution import Runner
from datapipe.model import Origin, Record
from datapipe.plan import PlanBuilder, PluginDefinition, create_builtin_registry, derive_output_schema
from datapipe.plugins import load_plugins
from datapipe.runtime import RunContext
from tests.harness import assert_csv_matches_expected, read_csv_rows


@pytest.fixture
def people_dir(scenario_copy: Callable[[str], Path]) -> Path:
    scenario_copy("common")  # plugins_dir is ../common/plugins
    return scenario_copy("people")


def test_people_scenario_matches_golden_csv(
    people_dir: Path, examples_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)  # paths must resolve from pipeline.yaml, not CWD

    summary = Runner.execute(load_config(people_dir / "pipeline.yaml"))

    result = people_dir / "result.csv"
    assert_csv_matches_expected(result, examples_dir / "people" / "expected.csv")
    assert read_csv_rows(result)[0] == ["name", "email"]  # no 'age'
    assert (summary.written, summary.skipped) == (2, 0)
    assert list(elsewhere.iterdir()) == []


def test_people_cli_from_foreign_cwd(
    people_dir: Path, examples_dir: Path, tmp_path: Path
) -> None:
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()

    completed = subprocess.run(
        [sys.executable, "-m", "datapipe", str(people_dir / "pipeline.yaml")],
        cwd=elsewhere,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.startswith("OK output=")
    assert "written=2 skipped=0" in completed.stdout
    assert_csv_matches_expected(
        people_dir / "result.csv", examples_dir / "people" / "expected.csv"
    )


def test_people_schema_is_unknown_after_plugin(people_dir: Path) -> None:
    config = load_config(people_dir / "pipeline.yaml")
    assert config.plugins_dir is not None
    registry = load_plugins(
        create_builtin_registry(), (people_dir / config.plugins_dir).resolve()
    )
    plan = PlanBuilder().build(config.steps, registry)

    # select makes it known, the plugin after it makes it unknown again, so the
    # CSV header comes from the first output record, not from the input.
    assert derive_output_schema(None, plan.steps[:2]) == ("name", "email")
    assert derive_output_schema(None, plan.steps) is None


def test_people_golden_file_is_not_written(people_dir: Path, examples_dir: Path) -> None:
    golden = examples_dir / "people" / "expected.csv"
    before = golden.read_bytes()

    Runner.execute(load_config(people_dir / "pipeline.yaml"))

    assert golden.read_bytes() == before
    assert not (examples_dir / "people" / "result.csv").exists()


# --- the normalize_email plugin on its own ----------------------------------------


@pytest.fixture
def normalize_email(scenario_copy: Callable[[str], Path]) -> PluginDefinition:
    # Load from a copy: importing a file may create __pycache__ next to it.
    registry = load_plugins(create_builtin_registry(), scenario_copy("common") / "plugins")
    step = PlanBuilder().build([{"normalize_email": {"column": "email"}}], registry).steps[0]
    assert isinstance(step, PluginDefinition)
    return step


def apply(step: PluginDefinition, record: Record) -> Record:
    context = RunContext.create("strict").child_for_step(1, step.name)
    (result,) = step.factory(step, 1)(iter([record]), context)
    return result


def test_normalize_email_strips_and_lowercases_only_that_column(
    normalize_email: PluginDefinition,
) -> None:
    origin = Origin(source="people.jsonl", position=3)
    record = Record({"name": "Jana Svobodova", "email": "  Jana.Svobodova@Example.com "}, origin)

    result = apply(normalize_email, record)

    assert result == Record(
        {"name": "Jana Svobodova", "email": "jana.svobodova@example.com"}, origin
    )
    assert record.data["email"] == "  Jana.Svobodova@Example.com "


@pytest.mark.parametrize(
    ("data", "reason"),
    [
        ({"name": "X"}, "missing_column"),
        ({"name": "X", "email": None}, "invalid_type"),
        ({"name": "X", "email": 5}, "invalid_type"),
    ],
)
def test_normalize_email_bad_rows_are_data_errors(
    normalize_email: PluginDefinition, data: dict[str, object], reason: str
) -> None:
    with pytest.raises(DataError) as caught:
        apply(normalize_email, Record(data))  # type: ignore[arg-type]

    assert caught.value.reason == reason
