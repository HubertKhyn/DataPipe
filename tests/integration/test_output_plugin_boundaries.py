"""Sink and plugin boundaries inside the real runner (D6: E08/L09 output side, A08, E10, E11, E16, P02, P03).

Process-level variants of the same boundaries (exit codes, stdout/stderr) live in
``tests/acceptance/test_output_plugin_acceptance.py``.
"""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
import yaml

from datapipe.config import load_config
from datapipe.errors import DataError, PlanError, PluginError
from datapipe.execution import Runner
from datapipe.model import Origin, Record
from datapipe.plan import create_builtin_registry
from datapipe.runtime import RunContext, RunSummary
from datapipe.sinks import CsvSink, JsonSink
from datapipe.sinks.atomic import TEMP_SUFFIX
from tests.harness import SpyReporter, read_csv_rows

PLUGIN_HEADER = """\
from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.plugins import register
"""

# Python refuses to turn an int with more than 4300 digits into text, so a value
# like this can be computed and aggregated but never written to CSV or JSON.
HUGE_PRICE = "9" * 3000

SALES_CSV = f"product,price\nA,1\nB,{HUGE_PRICE}\nA,2\nB,{HUGE_PRICE}\nC,5\n"

SQUARE_AND_SUM = [
    {"map": {"column": "price", "operation": "to_int"}},
    {"calculate": {"column": "total", "expression": "price * price"}},
    {"group": {"by": "product"}},
    {"aggregate": {"column": "total", "operation": "sum", "as": "total"}},
]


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
    """Create a scenario directory with data files and pipeline.yaml."""
    directory.mkdir(parents=True, exist_ok=True)
    for name, content in (files or {}).items():
        (directory / name).write_text(content, encoding="utf-8")
    config: dict[str, object] = {"source": source, "mode": mode, "steps": steps, "output": output}
    if plugins_dir is not None:
        config["plugins_dir"] = plugins_dir
    path = directory / "pipeline.yaml"
    path.write_text(yaml.safe_dump(config, allow_unicode=True, sort_keys=False), encoding="utf-8")
    return path


def write_plugin(directory: Path, filename: str, body: str) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / filename
    path.write_text(PLUGIN_HEADER + textwrap.dedent(body), encoding="utf-8")
    return path


def run(config_path: Path, reporter: SpyReporter | None = None) -> RunSummary:
    return Runner.execute(load_config(config_path), reporter=reporter)


def temp_files(directory: Path) -> list[Path]:
    return list(directory.rglob(f"*{TEMP_SUFFIX}"))


# --- output side of a failing aggregated record (E08/L09) ----------------------


def synthetic_groups() -> list[Record]:
    """Fake aggregate output: group 2 carries a value no sink can write."""
    return [
        Record.synthetic({"product": "A", "total": 5}, step_index=4, group_position=1),
        Record.synthetic({"product": "B", "total": 10**5000}, step_index=4, group_position=2),
        Record.synthetic({"product": "C", "total": 25}, step_index=4, group_position=3),
    ]


@pytest.mark.parametrize("sink_cls", [CsvSink, JsonSink])
def test_sink_rejects_one_aggregated_record_with_one_skip_event(
    tmp_path: Path, sink_cls: type[CsvSink] | type[JsonSink]
) -> None:
    reporter = SpyReporter()

    summary = sink_cls(tmp_path / "out").write_stream(
        iter(synthetic_groups()), ("product", "total"), RunContext.create("skip", reporter)
    )

    assert reporter.as_tuples() == [
        (0, "output", Origin(source="step:4:aggregate", position=2), "unserializable_value")
    ]
    assert (summary.written, summary.skipped) == (2, 1)


@pytest.mark.parametrize("sink_cls", [CsvSink, JsonSink])
def test_sink_strict_error_names_the_synthetic_group(
    tmp_path: Path, sink_cls: type[CsvSink] | type[JsonSink]
) -> None:
    with pytest.raises(DataError) as caught:
        sink_cls(tmp_path / "out").write_stream(
            iter(synthetic_groups()), ("product", "total"), RunContext.create("strict")
        )

    assert caught.value.origin == Origin(source="step:4:aggregate", position=2)
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize("output_type", ["csv", "json"])
def test_real_group_is_skipped_once_at_output_not_per_member(
    tmp_path: Path, output_type: str
) -> None:
    # Group B has two input rows; the sink rejects its single aggregated record.
    target = tmp_path / f"result.{output_type}"
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "sales.csv"},
        output={"type": output_type, "file": target.name},
        steps=SQUARE_AND_SUM,
        files={"sales.csv": SALES_CSV},
        mode="skip",
    )
    reporter = SpyReporter()

    summary = run(config, reporter)

    # One event for the whole group B, raised by the sink, pointing at group 2.
    # The exact aggregate step number inside the synthetic origin is checked by
    # the runner's own tests (A3/B4), so it is not repeated here.
    ((step_index, step_name, origin, reason),) = reporter.as_tuples()
    assert (step_index, step_name, reason) == (0, "output", "unserializable_value")
    assert origin.position == 2
    assert origin.source.startswith("step:") and origin.source.endswith(":aggregate")
    assert (summary.written, summary.skipped) == (2, 1)
    expected = [{"product": "A", "total": 5}, {"product": "C", "total": 25}]
    if output_type == "json":
        assert json.loads(target.read_text(encoding="utf-8")) == expected
    else:
        assert read_csv_rows(target) == [["product", "total"], ["A", "5"], ["C", "25"]]


def test_real_group_failure_in_strict_keeps_old_target(tmp_path: Path) -> None:
    target = tmp_path / "result.json"
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "sales.csv"},
        output={"type": "json", "file": "result.json"},
        steps=SQUARE_AND_SUM,
        files={"sales.csv": SALES_CSV},
    )
    target.write_text("old", encoding="utf-8")

    with pytest.raises(DataError) as caught:
        run(config)

    assert caught.value.reason == "unserializable_value"
    assert target.read_text(encoding="utf-8") == "old"
    assert temp_files(tmp_path) == []


# --- empty groups (A08) ----------------------------------------------------------

NO_ROWS_THEN_GROUP = [
    {"filter": {"column": "product", "operator": "eq", "value": "nothing"}},
    {"map": {"column": "price", "operation": "to_int"}},
    {"group": {"by": "product"}},
    {"aggregate": {"column": "price", "operation": "sum", "as": "total"}},
]


def test_empty_groups_give_empty_json_array(tmp_path: Path) -> None:
    config = write_pipeline(
        tmp_path,
        source={"type": "csv", "file": "sales.csv"},
        output={"type": "json", "file": "result.json"},
        steps=NO_ROWS_THEN_GROUP,
        files={"sales.csv": "product,price\nA,1\n"},
    )

    summary = run(config)

    assert (tmp_path / "result.json").read_text(encoding="utf-8") == "[]"
    assert summary.written == 0


def test_empty_groups_from_jsonl_give_csv_header_from_aggregate(tmp_path: Path) -> None:
    # JSONL has no header; the aggregate alone makes the output schema known.
    config = write_pipeline(
        tmp_path,
        source={"type": "jsonl", "file": "sales.jsonl"},
        output={"type": "csv", "file": "result.csv"},
        steps=NO_ROWS_THEN_GROUP,
        files={"sales.jsonl": '{"product": "A", "price": "1"}\n'},
    )

    run(config)

    assert (tmp_path / "result.csv").read_bytes() == b"product,total\n"


# --- plugins inside the runner (E10, E11, E16, P02, P03) ------------------------

PEOPLE_JSONL = (
    '{"name": "Ann", "email": " ANN@X.CZ "}\n'
    '{"name": "Bob", "email": "bob@x.cz"}\n'
    '{"name": "Cyril", "email": " Cyril@X.cz"}\n'
)

LOWER_EMAIL = """
@register("lower_email")
def lower_email(record: Record) -> Record:
    return record.with_data({**record.data, "email": record.data["email"].strip().lower()})
"""


def people_pipeline(tmp_path: Path, steps: list[object], **kwargs: object) -> Path:
    return write_pipeline(
        tmp_path / "scenario",
        source={"type": "jsonl", "file": kwargs.pop("source_file", "people.jsonl")},  # type: ignore[dict-item]
        output={"type": "csv", "file": "result.csv"},
        steps=steps,
        files={"people.jsonl": PEOPLE_JSONL},
        plugins_dir="../plugins",
        **kwargs,  # type: ignore[arg-type]
    )


def test_plugins_are_registered_per_run_only(tmp_path: Path) -> None:
    write_plugin(tmp_path / "plugins", "lower.py", LOWER_EMAIL)
    with_plugins = people_pipeline(tmp_path, [{"lower_email": {}}])
    without_plugins = write_pipeline(
        tmp_path / "other",
        source={"type": "jsonl", "file": "people.jsonl"},
        output={"type": "csv", "file": "result.csv"},
        steps=[{"lower_email": {}}],
        files={"people.jsonl": PEOPLE_JSONL},
    )
    base = create_builtin_registry()

    Runner.execute(load_config(with_plugins), registry=base)

    assert "lower_email" not in base  # the injected base registry stays untouched
    with pytest.raises(PlanError, match="unknown step 'lower_email'"):
        run(without_plugins)  # the previous run's plugin did not leak


def test_plugin_data_error_is_skipped_at_plugin_step_with_original_origin(
    tmp_path: Path,
) -> None:
    write_plugin(
        tmp_path / "plugins",
        "picky.py",
        """
@register("no_spaces")
def no_spaces(record: Record) -> Record:
    if record.data["email"] != record.data["email"].strip():
        raise DataError("email has spaces", reason="email_spaces", origin=record.origin)
    return record.with_data(dict(record.data))
""",
    )
    config = people_pipeline(tmp_path, [{"no_spaces": {}}], mode="skip")
    reporter = SpyReporter()

    summary = run(config, reporter)

    source = (tmp_path / "scenario" / "people.jsonl").resolve()
    assert reporter.as_tuples() == [
        (1, "no_spaces", Origin(source=str(source), position=1), "email_spaces"),
        (1, "no_spaces", Origin(source=str(source), position=3), "email_spaces"),
    ]
    assert (summary.written, summary.skipped) == (1, 2)
    assert read_csv_rows(tmp_path / "scenario" / "result.csv") == [["name", "email"], ["Bob", "bob@x.cz"]]


def test_plugin_contract_violation_is_fatal_in_skip_and_keeps_old_target(tmp_path: Path) -> None:
    write_plugin(
        tmp_path / "plugins",
        "bad.py",
        """
@register("forget_origin")
def forget_origin(record: Record) -> Record:
    return Record(dict(record.data))
""",
    )
    config = people_pipeline(tmp_path, [{"forget_origin": {}}], mode="skip")
    target = tmp_path / "scenario" / "result.csv"
    target.write_text("old", encoding="utf-8")
    reporter = SpyReporter()

    with pytest.raises(PluginError, match="origin"):
        run(config, reporter)

    assert reporter.events == []
    assert target.read_text(encoding="utf-8") == "old"
    assert temp_files(tmp_path) == []


def test_broken_unused_plugin_fails_before_the_source_is_opened(tmp_path: Path) -> None:
    write_plugin(tmp_path / "plugins", "broken.py", "def oops(:\n")
    # The source file does not exist: reading it would be InputError, not PluginError.
    config = people_pipeline(tmp_path, [], source_file="missing.jsonl")

    with pytest.raises(PluginError, match="broken.py"):
        run(config)


def test_plugin_between_group_and_aggregate_fails_before_the_source_is_opened(
    tmp_path: Path,
) -> None:
    write_plugin(tmp_path / "plugins", "lower.py", LOWER_EMAIL)
    config = people_pipeline(
        tmp_path,
        [
            {"group": {"by": "name"}},
            {"lower_email": {}},
            {"aggregate": {"operation": "count"}},
        ],
        source_file="missing.jsonl",
    )

    with pytest.raises(PlanError, match="aggregate"):
        run(config)


def test_only_public_top_level_plugin_files_are_imported(tmp_path: Path) -> None:
    plugins = tmp_path / "plugins"
    write_plugin(plugins, "lower.py", LOWER_EMAIL)
    for ignored in ("__init__.py", "_helper.py", "sub/nested.py", "notes.txt"):
        path = plugins / ignored
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("raise RuntimeError('must not be imported')\n", encoding="utf-8")
    config = people_pipeline(tmp_path, [{"lower_email": {}}])

    summary = run(config)

    assert summary.written == 3
    assert read_csv_rows(tmp_path / "scenario" / "result.csv")[1:] == [
        ["Ann", "ann@x.cz"],
        ["Bob", "bob@x.cz"],
        ["Cyril", "cyril@x.cz"],
    ]
