"""Unit tests for the plugin signature, YAML parameters and runtime contract (D4: P03, E11, E16)."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from datapipe.errors import DataError, PlanError, PluginError
from datapipe.model import Origin, Record
from datapipe.plan import PlanBuilder, PluginDefinition, create_builtin_registry, derive_output_schema
from datapipe.plugins import load_plugins
from datapipe.registry import TransformRegistry
from datapipe.runtime import RunContext
from tests.harness import SpyReporter

HEADER = """\
from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.plugins import register
"""

ORIGIN = Origin(source="people.jsonl", position=2)


def load(tmp_path: Path, body: str) -> TransformRegistry:
    (tmp_path / "plugin.py").write_text(HEADER + textwrap.dedent(body), encoding="utf-8")
    return load_plugins(create_builtin_registry(), tmp_path)


def plugin_step(registry: TransformRegistry, raw_steps: list[object]) -> PluginDefinition:
    plan = PlanBuilder().build(raw_steps, registry)
    step = plan.steps[-1]
    assert isinstance(step, PluginDefinition)
    return step


def run_step(
    step: PluginDefinition,
    records: list[Record],
    mode: str = "strict",
    reporter: SpyReporter | None = None,
    step_index: int = 1,
) -> list[Record]:
    context = RunContext.create(mode, reporter)  # type: ignore[arg-type]
    transform = step.factory(step, step_index)
    return list(transform(iter(records), context.child_for_step(step_index, step.name)))


# --- signature checks at load time -----------------------------------------------


@pytest.mark.parametrize(
    "signature",
    [
        "def p() -> Record:",
        "def p(*, record) -> Record:",
        "def p(record, extra) -> Record:",
        "def p(record, *args) -> Record:",
        "def p(record, **kwargs) -> Record:",
        "def p(record) -> int:",
        "async def p(record) -> Record:",
    ],
)
def test_invalid_plugin_signature_is_rejected_at_load(tmp_path: Path, signature: str) -> None:
    body = f"""
@register("p")
{signature}
    return record
"""
    with pytest.raises(PluginError, match="'p'"):
        load(tmp_path, body)


def test_valid_signature_with_optional_parameter(tmp_path: Path) -> None:
    registry = load(
        tmp_path,
        """
@register("tag")
def tag(record: Record, *, column: str, value: str = "x") -> Record:
    return record.with_data({**record.data, column: value})
""",
    )

    step = plugin_step(registry, [{"tag": {"column": "t"}}])

    assert step.name == "tag"
    assert dict(step.params) == {"column": "t"}
    assert run_step(step, [Record({"a": 1}, ORIGIN)]) == [Record({"a": 1, "t": "x"}, ORIGIN)]


# --- YAML parameters ---------------------------------------------------------------

ECHO = """
@register("echo")
def echo(record: Record, *, column: str, times: int = 1) -> Record:
    return record.with_data({**record.data, column: times})
"""


@pytest.mark.parametrize(
    ("params", "message"),
    [
        ({"column": "c", "unknown": 1}, "unknown"),
        ({"times": 2}, "missing required"),
        ({"column": ["a", "b"]}, "scalar"),
        ({"column": {"nested": 1}}, "scalar"),
        (None, "mapping"),
        ("column", "mapping"),
    ],
)
def test_invalid_yaml_parameters_are_plan_errors(
    tmp_path: Path, params: object, message: str
) -> None:
    registry = load(tmp_path, ECHO)

    with pytest.raises(PlanError, match=message):
        plugin_step(registry, [{"echo": params}])


def test_parameter_values_are_not_converted_by_annotations(tmp_path: Path) -> None:
    registry = load(tmp_path, ECHO)

    step = plugin_step(registry, [{"echo": {"column": "c", "times": "3"}}])

    assert step.params["times"] == "3"  # stays a string, the plugin decides


# --- runtime contract --------------------------------------------------------------


def test_plugin_returns_new_record_with_same_origin(tmp_path: Path) -> None:
    registry = load(tmp_path, ECHO)
    step = plugin_step(registry, [{"echo": {"column": "c"}}])
    original = Record({"a": 1}, ORIGIN)

    (result,) = run_step(step, [original])

    assert result is not original
    assert result.origin == ORIGIN
    assert result == Record({"a": 1, "c": 1}, ORIGIN)
    assert dict(original.data) == {"a": 1}  # input untouched


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ("return record", "new Record"),
        ("return dict(record.data)", "must return a Record"),
        ("return None", "must return a Record"),
        ("return Record(dict(record.data))", "origin"),
        ("raise ValueError('bug in plugin')", "ValueError"),
    ],
)
@pytest.mark.parametrize("mode", ["strict", "skip"])
def test_contract_violation_is_fatal_plugin_error_in_both_modes(
    tmp_path: Path, body: str, message: str, mode: str
) -> None:
    registry = load(
        tmp_path,
        f"""
@register("bad")
def bad(record: Record):
    {body}
""",
    )
    step = plugin_step(registry, [{"bad": {}}])
    reporter = SpyReporter()

    with pytest.raises(PluginError, match=message) as caught:
        run_step(step, [Record({"a": 1}, ORIGIN)], mode=mode, reporter=reporter)

    assert "'bad' (step 1)" in str(caught.value)
    assert reporter.events == []  # never turned into a skipped row


def test_unexpected_exception_keeps_its_cause(tmp_path: Path) -> None:
    registry = load(
        tmp_path,
        """
@register("bad")
def bad(record: Record) -> Record:
    raise KeyError("x")
""",
    )

    with pytest.raises(PluginError) as caught:
        run_step(plugin_step(registry, [{"bad": {}}]), [Record({"a": 1}, ORIGIN)])

    assert isinstance(caught.value.__cause__, KeyError)


DATA_ERROR_PLUGIN = """
@register("picky")
def picky(record: Record) -> Record:
    if record.data["a"] < 0:
        raise DataError("negative", reason="negative_value", origin=record.origin)
    return record.with_data(dict(record.data))
"""


def test_plugin_data_error_fails_in_strict(tmp_path: Path) -> None:
    step = plugin_step(load(tmp_path, DATA_ERROR_PLUGIN), [{"picky": {}}])

    with pytest.raises(DataError, match="negative"):
        run_step(step, [Record({"a": -1}, ORIGIN)])


def test_plugin_data_error_is_skipped_once_at_plugin_step_in_skip(tmp_path: Path) -> None:
    step = plugin_step(load(tmp_path, DATA_ERROR_PLUGIN), [{"picky": {}}])
    reporter = SpyReporter()
    good = Record({"a": 1}, Origin(source="people.jsonl", position=1))

    result = run_step(
        step, [Record({"a": -1}, ORIGIN), good], mode="skip", reporter=reporter, step_index=3
    )

    assert result == [good]
    assert reporter.as_tuples() == [(3, "picky", ORIGIN, "negative_value")]


# --- plan interaction ----------------------------------------------------------------


def test_plugin_makes_schema_unknown_until_select(tmp_path: Path) -> None:
    registry = load(tmp_path, ECHO)
    plan = PlanBuilder().build(
        [{"echo": {"column": "c"}}, {"select": {"columns": ["a", "c"]}}], registry
    )

    assert derive_output_schema(("a",), plan.steps[:1]) is None
    assert derive_output_schema(("a",), plan.steps) == ("a", "c")


def test_plugin_between_group_and_aggregate_is_rejected_before_data(tmp_path: Path) -> None:
    registry = load(tmp_path, ECHO)

    with pytest.raises(PlanError, match="aggregate"):
        PlanBuilder().build(
            [
                {"group": {"by": ["a"]}},
                {"echo": {"column": "c"}},
                {"aggregate": {"operation": "count", "as": "n"}},
            ],
            registry,
        )
