"""Unit tests for B2 value-level transforms (T04)."""

from __future__ import annotations

import pytest

from datapipe.errors import DataError
from datapipe.model import Origin, Record, Scalar
from datapipe.plan import MapStep
from datapipe.runtime import Mode, RunContext
from datapipe.transforms.value_steps import make_map_transform


def _ctx(
    mode: Mode = "strict",
    step_index: int = 1,
    step_name: str = "map",
) -> RunContext:
    root = RunContext.create(mode=mode)
    return root.child_for_step(step_index, step_name)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(" 42 ", 42, id="integer-string"),
        pytest.param(-3, -3, id="integer"),
    ],
)
def test_b2_t04_map_to_int_converts_valid_values(
    value: Scalar,
    expected: int,
) -> None:
    context = _ctx()
    transform = make_map_transform(MapStep(column="x", operation="to_int"), 1)

    output = list(transform(iter([Record({"x": value})]), context))

    assert [record.data["x"] for record in output] == [expected]


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        pytest.param(1.9, "invalid_conversion", id="float"),
        pytest.param("3.14", "invalid_conversion", id="decimal-string"),
        pytest.param(True, "invalid_conversion", id="true"),
        pytest.param(False, "invalid_conversion", id="false"),
        pytest.param(None, "null_value", id="null"),
    ],
)
def test_b2_t04_map_to_int_rejects_invalid_values(
    value: Scalar,
    reason: str,
) -> None:
    origin = Origin("src", 1)
    context = _ctx()
    transform = make_map_transform(MapStep(column="x", operation="to_int"), 1)

    with pytest.raises(DataError) as exc_info:
        list(transform(iter([Record({"x": value}, origin=origin)]), context))

    assert exc_info.value.reason == reason
    assert exc_info.value.origin == origin


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(" 2.5 ", 2.5, id="float-string"),
        pytest.param(4, 4.0, id="integer"),
    ],
)
def test_b2_t04_map_to_float_converts_valid_values(
    value: Scalar,
    expected: float,
) -> None:
    context = _ctx()
    transform = make_map_transform(MapStep(column="x", operation="to_float"), 1)

    output = list(transform(iter([Record({"x": value})]), context))

    assert [record.data["x"] for record in output] == [expected]


def test_b2_t04_map_to_float_rejects_integer_overflow() -> None:
    context = _ctx()
    transform = make_map_transform(MapStep(column="x", operation="to_float"), 1)

    with pytest.raises(DataError) as exc_info:
        list(transform(iter([Record({"x": 10**400})]), context))

    assert exc_info.value.reason == "non_finite_result"


def test_b2_t04_map_to_string_accepts_strings() -> None:
    context = _ctx()
    transform = make_map_transform(MapStep(column="x", operation="to_string"), 1)

    output = list(transform(iter([Record({"x": "abc"})]), context))

    assert output[0].data["x"] == "abc"


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        pytest.param(10, "invalid_string", id="integer"),
        pytest.param(1.5, "invalid_string", id="float"),
        pytest.param(True, "invalid_string", id="bool"),
        pytest.param(None, "null_value", id="null"),
    ],
)
def test_b2_t04_map_to_string_rejects_non_strings(
    value: Scalar,
    reason: str,
) -> None:
    context = _ctx()
    transform = make_map_transform(MapStep(column="x", operation="to_string"), 1)

    with pytest.raises(DataError) as exc_info:
        list(transform(iter([Record({"x": value})]), context))

    assert exc_info.value.reason == reason


@pytest.mark.parametrize(
    ("operation", "value", "expected"),
    [
        pytest.param("lower", " HeLLo ", " hello ", id="lower"),
        pytest.param("upper", "hello", "HELLO", id="upper"),
        pytest.param("strip", "  hi  ", "hi", id="strip"),
    ],
)
def test_b2_t04_map_text_operations(
    operation: str,
    value: str,
    expected: str,
) -> None:
    context = _ctx()
    transform = make_map_transform(
        MapStep(column="x", operation=operation),  # type: ignore[arg-type]
        1,
    )

    output = list(transform(iter([Record({"x": value})]), context))

    assert output[0].data["x"] == expected
