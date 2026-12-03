"""Unit tests for datapipe.model and datapipe.errors."""

from __future__ import annotations

from dataclasses import FrozenInstanceError
import math
import pytest

from datapipe.errors import (
    ConfigError,
    DataError,
    DataPipeError,
    InputError,
    OutputError,
    PlanError,
    PluginError,
)
from datapipe.model import Origin, Record


def test_record_deep_copies_input_and_exposes_read_only_view() -> None:
    raw = {"b": 1, "a": "hello", "flag": True, "empty": None, "ratio": 2.5}
    origin = Origin(source="sales.csv", position=2)
    record = Record(raw, origin=origin)

    raw["b"] = 999
    raw["injected"] = "mutated"

    assert list(record.data.keys()) == ["b", "a", "flag", "empty", "ratio"]
    assert record.data["b"] == 1
    assert "injected" not in record.data
    assert record.origin == origin

    with pytest.raises(TypeError):
        record.data["b"] = 2  # type: ignore[index]

    with pytest.raises(TypeError):
        del record.data["b"]  # type: ignore[attr-defined]


def test_record_forbids_arbitrary_attribute_mutation() -> None:
    record = Record({"a": 1})

    with pytest.raises(AttributeError):
        record.data = {"a": 2}  # type: ignore[misc]

    with pytest.raises(AttributeError):
        record.origin = Origin("x.csv", 1)  # type: ignore[misc]

    with pytest.raises(AttributeError):
        record.extra = 123  # type: ignore[attr-defined]


def test_record_with_data_preserves_origin_and_original_record() -> None:
    origin = Origin(source="input.csv", position=(2, 4))
    original = Record({"a": 1, "b": "x"}, origin=origin)

    updated = original.with_data({"a": 2, "c": False})

    assert updated is not original
    assert updated.origin is origin
    assert list(updated.data.keys()) == ["a", "c"]
    assert updated.data["a"] == 2
    assert updated.data["c"] is False
    assert dict(original.data) == {"a": 1, "b": "x"}


def test_record_with_data_revalidates_new_payload() -> None:
    record = Record({"a": 1}, origin=Origin("file.csv", 2))

    with pytest.raises(ValueError, match="finite float"):
        record.with_data({"a": math.nan})

    with pytest.raises(TypeError, match="flat scalar"):
        record.with_data({"a": [1, 2]})  # type: ignore[dict-item]


def test_record_synthetic_sets_aggregate_origin_and_validates_indices() -> None:
    record = Record.synthetic(
        {"product": "A", "total": 600},
        step_index=6,
        group_position=1,
    )

    assert record.origin == Origin(source="step:6:aggregate", position=1)
    assert dict(record.data) == {"product": "A", "total": 600}
    assert "source" not in record.data
    assert "position" not in record.data


@pytest.mark.parametrize("bad_index", [True, False, 1.0, "1", None])
def test_record_synthetic_rejects_non_int_and_bool_indices(
    bad_index: object,
) -> None:
    with pytest.raises(TypeError):
        Record.synthetic({"a": 1}, step_index=bad_index, group_position=1)  # type: ignore[arg-type]

    with pytest.raises(TypeError):
        Record.synthetic({"a": 1}, step_index=1, group_position=bad_index)  # type: ignore[arg-type]


@pytest.mark.parametrize("bad_index", [0, -1, -10])
def test_record_synthetic_rejects_non_positive_indices(bad_index: int) -> None:
    with pytest.raises(ValueError):
        Record.synthetic({"a": 1}, step_index=bad_index, group_position=1)

    with pytest.raises(ValueError):
        Record.synthetic({"a": 1}, step_index=1, group_position=bad_index)


@pytest.mark.parametrize("bad_value", [math.nan, math.inf, -math.inf])
def test_record_rejects_non_finite_floats(bad_value: float) -> None:
    with pytest.raises(ValueError, match="finite float"):
        Record({"x": bad_value})


@pytest.mark.parametrize(
    "bad_value",
    [[1, 2], {"nested": 1}, (1, 2), {1, 2}, b"bytes", object()],
)
def test_record_rejects_nested_and_non_scalar_values(
    bad_value: object,
) -> None:
    with pytest.raises(TypeError, match="flat scalar"):
        Record({"x": bad_value})  # type: ignore[dict-item]


@pytest.mark.parametrize("bad_key", ["", "   ", "\t\n"])
def test_record_rejects_empty_or_whitespace_keys(bad_key: str) -> None:
    with pytest.raises(ValueError, match="non-empty"):
        Record({bad_key: 1})


@pytest.mark.parametrize("bad_key", [1, None, True, ("a",)])
def test_record_rejects_non_string_keys(bad_key: object) -> None:
    with pytest.raises(TypeError, match="column names must be str"):
        Record({bad_key: 1})  # type: ignore[dict-item]


def test_record_rejects_non_mapping_and_invalid_origin() -> None:
    with pytest.raises(TypeError, match="Mapping"):
        Record([("a", 1)])  # type: ignore[arg-type]

    with pytest.raises(TypeError, match="Origin"):
        Record({"a": 1}, origin="file.csv:1")  # type: ignore[arg-type]


def test_record_equality_preserves_type_and_key_order_distinctions() -> None:
    r_int = Record({"a": 1})
    r_float = Record({"a": 1.0})
    r_bool = Record({"a": True})

    assert r_int == Record({"a": 1})
    assert r_int != r_float
    assert r_int != r_bool
    assert r_float != r_bool
    assert Record({"a": 1, "b": 2}) != Record({"b": 2, "a": 1})
    assert Record({"a": 1}, Origin("f.csv", 1)) != Record(
        {"a": 1}, Origin("f.csv", 2)
    )
    assert Record({"a": 1}).__hash__ is None


def test_origin_validation_and_immutability() -> None:
    origin = Origin(source="data.csv", position=(2, 5))
    assert origin.source == "data.csv"
    assert origin.position == (2, 5)
    assert Origin(source=None, position=None) == Origin(None, None)

    with pytest.raises(FrozenInstanceError):
        origin.position = 3  # type: ignore[misc]

    with pytest.raises(TypeError):
        Origin(source="data.csv", position=True)

    with pytest.raises(TypeError):
        Origin(source="data.csv", position=(True, 2))

    with pytest.raises(ValueError):
        Origin(source="data.csv", position=0)

    with pytest.raises(ValueError):
        Origin(source="data.csv", position=(4, 2))

    with pytest.raises(ValueError):
        Origin(source="data.csv", position=(1, 2, 3))  # type: ignore[arg-type]

    with pytest.raises(ValueError):
        Origin(source="", position=1)

    with pytest.raises(TypeError):
        Origin(source=123, position=1)  # type: ignore[arg-type]


def test_exception_hierarchy_and_data_error_chaining() -> None:
    for exc_cls in (
        ConfigError,
        PlanError,
        PluginError,
        InputError,
        DataError,
        OutputError,
    ):
        assert issubclass(exc_cls, DataPipeError)
        assert issubclass(exc_cls, Exception)

    origin = Origin("sales.csv", 3)
    cause = ValueError("invalid literal for int()")
    try:
        try:
            raise cause
        except ValueError as raw_exc:
            raise DataError(
                "cannot parse price",
                reason="invalid_int",
                origin=origin,
            ) from raw_exc
    except DataError as err:
        assert str(err) == "cannot parse price"
        assert err.message == "cannot parse price"
        assert err.reason == "invalid_int"
        assert err.origin == origin
        assert err.__cause__ is cause

    with pytest.raises(ValueError):
        DataError("", reason="bad")
    with pytest.raises(ValueError):
        DataError("msg", reason="  ")
    with pytest.raises(TypeError):
        DataError("msg", reason="bad", origin="bad")  # type: ignore[arg-type]
