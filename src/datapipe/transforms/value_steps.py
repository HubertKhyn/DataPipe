"""Value-level transforms: map operations and calculate bridge."""

from __future__ import annotations

from collections.abc import Iterator
import math

from datapipe.errors import DataError
from datapipe.model import Origin, Record, Scalar
from datapipe.plan.steps import CalculateStep, MapStep
from datapipe.runtime import RunContext, process_records
from datapipe.transforms.base import RowTransform
from datapipe.transforms.expression import make_calculate_transform

__all__ = [
    "make_calculate_transform",
    "make_map_transform",
]


def _validate_step_index(step_index: int) -> int:
    if isinstance(step_index, bool) or not isinstance(step_index, int):
        raise TypeError(
            f"step_index must be an int (not bool), got {type(step_index).__name__}"
        )
    if step_index < 1:
        raise ValueError(f"step_index must be >= 1, got {step_index}")
    return step_index


def _convert_scalar(value: Scalar, op: str, origin: Origin | None) -> Scalar:
    if value is None:
        raise DataError(
            f"Cannot apply {op!r} to null value",
            reason="null_value",
            origin=origin,
        )

    if op == "to_int":
        if isinstance(value, bool):
            raise DataError(
                "Cannot convert bool to int in map 'to_int'",
                reason="invalid_conversion",
                origin=origin,
            )
        if isinstance(value, int):
            return value
        if isinstance(value, str):
            stripped = value.strip()
            try:
                return int(stripped)
            except ValueError as exc:
                raise DataError(
                    f"Cannot parse integer from string {value!r}",
                    reason="invalid_conversion",
                    origin=origin,
                ) from exc
        raise DataError(
            f"Map 'to_int' expects int or integer string, got {type(value).__name__}",
            reason="invalid_conversion",
            origin=origin,
        )

    if op == "to_float":
        if isinstance(value, bool):
            raise DataError(
                "Cannot convert bool to float in map 'to_float'",
                reason="invalid_conversion",
                origin=origin,
            )
        if isinstance(value, float):
            if not math.isfinite(value):
                raise DataError(
                    f"Non-finite float {value!r} not allowed",
                    reason="non_finite_number",
                    origin=origin,
                )
            return value
        if isinstance(value, int):
            try:
                result = float(value)
            except OverflowError as exc:
                raise DataError(
                    "Integer value overflowed float range in map 'to_float'",
                    reason="non_finite_result",
                    origin=origin,
                ) from exc
            if not math.isfinite(result):
                raise DataError(
                    "Float conversion produced non-finite result",
                    reason="non_finite_result",
                    origin=origin,
                )
            return result
        if isinstance(value, str):
            stripped = value.strip()
            try:
                result = float(stripped)
            except ValueError as exc:
                raise DataError(
                    f"Cannot parse float from string {value!r}",
                    reason="invalid_conversion",
                    origin=origin,
                ) from exc
            except OverflowError as exc:
                raise DataError(
                    f"Float string {value!r} overflowed float range",
                    reason="non_finite_result",
                    origin=origin,
                ) from exc
            if not math.isfinite(result):
                raise DataError(
                    f"Parsed float {value!r} is not finite",
                    reason="non_finite_number",
                    origin=origin,
                )
            return result
        raise DataError(
            f"Unsupported value type {type(value).__name__} for 'to_float'",
            reason="invalid_conversion",
            origin=origin,
        )

    if op == "to_string":
        if not isinstance(value, str):
            raise DataError(
                f"Map 'to_string' requires a string value, got {type(value).__name__}",
                reason="invalid_string",
                origin=origin,
            )
        return value

    if not isinstance(value, str):
        raise DataError(
            f"Map operation {op!r} requires a string value, got {type(value).__name__}",
            reason="invalid_string",
            origin=origin,
        )

    if op == "lower":
        return value.lower()
    if op == "upper":
        return value.upper()
    if op == "strip":
        return value.strip()

    raise AssertionError(f"Unhandled map operation: {op!r}")


def make_map_transform(step: MapStep, step_index: int) -> RowTransform:
    """Build a lazy map transform updating a column in-place."""
    _validate_step_index(step_index)

    def _apply(record: Record) -> Record:
        if step.column not in record.data:
            raise DataError(
                f"Column {step.column!r} missing in record",
                reason="missing_column",
                origin=record.origin,
            )
        converted = _convert_scalar(record.data[step.column], step.operation, record.origin)
        updated = dict(record.data)
        updated[step.column] = converted
        return record.with_data(updated)

    def _transform(upstream: Iterator[Record], context: RunContext) -> Iterator[Record]:
        return process_records(upstream, context, _apply)

    return _transform


def build_calculate_transform(step: CalculateStep, step_index: int) -> RowTransform:
    """Delegate calculate step execution to expression.make_calculate_transform."""
    return make_calculate_transform(step, step_index)