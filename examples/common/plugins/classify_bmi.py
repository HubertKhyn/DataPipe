"""Shared plugin for ``diabetes``: classify BMI into WHO weight categories."""

from __future__ import annotations

import math

from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.plugins import register


def _bmi_category(bmi: int | float) -> str:
    if bmi < 18.5:
        return "Underweight"
    if bmi < 25.0:
        return "Normal"
    if bmi < 30.0:
        return "Overweight"
    return "Obese"


@register("classify_bmi")
def classify_bmi(
    record: Record,
    *,
    column: str = "BMI",
    target: str = "bmi_category",
) -> Record:
    """Add WHO ``target`` category from positive ``column`` (rejecting BMI <= 0)."""
    if column not in record.data:
        raise DataError(
            f"Column {column!r} missing in record",
            reason="missing_column",
            origin=record.origin,
        )
    if target in record.data:
        raise DataError(
            f"Target column {target!r} already exists in record",
            reason="column_collision",
            origin=record.origin,
        )
    value = record.data[column]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DataError(
            f"Column {column!r} must be a number, got {type(value).__name__}",
            reason="invalid_type",
            origin=record.origin,
        )
    if isinstance(value, float) and not math.isfinite(value):
        raise DataError(
            f"Column {column!r} must be finite, got {value!r}",
            reason="non_finite_number",
            origin=record.origin,
        )
    if value <= 0:
        raise DataError(
            f"Column {column!r} must be > 0, got {value!r}",
            reason="invalid_bmi",
            origin=record.origin,
        )

    data = dict(record.data)
    data[target] = _bmi_category(value)
    return record.with_data(data)
