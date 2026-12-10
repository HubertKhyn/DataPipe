"""Shared validation plugin: reject negative numeric values with DataError."""

from __future__ import annotations

import math

from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.plugins import register


@register("require_non_negative")
def require_non_negative(record: Record, *, column: str) -> Record:
    """Ensure ``column`` contains a finite number >= 0, returning a copied Record."""
    if column not in record.data:
        raise DataError(
            f"Column {column!r} missing in record",
            reason="missing_column",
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
    if value < 0:
        raise DataError(
            f"Column {column!r} must be non-negative, got {value!r}",
            reason="negative_value",
            origin=record.origin,
        )
    return record.with_data(dict(record.data))
