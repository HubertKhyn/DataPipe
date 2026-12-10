"""Shared plugin for ``countries``: classify GDP per capita into income tiers."""

from __future__ import annotations

import math

from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.plugins import register


def _tier_for_gdpp(gdpp: int | float) -> str:
    if gdpp < 2000:
        return "Low"
    if gdpp < 10000:
        return "Lower-Middle"
    if gdpp < 25000:
        return "Upper-Middle"
    return "High"


@register("classify_income_tier")
def classify_income_tier(
    record: Record,
    *,
    column: str = "gdpp",
    target: str = "income_tier",
) -> Record:
    """Add ``target`` income tier derived from numeric ``column`` (GDP per capita)."""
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
    if value < 0:
        raise DataError(
            f"Column {column!r} must be non-negative, got {value!r}",
            reason="invalid_value",
            origin=record.origin,
        )

    data = dict(record.data)
    data[target] = _tier_for_gdpp(value)
    return record.with_data(data)
