"""Plugin pro scénář ``enrollees``: kategorizace let praxe do skupin."""

from __future__ import annotations

import math

from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.plugins import register


def _classify_experience(years: int | float) -> str:
    """Map numeric years of experience to Czech skill-level labels."""
    if years <= 2:
        return "Začátečník"
    if years <= 7:
        return "Mírně pokročilý"
    if years <= 15:
        return "Pokročilý"
    return "Expert"


@register("categorize_experience")
def categorize_experience(
    record: Record,
    *,
    column: str = "experience",
    target: str = "experience_category",
) -> Record:
    """Add ``target`` category derived from numeric ``column`` (years of experience)."""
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
    data[target] = _classify_experience(value)
    return record.with_data(data)
