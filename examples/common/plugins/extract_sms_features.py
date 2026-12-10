"""Shared plugin for ``sms``: extract message length and digit presence."""

from __future__ import annotations

from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.plugins import register


@register("extract_sms_features")
def extract_sms_features(
    record: Record,
    *,
    column: str = "message",
    length_col: str = "msg_length",
    has_digits_col: str = "has_digits",
) -> Record:
    """Add ``length_col`` (char count) and ``has_digits_col`` (0/1) from ``column``."""
    if column not in record.data:
        raise DataError(
            f"Column {column!r} missing in record",
            reason="missing_column",
            origin=record.origin,
        )
    for target_col in (length_col, has_digits_col):
        if target_col in record.data:
            raise DataError(
                f"Target column {target_col!r} already exists in record",
                reason="column_collision",
                origin=record.origin,
            )

    value = record.data[column]
    if not isinstance(value, str):
        raise DataError(
            f"Column {column!r} must contain text, got {type(value).__name__}",
            reason="invalid_type",
            origin=record.origin,
        )

    data = dict(record.data)
    data[length_col] = len(value)
    data[has_digits_col] = 1 if any(ch.isdigit() for ch in value) else 0
    return record.with_data(data)
