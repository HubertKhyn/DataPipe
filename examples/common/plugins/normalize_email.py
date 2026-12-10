"""Reference plugin for the ``people`` scenario: normalises one e-mail column.

It only applies ``strip().lower()`` to the given column. It does not check
whether the address is valid and touches no other column.
"""

from __future__ import annotations

from datapipe.errors import DataError
from datapipe.model import Record
from datapipe.plugins import register


@register("normalize_email")
def normalize_email(record: Record, *, column: str) -> Record:
    """Return a new record whose ``column`` is stripped and lower-cased."""
    if column not in record.data:
        raise DataError(
            f"Column {column!r} missing in record",
            reason="missing_column",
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
    data[column] = value.strip().lower()
    return record.with_data(data)
