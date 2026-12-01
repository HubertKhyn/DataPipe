"""Core immutable data model for DataPipe records and their origins."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import TypeAlias, TypeGuard

Scalar: TypeAlias = str | int | float | bool | None

__all__ = ["Origin", "Record", "Scalar"]


def _is_non_bool_int(value: object) -> TypeGuard[int]:
    """Return True when value is an int and not a bool."""
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_positive_int(value: object, field_name: str) -> int:
    """Validate that value is a 1-based non-bool integer."""
    if not _is_non_bool_int(value):
        raise TypeError(
            f"{field_name} must be an int (not bool), got {type(value).__name__}"
        )
    if value < 1:
        raise ValueError(f"{field_name} must be >= 1, got {value}")
    return value


def _validate_scalar(value: object, key: str) -> Scalar:
    """Validate that value is a flat, finite DataPipe scalar."""
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(
                f"Record value for column {key!r} must be a finite float, got {value!r}"
            )
        return value
    raise TypeError(
        f"Record value for column {key!r} must be a flat scalar, got {type(value).__name__}"
    )


def _validate_record_data(data: Mapping[str, Scalar]) -> dict[str, Scalar]:
    """Copy and validate a record mapping into a fresh plain dictionary."""
    if not isinstance(data, Mapping):
        raise TypeError(
            f"Record data must be a Mapping, got {type(data).__name__}"
        )
    copied: dict[str, Scalar] = {}
    for key, value in data.items():
        if not isinstance(key, str):
            raise TypeError(
                f"Record column names must be str, got {type(key).__name__}"
            )
        if not key.strip():
            raise ValueError("Record column names must be non-empty strings")
        copied[key] = _validate_scalar(value, key)
    return copied


@dataclass(frozen=True, slots=True)
class Origin:
    """Immutable provenance metadata for a record, separated from data columns."""

    source: str | None
    position: int | tuple[int, int] | None

    def __post_init__(self) -> None:
        if self.source is not None:
            if not isinstance(self.source, str):
                raise TypeError(
                    f"Origin.source must be str or None, got {type(self.source).__name__}"
                )
            if not self.source.strip():
                raise ValueError("Origin.source must be a non-empty string")

        if self.position is not None:
            if _is_non_bool_int(self.position):
                _validate_positive_int(self.position, "Origin.position")
            elif isinstance(self.position, tuple):
                if len(self.position) != 2:
                    raise ValueError(
                        f"Origin.position tuple must contain 2 items, got {len(self.position)}"
                    )
                start, end = self.position
                start_int = _validate_positive_int(start, "Origin.position[0]")
                end_int = _validate_positive_int(end, "Origin.position[1]")
                if end_int < start_int:
                    raise ValueError(
                        f"Origin.position range end ({end_int}) must be >= start ({start_int})"
                    )
            else:
                raise TypeError(
                    "Origin.position must be a positive int, (start, end) tuple, or None, "
                    f"got {type(self.position).__name__}"
                )


class Record:
    """Immutable flat mapping of column names to scalars with separate Origin metadata."""

    __slots__ = ("_data", "_data_view", "_origin")
    __hash__ = None  # type: ignore[assignment]

    def __init__(
        self,
        data: Mapping[str, Scalar],
        origin: Origin | None = None,
    ) -> None:
        if origin is not None and not isinstance(origin, Origin):
            raise TypeError(
                f"Record origin must be Origin or None, got {type(origin).__name__}"
            )
        self._data: dict[str, Scalar] = _validate_record_data(data)
        self._data_view: Mapping[str, Scalar] = MappingProxyType(self._data)
        self._origin: Origin | None = origin

    @property
    def data(self) -> Mapping[str, Scalar]:
        """Read-only view of the record's column data."""
        return self._data_view

    @property
    def origin(self) -> Origin | None:
        """Provenance metadata associated with this record, if any."""
        return self._origin

    def with_data(self, data: Mapping[str, Scalar]) -> Record:
        """Return a new validated Record with updated data and the same Origin."""
        return Record(data, origin=self._origin)

    @classmethod
    def synthetic(
        cls,
        data: Mapping[str, Scalar],
        *,
        step_index: int,
        group_position: int,
    ) -> Record:
        """Create an aggregated record carrying a synthetic step/group Origin."""
        validated_step = _validate_positive_int(step_index, "step_index")
        validated_position = _validate_positive_int(
            group_position, "group_position"
        )
        origin = Origin(
            source=f"step:{validated_step}:aggregate",
            position=validated_position,
        )
        return cls(data, origin=origin)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Record):
            return NotImplemented
        if self._origin != other._origin:
            return False
        if len(self._data) != len(other._data):
            return False
        return all(
            left_key == right_key
            and type(left_val) is type(right_val)
            and left_val == right_val
            for (left_key, left_val), (right_key, right_val) in zip(
                self._data.items(), other._data.items(), strict=True
            )
        )

    def __repr__(self) -> str:
        return f"Record(data={self._data!r}, origin={self._origin!r})"
