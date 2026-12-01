"""Generic per-run transform step registry without built-in step registrations."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeAlias

from datapipe.errors import PluginError

StepValidator: TypeAlias = Callable[[object, str], Any]

__all__ = ["Registration", "StepValidator", "TransformRegistry"]


@dataclass(frozen=True, slots=True)
class Registration:
    """Immutable registration entry for a built-in or plugin step validator."""

    name: str
    validator: StepValidator
    is_builtin: bool


class TransformRegistry:
    """Isolated registry mapping step names to their parameter validators."""

    __slots__ = ("_registrations",)

    def __init__(self) -> None:
        self._registrations: dict[str, Registration] = {}

    def register(
        self,
        name: str,
        validator: StepValidator,
        *,
        is_builtin: bool = False,
    ) -> None:
        """Register a step validator while protecting built-in and unique names."""
        if not isinstance(is_builtin, bool):
            raise TypeError(
                f"is_builtin must be a bool, got {type(is_builtin).__name__}"
            )

        if not isinstance(name, str) or not name.strip():
            message = "Step name must be a non-empty string"
            if is_builtin:
                if not isinstance(name, str):
                    raise TypeError(
                        f"Step name must be a str, got {type(name).__name__}"
                    )
                raise ValueError(message)
            raise PluginError(message)

        if not callable(validator):
            message = f"Validator for step {name!r} must be callable"
            if is_builtin:
                raise TypeError(message)
            raise PluginError(message)

        existing = self._registrations.get(name)
        if existing is not None:
            if not is_builtin:
                if existing.is_builtin:
                    raise PluginError(
                        f"Plugin cannot override built-in step {name!r}"
                    )
                raise PluginError(
                    f"Duplicate plugin registration for step {name!r}"
                )
            raise ValueError(f"Built-in step {name!r} is already registered")

        self._registrations[name] = Registration(
            name=name,
            validator=validator,
            is_builtin=is_builtin,
        )

    def get(self, name: str) -> Registration:
        """Return the Registration for name or raise KeyError if unknown."""
        try:
            return self._registrations[name]
        except KeyError:
            raise KeyError(f"Unknown transform step: {name!r}") from None

    def __contains__(self, name: object) -> bool:
        return isinstance(name, str) and name in self._registrations

    def clone_for_run(self) -> TransformRegistry:
        """Return an independent shallow copy of the registry for a single run."""
        clone = TransformRegistry()
        clone._registrations = dict(self._registrations)
        return clone
