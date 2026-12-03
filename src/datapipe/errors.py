"""Typed exception hierarchy for DataPipe."""

from __future__ import annotations

from datapipe.model import Origin

__all__ = [
    "ConfigError",
    "DataError",
    "DataPipeError",
    "InputError",
    "OutputError",
    "PlanError",
    "PluginError",
]


class DataPipeError(Exception):
    """Base class for all expected, user-facing DataPipe errors."""


class ConfigError(DataPipeError):
    """Invalid configuration file or root configuration structure."""


class PlanError(DataPipeError):
    """Invalid pipeline plan, step parameters, expression syntax, or schema."""


class PluginError(DataPipeError):
    """Plugin discovery, registration, or runtime contract violation."""


class InputError(DataPipeError):
    """Fatal input I/O, encoding, or unrecoverable source format error."""


class DataError(DataPipeError):
    """Localized row-level data error that may be skipped in skip mode."""

    def __init__(
        self,
        message: str,
        *,
        reason: str,
        origin: Origin | None = None,
    ) -> None:
        if not isinstance(message, str) or not message.strip():
            raise ValueError("DataError message must be a non-empty string")
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("DataError reason must be a non-empty string")
        if origin is not None and not isinstance(origin, Origin):
            raise TypeError(
                f"DataError origin must be Origin or None, got {type(origin).__name__}"
            )
        super().__init__(message)
        self.message: str = message
        self.reason: str = reason
        self.origin: Origin | None = origin


class OutputError(DataPipeError):
    """Fatal output I/O, atomic replace, or unresolvable output schema error."""
