"""Root configuration model, pure root validation, and UTF-8 YAML loader."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, TypeAlias

import yaml

from datapipe.errors import ConfigError
from datapipe.runtime import Mode

SourceType: TypeAlias = Literal["csv", "jsonl"]
OutputType: TypeAlias = Literal["csv", "json"]

_ROOT_ALLOWED_KEYS: frozenset[str] = frozenset(
    {"source", "steps", "output", "mode", "plugins_dir"}
)
_ROOT_REQUIRED_KEYS: tuple[str, ...] = ("source", "steps", "output")
_SOURCE_ALLOWED_KEYS: frozenset[str] = frozenset({"type", "file"})
_OUTPUT_ALLOWED_KEYS: frozenset[str] = frozenset({"type", "file"})
_VALID_SOURCE_TYPES: frozenset[str] = frozenset({"csv", "jsonl"})
_VALID_OUTPUT_TYPES: frozenset[str] = frozenset({"csv", "json"})
_VALID_MODES: frozenset[str] = frozenset({"strict", "skip"})

__all__ = [
    "OutputConfig",
    "OutputType",
    "PipelineConfig",
    "SourceConfig",
    "SourceType",
    "load_config",
    "parse_config",
]


@dataclass(frozen=True, slots=True)
class SourceConfig:
    """Validated source configuration (path remains unresolved user text)."""

    type: SourceType
    file: str


@dataclass(frozen=True, slots=True)
class OutputConfig:
    """Validated output configuration (path remains unresolved user text)."""

    type: OutputType
    file: str


@dataclass(frozen=True, slots=True)
class PipelineConfig:
    """Validated root configuration with unparsed steps delegated to PlanBuilder."""

    source: SourceConfig
    output: OutputConfig
    steps: object
    plugins_dir: str | None
    mode: Mode
    config_path: Path


def _require_mapping(value: object, path: str) -> Mapping[str, object]:
    """Validate that value is a mapping with string keys."""
    if not isinstance(value, Mapping):
        raise ConfigError(
            f"{path}: expected a mapping, got {type(value).__name__}"
        )
    for key in value:
        if not isinstance(key, str):
            raise ConfigError(
                f"{path}: all keys must be strings, got {type(key).__name__}"
            )
    return value


def _reject_unknown_keys(
    mapping: Mapping[str, object],
    allowed: frozenset[str],
    prefix: str,
) -> None:
    """Raise ConfigError listing the first unknown key with its exact config path."""
    unknown = sorted(key for key in mapping if key not in allowed)
    if unknown:
        key = unknown[0]
        full_path = f"{prefix}.{key}" if prefix else key
        raise ConfigError(f"{full_path}: unknown configuration key")


def _require_non_empty_str(value: object, path: str) -> str:
    """Validate that value is a non-empty, non-whitespace string."""
    if not isinstance(value, str):
        raise ConfigError(
            f"{path}: expected a non-empty string, got {type(value).__name__}"
        )
    if not value.strip():
        raise ConfigError(f"{path}: must be a non-empty string")
    return value


def _parse_source(raw: object) -> SourceConfig:
    mapping = _require_mapping(raw, "source")
    _reject_unknown_keys(mapping, _SOURCE_ALLOWED_KEYS, "source")

    if "type" not in mapping:
        raise ConfigError("source.type: missing required key")
    if "file" not in mapping:
        raise ConfigError("source.file: missing required key")

    source_type = mapping["type"]
    if not isinstance(source_type, str) or source_type not in _VALID_SOURCE_TYPES:
        raise ConfigError(
            f"source.type: expected 'csv' or 'jsonl', got {source_type!r}"
        )
    source_file = _require_non_empty_str(mapping["file"], "source.file")
    return SourceConfig(type=source_type, file=source_file)  # type: ignore[arg-type]


def _parse_output(raw: object) -> OutputConfig:
    mapping = _require_mapping(raw, "output")
    _reject_unknown_keys(mapping, _OUTPUT_ALLOWED_KEYS, "output")

    if "type" not in mapping:
        raise ConfigError("output.type: missing required key")
    if "file" not in mapping:
        raise ConfigError("output.file: missing required key")

    output_type = mapping["type"]
    if not isinstance(output_type, str) or output_type not in _VALID_OUTPUT_TYPES:
        raise ConfigError(
            f"output.type: expected 'csv' or 'json', got {output_type!r}"
        )
    output_file = _require_non_empty_str(mapping["file"], "output.file")
    return OutputConfig(type=output_type, file=output_file)  # type: ignore[arg-type]


def parse_config(raw: object, config_path: Path) -> PipelineConfig:
    """Validate the raw decoded configuration root without performing file I/O."""
    if not isinstance(config_path, Path):
        raise TypeError(
            f"config_path must be a Path, got {type(config_path).__name__}"
        )
    resolved_config_path = config_path.resolve(strict=False)

    root = _require_mapping(raw, "config")
    _reject_unknown_keys(root, _ROOT_ALLOWED_KEYS, "")

    for required_key in _ROOT_REQUIRED_KEYS:
        if required_key not in root:
            raise ConfigError(f"{required_key}: missing required root key")

    source = _parse_source(root["source"])
    output = _parse_output(root["output"])

    if "mode" in root:
        raw_mode = root["mode"]
        if not isinstance(raw_mode, str) or raw_mode not in _VALID_MODES:
            raise ConfigError(
                f"mode: expected 'strict' or 'skip', got {raw_mode!r}"
            )
        mode: Mode = raw_mode  # type: ignore[assignment]
    else:
        mode = "strict"

    if "plugins_dir" in root and root["plugins_dir"] is not None:
        plugins_dir: str | None = _require_non_empty_str(
            root["plugins_dir"], "plugins_dir"
        )
    else:
        plugins_dir = None

    return PipelineConfig(
        source=source,
        output=output,
        steps=root["steps"],
        plugins_dir=plugins_dir,
        mode=mode,
        config_path=resolved_config_path,
    )


def load_config(path: Path) -> PipelineConfig:
    """Read a UTF-8 YAML configuration file with safe_load and validate its root."""
    if not isinstance(path, Path):
        raise TypeError(f"path must be a Path, got {type(path).__name__}")
    resolved_path = path.resolve(strict=False)
    try:
        raw_text = resolved_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ConfigError(
            f"Cannot read configuration file {resolved_path}: {exc}"
        ) from exc

    try:
        raw_data = yaml.safe_load(raw_text)
    except yaml.YAMLError as exc:
        raise ConfigError(
            f"Invalid YAML in {resolved_path}: {exc}"
        ) from exc

    return parse_config(raw_data, resolved_path)
