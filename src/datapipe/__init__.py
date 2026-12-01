"""DataPipe core package exports (A1 shared foundation)."""

from __future__ import annotations

from datapipe.config import (
    OutputConfig,
    OutputType,
    PipelineConfig,
    SourceConfig,
    SourceType,
    parse_config,
)
from datapipe.errors import (
    ConfigError,
    DataError,
    DataPipeError,
    InputError,
    OutputError,
    PlanError,
    PluginError,
)
from datapipe.model import Origin, Record, Scalar
from datapipe.registry import Registration, StepValidator, TransformRegistry
from datapipe.runtime import (
    Mode,
    Reporter,
    RunContext,
    RunSummary,
    SkipEvent,
    StepSummary,
    process_records,
)
from datapipe.transforms.base import RowTransform

__all__ = [
    "ConfigError",
    "DataError",
    "DataPipeError",
    "InputError",
    "Mode",
    "Origin",
    "OutputConfig",
    "OutputError",
    "OutputType",
    "PipelineConfig",
    "PlanError",
    "PluginError",
    "Record",
    "Registration",
    "Reporter",
    "RowTransform",
    "RunContext",
    "RunSummary",
    "Scalar",
    "SkipEvent",
    "SourceConfig",
    "SourceType",
    "StepSummary",
    "StepValidator",
    "TransformRegistry",
    "parse_config",
    "process_records",
]
