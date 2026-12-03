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
from datapipe.transforms.expression import (
    CalculateStepProtocol,
    CompiledExpression,
    Number,
    checked_add,
    checked_divide,
    checked_multiply,
    checked_subtract,
    make_calculate_transform,
    parse_expression,
    require_finite_number,
)

__all__ = [
    "CalculateStepProtocol",
    "CompiledExpression",
    "ConfigError",
    "DataError",
    "DataPipeError",
    "InputError",
    "Mode",
    "Number",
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
    "checked_add",
    "checked_divide",
    "checked_multiply",
    "checked_subtract",
    "make_calculate_transform",
    "parse_expression",
    "process_records",
    "require_finite_number",
]
