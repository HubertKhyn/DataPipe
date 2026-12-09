"""Pipeline compilation, lazy execution chain, source/sink factories, and Runner."""

from __future__ import annotations

from collections.abc import Iterator
import importlib
from pathlib import Path

from datapipe.config import OutputConfig, PipelineConfig, SourceConfig
from datapipe.errors import ConfigError, PlanError, PluginError
from datapipe.model import Record
from datapipe.plan import (
    AggregateStep,
    CalculateStep,
    FilterStep,
    GroupStep,
    LimitStep,
    MapStep,
    PlanBuilder,
    PluginDefinition,
    RemoveDuplicatesStep,
    RenameStep,
    SelectStep,
    SortStep,
    ValidatedPlan,
    create_builtin_registry,
    derive_output_schema,
)
from datapipe.registry import TransformRegistry
from datapipe.runtime import Reporter, RunContext, RunSummary
from datapipe.sinks import CsvSink, DataSink, JsonSink
from datapipe.sources import CsvSource, DataSource, JsonlSource
from datapipe.transforms.base import RowTransform
from datapipe.transforms.dedup import make_remove_duplicates_transform
from datapipe.transforms.expression import make_calculate_transform
from datapipe.transforms.group_step import make_group_aggregate_transform
from datapipe.transforms.row_steps import (
    make_filter_transform,
    make_limit_transform,
    make_rename_transform,
    make_select_transform,
)
from datapipe.transforms.sort_step import make_sort_transform
from datapipe.transforms.value_steps import make_map_transform

__all__ = [
    "Execution",
    "Runner",
    "SinkFactory",
    "SourceFactory",
    "resolve_config_path",
]


def resolve_config_path(raw_path: str, config_path: Path) -> Path:
    """Resolve a user path relative to config_path.parent without changing CWD."""
    if not isinstance(raw_path, str) or not raw_path.strip():
        raise ConfigError("Configured path must be a non-empty string")
    if not isinstance(config_path, Path):
        raise TypeError(
            f"config_path must be a Path, got {type(config_path).__name__}"
        )
    base_dir = config_path.resolve(strict=False).parent
    candidate = Path(raw_path)
    resolved = candidate if candidate.is_absolute() else base_dir / candidate
    return resolved.resolve(strict=False)


class SourceFactory:
    """Single dispatch point creating a lazy DataSource from SourceConfig."""

    @staticmethod
    def create(config: SourceConfig, config_path: Path) -> DataSource:
        if not isinstance(config, SourceConfig):
            raise TypeError(
                f"config must be a SourceConfig, got {type(config).__name__}"
            )
        source_path = resolve_config_path(config.file, config_path)
        if config.type == "csv":
            return CsvSource(source_path)
        if config.type == "jsonl":
            return JsonlSource(source_path)
        raise ConfigError(
            f"source.type: unsupported source type {config.type!r}"
        )


class SinkFactory:
    """Single dispatch point creating an atomic DataSink from OutputConfig."""

    @staticmethod
    def create(config: OutputConfig, config_path: Path) -> DataSink:
        if not isinstance(config, OutputConfig):
            raise TypeError(
                f"config must be an OutputConfig, got {type(config).__name__}"
            )
        output_path = resolve_config_path(config.file, config_path)
        if config.type == "csv":
            return CsvSink(output_path)
        if config.type == "json":
            return JsonSink(output_path)
        raise ConfigError(
            f"output.type: unsupported output type {config.type!r}"
        )


def _compile_steps(
    plan: ValidatedPlan,
) -> tuple[tuple[int, str, RowTransform], ...]:
    """Compile ValidatedPlan steps into lazy RowTransforms with group+aggregate fusion."""
    steps = plan.steps
    compiled: list[tuple[int, str, RowTransform]] = []
    idx = 0
    total = len(steps)

    while idx < total:
        step = steps[idx]
        step_index = idx + 1

        if isinstance(step, FilterStep):
            compiled.append(
                (step_index, "filter", make_filter_transform(step, step_index))
            )
            idx += 1
        elif isinstance(step, SelectStep):
            compiled.append(
                (step_index, "select", make_select_transform(step, step_index))
            )
            idx += 1
        elif isinstance(step, RenameStep):
            compiled.append(
                (step_index, "rename", make_rename_transform(step, step_index))
            )
            idx += 1
        elif isinstance(step, MapStep):
            compiled.append(
                (step_index, "map", make_map_transform(step, step_index))
            )
            idx += 1
        elif isinstance(step, CalculateStep):
            compiled.append(
                (
                    step_index,
                    "calculate",
                    make_calculate_transform(step, step_index),
                )
            )
            idx += 1
        elif isinstance(step, RemoveDuplicatesStep):
            compiled.append(
                (
                    step_index,
                    "remove_duplicates",
                    make_remove_duplicates_transform(step, step_index),
                )
            )
            idx += 1
        elif isinstance(step, SortStep):
            compiled.append(
                (step_index, "sort", make_sort_transform(step, step_index))
            )
            idx += 1
        elif isinstance(step, LimitStep):
            compiled.append(
                (step_index, "limit", make_limit_transform(step, step_index))
            )
            idx += 1
        elif isinstance(step, GroupStep):
            if idx + 1 >= total or not isinstance(
                steps[idx + 1], AggregateStep
            ):
                raise PlanError(
                    f"steps[{idx}].group: must be immediately followed by 'aggregate'"
                )
            agg_step = steps[idx + 1]
            assert isinstance(agg_step, AggregateStep)
            agg_index = idx + 2
            compiled.append(
                (
                    agg_index,
                    "aggregate",
                    make_group_aggregate_transform(
                        step, agg_step, step_index, agg_index
                    ),
                )
            )
            idx += 2
        elif isinstance(step, AggregateStep):
            raise PlanError(
                f"steps[{idx}].aggregate: standalone 'aggregate' without preceding 'group'"
            )
        elif isinstance(step, PluginDefinition):
            try:
                transform = step.factory(step, step_index)
            except PluginError:
                raise
            except Exception as exc:
                raise PluginError(
                    f"Plugin {step.name!r} factory failed at steps[{idx}]: {exc}"
                ) from exc
            if not callable(transform):
                raise PluginError(
                    f"Plugin {step.name!r} factory did not return a callable RowTransform"
                )
            compiled.append((step_index, step.name, transform))
            idx += 1
        else:
            raise PlanError(
                f"steps[{idx}]: unsupported validated step type {type(step).__name__}"
            )

    return tuple(compiled)


class _CloseOnceIterator(Iterator[Record]):
    """Pass-through iterator wrapper guaranteeing close() invokes inner.close() once."""

    __slots__ = ("_inner", "_closed")

    def __init__(self, inner: Iterator[Record]) -> None:
        self._inner: Iterator[Record] = inner
        self._closed: bool = False

    def __iter__(self) -> _CloseOnceIterator:
        return self

    def __next__(self) -> Record:
        return next(self._inner)

    def throw(self, *args: object) -> Record:
        throw_fn = getattr(self._inner, "throw", None)
        if callable(throw_fn):
            return throw_fn(*args)  # type: ignore[no-any-return]
        if args and isinstance(args[0], BaseException):
            raise args[0]
        raise TypeError("Wrapped iterator does not support throw()")

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        close_fn = getattr(self._inner, "close", None)
        if callable(close_fn):
            close_fn()


class Execution:
    """Encapsulated, lazy iterator chain with schema derivation and idempotent close."""

    __slots__ = ("_source", "_plan", "_compiled_steps", "_iterators", "_stream", "_closed")

    def __init__(self, source: DataSource, plan: ValidatedPlan) -> None:
        if not isinstance(plan, ValidatedPlan):
            raise TypeError(
                f"plan must be a ValidatedPlan, got {type(plan).__name__}"
            )
        self._source: DataSource = source
        self._plan: ValidatedPlan = plan
        self._compiled_steps: tuple[tuple[int, str, RowTransform], ...] = (
            _compile_steps(plan)
        )
        self._iterators: list[Iterator[Record]] = []
        self._stream: Iterator[Record] | None = None
        self._closed: bool = False

    def output_schema(self) -> tuple[str, ...] | None:
        """Derive output schema statically first, reading source.header() only if needed."""
        static_schema = derive_output_schema(None, self._plan.steps)
        if static_schema is not None:
            return static_schema
        source_header = self._source.header()
        if source_header is None:
            return None
        return derive_output_schema(source_header, self._plan.steps)

    def records(self, context: RunContext) -> Iterator[Record]:
        """Build and return the lazy record stream without consuming any record."""
        if not isinstance(context, RunContext):
            raise TypeError(
                f"context must be a RunContext, got {type(context).__name__}"
            )
        if self._closed:
            raise RuntimeError("Execution is already closed")
        if self._stream is not None:
            return self._stream

        source_context = context.child_for_step(0, "input")
        current: Iterator[Record] = _CloseOnceIterator(
            self._source.read(source_context)
        )
        iterators: list[Iterator[Record]] = [current]

        for step_index, step_name, transform in self._compiled_steps:
            step_context = context.child_for_step(step_index, step_name)
            current = _CloseOnceIterator(transform(current, step_context))
            iterators.append(current)

        self._iterators = iterators
        self._stream = current
        return current

    def close(self) -> None:
        """Idempotently close all iterators in reverse order (downstream back to source)."""
        if self._closed:
            return
        self._closed = True
        first_error: BaseException | None = None
        for iterator in reversed(self._iterators):
            close_fn = getattr(iterator, "close", None)
            if callable(close_fn):
                try:
                    close_fn()
                except BaseException as exc:
                    if first_error is None:
                        first_error = exc
        if first_error is not None:
            raise first_error


def _load_plugins(
    base_registry: TransformRegistry,
    plugins_dir: Path,
) -> TransformRegistry:
    """Lazily invoke datapipe.plugins.discovery.load_plugins when plugins_dir is configured."""
    try:
        module = importlib.import_module("datapipe.plugins.discovery")
    except ModuleNotFoundError as exc:
        raise PluginError(
            "Plugin discovery is not available ('datapipe.plugins.discovery' is missing)"
        ) from exc

    loader = getattr(module, "load_plugins", None)
    if not callable(loader):
        raise PluginError(
            "Plugin discovery module does not expose callable 'load_plugins'"
        )
    result = loader(base_registry, plugins_dir)
    if not isinstance(result, TransformRegistry):
        raise PluginError(
            f"load_plugins must return a TransformRegistry, got {type(result).__name__}"
        )
    return result


class Runner:
    """Single orchestration entry point executing one PipelineConfig end-to-end."""

    @staticmethod
    def execute(
        config: PipelineConfig,
        *,
        registry: TransformRegistry | None = None,
        reporter: Reporter | None = None,
    ) -> RunSummary:
        if not isinstance(config, PipelineConfig):
            raise TypeError(
                f"config must be a PipelineConfig, got {type(config).__name__}"
            )

        if registry is None:
            per_run_registry = create_builtin_registry().clone_for_run()
        else:
            if not isinstance(registry, TransformRegistry):
                raise TypeError(
                    f"registry must be a TransformRegistry or None, got {type(registry).__name__}"
                )
            per_run_registry = registry.clone_for_run()

        context = RunContext.create(config.mode, reporter=reporter)

        if config.plugins_dir is not None:
            resolved_plugins_dir = resolve_config_path(
                config.plugins_dir, config.config_path
            )
            per_run_registry = _load_plugins(
                per_run_registry, resolved_plugins_dir
            )

        plan = PlanBuilder().build(config.steps, per_run_registry)

        source_path = resolve_config_path(config.source.file, config.config_path)
        output_path = resolve_config_path(config.output.file, config.config_path)
        if source_path == output_path:
            raise ConfigError(
                f"Input and output must not refer to the same file: {source_path}"
            )

        source = SourceFactory.create(config.source, config.config_path)
        sink = SinkFactory.create(config.output, config.config_path)
        execution = Execution(source, plan)

        try:
            schema = execution.output_schema()
            stream = execution.records(context)
            sink_context = context.child_for_step(0, "output")
            return sink.write_stream(stream, schema, sink_context)
        finally:
            execution.close()
