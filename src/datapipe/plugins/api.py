"""Public plugin API: the ``@register`` decorator, its checks and the step adapter (D4).

A plugin is a plain function in a ``.py`` file inside ``plugins_dir``::

    from datapipe.model import Record
    from datapipe.plugins import register

    @register("normalize_email")
    def normalize_email(record: Record, *, column: str) -> Record:
        ...

Rules checked when the file is loaded (violations are ``PluginError``):

* exactly one positional parameter (the record), everything after it is
  keyword-only (``*,``); no ``*args``/``**kwargs``; no ``async`` or generator;
* a return annotation, if present, must be ``Record``;
* the name is unique and does not override a built-in step.

``@register`` writes only into the registry of the ``load_plugins`` call that
is currently importing the file (a ``ContextVar``). Used anywhere else it
raises ``PluginError`` instead of filling some hidden global list.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from types import MappingProxyType
from typing import TypeVar

from datapipe.errors import DataError, PluginError
from datapipe.model import Record, Scalar
from datapipe.plan.steps import (
    PluginDefinition,
    plan_error,
    reject_unknown_keys,
    require_finite_scalar,
    require_mapping,
)
from datapipe.registry import TransformRegistry
from datapipe.runtime import RunContext, process_records
from datapipe.transforms.base import RowTransform

__all__ = [
    "PluginSpec",
    "collecting_into",
    "ensure_not_loading",
    "inspect_plugin",
    "make_plugin_transform",
    "register",
]

F = TypeVar("F", bound=Callable[..., object])

_active_registry: ContextVar[TransformRegistry | None] = ContextVar(
    "datapipe_plugin_registry", default=None
)

_POSITIONAL_KINDS = (
    inspect.Parameter.POSITIONAL_ONLY,
    inspect.Parameter.POSITIONAL_OR_KEYWORD,
)


@dataclass(frozen=True, slots=True)
class PluginSpec:
    """Checked description of one plugin function."""

    name: str
    function: Callable[..., object]
    required: frozenset[str]
    optional: frozenset[str]


def register(name: str) -> Callable[[F], F]:
    """Register the decorated function as pipeline step ``name`` for the current run."""
    if not isinstance(name, str) or not name.strip() or name != name.strip():
        raise PluginError(
            f"Plugin name must be a non-empty string without surrounding spaces, got {name!r}"
        )

    def decorator(function: F) -> F:
        registry = _active_registry.get()
        if registry is None:
            raise PluginError(
                f"@register({name!r}) works only inside a plugin file that DataPipe "
                "loads from plugins_dir"
            )
        spec = inspect_plugin(name, function)
        registry.register(name, _make_validator(spec), is_builtin=False)
        return function

    return decorator


def ensure_not_loading() -> None:
    """Refuse plugin loading started from inside a plugin file (not re-entrant)."""
    if _active_registry.get() is not None:
        raise PluginError("Plugins cannot be loaded while another plugin is being loaded")


@contextmanager
def collecting_into(registry: TransformRegistry) -> Iterator[None]:
    """Make ``@register`` write into ``registry`` for the duration of the block."""
    if not isinstance(registry, TransformRegistry):
        raise TypeError(
            f"registry must be a TransformRegistry, got {type(registry).__name__}"
        )
    ensure_not_loading()
    token = _active_registry.set(registry)
    try:
        yield
    finally:
        _active_registry.reset(token)


def inspect_plugin(name: str, function: object) -> PluginSpec:
    """Check the plugin function's signature and describe its parameters."""
    if not callable(function):
        raise PluginError(f"Plugin {name!r} must be a function, got {type(function).__name__}")
    if (
        inspect.iscoroutinefunction(function)
        or inspect.isasyncgenfunction(function)
        or inspect.isgeneratorfunction(function)
    ):
        raise PluginError(f"Plugin {name!r} must be a plain synchronous function")
    try:
        signature = inspect.signature(function)
    except (TypeError, ValueError) as error:
        raise PluginError(f"Cannot inspect plugin {name!r}: {error}") from error

    parameters = list(signature.parameters.values())
    if not parameters or parameters[0].kind not in _POSITIONAL_KINDS:
        raise PluginError(
            f"Plugin {name!r} must take the record as its first positional parameter"
        )
    required: set[str] = set()
    optional: set[str] = set()
    for parameter in parameters[1:]:
        if parameter.kind is not inspect.Parameter.KEYWORD_ONLY:
            raise PluginError(
                f"Plugin {name!r}: parameter {parameter.name!r} must be keyword-only "
                "(write '*,' after the record parameter; *args and **kwargs are not allowed)"
            )
        if parameter.default is inspect.Parameter.empty:
            required.add(parameter.name)
        else:
            optional.add(parameter.name)

    annotation = signature.return_annotation
    if not _is_record_annotation(annotation):
        raise PluginError(
            f"Plugin {name!r} must be annotated to return Record, got {annotation!r}"
        )
    return PluginSpec(
        name=name,
        function=function,
        required=frozenset(required),
        optional=frozenset(optional),
    )


def _is_record_annotation(annotation: object) -> bool:
    """Accept no annotation, the ``Record`` class, or the string ``"Record"``."""
    if annotation is inspect.Signature.empty or annotation is Record:
        return True
    # With ``from __future__ import annotations`` the annotation is a string.
    return isinstance(annotation, str) and annotation.rsplit(".", 1)[-1] == "Record"


def _make_validator(spec: PluginSpec) -> Callable[[object, str], PluginDefinition]:
    """Build the YAML parameter validator stored in the TransformRegistry."""
    allowed = spec.required | spec.optional

    def validate(raw: object, config_path: str) -> PluginDefinition:
        mapping = require_mapping(raw, config_path)
        reject_unknown_keys(mapping, allowed, config_path)
        missing = sorted(spec.required.difference(key for key in mapping if isinstance(key, str)))
        if missing:
            raise plan_error(
                config_path, f"missing required plugin parameter(s) {missing}"
            )
        # Values stay exactly as YAML gave them; annotations do not convert them.
        params: dict[str, Scalar] = {
            str(key): require_finite_scalar(value, f"{config_path}.{key}")
            for key, value in mapping.items()
        }
        return PluginDefinition(
            name=spec.name,
            params=MappingProxyType(params),
            factory=_make_factory(spec),
        )

    return validate


def _make_factory(spec: PluginSpec) -> Callable[[PluginDefinition, int], RowTransform]:
    """The factory keeps the function itself, so no global lookup is needed later."""

    def factory(definition: PluginDefinition, step_index: int) -> RowTransform:
        return make_plugin_transform(spec.function, definition, step_index)

    return factory


def make_plugin_transform(
    function: Callable[..., object],
    definition: PluginDefinition,
    step_index: int,
) -> RowTransform:
    """Wrap a plugin function as a lazy row transform with contract checks.

    * ``DataError`` raised by the plugin is a normal row error (strict/skip).
    * Any other exception, or a result that is not a *new* ``Record`` with the
      *same* ``Origin``, is ``PluginError``: a bug in the plugin, never a
      skipped row.
    """
    if isinstance(step_index, bool) or not isinstance(step_index, int):
        raise TypeError(f"step_index must be an int, got {type(step_index).__name__}")
    if step_index < 1:
        raise ValueError(f"step_index must be >= 1, got {step_index}")
    name = definition.name
    kwargs: Mapping[str, Scalar] = dict(definition.params)
    where = f"Plugin {name!r} (step {step_index})"

    def apply(record: Record) -> Record:
        try:
            result = function(record, **kwargs)
        except (DataError, PluginError):
            raise
        except Exception as error:
            raise PluginError(
                f"{where} failed with {type(error).__name__}: {error}"
            ) from error
        if not isinstance(result, Record):
            raise PluginError(f"{where} must return a Record, got {type(result).__name__}")
        if result is record:
            raise PluginError(
                f"{where} must return a new Record (use record.with_data(...))"
            )
        if result.origin != record.origin:
            raise PluginError(
                f"{where} changed the record origin; use record.with_data(...) to keep it"
            )
        return result

    def transform(upstream: Iterator[Record], context: RunContext) -> Iterator[Record]:
        return process_records(upstream, context, apply)

    return transform
