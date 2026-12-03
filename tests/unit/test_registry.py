"""Unit tests for datapipe.registry and top-level A1 package exports."""

from __future__ import annotations

from dataclasses import FrozenInstanceError
import pytest

import datapipe
from datapipe.errors import PluginError
from datapipe.registry import Registration, TransformRegistry


def _dummy_validator(raw: object, path: str) -> tuple[object, str]:
    return (raw, path)


def test_registry_register_get_contains_and_immutability() -> None:
    registry = TransformRegistry()
    registry.register("filter", _dummy_validator, is_builtin=True)
    registry.register("normalize_email", _dummy_validator)

    assert "filter" in registry
    assert "normalize_email" in registry
    assert "missing" not in registry

    builtin_reg = registry.get("filter")
    plugin_reg = registry.get("normalize_email")

    assert builtin_reg == Registration(
        name="filter", validator=_dummy_validator, is_builtin=True
    )
    assert plugin_reg == Registration(
        name="normalize_email", validator=_dummy_validator, is_builtin=False
    )

    with pytest.raises(FrozenInstanceError):
        builtin_reg.is_builtin = False  # type: ignore[misc]

    with pytest.raises(KeyError):
        registry.get("missing")


def test_registry_clone_for_run_is_isolated_between_runs() -> None:
    base = TransformRegistry()
    base.register("filter", _dummy_validator, is_builtin=True)

    run1 = base.clone_for_run()
    run2 = base.clone_for_run()

    run1.register("plugin_a", _dummy_validator)
    run2.register("plugin_b", _dummy_validator)
    base.register("select", _dummy_validator, is_builtin=True)

    assert "plugin_a" in run1
    assert "plugin_b" not in run1
    assert "select" not in run1

    assert "plugin_b" in run2
    assert "plugin_a" not in run2
    assert "select" not in run2

    assert "plugin_a" not in base
    assert "plugin_b" not in base
    assert "select" in base


def test_registry_rejects_duplicates_and_plugin_override_of_builtin() -> None:
    registry = TransformRegistry()
    registry.register("filter", _dummy_validator, is_builtin=True)
    registry.register("custom", _dummy_validator)

    with pytest.raises(PluginError, match="built-in"):
        registry.register("filter", _dummy_validator, is_builtin=False)

    with pytest.raises(PluginError, match="Duplicate"):
        registry.register("custom", _dummy_validator, is_builtin=False)

    with pytest.raises(ValueError, match="already registered"):
        registry.register("filter", _dummy_validator, is_builtin=True)


@pytest.mark.parametrize("bad_name", ["", "   ", None, 123, True])
def test_registry_rejects_invalid_names(bad_name: object) -> None:
    registry = TransformRegistry()

    with pytest.raises(PluginError):
        registry.register(bad_name, _dummy_validator, is_builtin=False)  # type: ignore[arg-type]

    expected_exc = TypeError if not isinstance(bad_name, str) else ValueError
    with pytest.raises(expected_exc):
        registry.register(bad_name, _dummy_validator, is_builtin=True)  # type: ignore[arg-type]


@pytest.mark.parametrize("bad_validator", [None, "not_callable", 42, {}])
def test_registry_rejects_non_callable_validator(bad_validator: object) -> None:
    registry = TransformRegistry()

    with pytest.raises(PluginError):
        registry.register("custom", bad_validator, is_builtin=False)  # type: ignore[arg-type]

    with pytest.raises(TypeError):
        registry.register("filter", bad_validator, is_builtin=True)  # type: ignore[arg-type]


def test_registry_rejects_non_bool_is_builtin() -> None:
    registry = TransformRegistry()
    with pytest.raises(TypeError, match="is_builtin"):
        registry.register("filter", _dummy_validator, is_builtin=1)  # type: ignore[arg-type]


def test_top_level_datapipe_exports() -> None:
    for symbol in (
        "ConfigError",
        "DataError",
        "DataPipeError",
        "InputError",
        "Origin",
        "OutputConfig",
        "OutputError",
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
        "StepSummary",
        "TransformRegistry",
        "parse_config",
        "process_records",
    ):
        assert hasattr(datapipe, symbol), f"Missing export: {symbol}"
