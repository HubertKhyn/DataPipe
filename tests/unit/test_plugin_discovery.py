"""Unit tests for per-run plugin discovery and import isolation (D4: P02, E10)."""

from __future__ import annotations

import sys
import textwrap
from pathlib import Path

import pytest

from datapipe.errors import PluginError
from datapipe.model import Record
from datapipe.plan import create_builtin_registry
from datapipe.plugins import load_plugins, register
from datapipe.plugins.discovery import plugin_files

HEADER = """\
from datapipe.model import Record
from datapipe.plugins import register
"""


def write_plugin(directory: Path, filename: str, body: str, *, header: bool = True) -> Path:
    path = directory / filename
    path.parent.mkdir(parents=True, exist_ok=True)
    text = (HEADER if header else "") + textwrap.dedent(body)
    path.write_text(text, encoding="utf-8")
    return path


def identity_plugin(step_name: str) -> str:
    return f"""
@register({step_name!r})
def plugin(record: Record) -> Record:
    return record.with_data(dict(record.data))
"""


def plugin_modules() -> set[str]:
    return {name for name in sys.modules if name.startswith("_datapipe_plugin_")}


# --- file selection -----------------------------------------------------------


def test_empty_existing_directory_is_valid_and_returns_a_new_registry(tmp_path: Path) -> None:
    base = create_builtin_registry()

    result = load_plugins(base, tmp_path)

    assert result is not base
    assert "filter" in result


def test_missing_directory_is_plugin_error(tmp_path: Path) -> None:
    with pytest.raises(PluginError, match="does not exist"):
        load_plugins(create_builtin_registry(), tmp_path / "missing")


def test_file_instead_of_directory_is_plugin_error(tmp_path: Path) -> None:
    path = write_plugin(tmp_path, "plugin.py", identity_plugin("x"))

    with pytest.raises(PluginError):
        load_plugins(create_builtin_registry(), path)


def test_only_direct_public_py_files_are_loaded(tmp_path: Path) -> None:
    write_plugin(tmp_path, "b_step.py", identity_plugin("b_step"))
    write_plugin(tmp_path, "a_step.py", identity_plugin("a_step"))
    explode = "raise RuntimeError('this file must not be imported')\n"
    write_plugin(tmp_path, "__init__.py", explode, header=False)
    write_plugin(tmp_path, "_helper.py", explode, header=False)
    write_plugin(tmp_path, ".hidden.py", explode, header=False)
    write_plugin(tmp_path, "notes.txt", explode, header=False)
    write_plugin(tmp_path, "sub/nested.py", explode, header=False)

    assert [p.name for p in plugin_files(tmp_path)] == ["a_step.py", "b_step.py"]
    registry = load_plugins(create_builtin_registry(), tmp_path)

    assert "a_step" in registry
    assert "b_step" in registry


def test_files_are_imported_in_name_order(tmp_path: Path) -> None:
    # Both files register the same name; the error names the second file in order.
    write_plugin(tmp_path, "b.py", identity_plugin("same"))
    write_plugin(tmp_path, "a.py", identity_plugin("same"))

    with pytest.raises(PluginError) as caught:
        load_plugins(create_builtin_registry(), tmp_path)

    assert "b.py" in str(caught.value)
    assert "Duplicate" in str(caught.value)


# --- fatal errors and staging ----------------------------------------------------


@pytest.mark.parametrize(
    ("body", "cause"),
    [
        ("def broken(:\n", SyntaxError),
        ("import module_that_does_not_exist\n", ImportError),
        ("raise ValueError('boom at import')\n", ValueError),
    ],
)
def test_broken_file_is_fatal_even_when_unused(
    tmp_path: Path, body: str, cause: type[BaseException]
) -> None:
    write_plugin(tmp_path, "a_good.py", identity_plugin("good"))
    broken = write_plugin(tmp_path, "z_broken.py", body, header=False)
    base = create_builtin_registry()

    with pytest.raises(PluginError) as caught:
        load_plugins(base, tmp_path)

    assert str(broken) in str(caught.value)
    assert isinstance(caught.value.__cause__, cause)
    assert "good" not in base  # nothing leaked into the registry we passed in


def test_duplicate_name_in_one_file_is_plugin_error(tmp_path: Path) -> None:
    write_plugin(tmp_path, "dup.py", identity_plugin("twice") + identity_plugin("twice"))

    with pytest.raises(PluginError, match="Duplicate"):
        load_plugins(create_builtin_registry(), tmp_path)


def test_plugin_cannot_override_builtin_step(tmp_path: Path) -> None:
    write_plugin(tmp_path, "evil.py", identity_plugin("filter"))
    base = create_builtin_registry()
    builtin_filter = base.get("filter")

    with pytest.raises(PluginError, match="built-in"):
        load_plugins(base, tmp_path)

    assert base.get("filter") is builtin_filter


def test_base_registry_is_never_modified_on_success(tmp_path: Path) -> None:
    write_plugin(tmp_path, "p.py", identity_plugin("extra"))
    base = create_builtin_registry()

    result = load_plugins(base, tmp_path)

    assert "extra" in result
    assert "extra" not in base


# --- isolation between runs ------------------------------------------------------


def test_register_outside_discovery_is_plugin_error() -> None:
    with pytest.raises(PluginError, match="plugins_dir"):

        @register("lonely")
        def lonely(record: Record) -> Record:
            return record


@pytest.mark.parametrize("name", ["", "  ", " padded", 5])
def test_register_rejects_invalid_names(name: object) -> None:
    with pytest.raises(PluginError):
        register(name)  # type: ignore[arg-type]


def test_two_runs_in_one_process_are_independent(tmp_path: Path) -> None:
    write_plugin(tmp_path, "p.py", identity_plugin("extra"))
    base = create_builtin_registry()

    first = load_plugins(base, tmp_path)
    second = load_plugins(base, tmp_path)

    assert first is not second
    assert first.get("extra") is not second.get("extra")  # file executed again


def test_sys_modules_and_context_are_cleaned_after_success_and_failure(tmp_path: Path) -> None:
    before = plugin_modules()
    good = tmp_path / "good"
    bad = tmp_path / "bad"
    write_plugin(good, "p.py", identity_plugin("extra"))
    write_plugin(bad, "p.py", "raise RuntimeError('boom')\n", header=False)

    load_plugins(create_builtin_registry(), good)
    with pytest.raises(PluginError):
        load_plugins(create_builtin_registry(), bad)

    assert plugin_modules() == before
    # The ContextVar was reset, so @register is again refused outside discovery.
    with pytest.raises(PluginError, match="plugins_dir"):
        register("after")(lambda record: record)


def test_nested_loading_from_inside_a_plugin_is_refused(tmp_path: Path) -> None:
    inner = tmp_path / "inner"
    inner.mkdir()
    outer = tmp_path / "outer"
    write_plugin(
        outer,
        "nested.py",
        f"""
from pathlib import Path
from datapipe.plan import create_builtin_registry
from datapipe.plugins import load_plugins
load_plugins(create_builtin_registry(), Path({str(inner)!r}))
""",
        header=False,
    )

    with pytest.raises(PluginError, match="another plugin"):
        load_plugins(create_builtin_registry(), outer)
