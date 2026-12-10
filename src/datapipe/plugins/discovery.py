"""Per-run discovery and import of plugin files from ``plugins_dir`` (D4).

``load_plugins`` is the only entry point the runner uses. It never changes the
registry it gets: all plugins go into a fresh clone, which is returned only if
every file imported and registered successfully. On any failure the clone is
thrown away and ``PluginError`` is raised before any data source is opened.

Plugin files are ordinary trusted Python code running with the rights of the
process. Loading them is not a sandbox.
"""

from __future__ import annotations

import hashlib
import importlib.util
import sys
from pathlib import Path

from datapipe.errors import PluginError
from datapipe.plugins.api import collecting_into, ensure_not_loading
from datapipe.registry import TransformRegistry

__all__ = ["load_plugins", "plugin_files"]

_MODULE_PREFIX = "_datapipe_plugin_"


def plugin_files(plugins_dir: Path) -> list[Path]:
    """Return plugin files in ``plugins_dir`` sorted by file name.

    Only direct ``*.py`` files count. Files starting with ``_`` (``__init__.py``,
    private helpers) or ``.`` (hidden/editor files) and all subdirectories are
    ignored.
    """
    return sorted(
        (
            path
            for path in plugins_dir.iterdir()
            if path.suffix == ".py"
            and not path.name.startswith(("_", "."))
            and path.is_file()
        ),
        key=lambda path: path.name,
    )


def load_plugins(base_registry: TransformRegistry, plugins_dir: Path) -> TransformRegistry:
    """Import every plugin file and return a new registry with their steps added."""
    if not isinstance(base_registry, TransformRegistry):
        raise TypeError(
            f"base_registry must be a TransformRegistry, got {type(base_registry).__name__}"
        )
    if not isinstance(plugins_dir, Path):
        raise TypeError(f"plugins_dir must be a Path, got {type(plugins_dir).__name__}")
    ensure_not_loading()
    if not plugins_dir.is_dir():
        raise PluginError(f"plugins_dir {plugins_dir} does not exist or is not a directory")

    try:
        files = plugin_files(plugins_dir)
    except OSError as error:
        raise PluginError(f"Cannot list plugins_dir {plugins_dir}: {error}") from error

    working = base_registry.clone_for_run()
    for index, path in enumerate(files):
        _import_plugin_file(path, index, working)
    return working


def _import_plugin_file(path: Path, index: int, registry: TransformRegistry) -> None:
    """Execute one plugin file under a private module name, then forget the module."""
    resolved = path.resolve()
    digest = hashlib.sha256(str(resolved).encode("utf-8")).hexdigest()[:12]
    module_name = f"{_MODULE_PREFIX}{index:03d}_{digest}"

    spec = importlib.util.spec_from_file_location(module_name, resolved)
    if spec is None or spec.loader is None:
        raise PluginError(f"Cannot load plugin file {path}")
    module = importlib.util.module_from_spec(spec)

    previous = sys.modules.get(module_name)
    # The module must be in sys.modules while it runs (e.g. for dataclasses).
    sys.modules[module_name] = module
    try:
        with collecting_into(registry):
            spec.loader.exec_module(module)
    except PluginError as error:
        raise PluginError(f"Plugin file {path}: {error}") from error
    except Exception as error:
        raise PluginError(
            f"Cannot import plugin file {path}: {type(error).__name__}: {error}"
        ) from error
    finally:
        if previous is None:
            sys.modules.pop(module_name, None)
        else:
            sys.modules[module_name] = previous
