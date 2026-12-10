"""User plugins: the ``@register`` decorator and per-run discovery."""

from __future__ import annotations

from datapipe.plugins.api import register
from datapipe.plugins.discovery import load_plugins

__all__ = ["load_plugins", "register"]
