"""Input source protocols and streaming source implementations."""

from __future__ import annotations

from datapipe.sources.base import DataSource
from datapipe.sources.csv_source import CsvSource

__all__ = ["CsvSource", "DataSource"]
