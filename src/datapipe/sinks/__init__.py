"""Output sinks and the shared atomic file writer."""

from __future__ import annotations

from datapipe.sinks.atomic import atomic_write
from datapipe.sinks.base import DataSink
from datapipe.sinks.csv_sink import CsvSink
from datapipe.sinks.json_sink import JsonSink

__all__ = ["CsvSink", "DataSink", "JsonSink", "atomic_write"]
