"""Integrity checks for approved golden scenario fixtures in ``examples/``."""

from __future__ import annotations

import csv
import json
from collections.abc import Callable
from pathlib import Path


def test_sales_golden_files_exist_and_match_contract(examples_dir: Path) -> None:
    sales_dir = examples_dir / "sales"
    assert (sales_dir / "pipeline.yaml").is_file()

    with (sales_dir / "sales.csv").open("r", encoding="utf-8", newline="") as handle:
        rows = list(csv.reader(handle))
    assert len(rows) == 5
    assert rows[0] == ["date", "country", "product", "price", "quantity"]

    expected = json.loads((sales_dir / "expected.json").read_text(encoding="utf-8"))
    assert expected == [
        {"product": "A", "total": 600},
        {"product": "B", "total": 600},
    ]
    assert all(type(item["total"]) is int for item in expected)


def test_logs_golden_files_exist_and_match_contract(examples_dir: Path) -> None:
    logs_dir = examples_dir / "logs"
    assert (logs_dir / "pipeline.yaml").is_file()

    with (logs_dir / "logs.csv").open("r", encoding="utf-8", newline="") as handle:
        rows = list(csv.reader(handle))
    assert len(rows) == 7
    assert rows[0] == ["timestamp", "service", "level", "message"]

    expected = json.loads((logs_dir / "expected.json").read_text(encoding="utf-8"))
    assert expected == [
        {"service": "api", "count": 2},
        {"service": "worker", "count": 2},
    ]
    assert all(type(item["count"]) is int for item in expected)


def test_people_golden_files_exist_and_match_contract(examples_dir: Path) -> None:
    people_dir = examples_dir / "people"
    assert (people_dir / "pipeline.yaml").is_file()

    lines = (people_dir / "people.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 3
    parsed = [json.loads(line) for line in lines]
    assert [item["age"] for item in parsed] == [17, 25, 31]
    assert all(type(item["age"]) is int for item in parsed)

    with (people_dir / "expected.csv").open("r", encoding="utf-8", newline="") as handle:
        csv_rows = list(csv.reader(handle))
    assert csv_rows == [
        ["name", "email"],
        ["John Doe", "john.doe@example.com"],
        ["Jana Svobodova", "jana.svobodova@example.com"],
    ]


def test_scenario_copy_isolates_golden_directory(
    scenario_copy: Callable[[str], Path], examples_dir: Path
) -> None:
    copied_sales = scenario_copy("sales")
    assert copied_sales.is_dir()
    assert copied_sales != examples_dir / "sales"
    assert (copied_sales / "sales.csv").is_file()
    assert (copied_sales / "pipeline.yaml").is_file()
    assert (copied_sales / "expected.json").is_file()
