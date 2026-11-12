"""Engine SQL reads time only from Materialize's logical clock: `mz_now()` in a read, or a time read with
it and bound into a write. A wall-clock function would compare a process clock with the logical times the
runs, seals and facts are stamped with."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from mz_agents.runtime.schema import EngineSchema
from tests.runtime.test_schema import manifest

ROOT = Path(__file__).resolve().parents[2]

WALL_CLOCK = re.compile(
    r"(?<![\w.])(now|clock_timestamp|statement_timestamp|transaction_timestamp|timeofday)\s*\("
    r"|(?<![\w.])(current_timestamp|localtimestamp)\b",
    re.IGNORECASE,
)


def sql_files() -> list[Path]:
    return sorted((ROOT / "src/mz_agents/runtime/sql").rglob("*.sql"))


def python_files() -> list[Path]:
    return sorted([*(ROOT / "src/mz_agents").rglob("*.py"), *(ROOT / "scripts").glob("*.py")])


def string_literals(path: Path) -> list[tuple[int, str]]:
    """Every string constant in the module, f-string parts included, with its line."""
    tree = ast.parse(path.read_text(), filename=str(path))
    return [
        (node.lineno, node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]


@pytest.mark.parametrize(
    ("text", "wall"),
    [
        ("now()", True),
        ("at < NOW () - x", True),
        ("SELECT CURRENT_TIMESTAMP", True),
        ("clock_timestamp()", True),
        ("localtimestamp", True),
        ("mz_now()", False),
        ("logical_now()", False),
        ("self._now()", False),
        ("datetime.now()", False),
    ],
)
def test_wall_clock_pattern(text: str, wall: bool) -> None:
    assert bool(WALL_CLOCK.search(text)) is wall


def test_engine_sql_files_use_logical_time() -> None:
    assert sql_files()
    hits = [
        f"{path.relative_to(ROOT)}:{n}: {line.strip()}"
        for path in sql_files()
        for n, line in enumerate(path.read_text().splitlines(), 1)
        if WALL_CLOCK.search(line)
    ]
    assert hits == []


def test_runtime_sql_strings_use_logical_time() -> None:
    hits = [
        f"{path.relative_to(ROOT)}:{n}: {text.strip()[:120]}"
        for path in python_files()
        for n, text in string_literals(path)
        if WALL_CLOCK.search(text)
    ]
    assert hits == []


def test_rendered_engine_sql_uses_logical_time() -> None:
    schema = EngineSchema.from_manifests([manifest()])
    for sql in (schema.tables_sql(), schema.views_sql(), schema.maintenance_sql()):
        assert WALL_CLOCK.search(sql) is None


def test_maintenance_binds_its_logical_time() -> None:
    """The pass's time is bound once, before any statement that reads it."""
    steps = EngineSchema.from_manifests([manifest()]).maintenance_statements(1_700_000_000_000)
    bound = [(n, params) for n, (_, params) in enumerate(steps) if params is not None]
    assert bound == [(2, ["1700000000000"])]
    assert steps[2][0].startswith("INSERT INTO maintenance_clock")
    readers = [n for n, (stmt, _) in enumerate(steps) if "FROM maintenance_clock" in stmt]
    assert readers and min(readers) > 2
    assert steps[-1][0] == "DROP TABLE maintenance_clock"
