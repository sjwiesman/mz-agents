"""Install the trading views over replicated sources or local fixtures."""

from pathlib import Path
from typing import LiteralString, cast

import psycopg


def script(db: psycopg.Connection, name: str) -> None:
    for statement in Path(__file__).with_name(name).read_text().split(";"):
        if statement.strip():
            db.execute(cast(LiteralString, statement))


def inputs(db: psycopg.Connection) -> None:
    script(db, "inputs.sql")


def simulate(db: psycopg.Connection, fixture: str) -> None:
    script(db, "simulation.sql")
    script(db, fixture)
    inputs(db)
