"""An isolated database for insert traces and indexed SQL assertions."""

from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import LiteralString, cast
from uuid import uuid4

import psycopg
from psycopg import sql


@contextmanager
def scratch(url: str, *scripts: str) -> Generator[psycopg.Connection]:
    name = f"trace_{uuid4().hex}"
    ident = sql.Identifier(name)
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(ident))
        try:
            with psycopg.connect(url, dbname=name, autocommit=True) as conn:
                for script in scripts:
                    ddl = Path(__file__).with_name(script).read_text()
                    for statement in ddl.split(";"):
                        if statement.strip():
                            conn.execute(cast(LiteralString, statement))
                yield conn
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} CASCADE").format(ident))


def insert(conn: psycopg.Connection, table: str, rows: list[tuple]) -> None:
    if rows:
        values = sql.SQL(",").join(sql.SQL("({})").format(sql.SQL(",").join(map(sql.Literal, row))) for row in rows)
        conn.execute(sql.SQL("INSERT INTO {} VALUES {}").format(sql.Identifier(table), values))
