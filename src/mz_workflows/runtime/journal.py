"""Optional ordered input over the same proposal log as the workflow engine."""

import asyncio
import json
from collections.abc import Generator
from contextlib import closing
from pathlib import Path
from typing import LiteralString, cast
from uuid import uuid4

import psycopg
from psycopg.pq import TransactionStatus

from mz_workflows.runtime.install import bootstrap


def install(db: psycopg.Connection) -> None:
    """Install before defining application views that depend on the journal."""
    bootstrap(db)
    for sql in Path(__file__).with_suffix(".sql").read_text().split(";"):
        if sql.strip():
            db.execute(cast(LiteralString, sql))
    db.execute("RESET search_path")


def submit(db: psycopg.Connection, stream: str, request_id: str, body: str) -> str:
    """Submit without waiting for acceptance. The ordering feed must be live."""
    if not stream or not request_id or not isinstance(body, str):
        raise ValueError("expected a stream, request ID and text body")
    if not db.autocommit or db.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("submit requires an idle autocommit connection")
    # The initial prefix (zero) makes every existing binding a conflict,
    # including a same-timestamp winner or a checkpointed entry.
    ticket = uuid4().hex
    db.execute(
        "INSERT INTO mw.accesses VALUES (%s,0,'journal',%s,true,%s)",
        (ticket, json.dumps([stream, request_id]), body),
    )
    return ticket


def _append(db: psycopg.Connection, stream: str, request_id: str, body: str) -> int:
    """Wait on the permanent binding, which can outlive an individual verdict."""
    submit(db, stream, request_id, body)
    with db.cursor() as cursor:
        updates = cursor.stream(
            "SUBSCRIBE (SELECT ordinal,body FROM journal.entries WHERE stream=%s AND request_id=%s)",
            (stream, request_id),
        )
        with closing(cast(Generator, updates)) as changes:
            _, _, ordinal, existing = next(changes)
    if existing != body:
        raise ValueError("request already bound to a different body")
    return ordinal


async def append(db: psycopg.Connection, stream: str, request_id: str, body: str) -> int:
    """Submit then await the original one-based position on this connection."""
    return await asyncio.to_thread(_append, db, stream, request_id, body)


async def claim(db: psycopg.Connection, resource: str, request_id: str, claimant: str) -> bool:
    """Grant the first binding for this resource generation."""
    return await append(db, resource, request_id, claimant) == 1
