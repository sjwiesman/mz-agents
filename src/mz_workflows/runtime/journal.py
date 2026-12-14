"""Optional local input log. Only trusted application writers may append."""

from pathlib import Path
from typing import Final, LiteralString, cast

import psycopg
from psycopg.pq import TransactionStatus

# The head and duplicate check must be inside the same read-then-write
# statement. A separate client-side check would race another connection.
SELECT_NEXT: Final = """
    SELECT %(stream)s::text, %(request)s::text, %(body)s::text,
           coalesce((SELECT last_ordinal FROM journal.heads WHERE stream = %(stream)s), 0) + 1
    WHERE NOT EXISTS (
        SELECT 1 FROM journal.entries
        WHERE stream = %(stream)s AND request_id = %(request)s
    )
"""


def install(db: psycopg.Connection) -> None:
    """Create the optional journal in an empty namespace."""
    for sql in Path(__file__).with_suffix(".sql").read_text().split(";"):
        if sql.strip():
            db.execute(cast(LiteralString, sql))


def append(db: psycopg.Connection, stream: str, request_id: str, body: str) -> int:
    """Return a durable one-based position. Retry uncertain results with the same ID and body."""
    if not stream or not request_id or not isinstance(body, str):
        raise ValueError("expected a stream, request ID and text body")
    if not db.autocommit or db.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("append requires an idle autocommit connection")
    row = db.execute(
        "INSERT INTO journal.records " + SELECT_NEXT + " RETURNING ordinal",
        {"stream": stream, "request": request_id, "body": body},
    ).fetchone()
    if row:
        return row[0]
    # The original entry is immutable, even if another append wins the
    # race to the next position before this lookup runs.
    existing = db.execute(
        "SELECT ordinal, body FROM journal.entries WHERE stream = %s AND request_id = %s",
        (stream, request_id),
    ).fetchone()
    if not existing:
        raise RuntimeError("journal binding unavailable")
    if existing[1] != body:
        raise ValueError("request already bound to a different body")
    return existing[0]


def claim(db: psycopg.Connection, resource: str, request_id: str, claimant: str) -> bool:
    """Grant the first request for this resource generation. Reserve the stream for claims."""
    return append(db, resource, request_id, claimant) == 1
