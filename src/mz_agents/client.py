"""Application-side access to a deployed engine: start cases, send events, answer
approvals, read results. All of it is plain SQL against the engine schema, so
any SQL client can do the same.
"""

from __future__ import annotations

from typing import Any

import psycopg
from psycopg.rows import dict_row

from mz_agents.runtime.deploy import DEFAULT_SCHEMA
from mz_agents.protocol import wire
from mz_agents.runtime.db import exact_json
from mz_agents.runtime.sqltext import ident
from mz_agents.sdk.jsonable import to_json


class Client:
    def __init__(self, url: str, schema: str = DEFAULT_SCHEMA) -> None:
        self.conn = psycopg.connect(url, autocommit=True, row_factory=dict_row)
        exact_json(self.conn)
        self.conn.execute(f"SET search_path = {ident(schema)}")

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    # -- cases -----------------------------------------------------------------

    def start(self, workflow: str, case_id: str, input: Any = None) -> None:
        """Starts a case of a workflow whose cases come from code."""
        if not case_id:
            raise ValueError("case_id must be non-empty: it is a component of every key of the case")
        # No input is SQL NULL, so the case has no input: key (not one holding JSON null).
        self.conn.execute("INSERT INTO started (workflow, case_id, input, at) VALUES (%s, %s, %s::jsonb, now())",
                          [workflow, case_id, None if input is None else wire.dumps(to_json(input))])

    def cancel(self, workflow: str, case_id: str) -> None:
        """Cancels a started case. Cases from a relation are cancelled by deleting their row."""
        self.conn.execute("DELETE FROM started WHERE workflow = %s AND case_id = %s", [workflow, case_id])

    def send(self, workflow: str, case_id: str, name: str, payload: Any = None) -> None:
        """Sends an event, read by the case with ctx.events(name)."""
        self.conn.execute("INSERT INTO events (workflow, case_id, name, payload, at) VALUES (%s, %s, %s, %s::jsonb, now())",
                          [workflow, case_id, name, wire.dumps(to_json(payload))])

    def result(self, workflow: str, case_id: str) -> dict | None:
        """{status: done|failed, output, error} once the case finished or failed, else None."""
        return self.conn.execute("SELECT status, output, error FROM case_results WHERE workflow = %s AND case_id = %s",
                                 [workflow, case_id]).fetchone()

    # -- people --------------------------------------------------------------------

    def approvals(self, queue: str | None = None) -> list[dict]:
        """The live review queue."""
        sql = "SELECT workflow, case_id, step, name, queue, fingerprint, show, material FROM approvals"
        if queue is None:
            return self.conn.execute(sql).fetchall()
        return self.conn.execute(sql + " WHERE queue = %s", [queue]).fetchall()

    def respond(self, fingerprint: str, outcome: str, *, approver: str, note: str | None = None,
                edited: Any = None, shown: Any = None) -> None:
        """Answers an approval. outcome is approved, rejected or edited."""
        if outcome not in ("approved", "rejected", "edited"):
            raise ValueError(f"outcome must be approved, rejected or edited, not {outcome!r}")
        self.conn.execute(
            "INSERT INTO approval_responses (fingerprint, outcome, note, approver, shown, edited, at) "
            "VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb, now())",
            [fingerprint, outcome, note, approver, wire.dumps(to_json(shown)), wire.dumps(to_json(edited))])

    # -- operators ------------------------------------------------------------------

    def pause(self, *, workflow: str | None = None, action: str = "*") -> None:
        """Holds matching effects at the gate. action '*' pauses every action."""
        self.conn.execute("INSERT INTO pauses (workflow, action) VALUES (%s, %s)", [workflow, action])

    def resume(self, *, workflow: str | None = None, action: str = "*") -> None:
        self.conn.execute("DELETE FROM pauses WHERE workflow IS NOT DISTINCT FROM %s AND action = %s", [workflow, action])

    def resolve_conflict(self, action: str, key: str, effect_id: str, *, resolver: str) -> None:
        self.conn.execute("INSERT INTO conflict_resolutions (action, key, effect_id, resolver, at) "
                          "VALUES (%s, %s, %s, %s, now())", [action, key, effect_id, resolver])
