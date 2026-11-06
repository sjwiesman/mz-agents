"""Application-side access to a deployed engine: start cases, send events, answer
approvals, read results. All of it is plain SQL against the engine schema, so
any SQL client can do the same.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

import psycopg
from psycopg.rows import dict_row

from mz_agents.runtime.deploy import DEFAULT_SCHEMA
from mz_agents.protocol import wire
from mz_agents.runtime.db import exact_json
from mz_agents.runtime.sqltext import ident
from mz_agents.sdk.declarations import Workflow
from mz_agents.sdk.jsonable import to_json

Response = Literal["approved", "rejected", "edited"]


@dataclass(frozen=True)
class CaseResult:
    """How a case ended."""

    status: Literal["done", "failed"]
    output: Any = None
    error: Any = None


@dataclass(frozen=True)
class ApprovalRequest:
    """A live request for a person's decision, from `ctx.approval`."""

    workflow: str
    case_id: str
    step: str
    name: str
    queue: str
    fingerprint: str
    show: Any
    material: Any


APPROVAL_COLUMNS = "workflow, case_id, step, name, queue, fingerprint, show, material"


def name_of(workflow: Workflow | str) -> str:
    return workflow if isinstance(workflow, str) else workflow.name


def fingerprint_of(approval: ApprovalRequest | str) -> str:
    return approval if isinstance(approval, str) else approval.fingerprint


def check_case_id(case_id: str) -> None:
    if not case_id:
        raise ValueError("case_id must be non-empty: it is a component of every key of the case")


def check_response(outcome: str) -> None:
    if outcome not in ("approved", "rejected", "edited"):
        raise ValueError(f"outcome must be approved, rejected or edited, not {outcome!r}")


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

    def start(self, workflow: Workflow | str, case_id: str, input: Any = None) -> None:
        """Starts a case of a workflow whose cases come from code."""
        check_case_id(case_id)
        # No input is SQL NULL, so the case has no input: key (not one holding JSON null).
        self.conn.execute("INSERT INTO started (workflow, case_id, input, at) VALUES (%s, %s, %s::jsonb, now())",
                          [name_of(workflow), case_id, None if input is None else wire.dumps(to_json(input))])

    def cancel(self, workflow: Workflow | str, case_id: str) -> None:
        """Cancels a started case. Cases from a relation are cancelled by deleting their row."""
        self.conn.execute("DELETE FROM started WHERE workflow = %s AND case_id = %s", [name_of(workflow), case_id])

    def send(self, workflow: Workflow | str, case_id: str, name: str, payload: Any = None) -> None:
        """Sends an event, read by the case with ctx.events(name)."""
        self.conn.execute("INSERT INTO events (workflow, case_id, name, payload, at) VALUES (%s, %s, %s, %s::jsonb, now())",
                          [name_of(workflow), case_id, name, wire.dumps(to_json(payload))])

    def result(self, workflow: Workflow | str, case_id: str) -> CaseResult | None:
        """How the case ended, or None while it is still running."""
        row = self.conn.execute("SELECT status, output, error FROM case_results WHERE workflow = %s AND case_id = %s",
                                [name_of(workflow), case_id]).fetchone()
        return None if row is None else CaseResult(**row)

    # -- people --------------------------------------------------------------------

    def approvals(self, queue: str | None = None) -> list[ApprovalRequest]:
        """The live review queue, optionally of one queue."""
        sql = f"SELECT {APPROVAL_COLUMNS} FROM approvals"
        rows = self.conn.execute(sql) if queue is None else self.conn.execute(sql + " WHERE queue = %s", [queue])
        return [ApprovalRequest(**r) for r in rows.fetchall()]

    def respond(self, approval: ApprovalRequest | str, outcome: Response, *, approver: str,
                note: str | None = None, edited: Any = None, shown: Any = None) -> None:
        """Answers an approval (an ApprovalRequest or its fingerprint)."""
        check_response(outcome)
        self.conn.execute(
            "INSERT INTO approval_responses (fingerprint, outcome, note, approver, shown, edited, at) "
            "VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb, now())",
            [fingerprint_of(approval), outcome, note, approver, wire.dumps(to_json(shown)),
             wire.dumps(to_json(edited))])

    # -- operators ------------------------------------------------------------------

    def pause(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None:
        """Holds matching effects at the gate. action '*' pauses every action."""
        self.conn.execute("INSERT INTO pauses (workflow, action) VALUES (%s, %s)",
                          [None if workflow is None else name_of(workflow), action])

    def resume(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None:
        self.conn.execute("DELETE FROM pauses WHERE workflow IS NOT DISTINCT FROM %s AND action = %s",
                          [None if workflow is None else name_of(workflow), action])

    def resolve_conflict(self, action: str, key: str, effect_id: str, *, resolver: str) -> None:
        self.conn.execute("INSERT INTO conflict_resolutions (action, key, effect_id, resolver, at) "
                          "VALUES (%s, %s, %s, %s, now())", [action, key, effect_id, resolver])
