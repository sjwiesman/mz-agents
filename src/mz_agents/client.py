"""Application-side access to a deployed engine: start cases, send events, answer
approvals, read results, and pause or unblock effects. All of it is plain SQL
against the engine schema, so any SQL client can do the same.

    with Client("postgresql://materialize@localhost:6875/materialize") as client:
        client.start("assistant", "conv-1", {"user": "Dana"})
        client.send("assistant", "conv-1", "message", {"text": "Hi"})
        for req in client.approvals("refunds"):
            client.respond(req, "approved", approver="ann", shown=req.show)
        print(client.result("assistant", "conv-1"))

Every write is visible to the runtime as soon as Materialize ingests it. None
of these calls waits for the workflow to react.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

import psycopg
from psycopg.rows import dict_row

from mz_agents.runtime.deploy import DEFAULT_SCHEMA
from mz_agents.protocol import wire
from mz_agents.runtime.db import READ_AT_SQL, exact_json
from mz_agents.runtime.sqltext import ident
from mz_agents.sdk.declarations import Workflow
from mz_agents.sdk.jsonable import to_json

Response = Literal["approved", "rejected", "edited"]


@dataclass(frozen=True)
class CaseResult:
    """A case's result, from `Client.result` or `Simulation.result`.

    status "done": a step called `ctx.finish()`, and `output` is its return value.
    status "failed": the latest run of some step raised, and `error` describes
    it. A failed case is not final: it re-runs when anything that run read
    changes, so it may later succeed.
    """

    status: Literal["done", "failed"]
    output: Any = None
    error: Any = None


@dataclass(frozen=True)
class ApprovalRequest:
    """An open request for a person's decision, from `ctx.approval`. Answer it
    with `respond`.

    `name` and `step` identify the request within its case, and `queue` is the
    queue the step chose. `show` is what to show the reviewer, and `material` is
    the part of it the answer binds to. `fingerprint` identifies the request:
    if the step changes the material, the request is replaced by a new one with
    another fingerprint, and answers to the old one are ignored.
    """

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
    """A connection to a deployed engine, for applications and operators.

    `url` is a Materialize connection URL, and `schema` the engine schema the
    runtime deployed. Use it as a context manager, or call `close`.
    """

    def __init__(self, url: str, schema: str = DEFAULT_SCHEMA) -> None:
        self.conn = psycopg.connect(url, autocommit=True, row_factory=dict_row)
        exact_json(self.conn)
        self.conn.execute(f"SET search_path = {ident(schema)}")

    def close(self) -> None:
        self.conn.close()

    def _now(self) -> str:
        """The logical time now, which stamps every row the client writes, so an answer's time and a
        deadline are compared on one clock."""
        return str(next(iter(self.conn.execute(READ_AT_SQL).fetchone().values())))

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def start(self, workflow: Workflow | str, case_id: str, input: Any = None) -> None:
        """Starts the case `case_id` of a workflow whose cases come from code (one
        without `wf.cases`). `input` (any JSON-able value, or None for no input)
        is the first step's input. Raises ValueError for an empty case_id.

        To start a case of a workflow with a case relation, insert a row into
        that relation instead."""
        check_case_id(case_id)
        # None is SQL NULL, so the case has no input key at all, rather than one holding JSON null.
        self.conn.execute("INSERT INTO started (workflow, case_id, input, at) VALUES (%s, %s, %s::jsonb, "
                          "%s::text::mz_timestamp)",
                          [name_of(workflow), case_id, None if input is None else wire.dumps(to_json(input)),
                           self._now()])

    def cancel(self, workflow: Workflow | str, case_id: str) -> None:
        """Cancels a running case started with `start`. A case from a relation is
        cancelled by deleting its row instead.

        Effects not yet admitted are withdrawn. Effects already admitted are not
        undone: a `@wf.revisit` handler of the step that declared them sees them
        and can compensate.

        A finished case is sealed, and neither this nor deleting its row changes
        it: it keeps its result and its effects. There is no operator cancel for a
        finished case."""
        self.conn.execute("DELETE FROM started WHERE workflow = %s AND case_id = %s", [name_of(workflow), case_id])

    def send(self, workflow: Workflow | str, case_id: str, name: str, payload: Any = None) -> None:
        """Sends an event named `name` to a case. `payload` is any JSON-able value.
        Steps read it with `ctx.events(name)`, and the step that reads events of
        that name re-runs."""
        self.conn.execute("INSERT INTO events (workflow, case_id, name, payload, at) VALUES (%s, %s, %s, %s::jsonb, "
                          "%s::text::mz_timestamp)",
                          [name_of(workflow), case_id, name, wire.dumps(to_json(payload)), self._now()])

    def result(self, workflow: Workflow | str, case_id: str) -> CaseResult | None:
        """The case's result (see CaseResult), or None while it has neither
        finished nor failed. A case finishes when the runtime seals it, shortly
        after a step that called `ctx.finish()` returns and only if that step's
        reads still hold. A case that never calls `ctx.finish()` has no "done"
        result."""
        row = self.conn.execute("SELECT status, output, error FROM case_results WHERE workflow = %s AND case_id = %s",
                                [name_of(workflow), case_id]).fetchone()
        return None if row is None else CaseResult(**row)

    def approvals(self, queue: str | None = None) -> list[ApprovalRequest]:
        """The open approval requests, of every queue or of `queue`, in no particular
        order. A request leaves the list once answered, when its step stops
        asking for it, or when its case finishes."""
        sql = f"SELECT {APPROVAL_COLUMNS} FROM approvals"
        rows = self.conn.execute(sql) if queue is None else self.conn.execute(sql + " WHERE queue = %s", [queue])
        return [ApprovalRequest(**r) for r in rows.fetchall()]

    def respond(self, approval: ApprovalRequest | str, outcome: Response, *, approver: str,
                note: str | None = None, edited: Any = None, shown: Any = None) -> None:
        """Answers an approval request, given as an ApprovalRequest or its fingerprint.

        `outcome` is "approved", "rejected" or "edited" (raises ValueError
        otherwise). With "edited", pass the reviewer's replacement for `show` as
        `edited`. The step receives it as `Decision.edited`. `approver` names who
        answered, and `note` is optional free text. `shown` is what the reviewer
        was actually shown, recorded for audit only.

        A later answer to the same request replaces an earlier one. An answer to
        a request the step has since replaced (its material changed) has no
        effect."""
        check_response(outcome)
        self.conn.execute(
            "INSERT INTO approval_responses (fingerprint, outcome, note, approver, shown, edited, at) "
            "VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s::text::mz_timestamp)",
            [fingerprint_of(approval), outcome, note, approver, wire.dumps(to_json(shown)),
             wire.dumps(to_json(edited)), self._now()])

    def rollout(self, workflow: Workflow | str, live: str, *, canary: str | None = None, canary_percent: int = 0,
                drain: bool = False) -> None:
        """Chooses which code version runs the cases of `workflow`. Every case runs
        `live`, except `canary_percent` percent of cases, picked by case ID, which
        run `canary`. Moving a case to another version re-runs its steps on that
        version. With `drain`, cases already started keep their current version.
        Workflows with no rollout run whatever version the runtime serves."""
        self.conn.execute("INSERT INTO rollout (workflow, live, canary, canary_percent, drain, at) "
                          "VALUES (%s, %s, %s, %s, %s, %s::text::mz_timestamp)",
                          [name_of(workflow), live, canary, canary_percent, drain, self._now()])

    def pause(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None:
        """Holds matching effects at the gate until `resume`. `workflow=None`
        matches every workflow, and `action="*"` every action. Effects already
        admitted are not affected, and steps keep running."""
        self.conn.execute("INSERT INTO pauses (workflow, action) VALUES (%s, %s)",
                          [None if workflow is None else name_of(workflow), action])

    def resume(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None:
        """Lifts a pause. Pass the same `workflow` and `action` as the `pause`: only
        an exact match is removed, so `resume()` does not lift a narrower pause."""
        self.conn.execute("DELETE FROM pauses WHERE workflow IS NOT DISTINCT FROM %s AND action = %s",
                          [None if workflow is None else name_of(workflow), action])

    def resolve_conflict(self, action: str, key: str, effect_id: str, *, resolver: str) -> None:
        """Settles a conflict: effects of one action under one business key with
        different args, which the gate holds until a person chooses. `effect_id`
        becomes the one version of (`action`, `key`) the gate may admit, and
        `resolver` names who chose. `key` is the effect's key text, as the
        engine's `conflicts` view shows it. Once a key has a resolution, only
        resolved versions of it are admitted."""
        self.conn.execute("INSERT INTO conflict_resolutions (action, key, effect_id, resolver, at) "
                          "VALUES (%s, %s, %s, %s, %s::text::mz_timestamp)",
                          [action, key, effect_id, resolver, self._now()])
