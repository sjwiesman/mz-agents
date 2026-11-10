"""Application-side access to a deployed engine: start cases, send events, answer
approvals, read results, and pause or unblock effects. All of it is plain SQL
against the engine schema, so any SQL client can do the same.

    with Client("postgresql://materialize@localhost:6875/materialize") as client:
        conv = client.start("assistant", "conv-1", {"user": "Dana"})
        conv.send("message", {"text": "Hi"})
        for req in client.approvals("refunds"):
            client.respond(req, "approved", approver="ann", shown=req.show)
        print(conv.result(timedelta(seconds=30)))

Every write is visible to the runtime as soon as Materialize ingests it. Only
`CaseHandle.result` waits for the workflow to react.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Literal, Protocol

import psycopg
from psycopg import sql
from psycopg.rows import dict_row, tuple_row

from mz_agents.runtime.deploy import DEFAULT_SCHEMA
from mz_agents.protocol import wire
from mz_agents.runtime.db import READ_AT_SQL, exact_json
from mz_agents.runtime.endpoints import EndpointClient
from mz_agents.runtime.rollout import RolloutPlan
from mz_agents.runtime.sqltext import ident
from mz_agents.sdk.declarations import Workflow
from mz_agents.sdk.jsonable import to_json

Response = Literal["approved", "rejected", "edited"]


@dataclass(frozen=True)
class CaseResult:
    """A case's result, from `Client.result` or `Simulation.result`.

    status "done": the body returned, and `output` is its return value.
    status "failed": the case's latest run raised, and `error` describes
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

    `name` identifies the request within its case, `step` is always "run", and
    `queue` is the queue the body chose. `show` is what to show the reviewer, and `material` is
    the part of it the answer binds to. `fingerprint` identifies the request:
    if the body changes the material, the request is replaced by a new one with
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


class _Cases(Protocol):
    def send(self, workflow: Workflow | str, case_id: str, name: str, payload: Any = None) -> None: ...

    def cancel(self, workflow: Workflow | str, case_id: str) -> None: ...

    def _await_result(self, workflow: str, case_id: str, timeout: timedelta | None) -> CaseResult: ...


@dataclass(frozen=True)
class CaseHandle:
    """One case, from `Client.start`, `Client.case` or `Simulation.start`.

        handle = client.start("assistant", "conv-1", {"user": "Dana"})
        handle.send("message", {"text": "Hi"})
        print(handle.result(timedelta(seconds=30)).output)

    A handle is only a name for the case: making one writes nothing, and a
    handle for a case that does not exist waits until it does.
    """

    workflow: str
    case_id: str
    _cases: _Cases = field(repr=False, compare=False)

    def result(self, timeout: timedelta | None = None) -> CaseResult:
        """Waits until the case has a result and returns it, or raises TimeoutError
        after `timeout` of real time (None waits for as long as it takes).

        A "failed" result is returned as soon as the case's latest run fails,
        and is not final (see CaseResult). Under a Simulation the timeout is not
        scaled, and the Simulation settles while it waits."""
        return self._cases._await_result(self.workflow, self.case_id, timeout)

    def send(self, name: str, payload: Any = None) -> None:
        """Sends an event to the case, as `Client.send`."""
        self._cases.send(self.workflow, self.case_id, name, payload)

    def cancel(self) -> None:
        """Cancels the case, as `Client.cancel`."""
        self._cases.cancel(self.workflow, self.case_id)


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
        self.url, self.schema = url, schema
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

    def start(self, workflow: Workflow | str, case_id: str, input: Any = None) -> CaseHandle:
        """Starts the case `case_id` of a workflow whose cases come from code (one
        without `wf.cases`) and returns its handle. `input` (any JSON-able value,
        or None for no input) is the body's input. Raises ValueError for an
        empty case_id.

        To start a case of a workflow with a case relation, insert a row into
        that relation instead, and use `case` for its handle."""
        check_case_id(case_id)
        # None is SQL NULL, so the case has no input key at all, rather than one holding JSON null.
        self.conn.execute("INSERT INTO started (workflow, case_id, input, at) VALUES (%s, %s, %s::jsonb, "
                          "%s::text::mz_timestamp)",
                          [name_of(workflow), case_id, None if input is None else wire.dumps(to_json(input)),
                           self._now()])
        return CaseHandle(name_of(workflow), case_id, self)

    def case(self, workflow: Workflow | str, case_id: str) -> CaseHandle:
        """The handle of an existing case, however it was started. Raises ValueError
        for an empty case_id."""
        check_case_id(case_id)
        return CaseHandle(name_of(workflow), case_id, self)

    def cancel(self, workflow: Workflow | str, case_id: str) -> None:
        """Cancels a case, however it was started, and whether it is running,
        kept open or finished. The case ends for good: it never runs again,
        even if its row or `start` names it again, and nothing waits on it.

        Its effects not yet admitted are withdrawn. Its committed effects, and
        those of the steps, iterations and unsealed children it reaches, are
        orphans: each one whose action declares `undo=` is undone, newest
        confirmed first, once it is confirmed. Orphans whose action has no undo
        go to the workflow's `@wf.revisit` handler, if it has one. A child that
        finished as its own case is not undone, nor is an effect another live
        case also declares.

        Also `mz-agents cancel <workflow> <case>`."""
        check_case_id(case_id)
        self.conn.execute("INSERT INTO cancels (workflow, case_id, at) VALUES (%s, %s, %s::text::mz_timestamp)",
                          [name_of(workflow), case_id, self._now()])

    def send(self, workflow: Workflow | str, case_id: str, name: str, payload: Any = None) -> None:
        """Sends an event named `name` to a case. `payload` is any JSON-able value.
        Bodies read it with `ctx.events(name)`, and a body that reads events of
        that name re-runs."""
        self.conn.execute("INSERT INTO events (workflow, case_id, name, payload, at) VALUES (%s, %s, %s, %s::jsonb, "
                          "%s::text::mz_timestamp)",
                          [name_of(workflow), case_id, name, wire.dumps(to_json(payload)), self._now()])

    def result(self, workflow: Workflow | str, case_id: str) -> CaseResult | None:
        """The case's result (see CaseResult), or None while it has neither
        finished nor failed. A case finishes when the runtime seals it, shortly
        after its body returns and only if that run's reads still hold. A case
        whose body never returns has no "done"
        result."""
        row = self.conn.execute("SELECT status, output, error FROM case_results WHERE workflow = %s AND case_id = %s",
                                [name_of(workflow), case_id]).fetchone()
        return None if row is None else CaseResult(**row)

    def _await_result(self, workflow: str, case_id: str, timeout: timedelta | None) -> CaseResult:
        """Follows the case's row of `case_results` with one SUBSCRIBE, so waiting
        costs one dataflow however long it takes. The timeout is real time on
        this process's clock, independent of the logical time rows carry."""
        deadline = None if timeout is None else time.monotonic() + timeout.total_seconds()
        select = sql.SQL("SUBSCRIBE (SELECT status, output, error FROM case_results "
                         "WHERE workflow = {} AND case_id = {})").format(sql.Literal(workflow), sql.Literal(case_id))
        counts: dict[str, int] = {}
        results: dict[str, CaseResult] = {}
        with self.conn.transaction(), self.conn.cursor(row_factory=tuple_row) as cur:
            cur.execute(sql.SQL("DECLARE handle_result CURSOR FOR {}").format(select))
            while True:
                if deadline is None:
                    wait = "FETCH 1 handle_result"
                else:
                    left = deadline - time.monotonic()
                    if left <= 0:
                        raise TimeoutError(f"case {workflow}/{case_id} has no result after {timeout}")
                    wait = f"FETCH 1 handle_result WITH (timeout = '{max(1, int(left * 1000))}ms')"
                # FETCH ALL waits out its whole timeout, so wait for one row, then take what else is there.
                fetched = cur.execute(wait).fetchall()
                if fetched:
                    fetched += cur.execute("FETCH ALL handle_result WITH (timeout = '0s')").fetchall()
                for _, diff, status, output, error in fetched:
                    key = wire.dumps([status, output, error])
                    results[key] = CaseResult(status, output, error)
                    counts[key] = counts.get(key, 0) + int(diff)
                # A case has at most one result at a time. A fetch may end between the retraction of a
                # failed result and the insertion of its done result, so a done result wins.
                found = sorted((results[k] for k, n in counts.items() if n > 0), key=lambda r: r.status != "done")
                if found:
                    return found[0]

    def approvals(self, queue: str | None = None) -> list[ApprovalRequest]:
        """The open approval requests, of every queue or of `queue`, in no particular
        order. A request leaves the list once answered, when its body stops
        asking for it, or when its case finishes."""
        sql = f"SELECT {APPROVAL_COLUMNS} FROM approvals"
        rows = self.conn.execute(sql) if queue is None else self.conn.execute(sql + " WHERE queue = %s", [queue])
        return [ApprovalRequest(**r) for r in rows.fetchall()]

    def respond(self, approval: ApprovalRequest | str, outcome: Response, *, approver: str,
                note: str | None = None, edited: Any = None, shown: Any = None) -> None:
        """Answers an approval request, given as an ApprovalRequest or its fingerprint.

        `outcome` is "approved", "rejected" or "edited" (raises ValueError
        otherwise). With "edited", pass the reviewer's replacement for `show` as
        `edited`. The body receives it as `Decision.edited`. `approver` names who
        answered, and `note` is optional free text. `shown` is what the reviewer
        was actually shown, recorded for audit only.

        A later answer to the same request replaces an earlier one. An answer to
        a request the body has since replaced (its material changed) has no
        effect."""
        check_response(outcome)
        self.conn.execute(
            "INSERT INTO approval_responses (fingerprint, outcome, note, approver, shown, edited, at) "
            "VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s::text::mz_timestamp)",
            [fingerprint_of(approval), outcome, note, approver, wire.dumps(to_json(shown)),
             wire.dumps(to_json(edited)), self._now()])

    def rollout(self, workflow: Workflow | str, to: str, *, plan: bool = False, canary_percent: int = 0,
                drain: bool = False, force: bool = False, endpoint: str | EndpointClient | None = None,
                secret: str | None = None, models: Mapping[str, str] | None = None) -> RolloutPlan | None:
        """Moves the open cases of `workflow` to code version `to`, which re-runs
        each moved case, and the steps and iterations under it, on that version.
        With `canary_percent`, only that percent of cases, picked by case ID,
        move, and the rest keep the current live version. With `drain`, cases
        that have already run keep the version they ran.

        `endpoint` is the URL (or client) of the endpoint serving `to`, with its
        bearer `secret`. With `plan`, returns a RolloutPlan of what moving the
        cases would change and writes nothing:

            print(client.rollout("refund", "v2", plan=True, endpoint="http://v2:8000"))

        Otherwise plans first and raises RolloutRefused, writing nothing, when
        the new code would undo or revisit an effect already confirmed, then
        writes the rollout row and returns the plan. `force` skips the plan and
        returns None. A rollout that moves no case needs no endpoint.

        Every step and iteration case runs the version of the root case it
        derives from. `revisit:`, `undo:` and `hold:` cases run the live version
        of the workflow they act for. `models` maps each model alias to the
        version the runtime runs, by default the newest recorded per alias.

        Also `mz-agents rollout plan` and `mz-agents rollout apply`."""
        from mz_agents.runtime.db import Database
        from mz_agents.runtime.rollout import apply_rollout, plan_rollout

        async def run() -> RolloutPlan | None:
            client = EndpointClient(endpoint, secret=secret) if isinstance(endpoint, str) else endpoint
            conn = await Database(self.url, self.schema).connect()
            try:
                if plan:
                    return await plan_rollout(conn, client, name_of(workflow), to, canary_percent=canary_percent,
                                              drain=drain, models=models)
                return await apply_rollout(conn, client, name_of(workflow), to, canary_percent=canary_percent,
                                           drain=drain, force=force, models=models)
            finally:
                await conn.close()
                if isinstance(endpoint, str) and client is not None:
                    await client.close()

        with ThreadPoolExecutor(1) as pool:  # Callable from inside a running event loop too.
            return pool.submit(asyncio.run, run()).result()

    def pause(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None:
        """Holds matching effects at the gate until `resume`. `workflow=None`
        matches every workflow, and `action="*"` every action. Effects already
        admitted are not affected, and bodies keep running."""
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
