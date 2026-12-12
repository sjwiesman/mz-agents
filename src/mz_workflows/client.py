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
import itertools
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, LiteralString, Protocol, overload

import psycopg
from psycopg import sql
from psycopg.rows import DictRow, dict_row, tuple_row

from mz_workflows.protocol import wire
from mz_workflows.protocol.keys import parse_key, stay_case_id, unescape
from mz_workflows.runtime.db import READ_AT_SQL, exact_json
from mz_workflows.runtime.deploy import DEFAULT_SCHEMA
from mz_workflows.runtime.rollout import RolloutPlan
from mz_workflows.runtime.sqltext import ident, trusted
from mz_workflows.sdk.declarations import Workflow
from mz_workflows.sdk.errors import ApprovalClosedError
from mz_workflows.sdk.jsonable import to_json

if TYPE_CHECKING:
    from mz_workflows.sdk.app import App

Response = Literal["approved", "rejected", "edited"]


@dataclass(frozen=True)
class CaseResult:
    """A case's result, from `Client.result` or `Simulation.result`.

    status "done": the case ended with `ctx.end(value)`, and `output` is `value`.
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

    `case_id` is where it was asked: the case, followed by `/` and the step or
    iteration (`scope`) when one asked it, as in `t-1/step:choose:9f86d081`.
    `name` identifies the request there, and `queue` is the queue the
    body chose. `show` is what to show the reviewer, and `material` is
    the part of it the answer binds to. `fingerprint` identifies the request:
    if the body changes the material, the request is replaced by a new one with
    another fingerprint, and answers to the old one are ignored.
    """

    workflow: str
    case_id: str
    name: str
    queue: str
    fingerprint: str
    show: Any
    material: Any
    scope: str | None = None


@dataclass(frozen=True)
class UnknownEffect:
    """An effect in state `unknown`, from `Client.unknown_effects`: the engine cannot tell whether it
    happened, and only an operator's decision (`Client.decide`) moves it.

    `workflow` and `case_id` name a case that declared it (others may own it too). `key` is the business
    key as JSON text and `args` the arguments. `error` is the last error recorded for it, `at` when it
    became `unknown`, and `decision` and `decided_by` the recorded choice and who made it, None before a
    decision."""

    effect_id: str
    workflow: str
    case_id: str | None
    action: str
    key: str
    args: Any
    issue: int
    error: str | None
    at: int
    decision: str | None
    decided_by: str | None


@dataclass(frozen=True)
class Peeked:
    """A row a live case's latest run peeked (`Rows.peek`), from `Client.peeked`: the run used it and does
    not react to it. `seen` is the value the run saw and `now` the value now, as JSON (None while absent),
    and `changed` whether they differ: a changed peek takes effect on whatever change next runs the case,
    so the case's decision lags it until then. `key` is the `row:` key (docs/keys.abnf), and `scope` the
    step or iteration it was peeked in (None for the body). `since_run` is the run that first saw `seen`:
    a run that continues another after an answer arrived holds the peeks it made, so it is an earlier
    run than the latest when the value was held."""

    workflow: str
    case_id: str
    key: str
    seen: Any
    now: Any
    changed: bool
    scope: str | None = None
    since_run: str | None = None


@dataclass(frozen=True)
class HeldByWait:
    """A confirmed effect a case holds only because its latest run waits, from `Client.held_by_wait`. An
    earlier run declared it and the waiting run does not, so it would be undone or updated if the run
    completed as it stands. `waits_on` is what the run waits on, as keys (docs/keys.abnf). A body that
    reads a handle's `confirmed`, a timer's `fired` or an approval's `answered` finishes instead of
    waiting."""

    workflow: str
    case_id: str
    effect_id: str
    action: str
    key: str
    waits_on: list[str]


@dataclass(frozen=True)
class Notice:
    """A commit a live run declares again with other args than the ones it was sent with, from
    `Client.notices`. Nothing is sent for the new args: a commit happens once for its obligation.

    `key` is the business key as JSON text, `effect_id` the committed effect, `sent` the args it was
    sent with and `declared` the args the run declares now. Usually the author meant a new obligation:
    another key, or a `once_per` that gives each stay or case its own."""

    workflow: str
    case_id: str
    action: str
    key: str
    effect_id: str
    sent: Any
    declared: Any


Choice = Literal["done", "reissue", "abandon"]
CHOICES: tuple[str, ...] = ("done", "reissue", "abandon")


@dataclass(frozen=True)
class RunSummary:
    """A case's newest run: its `version` (1, 2, ...), `status` ("done", "pending" or "failed"), the
    code version it ran, why it ran (`reason`), and `at`, the logical time it was recorded."""

    run_id: str
    version: int
    status: str
    finished: bool
    code_version: str | None
    reason: str
    at: int


CaseStatus = Literal["absent", "new", "waiting", "live", "open", "sealing", "done", "ended", "failed", "stopped"]


@dataclass(frozen=True)
class CaseDescription:
    """Where a case stands and what it waits for, from `CaseHandle.describe` or `mz-workflows why`.

    `status` is one of:

    - "absent": no case of this ID exists, and none ever ran.
    - "new": the case exists and has not run yet.
    - "waiting": its newest run waits (`waiting_on`).
    - "live": its newest run returned without ending the case. `output` is its current outcome, and it
      re-runs when something it read changes.
    - "open": a step or iteration, listed under `children`, that its case's newest run is inside and
      that has not ended.
    - "sealing": its newest run returned `ctx.end(value)`, and the runtime is about to seal it.
    - "done": it ended with `ctx.end`. `output` is its result.
    - "ended": its row left the cases view. `undos` shows its maintained effects being undone.
    - "failed": its newest run failed with `error`. It re-runs when something it read changes.
    - "stopped": it was stopped (`Client.stop`). `undos` shows its maintained effects being undone.

    `waiting_on` lists the keys (docs/keys.abnf) the newest run waits on, as it reported them
    (`suspended_on`), that are still absent: what has to appear for it to run again. A raced key is
    listed as the key it races, and a row a `rows.until` waits on is listed while present. A live case
    waits on its timers. `notes` says what each one is, such as an approval, and the step or iteration
    that waits on it. `due` is why the runtime is about to run it again, if it is. `pending_requests`
    names the open approvals of the case, its steps and iterations included, and of every child under it.

    `held_effects` lists (action, key, why) for the effects of the case and the cases under it that wait:
    held at the gate (`why` as the engine's `held` view gives it), or admitted, no longer declared by a
    newest run that waits or failed, and held by it until that run completes ("held by a waiting run",
    "held by a failed run"). A version the case declares under a key its own waiting run holds is
    "replaces a version its own waiting case holds": it is never sent while the run waits. For a waiting
    case, both say what the run waits on. `undos` lists (action, effect ID, state) for the effects of the case and the
    cases under it that an undo or `ctx.undo()` is compensating: "waiting" before its undo is declared,
    then the compensating effect's state, "confirmed" once undone. `voided` names the steps and
    iterations an automatic undo voided, as `<workflow>/<case>/<scope>`, which run afresh when reached
    again. `notices` lists (action, key, effect ID) for each commit of the case and the cases under it
    that its newest run declares with other args than it was sent with, for which nothing is sent
    (`Client.notices`).

    `sleeps_until` is set, in epoch ms, when the newest run is a timed wait: it waits only on timers not
    yet due, and the engine accepts it as the case's decision until the earliest of them (`accepted` once
    it has), withdrawing what it does not declare. A waiting run that is no timed wait holds what earlier
    runs declared, and `holds_because` says why the rule does not apply to it: it also waits on a key an
    answer can bring at any moment, or its timer is already due.

    `peeks` lists `(key, changed)` for each row the newest run peeked (`Rows.peek`): what it depends on and
    does not react to, and whether the row changed since the run.

    `children` describes what under the case has not finished: each step and iteration its newest run
    is in, with `case_id` `<case>/<scope>` ("sealing" once it ended and waits for its seal), and each
    child case. `finished_children` counts the sealed steps and iterations and the finished children.
    `str()` renders it all as text, as `mz-workflows why` prints it."""

    workflow: str
    case_id: str
    status: CaseStatus
    sealed: bool
    latest_run: RunSummary | None
    waiting_on: list[str]
    held_effects: list[tuple[str, str, str]]
    pending_requests: list[str]
    last_rerun_reason: str
    due: str | None = None
    output: Any = None
    error: str | None = None
    notes: dict[str, str] = field(default_factory=dict)
    undos: list[tuple[str, str, str]] = field(default_factory=list)
    voided: list[str] = field(default_factory=list)
    notices: list[tuple[str, str, str]] = field(default_factory=list)
    sleeps_until: int | None = None
    accepted: bool = False
    holds_because: str | None = None
    peeks: list[tuple[str, bool]] = field(default_factory=list)
    children: list[CaseDescription] = field(default_factory=list)
    finished_children: int = 0

    def __str__(self) -> str:
        return "\n".join(self._lines(0))

    def _lines(self, depth: int) -> list[str]:
        pad = "  " * depth
        run = self.latest_run
        head = f"{pad}{self.workflow}/{self.case_id}: {self.status}"
        if run is not None:
            head += f", run {run.version} on {run.code_version or 'no code version'} ({run.reason})"
        lines = [head]
        if self.status == "failed" and self.error:
            lines.append(f"{pad}  error: {self.error}")
        if self.status == "done":
            lines.append(f"{pad}  output: {wire.dumps(self.output)}")
        for k in self.waiting_on:
            lines.append(f"{pad}  waits on {self.notes.get(k, k)}")
        if self.sleeps_until is not None:
            verdict = "accepted as the decision for now" if self.accepted else "to be accepted as the decision"
            lines.append(f"{pad}  a timed wait until {_iso(self.sleeps_until)}: {verdict}")
        elif self.holds_because:
            lines.append(f"{pad}  holds what earlier runs declared: {self.holds_because}")
        if self.due:
            lines.append(f"{pad}  runs again now: {self.due}")
        if depth == 0 and self.pending_requests:
            lines.append(f"{pad}  asks a person: {', '.join(self.pending_requests)}")
        for action, key, why in self.held_effects:
            lines.append(f"{pad}  effect {action} {key}: {why}")
        for action, eid, state in self.undos:
            lines.append(f"{pad}  undo of {action} {eid}: {state}")
        for v in self.voided:
            lines.append(f"{pad}  voided by an undo, runs afresh when reached: {v}")
        for action, key, eid in self.notices:
            lines.append(
                f"{pad}  commit {action} {key} ({eid}) declared with other args than it was sent with: nothing is sent"
            )
        if self.peeks:
            lines.append(f"{pad}  depends on, does not react to:")
            for key, changed in self.peeks:
                lines.append(f"{pad}    {key}{' (changed since the run)' if changed else ''}")
        for c in self.children:
            lines += c._lines(depth + 1)
        if self.finished_children:
            lines.append(f"{pad}  finished under it: {self.finished_children}")
        return lines


class _Cases(Protocol):
    def send(self, workflow: Workflow | str, case_id: str, name: str, payload: Any = None, /) -> None: ...

    def stop(self, workflow: Workflow | str, case_id: str, /) -> None: ...

    def describe(self, workflow: Workflow | str, case_id: str, /) -> CaseDescription: ...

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

    def stop(self) -> None:
        """Stops the case, as `Client.stop`."""
        self._cases.stop(self.workflow, self.case_id)

    def describe(self) -> CaseDescription:
        """Where the case stands and what it waits for, the steps and iterations under it included (see
        CaseDescription). Print it for the text `mz-workflows why` shows:

            print(client.case("order_exception", "case-7").describe())
        """
        return self._cases.describe(self.workflow, self.case_id)


APPROVAL_COLUMNS = "workflow, case_id, scope, name, queue, fingerprint, show, material"


def approval_request(row: tuple) -> ApprovalRequest:
    """An ApprovalRequest from a row of APPROVAL_COLUMNS."""
    workflow, case_id, scope, name, queue, fingerprint, show, material = row
    return ApprovalRequest(
        workflow=workflow,
        case_id=case_id if scope is None else f"{case_id}/{scope}",
        name=name,
        queue=queue,
        fingerprint=fingerprint,
        show=show,
        material=material,
        scope=scope,
    )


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
        self.conn = psycopg.Connection[DictRow].connect(url, autocommit=True, row_factory=dict_row)
        exact_json(self.conn)
        self.conn.execute(f"SET search_path = {ident(schema)}")
        self._producer, self._sent = uuid.uuid4().hex, itertools.count(1)

    def close(self) -> None:
        self.conn.close()

    def _now(self) -> str:
        """The logical time now, which stamps every row the client writes, so an answer's time and a
        deadline are compared on one clock."""
        row = self.conn.execute(READ_AT_SQL).fetchone()
        assert row is not None  # READ_AT_SQL returns one row.
        return str(next(iter(row.values())))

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
        # None is SQL NULL. The case's `input:` key then holds JSON null.
        self.conn.execute(
            "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES (%s, %s, 'start', "
            "%s::jsonb, %s::text::mz_timestamp)",
            [name_of(workflow), case_id, None if input is None else wire.dumps(to_json(input)), self._now()],
        )
        return CaseHandle(name_of(workflow), case_id, self)

    def case(self, workflow: Workflow | str, case_id: str) -> CaseHandle:
        """The handle of an existing case, however it was started. Raises ValueError
        for an empty case_id."""
        check_case_id(case_id)
        return CaseHandle(name_of(workflow), case_id, self)

    def _case_id(self, workflow: Workflow | str, key: str) -> str:
        """The case of `key`: for a workflow with a case relation, its row's newest stay, else `key`."""
        row = self.conn.execute(
            "SELECT case_id FROM latest_stays WHERE workflow = %s AND row_key = %s", [name_of(workflow), key]
        ).fetchone()
        return key if row is None else row["case_id"]

    def stop(self, workflow: Workflow | str, key: str) -> None:
        """Stops a case, however it was started: it ends as if its row left the
        cases view. For a workflow with a case relation, `key` is the row key and
        the row's newest stay is stopped. A case that already ended with
        `ctx.end` is not changed.

        Its effects not yet sent are withdrawn. Every effect it maintains that is
        not committed, its unfinished children's included, is undone, newest
        confirmed first, once it is confirmed. What it committed stays. The case
        never runs again. For a row of a case relation, a new case starts once
        the row leaves and comes back.

        Also `mz-workflows stop <workflow> <key>`."""
        check_case_id(key)
        self.conn.execute(
            "INSERT INTO facts (workflow, case_id, kind, at) VALUES (%s, %s, 'stop', %s::text::mz_timestamp)",
            [name_of(workflow), self._case_id(workflow, key), self._now()],
        )

    def stays(self, workflow: Workflow | str, key: str) -> list[str]:
        """The case IDs of every stay of the row `key` of a workflow's case
        relation, oldest first: `key`, then `key~1`, `key~2`, ... Empty for a
        row that never entered it."""
        rows = self.conn.execute(
            "SELECT DISTINCT n FROM stays WHERE workflow = %s AND row_key = %s ORDER BY n", [name_of(workflow), key]
        ).fetchall()
        return [stay_case_id(key, r["n"]) for r in rows]

    def outcome(self, workflow: Workflow | str, key: str) -> Any:
        """The case's current outcome: what its newest done run that still holds
        returned, or the value it ended with. None before a run is done. For a
        workflow with a case relation, `key` is the row key, and the row's
        newest stay is read."""
        row = self.conn.execute(
            "SELECT output FROM case_outputs WHERE workflow = %s AND case_id = %s",
            [name_of(workflow), self._case_id(workflow, key)],
        ).fetchone()
        return None if row is None else row["output"]

    def describe(self, workflow: Workflow | str, case_id: str) -> CaseDescription:
        """Describes a case (see CaseDescription), from one consistent read of the engine. Also
        `CaseHandle.describe` and `mz-workflows why <workflow> <case>`."""
        check_case_id(case_id)
        with self.conn.transaction(), self.conn.cursor(row_factory=tuple_row) as cur:
            return describe_case(cur, name_of(workflow), case_id)

    def send(self, workflow: Workflow | str, case_id: str, name: str, payload: Any = None) -> None:
        """Sends an event named `name` to a case. `payload` is any JSON-able value.
        It returns once the event is stored. The runtime then publishes it at the end
        of the case's events of that name, and from then on bodies read it with
        `ctx.events(name)`, and a body that reads events of that name re-runs. Events
        one client sends are published in the order it sent them."""
        self.conn.execute(
            "INSERT INTO event_inbox (workflow, case_id, name, producer, seq, payload, at) VALUES "
            "(%s, %s, %s, %s, %s, %s::jsonb, %s::text::mz_timestamp)",
            [
                name_of(workflow),
                case_id,
                name,
                self._producer,
                next(self._sent),
                wire.dumps(to_json(payload)),
                self._now(),
            ],
        )

    def result(self, workflow: Workflow | str, case_id: str) -> CaseResult | None:
        """How the case ended (see CaseResult), or None while it has neither
        ended with `ctx.end` nor failed. A case ends when the runtime seals it,
        shortly after its body returns `ctx.end(value)` and only if that run's
        reads still hold. For a workflow with a case relation, `case_id` is the
        row key, and the row's newest stay is read. `outcome` reads a live
        case's current outcome."""
        row = self.conn.execute(
            "SELECT status, output, error FROM case_results WHERE workflow = %s AND case_id = %s",
            [name_of(workflow), self._case_id(workflow, case_id)],
        ).fetchone()
        return None if row is None else CaseResult(**row)

    def _await_result(self, workflow: str, case_id: str, timeout: timedelta | None) -> CaseResult:
        """Follows the case's row of `case_results` with one SUBSCRIBE, so waiting
        costs one dataflow however long it takes. The timeout is real time on
        this process's clock, independent of the logical time rows carry."""
        deadline = None if timeout is None else time.monotonic() + timeout.total_seconds()
        select = sql.SQL(
            "SUBSCRIBE (SELECT status, output, error FROM case_results WHERE workflow = {} AND case_id = "
            "coalesce((SELECT case_id FROM latest_stays WHERE workflow = {} AND row_key = {}), {}))"
        ).format(sql.Literal(workflow), sql.Literal(workflow), sql.Literal(case_id), sql.Literal(case_id))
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
                fetched = cur.execute(trusted(wait)).fetchall()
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
        with self.conn.cursor(row_factory=tuple_row) as cur:
            rows = cur.execute(sql) if queue is None else cur.execute(sql + " WHERE queue = %s", [queue])
            return [approval_request(r) for r in rows.fetchall()]

    def respond(
        self,
        approval: ApprovalRequest | str,
        outcome: Response,
        *,
        approver: str,
        note: str | None = None,
        edited: Any = None,
        shown: Any = None,
    ) -> None:
        """Answers an approval request, given as an ApprovalRequest or its fingerprint.

        `outcome` is "approved", "rejected" or "edited" (raises ValueError
        otherwise). With "edited", pass the reviewer's replacement for `show` as
        `edited`. The body receives it as `Decision.edited`. `approver` names who
        answered, and `note` is optional free text. `shown` is what the reviewer
        was actually shown, recorded for audit only.

        A later answer to a request that is still asked replaces an earlier one,
        and the body runs again with it. Raises ApprovalClosedError, recording
        nothing, for a request that is no longer asked (the engine's
        `asked_approvals`): its material changed, its case moved on or ended, or
        it timed out. The check reads before the insert, as Materialize runs no
        write statement over a view with a temporal filter. An answer that lands
        between the two changes nothing: its request is read by no run, or its
        race already timed out."""
        check_response(outcome)
        fp = fingerprint_of(approval)
        asked = self.conn.execute("SELECT 1 FROM asked_approvals WHERE fingerprint = %s LIMIT 1", [fp]).fetchall()
        if not asked:
            raise ApprovalClosedError(fp)
        self.conn.execute(
            "INSERT INTO approval_responses (fingerprint, outcome, note, approver, shown, edited, at) "
            "VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s::text::mz_timestamp)",
            [
                fp,
                outcome,
                note,
                approver,
                wire.dumps(to_json(shown)),
                wire.dumps(to_json(edited)),
                self._now(),
            ],
        )

    @overload
    def rollout(
        self,
        workflow: Workflow | str,
        to: str,
        *,
        plan: bool = False,
        canary_percent: int = 0,
        drain: bool = False,
        force: Literal[False] = False,
        app: str | App | None = None,
    ) -> RolloutPlan: ...
    @overload
    def rollout(
        self,
        workflow: Workflow | str,
        to: str,
        *,
        plan: bool = False,
        canary_percent: int = 0,
        drain: bool = False,
        force: Literal[True],
        app: str | App | None = None,
    ) -> None: ...
    @overload
    def rollout(
        self,
        workflow: Workflow | str,
        to: str,
        *,
        plan: bool = False,
        canary_percent: int = 0,
        drain: bool = False,
        force: bool,
        app: str | App | None = None,
    ) -> RolloutPlan | None: ...
    def rollout(
        self,
        workflow: Workflow | str,
        to: str,
        *,
        plan: bool = False,
        canary_percent: int = 0,
        drain: bool = False,
        force: bool = False,
        app: str | App | None = None,
    ) -> RolloutPlan | None:
        """Moves the open cases of `workflow` to code version `to`, which re-runs
        each moved case, and the steps and iterations under it, on that version.
        With `canary_percent`, only that percent of cases, picked by case ID,
        move, and the rest keep the current live version. With `drain`, cases
        that have already run keep the version they ran.

        `app` is the code of `to`: its `App`, or where to import it
        from as `module:attr`. A plan runs its bodies in this process, and it
        must be the build deployed as `to`. With `plan`, returns a RolloutPlan
        of what moving the cases would change and writes nothing:

            print(client.rollout("refund", "v2", plan=True, app="app_v2:app"))

        Otherwise plans first and raises RolloutRefused, writing nothing, when
        the new code would undo an effect already confirmed, then
        writes the rollout row and returns the plan. `force` skips the plan and
        returns None. A rollout that moves no case needs no app.

        Steps and iterations run in their case's runs, so on its version.
        `undo:` and `hold:` cases run the live version
        of the workflow they act for.

        Also `mz-workflows rollout plan` and `mz-workflows rollout apply`."""
        from mz_workflows.runtime.db import Database
        from mz_workflows.runtime.rollout import apply_rollout, plan_rollout
        from mz_workflows.sdk.app import load_app

        code = load_app(app) if isinstance(app, str) else app

        async def run() -> RolloutPlan | None:
            conn = await Database(self.url, self.schema).connect()
            try:
                if plan:
                    return await plan_rollout(
                        conn, code, name_of(workflow), to, canary_percent=canary_percent, drain=drain
                    )
                return await apply_rollout(
                    conn,
                    code,
                    name_of(workflow),
                    to,
                    canary_percent=canary_percent,
                    drain=drain,
                    force=force,
                )
            finally:
                await conn.close()

        with ThreadPoolExecutor(1) as pool:  # Callable from inside a running event loop too.
            return pool.submit(asyncio.run, run()).result()

    def pause(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None:
        """Holds matching effects at the gate until `resume`. `workflow=None`
        matches every workflow, and `action="*"` every action. A pause of a
        workflow also holds the undos of the effects its cases declared,
        matched by the undo action or the undone effect's action. Effects
        already admitted are not affected, and bodies keep running."""
        self.conn.execute(
            "INSERT INTO pauses (workflow, action) VALUES (%s, %s)",
            [None if workflow is None else name_of(workflow), action],
        )

    def resume(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None:
        """Lifts a pause. Pass the same `workflow` and `action` as the `pause`: only
        an exact match is removed, so `resume()` does not lift a narrower pause."""
        self.conn.execute(
            "DELETE FROM pauses WHERE workflow IS NOT DISTINCT FROM %s AND action = %s",
            [None if workflow is None else name_of(workflow), action],
        )

    def notices(self, workflow: Workflow | str | None = None) -> list[Notice]:
        """Every commit a live run declares again with other args than it was sent with, of every
        workflow or of `workflow`, ordered by case. Nothing is sent for those args."""
        where, params = ("", []) if workflow is None else (" WHERE workflow = %s", [name_of(workflow)])
        with self.conn.cursor(row_factory=tuple_row) as cur:
            q = "SELECT workflow, case_id, action, key, effect_id, sent::text, declared::text FROM notices"
            rows = cur.execute(trusted(q + where + " ORDER BY workflow, case_id, action, key"), params).fetchall()
        return [Notice(r[0], r[1], r[2], r[3], r[4], wire.loads(r[5]), wire.loads(r[6])) for r in rows]

    def held_by_wait(self, workflow: Workflow | str | None = None) -> list[HeldByWait]:
        """The confirmed effects each case holds only because its latest run waits, of every workflow or of
        `workflow`, ordered by case: its newest done run declared them, the pending run does not, and none
        is undone or updated until the run completes. The engine's `held_by_wait` view."""
        where, params = ("", []) if workflow is None else (" WHERE workflow = %s", [name_of(workflow)])
        with self.conn.cursor(row_factory=tuple_row) as cur:
            q = "SELECT workflow, case_id, effect_id, action, key, waits_on::text FROM held_by_wait"
            rows = cur.execute(trusted(q + where + " ORDER BY workflow, case_id, action, key"), params).fetchall()
        return [HeldByWait(r[0], r[1], r[2], r[3], r[4], wire.loads(r[5]) or []) for r in rows]

    def peeked(self, workflow: Workflow | str | None = None, changed: bool | None = None) -> list[Peeked]:
        """The peeks of each live case's latest run, of every workflow or of `workflow`, ordered by case and
        key, only those that `changed` since the run (or did not) when it is given: the cases whose decision
        lags a change it does not react to. The engine's `peeked` view."""
        clauses, params = [], []
        if workflow is not None:
            clauses.append("workflow = %s")
            params.append(name_of(workflow))
        if changed is not None:
            clauses.append("changed = %s")
            params.append(changed)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self.conn.cursor(row_factory=tuple_row) as cur:
            q = "SELECT workflow, case_id, key, seen::text, now::text, changed, scope, since_run FROM peeked"
            rows = cur.execute(trusted(q + where + " ORDER BY workflow, case_id, key, scope"), params).fetchall()
        return [Peeked(r[0], r[1], r[2], wire.loads(r[3]), wire.loads(r[4]), r[5], r[6], r[7]) for r in rows]

    def unknown_effects(self) -> list[UnknownEffect]:
        """Every effect in state `unknown`, decided or not, oldest first. The ones that need an operator
        have `decision` None."""
        with self.conn.cursor(row_factory=tuple_row) as cur:
            rows = cur.execute(
                "SELECT effect_id, workflow, case_id, action, key, args::text, issue, error, at::text, decision, "
                "decided_by FROM stuck_effects WHERE state = 'unknown' ORDER BY at, effect_id"
            ).fetchall()
        return [
            UnknownEffect(
                effect_id=r[0],
                workflow=r[1],
                case_id=r[2],
                action=r[3],
                key=r[4],
                args=wire.loads(r[5]),
                issue=int(r[6]),
                error=r[7],
                at=int(r[8]),
                decision=r[9],
                decided_by=r[10],
            )
            for r in rows
        ]

    def decide(self, effect_id: str, choice: Choice, *, by: str, result: Any = None, note: str | None = None) -> None:
        """Records an operator's decision on an `unknown` effect: `"done"` (the write is at the target, and
        `result` is what the action would have returned), `"reissue"` (send it again under its next issue,
        a new effect ID and idempotency key, which the `unknown` effect yields its business key to) or
        `"abandon"` (give it up). A body that awaits the effect applies it. The effect stays `unknown`
        whatever the choice, and is never undone.

        The check and the insert are one statement, so two operators deciding at once cannot both win.
        Raises ValueError, writing nothing, for another `choice`, a `result` with a choice other than
        `"done"`, an effect that is not `unknown`, or one that already has a decision."""
        if choice not in CHOICES:
            raise ValueError(f"choice is one of {list(CHOICES)}, not {choice!r}")
        if result is not None and choice != "done":
            raise ValueError("result= is given only with the choice 'done'")
        written = self.conn.execute(
            "INSERT INTO decisions (effect_id, choice, result, decided_by, note, at) "
            "SELECT %s, %s, %s::jsonb, %s, %s, %s::text::mz_timestamp "
            "WHERE EXISTS (SELECT FROM effect_state WHERE effect_id = %s AND state = 'unknown') "
            "AND NOT EXISTS (SELECT FROM decisions WHERE effect_id = %s)",
            [
                effect_id,
                choice,
                None if result is None else wire.dumps(to_json(result)),
                by,
                note,
                self._now(),
                effect_id,
                effect_id,
            ],
        ).rowcount
        if written == 1:
            return
        found = self.conn.execute(
            "SELECT (SELECT state FROM effect_state WHERE effect_id = %s) AS state, "
            "(SELECT min(choice) FROM decisions WHERE effect_id = %s) AS choice",
            [effect_id, effect_id],
        ).fetchone()
        state, decided = (None, None) if found is None else (found["state"], found["choice"])
        if decided is not None:
            raise ValueError(f"effect {effect_id} already has a decision: {decided}")
        raise ValueError(f"effect {effect_id} is not unknown: {state or 'no such effect'}")

    def resolve_conflict(self, action: str, key: str, effect_id: str, *, resolver: str) -> None:
        """Settles a conflict: effects of one action under one business key with
        different args, which the gate holds until a person chooses. `effect_id`
        becomes the one version of (`action`, `key`) the gate may admit, and
        `resolver` names who chose. `key` is the effect's key text, as the
        engine's `conflicts` view shows it. Once a key has a resolution, only
        resolved versions of it are admitted."""
        self.conn.execute(
            "INSERT INTO conflict_resolutions (action, key, effect_id, resolver, at) "
            "VALUES (%s, %s, %s, %s, %s::text::mz_timestamp)",
            [action, key, effect_id, resolver, self._now()],
        )


HELD_BY_WAIT = "held by a waiting run"
SELF_BLOCKED = "replaces a version its own waiting case holds"
WAIT_HOLDS = (HELD_BY_WAIT, SELF_BLOCKED)


def describe_case(cur: psycopg.Cursor, workflow: str, case_id: str) -> CaseDescription:
    """Describes a case and the cases under it, from the engine schema `cur` reads (see CaseDescription).
    `cur` returns tuples and should be in a read transaction, so every query sees one time."""

    def rows(q: LiteralString, params: list[Any]) -> list[tuple]:
        return cur.execute(q, params).fetchall()

    root = (workflow, case_id)
    below = [
        (w, c)
        for w, c in rows(
            "SELECT DISTINCT workflow, case_id FROM ancestors WHERE anc_workflow = %s AND anc_case = %s ORDER BY 1, 2",
            [workflow, case_id],
        )
    ]
    cells = [root, *below]
    ws, cs = [w for w, _ in cells], [c for _, c in cells]
    family = "workflow = ANY(%s::text[]) AND case_id = ANY(%s::text[])"

    def mine(found: list[tuple]) -> list[tuple]:
        want = set(cells)
        return [r for r in found if (r[0], r[1]) in want]

    runs = {
        (r[0], r[1]): RunSummary(
            run_id=r[2], version=r[3], status=r[4], finished=r[5], code_version=r[6], reason=r[7], at=int(r[8])
        )
        for r in mine(
            rows(
                "SELECT DISTINCT ON (workflow, case_id) workflow, case_id, run_id, version, status, finished, "
                f"code_version, reason, at::text FROM runs WHERE {family} "
                "ORDER BY workflow, case_id, version DESC, run_id DESC",
                [ws, cs],
            )
        )
    }
    outputs = {
        (r[0], r[1]): (r[2], r[3], [] if r[4] is None else r[4])
        for r in mine(
            rows(
                f"SELECT DISTINCT ON (workflow, case_id) workflow, case_id, output, error, suspended_on FROM runs "
                f"WHERE {family} ORDER BY workflow, case_id, version DESC, run_id DESC",
                [ws, cs],
            )
        )
    }
    peeks: dict[tuple[str, str], list[tuple[str, bool]]] = {}
    for w, c, key, changed in mine(
        rows(f"SELECT workflow, case_id, key, changed FROM peeked WHERE {family} ORDER BY key", [ws, cs])
    ):
        peeks.setdefault((w, c), []).append((key, changed))
    sleeping = {
        (r[0], r[1]): (int(r[2]), r[3])
        for r in mine(
            rows(
                "SELECT DISTINCT ON (r.workflow, r.case_id) r.workflow, r.case_id, r.sleeps_until::text, "
                "EXISTS (SELECT FROM accepted a WHERE a.run_id = r.run_id AND a.scope = '') FROM runs r "
                "WHERE r.workflow = ANY(%s::text[]) AND r.case_id = ANY(%s::text[]) "
                "ORDER BY r.workflow, r.case_id, r.version DESC, r.run_id DESC",
                [ws, cs],
            )
        )
        if r[2] is not None
    }
    exists = {(r[0], r[1]) for r in mine(rows(f"SELECT workflow, case_id FROM cases WHERE {family}", [ws, cs]))}
    sealed = {
        (r[0], r[1]): r[2]
        for r in mine(rows(f"SELECT workflow, case_id, output FROM finished WHERE {family}", [ws, cs]))
    }
    stopped = bool(
        rows("SELECT 1 FROM facts WHERE kind = 'stop' AND workflow = %s AND case_id = %s", [workflow, case_id])
    )
    due = {
        (r[0], r[1]): r[2] for r in mine(rows(f"SELECT workflow, case_id, reason FROM due WHERE {family}", [ws, cs]))
    }
    by_run = {r.run_id: cell for cell, r in runs.items()}
    absent: dict[tuple[str, str], dict[str, tuple[str | None, int | None]]] = {}
    for run_id, key, ref, fire_at in rows(
        "SELECT run_id, key, ref, fire_at::text FROM intents WHERE run_id = ANY(%s::text[]) AND kind = 'read' "
        "AND val IS NULL ORDER BY key",
        [list(by_run)],
    ):
        absent.setdefault(by_run[run_id], {})[key] = (ref, None if fire_at is None else int(fire_at))
    probe = sorted(
        {k for reads in absent.values() for key, (ref, _) in reads.items() for k in (key, ref) if k}
        | {k for _, _, waits in outputs.values() for k in waits}
    )
    present = {k for (k,) in rows("SELECT key FROM current WHERE key = ANY(%s::text[])", [probe])}
    in_flight = {
        k: (wire.loads(v) or {}).get("open") or []
        for k, v in rows(
            "SELECT key, val::text FROM current WHERE key = ANY(%s::text[]) AND key LIKE 'undoable:%%'", [probe]
        )
    }

    approvals: dict[tuple[str, str], list[tuple[str, str, str]]] = {}
    for w, c, name, queue, fp in mine(
        rows(
            f"SELECT workflow, case_id, name, queue, fingerprint FROM approvals WHERE {family} ORDER BY name", [ws, cs]
        )
    ):
        approvals.setdefault((w, c), []).append((name, queue, fp))

    # What each awaited key is, for the notes.
    fps = [k.removeprefix("result:") for k in probe if k.startswith("result:") and not k.startswith("result:case:")]
    requests = {
        fp: (kind, wire.loads(req))
        for fp, kind, req in rows(
            "SELECT DISTINCT ON (fingerprint) fingerprint, kind, request::text FROM requests "
            "WHERE fingerprint = ANY(%s::text[]) ORDER BY fingerprint, at DESC",
            [fps],
        )
    }
    declared = {
        ref: (action, key)
        for ref, action, key in rows(
            "SELECT ref, val ->> 'action', val ->> 'key' FROM intents "
            "WHERE run_id = ANY(%s::text[]) AND kind = 'effect'",
            [list(by_run)],
        )
    }
    eids = [k.removeprefix("outcome:") for k in probe if k.startswith("outcome:")]
    states = {
        e: st for e, st in rows("SELECT effect_id, state FROM effect_state WHERE effect_id = ANY(%s::text[])", [eids])
    }
    gate = {(a, k): why for a, k, why in rows("SELECT action, key, why FROM held", [])}

    held: dict[tuple[str, str], list[tuple[str, str, str]]] = {}
    for w, c, action, key, why in mine(
        rows(
            "SELECT DISTINCT o.workflow, o.case_id, h.action, h.key, h.why FROM owned o "
            "JOIN held h ON h.action = o.val ->> 'action' AND h.key = o.val ->> 'key' "
            "WHERE o.kind = 'effect' AND o.workflow = ANY(%s::text[]) AND o.case_id = ANY(%s::text[]) "
            "AND NOT (o.held AND h.why = %s) ORDER BY 3, 4",
            [ws, cs, SELF_BLOCKED],
        )
    ):
        held.setdefault((w, c), []).append((action, key, why))
    for w, c, action, key in mine(
        rows(
            "SELECT DISTINCT o.workflow, o.case_id, s.action, s.key FROM owned o "
            "JOIN effect_state s ON s.effect_id = o.ref "
            "WHERE o.kind = 'effect' AND o.held AND s.state IN ('admitted', 'attempting', 'confirmed') "
            "AND o.workflow = ANY(%s::text[]) AND o.case_id = ANY(%s::text[]) ORDER BY 3, 4",
            [ws, cs],
        )
    ):
        run = runs.get((w, c))
        why = "held by a failed run" if run is not None and run.status == "failed" else HELD_BY_WAIT
        held.setdefault((w, c), []).append((action, key, why))

    # Undos of the effects this case declared, its steps and iterations included, whether or not it still exists.
    effects = [
        e
        for (e,) in rows(
            "SELECT DISTINCT effect_id FROM effect_declarers WHERE workflow = %s AND case_id = %s", [workflow, case_id]
        )
    ]
    effects += [
        e
        for (e,) in rows(
            "SELECT DISTINCT ref FROM owned WHERE kind = 'effect' "
            "AND workflow = ANY(%s::text[]) AND case_id = ANY(%s::text[])",
            [ws, cs],
        )
        if e not in effects
    ]
    originals = {
        e: a for e, a in rows("SELECT effect_id, action FROM effect_state WHERE effect_id = ANY(%s::text[])", [effects])
    }
    undos: dict[str, tuple[str, str, str]] = {}
    for (e,) in rows(
        "SELECT case_id FROM cases WHERE workflow LIKE 'undo:%%' AND case_id = ANY(%s::text[])", [effects]
    ):
        undos[e] = (originals.get(e, "?"), e, "waiting")
    for e, state in rows(
        "SELECT compensates, state FROM effect_state WHERE compensates = ANY(%s::text[]) "
        "AND state <> 'released' ORDER BY at",
        [effects],
    ):
        undos[e] = (originals.get(e, "?"), e, state)
    notices = [
        (a, k, e)
        for _, _, a, k, e in mine(
            rows(
                f"SELECT DISTINCT workflow, case_id, action, key, effect_id FROM notices WHERE {family} ORDER BY 3, 4",
                [ws, cs],
            )
        )
    ]
    voided = [
        f"{workflow}/{case_id}/{scope}"
        for (scope,) in rows(
            "SELECT scope FROM voided WHERE workflow = %s AND case_id = %s ORDER BY 1", [workflow, case_id]
        )
    ]

    # The root's steps and iterations: the sealed ones, and those its newest run is in.
    sealed_scopes = {
        scope
        for (scope,) in rows(
            "SELECT scope FROM seal_state s WHERE workflow = %s AND case_id = %s AND state = 'sealed' AND scope <> '' "
            "AND scope NOT LIKE 'timer:%%' AND NOT EXISTS (SELECT FROM voided v WHERE v.workflow = s.workflow "
            "AND v.case_id = s.case_id AND v.scope = s.scope)",
            [workflow, case_id],
        )
    }
    root_run = runs.get(root)
    in_run: dict[str, str] = {}  # Read key -> the scope the newest run read it in.
    ended: set[str] = set()
    if root_run is not None:
        for kind, key, scope in rows(
            "SELECT kind, key, scope FROM intents WHERE run_id = %s AND scope IS NOT NULL", [root_run.run_id]
        ):
            if kind == "read":
                in_run[key] = scope
            elif kind == "scope":
                ended.add(scope)

    def note(key: str, fire_at: int | None) -> str:
        where = in_run.get(key)
        text = what(key, fire_at)
        if where is None or key.startswith(("sealed:", "checkpoint:")):
            return text
        return f"{text}, in {_scope_label(where)}"

    def what(key: str, fire_at: int | None) -> str:
        if key.startswith("sealed:"):
            return _scope_label(parse_key(key).components[2])
        if key.startswith("result:case:"):
            return f"child {'/'.join(parse_key(key).components)}"
        if key.startswith("result:"):
            kind, req = requests.get(key.removeprefix("result:"), (None, {}))
            if kind == "person":
                return f"approval {req.get('name')!r} in queue {req.get('queue')}"
            if kind == "observe":
                return f"observable {req.get('observe')} {wire.dumps(req.get('args'))}"
            return f"an answer ({key})"
        if key.startswith("outcome:"):
            eid = key.removeprefix("outcome:")
            action, ekey = declared.get(eid, ("?", "?"))
            state = states.get(eid)
            why = state if state not in (None, "released") else gate.get((action, ekey), "not yet admitted")
            return f"effect {action} {ekey}: {why}"
        if key.startswith("decision:"):
            eid = key.removeprefix("decision:")
            action, ekey = declared.get(eid, ("?", "?"))
            return f"a decision on unknown effect {action} {ekey} ({eid}): mz-workflows decide {eid} ..."
        if key.startswith("undoable:"):
            waits = [
                f"{' '.join(declared.get(e['effect_id'], ('?', '?')))} "
                + ("unknown, awaiting a decision on " + e["effect_id"] if e["state"] == "unknown" else "in flight")
                for e in in_flight.get(key, [])
                if e["state"] != "unsent"
            ]
            return f"ctx.undo(), until nothing the case owns is in flight{': ' + ', '.join(waits) if waits else ''}"
        if key.startswith("after:"):
            name = parse_key(key).components[-1]
            if (scope := in_run.get(key)) is not None and name.startswith(scope + "/"):
                name = name[len(scope) + 1 :]
            when = "" if fire_at is None else f" at {_iso(fire_at)}"
            return f"timer {name}{when}"
        if key.startswith("event_count:"):
            return f"event {parse_key(key).components[-1]!r}"
        if key.startswith("event_page:"):
            name, page = parse_key(key).components[2:]
            return f"event {name!r}" if page == "0" else f"event {name!r} page {page}"
        if key.startswith("checkpoint:"):
            kind, _, name = parse_key(key).components[2].partition(":")
            return f"the newest iteration of {unescape(name.split('~', 1)[0])!r}"
        if key.startswith("input:"):
            return "the case's input"
        if key.startswith("row:"):
            rel, rid, col = parse_key(key).components
            return f"{col} of row {rid} of {rel}"
        return key

    def one(cell: tuple[str, str]) -> CaseDescription:
        run = runs.get(cell)
        is_sealed = cell in sealed
        if cell == root and stopped and not is_sealed:
            status: CaseStatus = "stopped"
        elif is_sealed:
            status = "done"
        elif run is None:
            status = "new" if cell in exists else "absent"
        elif run.status == "failed":
            status = "failed"
        elif run.status == "pending":
            status = "waiting"
        else:
            status = "sealing" if run.finished else ("live" if cell in exists else "ended")
        waiting: list[str] = []
        notes: dict[str, str] = {}
        output, error, waits = outputs.get(cell, (None, None, []))
        output_waits = list(waits)
        reads = absent.get(cell, {})
        if status == "live":  # The timers the run reached.
            waits = [k for k in reads if k.startswith("after:")]
        if status in ("waiting", "live"):
            for k in waits:
                ref, f = reads.get(k, (None, None))
                if k.startswith("race:"):
                    if ref is not None and ref not in present and k not in present:
                        waiting.append(ref)
                        notes[ref] = f"{note(ref, None)}, until {_iso(f) if f else 'its timeout'}"
                elif k.startswith(("row:", "undoable:")) or k not in present:  # Present, and still waited on.
                    waiting.append(k)
                    notes[k] = note(k, f)
        sleeps, accepted = sleeping.get(cell, (None, False))
        holds_because = None
        if status == "waiting" and sleeps is None:
            named = [k for k in dict.fromkeys(output_waits) if not k.startswith("after:")]
            if named:
                holds_because = (
                    f"it also waits on {notes.get(named[0], what(named[0], None))}, which can come at any moment"
                )
            elif output_waits:
                holds_because = "its timer is already due"
        waits = "; ".join(notes[k] for k in dict.fromkeys(waiting) if k in notes)
        held_fx = [
            (a, k, f"{why}, which waits on {waits}" if status == "waiting" and waits and why in WAIT_HOLDS else why)
            for a, k, why in held.get(cell, [])
        ]
        return CaseDescription(
            workflow=cell[0],
            case_id=cell[1],
            status=status,
            sealed=is_sealed,
            latest_run=run,
            waiting_on=list(dict.fromkeys(waiting)),
            held_effects=held_fx,
            pending_requests=[name for name, _, _ in approvals.get(cell, [])],
            last_rerun_reason="" if run is None else run.reason,
            due=None if is_sealed else due.get(cell),
            output=sealed.get(cell, output if status in ("done", "live") else None),
            error=error if status == "failed" else None,
            notes=notes,
            sleeps_until=sleeps if status == "waiting" else None,
            accepted=accepted if status == "waiting" else False,
            holds_because=holds_because,
            peeks=peeks.get(cell, []),
        )

    def within(scope: str | None, outer: str) -> bool:
        return scope is not None and (scope == outer or scope.startswith(outer + "/"))

    def scope_of(scope: str, top: CaseDescription) -> CaseDescription:
        """A step or iteration of the root, described as a case under it: done once sealed, sealing once it
        ended in the newest run, else as the newest run stands, waiting on the keys it read in the scope."""
        if scope in sealed_scopes:
            status: CaseStatus = "done"
        elif scope in ended:
            status = "sealing"
        elif top.status in ("failed", "waiting"):
            status = top.status
        else:
            status = "open"
        waits = [k for k in top.waiting_on if within(in_run.get(k), scope)] if status in ("waiting", "open") else []
        asks = [name for name, _, _, sc in scoped_approvals if within(sc, scope)]
        return CaseDescription(
            workflow=workflow,
            case_id=f"{case_id}/{scope}",
            status=status,
            sealed=status == "done",
            latest_run=top.latest_run,
            waiting_on=waits,
            held_effects=[],
            pending_requests=asks,
            last_rerun_reason=top.last_rerun_reason,
            notes={k: top.notes[k] for k in waits if k in top.notes},
        )

    scoped_approvals = [
        (name, queue, fp, sc)
        for name, queue, fp, sc in rows(
            "SELECT name, queue, fingerprint, scope FROM approvals WHERE workflow = %s AND case_id = %s "
            "AND scope IS NOT NULL ORDER BY name",
            [workflow, case_id],
        )
    ]
    top = one(root)
    kids = [one(c) for c in below]
    open_kids = [k for k in kids if not k.sealed]
    reading = set(in_run.values()) | ended
    gone = {v.removeprefix(f"{workflow}/{case_id}/") for v in voided}
    steps = [scope_of(sc, top) for sc in sorted(reading - sealed_scopes - gone)] if top.status != "done" else []
    return replace(
        top,
        pending_requests=[*top.pending_requests, *(r for k in kids for r in k.pending_requests)],
        held_effects=[*top.held_effects, *(h for k in kids for h in k.held_effects)],
        undos=list(undos.values()),
        voided=voided,
        notices=notices,
        children=[*steps, *open_kids],
        finished_children=len(sealed_scopes) + len(kids) - len(open_kids),
    )


def _scope_label(scope: str) -> str:
    """A step or iteration as a body names it, from its innermost scope segment."""
    kind, _, rest = scope.rsplit("/", 1)[-1].partition(":")
    name, _, label = rest.rpartition(":")
    name = unescape(name.split("~", 1)[0])
    if kind in ("each", "loop"):
        return f"iteration {label} of {name!r}"
    return f"step {name}"


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=UTC).isoformat(timespec="seconds")
