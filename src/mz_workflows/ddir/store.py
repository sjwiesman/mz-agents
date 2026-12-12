"""The engine's tables, held by the runtime, and the rows each write feeds to the engine program.

The runtime is the engine's only writer. It keeps every row it writes, with its text and JSON, and feeds
the engine the integers the program decides on (`engine.ddp` documents each input). Lookups of what the
runtime wrote itself, such as a case's previous run or a call's request, read these tables; every
decision reads the program's outputs.

Each `record_*` method updates the tables and returns the engine rows to write, as
`(input, key, val, diff)`, for `Engine.write`. The caller writes them in one epoch.
"""

from __future__ import annotations

import os
import pickle
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from mz_workflows.ddir.codec import NULL, Names
from mz_workflows.ddir.engine import CASE_SCOPE, Engine
from mz_workflows.protocol import wire
from mz_workflows.protocol.identity import commit_effect_id
from mz_workflows.protocol.keys import (
    checkpoint_key,
    child_result_key,
    decision_key,
    events_key,
    events_since_key,
    events_since_source,
    input_key,
    loop_of,
    obligation_key,
    outcome_key,
    parse_key,
    released_key,
    result_key,
    row_key,
    sealed_key,
    stay_case_id,
    undoable_key,
)

Row = tuple[str, Any, Any, int]

STATUS = {"done": 1, "pending": 2, "failed": 3}
KIND = {"observe": 1, "person": 2}
STATE = {"attempting": 2, "confirmed": 3, "failed": 4, "unknown": 5, "compensated": 6}
STATE_NAME = {code: name for name, code in STATE.items()}
CHOICE = {"done": 1, "reissue": 2, "abandon": 3}
AUTO_UNDO = ("undo:",)  # Workflows whose compensations void the seals of the effects they undo.


def chain(scope: str | None) -> list[str]:
    """`scope` and every scope enclosing it: each prefix that ends before a `/`, as the SQL engine's
    `substr(i.scope, 1, length(s.scope) + 1) = s.scope || '/'` matches them."""
    if scope is None:
        return []
    return [scope, *(scope[:i] for i, c in enumerate(scope) if c == "/")]


@dataclass
class Run:
    run_id: str
    workflow: str
    case_id: str
    version: int
    status: str
    finished: bool
    output: Any
    error: str | None
    reason: str
    read_at: int
    at: int
    code_version: str
    input: Any  # The case's input as the run read it.
    # {key, val (wire text or None), ref, fire_at, scope, premise}. A held peek's `ref` is the run that first saw `val`.
    reads: list[dict] = field(default_factory=list)
    effects: list[dict] = field(default_factory=list)  # {effect_id, action, key, args, ready_at, scope, ...}
    children: list[dict] = field(default_factory=list)  # {workflow, case_id, input, retain_ms, scope}
    scopes: list[dict] = field(default_factory=list)  # {scope, output, input}
    logs: list[Any] = field(default_factory=list)
    sleeps_until: int | None = None  # A timed wait: the least deadline of the timers it waits on.
    suspended_on: list[str] = field(default_factory=list)  # A pending run: the keys it waits on.


@dataclass
class Request:
    workflow: str
    fingerprint: str
    kind: str
    request: dict
    at: int
    code_version: str


class Store:
    """The engine's tables. Not thread-safe: use it from the runtime's event loop."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.names: Names = engine.names
        self.runs: dict[str, Run] = {}
        self.by_case: dict[tuple[str, str], list[Run]] = defaultdict(list)
        self._newest: dict[tuple[str, str], Run] = {}  # case -> its run with the greatest (version, run_id)
        self.requests: dict[str, Request] = {}  # Newest per fingerprint.
        self.results: dict[str, list[tuple[Any, str | None, int, int | None]]] = defaultdict(list)
        self.outbox: dict[str, list[dict]] = defaultdict(list)
        self.seals: dict[tuple[str, str, str], dict] = {}  # Sealed rows, timers included.
        self.commitments: set[str] = set()  # Committed effects, as the program granted them.
        self.accepted: set[str] = set()  # Timed waits accepted as their case's decision, as the program granted them.
        # effect -> (obligation, issue) of the first declaration that commits it under an obligation.
        self._obligation_of: dict[str, tuple[str, int]] = {}
        self._obligations: dict[str, dict[str, dict]] = defaultdict(dict)  # obligation -> effect -> entry
        self.starts: dict[tuple[str, str], Any] = {}
        self.stops: set[tuple[str, str]] = set()
        # The stays of each row of a case relation, by (workflow, row key), oldest first: the ms its row
        # left, None while it is in the relation.
        self.stays: dict[tuple[str, str], list[int | None]] = defaultdict(list)
        self.graces: dict[str, int] = {}  # workflow -> its grace in ms
        self.responses: dict[str, list[dict]] = defaultdict(list)
        self.world: dict[str, dict[str, dict]] = defaultdict(dict)  # relation -> row id -> row
        self.events: dict[tuple[str, str, str], list[tuple[Any, int]]] = defaultdict(list)  # (payload, at)
        self._tails: dict[str, set[int]] = defaultdict(set)  # events: key -> the starts of its events_since: keys
        self._values: dict[str, tuple[int, int]] = {}  # key -> (since, value) fed to `values`
        self.effect_spend: dict[tuple[str, str], tuple[str, int]] = {}  # (effect, budget) -> (part, value * 1000)
        self.pauses: set[tuple[str | None, str]] = set()
        self.voided: set[tuple[str, str, str]] = set()  # Seals an automatic undo voided, as the engine reports them.
        # (workflow, case, loop) -> (index, seal) of its newest sealed iteration, and the loops with a voided one.
        self._loop_heads: dict[tuple[str, str, str], tuple[int, dict]] = {}
        self._loops: dict[tuple[str, str], set[str]] = defaultdict(set)  # case -> its loops with a sealed iteration
        self._voided_loops: set[tuple[str, str, str]] = set()
        self.undo_actions: dict[str, str] = {}  # action -> its undo action
        self.resolutions: dict[tuple[str, str], list[tuple[int, str]]] = defaultdict(list)
        self.decisions: dict[str, dict[str, Any]] = {}  # effect ID -> its decision's `decision:` value.
        self._reissues: set[str] = set()  # Effects whose `effect_reissues` row is written.
        self._declared: dict[str, dict] = {}  # effect -> its newest declaration, with the declaring case
        self._declarers: dict[str, set[tuple[str, str]]] = {}  # effect -> every case that declared it
        self._timers: dict[tuple[str, str], dict[str, int]] = {}  # case -> deadline by timed read key
        self.wal: Wal | None = None
        self._pinned: int | None = None  # The logged time of the write being replayed.

    # Names.

    def _n(self, text: str) -> int:
        return self.names.name(text)

    def _v(self, value: Any) -> int:
        return self.names.value(value)

    def _epoch(self, ms: int | None) -> int:
        """The epoch of a deadline: the first at or after it, 0 for none."""
        return 0 if ms is None else self.engine.epoch_at(ms)

    def _now(self) -> int:
        """The logical time a write is stamped with, in ms: the open epoch's, or the logged time of a write
        being replayed."""
        return self.engine.write_time() if self._pinned is None else self._pinned

    def _stamp(self) -> int:
        """The epoch a write is stamped with. A replayed write keeps its place in time: one from before the
        engine started has an epoch below 1, which the program reads as in the past."""
        return (
            self.engine.epoch if self._pinned is None else (self._pinned - self.engine.origin) // self.engine.epoch_ms
        )

    def _log(self, op: str, **args: Any) -> None:
        if self.wal is not None and self._pinned is None:
            self.wal.append({"op": op, "at": self._now(), "args": args})

    # Lookups.

    def newest(self, workflow: str, case_id: str) -> Run | None:
        return self._newest.get((workflow, case_id))

    def timers(self, workflow: str, case_id: str) -> dict[str, int]:
        """The case's deadlines by their timed read key."""
        return dict(self._timers.get((workflow, case_id), {}))

    def case_input(self, workflow: str, case_id: str) -> Any:
        """The input the case's newest run read, or None."""
        run = self.newest(workflow, case_id)
        return None if run is None else run.input

    # Writes.

    def record_run(self, run: Run, new_requests: list[Request], timers: dict[str, int]) -> list[Row]:
        """A run, its intents, the requests it makes for the first time or again, and the deadlines it
        moves (`timers`, by timed read key, kept here only: no view reads them)."""
        self._log("record_run", run=run, new_requests=new_requests, timers=timers)
        self.runs[run.run_id] = run
        self.by_case[(run.workflow, run.case_id)].append(run)
        top = self._newest.get((run.workflow, run.case_id))
        if top is None or (run.version, run.run_id) > (top.version, top.run_id):
            self._newest[(run.workflow, run.case_id)] = run
        rn, wf, case = self._n(run.run_id), self._n(run.workflow), self._n(run.case_id)
        at = self._stamp()
        rows: list[Row] = [
            (
                "runs",
                (rn,),
                (wf, case, run.version, STATUS[run.status], int(run.finished), at, self._v(run.output)),
                1,
            ),
        ]
        for r in run.reads:
            if not r.get("premise", True):
                continue  # A peek feeds no input: the program derives nothing from it.
            val = NULL if r["val"] is None else self.names.value_of_text(r["val"])
            fire = self._epoch(r["fire_at"])
            fired = NULL
            if r["fire_at"] is not None and r["ref"] is None:
                fired = self._v({"fired_at": str(r["fire_at"])})
            scopes = [self._n(s) for s in chain(r["scope"])]
            rows.append(
                (
                    "reads",
                    (rn, self._n(r["key"]), self.names.opt(r["scope"])),
                    (val, fire, fired, self.names.opt(r["ref"]), scopes),
                    1,
                )
            )
        for e in run.effects:
            for sp in e.get("spend") or []:
                milli = 0 if sp.get("value") is None else round(float(sp["value"]) * 1000)
                k = (e["effect_id"], sp["budget"])
                old = self.effect_spend.get(k)
                if old is None or milli > old[1]:
                    self.effect_spend[k] = (sp["part"], milli)
                    key = (self._n(e["effect_id"]), self._n(sp["budget"]))
                    if old is not None:
                        rows.append(("effect_spend", key, (self._n(old[0]), old[1]), -1))
                    rows.append(("effect_spend", key, (self._n(sp["part"]), milli), 1))
            if e.get("compensates"):
                rows.append(("effect_compensates", (self._n(e["effect_id"]),), (self._n(e["compensates"]),), 1))
            if e.get("reissue_of") and e["effect_id"] not in self._reissues:
                self._reissues.add(e["effect_id"])
                rows.append(("effect_reissues", (self._n(e["effect_id"]),), (self._n(e["reissue_of"]),), 1))
            if e.get("mode") == "commit" and e.get("obligation") and e["effect_id"] not in self._obligation_of:
                self._obligation_of[e["effect_id"]] = (e["obligation"], e.get("issue") or 0)
                rows.append(("obligations", (self._n(e["effect_id"]),), (self._n(e["obligation"]),), 1))
            commit_at, commit_after = e.get("commit_at_ms"), e.get("commit_after_ms")
            if e.get("mode") == "commit" or commit_at is not None or commit_after is not None:
                per = self.engine.epoch_ms
                cols = (
                    int(e.get("mode") == "commit"),
                    self._epoch(commit_at),
                    0 if commit_after is None else -(-commit_after // per),
                )
                rows.append(("commits", (rn, self._n(e["effect_id"])), cols, 1))
            ready = self._epoch(e["ready_at"])
            payload = (self._n(e["action"]), self._n(e["key"]), ready, self._n(outcome_key(e["effect_id"])))
            rows.append(
                ("decls", (rn, 1, self._n(e["effect_id"])), (*payload, [self._n(s) for s in chain(e["scope"])]), 1)
            )
        if run.sleeps_until is not None:
            rows.append(("sleeps", (rn,), (), 1))
        for c in run.children:
            payload = (
                self._n(c["workflow"]),
                self._n(c["case_id"]),
                self._n(input_key(c["workflow"], c["case_id"])),
                self._v(c["input"]),
            )
            child = self._n(f"child:{c['workflow']}/{c['case_id']}")
            rows.append(("decls", (rn, 2, child), (*payload, [self._n(s) for s in chain(c["scope"])]), 1))
        for d in run.scopes:
            prev = d["input"].get("prev") if isinstance(d["input"], dict) else None
            rows.append(("scopes_done", (rn, self._n(d["scope"])), (self.names.opt(prev),), 1))
            cols = self._seal_values(run.workflow, run.case_id, d["scope"], d["output"], d["input"])
            rows.append(("seal_values", (rn, self._n(d["scope"])), cols, 1))
        if run.status == "done" and run.finished:
            cols = self._seal_values(run.workflow, run.case_id, CASE_SCOPE, run.output, run.input)
            rows.append(("seal_values", (rn, self._n(CASE_SCOPE)), cols, 1))
        for r in run.reads:
            if r["key"].startswith("events_since:"):
                source, start = events_since_source(r["key"])
                if start not in self._tails[source]:
                    self._tails[source].add(start)
                    rows += self._tail_values(source)
        if run.status == "failed":
            failed = {"status": "failed", "output": None, "error": run.error, "input": run.input}
            rows.append(("failures", (rn,), (self._n(child_result_key(run.workflow, run.case_id)), self._v(failed)), 1))
        for req in new_requests:
            first = req.fingerprint not in self.requests
            self.requests[req.fingerprint] = req
            if first:
                case_id = req.request["case"]
                rows.append(
                    (
                        "requests",
                        (self._n(req.fingerprint),),
                        (self._n(req.workflow), self._n(case_id), KIND[req.kind], self._n(result_key(req.fingerprint))),
                        1,
                    )
                )
        for key, fire_at in timers.items():
            self.seals[(run.workflow, run.case_id, "timer:" + key)] = {"run_id": run.run_id, "fire_at": fire_at}
            self._timers.setdefault((run.workflow, run.case_id), {})[key] = fire_at
        for e in run.effects:
            self._declared[e["effect_id"]] = {**e, "case_id": run.case_id}
            self._declarers.setdefault(e["effect_id"], set()).add((run.workflow, run.case_id))
        return rows

    def record_result(self, fingerprint: str, result: Any, error: str | None, expires_in: int | None) -> list[Row]:
        """A call's answer, expiring `expires_in` ms after it lands when set."""
        self._log("record_result", fingerprint=fingerprint, result=result, error=error, expires_in=expires_in)
        at = self._now()
        expires_at = None if expires_in is None else at + expires_in
        self.results[fingerprint].append((None if error else result, error, at, expires_at))
        val = self._v({"result": None if error else result, "error": error})
        key = self._n(result_key(fingerprint))
        return [("results", (self._n(fingerprint),), (key, val, self._stamp(), self._epoch(expires_at)), 1)]

    def record_response(self, fingerprint: str, response: dict) -> list[Row]:
        """An answer to a request to a person: {outcome, note, approver, shown, edited}."""
        self._log("record_response", fingerprint=fingerprint, response=response)
        self.responses[fingerprint].append(response)
        result = {k: response[k] for k in ("outcome", "note", "approver", "edited")}
        val = self._v({"result": result, "error": None})
        return [("responses", (self._n(fingerprint),), (self._n(result_key(fingerprint)), val, self._stamp()), 1)]

    def record_outbox(
        self,
        effect: dict,
        state: str,
        *,
        error: str | None = None,
        result: Any = None,
        auto: bool = False,
        admission: bool = False,
        ended: list[str] | None = None,
        released_by: str | None = None,
    ) -> list[Row]:
        """One outbox row of an effect: {effect_id, action, key, args, workflow, compensates, and for an
        update replaces and via}. A `compensated` row's outcome carries `auto`: whether an undo case the
        engine started, not the owning case, undid it. The first `attempting` row of an admission
        (`admission`) also records what the admission read: the effect it replaces (`replaces`) and the
        ended effects of its key (`ended`). An `auto` compensation also sets the effect's `released:` key,
        `{"by": released_by}` (`undo` or `update`)."""
        self._log(
            "record_outbox",
            effect=effect,
            state=state,
            error=error,
            result=result,
            auto=auto,
            admission=admission,
            ended=ended,
            released_by=released_by,
        )
        at = self._now()
        row = {**effect, "state": state, "error": error, "result": result, "at": at}
        if ended:
            row["ended"] = list(ended)
        self.outbox[effect["effect_id"]].append(row)
        outcome = NULL
        if state != "attempting":
            value = {"state": state, "result": result, "error": error}
            if state == "compensated":
                value["auto"] = auto
            outcome = self._v(value)
        rows: list[Row] = [
            (
                "outbox",
                (self._n(effect["effect_id"]),),
                (
                    self._n(effect["action"]),
                    self._n(effect["key"]),
                    STATE[state],
                    self._stamp(),
                    self._n(outcome_key(effect["effect_id"])),
                    outcome,
                    self.names.opt(effect.get("compensates")),
                    int(str(effect.get("workflow", "")).startswith(AUTO_UNDO)),
                ),
                1,
            )
        ]
        if state == "compensated" and auto:
            rows += self._set_value(released_key(effect["effect_id"]), 0, {"by": released_by or "undo"})
        if admission:
            if effect.get("replaces"):
                rows.append(("replacements", (self._n(effect["effect_id"]),), (self._n(effect["replaces"]),), 1))
            rows += [("ended_marks", (self._n(e),), (), 1) for e in ended or ()]
        return rows

    def confirmed_result(self, effect_id: str) -> Any:
        """What the action body returned when the effect confirmed, or None."""
        for row in reversed(self.outbox.get(effect_id, [])):
            if row["state"] == "confirmed":
                return row["result"]
        return None

    def granted_commitment(self, effect_id: str) -> list[Row]:
        """Keeps a commitment the program granted, and logs it so a restart restores it. Returns the rows
        of the `obligation:` value it adds to, for the runtime to write."""
        if effect_id in self.commitments:
            return []
        self.commitments.add(effect_id)
        if self.wal is not None:
            self.wal.append({"op": "record_commitment", "at": self._now(), "args": {"effect_id": effect_id}})
        return self._obligation_rows(effect_id)

    def granted_wait(self, run_id: str) -> None:
        """Keeps the acceptance of a timed wait the program granted, and logs it so a restart restores it."""
        if run_id in self.accepted:
            return
        self.accepted.add(run_id)
        if self.wal is not None:
            self.wal.append({"op": "record_wait", "at": self._now(), "args": {"run_id": run_id}})

    def record_wait(self, run_id: str) -> list[Row]:
        """The acceptance of a timed wait granted before a restart, as its log record restores it: its
        `waits_restored` row. Only `replay` calls it; the program grants every other acceptance."""
        if run_id in self.accepted:
            return []
        self.accepted.add(run_id)
        return [("waits_restored", (self._n(run_id),), (), 1)]

    def record_commitment(self, effect_id: str) -> list[Row]:
        """A commitment granted before a restart, as its log record restores it: its `commitments_restored`
        row, and its `obligation:` value. Only `replay` calls it; the program grants every other
        commitment."""
        if effect_id in self.commitments:
            return []
        self.commitments.add(effect_id)
        return [("commitments_restored", (self._n(effect_id),), (), 1), *self._obligation_rows(effect_id)]

    def _obligation_rows(self, effect_id: str) -> list[Row]:
        """The `obligation:` value of the obligation a commitment is recorded for: every effect committed
        under it, oldest issue first, each with its issue for the obligation, the args it was declared with
        and its own issue. A conversion, or an effect recorded under another ID, is issue 0."""
        found = self._obligation_of.get(effect_id)
        if found is None:
            return []
        obligation, issue = found
        own = commit_effect_id(obligation, issue) == effect_id
        args = (self._declared.get(effect_id) or {}).get("args")
        entries = self._obligations[obligation]
        entries[effect_id] = {"issue": issue if own else 0, "effect_id": effect_id, "args": args, "effect_issue": issue}
        value = sorted(entries.values(), key=lambda x: (x["issue"], x["effect_id"]))
        return self._set_value(obligation_key(obligation), self._stamp(), value)

    def _seal_values(self, workflow: str, case_id: str, scope: str, output: Any, input: Any) -> tuple:
        """The `seal_values` columns of sealing `scope` (CASE_SCOPE: the case) with `output` and `input`. A case
        seal's key is the case's `result:case:` key, a step's its `sealed:` key."""
        if scope == CASE_SCOPE:
            key = child_result_key(workflow, case_id)
            val = {"status": "done", "output": output, "error": None, "input": input}
        else:
            key = sealed_key(workflow, case_id, scope)
            val = {"status": "done", "output": output, "input": input}
        prev = input.get("prev") if isinstance(input, dict) and scope != CASE_SCOPE else None
        void = NULL if scope == CASE_SCOPE else self._v({"status": "voided", "output": output, "input": input})
        iteration = loop_of(scope) if scope != CASE_SCOPE else None
        checkpoint = None if iteration is None else checkpoint_key(workflow, case_id, iteration[0])
        return (
            self._n(key),
            self._v(val),
            self.names.opt(checkpoint),
            self.names.opt(prev),
            void,
            [] if scope == CASE_SCOPE else [self._n(s) for s in chain(scope)],
        )

    def _sealed_io(self, run_id: str, scope: str) -> tuple[Any, Any]:
        """The output and input a seal of `scope` by `run_id` records."""
        run = self.runs[run_id]
        if scope == CASE_SCOPE:
            return run.output, run.input
        done = next(d for d in run.scopes if d["scope"] == scope)
        return done["output"], done["input"]

    def granted_seal(self, workflow: str, case_id: str, scope: str, run_id: str, epoch: int) -> list[Row]:
        """Keeps a seal the program granted, which appeared at `epoch`, and logs it so a restart restores it.
        Returns the rows that move an iteration's loop `checkpoint:` key to it."""
        output, input = self._sealed_io(run_id, scope)
        at = self.engine.ms(epoch)
        if self.wal is not None:
            args = {"workflow": workflow, "case_id": case_id, "scope": scope, "run_id": run_id}
            self.wal.append({"op": "record_seal", "at": at, "args": {**args, "output": output, "input": input}})
        self.seals[(workflow, case_id, scope)] = {"run_id": run_id, "output": output, "input": input, "at": at}
        iteration = loop_of(scope) if scope != CASE_SCOPE else None
        if iteration is None:
            return []
        self._head(workflow, case_id, iteration, self.seals[(workflow, case_id, scope)])
        return self._checkpoint(workflow, case_id, iteration[0])

    def record_seal(self, workflow: str, case_id: str, scope: str, run_id: str, output: Any, input: Any) -> list[Row]:
        """A seal granted before a restart, as its log record restores it: its `seals_restored` row and, for an
        iteration, its loop's `checkpoint:` key. Only `replay` calls it; the program grants every other seal."""
        self.seals[(workflow, case_id, scope)] = {"run_id": run_id, "output": output, "input": input, "at": self._now()}
        cols = self._seal_values(workflow, case_id, scope, output, input)
        key = (self._n(workflow), self._n(case_id), self._n(scope))
        rows: list[Row] = [("seals_restored", key, (self._n(run_id), self._stamp(), *cols), 1)]
        iteration = loop_of(scope) if scope != CASE_SCOPE else None
        if iteration is not None:
            self._head(workflow, case_id, iteration, self.seals[(workflow, case_id, scope)])
            rows += self._checkpoint(workflow, case_id, iteration[0])
        return rows

    def _head(self, workflow: str, case_id: str, iteration: tuple[str, int], row: dict) -> None:
        """Notes a sealed iteration: it is its loop's head when its index is the greatest sealed so far."""
        loop, idx = iteration
        self._loops[(workflow, case_id)].add(loop)
        head = self._loop_heads.get((workflow, case_id, loop))
        if head is None or idx >= head[0]:
            self._loop_heads[(workflow, case_id, loop)] = (idx, row)

    def _checkpoint(self, workflow: str, case_id: str, loop: str) -> list[Row]:
        """The `checkpoint:` value of a loop: its newest sealed iteration, `voided` once an automatic undo
        voided one of its iterations."""
        idx, row = self._loop_heads[(workflow, case_id, loop)]
        status = "voided" if (workflow, case_id, loop) in self._voided_loops else "done"
        point = {"status": status, "index": idx, "output": row["output"], "input": row["input"]}
        return self._set_value(checkpoint_key(workflow, case_id, loop), self.engine.epoch_at(row["at"]), point)

    def _set_value(self, key: str, since: int, value: Any) -> list[Row]:
        """Rows replacing the `values` row of `key` with (since, value), or removing it when value is None."""
        rows: list[Row] = []
        old = self._values.pop(key, None)
        if old is not None:
            rows.append(("values", (self._n(key),), old, -1))
        if value is not None:
            new = (since, self._v(value))
            self._values[key] = new
            rows.append(("values", (self._n(key),), new, 1))
        return _consolidate(rows)

    def record_event(self, workflow: str, case_id: str, name: str, payload: Any) -> list[Row]:
        """An event sent to a case: its `events:` key holds every payload in order, appeared with the first,
        and each `events_since:` key a run read holds those after its start."""
        self._log("record_event", workflow=workflow, case_id=case_id, name=name, payload=payload)
        stream = self.events[(workflow, case_id, name)]
        stream.append((payload, self._now()))
        source = events_key(workflow, case_id, name)
        since = self.engine.epoch_at(stream[0][1])
        return self._set_value(source, since, [p for p, _ in stream]) + self._tail_values(source)

    def _tail_values(self, source: str) -> list[Row]:
        """The `events_since:` values of every tail of `source` a run read."""
        wf, case, name = _stream(source)
        payloads = [p for p, _ in self.events.get((wf, case, name), [])]
        rows: list[Row] = []
        for start in sorted(self._tails[source]):
            rest = payloads[start:]
            rows += self._set_value(events_since_key(wf, case, name, start), 0, rest or None)
        return rows

    def replay(self, records: list[dict]) -> list[Row]:
        """Applies logged writes again, each at the logical time it was made, and returns the engine rows that
        restore them, consolidated."""
        rows: list[Row] = []
        for rec in records:
            self._pinned = rec["at"]
            try:
                args = dict(rec["args"])
                if rec["op"] == "record_run" and isinstance(args["run"], dict):
                    args["run"] = Run(**args["run"])
                    args["new_requests"] = [Request(**r) for r in args["new_requests"]]
                rows += getattr(self, rec["op"])(**args)
            finally:
                self._pinned = None
        return _consolidate(rows)

    def manifest_rows(self, manifests: list[Any]) -> list[Row]:
        """Each action's budgets, in epochs and value times 1000, and the actions whose conflicts go to the
        version ready first."""
        rows: list[Row] = []
        seen: set[str] = set()
        per = self.engine.epoch_ms
        for m in manifests:
            for a in m.actions:
                if a.name in seen:
                    continue
                seen.add(a.name)
                for b in a.budgets:
                    rows.append(
                        (
                            "budgets",
                            (self._n(a.name), self._n(b.name)),
                            (
                                b.rate_count or 0,
                                -(-(b.rate_ms or 0) // per),
                                -1 if b.value_limit is None else round(b.value_limit * 1000),
                                -(-(b.value_ms or 0) // per),
                                int(b.on_exceed == "fail"),
                                int(b.count_undone),
                            ),
                            1,
                        )
                    )
                if a.on_conflict == "first":
                    rows.append(("first_actions", (self._n(a.name),), (), 1))
                if a.undo is not None:
                    self.undo_actions[a.name] = a.undo
                    rows.append(("undo_actions", (self._n(a.name),), (self._n(f"undo:{a.name}"),), 1))
                if a.update is not None:
                    rows.append(("update_actions", (self._n(a.name),), (self._n(a.update),), 1))
            for w in m.workflows:
                if w.check is not None and w.check.kind == "hold":
                    rows.append(("hold_actions", (self._n(w.check.action),), (self._n(w.name),), 1))
                if w.cases is not None:
                    self.graces.setdefault(w.name, w.grace_ms)
        return _consolidate(rows)

    def declared(self, effect_id: str) -> dict | None:
        """The effect as the newest run that declared it declared it, with that run's workflow and case."""
        return self._declared.get(effect_id)

    def declarers(self, effect_id: str) -> set[tuple[str, str]]:
        return set(self._declarers.get(effect_id, ()))

    def derived_rows(
        self,
        cases: list[tuple[str, str]],
        orphans: dict[str, int],
        voided: set[tuple[str, str, str]],
        undoable: list[tuple[str, str, str, int]],
        undo_open: list[tuple[str, str, str, int]],
    ) -> list[Row]:
        """The `values` rows the program's outputs imply: the inputs of hold and undo cases, each case's
        `undoable:` key (`open` from `undo_open`, less the effects that compensate another, and `undoable`),
        and the checkpoints of loops whose voided iterations changed."""
        wanted: dict[str, Any] = {}
        for wf, case in cases:
            if wf.startswith("hold:"):
                e = self.declared(case)
                if e is not None:
                    wanted[input_key(wf, case)] = {"effect_id": case, "args": e["args"]}
            elif wf.startswith("undo:"):
                e = self.declared(case)
                if e is not None:
                    wanted[input_key(wf, case)] = {
                        "effect_id": case,
                        "args": e["args"],
                        "result": self.confirmed_result(case),
                    }
        per_case: dict[tuple[str, str], list[tuple[int, str]]] = defaultdict(list)
        for wf, case, eff, at in undoable:
            per_case[(wf, case)].append((at, eff))
        opened: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for wf, case, eff, state in sorted(undo_open):
            e = self.declared(eff)
            if e is None or e.get("compensates"):
                continue
            scope = e.get("scope")
            name = "in_flight" if state == STATE["attempting"] else "unknown" if state == STATE["unknown"] else "unsent"
            opened[(wf, case)].append({"effect_id": eff, "state": name, "scopes": [] if scope is None else [scope]})
        for wf, case in {*per_case, *opened}:
            listed = []
            for _at, eff in sorted(per_case.get((wf, case), []), key=lambda x: (-x[0], x[1])):
                e = self.declared(eff)
                assert e is not None  # A confirmed effect was declared.
                listed.append(
                    {"effect_id": eff, "action": e["action"], "args": e["args"], "result": self.confirmed_result(eff)}
                )
            wanted[undoable_key(wf, case)] = {"open": opened.get((wf, case), []), "undoable": listed}
        rows: list[Row] = []
        for key in [k for k in self._values if k.startswith(("input:", "undoable:")) and k not in wanted]:
            rows += self._set_value(key, 0, None)
        for key, value in wanted.items():
            if self._values.get(key, (None, None))[1] != self._v(value):
                rows += self._set_value(key, 0, value)
        if voided != self.voided:
            changed = voided ^ self.voided
            self.voided = set(voided)
            self._voided_loops = {
                (wf, case, it[0])
                for wf, case, sc in self.voided
                if sc != CASE_SCOPE and (it := loop_of(sc)) is not None
            }
            for wf, case in {(wf, case) for wf, case, _ in changed}:
                for loop in sorted(self._loops.get((wf, case), ())):
                    rows += self._checkpoint(wf, case, loop)
        return _consolidate(rows)

    def record_pause(self, workflow: str | None, action: str, paused: bool) -> list[Row]:
        """Pauses or resumes the effects of `action` (`*` for every action) declared by `workflow` (None for
        every workflow)."""
        if ((workflow, action) in self.pauses) == paused:
            return []
        self._log("record_pause", workflow=workflow, action=action, paused=paused)
        if paused:
            self.pauses.add((workflow, action))
        else:
            self.pauses.discard((workflow, action))
        return [("pauses", (self.names.opt(workflow), self._n(action)), (), 1 if paused else -1)]

    def record_decision(self, effect_id: str, choice: str, result: Any, decided_by: str, note: str | None) -> list[Row]:
        """An operator's decision on an `unknown` effect: its `decision:` key, and the program's `decisions`
        row. The caller checked that the effect is `unknown` and undecided."""
        self._log(
            "record_decision", effect_id=effect_id, choice=choice, result=result, decided_by=decided_by, note=note
        )
        self.decisions[effect_id] = {"choice": choice, "result": result, "decided_by": decided_by, "note": note}
        rows = self._set_value(decision_key(effect_id), 0, self.decisions[effect_id])
        if choice == "reissue":
            rows += self._set_value(released_key(effect_id), 0, {"by": "decision"})
        rows.append(("decisions", (self._n(effect_id),), (CHOICE[choice],), 1))
        return rows

    def record_resolution(self, action: str, key: str, effect_id: str) -> list[Row]:
        """An operator's choice of the version of (action, key) that may run."""
        self._log("record_resolution", action=action, key=key, effect_id=effect_id)
        self.resolutions[(action, key)].append((self._now(), effect_id))
        return [("resolutions", (self._n(action), self._n(key)), (self._stamp(), self._n(effect_id)), 1)]

    def record_start(self, workflow: str, case_id: str, input: Any) -> list[Row]:
        self._log("record_start", workflow=workflow, case_id=case_id, input=input)
        self.starts[(workflow, case_id)] = input
        wf, case = self._n(workflow), self._n(case_id)
        return [("starts", (wf, case), (self._n(input_key(workflow, case_id)), self._v(input)), 1)]

    def record_stop(self, workflow: str, case_id: str) -> list[Row]:
        if (workflow, case_id) in self.stops:
            return []
        self._log("record_stop", workflow=workflow, case_id=case_id)
        self.stops.add((workflow, case_id))
        return [("stops", (self._n(workflow), self._n(case_id)), (), 1)]

    def stay_case(self, workflow: str, row_id: str) -> str | None:
        """The case ID of the newest stay of a row of `workflow`'s case relation, None for a row that never
        entered it."""
        stays = self.stays.get((workflow, row_id))
        return None if not stays else stay_case_id(row_id, len(stays) - 1)

    def _stay_rows(self, workflow: str, row_id: str, present: bool) -> list[Row]:
        """The rows that record a row of `workflow`'s case relation entering it (`present`) or leaving it. A
        row that enters with no stay, or after its newest stay departed, starts a stay. One that leaves
        starts its stay's grace, and one back within the grace resumes the stay."""
        stays = self.stays[(workflow, row_id)]
        wf = self._n(workflow)
        now, grace = self._now(), self.graces.get(workflow, 0)
        rows: list[Row] = []
        if present:
            last = stays[-1] if stays else None
            if last is not None and now < last + grace:
                case = self._n(stay_case_id(row_id, len(stays) - 1))
                rows.append(("stay_leaves", (wf, case), (self._epoch(last + grace),), -1))
                stays[-1] = None
                return rows
            if stays and last is None:
                return rows
            if last is not None:
                old = self._n(stay_case_id(row_id, len(stays) - 1))
                rows.append(("case_rows", (wf, old), (), -1))
                rows.append(("stay_leaves", (wf, old), (self._epoch(last + grace),), -1))
            stays.append(None)
            rows.append(("case_rows", (wf, self._n(stay_case_id(row_id, len(stays) - 1))), (), 1))
            return rows
        if stays and stays[-1] is None:
            stays[-1] = now
            case = self._n(stay_case_id(row_id, len(stays) - 1))
            rows.append(("stay_leaves", (wf, case), (self._epoch(now + grace),), 1))
        return rows

    def row_value(self, key: str) -> Any:
        """The value of the `row:` key now, None while the row is absent."""
        relation, row_id, column = parse_key(key).components
        row = self.world[relation].get(row_id)
        return None if row is None else row.get(column)

    def world_rows(
        self, relation: str, row_id: str, row: dict | None, columns: list[str], case_of: list[str]
    ) -> list[Row]:
        """Replaces the row `row_id` of a user relation (None deletes it): one `row:` key per column, and a
        case of each workflow in `case_of` whose case relation it is."""
        self._log("world_rows", relation=relation, row_id=row_id, row=row, columns=columns, case_of=case_of)
        old = self.world[relation].get(row_id)
        rows: list[Row] = []
        for value, diff in ((old, -1), (row, 1)):
            if value is None:
                continue
            for c in columns:
                rows.append(("world", (self._n(row_key(relation, row_id, c)),), (self._v(value.get(c)),), diff))
        if (old is None) != (row is None):
            for wf in case_of:
                rows += self._stay_rows(wf, row_id, row is not None)
        if row is None:
            self.world[relation].pop(row_id, None)
        else:
            self.world[relation][row_id] = row
        return _consolidate(rows)


def _consolidate(rows: list[Row]) -> list[Row]:
    """Rows with their diffs summed, dropping the ones that cancel."""
    total: dict[tuple, int] = defaultdict(int)
    order: list[tuple] = []
    for name, key, val, diff in rows:
        k = (name, key, _hashable(val))
        if k not in total:
            order.append((name, key, val))
        total[k] += diff
    return [(n, k, v, total[(n, k, _hashable(v))]) for n, k, v in order if total[(n, k, _hashable(v))] != 0]


def _hashable(v: Any) -> Any:
    if isinstance(v, list):
        return tuple(_hashable(x) for x in v)
    if isinstance(v, tuple):
        return tuple(_hashable(x) for x in v)
    return v


def wire_value(text: str | None) -> Any:
    return None if text is None else wire.loads(text)


def _stream(source: str) -> tuple[str, str, str]:
    wf, case, name = parse_key(source).components
    return wf, case, name


class Wal:
    """The runtime's write-ahead log: one pickled record per write to the engine's tables, with the logical
    time it was made, each prefixed by its length. `append` buffers a record; `commit`, which the engine calls
    before it sends any write, puts every buffered record on disk (with `sync`, through fsync), so a write is
    durable before the engine sees it and one fsync covers every write of an epoch."""

    def __init__(self, path: str | Path, *, sync: bool = True) -> None:
        self.path = Path(path)
        self.sync = sync
        self._file = open(self.path, "ab")  # noqa: SIM115 - held open for the runtime's life
        self._dirty = False

    def read(self) -> list[dict]:
        """Every record written so far, oldest first. A torn last record, from a crash mid-write, is dropped."""
        records = []
        with open(self.path, "rb") as f:
            while len(head := f.read(4)) == 4:
                body = f.read(int.from_bytes(head, "little"))
                try:
                    records.append(pickle.loads(body))
                except (pickle.UnpicklingError, EOFError, ValueError):
                    break
        return records

    def append(self, record: dict) -> None:
        body = pickle.dumps(record, protocol=pickle.HIGHEST_PROTOCOL)
        self._file.write(len(body).to_bytes(4, "little") + body)
        self._dirty = True

    def commit(self) -> None:
        if not self._dirty:
            return
        self._file.flush()
        if self.sync:
            os.fsync(self._file.fileno())
        self._dirty = False

    def close(self) -> None:
        self.commit()
        self._file.close()
