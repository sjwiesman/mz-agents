"""Running workflows on the ddir engine for tests, with the interface of `mz_workflows.testing.Simulation`.

    with DdirSimulation(wf, actions=[refund], observables=[decide], views=[orders]) as sim:
        sim.table(orders).insert({"order_id": "o-1", "total_cents": 4000})
        sim.observable(decide).returns(Remedy(kind="refund", amount_cents=4000, rationale="damaged"))
        assert sim.start(wf, "c-1", ticket).result(timedelta(seconds=30)).output["kind"] == "refund"

It starts a `ddir_server` (`$MZ_WORKFLOWS_DDIR_SERVER`), installs the engine program and runs the ddir runtime
on a background event loop. No database is involved. The engine covers what `engine.ddp` lists, so
workflows that use events, loops, undo, budgets or rollouts do not run on it.
"""

from __future__ import annotations

import asyncio
import tempfile
import threading
import time
import uuid
from collections.abc import Sequence
from datetime import timedelta
from pathlib import Path
from typing import Any

from mz_workflows.client import (
    CHOICES,
    ApprovalRequest,
    CaseDescription,
    CaseHandle,
    CaseResult,
    Choice,
    Response,
    UnknownEffect,
    check_case_id,
    check_response,
    fingerprint_of,
    name_of,
)
from mz_workflows.ddir.engine import CASE_SCOPE, Engine
from mz_workflows.ddir.runtime import DdirConfig, DdirRuntime
from mz_workflows.ddir.server import DdirServer
from mz_workflows.ddir.store import wire_value
from mz_workflows.protocol.keys import row_id_text, stay_case_id
from mz_workflows.protocol.models import ViewDecl
from mz_workflows.runtime.dispatch import Kind
from mz_workflows.runtime.local import Faults, KindName, Link, link
from mz_workflows.sdk import Action, App, ApprovalClosedError, Observable, StepFn, View, Workflow
from mz_workflows.sdk._scopes import step_scope
from mz_workflows.sdk.jsonable import to_json
from mz_workflows.sdk.timescale import scaled
from mz_workflows.testing import ActionScript, ObservableScript


class DdirTable:
    """A world relation of a DdirSimulation: insert, update and delete its rows, as `Table` does."""

    def __init__(self, sim: DdirSimulation, view: ViewDecl) -> None:
        self.sim, self.view = sim, view

    def _id(self, key: Any) -> str:
        return row_id_text(key)

    def insert(self, row: Any) -> None:
        data = to_json(row)
        rid = self._id(data.get(self.view.key))
        self.sim._put(self.view.relation, rid, {c: data.get(c) for c in self.view.columns})

    def update(self, key: Any, **fields: Any) -> None:
        rid = self._id(key)
        old = self.sim._row(self.view.relation, rid)
        if old is None:
            return
        self.sim._put(self.view.relation, rid, {**old, **{c: to_json(v) for c, v in fields.items()}})

    def delete(self, key: Any) -> None:
        self.sim._put(self.view.relation, self._id(key), None)


class DdirSimulation:
    """Runs workflows on the ddir engine and runtime, for tests. The methods mirror Simulation's."""

    def __init__(
        self,
        *workflows: Workflow,
        actions: Sequence[Action] = (),
        observables: Sequence[Observable] = (),
        views: Sequence[View] = (),
        time_scale: float = 600.0,
        epoch_ms: int = 1,
        concurrency: int | None = None,
        workers: int = 1,
        wal_sync: bool = True,
    ) -> None:
        if time_scale <= 0:
            raise ValueError(f"time_scale must be positive, not {time_scale}")
        self.time_scale = time_scale
        self._factor = 1 / time_scale
        self._observables: dict[str, ObservableScript] = {}
        self._actions: dict[str, ActionScript] = {}
        for t in observables:
            self._observables.setdefault(t.name, ObservableScript(t))
        for a in actions:
            self._actions.setdefault(a.name, ActionScript(a))
        with scaled(self._factor):
            self.app = App(
                list(workflows),
                actions=[a.with_body(self._actions[a.name]._run) for a in actions],
                observables=[t.with_body(self._observables[t.name]._run) for t in observables],
                views=views,
                code_version="sim",
            )
            manifest = self.app.manifest()
        self._views: dict[str, ViewDecl] = {}
        for v in manifest.views:
            prior = self._views.get(v.relation)
            cols = list(dict.fromkeys([*(prior.columns if prior else []), *v.columns]))
            self._views[v.relation] = v.model_copy(update={"columns": cols})
        self._case_of: dict[str, list[str]] = {}
        for w in manifest.workflows:
            if w.cases is not None:
                self._case_of.setdefault(w.cases.relation, []).append(w.name)
        self._manifest = manifest
        self._faults = Faults()
        self._worker_count = workers
        self._workers_stopped = False
        self.workers: list[Link] = []

        self._epoch_ms = epoch_ms
        self._wal_sync = wal_sync
        # One limit for every queue, when given, in place of their defaults.
        queues = ("invoke", "call", "effect")
        self._limits: dict[str, Any] = {} if concurrency is None else {f"{q}_concurrency": concurrency for q in queues}
        self._dir = tempfile.TemporaryDirectory(prefix="mz-workflows-ddir-")
        self.wal = Path(self._dir.name) / "wal.jsonl"
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._thread.start()
        self._boot()

    def _boot(self) -> None:
        """Starts a server and a runtime that replays the simulation's log."""
        self.server = DdirServer()
        self.runtime = DdirRuntime(
            DdirConfig(
                manifests=[self._manifest],
                server=self.server,
                epoch_ms=self._epoch_ms,
                error_retry=timedelta(minutes=5) / self.time_scale,
                wal=str(self.wal),
                wal_sync=self._wal_sync,
                **self._limits,
            )
        )
        self._task = self._call(self._spawn())
        self.workers = []
        if not self._workers_stopped:
            self._call(self._connect())
        deadline = time.monotonic() + 30
        while not self.runtime.started.is_set():
            self._raise_if_dead()
            if time.monotonic() > deadline:
                raise TimeoutError("the ddir runtime did not start")
            time.sleep(0.02)

    async def _connect(self) -> None:
        with scaled(self._factor):
            for i in range(self._worker_count):
                joined = await link(self.runtime.dispatcher, self.app, faults=self._faults, name=f"sim-{i}")
                if not joined.connected:
                    raise RuntimeError("the ddir runtime refused a worker")
                self.workers.append(joined)

    def stop_workers(self, *, drain: bool = False) -> None:
        """Disconnects every worker (as Simulation.stop_workers)."""
        self._workers_stopped = True

        async def stop() -> None:
            for w in list(self.workers):
                if drain:
                    await w.stop()
                else:
                    w.kill()
                await w.closed()
                w.worker.close()
                self.workers.remove(w)

        self._call(stop())

    def start_workers(self) -> None:
        """Connects fresh workers (as Simulation.start_workers)."""
        self._workers_stopped = False
        self._call(self._connect())

    def kill_worker(self, worker: Link) -> None:
        """Disconnects one of `workers` as a crash does (as Simulation.kill_worker)."""

        async def kill() -> None:
            worker.kill()
            await worker.closed()
            self.workers.remove(worker)

        self._call(kill())

    def sent(self, kind: KindName) -> int:
        """How many items of `kind` the running runtime handed to workers."""
        return self.runtime.dispatcher.sent[Kind(kind)]

    def _halt(self) -> None:
        async def stop() -> None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            for w in self.workers:
                w.kill()
                await w.closed()
                w.worker.close()
            self.workers = []

        try:
            self._call(stop(), timeout=30)
        finally:
            self.server.stop()

    def restart(self) -> None:
        """Stops the runtime and the server, losing everything held in memory, then starts both again from the
        write-ahead log, as a crash and a restart would."""
        self._halt()
        self._boot()

    async def _spawn(self) -> asyncio.Task:
        async def run() -> None:
            with scaled(self._factor):
                await self.runtime.run()

        return asyncio.create_task(run())

    def _call(self, coro: Any, timeout: float | None = 60) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result(timeout)

    def _raise_if_dead(self) -> None:
        task = getattr(self, "_task", None)
        if task is not None and task.done() and not task.cancelled() and (e := task.exception()) is not None:
            raise e

    @property
    def _store(self) -> Any:
        return self.runtime.store

    def _write(self, rows: list) -> None:
        self._raise_if_dead()
        self._call(self.runtime.write(rows))

    # World.

    def _row(self, relation: str, row_id: str) -> dict | None:
        return self._store.world[relation].get(row_id)

    def _put(self, relation: str, row_id: str, row: dict | None) -> None:
        view = self._views[relation]

        async def put() -> None:
            rows = self._store.world_rows(relation, row_id, row, view.columns, self._case_of.get(relation, []))
            await self.runtime.write(rows)

        self._raise_if_dead()
        self._call(put())

    def table(self, view: View) -> DdirTable:
        return DdirTable(self, self._views[view.relation])

    def cases(self, workflow: Workflow) -> DdirTable:
        view = workflow.case_view()
        if view is None:
            raise ValueError(f"{workflow.name} has no case relation")
        return DdirTable(self, self._views[view.relation])

    # Cases.

    def start(self, workflow: Workflow | str, case_id: str, input: Any = None) -> CaseHandle:
        check_case_id(case_id)
        self._write_with(lambda s: s.record_start(name_of(workflow), case_id, to_json(input)))
        return CaseHandle(name_of(workflow), case_id, self)

    def case(self, workflow: Workflow | str, case_id: str) -> CaseHandle:
        check_case_id(case_id)
        return CaseHandle(name_of(workflow), case_id, self)

    def _case_id(self, workflow: Workflow | str, key: str) -> str:
        """The case of `key`: for a workflow with a case relation, its row's newest stay, else `key`."""
        return self._store.stay_case(name_of(workflow), key) or key

    def stop(self, workflow: Workflow | str, key: str) -> None:
        """Stops a case (as Client.stop): for a workflow with a case relation, the newest stay of the row
        `key`."""
        check_case_id(key)
        case_id = self._case_id(workflow, key)
        self._write_with(lambda s: s.record_stop(name_of(workflow), case_id))

    def describe(self, workflow: Workflow | str, case_id: str) -> CaseDescription:
        """Not supported on ddir: `CaseHandle.describe` needs the Materialize engine's views. Raises
        NotImplementedError."""
        raise NotImplementedError("DdirSimulation does not describe cases; use a Simulation")

    @property
    def _engine(self) -> Engine:
        engine = self.runtime.engine
        assert engine is not None  # The Simulation starts its runtime before it is used.
        return engine

    def stays(self, workflow: Workflow | str, key: str) -> list[str]:
        """The case IDs of every stay of the row `key`, oldest first (as Client.stays)."""
        return [stay_case_id(key, n) for n in range(len(self._store.stays.get((name_of(workflow), key), [])))]

    def outcome(self, workflow: Workflow | str, key: str) -> Any:
        """The case's current outcome (as Client.outcome)."""
        wf, case = name_of(workflow), self._case_id(workflow, key)
        seal = self._store.seals.get((wf, case, CASE_SCOPE))
        if seal is not None:
            return seal["output"]
        for w, c, run_id in self._mirror("case_outputs"):
            if (w, c) == (wf, case):
                return self._store.runs[run_id].output
        return None

    def peeked(self, workflow: Workflow | str | None = None, changed: bool | None = None) -> list[tuple]:
        """The peeks of each live case's latest run, as (workflow, case_id, key, changed), only those that
        `changed` since the run (or did not) when given (as Simulation.peeked), from the store."""
        out = []
        for wf, case in self._mirror("cases"):
            if workflow is not None and wf != name_of(workflow):
                continue
            run = self._store.newest(wf, case)
            if run is None:
                continue
            for r in run.reads:
                if r.get("premise", True):
                    continue
                seen = None if r["val"] is None else wire_value(r["val"])
                moved = self._store.row_value(r["key"]) != seen
                if changed is None or moved == changed:
                    out.append((wf, case, r["key"], moved))
        return sorted(out)

    def notices(self) -> list[tuple]:
        """Commits a live run declares again with other args than the ones sent, as (workflow, case_id,
        action, key) (as Simulation.notices)."""
        out = []
        for wf, case in self._mirror("cases"):
            run = self._store.newest(wf, case)
            if run is None or run.status == "failed":
                continue
            for e in run.effects:
                if e.get("mode") != "commit" or e.get("compensates"):
                    continue
                rows = self._store.outbox.get(e["effect_id"])
                asked = e["args"] if e.get("asked") is None else e["asked"]
                if rows and rows[-1]["state"] not in ("released", "compensated") and rows[-1]["args"] != asked:
                    out.append((wf, case, e["action"], e["key"]))
        return sorted(out)

    def send(self, workflow: Workflow | str, case_id: str, name: str, payload: Any = None) -> None:
        """Sends an event to a case (as Client.send)."""
        event_id = uuid.uuid4().hex
        self._write_with(lambda s: s.record_event(name_of(workflow), case_id, name, to_json(payload), event_id))

    def _write_with(self, rows_of: Any) -> None:
        async def write() -> None:
            await self.runtime.write(rows_of(self._store))

        self._raise_if_dead()
        self._call(write())

    @property
    def client(self) -> DdirSimulation:
        """The operations a Client offers, on this simulation: pauses and conflict resolutions among them."""
        return self

    def pause(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None:
        wf = None if workflow is None else name_of(workflow)
        self._write_with(lambda s: s.record_pause(wf, action, True))

    def resume(self, *, workflow: Workflow | str | None = None, action: str = "*") -> None:
        wf = None if workflow is None else name_of(workflow)
        self._write_with(lambda s: s.record_pause(wf, action, False))

    def resolve_conflict(self, action: str, key: str, effect_id: str, *, resolver: str) -> None:
        self._write_with(lambda s: s.record_resolution(action, key, effect_id))

    def unknown_effects(self) -> list[UnknownEffect]:
        """Every effect in state `unknown`, decided or not, oldest first (as Client.unknown_effects)."""
        store = self._store
        out = []
        for eff, rows in store.outbox.items():
            last = rows[-1]
            if last["state"] != "unknown":
                continue
            declared = store.declared(eff) or {}
            decision = store.decisions.get(eff) or {}
            out.append(
                UnknownEffect(
                    effect_id=eff,
                    workflow=last["workflow"],
                    case_id=declared.get("case_id"),
                    action=last["action"],
                    key=last["key"],
                    args=last["args"],
                    issue=int(declared.get("issue") or 0),
                    error=last.get("error"),
                    at=int(last["at"]),
                    decision=decision.get("choice"),
                    decided_by=decision.get("decided_by"),
                )
            )
        return sorted(out, key=lambda e: (e.at, e.effect_id))

    def decide(self, effect_id: str, choice: Choice, *, by: str, result: Any = None, note: str | None = None) -> None:
        """Records an operator's decision on an `unknown` effect (as Client.decide)."""
        if choice not in CHOICES:
            raise ValueError(f"choice is one of {list(CHOICES)}, not {choice!r}")
        if result is not None and choice != "done":
            raise ValueError("result= is given only with the choice 'done'")
        store = self._store
        rows = store.outbox.get(effect_id)
        state = rows[-1]["state"] if rows else None
        if effect_id in store.decisions:
            raise ValueError(f"effect {effect_id} already has a decision: {store.decisions[effect_id]['choice']}")
        if state != "unknown":
            raise ValueError(f"effect {effect_id} is not unknown: {state or 'no such effect'}")
        self._write_with(lambda s: s.record_decision(effect_id, choice, to_json(result), by, note))

    def effects(self, action: Action) -> list[dict]:
        """Every effect of `action` ever declared, with its status: emitted (wanted, not yet admitted),
        dropped (no longer wanted, never admitted), or its newest outbox state (as Simulation.effects)."""
        store = self._store
        declared: dict[str, Any] = {}
        for run in store.runs.values():
            for e in run.effects:
                if e["action"] == action.name:
                    declared.setdefault(e["effect_id"], e["args"])

        async def wanted() -> set[int]:
            return {k[0] for k, _ in await self._engine.peek("versions")}

        live = self._call(wanted())
        names = self._engine.names
        out = []
        for eff, args in sorted(declared.items()):
            rows = store.outbox.get(eff)
            status = rows[-1]["state"] if rows else ("emitted" if names.name(eff) in live else "dropped")
            out.append({"effect_id": eff, "args": args, "status": status})
        return out

    def observable(self, observable: Observable) -> ObservableScript:
        return self._observables[observable.name]

    def action(self, action: Action) -> ActionScript:
        return self._actions[action.name]

    def fail_requests(
        self,
        kind: KindName,
        *,
        refuse: bool = False,
        timeout: bool = False,
        after_running: bool = False,
        times: int = 1,
    ) -> None:
        """Makes the next `times` items of `kind` fail (as Simulation.fail_requests)."""
        self._faults.fail(kind, refuse=refuse, timeout=timeout, after_running=after_running, times=times)

    # Waiting.

    def settle(self, timeout: timedelta = timedelta(seconds=30)) -> None:
        """Waits until every write so far is visible and the runtime has nothing left to do. Raises
        AssertionError when there are notices (as Simulation.settle)."""
        self._raise_if_dead()
        self._call(self.runtime.idle(timeout.total_seconds()), timeout=timeout.total_seconds() + 5)
        self._raise_if_dead()
        if notices := self.notices():
            raise AssertionError(f"commits declared again with other args: {notices}")

    def advance(self, by: timedelta) -> None:
        """Lets `by` pass, scaled by `time_scale`, until the engine's logical time has passed it too, then
        settles."""
        target = (time.time() + by.total_seconds() / self.time_scale) * 1000
        while self._engine.now() < target:
            self._raise_if_dead()
            time.sleep(max(0.0, min(0.02, (target - time.time() * 1000) / 1000)))
            self._call(self._engine.sync())
        self.settle()

    # Results.

    def result(self, workflow: Workflow | str, case_id: str) -> CaseResult | None:
        case_id = self._case_id(workflow, case_id)
        for wf, case, status, run_id in self._mirror("case_results"):
            if wf == name_of(workflow) and case == case_id:
                run = self._store.runs[run_id]
                if status == 1:
                    return CaseResult("done", self._store.seals[(wf, case, CASE_SCOPE)]["output"])
                return CaseResult("failed", None, run.error)
        return None

    def _mirror(self, name: str) -> list[tuple]:
        async def snap() -> list[tuple]:
            return self._engine.mirrors[name].snapshot()

        return self._call(snap())

    def _await_result(self, workflow: str, case_id: str, timeout: timedelta | None) -> CaseResult:
        deadline = None if timeout is None else time.monotonic() + timeout.total_seconds()
        while True:
            left = None if deadline is None else deadline - time.monotonic()
            if left is not None and left <= 0:
                raise TimeoutError(f"case {workflow}/{case_id} has no result after {timeout}")
            self.settle(timedelta(seconds=30) if left is None else timedelta(seconds=max(left, 0.1)))
            if (res := self.result(workflow, case_id)) is not None:
                return res
            time.sleep(0.02)

    def output(
        self,
        workflow: Workflow | str,
        case_id: str,
        step: StepFn[Any] | None = None,
        *args: Any,
        key: Any = None,
        scope: str | None = None,
    ) -> Any:
        """What a case, or one of its steps, returned once sealed, else None (as Simulation.output)."""
        if step is not None:
            scope = step_scope(step, args, key)
        seal = self._store.seals.get((name_of(workflow), case_id, CASE_SCOPE if scope is None else scope))
        return None if seal is None else seal.get("output")

    def approvals(self, queue: str | None = None) -> list[ApprovalRequest]:
        out = []
        for fp, wf, case in self._mirror("approvals"):
            req = self._store.requests[fp].request
            if queue is not None and req["queue"] != queue:
                continue
            scope = req.get("scope")
            out.append(
                ApprovalRequest(
                    workflow=wf,
                    case_id=case if scope is None else f"{case}/{scope}",
                    name=req["name"],
                    queue=req["queue"],
                    fingerprint=fp,
                    show=req["show"],
                    material=req["material"],
                    scope=scope,
                )
            )
        return sorted(out, key=lambda a: (a.case_id, a.scope or "", a.name))

    def respond(
        self,
        approval: ApprovalRequest | str,
        outcome: Response,
        *,
        approver: str = "sim",
        note: str | None = None,
        edited: Any = None,
        shown: Any = None,
    ) -> None:
        check_response(outcome)
        fp = fingerprint_of(approval)
        if not any(f == fp for f, _, _ in self._mirror("asked_approvals")):
            raise ApprovalClosedError(fp)
        response = {
            "outcome": outcome,
            "note": note,
            "approver": approver,
            "shown": to_json(shown),
            "edited": to_json(edited),
        }
        self._write_with(lambda s: s.record_response(fp, response))

    def close(self) -> None:
        try:
            self._halt()
        finally:
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join(timeout=5)
            self._dir.cleanup()

    def __enter__(self) -> DdirSimulation:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
