"""Simulation: test workflows with real engine semantics. `run_step` and
`check_stable` (from mz_workflows.testing_local) run workflow code in memory instead.

    with Simulation(wf, fraud_review, actions=[refund, send_email], observables=[track, decide], views=[orders]) as sim:
        sim.table(orders).insert({"order_id": "o-1", "total_cents": 40000, "tracking_no": "T-1"})
        sim.observable(decide).returns(Remedy(kind="refund", amount_cents=30000, rationale="damaged"))
        sim.cases(wf).insert({"case_id": "case-1", ...})
        sim.settle()
        (request,) = sim.approvals("refunds")
        sim.respond(request, "approved")
        sim.settle()
        assert sim.result(wf, "case-1").status == "done"

Inspection mirrors `Client`: `result`, `approvals` and `respond` take and
return the same types.

A Simulation runs the real engine on Materialize (a scratch database per
Simulation) and the real runtime, with the workflows served by workers in this
process, connected to the runtime over in-memory sessions, and observables and
actions scripted. Unlike an in-memory model of the engine, it
cannot drift from production semantics.

Time is compressed instead of faked: Materialize's clock cannot be stopped, so
every duration the SDK uses (settle windows, sleeps, timeouts, expire_after, budget
windows) is divided by `time_scale` (default 600: ten minutes take one second).
`advance(by)` waits for the scaled duration, then settles. Absolute times are
not scaled: `ctx.sleep_until` waits for the real wall-clock time.

World relations are created from the views and case relations: the key column as
text, every other column as jsonb.
"""

from __future__ import annotations

import asyncio
import inspect
import itertools
import os
import re
import threading
import time
import uuid
from collections.abc import Callable, Sequence
from datetime import timedelta
from typing import Any, Literal, LiteralString, overload

import psycopg
from psycopg.types.json import Jsonb

from mz_workflows.client import (
    APPROVAL_COLUMNS,
    ApprovalRequest,
    CaseDescription,
    CaseHandle,
    CaseResult,
    Client,
    Response,
    approval_request,
    check_case_id,
    check_response,
    fingerprint_of,
    name_of,
)
from mz_workflows.dev import DEFAULT_URL
from mz_workflows.protocol.keys import row_id_text
from mz_workflows.protocol.models import ViewDecl
from mz_workflows.runtime.db import exact_json
from mz_workflows.runtime.deploy import deploy, maintain
from mz_workflows.runtime.dispatch import Kind
from mz_workflows.runtime.local import Faults, KindName, Link, link
from mz_workflows.runtime.rollout import RolloutPlan
from mz_workflows.runtime.runtime import Runtime, RuntimeConfig
from mz_workflows.runtime.schema import DEFAULT_RETENTION
from mz_workflows.runtime.sqltext import ident, relation
from mz_workflows.sdk import (
    Action,
    App,
    ApprovalClosedError,
    Observable,
    OutcomeUnknownError,
    PermanentError,
    RetryableError,
    StepFn,
    View,
    Workflow,
)
from mz_workflows.sdk._scopes import step_scope
from mz_workflows.sdk.jsonable import to_json
from mz_workflows.sdk.timescale import scaled
from mz_workflows.testing_local import (
    LocalEffect,
    LocalRequest,
    LocalTable,
    LocalWorld,
    PeekWarning,
    StepRun,
    check_stable,
    run_step,
)

__all__ = [
    "DEFAULT_URL",
    "ActionScript",
    "LocalEffect",
    "LocalRequest",
    "LocalTable",
    "LocalWorld",
    "ObservableScript",
    "PeekWarning",
    "Simulation",
    "StepRun",
    "Table",
    "check_stable",
    "run_step",
]


def _url_for(url: str, db: str) -> str:
    return re.sub(r"/[^/?]*(\?|$)", f"/{db}\\1", url, count=1)


class Table:
    """A world relation of a Simulation, from `sim.table(view)` or `sim.cases(wf)`:
    insert, update and delete its rows. Keys are given as Python values and
    stored as their row-ID text. Every other value is stored as jsonb."""

    def __init__(self, sim: Simulation, view: ViewDecl) -> None:
        self.sim, self.view = sim, view

    def insert(self, row: Any) -> None:
        """Inserts a row, given as a mapping, pydantic model or dataclass. Only the
        key and declared columns are written: other fields are ignored."""
        data = to_json(row)
        cols = [c for c in data if c == self.view.key or c in self.view.columns]
        vals = [row_id_text(data[c]) if c == self.view.key else Jsonb(data[c]) for c in cols]
        self.sim._sql(
            f"INSERT INTO {relation(self.view.relation)} ({', '.join(ident(c) for c in cols)}) "
            f"VALUES ({', '.join(['%s'] * len(cols))})",
            vals,
        )

    def update(self, key: Any, **fields: Any) -> None:
        """Sets `fields` on the row with this key."""
        sets = ", ".join(f"{ident(c)} = %s" for c in fields)
        params: list[Any] = [Jsonb(to_json(v)) for v in fields.values()]
        params.append(row_id_text(key))
        self.sim._sql(f"UPDATE {relation(self.view.relation)} SET {sets} WHERE {ident(self.view.key)} = %s", params)

    def delete(self, key: Any) -> None:
        """Deletes the row with this key. Deleting
        the row of a case relation ends the row's case once the workflow's grace
        has passed, as `stop` does. A case that ended with `ctx.end` stays
        ended."""
        self.sim._sql(
            f"DELETE FROM {relation(self.view.relation)} WHERE {ident(self.view.key)} = %s", [row_id_text(key)]
        )


class ObservableScript:
    """An observable's scripted body, from `sim.observable(observable)`: what it returns or raises,
    and what it was called with. Unscripted, it returns None."""

    def __init__(self, observable: Observable) -> None:
        self.observable = observable
        self._result: Any = None
        self._error: Exception | None = None
        self.log: list[tuple] = []

    def returns(self, value: Any) -> ObservableScript:
        """Each call returns `value`, or `value(*args)` if it is callable, awaited if that is awaitable."""
        self._result, self._error = value, None
        return self

    def raises(self, error: Exception) -> ObservableScript:
        """Each call raises `error`. PermanentError is recorded at once, and anything
        else is retried per the observable's Retry policy first."""
        self._error = error
        return self

    def calls(self) -> list[tuple]:
        """The positional args of every call that reached the body, retries included."""
        return list(self.log)

    async def _run(self, *args: Any) -> Any:
        self.log.append(args)
        if self._error is not None:
            raise self._error
        result = self._result(*args) if callable(self._result) else self._result
        if inspect.isawaitable(result):
            result = await result
        return result


class ActionScript:
    """An action's scripted body, from `sim.action(action)`: whether it succeeds,
    fails or has an unknown outcome, and what the target received. Unscripted,
    every call succeeds.

        sim.action(refund).succeeds(lambda r: sim.table(payments).update(r.order_id, refunded_cents=r.amount_cents))
        sim.action(send_email).fails()
        sim.action(refund).lost_response()  # the write happens, then the call times out
        sim.action(refund).runs(flaky)  # any body, for per-call behavior
    """

    def __init__(self, action: Action) -> None:
        self.action = action
        self._body: Callable[[Any, str], Any] = self._succeed(None)
        self.log: list[tuple[Any, str, bool]] = []
        self._wrote: dict[str, Any] = {}  # Idempotency key -> the args of its first write.

    def succeeds(self, apply: Callable[[Any], Any] | None = None) -> ActionScript:
        """Each call succeeds. `apply(args)`, sync or async, writes the effect's
        consequence into the world (for example with sim.table(...)), which is
        how a later read sees it. The write counts in `applied()` once `apply` ran."""
        return self.runs(self._succeed(apply))

    def fails(self, *, permanent: bool = True) -> ActionScript:
        """Each call fails without writing: with PermanentError, so the effect fails at once, or with
        `permanent=False` with RetryableError, so it is retried per its Retry policy."""
        error = PermanentError("scripted failure") if permanent else RetryableError("scripted transient failure")
        return self.runs(_raise(error))

    def unknown(self) -> ActionScript:
        """Each call raises OutcomeUnknownError without writing."""
        return self.runs(_raise(OutcomeUnknownError("scripted unknown outcome")))

    def lost_response(self, apply: Callable[[Any], Any] | None = None) -> ActionScript:
        """Each call writes, as `succeeds(apply)` does, and then raises TimeoutError: the target did the
        work and the answer never came back. The write counts in `applied()`."""
        write = self._succeed(apply)

        async def body(args: Any, idempotency_key: str) -> None:
            await write(args, idempotency_key)
            raise TimeoutError("scripted lost response")

        return self.runs(body)

    def runs(self, body: Callable[[Any, str], Any]) -> ActionScript:
        """Each call runs `body(args, idempotency_key)`, sync or async. What it
        returns is the action's result, and what it raises is classified like a
        real action body's exception. A call that returns counts as a write in
        `applied()`. One that raises counts only when `body` called
        `script.wrote(args, idempotency_key)` first.

            sim.action(reship).runs(lambda args, key: f"TRK-{args.order_id}")
        """
        self._body = body
        return self

    def wrote(self, args: Any, idempotency_key: str) -> None:
        """Records that the target applied the write of this call, for a `runs` body that writes and
        then raises."""
        self._wrote.setdefault(idempotency_key, args)

    def calls(self) -> list[Any]:
        """The args of every attempt the target received, retries included."""
        return [a for a, _, _ in self.log]

    def applied(self) -> list[Any]:
        """What the target did, as a deduplicating target would: the args of each
        distinct idempotency key whose write ran, whether or not its call then
        returned."""
        return list(self._wrote.values())

    def _succeed(self, apply: Callable[[Any], Any] | None) -> Callable[[Any, str], Any]:
        async def body(args: Any, idempotency_key: str) -> None:
            if apply is not None:
                result = apply(args)
                if inspect.isawaitable(result):
                    await result
            self.wrote(args, idempotency_key)

        return body

    async def _run(self, args: Any, idempotency_key: str) -> Any:
        try:
            result = self._body(args, idempotency_key)
            if inspect.isawaitable(result):
                result = await result
        except BaseException:
            self.log.append((args, idempotency_key, False))
            raise
        self.log.append((args, idempotency_key, True))
        self.wrote(args, idempotency_key)
        return result


def _raise(error: Exception) -> Callable[[Any, str], Any]:
    def body(args: Any, idempotency_key: str) -> None:
        raise error

    return body


class Simulation:
    """Runs workflows on the real engine and runtime, for tests. See the module
    docstring for an example.

    Serves `workflows` with `actions`, `observables` and `views`, as an App does.
    Action and observable bodies are replaced by scripts (`sim.action`, `sim.observable`).
    `url` is the Materialize to use (default: $MZ_URL, else a local one). The
    Simulation creates a scratch database there with the world relations and the
    engine, and drops it on `close`. Use it as a context manager.

    Writes (`table`, `cases`, `start`, `send`, `respond`) return at once. Call
    `settle` or `advance` before asserting on what the workflows did.

    `time_scale` is how many times faster than real time the workflows' durations
    pass: at 3600 a one-hour `ctx.sleep` takes one second. Deadlines are
    compared on Materialize's logical time, which trails the wall clock by about
    half a second, and the runtime reacts to them through its subscriptions. So
    a deadline fires up to about a second of real time late, and a scale that
    makes the durations a test cares about shorter than a second makes it flaky.
    `tests/sim/test_waits.py` passes reliably at 3600 (its one-hour sleep takes
    one second) and fails at 7200.

    `deploy` serves another code version of the workflows beside the first.

    `maintenance_every` runs the engine's maintenance on that schedule (real
    time, not scaled), and `maintain` runs it once. By default maintenance does
    not run. It archives a settled case `retention` (real time) after it sealed, or once its
    retained result expired (scaled, as `ctx.child(retain=)` is). `max_fetches`
    bounds the fetches of one invocation's read, and `eager_calls` the calls it
    answers inline, as in RuntimeConfig, as do `invoke_concurrency` and
    `call_concurrency`. `runtimes` runs
    that many runtimes against the one engine, each with its own owner, as
    during a rolling deploy. `workers` connects that many workers of each code
    version to each runtime; `workers` lists the connections, and
    `stop_workers` and `start_workers` take them away and bring them back.
    """

    def __init__(
        self,
        *workflows: Workflow,
        actions: Sequence[Action] = (),
        observables: Sequence[Observable] = (),
        views: Sequence[View] = (),
        url: str | None = None,
        time_scale: float = 600.0,
        maintenance_every: timedelta | None = None,
        retention: timedelta = DEFAULT_RETENTION,
        max_fetches: int = 8,
        runtimes: int = 1,
        eager_calls: int = 4,
        invoke_concurrency: int = 16,
        call_concurrency: int = 128,
        workers: int = 1,
    ) -> None:
        if time_scale <= 0:
            raise ValueError(f"time_scale must be positive, not {time_scale}")
        self.time_scale = time_scale
        self._factor = 1 / time_scale
        self._maintenance_every = maintenance_every
        self._retention = retention
        self._max_fetches = max_fetches
        self._eager_calls = eager_calls
        self._invoke_concurrency, self._call_concurrency = invoke_concurrency, call_concurrency
        self._runtime_count = runtimes
        self._worker_count = workers
        self._stopped: set[str] = set()  # Code versions whose workers stay away.
        self.workers: list[Link] = []
        self._lock = threading.Lock()
        self._sent = itertools.count(1)
        self._observables: dict[str, ObservableScript] = {}
        self._actions: dict[str, ActionScript] = {}
        self._faults = Faults()
        self._apps: dict[str, App] = {}  # By code version.
        self.app = self._serve(workflows, actions, observables, views, "sim")
        with scaled(self._factor):
            manifest = self.app.manifest()

        base = url or os.environ.get("MZ_URL", DEFAULT_URL)
        self.db = f"sim_{uuid.uuid4().hex[:10]}"
        with psycopg.connect(base, autocommit=True) as admin:
            admin.execute(f"CREATE DATABASE {ident(self.db)}")
        self._base = base
        self.url = _url_for(base, self.db)
        self._client: Client | None = None
        self._tasks: list[asyncio.Task] = []
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        try:
            self.conn = psycopg.connect(self.url, autocommit=True)
            exact_json(self.conn)
            # One table per relation, with every column any view declares on it.
            self._views: dict[str, ViewDecl] = {}
            self._create_world(manifest.views)
            deploy(self.conn, [manifest], replace=True)
            self.conn.execute("SET search_path = agents, public")
            self._thread.start()
            self._start_runtime()
        except BaseException:
            self.close()  # A start that failed drops its database too.
            raise

    def _start_runtime(self) -> None:
        self.runtimes = [
            Runtime(
                RuntimeConfig(
                    url=self.url,
                    maintenance_every=self._maintenance_every,
                    retention=self._retention,
                    max_fetches=self._max_fetches,
                    eager_calls=self._eager_calls,
                    invoke_concurrency=self._invoke_concurrency,
                    call_concurrency=self._call_concurrency,
                    sweep=timedelta(minutes=1) / self.time_scale,
                    error_retry=timedelta(minutes=5) / self.time_scale,
                )
            )
            for _ in range(self._runtime_count)
        ]
        self.runtime = self.runtimes[0]
        self._tasks = asyncio.run_coroutine_threadsafe(self._spawn(), self._loop).result()
        deadline = time.monotonic() + 30

        def wait(reached: Callable[[Runtime], bool], what: str) -> None:
            while not all(reached(r) for r in self.runtimes):
                self._raise_if_dead()
                if time.monotonic() > deadline:
                    raise TimeoutError(f"the runtime did not {what}")
                time.sleep(0.02)

        wait(lambda r: r.listening.is_set(), "load its deployed set")
        self.workers = []
        asyncio.run_coroutine_threadsafe(self._connect(None), self._loop).result(timeout=30)
        wait(lambda r: r.started.is_set(), "start")

    async def _connect(self, code_version: str | None) -> None:
        """Connects `workers` workers of each app, or of the one at `code_version`, to every runtime."""
        with scaled(self._factor):
            for r in self.runtimes:
                for e in self._apps.values():
                    if e.code_version in self._stopped or code_version not in (None, e.code_version):
                        continue
                    for i in range(self._worker_count):
                        joined = await link(r.dispatcher, e, faults=self._faults, name=f"{e.code_version}-{i}")
                        if not joined.connected:
                            raise RuntimeError(f"the runtime refused a worker of {e.code_version}")
                        self.workers.append(joined)

    def stop_workers(self, code_version: str | None = None, *, drain: bool = False) -> None:
        """Disconnects every worker, or those of `code_version`, and keeps their code versions' workers
        away across a restart until `start_workers`. By default they go as a crashed process does: what
        they were running gets no answer. With `drain` they answer what they have first. Work for a
        version with no worker waits."""
        self._stopped |= set(self._apps) if code_version is None else {code_version}

        async def stop() -> None:
            gone = [w for w in self.workers if code_version is None or w.code_version == code_version]
            for w in gone:
                if drain:
                    await w.stop()
                else:
                    w.kill()
                await w.closed()
                w.worker.close()
                self.workers.remove(w)

        asyncio.run_coroutine_threadsafe(stop(), self._loop).result(timeout=60)

    def start_workers(self, code_version: str | None = None) -> None:
        """Connects fresh workers of every code version, or of `code_version`, to every runtime."""
        if code_version is None:
            self._stopped.clear()
        else:
            self._stopped.discard(code_version)
        asyncio.run_coroutine_threadsafe(self._connect(code_version), self._loop).result(timeout=30)

    def kill_worker(self, worker: Link) -> None:
        """Disconnects one of `workers` as a crash does: what it was running gets no answer."""

        async def kill() -> None:
            worker.kill()
            await worker.closed()
            self.workers.remove(worker)

        asyncio.run_coroutine_threadsafe(kill(), self._loop).result(timeout=30)

    def sent(self, kind: KindName) -> int:
        """How many items of `kind` (`invoke`, `observe`, `act`) the running runtimes handed to workers."""
        return sum(r.dispatcher.sent[Kind(kind)] for r in self.runtimes)

    def _serve(
        self,
        workflows: Sequence[Workflow],
        actions: Sequence[Action],
        observables: Sequence[Observable],
        views: Sequence[View],
        code_version: str,
    ) -> App:
        """An app of `workflows` at `code_version`. Its observables and actions are copies whose
        bodies are the scripts, which every code version shares by name."""
        for t in observables:
            self._observables.setdefault(t.name, ObservableScript(t))
        for a in actions:
            self._actions.setdefault(a.name, ActionScript(a))
        observable_copies = [t.with_body(self._observables[t.name]._run) for t in observables]
        action_copies = [a.with_body(self._actions[a.name]._run) for a in actions]
        with scaled(self._factor):
            app = App(
                list(workflows),
                actions=action_copies,
                observables=observable_copies,
                views=views,
                code_version=code_version,
            )
        self._apps[code_version] = app
        return app

    def deploy(
        self,
        *workflows: Workflow,
        code_version: str,
        actions: Sequence[Action] = (),
        observables: Sequence[Observable] = (),
        views: Sequence[View] = (),
        replace: bool = False,
    ) -> None:
        """Deploys `workflows` at `code_version` beside the code already deployed
        and connects workers serving it, as a second set of worker processes
        would be, then restarts the runtime. Its actions and observables share the scripts of those already
        served under the same name. The first code version is "sim".

        While two versions serve a workflow, its cases run the version its
        rollout row assigns. The runtime keeps a workflow served by one version
        pinned to it, so deploying v2 beside it leaves every case on "sim" until
        a rollout moves them:

            sim.deploy(v2.wf, code_version="v2", actions=[refund], views=[orders])
            sim.rollout(wf, "v2")  # Every open case re-runs on v2.

        With `replace`, the new code replaces every version deployed, as
        `mz-workflows deploy --replace` does. Every open case then re-runs on it.

        Raises ValueError for a code version already served."""
        if code_version in self._apps:
            raise ValueError(f"code version {code_version!r} is already served")
        asyncio.run_coroutine_threadsafe(self._stop(), self._loop).result(timeout=30)
        if replace:
            self._apps.clear()
        app = self._serve(workflows, actions, observables, views, code_version)
        if replace:
            self.app = app
        with scaled(self._factor):
            manifest = app.manifest()
        with self._lock:
            self._create_world(manifest.views)
            deploy(self.conn, [manifest], replace=replace)
            self.conn.execute("SET search_path = agents, public")
        self._start_runtime()

    def retire(self, code_version: str, *, force: bool = False) -> dict[str, int]:
        """Removes `code_version` from the deployed set, as `mz-workflows retire` does, disconnects its
        workers and restarts the runtime. Raises RetireRefused while something names the version,
        unless `force`."""
        from mz_workflows.runtime.deploy import retire

        with self._lock:
            try:
                uses = retire(self.conn, code_version, force=force)
            finally:
                self.conn.execute("SET search_path = agents, public")
        asyncio.run_coroutine_threadsafe(self._stop(), self._loop).result(timeout=30)
        self._apps.pop(code_version, None)
        self._start_runtime()
        return uses

    async def _spawn(self) -> list[asyncio.Task]:
        return [asyncio.create_task(self._run_scaled(r)) for r in self.runtimes]

    def _raise_if_dead(self) -> None:
        for task in self._tasks:
            if task.done() and not task.cancelled() and (e := task.exception()) is not None:
                raise e

    async def _stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        for w in self.workers:
            w.kill()
            await w.closed()
            w.worker.close()
        self.workers = []

    async def _run_scaled(self, runtime: Runtime) -> None:
        with scaled(self._factor):
            await runtime.run()

    @property
    def client(self) -> Client:
        """A Client on this Simulation's database, for operations Simulation does
        not mirror: `pause`, `resume`, `resolve_conflict`."""
        if self._client is None:
            self._client = Client(self.url)
        return self._client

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
    ) -> RolloutPlan | None:
        """Moves the open cases of `workflow` to the code version `to` that this
        Simulation serves, as `Client.rollout` does with its App. Settle
        afterwards to let the moved cases re-run.

            print(sim.rollout(wf, "v2", plan=True))  # What would change, nothing written
            sim.rollout(wf, "v2")                    # RolloutRefused if it undoes confirmed work
        """
        from mz_workflows.runtime.db import Database
        from mz_workflows.runtime.rollout import apply_rollout, plan_rollout

        app = self._apps.get(to)
        if app is None:
            raise ValueError(f"this Simulation serves no code version {to!r}")

        async def run() -> RolloutPlan | None:
            with scaled(self._factor):
                conn = await Database(self.url, "agents").connect()
                try:
                    if plan:
                        return await plan_rollout(
                            conn,
                            app,
                            name_of(workflow),
                            to,
                            canary_percent=canary_percent,
                            drain=drain,
                        )
                    return await apply_rollout(
                        conn,
                        app,
                        name_of(workflow),
                        to,
                        canary_percent=canary_percent,
                        drain=drain,
                        force=force,
                    )
                finally:
                    await conn.close()

        return asyncio.run_coroutine_threadsafe(run(), self._loop).result(timeout=300)

    def restart(self) -> None:
        """Stops the runtime and starts a new one on the same database, as after a
        crash or a deploy. Work in flight is abandoned, and the new runtime
        recovers it the way a production runtime would: it rechecks reserved
        effects and seals before it does anything else."""
        asyncio.run_coroutine_threadsafe(self._stop(), self._loop).result(timeout=30)
        self._start_runtime()

    def fail_requests(
        self,
        kind: KindName,
        *,
        refuse: bool = False,
        timeout: bool = False,
        after_running: bool = False,
        times: int = 1,
    ) -> None:
        """Makes the next `times` items of `kind` (`invoke`, `observe`, `act`) the runtime sends fail: the
        worker answers that it failed the item, or with `timeout` that the item passed its deadline, and
        the runtime has no answer from the body either way. With `refuse` the worker refuses the item as
        one it does not serve, which parks the work. With `after_running`, the worker runs the item first
        and only its answer is lost, so an action body runs and the runtime cannot tell.

            sim.fail_requests("act", after_running=True)  # the refund happens, the answer is lost
        """
        self._faults.fail(kind, refuse=refuse, timeout=timeout, after_running=after_running, times=times)

    def _create_world(self, views: Sequence[ViewDecl]) -> None:
        """Creates the table of each relation not created yet, and adds the
        columns a later view declares to one that was."""
        for v in views:
            prior = self._views.get(v.relation)
            if prior is not None:
                if prior.key != v.key:
                    raise ValueError(f"{v.relation} is keyed by {prior.key!r}, not {v.key!r}")
                for c in v.columns:
                    if c != v.key and c not in prior.columns:
                        self.conn.execute(f"ALTER TABLE {relation(v.relation)} ADD COLUMN {ident(c)} jsonb")
                self._views[v.relation] = ViewDecl(
                    relation=v.relation,
                    key=v.key,
                    columns=prior.columns + [c for c in v.columns if c not in prior.columns],
                )
                continue
            if "." in v.relation:
                self.conn.execute(f"CREATE SCHEMA IF NOT EXISTS {ident(v.relation.split('.')[0])}")
            cols = [c for c in v.columns if c != v.key]
            defs: list[LiteralString] = [f"{ident(v.key)} text", *(f"{ident(c)} jsonb" for c in cols)]
            self.conn.execute(f"CREATE TABLE {relation(v.relation)} ({', '.join(defs)})")
            self._views[v.relation] = v

    def _sql(self, stmt: LiteralString, params: Sequence[Any] | None = None) -> None:
        with self._lock:
            self.conn.execute(stmt, params)

    def _query(self, stmt: LiteralString, params: Sequence[Any] | None = None) -> list[tuple]:
        with self._lock:
            return self.conn.execute(stmt, params).fetchall()

    def maintain(self) -> None:
        """Runs the engine's maintenance once, with the Simulation's `retention`."""
        with self._lock:
            maintain(self.conn, retention=self._retention)
            self.conn.execute("SET search_path = agents, public")

    def table(self, view: View) -> Table:
        """The world relation of `view`, to insert, update and delete rows."""
        return Table(self, self._views[view.relation])

    def cases(self, workflow: Workflow) -> Table:
        """The case relation of `workflow`: inserting a row starts a case, deleting
        it ends the case (after the workflow's grace) unless it ended with
        `ctx.end`, and inserting it again later starts a new case. Raises
        ValueError if the workflow has none."""
        view = workflow.case_view()
        if view is None:
            raise ValueError(f"{workflow.name} has no case relation")
        return Table(self, view)

    def start(self, workflow: Workflow | str, case_id: str, input: Any = None) -> CaseHandle:
        """Starts a case of a workflow whose cases come from code and returns its
        handle (as Client.start). The handle's `result(timeout)` settles while
        it waits.

            assert sim.start(napper, "n-1").result(timedelta(seconds=10)).output == "rested"
        """
        check_case_id(case_id)
        self._sql(
            "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES (%s, %s, 'start', %s, "
            "%s::text::mz_timestamp)",
            [name_of(workflow), case_id, None if input is None else Jsonb(to_json(input)), str(self._now())],
        )
        return CaseHandle(name_of(workflow), case_id, self)

    def case(self, workflow: Workflow | str, case_id: str) -> CaseHandle:
        """The handle of an existing case, however it was started (as Client.case)."""
        check_case_id(case_id)
        return CaseHandle(name_of(workflow), case_id, self)

    def _case_id(self, workflow: Workflow | str, key: str) -> str:
        """The case of `key`: for a workflow with a case relation, its row's newest stay, else `key`."""
        rows = self._query(
            "SELECT case_id FROM latest_stays WHERE workflow = %s AND row_key = %s", [name_of(workflow), key]
        )
        return rows[0][0] if rows else key

    def stop(self, workflow: Workflow | str, key: str) -> None:
        """Stops a case, however it was started (as Client.stop): for a workflow
        with a case relation, the newest stay of the row `key`."""
        check_case_id(key)
        self._sql(
            "INSERT INTO facts (workflow, case_id, kind, at) VALUES (%s, %s, 'stop', %s::text::mz_timestamp)",
            [name_of(workflow), self._case_id(workflow, key), str(self._now())],
        )

    def stays(self, workflow: Workflow | str, key: str) -> list[str]:
        """The case IDs of every stay of the row `key`, oldest first (as Client.stays)."""
        return self.client.stays(workflow, key)

    def outcome(self, workflow: Workflow | str, key: str) -> Any:
        """The case's current outcome (as Client.outcome)."""
        rows = self._query(
            "SELECT output FROM case_outputs WHERE workflow = %s AND case_id = %s",
            [name_of(workflow), self._case_id(workflow, key)],
        )
        return rows[0][0] if rows else None

    def notices(self) -> list[tuple]:
        """The engine's notices: (workflow, case_id, action, key) of each commit a
        live run declares again with other args than the ones sent."""
        return self._query("SELECT workflow, case_id, action, key FROM notices ORDER BY 1, 2, 3, 4")

    def peeked(self, workflow: Workflow | str | None = None, changed: bool | None = None) -> list[tuple]:
        """The peeks of each live case's latest run, as (workflow, case_id, key, changed), only those that
        `changed` since the run (or did not) when given (as Client.peeked)."""
        return [(p.workflow, p.case_id, p.key, p.changed) for p in self.client.peeked(workflow, changed)]

    def describe(self, workflow: Workflow | str, case_id: str) -> CaseDescription:
        """Where a case stands and what it waits for (as Client.describe). Settle first to describe a
        case at rest."""
        return self.client.describe(workflow, case_id)

    def send(self, workflow: Workflow | str, case_id: str, name: str, payload: Any = None) -> None:
        """Sends an event to a case (as Client.send) and returns once the runtime has published it, so every
        run that starts after `send` returns sees it. Raises TimeoutError when it is not published within
        30 seconds (real time)."""
        seq = next(self._sent)
        self._sql(
            "INSERT INTO event_inbox (workflow, case_id, name, producer, seq, payload, at) VALUES "
            "(%s, %s, %s, 'simulation', %s, %s, %s::text::mz_timestamp)",
            [name_of(workflow), case_id, name, seq, Jsonb(to_json(payload)), str(self._now())],
        )
        deadline = time.monotonic() + 30
        while not self._query("SELECT 1 FROM event_positions WHERE producer = 'simulation' AND seq = %s", [seq]):
            self._raise_if_dead()
            if time.monotonic() > deadline:
                raise TimeoutError(f"event {seq} sent to {name_of(workflow)}/{case_id} was never published")
            time.sleep(0.02)

    def observable(self, observable: Observable) -> ObservableScript:
        """The script of a served observable."""
        return self._observables[observable.name]

    def action(self, action: Action) -> ActionScript:
        """The script of a served action."""
        return self._actions[action.name]

    def settle(self, timeout: timedelta = timedelta(seconds=30)) -> None:
        """Waits until the runtime has nothing left to do: no case due, no call
        open, no effect eligible or in flight, no case waiting to be sealed. Effects still in their settle
        window, and timers not yet due, wait for `advance`. Raises TimeoutError
        after `timeout` (real time), and re-raises the runtime's error if it
        crashed.

        Each check first takes a logical time after every write committed so far
        and waits until every subscription has passed it, so a check never misses
        work the subscriptions have not yet seen. Two quiet checks in a row settle.

        Raises AssertionError when the engine has notices (`notices`): a commit
        declared again with other args, which usually means a cases view whose
        rows never leave."""
        deadline = time.monotonic() + timeout.total_seconds()
        quiet = 0
        while quiet < 2:
            self._raise_if_dead()
            if time.monotonic() > deadline:
                raise TimeoutError("the simulation did not settle")
            t = self._now()
            while not asyncio.run_coroutine_threadsafe(self._caught_up(t), self._loop).result():
                self._raise_if_dead()
                if time.monotonic() > deadline:
                    behind = sorted({w.name for r in self.runtimes for w in r.watchers if w.frontier <= t})
                    raise TimeoutError(f"the runtime's subscriptions did not catch up: {behind}")
                time.sleep(0.02)
            busy = asyncio.run_coroutine_threadsafe(self._busy(), self._loop).result()
            quiet = 0 if busy else quiet + 1
            time.sleep(0.05)
        if notices := self.notices():
            raise AssertionError(f"commits declared again with other args: {notices}")

    def _now(self) -> int:
        return int(
            self._query(
                "SELECT mz_now()::text::bigint FROM (SELECT 1 FROM runs LIMIT 0) RIGHT JOIN (SELECT 1) ON true"
            )[0][0]
        )

    async def _caught_up(self, t: int) -> bool:
        return all(w.frontier > t for r in self.runtimes for w in r.watchers)

    async def _busy(self) -> bool:
        return any(r.busy() for r in self.runtimes)

    def advance(self, by: timedelta) -> None:
        """Lets `by` pass, scaled by `time_scale`, then settles. Use it to get past
        settle windows, sleeps and timeouts:

            sim.advance(timedelta(minutes=10))  # one second at the default scale
        """
        target = time.time() + by.total_seconds() / self.time_scale
        while self._now() < target * 1000:
            time.sleep(0.05)
        self.settle()

    def result(self, workflow: Workflow | str, case_id: str) -> CaseResult | None:
        """How the case ended, or None while it is still live (as Client.result)."""
        rows = self._query(
            "SELECT status, output, error FROM case_results WHERE workflow = %s AND case_id = %s",
            [name_of(workflow), self._case_id(workflow, case_id)],
        )
        return CaseResult(*rows[0]) if rows else None

    def _await_result(self, workflow: str, case_id: str, timeout: timedelta | None) -> CaseResult:
        """Settles, then checks for a result, until there is one. Timers fall due as
        real time passes, so waiting also gets the case past its sleeps."""
        deadline = None if timeout is None else time.monotonic() + timeout.total_seconds()
        while True:
            left = None if deadline is None else deadline - time.monotonic()
            if left is not None and left <= 0:
                raise TimeoutError(f"case {workflow}/{case_id} has no result after {timeout}")
            self.settle(timedelta(seconds=30) if left is None else timedelta(seconds=left))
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
        """What a case returned, as JSON, once it is sealed, else None. With
        `step`, what the step `ctx.step(step, *args, key=key)` of the case
        returned once its scope is sealed. With `scope`, the sealed output of
        that step or iteration of the case (`each:<name>:<index>` for an
        iteration):

            assert sim.output(wf, "c1", choose, ticket) == {"kind": "refund", ...}
            assert sim.output(wf, "c1", scope="each:turns:0") == 1
        """
        if step is not None:
            scope = step_scope(step, args, key)
        if scope is None:
            rows = self._query(
                "SELECT output FROM finished WHERE workflow = %s AND case_id = %s", [name_of(workflow), case_id]
            )
        else:
            rows = self._query(
                "SELECT output FROM seal_state WHERE workflow = %s AND case_id = %s AND scope = %s "
                "AND state = 'sealed'",
                [name_of(workflow), case_id, scope],
            )
        return rows[0][0] if rows else None

    def approvals(self, queue: str | None = None) -> list[ApprovalRequest]:
        """The open approval requests, of every queue or of `queue`, ordered by case
        and name (as Client.approvals)."""
        where, params = ("", []) if queue is None else (" WHERE queue = %s", [queue])
        rows = self._query(f"SELECT {APPROVAL_COLUMNS} FROM approvals{where} ORDER BY case_id, scope, name", params)
        return [approval_request(r) for r in rows]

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
        """Answers an approval request (as Client.respond, with approver "sim"). Raises
        ApprovalClosedError for a request that is no longer asked."""
        check_response(outcome)
        fp = fingerprint_of(approval)
        if not self._query("SELECT 1 FROM asked_approvals WHERE fingerprint = %s LIMIT 1", [fp]):
            raise ApprovalClosedError(fp)
        self._sql(
            "INSERT INTO approval_responses (fingerprint, outcome, note, approver, shown, edited, at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s::text::mz_timestamp)",
            [
                fp,
                outcome,
                note,
                approver,
                Jsonb(to_json(shown)),
                Jsonb(to_json(edited)),
                str(self._now()),
            ],
        )

    def effects(self, action: Action) -> list[dict]:
        """Every effect of `action` ever declared, with its status: emitted (wanted,
        not yet admitted), dropped (no longer wanted, never admitted), or its outbox
        state (admitted, attempting, confirmed, failed, unknown)."""
        rows = self._query(
            """
            SELECT e.effect_id, e.args,
                   coalesce(s.state, CASE WHEN v.effect_id IS NOT NULL THEN 'emitted' ELSE 'dropped' END)
            FROM (SELECT DISTINCT ref AS effect_id, val -> 'args' AS args FROM intents
                  WHERE kind = 'effect' AND val ->> 'action' = %s) e
            LEFT JOIN effect_state s ON s.effect_id = e.effect_id AND s.state <> 'released'
            LEFT JOIN versions v ON v.effect_id = e.effect_id
            ORDER BY e.effect_id""",
            [action.name],
        )
        return [{"effect_id": r[0], "args": r[1], "status": r[2]} for r in rows]

    def close(self) -> None:
        """Stops the runtime and drops the scratch database. The database is dropped even when stopping the
        runtime fails or times out, or the Simulation did not finish starting."""
        try:
            if self._thread.is_alive():
                # Let the runtime shut down (and close its connections) before stopping the loop.
                try:
                    asyncio.run_coroutine_threadsafe(self._stop(), self._loop).result(timeout=30)
                finally:
                    self._loop.call_soon_threadsafe(self._loop.stop)
                    self._thread.join(timeout=5)
            if self._client is not None:
                self._client.close()
            if (conn := getattr(self, "conn", None)) is not None:
                conn.close()
        finally:
            with psycopg.connect(self._base, autocommit=True) as admin:
                admin.execute(f"DROP DATABASE IF EXISTS {ident(self.db)} CASCADE")

    def __enter__(self) -> Simulation:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
