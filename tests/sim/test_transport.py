"""Workers that connect, die and return, through the real engine: work waits for a worker of its code
version, and what a lost worker was running is done again only when that is safe."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import Ctx, Idempotent, NotIdempotent, Retry, Workflow, action, observable
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

WAIT = timedelta(seconds=120)
CASES = 40


def eventually(check: Callable[[], Any], what: str, timeout: float = 60.0) -> Any:
    deadline = time.monotonic() + timeout
    while not (value := check()):
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.05)
    return value


@observable("tr.work", version="1", retry=Retry(max_attempts=3, backoff=timedelta(seconds=1)))
async def work(n: int) -> int:
    return n


fan = Workflow("tr_fan")


@fan.run
async def run_fan(ctx: Ctx, inp: dict) -> int:
    return ctx.end(await ctx.observe(work, inp["n"]) * 2)


class Peak:
    """A scripted observable body that sleeps, counting how many run at once."""

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self.running = 0
        self.peak = 0
        self._lock = threading.Lock()

    async def __call__(self, n: int) -> int:
        with self._lock:
            self.running += 1
            self.peak = max(self.peak, self.running)
        try:
            await asyncio.sleep(self.seconds)
        finally:
            with self._lock:
                self.running -= 1
        return n


def run_all(sim: Simulation, prefix: str) -> dict[str, int]:
    """Starts CASES cases in one write, so their work arrives at the runtime at once, and returns their
    outputs."""
    cases = [f"{prefix}{i}" for i in range(CASES)]
    values = ", ".join(["(%s, %s, 'start', %s::jsonb, now())"] * CASES)
    params: list = []
    for i, case in enumerate(cases):
        params += [fan.name, case, f'{{"n": {i}}}']
    sim._sql(f"INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES {values}", params)
    return {case: sim.client.case(fan, case).result(WAIT).output for case in cases}


def test_observations_run_concurrently_and_each_is_asked_once() -> None:
    # Long enough that invocations reach the invoke cap while the first observations still run: a
    # connection's invoke limit starts at the headroom and rises one step per tick.
    peak = Peak(3.0)
    with Simulation(fan, observables=[work], time_scale=60, eager_calls=0) as sim:
        sim.observable(work).returns(peak)
        assert run_all(sim, "c") == {f"c{i}": 2 * i for i in range(CASES)}
        assert sim.sent("observe") == len(sim.observable(work).calls()) == CASES
        assert peak.peak > 16, peak.peak


def test_lost_observations_are_asked_again_and_every_case_finishes() -> None:
    with Simulation(fan, observables=[work], time_scale=60, eager_calls=0) as sim:
        sim.observable(work).returns(Peak(0.1))
        sim.fail_requests("observe", times=8)
        assert run_all(sim, "lost") == {f"lost{i}": 2 * i for i in range(CASES)}
        assert len(sim.observable(work).calls()) == CASES  # The failed items never reached the bodies.


stuck = Workflow("tr_stuck")
ENTERED, RELEASE = threading.Event(), threading.Event()
ROUNDS: list[str] = []


@stuck.run
async def run_stuck(ctx: Ctx, inp: dict) -> str:
    ROUNDS.append(ctx.key)
    if len(ROUNDS) == 1:
        ENTERED.set()
        RELEASE.wait(60)
    return ctx.end("ok")


def test_a_case_whose_worker_dies_mid_invocation_completes_on_another() -> None:
    ENTERED.clear()
    RELEASE.clear()
    ROUNDS.clear()
    with Simulation(stuck, workers=2) as sim:
        try:
            handle = sim.start(stuck, "c1", {})
            assert ENTERED.wait(30), "the body never ran"
            (busy,) = [w for w in sim.workers if w.in_flight("invoke")]
            sim.kill_worker(busy)
            assert handle.result(WAIT).output == "ok"
            assert len(ROUNDS) == 2 and len(sim.workers) == 1
        finally:
            RELEASE.set()


class Order(BaseModel):
    id: str


@observable("tr.quote", version="1", retry=Retry(max_attempts=2, backoff=timedelta(seconds=1)))
async def quote(order: str) -> int:
    return 7


@action("tr.charge", key=("id",), idempotency=NotIdempotent())
def charge(args: Order, idempotency_key: str) -> None: ...


buy = Workflow("tr_buy")


@buy.run
async def run_buy(ctx: Ctx, inp: dict) -> int:
    price = await ctx.observe(quote, ctx.key)
    await ctx.commit(charge, Order(id=ctx.key))
    return ctx.end(price)


def test_work_started_with_no_worker_waits_and_completes_when_workers_return() -> None:
    """With every worker gone, an observation spends no attempts and an action that is not idempotent is
    not attempted: nothing is recorded as an error or as unknown."""
    with Simulation(buy, actions=[charge], observables=[quote], time_scale=60) as sim:
        sim.observable(quote).returns(7)
        sim.stop_workers()
        handle = sim.start(buy, "o1", {})
        time.sleep(3.0)  # Longer than the observable's whole retry schedule at this scale.
        assert sim.sent("invoke") == sim.sent("observe") == sim.sent("act") == 0
        assert sim._query("SELECT count(*) FROM outbox") == [(0,)]
        sim.start_workers()
        assert handle.result(WAIT).output == 7
        assert sim._query("SELECT count(*) FROM results WHERE error IS NOT NULL") == [(0,)]
        states = {r[0] for r in sim._query("SELECT state FROM outbox")}
        assert "unknown" not in states and "failed" not in states and "confirmed" in states
        assert len(sim.action(charge).calls()) == 1 and len(sim.observable(quote).calls()) == 1


def test_work_for_a_stopped_version_waits_between_an_observation_and_its_action() -> None:
    """Workers that go away after the observation was answered leave the action waiting, not attempted."""
    with Simulation(buy, actions=[charge], observables=[quote], time_scale=60) as sim:
        gate = threading.Event()

        async def slow(order: str) -> int:
            while not gate.is_set():
                await asyncio.sleep(0.01)
            return 9

        sim.observable(quote).returns(slow)
        handle = sim.start(buy, "o2", {})
        eventually(lambda: sim.observable(quote).calls(), "the observation")
        sim.stop_workers()  # The observation dies with its worker.
        gate.set()
        time.sleep(1.0)
        assert sim._query("SELECT count(*) FROM outbox") == [(0,)]
        sim.start_workers()
        assert handle.result(WAIT).output == 9
        assert sim._query("SELECT count(*) FROM results WHERE error IS NOT NULL") == [(0,)]
        assert {r[0] for r in sim._query("SELECT state FROM effect_state")} == {"confirmed"}
        assert len(sim.action(charge).calls()) == 1


@action("tr.ship", key=("id",), idempotency=Idempotent(ttl=timedelta(minutes=40)))
def ship(args: Order, idempotency_key: str) -> None: ...


@action("tr.note", key=("id",), idempotency=NotIdempotent())
def note(args: Order, idempotency_key: str) -> None: ...


shipping = Workflow("tr_shipping")
notes = Workflow("tr_notes")


@shipping.run
async def run_shipping(ctx: Ctx, inp: dict) -> str:
    await ctx.commit(ship, Order(id=ctx.key))
    return ctx.end("shipped")


@notes.run
async def run_notes(ctx: Ctx, inp: dict) -> str:
    await ctx.commit(note, Order(id=ctx.key))
    return ctx.end("noted")


def test_a_runtime_starts_with_an_attempt_no_worker_can_resume() -> None:
    """A runtime that starts with an idempotent effect left `attempting`, and no worker of its code
    version, reaches `started` and admits other effects. The effect is `unknown` once its window closes."""
    with Simulation(shipping, actions=[ship], time_scale=60) as sim:
        sim.deploy(notes, code_version="v2", actions=[note])
        entered = threading.Event()
        attempts: list[str] = []

        async def hang(args: Any, key: str) -> None:
            attempts.append(key)
            entered.set()
            await asyncio.sleep(3600)

        sim.action(ship).runs(hang)
        sim.start(shipping, "s1", {})
        assert entered.wait(60), "the action never ran"
        sim.stop_workers("sim")  # The act's answer is lost with its worker.
        assert sim._query("SELECT state FROM effect_state WHERE action = 'tr.ship'") == [("attempting",)]
        sim.restart()  # Returns once the new runtime started, with no worker of "sim".
        assert all(w.code_version == "v2" for w in sim.workers)
        assert sim.start(notes, "n1", {}).result(WAIT).output == "noted"
        assert sim._query("SELECT state FROM effect_state WHERE action = 'tr.ship'") == [("attempting",)]
        # The window of forty minutes is forty seconds at this scale.
        eventually(
            lambda: sim._query("SELECT state FROM effect_state WHERE action = 'tr.ship'") == [("unknown",)],
            "the effect to be unknown",
            timeout=120,
        )
        assert len(attempts) == 1  # It was never sent again.


def test_a_resumed_attempt_goes_to_a_returning_worker_within_its_window() -> None:
    with Simulation(shipping, actions=[ship], time_scale=6) as sim:
        entered = threading.Event()
        calls: list[str] = []

        async def flaky(args: Any, key: str) -> None:
            calls.append(key)
            if len(calls) == 1:
                entered.set()
                await asyncio.sleep(3600)

        sim.action(ship).runs(flaky)
        handle = sim.start(shipping, "s2", {})
        assert entered.wait(60), "the action never ran"
        sim.stop_workers()
        sim.restart()
        time.sleep(1.0)
        assert sim._query("SELECT state FROM effect_state WHERE action = 'tr.ship'") == [("attempting",)]
        sim.start_workers()
        assert handle.result(WAIT).output == "shipped"
        assert len(calls) == 2 and calls[0] == calls[1]  # The same idempotency key.


def test_rollout_moves_waiting_cases_off_an_offline_pool() -> None:
    wf = Workflow("tr_move")

    @wf.run
    async def body(ctx: Ctx, inp: dict) -> str:
        await ctx.approval("go", show={"case": ctx.key})
        return ctx.end("done")

    with Simulation(wf) as sim:
        sim.deploy(wf, code_version="v2")
        sim.start(wf, "ran", {})
        eventually(sim.approvals, "the first case to run")
        sim.stop_workers("sim")
        sim.respond(sim.approvals()[0], "approved")
        sim.start(wf, "new", {})
        invoke = next(q for q in sim.runtime.queues if q.name == "invoke")
        eventually(lambda: len(invoke.waiting()) == 2, "both cases to wait for sim")
        sim.rollout(wf, "v2", force=True)
        eventually(
            lambda: sim._query("SELECT count(*) FROM latest WHERE code_version = 'v2'") == [(2,)],
            "both cases to run on v2 without a sim worker",
        )
