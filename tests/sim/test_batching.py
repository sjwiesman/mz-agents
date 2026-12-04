"""The runtime batches `/invoke` and `/observe` requests and runs unrelated work concurrently, through the real
engine. Batching changes how many requests carry the work, never what is recorded."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Generator
from contextlib import contextmanager
from datetime import timedelta
from typing import Any

import pytest

from mz_workflows import Ctx, Retry, Workflow, observable
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

WAIT = timedelta(seconds=120)
CASES = 40


@observable("batch.work", version="1", retry=Retry(max_attempts=3, backoff=timedelta(seconds=1)))
async def work(n: int) -> int:
    return n


fan = Workflow("batch_fan")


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


@contextmanager
def simulation(**kw: Any) -> Generator[Simulation]:
    with Simulation(fan, observables=[work], time_scale=60, eager_calls=0, **kw) as sim:
        yield sim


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


def test_batches_form_and_observables_run_concurrently() -> None:
    peak = Peak(1.0)
    with simulation() as sim:
        sim.observable(work).returns(peak)
        outputs = run_all(sim, "c")
        assert outputs == {f"c{i}": 2 * i for i in range(CASES)}
        observables = sim.batches("/observe")
        assert sum(observables) == len(sim.observable(work).calls()) == CASES  # Each call asked once.
        assert len(observables) < CASES / 2, observables
        assert peak.peak > 16, peak.peak
        invokes = sim.batches("/invoke")
        assert len(invokes) < sum(invokes), invokes


def test_batching_records_what_single_requests_record() -> None:
    def ledger(sim: Simulation) -> list[tuple]:
        return sim._query(
            "SELECT q.request ->> 'case', r.result::text, r.error FROM results r "
            "JOIN requests q ON q.fingerprint = r.fingerprint ORDER BY 1"
        )

    with simulation() as batched:
        batched.observable(work).returns(lambda n: n)
        out = run_all(batched, "c")
        recorded = ledger(batched)
    with simulation(invoke_batch=1, observe_batch=1) as single:
        single.observable(work).returns(lambda n: n)
        assert run_all(single, "c") == out
        assert set(single.batches("/observe")) == {1} and set(single.batches("/invoke")) == {1}
        assert ledger(single) == recorded


def test_a_lost_batch_is_retried_and_every_case_finishes() -> None:
    """Every item of a lost batch fails one attempt, and its retry, sent alone, answers it."""
    with simulation(observe_batch=8) as sim:
        sim.observable(work).returns(Peak(0.1))
        sim.fail_requests("/observe", status=503, times=2)
        assert run_all(sim, "lost") == {f"lost{i}": 2 * i for i in range(CASES)}
        assert len(sim.observable(work).calls()) == CASES  # The lost batches never reached the bodies.
