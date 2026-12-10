"""A Simulation drops its scratch database however it ends: when its start fails, and when its runtime
fails to stop."""

from __future__ import annotations

import psycopg
import pytest

from mz_workflows import Ctx, Workflow
from mz_workflows.testing import Simulation
from tests.conftest import MZ_URL

pytestmark = pytest.mark.usefixtures("mz")

wf = Workflow("cleanup")


@wf.run
async def run(ctx: Ctx, inp: dict) -> int:
    return ctx.end(1)


def databases() -> set[str]:
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        return {n for (n,) in admin.execute("SELECT name FROM mz_databases").fetchall()}


def test_a_start_that_fails_drops_the_database(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(self: Simulation) -> None:
        raise RuntimeError("the runtime did not start")

    monkeypatch.setattr(Simulation, "_start_runtime", fail)
    before = databases()
    with pytest.raises(RuntimeError, match="did not start"):
        Simulation(wf)
    assert databases() == before


def test_a_runtime_that_fails_to_stop_still_drops_the_database(monkeypatch: pytest.MonkeyPatch) -> None:
    sim = Simulation(wf)
    assert sim.db in databases()

    stop = Simulation._stop

    async def fail(self: Simulation) -> None:
        await stop(self)  # Stops it, then reports that it did not, as a stop that timed out would.
        raise TimeoutError("the runtime did not stop")

    monkeypatch.setattr(Simulation, "_stop", fail)
    with pytest.raises(TimeoutError, match="did not stop"):
        sim.close()
    assert sim.db not in databases()
