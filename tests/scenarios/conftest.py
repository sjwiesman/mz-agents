"""Scenarios that run on both engines. A test module asks for `engine` and builds its simulation with
`simulate(engine, ...)`, which takes the arguments of `mz_workflows.testing.Simulation`."""

from __future__ import annotations

from typing import Any

import pytest

from mz_workflows.ddir.server import server_binary


@pytest.fixture(scope="module", params=["materialize", "ddir"])
def engine(request: pytest.FixtureRequest) -> str:
    """The engine a module's scenarios run on. Skips ddir when $MZ_WORKFLOWS_DDIR_SERVER is unset, and
    Materialize when it is unreachable."""
    if request.param == "ddir":
        if server_binary() is None:
            pytest.skip("set $MZ_WORKFLOWS_DDIR_SERVER to a ddir_server binary")
    else:
        request.getfixturevalue("mz")
    return request.param


def simulate(engine: str, *workflows: Any, **kwargs: Any) -> Any:
    """A simulation of `workflows` on `engine`, to use as a context manager."""
    if engine == "ddir":
        from mz_workflows.ddir.testing import DdirSimulation as make
    else:
        from mz_workflows.testing import Simulation as make
    return make(*workflows, **kwargs)


def effect_states(sim: Any, action: str) -> list[str]:
    """The newest state of every effect of `action` past the gate, sorted."""
    if hasattr(sim, "_query"):
        return sorted(r[0] for r in sim._query("SELECT state FROM effect_state WHERE action = %s", [action]))
    return sorted(rows[-1]["state"] for rows in sim.runtime.store.outbox.values() if rows[-1]["action"] == action)


def sent(sim: Any, action: Any) -> list[str]:
    """The idempotency keys `action` was sent with and succeeded, in order."""
    return [key for _, key, ok in sim.action(action).log if ok]


def deciding(sim: Any, workflow: Any, case_id: str) -> object:
    """The output of the case's newest done run: what it currently decides, ended or not."""
    name = getattr(workflow, "name", workflow)
    if hasattr(sim, "_query"):
        rows = sim._query(
            "SELECT output FROM latest WHERE workflow = %s AND case_id = %s AND status = 'done'", [name, case_id]
        )
        return rows[0][0] if rows else None
    run = sim.runtime.store.newest(name, case_id)
    return run.output if run is not None and run.status == "done" else None
