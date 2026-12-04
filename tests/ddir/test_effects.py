"""Effects on both engines, with the workflows of tests/sim/test_effects.py: outcomes, transport faults,
budgets, settle windows, conflicts, `on_conflict="first"` and pauses."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest

from mz_workflows.ddir.server import server_binary
from mz_workflows.protocol.identity import effect_key
from tests.sim.test_effects import (
    ACTIONS,
    OUTCOMES,
    SHIPPED,
    claim,
    first,
    health as health_view,
    idem,
    ledger as ledger_view,
    lookup,
    noise,
    once as once_action,
    pay,
    ping,
    reship,
    reships,
    scripted,
    ship_once,
    ship_scripted,
    shipper,
    slow,
    wf,
    window,
)


@pytest.fixture(scope="module", params=["materialize", "ddir"])
def sim(request: pytest.FixtureRequest) -> Iterator[Any]:
    if request.param == "ddir":
        if server_binary() is None:
            pytest.skip("set $MZ_WORKFLOWS_DDIR_SERVER to a ddir_server binary")
        from mz_workflows.ddir.testing import DdirSimulation as make
    else:
        request.getfixturevalue("mz")
        from mz_workflows.testing import Simulation as make
    with make(
        wf,
        reships,
        shipper,
        actions=[*ACTIONS.values(), reship, ship_once],
        observables=[lookup],
        views=[health_view, noise, ledger_view],
    ) as s:
        for a in (idem, once_action, window):
            s.action(a).runs(scripted)
        s.action(reship).runs(lambda args, key: "TRK-1")
        s.action(ship_once).runs(ship_scripted)
        s.observable(lookup).returns(lambda key: f"answer for {key}")
        yield s


def start(sim: Any, case: str, mode: str, amount: int = 0) -> None:
    sim.cases(wf).insert({"id": case, "mode": mode, "amount": amount})


def calls(sim: Any, a: object, case: str) -> list[str]:
    return [k for args, k, _ in sim.action(a).log if args.id == case]


def output(sim: Any, case: str) -> object:
    return sim.outcome(wf, case)


@pytest.mark.parametrize(
    "mode, outcomes, attempts, final",
    [
        ("idem", ["retryable", "ok"], 2, "confirmed"),
        ("idem", ["retryable"], 3, "failed"),
        ("idem", ["permanent"], 1, "failed"),
        ("idem", ["unknown", "ok"], 2, "confirmed"),
        ("idem", ["unknown"], 3, "unknown"),
        ("idem", ["boom", "ok"], 2, "confirmed"),
        ("once", ["retryable", "ok"], 2, "confirmed"),
        ("once", ["unknown"], 1, "unknown"),
        ("once", ["boom"], 1, "unknown"),
    ],
)
def test_action_outcomes(sim: Any, mode: str, outcomes: list[str], attempts: int, final: str) -> None:
    case = f"{mode}-{'-'.join(outcomes)}"
    OUTCOMES[case] = list(outcomes)
    start(sim, case, mode)
    sim.settle()
    keys = calls(sim, ACTIONS[mode], case)
    assert len(keys) == attempts and len(set(keys)) == 1
    assert output(sim, case) == final


@pytest.mark.parametrize(
    "case, mode, fault, calls_made, final",
    [
        ("lost-request", "idem", {"status": 503}, 1, "confirmed"),
        ("lost-response", "idem", {"timeout": True, "after_running": True}, 2, "confirmed"),
        ("ran-then-503", "once", {"status": 503, "after_running": True}, 1, "unknown"),
        ("timed-out", "once", {"timeout": True}, 0, "unknown"),
        ("lost-single", "single", {"timeout": True, "after_running": True}, 2, "confirmed"),
        ("503-single", "single", {"status": 503, "after_running": True, "times": 2}, 3, "confirmed"),
    ],
)
def test_act_transport_faults_are_unknown(
    sim: Any, case: str, mode: str, fault: dict, calls_made: int, final: str
) -> None:
    sim.fail_requests("/act", **fault)
    start(sim, case, mode)
    sim.settle()
    assert len(calls(sim, ACTIONS[mode], case)) == calls_made
    assert output(sim, case) == final


def test_result_survives_lost_act_response(sim: Any) -> None:
    sim.fail_requests("/act", status=503, after_running=True)
    sim.start(reships, "c2", {})
    sim.settle()
    assert sim.outcome(reships, "c2") == "TRK-1"
    assert len([a for a in sim.action(reship).calls() if a.order_id == "c2"]) == 2


def test_observable_transport_faults_are_retried(sim: Any) -> None:
    sim.fail_requests("/observe", status=503)
    sim.fail_requests("/invoke", status=503)
    start(sim, "observable-503", "observable")
    sim.settle()
    assert output(sim, "observable-503") == "answer for observable-503"


def test_rate_and_value_budgets(sim: Any) -> None:
    """Over budget, an effect waits until spend leaves the window."""
    for i in range(3):
        start(sim, f"ping-{i}", "ping")
        start(sim, f"pay-{i}", "pay", 100)
    sim.settle()

    def admitted(a: object) -> int:
        return sum(e["status"] == "confirmed" for e in sim.effects(a))

    assert (admitted(ping), admitted(pay)) == (2, 2)
    sim.advance(timedelta(hours=2))  # The rate window passes. The value window (a day) does not.
    assert (admitted(ping), admitted(pay)) == (3, 2)


def test_settle_window_survives_reruns(sim: Any) -> None:
    sim.table(noise).insert({"id": "n", "n": 0})
    start(sim, "slow-1", "slow")
    sim.advance(timedelta(minutes=40))
    sim.table(noise).update("n", n=1)
    sim.advance(timedelta(minutes=40))  # 80 minutes since emission, 40 since the re-run.
    assert len(calls(sim, slow, "slow-1")) == 1


def test_a_conflict_waits_for_an_operator(sim: Any) -> None:
    sim.client.pause(action=claim.name)  # Both are declared before either can be admitted.
    start(sim, "conflict-a", "claim", 1)
    start(sim, "conflict-b", "claim", 2)
    sim.settle()
    sim.client.resume(action=claim.name)
    sim.advance(timedelta(minutes=30))
    assert sim.action(claim).calls() == []
    chosen = next(e for e in sim.effects(claim) if e["args"] == {"id": "shared", "amount": 2})
    sim.client.resolve_conflict(claim.name, effect_key(["id"], chosen["args"]), chosen["effect_id"], resolver="ops")
    sim.settle()
    assert [a.amount for a in sim.action(claim).calls()] == [2]
    assert output(sim, "conflict-b") == "confirmed" and output(sim, "conflict-a") == "superseded"


def test_on_conflict_first(sim: Any) -> None:
    start(sim, "first-a", "first", 300)
    sim.settle()
    start(sim, "first-b", "first", 250)
    sim.advance(timedelta(hours=1))
    assert [a.amount for a in sim.action(first).applied()] == [300]
    assert output(sim, "first-a") == "confirmed" and output(sim, "first-b") == "superseded"


def test_a_pause_holds_effects_until_resumed(sim: Any) -> None:
    sim.client.pause(action=idem.name)
    start(sim, "paused-1", "idem")
    sim.settle()
    assert calls(sim, idem, "paused-1") == []
    sim.client.resume(action=idem.name)
    sim.settle()
    assert len(calls(sim, idem, "paused-1")) == 1 and output(sim, "paused-1") == "confirmed"


def test_a_pause_of_another_workflow_holds_nothing(sim: Any) -> None:
    sim.client.pause(workflow="nobody", action="*")
    start(sim, "paused-2", "idem")
    sim.settle()
    sim.client.resume(workflow="nobody", action="*")
    assert len(calls(sim, idem, "paused-2")) == 1


@pytest.mark.parametrize(
    "choice, outcomes, output, calls",
    [
        ("done", ["unknown"], "TRK-op", 1),
        ("abandon", ["unknown"], "abandoned by ops", 1),
        ("reissue", ["unknown", "TRK-2"], "TRK-2", 2),
    ],
)
def test_an_unknown_effect_waits_for_an_operators_decision(
    sim: Any, choice: str, outcomes: list[str], output: str, calls: int
) -> None:
    order = f"dd-{choice}-{type(sim).__name__}"
    SHIPPED[order] = list(outcomes)
    case = sim.start(shipper, order, {})
    sim.settle()
    (u,) = [u for u in sim.client.unknown_effects() if u.args.get("order_id") == order]
    assert sim.result(shipper, order) is None
    sim.client.decide(u.effect_id, choice, by="ops", result="TRK-op" if choice == "done" else None)
    assert case.result(timedelta(seconds=60)).output == output
    keys = [k for args, k, _ in sim.action(ship_once).log if args.order_id == order]
    assert len(keys) == calls and len(set(keys)) == calls
