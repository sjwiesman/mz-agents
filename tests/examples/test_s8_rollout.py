"""The comparison scenario S8 (`comparisons/README.md`): a rollout moves waiting
cases to a new code version. It runs two code versions, so each test has a
Simulation of its own, in a module of its own: a Simulation still open beside it
slows its deploy past the settles.
"""

from __future__ import annotations

import pytest

from comparisons.mz_workflows import s1_refund as s1, s8_rollout as s8
from mz_workflows.testing import Simulation
from tests.examples.test_comparisons import LIMIT, SETTLE, WAIT, asked, order, refunds, remedy, ticket

pytestmark = pytest.mark.usefixtures("mz")


# S8: 1,000 cases in the scenario, fewer here. Each kind of waiting case is
# represented: gold customers whose refund the new rule lets through, standard
# customers who still need a person, and cases that refunded before the change.
GOLD, STANDARD, DONE = 4, 4, 2


def waiting_cases(
    sim: Simulation, gold: int = GOLD, standard: int = STANDARD, done: int = DONE
) -> dict[str, list[str]]:
    sim.table(s1.policy).insert({"policy_id": "default", "auto_limit_cents": LIMIT})
    sim.observable(s1.choose_remedy).returns(remedy)
    cases: dict[str, list[str]] = {"gold": [], "standard": [], "done": []}
    for kind, n, amount in (("gold", gold, 300), ("standard", standard, 300), ("done", done, 40)):
        for i in range(n):
            case = f"{kind}-{i}"
            order(sim, case, f"k-{case}")
            sim.table(s8.customers).insert(
                {"customer_id": f"k-{case}", "tier": "gold" if kind == "gold" else "standard"}
            )
            sim.start(s1.wf, case, ticket(case, case, f"k-{case}", f"Broken, please refund ${amount}"))
            cases[kind].append(case)
    for case in cases["done"]:
        assert sim.case(s1.wf, case).result(WAIT).output == "refunded"
    sim.advance(SETTLE)
    for case in cases["gold"] + cases["standard"]:
        assert len(asked(sim, case)) == 1
    return cases


def rolled_out(sim: Simulation, cases: dict[str, list[str]]) -> None:
    """Rolls S1 out to S8's code and checks the scenario's outcome."""
    before = {c: asked(sim, c)[0].fingerprint for c in cases["standard"]}
    asked_remedies = len(sim.observable(s1.choose_remedy).calls())
    plan = sim.rollout(s1.wf, "v2", plan=True)
    assert (plan.open_cases, plan.unchanged, plan.requests_withdrawn) == (GOLD + STANDARD, STANDARD, GOLD)
    assert (plan.calls_reasked, plan.confirmed_effects_undone, plan.failed) == (0, 0, 0)
    sim.rollout(s1.wf, "v2")
    sim.settle()
    for case in cases["gold"]:  # Under the doubled limit: the request is withdrawn and the refund made.
        assert asked(sim, case) == []
        assert sim.case(s1.wf, case).result(WAIT).output == "refunded"
    sim.advance(SETTLE)
    for case in cases["gold"]:
        assert refunds(sim, case) == [30000]
    for case in cases["standard"]:  # Still over it: the same request, unanswered.
        assert [a.fingerprint for a in asked(sim, case)] == [before[case]] and refunds(sim, case) == []
    for case in cases["done"]:  # Finished work is not re-decided.
        assert refunds(sim, case) == [4000]
    assert len(sim.observable(s1.choose_remedy).calls()) == asked_remedies  # No remedy asked again.
    assert sim.action(s1.reverse_refund).calls() == []


def s8_sim() -> Simulation:
    # Slow enough that the four-hour approvals outlast the redeploy.
    return Simulation(
        s1.wf,
        actions=[s1.refund, s1.reverse_refund, s1.send_mail],
        observables=[s1.choose_remedy],
        views=[s1.orders, s1.payment_state, s1.policy, s8.customers],
        time_scale=60,
    )


def deploy_v2(sim: Simulation) -> None:
    sim.deploy(
        s8.wf,
        code_version="v2",
        actions=[s1.refund, s1.reverse_refund, s1.send_mail],
        observables=[s1.choose_remedy],
        views=[s1.orders, s1.payment_state, s1.policy, s8.customers],
    )


def test_s8_rollout_moves_cases_started_beside_the_new_version() -> None:
    """Cases whose runs were recorded while both versions were served, as when the
    previous version's endpoint keeps running beside the live one."""
    with s8_sim() as sim:
        deploy_v2(sim)
        rolled_out(sim, waiting_cases(sim))


def test_s8_rollout_moves_cases_started_on_one_version() -> None:
    with s8_sim() as sim:
        cases = waiting_cases(sim)
        deploy_v2(sim)
        rolled_out(sim, cases)


def test_plan_counts() -> None:
    """The scenario's plan, scaled from 1,000 cases to 20: 612 unchanged and 388
    whose approval is withdrawn and whose refund is declared. The plan writes
    nothing."""
    with s8_sim() as sim:
        cases = waiting_cases(sim, gold=8, standard=12, done=0)
        deploy_v2(sim)
        assert len(sim.approvals()) == 20  # None has timed out.
        runs = sim._query("SELECT count(*) FROM runs")
        plan = sim.rollout(s1.wf, "v2", plan=True)
        assert (plan.open_cases, plan.unchanged, plan.requests_withdrawn, plan.effects_declared) == (20, 12, 8, 8)
        assert (
            plan.requests_asked,
            plan.calls_reasked,
            plan.confirmed_effects_undone,
            plan.conflicts,
            plan.failed,
        ) == (0, 0, 0, 0, 0)
        assert sorted(d.case_id for d in plan.cases if d.changed) == sorted(cases["gold"])
        assert sim._query("SELECT count(*) FROM runs") == runs
        assert len(sim.approvals()) == 20 and sim._query("SELECT live FROM rollouts") == [("sim",)]
