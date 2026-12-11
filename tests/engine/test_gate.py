"""The effect gate on the shipped engine: settle windows, conflicts, budgets, pauses, and admission
through the runtime's Effects.handle."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from mz_workflows.client import Client
from mz_workflows.protocol.keys import undoable_key
from mz_workflows.protocol.models import NotIdempotent
from mz_workflows.runtime.registry import Registry
from tests.engine.conftest import hexid
from tests.engine.harness import (
    ABSENT,
    WF,
    Engine,
    admissible,
    admit,
    chargeback_key,
    eligible_row,
    manifest,
    outbox,
    payment,
    recover,
    refund,
    refunded_key,
    serving,
    set_payment,
    stay,
    sweep,
    ticket,
)


def decide(e: Engine, case: str, order: str, *effects: dict, run: str | None = None, version: int = 1, **kw) -> None:
    """A pending triage run of `case` that read the order's payment state and declared `effects`."""
    e.record_run(
        run or f"{case}-r{version}",
        case,
        version=version,
        effects=list(effects),
        reads={chargeback_key(order): False, refunded_key(order): 0, **kw.pop("reads", {})},
        **kw,
    )


def refund_case(e: Engine, ns: str, name: str = "c") -> tuple[str, str, dict]:
    """A ticket and an order, and a settled refund effect for it."""
    case, order = f"{ns}-{name}", f"{ns}-{name}-o"
    ticket(e, case, order)
    payment(e, order)
    return case, order, refund(order, hexid(case))


def outbox_states(e: Engine, eid: str) -> list[str]:
    return [r[0] for r in e.query("SELECT state FROM outbox WHERE effect_id = %s ORDER BY at, state", [eid])]


def test_premise_change_inside_the_settle_window_drops_the_effect(engine: Engine, ns: str) -> None:
    a_case, a_order, a = refund_case(engine, ns, "a")
    b_case, b_order, b = refund_case(engine, ns, "b")
    a["ready_at"] = b["ready_at"] = engine.now() + 2000
    decide(engine, a_case, a_order, a)
    decide(engine, b_case, b_order, b)
    assert admissible(engine, a["effect_id"], b["effect_id"]) == set()

    set_payment(engine, a_order, "open_chargeback", True)
    engine.wait_for(lambda: admissible(engine, b["effect_id"]))
    assert admissible(engine, a["effect_id"], b["effect_id"]) == {b["effect_id"]}
    assert engine.due(a_case) == {a_case: f"read {chargeback_key(a_order)}"}


def test_conflicting_versions_wait_for_a_resolution(engine: Engine, ns: str) -> None:
    c1, order, same = refund_case(engine, ns, "c1")
    c2, c3 = f"{ns}-c2", f"{ns}-c3"
    ticket(engine, c2, order)
    ticket(engine, c3, order)
    decide(engine, c1, order, same)
    decide(engine, c2, order, same)  # Two emitters of one version share it.
    assert admissible(engine, same["effect_id"])

    other = refund(order, hexid(ns, "other"), amount=9000)
    decide(engine, c3, order, other)
    assert admissible(engine, same["effect_id"], other["effect_id"]) == set()

    with Client(engine.url, engine.schema) as client:
        client.resolve_conflict("payments.refund", other["key"], other["effect_id"], resolver="ops")
    assert admissible(engine, same["effect_id"], other["effect_id"]) == {other["effect_id"]}

    # c3 re-decides without the chosen version: the key admits nothing until an operator chooses again.
    decide(engine, c3, order, version=2)
    assert admissible(engine, same["effect_id"], other["effect_id"]) == set()


def test_invalidated_after_eligible_is_released_without_acting(engine: Engine, ns: str) -> None:
    case, order, eff = refund_case(engine, ns)
    decide(engine, case, order, eff)
    stale = eligible_row(engine, eff["effect_id"])
    set_payment(engine, order, "open_chargeback", True)
    assert admit(engine, stale) == []
    assert outbox_states(engine, eff["effect_id"]) == ["admitted", "released"]


def test_budget_admits_one_of_two_concurrent_effects(engine: Engine, ns: str) -> None:
    effs: list[dict[str, Any]] = []
    for name in ("a", "b"):
        case, order, _ = refund_case(engine, ns, name)
        effs.append(
            {
                "effect_id": hexid(case, "sms"),
                "action": "sms.send",
                "key": json.dumps([case]),
                "args": {"case_id": case},
                "ready_at": 0,
            }
        )
        decide(engine, case, order, effs[-1])
    # Only the first in line is eligible. A stale subscription may still offer both: the per-partition lock and
    # the recheck admit one.
    first = min(e["effect_id"] for e in effs)  # Equal settle times: the smaller effect ID is first in line.
    ids = [e["effect_id"] for e in effs]
    assert engine.query("SELECT effect_id FROM eligible WHERE effect_id IN (%s, %s)", ids) == [(first,)]
    rows = [(e["effect_id"], e["action"], e["key"], json.dumps(e["args"]), "order_exception", None, None) for e in effs]
    assert len(admit(engine, *rows)) == 1
    finals = sorted(outbox_states(engine, e["effect_id"])[-1] for e in effs)
    assert finals == ["confirmed", "released"]


def test_pauses_match_by_workflow_and_action(engine: Engine, ns: str) -> None:
    case, order, eff = refund_case(engine, ns)
    decide(engine, case, order, eff)
    eid = eff["effect_id"]
    try:
        with Client(engine.url, engine.schema) as client:
            client.pause(workflow="price_check")
            client.pause(workflow=WF, action="email.send")
            assert admissible(engine, eid)
            client.pause(workflow=WF, action="payments.refund")
            client.pause()
            assert not admissible(engine, eid)
            client.resume()  # Lifts only the global pause.
            assert not admissible(engine, eid)
            client.resume(workflow=WF, action="payments.refund")
            assert admissible(engine, eid)
            client.pause(action="payments.refund")  # Every workflow.
            assert not admissible(engine, eid)
            assert engine.query("SELECT why FROM blocked_admissions WHERE effect_id = %s", [eid]) == [("paused",)]
            assert engine.query("SELECT why FROM held WHERE key = %s", [eff["key"]]) == [("paused",)]
    finally:
        engine.execute("DELETE FROM pauses")


def test_a_workflow_pause_holds_the_undos_its_departed_cases_leave(engine: Engine, ns: str) -> None:
    """Rows leave while their workflow is paused: the undo of what their cases maintained is declared by an
    `undo:` case, and the workflow's pause holds it until `resume`. The test manifest declares no `undo=`,
    so the undo case the engine would start for the orphan is started here by a `start` fact."""
    case, order, eff = refund_case(engine, ns)
    eid = eff["effect_id"]
    decide(engine, case, order, eff, status="done")
    outbox(engine, eff, "confirmed", result={"refund_id": "r-1"})
    undo_wf = "undo:payments.refund"
    undo = {
        "effect_id": hexid(eid, "undo"),
        "action": "payments.refund",
        "key": json.dumps([order, eid]),
        "args": {"order_id": order, "amount_cents": -4000},
        "ready_at": 0,
        "compensates": eid,
        "mode": "commit",
    }
    try:
        with Client(engine.url, engine.schema) as client:
            client.pause(workflow=WF)
            engine.execute("DELETE FROM support.open_tickets WHERE case_id = %s", [case])
            stay(engine, case, 0, "leave")
            stay(engine, case, 0, "depart")
            engine.wait_for(lambda: engine.query("SELECT 1 FROM orphans WHERE effect_id = %s", [eid]))
            engine.execute(
                "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES (%s, %s, 'start', NULL, now())",
                [undo_wf, eid],
            )
            engine.record_run(f"{ns}-undo-r1", eid, workflow=undo_wf, status="done", effects=[undo])
            assert engine.query("SELECT 1 FROM candidates WHERE effect_id = %s", [undo["effect_id"]])
            assert not admissible(engine, undo["effect_id"])
            assert engine.query("SELECT why FROM blocked_admissions WHERE effect_id = %s", [undo["effect_id"]]) == [
                ("paused",)
            ]
            client.pause(workflow="price_check")
            client.resume(workflow=WF)
            assert admissible(engine, undo["effect_id"])
            client.pause(workflow=WF, action="payments.refund")  # By the undone effect's action.
            assert not admissible(engine, undo["effect_id"])
    finally:
        engine.execute("DELETE FROM pauses")


def test_stale_version_releases_when_another_effect_holds_the_key(engine: Engine, ns: str) -> None:
    """A task holding a stale row for a version whose key another effect already
    holds reserves, finds the holder on recheck, and releases without acting."""
    case, order, first = refund_case(engine, ns)
    decide(engine, case, order, first)
    assert len(admit(engine, eligible_row(engine, first["effect_id"]))) == 1
    second = refund(order, hexid(case, "second"), amount=3000)
    decide(engine, case, order, second, version=2)
    stale = (second["effect_id"], second["action"], second["key"], json.dumps(second["args"]), WF, None)
    assert admit(engine, stale) == []
    assert outbox_states(engine, second["effect_id"]) == ["admitted", "released"]


def test_two_runtimes_reserving_one_effect_act_once(engine: Engine, ns: str) -> None:
    """Two runtimes reserve the same effect at once. At most one goes on to act."""
    for name in ("a", "b", "c", "d"):
        case, order, eff = refund_case(engine, ns, name)
        decide(engine, case, order, eff)
        row = eligible_row(engine, eff["effect_id"])
        assert len(admit(engine, row, row, owners=("one", "two"))) <= 1


def test_recovery_releases_stuck_reservations_and_each_is_sent_once(engine: Engine, ns: str) -> None:
    """Recovery sends nothing for an effect a stopped runtime left reserved: it releases each
    reservation, concurrently and on fewer connections than effects. Each effect is then eligible
    again, and admitting it sends it once."""
    effects = []
    for i in range(8):
        case, order, eff = refund_case(engine, ns, f"s{i}")
        decide(engine, case, order, eff)
        engine.wait_for(lambda eff=eff: admissible(engine, eff["effect_id"]))
        outbox(engine, eff, "admitted")
        effects.append(eff)
    ours = {eff["effect_id"] for eff in effects}
    assert [a for a in recover(engine, concurrency=8) if a["effect_id"] in ours] == []
    for eff in effects:
        assert outbox_states(engine, eff["effect_id"]) == ["admitted", "released"]
        engine.wait_for(lambda eff=eff: admissible(engine, eff["effect_id"]))
    acted = [a["effect_id"] for a in admit(engine, *(eligible_row(engine, e) for e in sorted(ours)))]
    assert sorted(acted) == sorted(ours)
    for eff in effects:
        assert outbox_states(engine, eff["effect_id"])[-1] == "confirmed"


def test_a_saga_waits_in_undo_for_an_effect_the_gate_then_sends(engine: Engine, ns: str) -> None:
    """A saga waits in `ctx.undo()` on an effect it declared that has no outbox row yet. The `undoable:`
    key reports the reservation as `unsent`, as it reports no row, so the reservation's recheck finds
    the run still valid: the effect is sent and confirmed, and nothing is released."""
    case, order, eff = refund_case(engine, ns)
    key = undoable_key(WF, case)
    unsent = {"open": [{"effect_id": eff["effect_id"], "state": "unsent", "scopes": []}], "undoable": []}
    decide(engine, case, order, eff, reads={key: unsent})
    engine.wait_for(lambda: engine.current(key) == unsent)
    engine.wait_for(lambda: admissible(engine, eff["effect_id"]))
    assert len(admit(engine, eligible_row(engine, eff["effect_id"]))) == 1
    assert outbox_states(engine, eff["effect_id"]) == ["admitted", "attempting", "confirmed"]
    # Confirmed, so it leaves `open`. The test manifest's refund declares no undo, so it is not listed as
    # undoable either: tests/sim/test_undo.py runs the undo that follows against a served undo action.
    engine.wait_for(lambda: engine.current(key) is ABSENT)


def test_undoable_reports_an_attempting_effect_in_flight(engine: Engine, ns: str) -> None:
    case, order, eff = refund_case(engine, ns)
    key = undoable_key(WF, case)
    decide(engine, case, order, eff)
    outbox(engine, eff, "admitted")
    engine.wait_for(lambda: engine.current(key) is not ABSENT)
    assert engine.current(key)["open"][0]["state"] == "unsent"  # A reservation changes nothing.
    outbox(engine, eff, "attempting")
    engine.wait_for(lambda: engine.current(key)["open"][0]["state"] == "in_flight")
    outbox(engine, eff, "unknown")
    engine.wait_for(lambda: engine.current(key)["open"][0]["state"] == "unknown")


@pytest.mark.parametrize("retry", [True, False])
def test_recovery_uses_the_attempts_recorded_version(engine: Engine, ns: str, retry: bool) -> None:
    original = manifest()
    newer = original.model_copy(deep=True, update={"code_version": "newer"})
    non_idempotent = newer if retry else original
    once = non_idempotent.action("payments.refund")
    assert once is not None
    actions = non_idempotent.actions
    actions[actions.index(once)] = once.model_copy(update={"idempotency": NotIdempotent(kind="not_idempotent")})
    eff = refund(ns, hexid(ns))
    eff["code_version"] = original.code_version
    outbox(engine, eff, "attempting")

    async def scenario() -> None:
        async with serving(engine) as s:
            s.registry = Registry([original, newer])
            effects = s.effects("restarted")
            try:
                await asyncio.wait_for(effects.recover(), 10)
                assert [(r["idempotency_key"], r["attempt"]) for r in s.acts if r["effect_id"] == eff["effect_id"]] == (
                    [(eff["effect_id"], 2)] if retry else []
                )
            finally:
                await effects.close()

    asyncio.run(scenario())
    assert outbox_states(engine, eff["effect_id"])[-1] == ("confirmed" if retry else "unknown")


def test_sweeps_never_resend_an_unknown_effect(engine: Engine, ns: str) -> None:
    """An `unknown` effect of an Idempotent action with attempts and window left: repeated sweeps, and a
    recovery passed it directly, send nothing and write nothing, before a decision and after each one."""
    effects = []
    for name in ("done", "reissue", "abandon"):
        case, order, eff = refund_case(engine, ns, name)
        decide(engine, case, order, eff)
        outbox(engine, eff, "attempting", at="now() - INTERVAL '10 minutes'")
        outbox(engine, eff, "unknown")
        effects.append((name, eff))
    ids = [eff["effect_id"] for _, eff in effects]
    engine.wait_for(
        lambda: (
            {
                r[0]
                for r in engine.query(
                    "SELECT effect_id FROM stuck_effects WHERE state = 'unknown' AND effect_id = ANY(%s::text[])", [ids]
                )
            }
            == set(ids)
        )
    )
    before = {eid: outbox_states(engine, eid) for eid in ids}
    with Client(engine.url, engine.schema) as client:
        decisions: list[tuple[Any, Any]] = [(None, None), *effects]
        for choice, eff in decisions:
            if choice is not None:
                client.decide(eff["effect_id"], choice, by="ops")
            for _ in range(2):
                assert sweep(engine, *((e, "attempting") for _, e in effects)) == []
            assert {eid: outbox_states(engine, eid) for eid in ids} == before
    assert not engine.query("SELECT 1 FROM resumable_effects WHERE effect_id = ANY(%s::text[])", [ids])


def test_an_unknown_effect_yields_its_key_to_its_reissue_alone(engine: Engine, ns: str) -> None:
    """After an operator chose `reissue`, the `unknown` holder yields its key to the effect declared as its
    reissue. A plain version of the key, declared without `reissue_of`, still finds the key held."""
    holders = []
    for name in ("r", "p"):
        case, order, held = refund_case(engine, ns, name)
        decide(engine, case, order, held)
        outbox(engine, held, "attempting")
        outbox(engine, held, "unknown")
        holders.append((case, order, held))
    (case, order, held), (pcase, porder, pheld) = holders
    reissue: dict[str, Any] = {**refund(order, hexid(ns, "reissue")), "issue": 1, "reissue_of": held["effect_id"]}
    plain = refund(porder, hexid(ns, "plain"), amount=1)
    decide(engine, case, order, reissue, version=2)
    decide(engine, pcase, porder, plain, version=2)
    engine.wait_for(lambda: admissible(engine, reissue["effect_id"], plain["effect_id"], view="admissible"))
    assert admissible(engine, reissue["effect_id"], plain["effect_id"]) == set()  # No decision yet.

    with Client(engine.url, engine.schema) as client:
        client.decide(held["effect_id"], "reissue", by="ops", note="nothing at the provider")
        client.decide(pheld["effect_id"], "reissue", by="ops")
        with pytest.raises(ValueError, match="already has a decision"):
            client.decide(held["effect_id"], "abandon", by="ops")
    engine.wait_for(lambda: admissible(engine, reissue["effect_id"]))
    assert admissible(engine, reissue["effect_id"], plain["effect_id"]) == {reissue["effect_id"]}
    assert engine.query("SELECT 1 FROM effect_status WHERE effect_id = %s", [reissue["effect_id"]]) == []
    assert len(admit(engine, eligible_row(engine, reissue["effect_id"]))) == 1
    assert outbox_states(engine, reissue["effect_id"]) == ["admitted", "attempting", "confirmed"]
    assert outbox_states(engine, held["effect_id"])[-1] == "unknown"
    assert admissible(engine, plain["effect_id"]) == set()


def test_decide_refuses_what_it_cannot_record(engine: Engine, ns: str) -> None:
    case, order, eff = refund_case(engine, ns)
    decide(engine, case, order, eff)
    with Client(engine.url, engine.schema) as client:
        with pytest.raises(ValueError, match="not unknown"):
            client.decide(eff["effect_id"], "done", by="ops")
        with pytest.raises(ValueError, match="choice"):
            client.decide(eff["effect_id"], "retry", by="ops")  # ty: ignore[invalid-argument-type]
        with pytest.raises(ValueError, match="only with the choice 'done'"):
            client.decide(eff["effect_id"], "abandon", by="ops", result={"x": 1})
        outbox(engine, eff, "attempting")
        outbox(engine, eff, "unknown", at="now() + INTERVAL '1 millisecond'")
        engine.wait_for(lambda: any(u.effect_id == eff["effect_id"] for u in client.unknown_effects()))
        client.decide(eff["effect_id"], "done", by="ops", result={"refund_id": "re_1"})
        (found,) = [u for u in client.unknown_effects() if u.effect_id == eff["effect_id"]]
        assert (found.decision, found.decided_by, found.case_id) == ("done", "ops", case)


def test_a_failed_effect_yields_its_key_to_its_reissue_alone(engine: Engine, ns: str) -> None:
    """Hotel A fails: it did not write, and yields its key to B declared as its reissue, with other args.
    A version declared plainly, without `reissue_of`, still finds the key held by its failed holder."""
    holders = []
    for name in ("a", "p"):
        case, order, held = refund_case(engine, ns, name)
        decide(engine, case, order, held)
        outbox(engine, held, "attempting")
        outbox(engine, held, "failed")
        holders.append((case, order, held))
    (case, order, a), (pcase, porder, _) = holders
    b: dict[str, Any] = {**refund(order, hexid(ns, "b"), amount=3000), "issue": 1, "reissue_of": a["effect_id"]}
    plain = refund(porder, hexid(ns, "plain"), amount=3000)
    decide(engine, case, order, b, version=2)
    decide(engine, pcase, porder, plain, version=2)
    engine.wait_for(lambda: admissible(engine, plain["effect_id"], view="admissible"))
    engine.wait_for(lambda: admissible(engine, b["effect_id"]))
    assert admissible(engine, b["effect_id"], plain["effect_id"]) == {b["effect_id"]}
    assert len(admit(engine, eligible_row(engine, b["effect_id"]))) == 1
    assert outbox_states(engine, b["effect_id"]) == ["admitted", "attempting", "confirmed"]
    assert outbox_states(engine, a["effect_id"])[-1] == "failed"
    assert admissible(engine, plain["effect_id"]) == set()
