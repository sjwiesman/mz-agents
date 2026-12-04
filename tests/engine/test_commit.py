"""Committed effects, ended effects and updates on the shipped engine: the cases the formal model's
mutations found (formal/MODEL.md, "Where the engine differs from this model")."""

from __future__ import annotations

import asyncio
import json
from typing import Any

from mz_workflows.client import Client
from mz_workflows.protocol.identity import commit_effect_id, obligation_id
from mz_workflows.protocol.keys import obligation_key
from mz_workflows.runtime.db import Database, Pool
from mz_workflows.runtime.effects import KeyLocks
from mz_workflows.runtime.stays import CommitWriter
from tests.engine.conftest import hexid
from tests.engine.harness import (
    WF,
    Engine,
    admissible,
    admit,
    chargeback_key,
    eligible_row,
    outbox,
    payment,
    refund,
    refunded_key,
    set_payment,
    stay,
    ticket,
)


def decide(e: Engine, case: str, order: str, *effects: dict, version: int = 1, chargeback: bool = False) -> None:
    """A done run of `case` that read the order's payment state and declared `effects`."""
    e.record_run(
        f"{case}-r{version}",
        case,
        version=version,
        status="done",
        effects=list(effects),
        reads={chargeback_key(order): chargeback, refunded_key(order): 0},
    )


def setup(e: Engine, ns: str, name: str = "c") -> tuple[str, str, dict]:
    case, order = f"{ns}-{name}", f"{ns}-{name}-o"
    ticket(e, case, order)
    payment(e, order)
    return case, order, refund(order, hexid(ns, name))


def committed(e: Engine, eid: str) -> bool:
    return bool(e.query("SELECT 1 FROM committed WHERE effect_id = %s", [eid]))


def due(e: Engine, eid: str) -> bool:
    return bool(e.query("SELECT 1 FROM commit_due WHERE effect_id = %s", [eid]))


def write_commitment(e: Engine, row: tuple) -> None:
    """Runs the runtime's CommitWriter on one `commit_due` row."""

    async def run() -> None:
        pool = Pool(Database(e.url, e.schema), size=1)
        try:
            await CommitWriter(pool, KeyLocks()).handle(row)
        finally:
            await pool.close()

    asyncio.run(run())


def holders(e: Engine, eff: dict) -> set[str]:
    rows = e.query("SELECT effect_id FROM key_holders WHERE action = %s AND key = %s", [eff["action"], eff["key"]])
    return {r[0] for r in rows}


def test_a_commit_admitted_for_a_standing_run_survives_its_rollback(engine: Engine, ns: str) -> None:
    """CA: the admission records the commitment, so neither a rollback of the run nor a later run that
    declares nothing takes it back."""
    case, order, eff = setup(engine, ns)
    decide(engine, case, order, {**eff, "mode": "commit"})
    assert admit(engine, eligible_row(engine, eff["effect_id"]))
    assert committed(engine, eff["effect_id"])

    set_payment(engine, order, "open_chargeback", True)
    engine.wait_for(lambda: engine.due(case))
    decide(engine, case, order, version=2, chargeback=True)
    assert committed(engine, eff["effect_id"])


def test_a_run_that_does_not_stand_converts_nothing(engine: Engine, ns: str) -> None:
    """CS: a commit declared by a rolled-back run of an effect past the gate is no conversion. The latest
    run that stands and commits it is."""
    case, order, eff = setup(engine, ns)
    decide(engine, case, order, {**eff, "mode": "commit"})
    set_payment(engine, order, "open_chargeback", True)
    outbox(engine, eff, "attempting")
    outbox(engine, eff, "confirmed", result={})
    assert not committed(engine, eff["effect_id"])
    assert not due(engine, eff["effect_id"])

    decide(engine, case, order, {**eff, "mode": "commit"}, version=2, chargeback=True)
    engine.wait_for(lambda: due(engine, eff["effect_id"]))


def test_no_commitment_once_an_undo_started(engine: Engine, ns: str) -> None:
    """CV and CD: an effect whose undo is in flight is not due to commit, by conversion or by time."""
    case, order, eff = setup(engine, ns)
    later = engine.now() - 1
    decide(engine, case, order, {**eff, "mode": "commit", "commit_at_ms": later})
    outbox(engine, eff, "attempting")
    outbox(engine, eff, "confirmed", result={})
    engine.wait_for(lambda: due(engine, eff["effect_id"]))

    undo = {**refund(order, hexid(ns, "undo")), "compensates": eff["effect_id"]}
    outbox(engine, undo, "attempting")
    assert not due(engine, eff["effect_id"])


def test_an_ended_effect_recorded_by_an_admission_never_holds_its_key_again(engine: Engine, ns: str) -> None:
    """ES: an admission records the ended effects of its key, and those stay ended whatever the cases
    declare later."""
    case, order, eff = setup(engine, ns)
    decide(engine, case, order, eff)
    outbox(engine, eff, "attempting")
    outbox(engine, eff, "confirmed", result={})
    assert holders(engine, eff) == {eff["effect_id"]}

    other = refund(order, hexid(ns, "other"), amount=1)
    outbox(engine, other, "attempting", ended=[eff["effect_id"]])
    assert holders(engine, eff) == {other["effect_id"]}
    assert engine.query("SELECT 1 FROM ended_effects WHERE effect_id = %s", [eff["effect_id"]])


def test_an_admitted_update_excludes_an_undo_of_what_it_replaces(engine: Engine, ns: str) -> None:
    """UA: while an admitted update replaces an effect, the effect holds no key and no undo of it is
    admissible."""
    case, order, eff = setup(engine, ns)
    outbox(engine, eff, "attempting")
    outbox(engine, eff, "confirmed", result={})
    update = refund(order, hexid(ns, "update"), amount=1)
    undo = {**refund(order, hexid(ns, "undo"), amount=2), "compensates": eff["effect_id"]}
    decide(engine, case, order, undo)
    engine.wait_for(lambda: admissible(engine, undo["effect_id"], view="admissible"))

    outbox(engine, update, "attempting", replaces=eff["effect_id"])
    assert holders(engine, eff) == {update["effect_id"]}
    assert not admissible(engine, undo["effect_id"], view="admissible")


def test_a_failed_commit_is_reissued_once_the_target_accepts(engine: Engine, ns: str) -> None:
    """E6: a `failed` commit did not write. Its reissue, declared with `reissue_of` naming it, takes its key
    and is committed at its admission, while the failed commit stays failed."""
    case, order, first = setup(engine, ns)
    decide(engine, case, order, {**first, "mode": "commit"})
    assert admit(engine, eligible_row(engine, first["effect_id"]))
    outbox(engine, first, "failed")  # The target refused: nothing was written.
    assert holders(engine, first) == {first["effect_id"]}

    again: dict[str, Any] = {
        **refund(order, hexid(ns, "again"), amount=3000),
        "issue": 1,
        "reissue_of": first["effect_id"],
    }
    decide(engine, case, order, {**again, "mode": "commit"}, version=2)  # The reissue replaces the failed commit.
    engine.wait_for(lambda: admissible(engine, again["effect_id"]))
    assert admit(engine, eligible_row(engine, again["effect_id"]))
    assert committed(engine, again["effect_id"])
    assert again["effect_id"] in holders(engine, first)


def commit_of(order: str, obligation: str, issue: int = 0, amount: int = 4000, **extra: Any) -> dict:
    """The commit of a refund of `order` under `obligation`: the obligation's own effect for `issue`."""
    return {
        **refund(order, commit_effect_id(obligation, issue), amount=amount),
        "mode": "commit",
        "obligation": obligation,
        "issue": issue,
        **extra,
    }


def row_obligation(order: str, case: str) -> str:
    return obligation_id("payments.refund", json.dumps([order]), {"workflow": WF, "row": case})


def recorded(e: Engine, obligation: str) -> list[tuple[int, str]]:
    """The `obligation:` value: (issue, effect) of each effect recorded for the obligation."""
    rows = e.query("SELECT val FROM current WHERE key = %s", [obligation_key(obligation)])
    return [(x["issue"], x["effect_id"]) for x in rows[0][0]] if rows else []


def leave_and_return(e: Engine, case: str, order: str) -> str:
    """The row of `case` leaves, its grace passes, and it comes back: the case ID of the new stay."""
    e.execute("DELETE FROM support.open_tickets WHERE case_id = %s", [case])
    stay(e, case, 0, "leave")
    stay(e, case, 0, "depart")
    e.execute("INSERT INTO support.open_tickets VALUES (%s, %s, 'cust-9', 'email', 'back')", [case, order])
    stay(e, case, 1, "arrive")
    return f"{case}~1"


def why(e: Engine, eid: str) -> set[str]:
    return {r[0] for r in e.query("SELECT why FROM blocked_admissions WHERE effect_id = %s", [eid])}


def test_a_returning_row_finds_its_commit_made(engine: Engine, ns: str) -> None:
    """DD37, once_per="row": the commitment records the obligation, which a returning stay reads. Declaring
    the recorded effect sends nothing, with other args a notice. A fresh effect of the obligation is held by
    the gate. Under once_per="case" the new stay has its own obligation and commits afresh."""
    case, order, _ = setup(engine, ns)
    obl = row_obligation(order, case)
    first = commit_of(order, obl)
    decide(engine, case, order, first)
    assert len(admit(engine, eligible_row(engine, first["effect_id"]))) == 1
    engine.wait_for(lambda: recorded(engine, obl) == [(0, first["effect_id"])])

    back = leave_and_return(engine, case, order)
    asked = {"order_id": order, "amount_cents": 2500}
    decide(engine, back, order, {**first, "asked": asked})
    engine.wait_for(lambda: engine.query("SELECT 1 FROM notices WHERE case_id = %s", [back]))
    assert admissible(engine, first["effect_id"]) == set()

    fresh = {**commit_of(order, obl, amount=2500), "effect_id": hexid(ns, "fresh")}
    decide(engine, back, order, fresh, version=2)
    engine.wait_for(lambda: "obligation" in why(engine, fresh["effect_id"]))
    assert admissible(engine, fresh["effect_id"]) == set()

    own = commit_of(order, obligation_id("payments.refund", first["key"], {"workflow": WF, "case": back}))
    decide(engine, back, order, own, version=3)
    engine.wait_for(lambda: admissible(engine, own["effect_id"]))


def test_a_conversion_records_its_obligation_for_the_next_stay(engine: Engine, ns: str) -> None:
    """A maintained effect the first stay converts is recorded for the commit's obligation at issue 0, under
    its own ID. The second stay's fresh commit of the obligation is held."""
    case, order, maintained = setup(engine, ns)
    obl = row_obligation(order, case)
    decide(engine, case, order, maintained)
    outbox(engine, maintained, "attempting")
    outbox(engine, maintained, "confirmed", result={})
    decide(engine, case, order, {**maintained, "mode": "commit", "obligation": obl}, version=2)
    engine.wait_for(lambda: due(engine, maintained["effect_id"]))
    (row,) = engine.query(
        "SELECT effect_id, action, key, obligation, issue FROM commit_due WHERE effect_id = %s",
        [maintained["effect_id"]],
    )
    write_commitment(engine, row)
    engine.wait_for(lambda: recorded(engine, obl) == [(0, maintained["effect_id"])])

    back = leave_and_return(engine, case, order)
    fresh = commit_of(order, obl, amount=2500)
    decide(engine, back, order, fresh)
    engine.wait_for(lambda: "obligation" in why(engine, fresh["effect_id"]))


def test_two_cases_share_one_commit_once_per_key(engine: Engine, ns: str) -> None:
    """once_per="key": two cases commit one obligation, and so one effect. It is sent once, and the case
    that asked for other args has a notice."""
    case, order, _ = setup(engine, ns, "a")
    other = f"{ns}-b"
    ticket(engine, other, order)
    obl = obligation_id("payments.refund", json.dumps([order]), None)
    x = commit_of(order, obl)
    decide(engine, case, order, x)
    decide(engine, other, order, {**x, "args": {"order_id": order, "amount_cents": 9000}})
    assert len(admit(engine, eligible_row(engine, x["effect_id"]))) == 1
    assert admissible(engine, x["effect_id"]) == set()
    engine.wait_for(lambda: engine.query("SELECT case_id FROM notices WHERE effect_id = %s", [x["effect_id"]]))
    assert engine.query("SELECT case_id FROM notices WHERE effect_id = %s", [x["effect_id"]]) == [(other,)]


def test_a_failed_commit_reissued_then_a_returning_row_sends_nothing(engine: Engine, ns: str) -> None:
    """A failed commit and its reissue are issues 0 and 1 of the obligation. A failed one blocks nothing.
    The returning stay declares the reissue that was sent, and nothing more is sent."""
    case, order, _ = setup(engine, ns)
    obl = row_obligation(order, case)
    x = commit_of(order, obl)
    decide(engine, case, order, x)
    assert admit(engine, eligible_row(engine, x["effect_id"]))
    outbox(engine, x, "failed")
    x1 = commit_of(order, obl, issue=1, amount=3000, reissue_of=x["effect_id"])
    decide(engine, case, order, x1, version=2)
    engine.wait_for(lambda: admissible(engine, x1["effect_id"]))
    assert admit(engine, eligible_row(engine, x1["effect_id"]))
    engine.wait_for(lambda: recorded(engine, obl) == [(0, x["effect_id"]), (1, x1["effect_id"])])

    back = leave_and_return(engine, case, order)
    decide(engine, back, order, x1)
    fresh = {**commit_of(order, obl, issue=2), "effect_id": hexid(ns, "fresh")}
    decide(engine, back, order, fresh, version=2)
    engine.wait_for(lambda: "obligation" in why(engine, fresh["effect_id"]))
    assert admissible(engine, x1["effect_id"], fresh["effect_id"]) == set()


def test_an_unknown_commit_reissued_by_decision_then_a_returning_row_sends_nothing(engine: Engine, ns: str) -> None:
    """An `unknown` commit yields its obligation to the reissue an operator chose, and to nothing else. Once
    the reissue confirmed, a returning stay declares it and nothing more is sent."""
    case, order, _ = setup(engine, ns)
    obl = row_obligation(order, case)
    x = commit_of(order, obl)
    decide(engine, case, order, x)
    assert admit(engine, eligible_row(engine, x["effect_id"]))
    outbox(engine, x, "unknown")
    x1 = commit_of(order, obl, issue=1, reissue_of=x["effect_id"])
    decide(engine, case, order, x1, version=2)
    engine.wait_for(lambda: "obligation" in why(engine, x1["effect_id"]))  # No decision yet.
    with Client(engine.url, engine.schema) as client:
        client.decide(x["effect_id"], "reissue", by="ops")
    engine.wait_for(lambda: admissible(engine, x1["effect_id"]))
    assert admit(engine, eligible_row(engine, x1["effect_id"]))

    back = leave_and_return(engine, case, order)
    decide(engine, back, order, x1)
    fresh = {**commit_of(order, obl), "effect_id": hexid(ns, "fresh")}
    decide(engine, back, order, fresh, version=2)
    engine.wait_for(lambda: "obligation" in why(engine, fresh["effect_id"]))
