"""Committed effects, ended effects and updates on the shipped engine: the cases the formal model's
mutations found (formal/MODEL.md, "Where the engine differs from this model")."""

from __future__ import annotations

from typing import Any

from tests.engine.conftest import hexid
from tests.engine.harness import (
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
