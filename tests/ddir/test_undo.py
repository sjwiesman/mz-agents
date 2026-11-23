"""Undo, revisit handlers and hold checks on both engines, with the workflows of tests/sim/test_undo.py and
tests/sim/test_effects.py. What a case currently decides and an effect's state are read from each engine
the way it keeps them."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest

from mz_agents.ddir.server import server_binary
from mz_agents.sdk import Ctx, Workflow
from tests.sim import test_effects as fx
from tests.sim.test_undo import (
    WAIT,
    Ship,
    assign,
    book_car,
    book_flight,
    book_hotel,
    cancel_flight,
    cancel_hotel,
    cancelled,
    flags,
    items,
    looper,
    notify,
    recall,
    release,
    revisited,
    saga,
    seater,
    ship,
    shipper,
    stepper,
    trip,
    watch,
)

# Ships, and once the flag is 2 first waits for a signal: a pending run that stops before the shipment.
waiter = Workflow("waiter")


@waiter.run
async def waiter_body(ctx: Ctx, inp: dict) -> str:
    ctx.keep_open(timedelta(days=1))
    if ctx.get(flags, inp["order"]).n == 2:
        await ctx.signal("go")
    await ctx.act(ship, Ship(order=inp["order"]))
    return "shipped"


@pytest.fixture(scope="module", params=["materialize", "ddir"])
def sim(request: pytest.FixtureRequest) -> Iterator[Any]:
    if request.param == "ddir":
        if server_binary() is None:
            pytest.skip("set $MZ_AGENTS_DDIR_SERVER to a ddir_server binary")
        from mz_agents.ddir.testing import DdirSimulation as make
    else:
        request.getfixturevalue("mz")
        from mz_agents.testing import Simulation as make
    with make(
        saga,
        shipper,
        watch,
        stepper,
        looper,
        seater,
        trip,
        waiter,
        fx.wf,
        actions=[
            book_flight,
            book_hotel,
            book_car,
            cancel_flight,
            cancel_hotel,
            ship,
            recall,
            notify,
            assign,
            release,
            fx.payout,
        ],
        views=[flags, items, fx.health],
        time_scale=1800,
    ) as s:
        s.action(book_flight).runs(lambda b, key: f"FL-{b.trip}")
        s.action(book_hotel).runs(lambda b, key: f"HO-{b.trip}")
        s.action(book_car).fails()
        s.action(cancel_flight).runs(lambda c, key: cancelled.append(f"flight {c.ref}"))
        s.action(cancel_hotel).runs(lambda c, key: cancelled.append(f"hotel {c.ref}"))
        yield s


def deciding(sim: Any, workflow: str, case_id: str) -> object:
    """The output of the case's newest done run: what it currently decides, sealed or not."""
    if hasattr(sim, "_query"):
        rows = sim._query(
            "SELECT output FROM latest WHERE workflow = %s AND case_id = %s AND status = 'done'", [workflow, case_id]
        )
        return rows[0][0] if rows else None
    run = sim.runtime.store.newest(workflow, case_id)
    return run.output if run is not None and run.status == "done" else None


def effect_states(sim: Any, action: str) -> list[str]:
    """The newest state of every effect of `action` past the gate."""
    if hasattr(sim, "_query"):
        return sorted(r[0] for r in sim._query("SELECT state FROM effect_state WHERE action = %s", [action]))
    return sorted(rows[-1]["state"] for rows in sim.runtime.store.outbox.values() if rows[-1]["action"] == action)


def ships(sim: Any, order: str) -> list[str]:
    return [key for args, key, ok in sim.action(ship).log if ok and args.order == order]


def recalls(sim: Any, order: str) -> list[str]:
    return [key for args, key, ok in sim.action(recall).log if ok and args.order == order]


def test_saga_undo(sim: Any) -> None:
    del cancelled[:]
    assert sim.start(saga, "t1", {"trip": "t1"}).result(WAIT).output == "unwound"
    sim.settle()
    assert cancelled == ["hotel HO-t1", "flight FL-t1"]  # Newest first, the step's booking included.
    assert effect_states(sim, "undo.book_flight") == ["compensated"]
    assert effect_states(sim, "undo.book_hotel") == ["compensated"]


def test_each_target_gets_its_own_undo(sim: Any) -> None:
    sim.table(flags).insert({"id": "o1", "n": 1})
    sim.start(shipper, "o1", {"order": "o1"})
    for n in (2, 1, 2):  # ship, recall, re-ship, recall
        sim.settle()
        sim.table(flags).update("o1", n=n)
    sim.settle()
    assert len(ships(sim, "o1")) == 2 and len(set(recalls(sim, "o1"))) == 2


def test_s2_reversal_without_handler(sim: Any) -> None:
    """A completed run that omits a confirmed effect whose action declares an undo gets it undone. The
    note, whose action has no undo, goes to the revisit handler."""
    del revisited[:]
    sim.table(flags).insert({"id": "w1", "n": 1})
    sim.start(watch, "w1", {"order": "w1"})
    sim.settle()
    assert deciding(sim, "watch", "w1") == "shipped" and len(ships(sim, "w1")) == 1
    sim.table(flags).update("w1", n=2)
    sim.settle()
    assert deciding(sim, "watch", "w1") == "held"
    assert len(recalls(sim, "w1")) == 1 and len(ships(sim, "w1")) == 1
    assert revisited == ["undo.notify w1"]
    sim.table(flags).update("w1", n=1)  # The body declares the shipment again.
    sim.settle()
    assert deciding(sim, "watch", "w1") == "shipped" and len(set(ships(sim, "w1"))) == 2


def test_a_pending_run_withdraws_nothing(sim: Any) -> None:
    """While the newest run waits, every run since the newest done one still owns the case, so an effect
    the done run declared is not orphaned, though the waiting run has not reached it."""
    sim.table(flags).insert({"id": "p1", "n": 1})
    sim.start(waiter, "p1", {"order": "p1"})
    sim.settle()
    assert deciding(sim, "waiter", "p1") == "shipped" and len(ships(sim, "p1")) == 1
    sim.table(flags).update("p1", n=2)
    sim.settle()
    assert recalls(sim, "p1") == []


def test_reached_again_after_undo_runs_the_step_fresh(sim: Any) -> None:
    sim.table(flags).insert({"id": "s1", "n": 1})
    sim.start(stepper, "s1", {"order": "s1"})
    sim.settle()
    assert deciding(sim, "stepper", "s1") == "sent s1" and len(ships(sim, "s1")) == 1
    sim.table(flags).update("s1", n=0)
    sim.settle()
    assert deciding(sim, "stepper", "s1") == "idle" and len(recalls(sim, "s1")) == 1
    sim.table(flags).update("s1", n=1)
    sim.settle()
    assert deciding(sim, "stepper", "s1") == "sent s1"
    first, second = ships(sim, "s1")
    assert first != second  # A new effect, so a new idempotency key.
    assert [a.text for a in sim.action(notify).calls() if a.order == "s1"] == ["sent"]


def test_each_shrink_undoes(sim: Any) -> None:
    sim.table(items).insert({"id": "l1", "names": ["a1", "b1", "c1"]})
    sim.start(looper, "l1", {"list": "l1"})
    sim.settle()
    assert deciding(sim, "looper", "l1") == 3
    sim.table(items).update("l1", names=["a1", "b1"])
    sim.settle()
    assert deciding(sim, "looper", "l1") == 2
    assert [len(recalls(sim, o)) for o in ("a1", "b1", "c1")] == [0, 0, 1]
    sim.table(items).update("l1", names=["a1", "b1", "c1"])
    sim.settle()
    assert deciding(sim, "looper", "l1") == 3
    assert [len(ships(sim, o)) for o in ("a1", "b1", "c1")] == [1, 1, 2]


def test_first_winner_undone_hands_the_key_to_the_next(sim: Any) -> None:
    sim.table(flags).insert({"id": "p1", "n": 1})
    sim.table(flags).insert({"id": "p2", "n": 1})
    sim.start(seater, "p1", {"seat": "12A"})
    sim.settle()
    sim.start(seater, "p2", {"seat": "12A"})
    sim.settle()
    assert [a.who for a in sim.action(assign).applied() if a.seat == "12A"] == ["p1"]
    sim.table(flags).update("p1", n=0)
    sim.settle()
    assert [a.who for a in sim.action(release).applied() if a.seat == "12A"] == ["p1"]
    assert [a.who for a in sim.action(assign).applied() if a.seat == "12A"] == ["p1", "p2"]


def test_cancel_undoes_a_kept_open_case(sim: Any) -> None:
    sim.table(flags).insert({"id": "k1", "n": 1})
    h = sim.start(watch, "k1", {"order": "k1"})
    sim.settle()
    assert len(ships(sim, "k1")) == 1
    h.cancel()
    sim.settle()
    assert len(recalls(sim, "k1")) == 1
    sim.start(watch, "k1", {"order": "k1"})  # A cancelled case stays cancelled.
    sim.settle()
    assert len(ships(sim, "k1")) == 1


def test_cancel_unwinds_a_sealed_case_newest_first(sim: Any) -> None:
    assert sim.start(trip, "t9", {"trip": "t9"}).result(WAIT).output == "FL-t9 HO-t9"
    del cancelled[:]
    sim.cancel(trip, "t9")
    sim.settle()
    assert cancelled == ["hotel HO-t9", "flight FL-t9"]
    assert sim.result(trip, "t9").output == "FL-t9 HO-t9"  # The seal keeps the result it had.


def test_hold_while(sim: Any) -> None:
    def start(case: str, amount: int) -> None:
        sim.cases(fx.wf).insert({"id": case, "mode": "payout", "amount": amount})

    def calls(case: str) -> list[str]:
        return [k for args, k, _ in sim.action(fx.payout).log if args.id == case]

    start("po-1", 500)
    sim.advance(timedelta(hours=1))
    assert sim.action(fx.payout).calls() == []  # No health row: the hold fails closed.
    sim.table(fx.health).insert({"provider": "bank", "healthy": True})
    sim.settle()
    assert sim.result(fx.wf, "po-1").output == "confirmed" and len(calls("po-1")) == 1
    start("po-2", 10)
    sim.settle()
    sim.table(fx.health).update("bank", healthy=False)
    sim.advance(timedelta(hours=1))
    assert calls("po-2") == []
    sim.table(fx.health).update("bank", healthy=True)
    sim.settle()
    assert len(calls("po-2")) == 1
