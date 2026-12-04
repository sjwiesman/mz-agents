"""Undo through the real engine and runtime: `undo=` on an action, `ctx.undo()`
in a body, the automatic undo of effects a case stops maintaining, and operator
stop."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import Ctx, EffectFailedError, EffectUndoneError, Workflow, action, view
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

WAIT = timedelta(seconds=60)


class Booking(BaseModel):
    trip: str


class Cancel(BaseModel):
    trip: str
    ref: str


class Ship(BaseModel):
    order: str


class Flag(BaseModel):
    n: int


flags = view("undo.flags", key="id", row=Flag)
cancelled: list[str] = []


@action("undo.cancel_flight", key=("trip",))
async def cancel_flight(args: Cancel, idempotency_key: str) -> None: ...


@action("undo.cancel_hotel", key=("trip",))
async def cancel_hotel(args: Cancel, idempotency_key: str) -> None: ...


@action("undo.book_flight", key=("trip",), undo=cancel_flight, undo_args=lambda b, ref: Cancel(trip=b.trip, ref=ref))
async def book_flight(args: Booking, idempotency_key: str) -> str:
    raise NotImplementedError


@action("undo.book_hotel", key=("trip",), undo=cancel_hotel, undo_args=lambda b, ref: Cancel(trip=b.trip, ref=ref))
async def book_hotel(args: Booking, idempotency_key: str) -> str:
    raise NotImplementedError


@action("undo.book_car", key=("trip",))
async def book_car(args: Booking, idempotency_key: str) -> str:
    raise NotImplementedError


@action("undo.recall", key=("order",))
async def recall(args: Ship, idempotency_key: str) -> None: ...


@action("undo.ship", key=("order",), undo=recall)
async def ship(args: Ship, idempotency_key: str) -> None: ...


# The flight and hotel are maintained, and the car, which has no undo, is
# committed.
saga = Workflow("saga")


@saga.run
async def saga_body(ctx: Ctx, inp: dict) -> str:
    trip = inp["trip"]
    try:
        flight = await ctx.maintain(book_flight, Booking(trip=trip))
        hotel = await ctx.maintain(book_hotel, Booking(trip=trip))
        car = await ctx.commit(book_car, Booking(trip=trip))
    except EffectFailedError:
        await ctx.undo()
        return ctx.end("unwound")
    ctx.commit(book_flight, Booking(trip=trip))  # Booked: the flight and the hotel stay.
    ctx.commit(book_hotel, Booking(trip=trip))
    return ctx.end(f"{flight} {hotel} {car}")


# Ships while the flag is 1, and undoes the shipment while it is 2.
shipper = Workflow("shipper")


@shipper.run
async def shipper_body(ctx: Ctx, inp: dict) -> str:
    if ctx.rows(flags)[inp["order"]].n == 1:
        try:
            await ctx.maintain(ship, Ship(order=inp["order"]))
        except EffectUndoneError as e:
            await ctx.maintain(ship, Ship(order=inp["order"]), reissue=e)
        return "shipped"
    await ctx.undo()
    return "recalled"


class Note(BaseModel):
    order: str
    text: str


class Items(BaseModel):
    names: list[str]


class Seat(BaseModel):
    seat: str
    who: str


items = view("undo.items", key="id", row=Items)


@action("undo.notify", key=("order", "text"))
async def notify(args: Note, idempotency_key: str) -> None: ...


@action("undo.release", key=("seat", "who"))
async def release(args: Seat, idempotency_key: str) -> None: ...


@action("undo.assign", key=("seat",), on_conflict="first", undo=release)
async def assign(args: Seat, idempotency_key: str) -> None: ...


# S2's shape: maintains a shipment while the flag is 1, and returns "held" once
# it is 2. The note, whose action has no undo, is committed.
watch = Workflow("watch")


@watch.run
async def watch_body(ctx: Ctx, inp: dict) -> str:
    order = inp["order"]
    if ctx.rows(flags)[order].n == 2:
        return "held"
    ctx.commit(notify, Note(order=order, text="shipping"))
    try:
        await ctx.maintain(ship, Ship(order=order))
    except EffectUndoneError:
        return "recalled"
    return "shipped"


# Ships one order per item.
looper = Workflow("looper")


@looper.run
async def looper_body(ctx: Ctx, inp: dict) -> int:
    loop = ctx.each("ship", ctx.rows(items)[inp["list"]].names, init=0)
    async for it in loop:
        await ctx.maintain(ship, Ship(order=it.item))
        it.state += 1
    return loop.state


# Assigns a seat while the flag is 1. The first version declared wins the seat.
seater = Workflow("seater")


@seater.run
async def seater_body(ctx: Ctx, inp: dict) -> str:
    if ctx.rows(flags)[ctx.key].n != 1:
        return "gave up"
    ctx.maintain(assign, Seat(seat=inp["seat"], who=ctx.key))
    return "asked"


# Flag 1: a shipment a step approved. Flag 2: a shipment of another order. The
# property test's workflow.
asker = Workflow("asker")


@asker.step
async def approve(ctx: Ctx, order: str) -> bool:
    d = await ctx.approval("go", show={"order": order}, material=("order",))
    return d.outcome == "approved"


@asker.run
async def asker_body(ctx: Ctx, inp: dict) -> str:
    n = ctx.rows(flags)[ctx.key].n
    if n == 1:
        if not await ctx.step(approve, f"{ctx.key}-a"):
            return "declined"
        await ctx.maintain(ship, Ship(order=f"{ctx.key}-a"))
        return "shipped"
    if n == 2:
        await ctx.maintain(ship, Ship(order=f"{ctx.key}-b"))
        return "shipped b"
    return "off"


# A body that books in order and never fails, for stops. It ends when its input
# says so, and stays live otherwise.
trip = Workflow("trip")


@trip.run
async def trip_body(ctx: Ctx, inp: dict) -> str:
    flight = await ctx.maintain(book_flight, Booking(trip=inp["trip"]))
    hotel = await ctx.maintain(book_hotel, Booking(trip=inp["trip"]))
    if inp.get("end"):  # Ending keeps nothing by itself: what stays is committed first.
        ctx.commit(book_flight, Booking(trip=inp["trip"]))
        ctx.commit(book_hotel, Booking(trip=inp["trip"]))
        return ctx.end(f"{flight} {hotel}")
    return f"{flight} {hotel}"


class Hold(BaseModel):
    trip: str


@action("undo.unhold", key=("trip",))
async def unhold(args: Hold, idempotency_key: str) -> None: ...


@action("undo.hold", key=("trip",), undo=unhold)
async def hold(args: Hold, idempotency_key: str) -> None: ...


@action("undo.charge", key=("trip",))
async def charge(args: Hold, idempotency_key: str) -> None: ...


HOLDING = threading.Event()  # Set to let a held `undo.hold` call return.
HELD = threading.Event()  # Set once a held `undo.hold` call has started.


async def slow_hold(args: Hold, idempotency_key: str) -> None:
    HELD.set()
    while not HOLDING.is_set():
        await asyncio.sleep(0.02)


# The reviewer's saga: the hold is not awaited, the charge fails, and `ctx.undo()` must not finish
# while the hold is still on its way.
unawaited = Workflow("unawaited")


@unawaited.run
async def unawaited_body(ctx: Ctx, inp: dict) -> str:
    ctx.maintain(hold, Hold(trip=inp["trip"]))
    try:
        await ctx.commit(charge, Hold(trip=inp["trip"]))
    except EffectFailedError:
        await ctx.undo()
        return ctx.end("unwound")
    ctx.commit(hold, Hold(trip=inp["trip"]))  # Charged: the hold stays.
    return ctx.end("charged")


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        saga,
        shipper,
        watch,
        looper,
        seater,
        trip,
        asker,
        unawaited,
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
            hold,
            unhold,
            charge,
        ],
        views=[flags, items],
        time_scale=1800,
    ) as s:
        s.action(book_flight).runs(lambda b, key: f"FL-{b.trip}")
        s.action(book_hotel).runs(lambda b, key: f"HO-{b.trip}")
        s.action(book_car).fails()
        s.action(cancel_flight).runs(lambda c, key: cancelled.append(f"flight {c.ref}"))
        s.action(cancel_hotel).runs(lambda c, key: cancelled.append(f"hotel {c.ref}"))
        s.action(charge).fails()
        yield s


def wait_until(check: Any, what: str, timeout: float = 60) -> Any:
    deadline = time.monotonic() + timeout
    while not (value := check()):
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.05)
    return value


def test_undo_waits_for_an_effect_in_flight(sim: Simulation) -> None:
    """The hold is `attempting` when the charge fails: `ctx.undo()` waits until it is confirmed, and
    then undoes it."""
    HOLDING.clear()
    sim.action(hold).runs(slow_hold)
    sim.start(unawaited, "u1", {"trip": "u1"})
    try:
        wait_until(lambda: HELD.is_set() and sim.action(charge).calls(), "the hold and the charge")
        desc = wait_until(
            lambda: (
                (d := sim.describe(unawaited, "u1")).status == "waiting"
                and any("ctx.undo" in n for n in d.notes.values())
                and d
            ),
            "the saga to wait in ctx.undo()",
        )
        assert any("in flight" in n for n in desc.notes.values()), desc.notes
        assert sim.result(unawaited, "u1") is None and sim.action(unhold).calls() == []
    finally:
        HOLDING.set()
    assert sim.case(unawaited, "u1").result(WAIT).output == "unwound"
    sim.settle()
    assert [h.trip for h in sim.action(unhold).applied()] == ["u1"]
    assert dict(sim._query("SELECT action, state FROM effect_state WHERE args ->> 'trip' = 'u1'")) == {
        "undo.hold": "compensated",
        "undo.unhold": "confirmed",
        "undo.charge": "failed",
    }


def test_undo_waits_for_an_unknown_effect(sim: Simulation) -> None:
    """The hold ends `unknown`: it may have been placed, so `ctx.undo()` does not report the saga
    unwound. It waits, and undoes nothing."""
    sim.action(hold).unknown()
    sim.start(unawaited, "u2", {"trip": "u2"})
    sim.settle()
    desc = sim.describe(unawaited, "u2")
    assert desc.status == "waiting" and any("unknown" in n for n in desc.notes.values()), desc.notes
    assert sim.result(unawaited, "u2") is None and [h for h in sim.action(unhold).calls() if h.trip == "u2"] == []


def test_saga_undo(sim: Simulation) -> None:
    assert sim.start(saga, "t1", {"trip": "t1"}).result(WAIT).output == "unwound"
    sim.settle()
    assert cancelled == ["hotel HO-t1", "flight FL-t1"]  # Newest first.
    assert len(sim.action(cancel_flight).calls()) == 1 and len(sim.action(cancel_hotel).calls()) == 1
    states = dict(sim._query("SELECT action, state FROM effect_state WHERE action LIKE 'undo.book_%%'"))
    assert states == {"undo.book_flight": "compensated", "undo.book_hotel": "compensated", "undo.book_car": "failed"}


def test_each_target_gets_its_own_undo(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "o1", "n": 1})
    sim.start(shipper, "o1", {"order": "o1"})
    for n in (2, 1, 2):  # ship, recall, re-ship, recall
        sim.settle()
        sim.table(flags).update("o1", n=n)
    sim.settle()
    shipped = sim.action(ship).applied()
    recalls = [key for _, key, ok in sim.action(recall).log if ok]
    assert len(shipped) == 2 and len(set(recalls)) == 2
    assert sim._query("SELECT count(*) FROM effect_state WHERE action = 'undo.ship' AND state = 'compensated'") == [
        (2,)
    ]


def ships(sim: Simulation, order: str) -> list[str]:
    """The idempotency keys of the shipments of `order` that went through."""
    return [key for args, key, ok in sim.action(ship).log if ok and args.order == order]


def recalls(sim: Simulation, order: str) -> list[str]:
    return [key for args, key, ok in sim.action(recall).log if ok and args.order == order]


def deciding(sim: Simulation, workflow: str, case_id: str) -> object:
    rows = sim._query(
        "SELECT output FROM latest WHERE workflow = %s AND case_id = %s AND status = 'done'", [workflow, case_id]
    )
    return rows[0][0] if rows else None


def undo_cases(sim: Simulation) -> list[tuple[str, str]]:
    return sim._query("SELECT workflow, case_id FROM cases WHERE workflow LIKE 'undo:%%' ORDER BY 1, 2")


def test_s2_reversal_without_handler(sim: Simulation) -> None:
    """A completed run that stops maintaining a confirmed effect gets it undone.
    The committed note is a fact: it is no orphan and nothing undoes it.
    Maintaining the shipment again does it again."""
    sim.table(flags).insert({"id": "w1", "n": 1})
    sim.start(watch, "w1", {"order": "w1"})
    sim.settle()
    assert deciding(sim, "watch", "w1") == "shipped" and len(ships(sim, "w1")) == 1

    sim.table(flags).update("w1", n=2)
    sim.settle()
    assert deciding(sim, "watch", "w1") == "held"
    assert len(recalls(sim, "w1")) == 1 and len(ships(sim, "w1")) == 1
    assert sim._query("SELECT action FROM orphans WHERE args ->> 'order' = 'w1'") == []
    assert undo_cases(sim) == []  # The undo case ends once its effect is compensated.

    sim.table(flags).update("w1", n=1)  # Cleared after the recall: the body declares the shipment again.
    sim.settle()
    assert deciding(sim, "watch", "w1") == "shipped" and len(set(ships(sim, "w1"))) == 2


def test_each_shrink_undoes(sim: Simulation) -> None:
    """A completed run whose items drop an iteration undoes its effects. The
    iteration reached again runs afresh."""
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


def test_first_winner_undone_hands_the_key_to_the_next(sim: Simulation) -> None:
    """With on_conflict "first", a winner that is later orphaned and undone
    frees the key, and the next version declared, still wanted, takes it."""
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
    assert sim._query("SELECT state FROM effect_state WHERE action = 'undo.assign' AND args ->> 'who' = 'p2'") == [
        ("confirmed",)
    ]


def test_stop_undoes_a_live_case(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "k1", "n": 1})
    h = sim.start(watch, "k1", {"order": "k1"})
    sim.settle()
    assert len(ships(sim, "k1")) == 1
    h.stop()
    sim.settle()
    assert len(recalls(sim, "k1")) == 1
    assert sim._query("SELECT 1 FROM cases WHERE workflow = 'watch' AND case_id = 'k1'") == []
    sim.start(watch, "k1", {"order": "k1"})  # A stopped case stays stopped.
    sim.settle()
    assert len(ships(sim, "k1")) == 1


def test_stop_unwinds_a_live_case_newest_first(sim: Simulation) -> None:
    sim.start(trip, "t9", {"trip": "t9"})
    sim.settle()
    assert sim.outcome(trip, "t9") == "FL-t9 HO-t9"
    del cancelled[:]
    sim.stop(trip, "t9")
    sim.settle()
    assert cancelled == ["hotel HO-t9", "flight FL-t9"]
    assert sim.result(trip, "t9") is None  # Only ctx.end gives a case a result.


def test_stop_leaves_an_ended_case(sim: Simulation) -> None:
    """A case that committed what it maintained and ended with ctx.end: a stop undoes nothing."""
    assert sim.start(trip, "t8", {"trip": "t8", "end": True}).result(WAIT).output == "FL-t8 HO-t8"
    del cancelled[:]
    sim.stop(trip, "t8")
    sim.settle()
    assert cancelled == []
    res = sim.result(trip, "t8")
    assert res is not None and res.output == "FL-t8 HO-t8"  # The seal keeps the result it had.


def test_suspended_run_holds_its_omitted_effect_until_it_returns(sim: Simulation) -> None:
    """A run that changed its mind and is suspended, here on an approval, holds
    the confirmed effect it omits: no undo until the body returns. Answering
    the approval lets it return, and the omitted shipment is undone."""
    sim.table(flags).insert({"id": "q1", "n": 0})
    sim.start(asker, "q1")
    sim.settle()
    sim.restart()
    for n in (1, 2, 1):
        sim.table(flags).update("q1", n=n)
        sim.settle()
    sim.restart()
    sim.settle()
    sim.restart()
    sim.settle()
    assert len(ships(sim, "q1-b")) == 1 and recalls(sim, "q1-b") == []
    assert sim._query("SELECT status FROM latest WHERE workflow = 'asker' AND case_id = 'q1'") == [("pending",)]
    assert sim._query("SELECT held FROM owned WHERE kind = 'effect' AND workflow = 'asker' AND case_id = 'q1'") == [
        (True,)
    ]

    (ask,) = [a for a in sim.approvals() if a.case_id.startswith("q1/")]
    sim.respond(ask, "rejected")
    sim.settle()
    assert deciding(sim, "asker", "q1") == "declined" and len(recalls(sim, "q1-b")) == 1
