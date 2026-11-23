"""Undo through the real engine and runtime: `undo=` on an action, `ctx.undo()`
in a body, the automatic undo of orphans, and operator cancel."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Ctx, EffectFailedError, EffectUndoneError, Revisit, Workflow, action, view
from mz_agents.sdk._scopes import step_scope
from mz_agents.testing import Simulation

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
async def book_flight(args: Booking, idempotency_key: str) -> str: ...


@action("undo.book_hotel", key=("trip",), undo=cancel_hotel, undo_args=lambda b, ref: Cancel(trip=b.trip, ref=ref))
async def book_hotel(args: Booking, idempotency_key: str) -> str: ...


@action("undo.book_car", key=("trip",))
async def book_car(args: Booking, idempotency_key: str) -> str: ...


@action("undo.recall", key=("order",))
async def recall(args: Ship, idempotency_key: str) -> None: ...


@action("undo.ship", key=("order",), undo=recall)
async def ship(args: Ship, idempotency_key: str) -> None: ...


# The flight is booked in a step, the hotel and car in the body.
saga = Workflow("saga")


@saga.step
async def fly(ctx: Ctx, trip: str) -> str:
    return await ctx.act(book_flight, Booking(trip=trip))


@saga.run
async def saga_body(ctx: Ctx, inp: dict) -> str:
    trip = inp["trip"]
    try:
        flight = await ctx.step(fly, trip)
        hotel = await ctx.act(book_hotel, Booking(trip=trip))
        car = await ctx.act(book_car, Booking(trip=trip))
    except EffectFailedError:
        await ctx.undo()
        return "unwound"
    return f"{flight} {hotel} {car}"


# Ships while the flag is 1, and undoes the shipment while it is 2.
shipper = Workflow("shipper")


@shipper.run
async def shipper_body(ctx: Ctx, inp: dict) -> str:
    ctx.keep_open(timedelta(days=1))
    if ctx.get(flags, inp["order"]).n == 1:
        try:
            await ctx.act(ship, Ship(order=inp["order"]))
        except EffectUndoneError as e:
            await ctx.act(ship, Ship(order=inp["order"]), reissue=e)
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


# S2's shape with no handler: ships while the flag is 1, and returns "held"
# once it is 2. The shipment declares its undo, the note does not.
watch = Workflow("watch")
revisited: list[str] = []


@watch.run
async def watch_body(ctx: Ctx, inp: dict) -> str:
    ctx.keep_open(timedelta(days=1))
    order = inp["order"]
    if ctx.get(flags, order).n == 2:
        return "held"
    ctx.act(notify, Note(order=order, text="shipping"))
    try:
        await ctx.act(ship, Ship(order=order))
    except EffectUndoneError:
        return "recalled"
    return "shipped"


@watch.revisit
async def watch_revisit(ctx: Ctx, change: Revisit) -> None:
    revisited.extend(f"{e.action} {e.args.order}" for e in change.effects)


# Ships and notifies in a step while the flag is 1.
stepper = Workflow("stepper")


@stepper.step
async def send(ctx: Ctx, order: str) -> str:
    ctx.act(notify, Note(order=order, text="sent"))
    await ctx.act(ship, Ship(order=order))
    return f"sent {order}"


@stepper.run
async def stepper_body(ctx: Ctx, inp: dict) -> str:
    ctx.keep_open(timedelta(days=1))
    if ctx.get(flags, inp["order"]).n != 1:
        return "idle"
    return await ctx.step(send, inp["order"])


# Ships one order per item.
looper = Workflow("looper")


@looper.run
async def looper_body(ctx: Ctx, inp: dict) -> int:
    ctx.keep_open(timedelta(days=1))
    loop = ctx.each("ship", ctx.get(items, inp["list"]).names, init=0)
    async for it in loop:
        await ctx.act(ship, Ship(order=it.item))
        it.state += 1
    return loop.state


# Assigns a seat while the flag is 1. The first version declared wins the seat.
seater = Workflow("seater")


@seater.run
async def seater_body(ctx: Ctx, inp: dict) -> str:
    ctx.keep_open(timedelta(days=1))
    if ctx.get(flags, ctx.key).n != 1:
        return "gave up"
    ctx.act(assign, Seat(seat=inp["seat"], who=ctx.key))
    return "asked"


# Flag 1: a shipment in a step, after an approval. Flag 2: a shipment of
# another order in the body. The property test's workflow.
asker = Workflow("asker")


@asker.step
async def approved_ship(ctx: Ctx, order: str) -> str:
    d = await ctx.approval("go", show={"order": order}, material=("order",))
    if d.outcome != "approved":
        return "declined"
    await ctx.act(ship, Ship(order=order))
    return "shipped"


@asker.run
async def asker_body(ctx: Ctx, inp: dict) -> str:
    ctx.keep_open(timedelta(days=1))
    n = ctx.get(flags, ctx.key).n
    if n == 1:
        return await ctx.step(approved_ship, f"{ctx.key}-a")
    if n == 2:
        await ctx.act(ship, Ship(order=f"{ctx.key}-b"))
        return "shipped b"
    return "off"


# A body that books in order and never fails, for cancels.
trip = Workflow("trip")


@trip.run
async def trip_body(ctx: Ctx, inp: dict) -> str:
    flight = await ctx.act(book_flight, Booking(trip=inp["trip"]))
    hotel = await ctx.act(book_hotel, Booking(trip=inp["trip"]))
    return f"{flight} {hotel}"


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        saga,
        shipper,
        watch,
        stepper,
        looper,
        seater,
        trip,
        asker,
        actions=[book_flight, book_hotel, book_car, cancel_flight, cancel_hotel, ship, recall, notify, assign, release],
        views=[flags, items],
        time_scale=1800,
    ) as s:
        s.action(book_flight).runs(lambda b, key: f"FL-{b.trip}")
        s.action(book_hotel).runs(lambda b, key: f"HO-{b.trip}")
        s.action(book_car).fails()
        s.action(cancel_flight).runs(lambda c, key: cancelled.append(f"flight {c.ref}"))
        s.action(cancel_hotel).runs(lambda c, key: cancelled.append(f"hotel {c.ref}"))
        yield s


def test_saga_undo(sim: Simulation) -> None:
    assert sim.start(saga, "t1", {"trip": "t1"}).result(WAIT).output == "unwound"
    sim.settle()
    assert cancelled == ["hotel HO-t1", "flight FL-t1"]  # Newest first, the step's booking included.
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
    """A completed run that omits a confirmed effect whose action declares an
    undo gets it undone, with no handler code. The note, whose action has no
    undo, stays an orphan and goes to the revisit handler."""
    sim.table(flags).insert({"id": "w1", "n": 1})
    sim.start(watch, "w1", {"order": "w1"})
    sim.settle()
    assert deciding(sim, "watch", "w1") == "shipped" and len(ships(sim, "w1")) == 1

    sim.table(flags).update("w1", n=2)
    sim.settle()
    assert deciding(sim, "watch", "w1") == "held"
    assert len(recalls(sim, "w1")) == 1 and len(ships(sim, "w1")) == 1
    assert sim._query("SELECT action FROM orphans WHERE args ->> 'order' = 'w1'") == [("undo.notify",)]
    assert revisited == ["undo.notify w1"]
    assert undo_cases(sim) == []  # The undo case ends once its effect is compensated.

    sim.table(flags).update("w1", n=1)  # Cleared after the recall: the body declares the shipment again.
    sim.settle()
    assert deciding(sim, "watch", "w1") == "shipped" and len(set(ships(sim, "w1"))) == 2


def test_reached_again_after_undo_runs_the_step_fresh(sim: Simulation) -> None:
    """A step that is unreached and undone is voided: reaching it again runs it
    afresh, which ships again under a new issue. The note, never undone, keeps
    its identity and is not sent again."""
    sim.table(flags).insert({"id": "s1", "n": 1})
    sim.start(stepper, "s1", {"order": "s1"})
    sim.settle()
    assert deciding(sim, "stepper", "s1") == "sent s1" and len(ships(sim, "s1")) == 1

    sim.table(flags).update("s1", n=0)
    sim.settle()
    assert deciding(sim, "stepper", "s1") == "idle" and len(recalls(sim, "s1")) == 1
    assert sim._query("SELECT scope FROM voided WHERE workflow = 'stepper' AND case_id = 's1'") == [
        (step_scope(send, ["s1"]),)
    ]

    sim.table(flags).update("s1", n=1)
    sim.settle()
    assert deciding(sim, "stepper", "s1") == "sent s1"
    first, second = ships(sim, "s1")
    assert first != second  # A new effect, so a new idempotency key.
    assert [a.text for a in sim.action(notify).calls() if a.order == "s1"] == ["sent"]
    assert sim._query("SELECT scope FROM reached WHERE workflow = 'stepper' AND case_id = 's1'") == [
        (step_scope(send, ["s1"], generation=1),)
    ]
    assert sim._query("SELECT state FROM orphans WHERE args ->> 'order' = 's1'") == []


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


def test_cancel_undoes_a_kept_open_case(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "k1", "n": 1})
    h = sim.start(watch, "k1", {"order": "k1"})
    sim.settle()
    assert len(ships(sim, "k1")) == 1
    h.cancel()
    sim.settle()
    assert len(recalls(sim, "k1")) == 1
    assert sim._query("SELECT 1 FROM cases WHERE workflow = 'watch' AND case_id = 'k1'") == []
    sim.start(watch, "k1", {"order": "k1"})  # A cancelled case stays cancelled.
    sim.settle()
    assert len(ships(sim, "k1")) == 1


def test_cancel_unwinds_a_sealed_case_newest_first(sim: Simulation) -> None:
    assert sim.start(trip, "t9", {"trip": "t9"}).result(WAIT).output == "FL-t9 HO-t9"
    del cancelled[:]
    sim.cancel(trip, "t9")
    sim.settle()
    assert cancelled == ["hotel HO-t9", "flight FL-t9"]
    assert sim.result(trip, "t9").output == "FL-t9 HO-t9"  # The seal keeps the result it had.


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
