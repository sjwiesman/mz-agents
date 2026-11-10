"""Declared undo through the real engine and runtime: `undo=` on an action and
`ctx.undo()` in a body."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Ctx, EffectFailedError, EffectUndoneError, Workflow, action, view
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


@action("undo.book_flight", key=("trip",), undo=cancel_flight,
        undo_args=lambda b, ref: Cancel(trip=b.trip, ref=ref))
async def book_flight(args: Booking, idempotency_key: str) -> str: ...


@action("undo.book_hotel", key=("trip",), undo=cancel_hotel,
        undo_args=lambda b, ref: Cancel(trip=b.trip, ref=ref))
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


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(saga, shipper, actions=[book_flight, book_hotel, book_car, cancel_flight, cancel_hotel, ship,
                                            recall],
                    views=[flags], time_scale=1800) as s:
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
    assert states == {"undo.book_flight": "compensated", "undo.book_hotel": "compensated",
                      "undo.book_car": "failed"}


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
    assert sim._query("SELECT count(*) FROM effect_state WHERE action = 'undo.ship' AND state = 'compensated'") \
        == [(2,)]
