"""A trade and a dock booking share one DDIR admission program."""

import asyncio
from typing import Self

from pydantic import BaseModel, Field

from mz_workflows import App

from .api import Ctx, Execution, Interval, Phase, Receipt, Request, Wait, workflow
from .runtime import experiment


class Limit(BaseModel):
    ceiling: int
    price: int


app = App("grants")
limits = app.view("limits", "lane", Limit)
room = app.resource(over=limits, limit="ceiling", price="price")


class Trade(Request):
    symbol: str
    shares: int = Field(gt=0)
    buy: bool = True
    price: int | None = None

    @property
    def debit_side(self):
        return self.symbol + ("/buy" if self.buy else "/sell")

    @property
    def credit_side(self):
        return self.symbol + ("/sell" if self.buy else "/buy")

    def freeze(self, prices: dict[str, int]) -> Self:
        return self.model_copy(update={"price": prices[self.debit_side]})

    def receipt(self, status: str):
        return Receipt(id=self.id, status=status, price=self.price)


def exposure(trade: Trade):
    return room.consume(trade.shares, key=trade.debit_side), room.credit(trade.shares, key=trade.credit_side)


async def execute_trade(trade: Trade) -> Execution:
    """The scripted venue refuses order 1 and fills the rest at the frozen price."""
    assert trade.price is not None
    return Execution(id=trade.id, rejected=trade.id == 1)


@workflow(over=Trade, admission=exposure, commit=(execute_trade,))
async def book(ctx: Ctx, trade: Trade):
    reservation = await ctx.admit(
        room.consume(trade.shares, key=trade.debit_side),
        room.credit(trade.shares, key=trade.credit_side),
        wait=Wait(until=trade.valid_until),
    )
    if reservation.expired:
        return ctx.finalize(trade.receipt("expired"))
    execution = await ctx.commit(execute_trade, reservation.request)
    if execution.rejected:
        return ctx.finalize(trade.receipt("rejected"))
    return ctx.finalize(trade.receipt("booked"), requires=reservation)


class Load(Request):
    dock: str
    start: int
    end: int
    pallets: int = Field(gt=0)


def loading(load: Load):
    return Interval(load.dock, load.start, load.end), room.consume(load.pallets, key="pallets")


@workflow(over=Load, admission=loading)
async def schedule(ctx: Ctx, load: Load):
    reservation = await ctx.admit(*loading(load), wait=Wait(until=load.valid_until))
    if reservation.expired:
        return ctx.finalize(Receipt(id=load.id, status="expired"))
    return ctx.finalize(Receipt(id=load.id, status="booked"), requires=reservation)


async def main():
    trades = [Trade(id=i, priority=i, symbol="ABC", shares=n, valid_until=20) for i, n in [(1, 70), (2, 40)]]
    loads = [
        Load(id=i, priority=i, dock="east", start=a, end=b, pallets=n, valid_until=10)
        for i, a, b, n in [(3, 9, 11, 2), (4, 10, 12, 1), (5, 11, 12, 2)]
    ]
    async with experiment(room) as desk:
        await desk.advance(
            1,
            *[(book, t) for t in trades],
            *[(schedule, load) for load in loads],
            quotes={"ABC/buy": (100, 1), "ABC/sell": (100, 1), "pallets": (4, 1)},
        )
        assert set(await desk.view("waiting")) == {2, 4}
        assert await desk.view("used") == {"ABC/buy": 70, "pallets": 4}
        print("Order 1 holds 70. Order 2 waits. Dock bookings 3 and 5 touch at 11. Overlapping booking 4 waits.")
        await desk.drain()
        assert await desk.view("used") == {"ABC/buy": 40, "ABC/sell": -40, "pallets": 4}
        print("The venue refused 1. Order 2 filled. Buy room is 60, sell room is 140.")
        await desk.advance(10, quotes={"ABC/buy": (100, 2), "ABC/sell": (100, 2)})
        await desk.drain()
        records = await desk.view("decisions")
        assert {i: Phase(p) for i, (_, p, _) in records.items()} == {
            1: Phase.REJECTED,
            2: Phase.BOOKED,
            3: Phase.BOOKED,
            4: Phase.EXPIRED,
            5: Phase.BOOKED,
        }
        assert await desk.view("used") == {"ABC/buy": 80, "ABC/sell": -80, "pallets": 4}
        print("At price 2 buy room falls to 20. Order 2 keeps its execution price. Booking 4 expires.")
        for i, (_, _, body) in sorted(records.items()):
            print(i, body)


if __name__ == "__main__":
    asyncio.run(main())
