"""A loop gives the answer of a plain Python loop after any edit and runs only the steps that changed."""

import asyncio
from random import Random

import pytest
from pydantic import BaseModel

from mz_workflows import App, Continue, Ctx, Iteration, Stop
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.engine import INPUTS, PROGRAM
from mz_workflows_runtime.registration import registration
from mz_workflows_runtime.registry import load
from mz_workflows_runtime.server import pulse, server
from tests.protocol.relay import Relay


class Cell(BaseModel):
    id: str
    price: int


class Order(BaseModel):
    id: str


app = App("edits")
orders = app.view("app.orders", "id", Order)
cells = app.view("app.cells", "id", Cell)
ran = []


@app.loop(uses=[cells])
async def climb(ctx: Ctx, i: int, state: int, inputs: str) -> Iteration[int]:
    cell = ctx.rows(cells).get(str(i))
    ran.append((i, state, cell and cell.price))
    if cell is None:
        return Stop(state)
    return Stop(state + 100) if cell.price == 9 else Continue((state + cell.price) % 3)


@app.workflow(over=orders, uses=[climb])
async def total(ctx: Ctx, order: Order) -> int:
    return await ctx.loop(climb, init=0, inputs="")


def plain(prices):
    """The same loop without an engine, with the steps it takes."""
    state, steps = 0, []
    for i in range(len(prices) + 1):
        price = prices.get(i)
        steps.append((i, state, price))
        if price is None:
            return state, steps
        if price == 9:
            return state + 100, steps
        state = (state + price) % 3
    raise AssertionError("a loop ends at the first missing cell")


def change(i, price, diff):
    return "rows", Update(("app.cells", str(i)), Cell(id=str(i), price=price).model_dump_json(), diff)


async def settle(db, batch_size):
    """Run assignments until none is left, as the pump does."""
    runs = 0
    while assigned := await db.peek("evaluate", db.epoch):
        [(slot, (owner, (fn, args)))] = [(row.key, row.value) for row in assigned]
        job = pb.Invoke(fn=fn, owner=":".join(owner), args=args)
        relay = Relay(app, job, epoch=slot[1], db=db)
        finish = await relay.run(batch_size)
        await db.stage(relay.rows)
        await db.advance(pulse("finish", finish.id, (1, finish.count), db.epoch + 1))
        assert not await db.peek("invalid", db.epoch)
        runs += 1
        assert runs < 500, "the loop does not settle"


@pytest.mark.parametrize("batch_size", [128, 3, 1])
@pytest.mark.parametrize("seed", range(3))
def test_random_edits(batch_size, seed):
    async def run():
        rng = Random(seed)
        prices = {i: rng.randrange(3) for i in range(rng.randint(1, 20))}
        deployed = load(app.build_artifact())
        async with server(PROGRAM, INPUTS) as db:
            await db.advance(
                [
                    *registration(deployed, "test", 30),
                    ("workers", Update(1, (deployed.fingerprint, 1))),
                    ("rows", Update(("app.orders", "a"), '{"id":"a"}')),
                    *(change(i, price, 1) for i, price in prices.items()),
                ]
            )
            before = []
            for _ in range(20):
                ran.clear()
                await settle(db, batch_size)
                answer, steps = plain(prices)
                assert await db.peek("live", db.epoch) == [Update(("total", "a"), str(answer))]
                # Steps that the last trace holds are saved. Every other step runs once.
                assert sorted(ran) == sorted(set(steps) - set(before))
                before = steps
                i = rng.randrange(len(prices) + 1)
                edits = [change(i, prices.pop(i), -1)] if i in prices else []
                if not edits or rng.random() < 0.8:
                    prices[i] = rng.choice([0, 1, 2, 2, 9])
                    edits.append(change(i, prices[i], 1))
                await db.advance(edits)

    asyncio.run(run())
