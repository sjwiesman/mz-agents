"""Drive actual closed DDIR cuts with one and four workers."""

import asyncio
from random import Random

import pytest

from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.server import pulse, server

from .api import Ctx, Execution, Phase, Receipt, Wait, workflow
from .demo import Load, Trade, book, exposure, room, schedule
from .runtime import PROGRAM, experiment


@pytest.fixture(params=(1, 4))
def workers(request):
    return request.param


def trade(i, n, *, until=10):
    return Trade(id=i, priority=i, valid_until=until, shares=abs(n), buy=n > 0, symbol="ABC")


def quotes(price=1):
    return {"ABC/buy": (100, price), "ABC/sell": (100, price)}


def test_pre_send_cancel_and_refusal(workers):
    async def check():
        async with experiment(room, workers) as desk:
            # Refusal, cancellation and a later grant are three distinct paths.
            await desk.advance(1, (book, trade(1, 80)), (book, trade(2, 30)), (book, trade(3, 90)), quotes=quotes())
            assert await desk.view("waiting") == {2: 2, 3: 3}
            await desk.advance(2, withdraw=[1])
            assert set(desk.calls) == set()
            assert await desk.view("used") == {"ABC/buy": 30}
            await desk.drain()
            assert (await desk.view("decisions"))[1][1] == Phase.CANCELED
            assert await desk.view("used") == {"ABC/buy": 30, "ABC/sell": -30}
            # A confirmed sale releases room for the waiting order.
            await desk.advance(3, (book, trade(4, -20)))
            assert 3 in await desk.view("waiting")
            await desk.drain()
            assert await desk.view("used") == {"ABC/buy": 100, "ABC/sell": -100}
            assert not await desk.view("waiting")
        async with experiment(room, workers) as desk:
            await desk.advance(1, (book, trade(1, 80)), (book, trade(2, 30)), quotes=quotes())
            await desk.drain()
            assert [v[1] for _, v in sorted((await desk.view("decisions")).items())] == [Phase.REJECTED, Phase.BOOKED]
            assert await desk.view("used") == {"ABC/buy": 30, "ABC/sell": -30}

    asyncio.run(check())


def test_dispatch_survives_withdrawal(workers):
    async def check():
        calls = []
        ready = asyncio.Event()

        async def slow(t):
            calls.append(t)
            await ready.wait()
            return Execution(id=t.id, rejected=False)

        @workflow(over=Trade, admission=exposure, commit=(slow,))
        async def run(ctx, t):
            grant = await ctx.admit(*exposure(t), wait=Wait(until=t.valid_until))
            result = await ctx.commit(slow, grant.request)
            assert not result.rejected
            return ctx.finalize(t.receipt("booked"), requires=grant)

        async with experiment(room, workers) as desk:
            await desk.advance(1, (run, trade(2, 70)), quotes=quotes())
            await desk.advance(2)
            await desk.advance(12, (book, trade(3, 20, until=30)), withdraw=[2], quotes=quotes(2))
            assert [t.price for t in calls] == [1]
            assert await desk.view("used") == {"ABC/buy": 70}
            assert await desk.view("waiting") == {3: 3}
            ready.set()
            await desk.calls[2]
            # With 30 nominal room, the revalued fill must guard even a tiny purchase.
            await desk.advance(13, (book, trade(4, 1, until=30)))
            assert (await desk.view("decisions"))[2][1] == Phase.FILLED
            assert await desk.view("waiting") == {3: 3, 4: 4}
            await desk.drain()
            assert await desk.view("used") == {"ABC/buy": 140, "ABC/sell": -140}
            assert len(calls) == 1
            assert Receipt.model_validate_json((await desk.view("decisions"))[2][2]).price == 1

    asyncio.run(check())


def test_deadline_missing_price_and_duplicate_input(workers):
    async def check():
        async with experiment(room, workers) as desk:
            await desk.advance(1, (book, trade(1, 1)), (book, trade(2, 1, until=11)), quotes={"ABC/buy": (10, 1)})
            assert await desk.view("waiting") == {1: 1, 2: 2}
            with pytest.raises(ValueError, match="fresh ID"):
                await desk.advance(5, (book, trade(1, 5)))
            await desk.advance(10, quotes=quotes())
            # Equality loses even though the missing quote arrives.
            await desk.drain()
            assert (await desk.view("decisions"))[1][1] == Phase.EXPIRED
            assert await desk.view("used") == {"ABC/buy": 1, "ABC/sell": -1}

    asyncio.run(check())


def test_failure_never_discharges_a_grant(workers):
    async def venue(t):
        if t.id == 1:
            raise TimeoutError
        return Execution(id=999 if t.id == 2 else t.id, rejected=False)

    @workflow(over=Trade, admission=exposure, commit=(venue,))
    async def unsafe(ctx, t):
        grant = await ctx.admit(*exposure(t), wait=Wait(until=t.valid_until))
        await ctx.commit(venue, grant.request)
        # Successful execution cannot be released by omitting the grant.
        return ctx.finalize(t.receipt("rejected"))

    async def check():
        async with experiment(room, workers) as desk:
            await desk.advance(1, *[(unsafe, trade(i, 30)) for i in (1, 2, 3)], quotes=quotes())
            await desk.drain()
            assert set(desk.unresolved) == {1, 2, 3}
            assert await desk.view("used") == {"ABC/buy": 90}
            assert {k: v[1] for k, v in (await desk.view("decisions")).items()} == {1: 2, 2: 2, 3: 3}

    asyncio.run(check())


def test_foreign_generation_and_duplicate_result(workers):
    async def check():
        async with server(PROGRAM, 7, workers) as db:

            async def step(*reply):
                e = db.epoch + 1
                rows = list(pulse(6, (), (e, 1), e))
                if e == 1:
                    rows.extend([(0, Update(1, (0, 2, 1))), (2, Update(1, ("dock", 1, 2)))])
                for gen, target in reply:
                    rows.extend(pulse(4, 1, (gen, target, ""), e))
                await db.advance(rows)
                return (await db.peek("decisions", e))[0].value

            assert await step() == (1, 1, "")
            assert await step((2, 2)) == (1, 1, "")
            assert await step((1, 2)) == (1, 2, "")
            assert await step((1, 3), (1, 4)) == (1, 2, "")
            assert await step((1, 3)) == (1, 3, "")
            assert await step((1, 6)) == (1, 3, "")
            assert await step((1, 5)) == (1, 5, "")
            assert await step((1, 4)) == (1, 5, "")

    asyncio.run(check())


def test_joint_claims_against_serial_priority(workers):
    async def check():
        rng = Random(91)
        waiting = {}
        booked = {}
        expired = set()
        async with experiment(room, workers) as desk:
            for now in range(1, 46):
                limit = rng.randrange(10, 30) + now * 3
                arrivals = []
                for i in range(now * 5, now * 5 + 5):
                    start = rng.randrange(10)
                    row = Load(
                        id=i,
                        priority=rng.randrange(3),
                        valid_until=now + rng.randrange(6),
                        dock=str(rng.randrange(6)),
                        start=start,
                        end=start + rng.randint(1, 3),
                        pallets=rng.randint(1, 8),
                    )
                    waiting[i] = row
                    arrivals.append((schedule, row))
                rng.shuffle(arrivals)
                await desk.advance(now, *arrivals, quotes={"pallets": (limit, 1)})
                await desk.drain()
                used = sum(x.pallets for x in booked.values())
                for item in sorted(waiting.values(), key=lambda r: (r.priority, r.id)):
                    if item.valid_until <= now:
                        expired.add(item.id)
                    elif used + item.pallets > limit or any(
                        b.dock == item.dock and b.start < item.end and item.start < b.end for b in booked.values()
                    ):
                        continue
                    else:
                        booked[item.id] = item
                        used += item.pallets
                    del waiting[item.id]
                assert await desk.view("used") == {"pallets": used}
                assert await desk.view("calendar") == {i: (b.dock, b.start, b.end) for i, b in booked.items()}
                assert set(await desk.view("waiting")) == set(waiting)
                assert {i for i, (_, p, _) in (await desk.view("decisions")).items() if p == Phase.EXPIRED} == expired

    asyncio.run(check())


def test_unauthorized_bundle():
    @workflow(over=Trade, admission=exposure)
    async def bad(ctx: Ctx, t: Trade):
        await ctx.admit(room.credit(10, key=t.credit_side), wait=Wait(until=t.valid_until))

    async def check():
        async with experiment(room) as desk:
            with pytest.raises(ValueError, match="authorized bundle"):
                await desk.advance(1, (bad, trade(1, 10)))
            assert desk.db.epoch == 0

    asyncio.run(check())


def test_bound_intermediate_arithmetic():
    async def check():
        async with experiment(room) as desk:
            with pytest.raises(ValueError, match="unit bound"):
                await desk.advance(1, (book, trade(1, 2**30)))
            with pytest.raises(ValueError, match="invalid quote"):
                await desk.advance(1, (book, trade(1, 20)), quotes=quotes(2**31))
            assert desk.db.epoch == 0
            assert not desk.inputs

    asyncio.run(check())


def test_explicit_joint_bypass(workers):
    async def check():
        async with experiment(room, workers) as desk:

            def load(i, start, end, n):
                return (schedule, Load(id=i, priority=i, valid_until=9, dock="A", start=start, end=end, pallets=n))

            # Request 1 cannot claim the interval without space. Request 3
            # cannot take the last pallet without the dock. Request 4 can.
            await desk.advance(
                1, load(1, 1, 5, 10), load(2, 1, 3, 3), load(3, 2, 4, 1), load(4, 3, 4, 1), quotes={"pallets": (4, 1)}
            )
            assert await desk.view("waiting") == {1: 1, 3: 3}
            assert await desk.view("calendar") == {2: ("A", 1, 3), 4: ("A", 3, 4)}
            await desk.drain()
            assert await desk.view("used") == {"pallets": 4}

    asyncio.run(check())
