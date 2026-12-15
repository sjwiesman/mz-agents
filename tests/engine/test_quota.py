"""Admission with overlapping quotas, exclusive resources and delayed quotes."""

import asyncio
import json
from random import Random

from mz_workflows.runtime.prefix import Proposal, maintain, submit
from tests.engine.test_cycle import lab
from tests.reference import cycle


async def compact(t):
    await cycle.checkpoint(t.clock)
    while await maintain(t.clock):
        pass


def test_parallel_refunds_and_delayed_reservations(mz):
    async def run():
        async with lab(mz, meter_capacity=9) as t:
            t.policy("tea")
            for key in "abcd":
                t.order(key, "tea", key)
            await t.win(*[await t.evaluate(k) for k in "abcd"])
            a, b, c, d = [await t.reserve(k) for k in "abcd"]
            assert a.seen == b.seen == c.seen == d.seen
            assert json.loads(a.writes["reserve", a.ticket])["quotes"] == {"provider": ["calls", "", 3]}
            assert [
                (json.loads(key), json.loads(value)) for (scope, key), value in a.writes.items() if scope == "quota"
            ] == [(["provider", "calls", ""], [3, 9])]
            await t.win(a, b)
            # Skipped a refunds all three units. Measured b refunds two.
            # Quotes c and d predate both refunds. One still fits their pin.
            t.policy("tea", 2, False)
            skipped = await t.deliver(a)
            assert skipped.status == "skipped"
            t.policy("tea", 3)
            reply = await t.deliver(b)
            await t.win(cycle.settle(skipped), cycle.settle(reply))
            assert t.rows("SELECT used FROM budget_usage") == [(1,)]
            await compact(t)
            await submit(t.writer, c, d)
            [winner] = await t.close(c, d)
            assert t.rows("SELECT used FROM budget_usage") == [(4,)]
            other = "c" if winner == d else "d"
            await t.win(await t.reserve(other))
            assert t.rows("SELECT used FROM budget_usage") == [(7,)]
            await compact(t)
            assert t.rows("SELECT total FROM admitted_totals") == [(12,)]
            assert t.rows("SELECT used FROM budget_usage") == [(7,)]

    asyncio.run(run())


def test_overlapping_buckets_against_serial_oracle(mz):
    async def run():
        rng = Random(342)
        limits = {"business": 5, "provider": 7, "cleanup": 3}
        total = dict.fromkeys(limits, 0)
        async with lab(mz) as t:
            for wave in range(10):
                [(pin,)] = t.rows("SELECT epoch FROM closed_prefix")
                # A new wave has fresh capacity. Some transactions carry an
                # older ceiling. Their costs must still fit that old quote.
                ceilings = {k: total[k] + v for k, v in limits.items()}
                attempts = []
                accepted = []
                claimed = set()
                for i in range(10):
                    ticket = f"{wave}/{i}"
                    key = str(rng.randrange(5))
                    lanes = rng.sample(sorted(limits), rng.randint(1, 3))
                    debits = {lane: (rng.randint(1, 3), ceilings[lane] - rng.randint(0, 2)) for lane in lanes}
                    writes = {("resource", key): ticket}
                    writes.update({("quota", lane): json.dumps(quote) for lane, quote in debits.items()})
                    proposal = Proposal(ticket, pin, writes)
                    attempts.append(proposal)
                    if key not in claimed and all(total[k] + cost <= limit for k, (cost, limit) in debits.items()):
                        accepted.append(proposal)
                        claimed.add(key)
                        for k, (cost, _) in debits.items():
                            total[k] += cost
                await submit(t.writer, *reversed(attempts))
                assert await t.close(*attempts) == accepted
                if wave % 2:
                    await compact(t)
                assert dict(t.rows("SELECT k,total FROM admitted_totals")) == {k: v for k, v in total.items() if v}

    asyncio.run(run())
