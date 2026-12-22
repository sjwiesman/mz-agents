"""Measure one busy pool, the case that a general admission rule could make slow."""

import asyncio
from time import perf_counter

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.programs import source
from mz_workflows.runtime.server import pulse, server
from mz_workflows.sdk.rules import UNIT, Pool
from tests.ddir.functions.serial import INPUTS, LEDGER, View, request

from .probes import summary

INSTALLED = (
    source("types", "functions/totals", "functions/admission")
    + """
let possible = input "possible" : (Ticket, ());
let priced = input "priced" : (Ticket, PricedLeg);
let admit = call admit_ordered {
    possible = possible, claims = possible | filter((_, _) -> 0) | map((t, _) -> (("", ""), t)),
    absence = possible | filter((_, _) -> 0) | map((t, _) -> (("", ""), t)),
    needs = priced | map((t, leg : PricedLeg) -> (leg.lane, t)), priced = priced
};
output "paying" = admit::paying;
"""
)


async def timed(db, rows, at):
    start = perf_counter()
    await db.advance(rows, at)
    return (perf_counter() - start) * 1000


async def waiting(n, reserve_after_ms):
    """Leave n requests waiting on one pool, then change what they wait for."""
    room = Pool("room", over=View("limits"), limit="units")
    async with server(LEDGER, INPUTS) as db:
        hot, cold = "limits.units/hot", "limits.units/cold"
        rows = [("facts", Update(UNIT, 1)), ("facts", Update(hot, 0)), ("facts", Update(cold, 10**9))]
        for i in range(n):
            rules = [room.take("hot", 10)]
            rows.extend(request(f"w{i:06}", rules, wait=True, defer_ms=i, reserve_after_ms=reserve_after_ms))
        load = await timed(db, rows, 1)
        other, tick, admit, after = [], [], [], []
        limit = 0
        for t in range(20):
            other.append(await timed(db, request(f"c{t}", [room.take("cold", 1)]), db.epoch + 1))
            # Five more units help everyone but let nobody in. The next five admit one.
            for samples in (tick, admit):
                rows = [("facts", Update(hot, limit, -1)), ("facts", Update(hot, limit + 5))]
                limit += 5
                samples.append(await timed(db, rows, db.epoch + 1))
            # The winner's charge reaches the opening balance at the next cut.
            after.append(await timed(db, [], db.epoch + 1))
        assert len(await db.peek("waiting", db.epoch)) == n - 20
        return round(load, 1), *(summary(s) for s in (other, tick, admit, after))


async def burst(n):
    """Decide n new requests on one pool in one cut. Half fit."""
    room = Pool("room", limit=n // 2)
    general, installed = [], []
    async with server(LEDGER, INPUTS) as db, server(INSTALLED, ("possible", "priced")) as old:
        await db.advance([("facts", Update(UNIT, 1))])
        for t in range(6):
            rows = []
            for i in range(n):
                rows.extend(request(f"{t}/{i:06}", [room.take(f"{t}", 1)], defer_ms=i))
            general.append(await timed(db, rows, db.epoch + 1))
            rows = []
            for i in range(n):
                rows.extend(pulse("possible", i, (), old.epoch + 1))
                rows.extend(pulse("priced", i, (("room", f"{t}"), 1, 1, 0, 1, n // 2), old.epoch + 1))
            installed.append(await timed(old, rows, old.epoch + 1))
            assert len(await old.peek("paying", old.epoch)) == n // 2
        balances = {r.key: r.value for r in await db.peek("balances", db.epoch)}
        assert balances == {f"room/{t}": n // 2 for t in range(6)}
    return summary(general[1:]), summary(installed[1:])


async def main():
    print("Milliseconds per cut, p50 and p95. One worker.")
    print("waiting  reserve_after_ms  load  other_pool  help_nobody  admit_one  cut_after")
    for n in (100, 1000, 10000):
        for reserve_after_ms in (None, 0):
            print(n, reserve_after_ms, *await waiting(n, reserve_after_ms), flush=True)
    print("burst  general  installed")
    for n in (10, 100, 400):
        print(n, *await burst(n), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
