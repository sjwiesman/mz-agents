"""Measure one busy account, the case that a general admission rule could make slow."""

import asyncio
from time import perf_counter

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.programs import source
from mz_workflows.runtime.server import pulse, server

from .ledger import INPUTS, LEDGER, UNIT, Account, compile, fact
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


async def waiting(n, reserve_after):
    """Leave n requests waiting on one account, then change what they wait for."""
    room = Account("room", limit=lambda k: fact("limit", k))
    async with server(LEDGER, INPUTS) as db:
        rows = [("facts", Update(UNIT, 1)), ("facts", Update("limit/hot", 0)), ("facts", Update("limit/cold", 10**9))]
        for i in range(n):
            rows.extend(compile(f"w{i:06}", [room.draw("hot", 10, wait=True)], patience=i, reserve_after=reserve_after))
        load = await timed(db, rows, 1)
        cold, tick, admit, after = [], [], [], []
        limit = 0
        for t in range(20):
            cold.append(await timed(db, compile(f"c{t}", [room.draw("cold", 1)]), db.epoch + 1))
            # Five more units help everyone but let nobody in. The next five admit one.
            for samples in (tick, admit):
                rows = [("facts", Update("limit/hot", limit, -1)), ("facts", Update("limit/hot", limit + 5))]
                limit += 5
                samples.append(await timed(db, rows, db.epoch + 1))
            # The winner's charge reaches the opening balance at the next cut.
            after.append(await timed(db, [], db.epoch + 1))
        assert len(await db.peek("waiting", db.epoch)) == n - 20
        return round(load, 1), *(summary(s) for s in (cold, tick, admit, after))


async def burst(n):
    """Decide n new requests on one account in one cut. Half fit."""
    room = Account("room", limit=lambda k: n // 2)
    general, installed = [], []
    async with server(LEDGER, INPUTS) as db, server(INSTALLED, ("possible", "priced")) as old:
        await db.advance([("facts", Update(UNIT, 1))])
        for t in range(6):
            rows = []
            for i in range(n):
                rows.extend(compile(f"{t}/{i:06}", [room.draw(f"{t}", 1)], patience=i))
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
    print("waiting  reserve_after  load  other_account  help_nobody  admit_one  cut_after")
    for n in (100, 1000, 10000):
        for reserve_after in (None, 0):
            print(n, reserve_after, *await waiting(n, reserve_after), flush=True)
    print("burst  general  installed")
    for n in (10, 100, 400):
        print(n, *await burst(n), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
