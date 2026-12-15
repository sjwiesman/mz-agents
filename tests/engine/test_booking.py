"""Journal-free final decisions over the installed prefix resolver and indexed application views."""

import asyncio
import json
from dataclasses import replace
from random import Random
from time import perf_counter

from psycopg.conninfo import make_conninfo

from mz_workflows.runtime.cycle import checkpoint
from mz_workflows.runtime.install import SQL
from mz_workflows.runtime.prefix import Proposal, connect, feed, maintain, publish, submit
from tests.reference.cycle import SCHEMA
from tests.reference.db import scratch


def request(key, qty, symbol="X"):
    return Proposal(f"request-{key}", 0, {("request", key): json.dumps([symbol, qty])})


def market(symbol="X", price=1, seen=0, wait=60000):
    return Proposal(f"market-{symbol}-{seen}", seen, {("market", symbol): json.dumps([price, 100, 40, wait])})


def answer(ticket, key, vote, symbol="X"):
    # Only issued against an observed pending admission. A zero pin never
    # overwrites a prior answer. The fixture bounds lifetime answers per symbol.
    return Proposal(
        ticket, 0, {("answer", key): json.dumps(vote), ("quota", "answers/" + symbol): json.dumps([1, 2**63 - 1])}
    )


def candidates(db, attempt, *, parallel):
    rows = db.execute("""
        SELECT epoch, id, symbol, price, wait_ms, answers, side, cost, room, spent, opposite, decision
        FROM booking_candidates, closed_prefix ORDER BY id
    """)
    proposals = []
    for pin, key, symbol, price, wait, answers, side, cost, room, spent, opposite, decision in rows:
        writes = {
            ("admission", key): json.dumps([decision, int(price), wait]),
            ("quota", "answers/" + symbol): json.dumps([0, int(answers)]),
        }
        reads = {("market", symbol)}
        if not parallel:
            if decision == "rejected":
                reads.add(("position", symbol))
            else:
                writes["position", symbol] = json.dumps(key)
        elif decision == "rejected":
            # Earlier opposite bookings can turn a denial into a fit.
            other = "sell" if side == "buy" else "buy"
            writes["quota", f"{other}/{symbol}"] = json.dumps([0, int(opposite)])
        else:
            # Opposite bookings can only improve this quote. Count gross
            # same-side admissions since the pin, including pending holds.
            writes["quota", f"{side}/{symbol}"] = json.dumps([int(cost), int(spent + room)])
        proposals.append(Proposal(f"{attempt}-{key}", pin, writes, frozenset(reads)))
    return proposals


def statuses(db):
    return dict(db.execute("SELECT id, status FROM trade_status").fetchall())


async def close_at(writer, stamp, *batch):
    """Synthetic native stamps make deadline boundaries and ties deterministic."""
    await submit(writer, *batch)
    await publish(writer, [(p.ticket, stamp) for p in batch])


async def compact(writer):
    await checkpoint(writer)
    while await maintain(writer):
        pass


def test_booking_resolution(mz):
    async def run(url):
        async with await connect(url) as writer:
            await close_at(writer, 10, market(), request("A", 60), request("B", 50), request("C", 40))
            batch = candidates(db, "admit", parallel=True)
            await close_at(writer, 20, *reversed(batch))
            assert statuses(db) == {"A": "pending", "B": "requested", "C": "booked"}
            [deny] = candidates(db, "deny", parallel=True)
            # An earlier release invalidates even an apparently final denial.
            await close_at(writer, 30, answer("a", "A", "reject"), deny)
            assert statuses(db)["B"] == "requested"
            await close_at(writer, 40, *candidates(db, "retry", parallel=True))
            assert statuses(db)["B"] == "pending"
            await compact(writer)
            # A duplicate binding, stale admission and late vote cannot replace winners.
            await close_at(
                writer,
                50,
                replace(request("A", 1), ticket="dupe"),
                answer("late", "A", "approve"),
                replace(deny, ticket="old"),
            )
            assert statuses(db) == {"A": "rejected", "B": "pending", "C": "booked"}
            await close_at(writer, 60039, answer("yes", "B", "approve"))
            await close_at(writer, 60040, answer("timer", "B", "timeout"))
            assert statuses(db)["B"] == "booked"
            assert db.execute("SELECT net, buys, answers FROM book_limits").fetchone() == (90, 0, 2)
            await close_at(writer, 60041, request("D", -60), request("E", -50), request("F", -45))
            await close_at(writer, 60042, *candidates(db, "sell", parallel=True))
            assert set(dict(db.execute("SELECT id,symbol FROM due_trades"))) == {"D", "E", "F"}
            await close_at(writer, 120042, answer("exact", "D", "approve"), answer("due", "E", "timeout"))
            await close_at(writer, 120043, answer("after", "F", "approve"))
            await compact(writer)
            assert statuses(db) == {
                "A": "rejected",
                "B": "booked",
                "C": "booked",
                "D": "expired",
                "E": "expired",
                "F": "expired",
            }
            assert db.execute("SELECT net, sells, answers FROM book_limits").fetchone() == (90, 0, 5)

    with scratch(mz, *SCHEMA, "booking.sql") as db:
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))


def test_booking_guards(mz):
    async def run(url):
        async with await connect(url) as writer:
            await close_at(writer, 1, market(), request("A", 40), request("B", 50))
            stale = candidates(db, "stale", parallel=True)
            await close_at(writer, 2, market(price=2, seen=1), *stale)
            assert statuses(db) == {"A": "requested", "B": "requested"}
            await close_at(writer, 3, *candidates(db, "fresh", parallel=True))
            assert statuses(db) == {"A": "pending", "B": "requested"}
            await close_at(writer, 4, *candidates(db, "final", parallel=True))
            # A definitive denial stays final after later capacity changes.
            await close_at(writer, 5, answer("release", "A", "reject"), request("C", -20), request("D", 60))
            await close_at(writer, 6, *candidates(db, "mixed", parallel=True))
            assert statuses(db) == {"A": "rejected", "B": "rejected", "C": "booked", "D": "requested"}
            await close_at(writer, 7, *candidates(db, "retry", parallel=True))
            assert statuses(db)["D"] == "pending"
            # Pending uses its original quote. Approval transfers quantity
            # at the current mark, which can take the book beyond the limit.
            await close_at(writer, 8, market(price=3, seen=7))
            assert db.execute("SELECT net, buys FROM book_limits").fetchone() == (-20, 120)
            await close_at(writer, 9, answer("ok", "D", "approve"))
            assert db.execute("SELECT net * price, buys FROM book_limits").fetchone() == (120, 0)

    with scratch(mz, str(SQL / "prefix.sql"), "booking.sql") as db:
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))


def ordered_batch(db, attempt, symbol):
    rows = db.execute(
        """
        SELECT epoch, id, price, wait_ms, answers, decision FROM booking_batch, closed_prefix
        WHERE symbol = %s ORDER BY pos
    """,
        (symbol,),
    ).fetchall()
    if not rows:
        return None
    pin, _, _, _, answers, _ = rows[0]
    writes = {("admission", k): json.dumps([decision, int(price), wait]) for _, k, price, wait, _, decision in rows}
    writes["quota", "answers/" + symbol] = json.dumps([0, int(answers)])
    writes["position", symbol] = json.dumps(attempt)
    return Proposal(attempt, pin, writes, frozenset({("market", symbol)}))


def serial(orders, sequence):
    expected = dict.fromkeys(orders, "requested")
    net = buys = sells = 0
    for key in sequence:
        qty = orders[key]
        if (qty > 0 and net + buys + qty > 100) or (qty < 0 and net - sells + qty < -100):
            expected[key] = "rejected"
        elif abs(qty) > 40:
            expected[key] = "pending"
            buys += max(0, qty)
            sells += max(0, -qty)
        else:
            expected[key] = "booked"
            net += qty
    return expected


def test_booking_waves(mz):
    async def run(url, orders, mode):
        async with asyncio.timeout(60), await connect(url) as writer, feed(url) as stream:

            async def wave(*proposals):
                await submit(writer, *proposals)
                batch = await anext(stream)
                assert len(batch) == len(proposals) and len({t for _, t in batch}) == 1
                await publish(writer, batch)

            await wave(market(), *(request(k, q) for k, q in reversed(orders.items())))
            started = perf_counter()
            attempts = rounds = 0
            sequence = []
            while len(sequence) < len(orders):
                if mode == "ordered":
                    proposal = ordered_batch(db, str(rounds), "X")
                    assert proposal
                    batch = [proposal]
                    if len(orders) > 32 and not rounds:
                        batch.append(replace(proposal, ticket="duplicate"))
                else:
                    batch = candidates(db, str(rounds), parallel=mode == "lanes")
                attempts += len(batch)
                rounds += 1
                await wave(*reversed(batch))
                actual = statuses(db)
                # Independently fold only closed winners in ticket order.
                # Each stable wave must settle at least one remaining request.
                winners = [k for k in orders if k not in sequence and actual[k] != "requested"]
                assert winners
                sequence.extend(winners)
                if mode == "ordered":
                    assert sequence == list(orders)[: 32 * rounds]
                assert actual == serial(orders, sequence)
            print(f"{len(orders)} {mode} {rounds=} {attempts=} ms={(perf_counter() - started) * 1000:.1f}")
            return rounds, attempts, list(actual[k] for k in orders)

    rng = Random(271828)
    for quantities in (
        [5] * 16 + [30, 10, 10, 10],
        [rng.choice([-1, 1]) * rng.randint(1, 70) for _ in range(32)],
        [40, 40, 40, -40],
        [40, 40, 40, -40, 60, 1, -45] + [1, -1] * 14,
    ):
        orders = {f"{i:02}": q for i, q in enumerate(quantities)}
        for mode in ["ordered"] if len(orders) > 32 else ["occ", "lanes", "ordered"]:
            more = ["booking_batch.sql"] if mode == "ordered" else []
            with scratch(mz, str(SQL / "prefix.sql"), "booking.sql", *more) as db:
                result = asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname), orders, mode))
                if len(orders) == 20:
                    assert result[:2] == {"occ": (19, 207), "lanes": (2, 22), "ordered": (1, 1)}[mode]
                    assert result[2] == ["booked"] * 16 + ["rejected", "booked", "booked", "rejected"]
                if len(orders) == 4:
                    assert result[2] == ["booked", "booked", "booked" if mode == "lanes" else "rejected", "booked"]


def test_ordered_expiry(mz):
    async def run(url):
        async with asyncio.timeout(30), await connect(url) as writer, feed(url) as stream:

            async def wave(*batch):
                await submit(writer, *batch)
                closed = await anext(stream)
                assert len(closed) == len(batch)
                await publish(writer, closed)

            await wave(market(wait=100), market("Y"), request("A", 60))
            first = ordered_batch(db, "first", "X")
            assert first
            await wave(first, request("B", 50), request("C", 10), request("D", 20, "Y"))
            # No other writes advance the prefix while the timer is pending.
            async with await connect(url) as timer, timer.cursor() as cur:
                async for _, diff, key, symbol in cur.stream("SUBSCRIBE due_trades"):
                    assert (diff, key, symbol) == (1, "A", "X")
                    break
            stale = ordered_batch(db, "stale", "X")
            independent = ordered_batch(db, "independent", "Y")
            assert stale and independent
            assert json.loads(stale.writes["admission", "B"])[0] == "rejected"
            await wave(stale, independent, answer("expire", "A", "timeout"))
            assert statuses(db) == {"A": "expired", "B": "requested", "C": "requested", "D": "booked"}
            retry = ordered_batch(db, "retry", "X")
            assert retry
            await wave(retry)
            assert statuses(db) == {"A": "expired", "B": "pending", "C": "booked", "D": "booked"}

    with scratch(mz, str(SQL / "prefix.sql"), "booking.sql", "booking_batch.sql") as db:
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))
