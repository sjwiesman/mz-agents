"""Signed resource checks over complete native timestamps and actual provider reservations."""

import asyncio
import json
from dataclasses import replace
from random import Random
from time import perf_counter

import pytest
from psycopg.conninfo import make_conninfo

from mz_workflows.runtime.prefix import Proposal, connect, feed, publish, submit
from mz_workflows.sdk.policy import quotes
from tests.engine import test_quota
from tests.engine.test_booking import compact
from tests.reference import cycle
from tests.reference.allocation import Ctx
from tests.reference.capacity import limits, prepare, resolve_hold, resolver
from tests.reference.capacity_examples import (
    Order,
    Trade,
    Transfer,
    admit,
    buy,
    credit,
    fulfill,
    sell,
    stock,
    tokens,
    transfer,
)
from tests.reference.db import scratch


async def close(db, writer, stream, *proposals):
    await submit(writer, *reversed(proposals))
    closed = await anext(stream)
    assert len(closed) == len(proposals) and len({t for _, t in closed}) == 1
    await publish(writer, closed)
    return dict(db.execute("SELECT ticket,verdict FROM validations WHERE epoch=%s", (closed[0][1],)))


def test_combined(mz, tmp_path):
    ctx = Ctx()
    x, y, a = stock.key("X"), stock.key("Y"), credit.key("A")
    b, s = buy.key("X"), sell.key("X")

    def room():
        return dict(db.execute("SELECT k, available FROM room").fetchall())

    def order(ticket, qty, cost):
        return prepare(db, ticket, fulfill(ctx, Order(ticket, "A", (("X", qty),), cost)))

    def trade(ticket, qty):
        return prepare(db, ticket, admit(ctx, Trade(ticket, "X", qty)))

    async def run(url):
        async with asyncio.timeout(120), await connect(url) as writer, feed(url) as stream:

            async def wave(*proposals):
                return await close(db, writer, stream, *proposals)

            await wave(limits("open", 0, {x: (10, 1), y: (0, 1), a: (100, 1), b: (100, 1), s: (100, 1)}))
            first = order("a", 4, 80)
            second = order("b", 6, 30)
            move = prepare(
                db, "c", ctx.finalize("moved", subject_to=transfer(Transfer("c", "X", "Y", 6)), otherwise="declined")
            )
            # Declining on credit must leave enough inventory for the transfer.
            assert await wave(first, second, move, replace(second, ticket="d")) == {
                "a": "accept",
                "b": "deny",
                "c": "accept",
                "d": "retry",
            }
            assert room() == {x: 0, y: 6, a: 20, b: 100, s: 100}
            assert await wave(trade("t1", 40), trade("t2", 40), trade("t3", 40), trade("t4", -40)) == {
                "t1": "accept",
                "t2": "accept",
                "t3": "deny",
                "t4": "accept",
            }
            assert room()[b] == 60 and room()[s] == 140
            assert await wave(trade("u1", 60), trade("u2", -50), trade("u3", 50)) == {
                "u1": "accept",
                "u2": "accept",
                "u3": "accept",
            }
            assert room()[b] == 0

            # No terminal fallback for a provider quote. The second request
            # keeps its operation key free while the budget is exhausted.
            def quote(ticket):
                name, bucket, units = quotes(ticket, "tenant", 60, calls=tokens)["provider"]
                lane = json.dumps(["provider", name, bucket])
                return Proposal(
                    ticket, 0, {("quota", lane): json.dumps([units, tokens.limit]), ("resource", ticket): "null"}
                )

            assert await wave(quote("call1"), quote("call2")) == {"call1": "accept", "call2": "wait"}
            assert not db.execute("SELECT k FROM heads WHERE scope='resource' AND k='call2'").fetchall()

            # A decision prepared first but submitted later cannot claim arrival priority.
            first = trade("earlier", -150)
            last = trade("later", -150)
            assert await wave(last) == {"later": "accept"}
            assert await wave(first) == {"earlier": "deny"}

            # The checkout loser and earlier transfer are still in the
            # recursive input. Compare the same workload after a checkpoint.
            for name, size in (("small", 8), ("medium", 32), ("large", 64), ("compacted", 64)):
                if name == "compacted":
                    await compact(writer)
                group = []
                for i in range(size):
                    src, dst = ("X", "Y") if i % 2 else ("Y", "X")
                    ticket = f"switch-{name}-{i:02}"
                    move = transfer(Transfer(ticket, src, dst, 6))
                    group.append(prepare(db, ticket, ctx.finalize("moved", subject_to=move, otherwise="denied")))
                start = perf_counter()
                assert await wave(*group) == {p.ticket: "accept" for p in group}
                print(f"{name} {size} transfers on reused keys in {(perf_counter() - start) * 1000:.1f} ms")
                assert (room()[x], room()[y]) == (0, 6)

    with scratch(mz, cycle.SCHEMA[0], resolver(tmp_path), *cycle.SCHEMA[2:], "capacity_views.sql") as db:
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))


@pytest.mark.parametrize("shared", [True, False], ids=["alternating", "disjoint"])
def test_transfer_batches(mz, tmp_path, shared):
    """Compare equal blind write volumes with different resource overlap."""

    def pair(i):
        return (f"X{i:02}", f"Y{i:02}")

    async def run(url):
        async with asyncio.timeout(180), await connect(url) as writer, feed(url) as stream:
            for n in (8, 32, 64):
                # Each transfer in the shared pair restores the next one's
                # prerequisite. All tickets use the same initial room.
                inputs = {}
                group = []
                expected = {}
                for i in range(n):
                    x, y = pair(0 if shared else i)
                    x, y = f"{n}-{x}", f"{n}-{y}"
                    inputs.update({stock.key(x): (6, 1), stock.key(y): (0, 1)})
                    src, dst = (y, x) if shared and i % 2 else (x, y)
                    expected.update({stock.key(src): 0, stock.key(dst): 6})
                    ticket = f"switch-{n}-{i:02}"
                    move = transfer(Transfer(ticket, src, dst, 6))
                    group.append((ticket, Ctx().finalize("moved", subject_to=move, otherwise="denied")))
                await close(db, writer, stream, limits(f"open-{n}", 0, inputs))
                proposals = [prepare(db, ticket, decision) for ticket, decision in group]
                start = perf_counter()
                await submit(writer, *reversed(proposals))
                submitted = perf_counter()
                closed = await anext(stream)
                assert len(closed) == n and len({t for _, t in closed}) == 1
                await publish(writer, closed)
                published = perf_counter()
                outcomes = dict(db.execute("SELECT ticket,verdict FROM validations WHERE epoch=%s", (closed[0][1],)))
                done = perf_counter()
                assert outcomes == {p.ticket: "accept" for p in proposals}
                print(
                    f"{n} transfers shared={shared} in {(done - start) * 1000:.1f} ms "
                    f"(submit {(submitted - start) * 1000:.1f}, close and relay {(published - submitted) * 1000:.1f}, "
                    f"read {(done - published) * 1000:.1f})"
                )
                assert expected.items() <= dict(db.execute("SELECT k, available FROM room").fetchall()).items()

    with scratch(mz, resolver(tmp_path), "capacity_views.sql") as db:
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))


@pytest.mark.parametrize(
    "scenario",
    [
        test_quota.test_parallel_refunds_and_delayed_reservations,
        test_quota.test_overlapping_buckets_against_serial_oracle,
    ],
)
def test_installed_quota_contract(mz, tmp_path, monkeypatch, scenario):
    monkeypatch.setattr(cycle, "SCHEMA", (cycle.SCHEMA[0], resolver(tmp_path), *cycle.SCHEMA[2:]))
    scenario(mz)


def test_signed_history(mz, tmp_path):
    ctx = Ctx()
    b, s = buy.key("X"), sell.key("X")
    keys = [stock.key(k) for k in "XYZ"]

    def mark(price):
        return {b: (100, price), s: (100, price)}

    def room():
        return dict(db.execute("SELECT k, available FROM room").fetchall())

    def trade(ticket, qty):
        return prepare(db, ticket, admit(ctx, Trade(ticket, "X", qty)))

    async def run(url):
        async with asyncio.timeout(120), await connect(url) as writer, feed(url) as stream:

            async def wave(*proposals):
                return await close(db, writer, stream, *proposals)

            await wave(limits("open", 0, mark(1) | {k: (10, 1) for k in keys}))
            held = Trade("hold", "X", 50, 1)
            await wave(trade("book", 40), prepare(db, "hold", admit(ctx, held)))
            assert (room()[b], room()[s]) == (10, 140)
            stale = trade("stale", 11)
            # An earlier mark invalidates the denial. The hold stays at 50.
            assert await wave(stale, limits("price", stale.seen, mark(2))) == {"price": "accept", "stale": "retry"}
            assert (room()[b], room()[s]) == (-30, 180)
            # A reducing trade is legal when the opposite side is already over.
            assert await wave(trade("sell", -20)) == {"sell": "accept"}
            assert room()[b] == 10
            approval = resolve_hold(db, "approve", held, "booked")
            timeout = resolve_hold(db, "expire", held, "expired")
            assert await wave(approval, timeout, trade("new", 1)) == {
                "approve": "accept",
                "expire": "retry",
                "new": "deny",
            }
            assert (room()[b], room()[s]) == (-40, 240)
            with pytest.raises(ValueError, match="already bound"):
                trade("new", 1)
            assert await wave(trade("reduce", -70)) == {"reduce": "accept"}
            late = Trade("late", "X", 40, 2)
            await wave(prepare(db, "later", admit(ctx, late)))
            assert room()[b] == 20
            assert await wave(resolve_hold(db, "expire2", late, "expired"), trade("next", 45)) == {
                "expire2": "accept",
                "next": "accept",
            }
            assert room()[b] == 10
            # A delayed proposal crosses a revaluation and a checkpoint.
            delayed = trade("delayed", 5)
            await wave(limits("mark", delayed.seen, mark(1)))
            before = room()
            await compact(writer)
            assert room() == before
            assert await wave(delayed, replace(approval, ticket="late-vote")) == {
                "delayed": "retry",
                "late-vote": "retry",
            }
            assert room() == before
            assert db.execute("SELECT body->>'value' FROM bindings WHERE ticket='new'").fetchone() == ("rejected",)

            # One wave shares a pin. Delayed transfers retain their original
            # quote through later debits, credits, denials and checkpoints.
            rng = Random(923)
            remaining = dict.fromkeys("XYZ", 10)
            delayed_moves = []
            for n in range(8):
                batch = delayed_moves
                delayed_moves = []
                for i in range(10):
                    t = f"{n}{i}"
                    source, destination = rng.choices("XYZ", k=2)
                    move = Transfer(t, source, destination, rng.randint(1, 14))
                    final = ctx.finalize("moved", subject_to=transfer(move), otherwise="no stock")
                    part = delayed_moves if i < 2 and n < 7 else batch
                    part.append((prepare(db, t, final), move))
                expected = {}
                for _, m in batch:
                    if remaining[m.source] < m.units:
                        expected[m.id] = "deny"
                    else:
                        expected[m.id] = "accept"
                        remaining[m.source] -= m.units
                        remaining[m.destination] += m.units
                assert await wave(*(p for p, _ in batch)) == expected
                if n % 3 == 0:
                    await compact(writer)
                current = room()
                assert {k: current[stock.key(k)] for k in remaining} == remaining

    with scratch(mz, cycle.SCHEMA[0], resolver(tmp_path), *cycle.SCHEMA[2:], "capacity_views.sql") as db:
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))
