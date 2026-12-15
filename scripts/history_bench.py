"""Grow history behind a fixed graph and contend on one rolling provider budget."""

import asyncio
import json
import os
from statistics import median
from time import perf_counter

from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import Budget, Ctx
from mz_workflows.cli import DEFAULT_URL
from mz_workflows.runtime.prefix import Proposal, connect, feed, maintain, publish, submit
from tests.engine.test_effects import connection
from tests.reference import cycle
from tests.reference.actions import App, Operation
from tests.reference.db import insert, scratch

OWNERS = 4
INTERVAL = 4


class Order(BaseModel):
    quantity: int


def application(shared, calls):
    app = App("history")
    orders = app.view("app.orders", "id", Order)

    def partition(owner, quantity):
        return "shared" if int(owner.split(":")[1]) < shared else owner

    meter = Budget("provider", OWNERS, 1, partition=partition)

    @app.action("maintain", key=lambda quantity: "stock", calls=meter)
    async def hold(op: Operation[int, int]) -> int:
        calls.append(op)
        assert op.target is not None
        return op.target

    @app.compute()
    async def quantity(ctx: Ctx, value: int) -> int:
        return value

    @app.workflow(over=orders, calls=[quantity], actions=[hold])
    async def stock(ctx: Ctx, order: Order) -> int:
        value = await ctx.compute(quantity, order.quantity)
        ctx.maintain(hold, value)
        return value

    return app


def arrangements(db):
    # Same-cluster telemetry covers the scratch database's named dataflows.
    # Allocated buffers can outlive the logical rows they held.
    size, records = db.execute(
        """
        SELECT sum(size), sum(records) FROM mz_internal.mz_dataflow_arrangement_sizes
        WHERE name LIKE %s
    """,
        ("Dataflow: " + db.info.dbname + ".%",),
    ).fetchone()
    assert size
    return dict(arrangement_bytes=int(size), records=int(records or 0))


def footprint(db):
    nodes, live, operations, tail, frozen = db.execute("""
        SELECT (SELECT count(*) FROM nodes), (SELECT count(*) FROM members),
               (SELECT count(*) FROM operations), (SELECT count(*) FROM submitted),
               (SELECT count(*) FROM frozen)
    """).fetchone()
    assert live == OWNERS * 2
    return dict(
        nodes=nodes,
        live=live,
        operations=operations,
        tail=tail,
        frozen=frozen,
        **arrangements(db),
    )


async def measure(mz, shared, compact, waves=16):
    calls = []
    app = application(shared, calls)
    with scratch(mz, *cycle.SCHEMA) as db:
        cycle.install(db, app)
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            await connect(url) as writer,
            await connect(url) as clock,
            feed(url) as stream,
            connection(app) as worker,
        ):
            times = []
            losses = 0

            async def decide(proposals):
                nonlocal losses
                assert all(proposals)
                start = perf_counter()
                await submit(writer, *proposals)
                batch = await anext(stream)
                assert len(batch) == len(proposals)
                await publish(clock, batch)
                verdicts = dict(
                    db.execute("SELECT ticket,accepted FROM decisions WHERE epoch=%s", (batch[0][1],)).fetchall()
                )
                times.append((perf_counter() - start) * 1000)
                assert len(verdicts) == len(proposals)
                wins = {p.ticket for p in proposals if verdicts[p.ticket]}
                assert wins
                losses += len(proposals) - len(wins)
                return wins

            for wave in range(1, waves + 1):
                insert(
                    db,
                    "events",
                    [("app.orders", str(i), wave, Order(quantity=wave).model_dump_json(), None) for i in range(OWNERS)],
                )
                proofs = [await cycle.evaluate(writer, worker, app, f"stock:{i}") for i in range(OWNERS)]
                accepted = await decide(proofs)
                assert len(accepted) == OWNERS
                assert db.execute(
                    "SELECT count(*) FROM workflow_outputs WHERE value=%s::jsonb", (str(wave),)
                ).fetchone() == (OWNERS,)
                # Each wave starts with fresh proof heads. Contenders all pin
                # before submit. Drain reservations, then settle fixed replies.
                operations = []
                while rows := db.execute("SELECT owner,resource FROM ready ORDER BY owner").fetchall():
                    attempts = [await cycle.reserve(writer, *row) for row in rows]
                    operations.extend(sorted(await decide(attempts)))
                assert len(operations) == OWNERS
                answers = []
                for op in operations:
                    answer = await cycle.deliver(writer, worker, app, op)
                    assert answer and answer.status == "result"
                    answers.append(answer)
                while answers:
                    proposals = []
                    for answer in answers:
                        proposal = cycle.settle(answer)
                        assert proposal
                        proposals.append(proposal)
                    won = await decide(proposals)
                    answers = [r for p, r in zip(proposals, answers, strict=True) if p.ticket not in won]
                assert len(calls) == wave * OWNERS
                assert all(c.previous == (wave - 1 or None) and c.receipt == c.previous for c in calls[-OWNERS:])
                if wave % INTERVAL:
                    continue
                assert losses == 0
                start = perf_counter()
                if compact:
                    await cycle.checkpoint(clock)
                while await maintain(clock, 256):
                    pass
                elapsed = (perf_counter() - start) * 1000
                await asyncio.sleep(1)
                counts = footprint(db)
                if compact:
                    assert counts["nodes"] == counts["live"] and counts["operations"] == OWNERS and counts["tail"] == 0
                print(
                    json.dumps(
                        dict(
                            shared=shared,
                            compact=compact,
                            wave=wave,
                            actions=len(calls),
                            loss_per_action=losses / (INTERVAL * OWNERS),
                            batches=len(times),
                            decision_ms=round(median(times), 1),
                            decision_ms_per_action=round(sum(times) / (INTERVAL * OWNERS), 1),
                            maintenance_ms=round(elapsed, 1),
                            **counts,
                        )
                    ),
                    flush=True,
                )
                times.clear()
                losses = 0


async def hot_key(mz, depth):
    """Seed a serial history, then submit real contenders on a live stream."""
    with scratch(mz, *cycle.SCHEMA) as db:
        url = make_conninfo(mz, dbname=db.info.dbname)
        # Fixture epochs precede every real timestamp. Each writer saw the
        # preceding version. Only setup uses synthetic assignments.
        db.execute(
            """
            INSERT INTO accesses SELECT i::text, i-1, 'provider', 'hot', true, i::text, NULL::text
            FROM generate_series(1, %s::bigint) AS g(i)
        """,
            (depth,),
        )
        db.execute(
            """
            INSERT INTO assignments SELECT i::text, i FROM generate_series(1, %s::bigint) AS g(i)
            UNION ALL SELECT NULL::text, %s::bigint
        """,
            (depth, depth),
        )
        assert db.execute("SELECT count(*) FROM survivors").fetchone() == (depth,)
        async with await connect(url) as writer, await connect(url) as clock, feed(url) as stream:
            for compact in (False, True):
                maintenance = 0
                if compact:
                    start = perf_counter()
                    await cycle.checkpoint(clock)
                    while await maintain(clock, 512):
                        pass
                    maintenance = perf_counter() - start
                    assert db.execute("SELECT count(*) FROM frozen").fetchone() == (1,)
                    assert not db.execute("SELECT * FROM submitted").fetchone()
                await asyncio.sleep(1)
                memory = arrangements(db)
                samples = []
                for iteration in range(6):
                    [(pin,)] = db.execute("SELECT epoch FROM closed_prefix").fetchall()
                    batch = [
                        Proposal(f"{compact}/{iteration}/{j}", pin, {("provider", "hot"): str(j)}) for j in range(8)
                    ]
                    start = perf_counter()
                    await submit(writer, *batch)
                    closed = await anext(stream)
                    await publish(clock, closed)
                    winners = db.execute("SELECT ticket FROM survivors WHERE epoch=%s", (closed[0][1],)).fetchall()
                    elapsed = perf_counter() - start
                    assert winners == [(batch[0].ticket,)] and len(closed) == len(batch)
                    if iteration:
                        samples.append(elapsed)
                print(
                    json.dumps(
                        dict(
                            depth=depth,
                            compact=compact,
                            decision_ms=round(1000 * median(samples), 1),
                            maintenance_ms=round(1000 * maintenance, 1),
                            **memory,
                        )
                    ),
                    flush=True,
                )


async def main():
    mz = os.getenv("MZ_URL", DEFAULT_URL)
    for shared in (0, 2, 4):
        for compact in (False, True):
            await measure(mz, shared, compact)
    for depth in (128, 1024, 4096):
        await hot_key(mz, depth)


if __name__ == "__main__":
    asyncio.run(main())
