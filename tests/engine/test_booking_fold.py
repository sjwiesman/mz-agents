"""Compare two ordinary workflows to the ordered SQL oracle over identical pinned inputs."""

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import aclosing
from dataclasses import replace
from pathlib import Path
from time import perf_counter
from typing import Literal, LiteralString, cast

import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import App, Continue, Ctx, Stop
from mz_workflows.runtime import cycle, graph
from mz_workflows.runtime.install import install
from mz_workflows.runtime.prefix import Proposal, connect, feed, publish, submit
from tests.engine.test_booking import answer, compact, market, ordered_batch, request, statuses
from tests.engine.test_effects import connection
from tests.reference.db import scratch


class Book(BaseModel):
    symbol: str


class Order(BaseModel):
    id: str
    qty: int


class Page(Book):
    orders: list[Order]


class Capacity(BaseModel):
    price: int
    threshold: int
    buy: int
    sell: int


class Decision(BaseModel):
    id: str
    status: Literal["booked", "pending", "rejected"]


class State(BaseModel):
    room: Capacity
    decision: Decision | None = None


app = App("fold-study")
active = app.view("mw.active_books", "symbol", Book)
limits = app.view("mw.market_capacity", "symbol", Capacity)
pages = app.view("mw.order_pages", "symbol", Page)
slots = app.view("mw.order_slots", "slot", Order)


def advance(room: Capacity, order: Order) -> State:
    amount = order.qty * room.price
    if abs(amount) > (room.buy if amount > 0 else room.sell):
        return State(room=room, decision=Decision(id=order.id, status="rejected"))
    pending = abs(amount) > room.threshold
    after = Capacity(
        price=room.price,
        threshold=room.threshold,
        buy=room.buy - (max(amount, 0) if pending else amount),
        sell=room.sell + (min(amount, 0) if pending else amount),
    )
    return State(room=after, decision=Decision(id=order.id, status="pending" if pending else "booked"))


def classify(room: Capacity, page: Page) -> list[Decision]:
    results = []
    for order in page.orders:
        state = advance(room, order)
        room = state.room
        assert state.decision
        results.append(state.decision)
    return results


@app.workflow(over=active, reads=[limits, pages])
async def packed(ctx: Ctx, row: Book) -> list[Decision]:
    return classify(ctx.rows(limits)[row.symbol], ctx.rows(pages)[row.symbol])


@app.workflow(over=pages, reads=[limits])
async def inline(ctx: Ctx, page: Page) -> list[Decision]:
    return classify(ctx.rows(limits)[page.symbol], page)


async def transition(ctx: Ctx, i: int, state: State, symbol: str) -> Continue[State] | Stop[State]:
    order = ctx.rows(slots).get(f"{symbol}/{i}")
    if order is None:
        return Stop(State(room=state.room))
    after = advance(state.room, order)
    return Stop(after) if i == 31 else Continue(after)


@app.workflow(over=active, reads=[limits, slots], loops=[transition])
async def ranged(ctx: Ctx, row: Book) -> Capacity:
    room = ctx.rows(limits)[row.symbol]
    last = await ctx.loop("orders", init=State(room=room), inputs=row.symbol, transition=transition)
    return last.room


def prepare(db, ticket, owner):
    row = db.execute(
        """
        SELECT epoch, symbol, decisions, orders, price, wait_ms, answers
        FROM publishable, closed_prefix WHERE owner = %s
    """,
        (owner,),
    ).fetchone()
    if not row:
        return None
    pin, symbol, results, orders, price, wait, answers = row
    return bind(ticket, owner, pin, symbol, results, orders, price, wait, answers)


def bind(ticket, owner, pin, symbol, results, orders, price, wait, answers):
    keys = [order["id"] for order in orders]
    if not 1 <= len(keys) <= 32 or [result["id"] for result in results] != keys or len(set(keys)) != len(keys):
        raise ValueError("incomplete or reordered window")
    writes = {("admission", d["id"]): json.dumps([d["status"], int(price), wait]) for d in results}
    writes["position", symbol] = json.dumps(ticket)
    writes["quota", "answers/" + symbol] = json.dumps([0, int(answers)])
    return Proposal(ticket, pin, writes, frozenset({("market", symbol), ("proof", owner)}))


async def direct(writer, worker, ticket, symbol):
    """A pure, complete page can publish at its evaluation pin without storing a reactive tree."""
    owner = "inline:" + symbol
    await writer.execute("BEGIN READ ONLY")
    try:
        work = await graph.graph_work(writer, worker, app, owner)
        if not work:
            return None
        job, proofs = work
        if job.action != "invoke" or job.fn != "inline" or len(proofs) != 1:
            raise ValueError("expected a single root")
        root = proofs[0]
        expected = {("mw." + name, symbol) for name in ("market_capacity", "order_pages")}
        if root.result is None or {(source, key) for _, source, key, _, _ in root.reads} != expected:
            raise ValueError("uncovered read or incomplete page")
        row = await graph.one(
            writer,
            """
            SELECT epoch, orders, price, wait_ms, answers
            FROM order_pages JOIN book_limits USING (symbol) CROSS JOIN closed_prefix
            WHERE symbol = %s
        """,
            symbol,
        )
        assert row
        pin, orders, price, wait, answers = row
        return bind(ticket, owner, pin, symbol, json.loads(root.result), orders, price, wait, answers)
    finally:
        await writer.execute("ROLLBACK")


def deploy(db):
    def script(conn, name):
        for statement in (Path(__file__).parents[1] / "reference" / name).read_text().split(";"):
            if statement.strip():
                conn.execute(cast(LiteralString, statement))

    def setup(conn):
        for name in ("booking.sql", "booking_batch.sql", "booking_fold.sql"):
            script(conn, name)

    install(db, app, setup=setup)
    script(db, "booking_publish.sql")


@pytest.mark.parametrize("ids", [[], ["a"], ["b", "a"], ["a", "a"], ["a", "foreign"]])
def test_seal_exact_window(ids):
    orders = [{"id": "a"}, {"id": "b"}]
    with pytest.raises(ValueError, match="incomplete or reordered"):
        bind("ticket", "packed:X", 1, "X", [{"id": k} for k in ids], orders, 1, 60, 0)


def test_booking_fold(mz):
    async def run(url):
        async with (
            asyncio.timeout(180),
            await connect(url) as writer,
            feed(url) as stream,
            connection(app) as worker,
            await connect(url) as reader,
            reader.cursor() as cursor,
            aclosing(
                cast(AsyncGenerator, cursor.stream("SUBSCRIBE (SELECT * FROM page_dispatch WHERE symbol = 'Z')"))
            ) as hints,
        ):

            async def wave(*batch):
                await submit(writer, *batch)
                closed = await anext(stream)
                assert {k for k, _ in closed} == {p.ticket for p in batch}
                await publish(writer, closed)

            async def evaluate(mode, symbol, label):
                owner = f"{mode}:{symbol}"
                start = perf_counter()
                rounds = size = nodes = reads = 0
                executed = []
                while p := await cycle.evaluate(writer, worker, app, owner):
                    rounds += 1
                    raw = p.writes["nodes", p.ticket]
                    size += len(raw.encode())
                    for node in json.loads(raw):
                        nodes += 1
                        reads += len(node["reads"])
                        for _, source, _, value, _ in node["reads"]:
                            if source == slots.name and value:
                                executed.append(json.loads(value)["id"])
                    await wave(p)
                    if rounds > 100:
                        raise AssertionError("no convergence")
                proposal = prepare(db, label, owner)
                ms = (perf_counter() - start) * 1000
                print(f"{label} {mode} {rounds=} {nodes=} {reads=} {size=} {ms=:.0f}")
                oracle = ordered_batch(db, label, symbol)
                if oracle is None:
                    assert proposal is None
                else:
                    assert proposal and proposal.writes == oracle.writes and proposal.seen == oracle.seen
                return proposal, executed

            async def compare(label, symbol="X"):
                group, executed = await evaluate("ranged", symbol, label)
                page, _ = await evaluate("packed", symbol, label)
                assert group and page and group.writes == page.writes
                return group, executed

            await wave(market(), request("a", 40), request("b", 40), request("c", 40), request("d", -40))
            old, _ = await compare("four")
            await wave(request("e", 60))
            assert prepare(db, "stale", "ranged:X") is None
            new, executed = await compare("append")
            assert executed == ["e"]
            await wave(old)
            assert set(statuses(db).values()) == {"requested"}
            await wave(new)
            assert statuses(db) == {"a": "booked", "b": "booked", "c": "rejected", "d": "booked", "e": "pending"}
            await wave(request("f", 10), request("g", -20))
            stale, executed = await compare("second")
            assert executed == ["f", "g"]
            await wave(stale, answer("release", "e", "reject"))
            assert statuses(db)["f"] == statuses(db)["g"] == "requested"
            fresh, _ = await compare("release-retry")
            await wave(fresh)
            assert statuses(db)["f"] == statuses(db)["g"] == "booked"
            await evaluate("ranged", "X", "empty")
            await compact(writer)
            await wave(replace(new, ticket="replay"))
            assert statuses(db)["e"] == "rejected"

            # A window can advance with identical balances and a still-live
            # driver. A symbol-level seal would strand the remaining trades.
            ids = [f"t{i:02}" for i in range(35)]
            await wave(market("Y"), *(request(k, (-1) ** i, "Y") for i, k in enumerate(ids)))
            full, executed = await compare("full", "Y")
            assert executed == ids[:32]
            await wave(full)
            tail, executed = await compare("tail", "Y")
            assert executed == ids[32:]
            await wave(tail)
            assert all(statuses(db)[k] == "booked" for k in ids)

            # A fresh page can go directly from verified worker result to
            # publication. Losing a race must leave all business keys free.
            await wave(market("Z"), request("z1", 30, "Z"), request("z2", 30, "Z"))

            async def next_page():
                async for _, diff, symbol, first, token in hints:
                    if diff == 1:
                        return symbol, first, token
                raise AssertionError("unexpected end of subscription")

            assert await next_page() == ("Z", "z1", None)
            initial = await direct(writer, worker, "stale-price", "Z")
            assert initial and initial.writes == ordered_batch(db, "stale-price", "Z").writes
            await wave(market("Z", price=2, seen=initial.seen), initial)
            assert statuses(db)["z1"] == statuses(db)["z2"] == "requested"
            assert await next_page() == ("Z", "z1", "stale-price")
            retry = await direct(writer, worker, "retry", "Z")
            assert retry and retry.writes == ordered_batch(db, "retry", "Z").writes
            # Later arrivals cannot precede an already closed window.
            await wave(request("z0", -5, "Z"))
            await wave(retry, replace(retry, ticket="twin"))
            assert [statuses(db)[k] for k in ("z1", "z2", "z0")] == ["pending", "rejected", "requested"]
            assert await next_page() == ("Z", "z0", "twin")
            final = await direct(writer, worker, "last", "Z")
            assert final and final.writes == ordered_batch(db, "last", "Z").writes
            await wave(final)
            assert statuses(db)["z0"] == "booked"
            assert await direct(writer, worker, "empty", "Z") is None

    with scratch(mz) as db:
        deploy(db)
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))
