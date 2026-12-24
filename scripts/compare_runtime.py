"""Run from either checkout with its own src and examples on PYTHONPATH."""

import argparse
import asyncio
import json
import math
import os
import subprocess
import sys
import time
from collections import Counter
from contextlib import ExitStack
from unittest.mock import Mock, patch

from pydantic import BaseModel

from examples.sandbox import sandbox
from mz_workflows import App, Continue, Ctx, Iteration, Stop
from mz_workflows.sdk import worker
from mz_workflows_contracts.protocol import runtime_pb2 as pb


class Order(BaseModel):
    zone: str


class Rate(BaseModel):
    price: int


def setup(db):
    db.execute("CREATE TABLE app.orders(id text,zone text)")
    db.execute("CREATE TABLE app.rates(zone text,price int)")
    db.execute("INSERT INTO app.rates VALUES ('west',0)")
    db.execute("INSERT INTO app.orders VALUES ('0','west')")


def summary(samples):
    return {f"p{p}_ms": round(sorted(samples)[math.ceil(p * len(samples) / 100) - 1] * 1000, 2) for p in (50, 95)}


def resident_kib():
    # The sandbox owns exactly one server child. Measure it separately
    # from Python, the database container and unrelated server processes.
    pid = subprocess.check_output(["pgrep", "-P", str(os.getpid()), "ddir_server"], text=True).strip()
    return int(subprocess.check_output(["ps", "-p", pid, "-o", "rss="]))


async def main():
    app = App("measure")
    orders = app.view("app.orders", "id", Order)
    rates = app.view("app.rates", "zone", Rate)
    stats = Counter()
    delays = []
    stalled = asyncio.Event()
    release = asyncio.Event()
    pauses = []

    @app.workflow(over=orders, uses=[rates])
    async def quote(ctx: Ctx, order: Order) -> int:
        stats["calls"] += 1
        rate = ctx.read(rates, order.zone)
        assert rate
        return rate.price

    async def visible(demo, price, n):
        async with asyncio.timeout(90):
            while True:
                rows = demo.rows("SELECT row_key,value FROM workflow_outputs")
                if len(rows) == n and all(v == price for _, v in rows):
                    return
                await asyncio.sleep(0.005)

    with ExitStack() as stack:
        job = worker._job

        async def counted(driver, raw, transport, batch_size):
            if pb.Frame.FromString(raw).invoke.owner == "quote:slow":
                stalled.set()
                await release.wait()

            async def send(message):
                await transport.send(message)
                # The size is 0 for the finish, which has no batch.
                stats["payload_bytes"] += pb.Frame.FromString(message).batch.ByteSize()

            async def recv():
                response = await transport.recv()
                stats["fetches"] += 1
                stats["payload_bytes"] += len(response)
                return response

            await job(driver, raw, Mock(send=send, recv=recv), batch_size)

        stack.enter_context(patch.object(worker, "_job", counted))
        # The sandbox of each checkout imports its own engine. Both can be installed in this environment.
        ddir = "mz_workflows_runtime" in sys.modules
        if ddir:
            from mz_workflows_runtime import engine
            from mz_workflows_runtime.server import Server

            publish = engine.publish
            advance = Server.advance
            peek = Server.peek

            async def export(*args):
                begin = time.perf_counter()
                await publish(*args)
                if any(args[-1].values()):
                    delays.append(time.perf_counter() - begin)

            async def close(*args):
                begin = time.perf_counter()
                epoch = await advance(*args)
                pauses.append(time.perf_counter() - begin)
                return epoch

            async def lookup(*args):
                stats["peeks"] += 1
                return await peek(*args)

            stack.enter_context(patch.object(engine, "publish", export))
            stack.enter_context(patch.object(Server, "advance", close))
            stack.enter_context(patch.object(Server, "peek", lookup))

        start = time.perf_counter()
        async with sandbox(app, setup, workers=4) as demo:
            await visible(demo, 0, 1)
            report = {"engine": "ddir" if ddir else "sql", "cold_ms": round((time.perf_counter() - start) * 1000, 2)}
            for n in [1, 8]:
                if n == 8:
                    demo.db.execute("INSERT INTO app.orders SELECT i::text,'west' FROM generate_series(1,7) i")
                    await visible(demo, 20, n)
                timings = []
                for i in range(1, 21):
                    price = i if n == 1 else 20 + i
                    start = time.perf_counter()
                    demo.db.execute("UPDATE app.rates SET price=%s WHERE zone='west'", (price,))
                    await visible(demo, price, n)
                    timings.append(time.perf_counter() - start)
                report[str(n)] = {**summary(timings), "answers_per_second": round(n * 20 / sum(timings), 1)}
            if ddir:
                report["before_pin_kib"] = resident_kib()
            before = stats["calls"]
            await asyncio.sleep(1)
            report["idle_calls"] = stats["calls"] - before
            demo.db.execute("INSERT INTO app.rates VALUES ('east',1)")
            demo.db.execute("INSERT INTO app.orders VALUES ('slow','east')")
            async with asyncio.timeout(60):
                await stalled.wait()
                start = time.perf_counter()
                for price in range(41, 46):
                    demo.db.execute("UPDATE app.rates SET price=%s WHERE zone='west'", (price,))
                    await visible(demo, price, 8)
                report["five_updates_while_pinned_ms"] = round((time.perf_counter() - start) * 1000, 2)
                if ddir:
                    report["pinned_kib"] = resident_kib()
                release.set()
                while len(demo.rows("SELECT * FROM workflow_outputs")) != 9:
                    await asyncio.sleep(0.005)
            if ddir:
                await asyncio.sleep(0.2)
                report["trimmed_kib"] = resident_kib()
                report["epochs"] = len(pauses)
                report["advance"] = summary(pauses)
                report["mirror_sql"] = summary(delays)
                report["mirror_rows"] = demo.rows("SELECT count(*) FROM mirror")[0][0]
            print(json.dumps({**report, **stats}), flush=True)


class Batch(BaseModel):
    size: int


app = App("ranges")
batches = app.view("app.batches", "id", Batch)
rates = app.view("app.rates", "zone", Rate)
calls = Counter()


@app.loop(uses=[rates])
async def add(ctx: Ctx, i: int, state: int, size: int) -> Iteration[int]:
    calls[size] += 1
    rate = ctx.read(rates, f"{size}/{i}")
    assert rate
    total = state + rate.price
    return Stop(total) if i + 1 == size else Continue(total)


@app.workflow(over=batches, uses=[add])
async def total(ctx: Ctx, batch: Batch) -> int:
    return await ctx.loop(add, init=0, inputs=batch.size)


async def loops():
    """Compare the user turns needed when the last or the first state changes."""

    def inputs(db):
        db.execute("CREATE TABLE app.batches(id text,size int)")
        db.execute("CREATE TABLE app.rates(zone text,price int)")

    async with sandbox(app, inputs) as demo:
        for n in (8, 32):
            demo.db.execute(
                "INSERT INTO app.rates SELECT %s || i::text,1 FROM generate_series(0,%s) AS i", (f"{n}/", n - 1)
            )
            for phase, position, expected in [("build", None, n), ("last", n - 1, n + 1), ("first", 0, n + 2)]:
                calls.clear()
                start = time.perf_counter()
                if position is None:
                    demo.db.execute("INSERT INTO app.batches VALUES (%s,%s)", (str(n), n))
                else:
                    demo.db.execute("UPDATE app.rates SET price=2 WHERE zone=%s", (f"{n}/{position}",))
                async with asyncio.timeout(90):
                    while dict(demo.rows("SELECT row_key,value FROM workflow_outputs")).get(str(n)) != expected:
                        await asyncio.sleep(0.005)
                assert set(calls) == {n}
                print(
                    json.dumps(
                        dict(size=n, phase=phase, turns=calls[n], ms=round(1000 * (time.perf_counter() - start), 2))
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--loops", action="store_true")
    asyncio.run(loops() if parser.parse_args().loops else main())
