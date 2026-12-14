"""Measure independent and shared commits through separate runtime processes."""

import argparse
import asyncio
import json
import os
import sys
from contextlib import AsyncExitStack, asynccontextmanager
from statistics import median
from time import perf_counter
from uuid import uuid4

from psycopg import sql
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import Ctx
from tests.baseline import certification, engine
from tests.baseline.cli import DEFAULT_URL
from tests.baseline.install import install
from tests.reference.actions import App, Operation
from tests.reference.db import scratch

app = App("occ-bench")


class Job(BaseModel):
    target: str


jobs = app.view("app.jobs", "id", Job)


@app.action("commit", key=str)
async def complete(op: Operation[str, str]) -> str:
    # Deterministic provider latency. Persist the responding worker PID
    # in the receipt to distinguish a second connection from actual work.
    await asyncio.sleep(0.25)
    return str(os.getpid())


@app.workflow(over=jobs, actions=[complete])
async def run(ctx: Ctx, job: Job) -> str:
    return await ctx.commit(complete, job.target)


@asynccontextmanager
async def process(command, *args, url=None):
    env = dict(os.environ)
    env.pop("MZ_URL", None)
    if url:
        env["MZ_URL"] = url
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "tests.baseline.cli",
        command,
        "scripts.occ_bench:app",
        *args,
        stdout=asyncio.subprocess.PIPE,
        env=env,
    )
    try:
        yield proc
    finally:
        if proc.returncode is None:
            proc.terminate()
        await proc.wait()


async def certification_cost(url):
    """Hold both announcements open across both reads to force a known overlap."""
    async with await engine.connect(url) as a, await engine.connect(url) as b, asyncio.timeout(30):
        for keys in [("a",), ("a", "b"), ("a", "a")]:
            gate = asyncio.Barrier(len(keys))

            async def check(db, key, gate):
                async with certification.proposal(db, {("resource", key)}) as ticket:
                    await gate.wait()
                    valid = await certification.eligible(db, ticket)
                    await gate.wait()
                    return valid

            samples = []
            for _ in range(8):
                start = perf_counter()
                results = await asyncio.gather(*(check(db, key, gate) for db, key in zip((a, b), keys, strict=False)))
                samples.append(1000 * (perf_counter() - start))
                assert sum(results) == (len(keys) if len(set(keys)) == len(keys) else 0)
            print(
                json.dumps(dict(keys=keys, certified=sum(results), median_ms=round(median(samples[1:]), 1))), flush=True
            )


async def measure(db, url, runtimes, workers, count):
    async with AsyncExitStack() as stack, asyncio.timeout(180):
        for _ in range(runtimes):
            server = await stack.enter_async_context(process("run", "--port", "0", "--workers", str(workers), url=url))
            assert server.stdout
            address = (await server.stdout.readline()).decode().strip()
            if not address:
                raise RuntimeError("runtime exited before opening its socket")
            for _ in range(workers):
                await stack.enter_async_context(process("serve", "--connect", address))
        for pattern in ["warmup", "independent", "shared"]:
            [(before,)] = db.execute("SELECT count(*) FROM retire_intents").fetchall()
            batch = uuid4().hex
            n = 1 if pattern == "warmup" else count
            rows = [(f"{batch}/{i}", batch if pattern == "shared" else f"{batch}/{i}") for i in range(n)]
            values = sql.SQL(",").join(sql.SQL("({}, {})").format(*map(sql.Literal, row)) for row in rows)
            start = perf_counter()
            db.execute(sql.SQL("INSERT INTO app.events VALUES {}").format(values))
            while True:
                outputs = db.execute(
                    "SELECT value FROM workflow_outputs JOIN decision_status USING (workflow,row_key) "
                    "WHERE valid AND row_key LIKE %s",
                    (batch + "/%",),
                ).fetchall()
                if len(outputs) == n:
                    break
                await asyncio.sleep(0.05)
            elapsed = perf_counter() - start
            # Count all closed proposals including aborts. Late speculative
            # workers can still cross the measurement boundary.
            while db.execute("SELECT ticket FROM outstanding LIMIT 1").fetchone():
                await asyncio.sleep(0.05)
            [(after,)] = db.execute("SELECT count(*) FROM retire_intents").fetchall()
            calls = db.execute(
                "SELECT count(*) FROM operation_history WHERE subkey LIKE %s", (batch + "%",)
            ).fetchone()[0]
            assert calls == (1 if pattern == "shared" else n)
            if pattern != "warmup":
                print(
                    json.dumps(
                        dict(
                            runtimes=runtimes,
                            workers_each=workers,
                            pattern=pattern,
                            owners=n,
                            operations=calls,
                            closed_tickets=after - before,
                            responders=len(set(outputs)),
                            seconds=round(elapsed, 3),
                            owners_per_sec=round(n / elapsed, 2),
                        )
                    ),
                    flush=True,
                )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=8)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("count must be positive")
    url = os.getenv("MZ_URL", DEFAULT_URL)
    # An abrupt process exit can strand a ticket. Each topology runs in
    # its own disposable installation so no recovery bypass is necessary.
    for runtimes, workers in [(1, 1), (1, 2), (2, 1), (2, 2)]:
        with scratch(url) as db:
            db.execute("CREATE SCHEMA app")
            db.execute("CREATE TABLE app.events(id text, target text)")
            db.execute("CREATE VIEW app.jobs AS SELECT id, target FROM app.events")
            install(db, app)
            installed = make_conninfo(url, dbname=db.info.dbname)
            if (runtimes, workers) == (1, 1):
                asyncio.run(certification_cost(installed))
            asyncio.run(measure(db, installed, runtimes, workers, args.count))


if __name__ == "__main__":
    main()
