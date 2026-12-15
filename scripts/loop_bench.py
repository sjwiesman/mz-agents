"""Measure bounded and full-history workflows over the installed Materialize engine."""

import argparse
import asyncio
import hashlib
import json
import os
import platform
import subprocess
import time
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from typing import Any, LiteralString, cast
from unittest.mock import patch

import psycopg
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import Continue, Ctx, Stop, agents
from mz_workflows.agents import Agent, Call, Final, Limits, Reply, Request, Tool, run_agent
from mz_workflows.protocol import framed
from tests.baseline import engine
from tests.baseline.cli import DEFAULT_URL
from tests.baseline.install import install
from tests.baseline.maintenance import maintain
from tests.engine.test_effects import connection
from tests.engine.test_loop_cost import Meter
from tests.reference.actions import App, Operation
from tests.reference.db import scratch

counts = Counter()
app = App("scaling-1")


class Job(BaseModel):
    key: str
    series: str
    n: int


class Page(BaseModel):
    number: int


class Result(BaseModel):
    steps: int


jobs = app.view("app.jobs", "key", Job)
pages = app.view("app.pages", "id", Page)


@app.observable()
async def model(req: Request) -> Reply:
    counts["model_calls"] += 1
    counts["prompt_bytes"] += len(req.model_dump_json().encode())
    if req.turn == int(req.prompt):
        return Reply(answer=Final(output={"steps": req.turn}))
    return Reply(answer=Call(tool="read", arguments={"number": req.turn}))


async def read(ctx: Ctx, job: Job, page: Page):
    counts["tools"] += 1
    return str(ctx.rows(pages)[str(page.number)].number) + "x" * 64


def policy(name, history):
    return Agent(
        name,
        model,
        Job,
        Result,
        "Read each page.",
        (Tool("read", Page, read),),
        Limits(turns=64, calls=63, history=history),
    )


bounded = policy("bounded", 1)
full = policy("full", None)


async def cursor(ctx: Ctx, i: int, state: int, n: int) -> Continue[int] | Stop[int]:
    counts["cursor"] += 1
    value = ctx.rows(pages)[str(i)].number
    return Stop(value) if i + 1 == n else Continue(value)


@app.action("maintain", key=lambda j: j.key)
async def grant(op: Operation[Job, str]) -> str:
    counts["sends"] += 1
    return op.id


@app.workflow(over=jobs, reads=[pages], loops=[cursor, bounded, full], actions=[grant])
async def decide(ctx: Ctx, job: Job) -> int:
    counts["root_calls"] += 1
    if job.series == "cursor":
        return await ctx.loop("cursor", init=0, inputs=job.n, transition=cursor)
    if job.series == "keys":
        ctx.maintain(grant, job)
        return job.n
    agent = full if job.series == "full" else bounded
    return (await run_agent(ctx, agent, str(job.n), bindings=job)).output.steps


@contextmanager
def instrument():
    original = hashlib.sha256
    execute = psycopg.AsyncCursor.execute
    transition = Agent.__call__
    insert = engine.insert
    fetchone = psycopg.AsyncCursor.fetchone
    fetchall = psycopg.AsyncCursor.fetchall

    async def inserted(db, table, rows):
        if rows:
            counts["insert_" + table] += len(rows)
        return await insert(db, table, rows)

    def returned(row):
        # JSON size is a comparable payload measure, excluding pgwire framing.
        counts["read_json_bytes"] += len(json.dumps(row, separators=(",", ":"), default=str).encode())

    async def one(self):
        row = await fetchone(self)
        if row is not None:
            returned(row)
        return row

    async def many(self):
        rows = await fetchall(self)
        for row in rows:
            returned(row)
        return rows

    class Hash:
        def __init__(self, data=b""):
            counts["hashes"] += 1
            counts["hash_bytes"] += len(data)
            self.digest = original(data)

        def update(self, data):
            counts["hash_bytes"] += len(data)
            self.digest.update(data)

        def hexdigest(self):
            return self.digest.hexdigest()

    async def sql(self, query, *args, **kw):
        value = await execute(self, query, *args, **kw)
        if isinstance(query, str) and query.startswith("SELECT"):
            counts["selects"] += 1
            counts["read_rows"] += max(0, self.rowcount)
        elif self.statusmessage and self.statusmessage.startswith(("INSERT", "DELETE")):
            counts["write_rows"] += max(0, self.rowcount)
        return value

    async def agent(self, ctx, i, state, inputs):
        counts["agent"] += 1
        return await transition(self, ctx, i, state, inputs)

    with (
        patch.object(framed, "hashlib", type("Hashes", (), {"sha256": Hash})),
        patch.object(agents, "sha256", Hash),
        patch.object(psycopg.AsyncCursor, "execute", sql),
        patch.object(Agent, "__call__", agent),
        patch.object(engine, "insert", inserted),
        patch.object(psycopg.AsyncCursor, "fetchone", one),
        patch.object(psycopg.AsyncCursor, "fetchall", many),
    ):
        yield


class Changes:
    """Use progress frontiers to count every dispatch delta in the measured interval."""

    def __init__(self):
        self.frontier = 0
        self.diffs = Counter()

    async def stream(self, url):
        async with await engine.connect(url) as db, db.cursor() as cur:
            async for ts, progress, diff, _owner in cur.stream("SUBSCRIBE dispatch WITH (PROGRESS, SNAPSHOT=false)"):
                if progress:
                    self.frontier = int(ts)
                else:
                    self.diffs["positive" if diff > 0 else "negative"] += abs(diff)

    async def through(self, task, ts):
        async with asyncio.timeout(30):
            while self.frontier <= ts:
                if task.done():
                    task.result()
                    raise RuntimeError("subscription closed")
                await asyncio.sleep(0.02)


def cpu(container):
    if container:
        stat = subprocess.check_output(["docker", "exec", container, "cat", "/sys/fs/cgroup/cpu.stat"], text=True)
        return int(stat.splitlines()[0].split()[1]) / 1e6


def arrangements(db):
    rows = db.execute(
        """SELECT name, size, capacity, records
        FROM mz_internal.mz_dataflow_arrangement_sizes
        WHERE name LIKE %s""",
        ("Dataflow: " + db.info.dbname + ".mw.%",),
    ).fetchall()
    return {
        "flows": len(rows),
        **{key: sum(r[i] or 0 for r in rows) for i, key in enumerate(("name", "size", "capacity", "records")) if i},
    }


def volume(db):
    # Count exact UTF-8 question and answer payloads separately for the
    # standing graph and all versions waiting for maintenance.
    return dict(
        db.execute("""
    SELECT 'nodes',count(*) FROM by_id
    UNION ALL SELECT 'live_nodes',count(*) FROM members
    UNION ALL SELECT 'edges',count(*) FROM calls_by_node
    UNION ALL SELECT 'payload',sum(octet_length(args)+coalesce(octet_length(result),0)) FROM by_id
    UNION ALL SELECT 'live_payload',sum(octet_length(args)+coalesce(octet_length(result),0))
        FROM by_id JOIN members USING(eid)
    UNION ALL SELECT 'observations',coalesce(sum(octet_length(args)+coalesce(octet_length(expected),0)),0)
        FROM observations_by_node
    UNION ALL SELECT 'live_observations',coalesce(sum(octet_length(args)+coalesce(octet_length(expected),0)),0)
        FROM observations_by_node JOIN members USING(eid)
    """).fetchall()
    )


async def seed(db, writer, socket, n):
    """Build a standing set before measuring a single entitlement change.

    Each driver gets a real worker proof. Bulk inserts load the fixture's
    accepted decisions and synthetic provider confirmations in three phases.
    The measured update uses ordinary serial admission and delivery.
    """
    db.execute("INSERT INTO app.events SELECT i::text,'keys',0 FROM generate_series(0,%s) g(i)", (n - 1,))
    proofs = []
    await writer.execute("BEGIN READ ONLY")
    try:
        work = await (await writer.execute("SELECT *,mz_now()::text FROM work")).fetchall()
        assert len(work) == n
        for row in work:
            job = engine.Work(*row)
            (proof,) = await engine.invoke(writer, socket, app, job)
            proofs.append((job, proof))
    finally:
        await writer.execute("ROLLBACK")
    async with writer.transaction():
        await engine.insert(
            writer,
            "evaluations",
            [(p.eid, engine.node_key(j.owner, p.fn, p.args), p.fn, p.args, p.result) for j, p in proofs],
        )
        await engine.insert(writer, "witnesses", [(p.eid, *p.reads[0]) for j, p in proofs])
        await engine.insert(
            writer, "declarations", [(p.eid, *engine.legacy_declaration(p.declarations[0])) for j, p in proofs]
        )
        await engine.insert(writer, "attempts", [(j.owner, 1, p.eid, j.workflow, j.key, False) for j, p in proofs])
    accepted = db.execute("SELECT owner,seq FROM work WHERE action='publish'").fetchall()
    assert len(accepted) == n
    async with writer.transaction():
        await engine.insert(writer, "acceptances", accepted)
    requests = db.execute("""SELECT resource,seq,owner,kind,action,subkey,target,previous,receipt,
        budget,bucket,cost,meter,pool,reserve,mz_now()::text FROM provider_work""").fetchall()
    assert len(requests) == n
    async with writer.transaction():
        await engine.insert(writer, "operations", [(r[0], *r[:-1], int(r[-1])) for r in requests])
        await engine.insert(writer, "outcomes", [(r[0], json.dumps(r[0]), None, "fixture", r[0], 1) for r in requests])
    assert not db.execute("SELECT * FROM dispatch").fetchall()
    assert db.execute("SELECT count(*) FROM confirmed").fetchone() == (n,)


def scalar(db, query: LiteralString):
    return db.execute(query).fetchone()[0]


async def run(url, series, n, container, report):
    started = time.monotonic()
    with scratch(url) as db:
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.events(key text,series text,n int)")
        db.execute("CREATE VIEW app.jobs AS SELECT DISTINCT ON(key) * FROM app.events ORDER BY key,n DESC")
        db.execute("CREATE TABLE app.pages(id text,number int)")
        db.execute("INSERT INTO app.pages SELECT i::text,i FROM generate_series(0,511) g(i)")
        install(db, app)
        local = make_conninfo(url, dbname=db.info.dbname)
        version = scalar(db, "SELECT mz_version()")
        plans = {
            name: scalar(db, cast(LiteralString, query)).replace(db.info.dbname, "scratch")
            for name, query in [
                ("work", "EXPLAIN PLAN FOR SELECT * FROM work WHERE owner='decide:0'"),
                ("lookup", "EXPLAIN PLAN FOR SELECT eid,result FROM reusable WHERE node_key='key'"),
                ("subscribe", "EXPLAIN PLAN FOR SUBSCRIBE dispatch"),
                (
                    "repair",
                    "EXPLAIN PLAN FOR SELECT eid,pos,is_root,replacement,fn,args,result,bindings "
                    "FROM repair_path WHERE owner='decide:0' ORDER BY is_root",
                ),
            ]
        }
        startup = time.monotonic() - started
        async with await engine.connect(local) as writer, connection(app, batch_size=512) as socket:
            meter = Meter(socket)
            if series in ("keys", "fanout"):
                await seed(db, writer, socket, n)
            changes = Changes()
            task = asyncio.create_task(changes.stream(local))
            try:
                await changes.through(task, 0)
                await asyncio.sleep(1.5)
                baseline = arrangements(db)
                setup = time.monotonic() - started - startup
                counts.clear()
                before = cpu(container)
                wall = time.monotonic()
                proc = time.process_time()
                with instrument():
                    affected = n if series == "fanout" else 1
                    if series == "fanout":
                        db.execute(
                            "INSERT INTO app.events SELECT i::text,'keys',%s FROM generate_series(0,%s) g(i)",
                            (n, n - 1),
                        )
                    else:
                        db.execute("INSERT INTO app.events VALUES ('0',%s,%s)", (series, n))
                    for row in range(affected):
                        for _ in range(2000):
                            if not await engine.step(writer, cast(Any, meter), app, f"decide:{row}"):
                                break
                        else:
                            raise RuntimeError("work did not settle")
                clock = scalar(db, "SELECT mz_now()::text FROM installed")
                elapsed = time.monotonic() - wall
                python_cpu = time.process_time() - proc
                after = cpu(container)
                await changes.through(task, int(clock))
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            output = db.execute("SELECT value FROM workflow_outputs WHERE row_key='0'").fetchone()
            assert output == (n - 1 if series == "cursor" else n,), output
            assert not db.execute("SELECT * FROM dispatch").fetchall()
            if series in ("keys", "fanout"):
                assert counts["sends"] == counts["root_calls"] == affected
            if series in ("full", "agent"):
                assert counts["model_calls"] == n and counts["tools"] == n - 1
            await asyncio.sleep(1.5)
            end = arrangements(db)
            result = dict(
                series=series,
                n=n,
                version=version,
                python=platform.python_version(),
                plans=plans,
                startup_s=startup,
                setup_s=setup,
                work_s=elapsed,
                python_cpu_s=python_cpu,
                container_cpu_s=after - before if after is not None and before is not None else None,
                counts=dict(counts),
                wire=dict(meter.counts),
                subscription=dict(changes.diffs),
                volume=volume(db),
                baseline=baseline,
                end=end,
            )
            if series in ("agent", "full", "keys"):
                gc = time.monotonic()
                removed = 0
                while batch := await maintain(writer, limit=512):
                    removed += batch
                result["gc"] = dict(seconds=time.monotonic() - gc, identities=removed, volume=volume(db))
            assert sum(v for k, v in counts.items() if k.startswith("insert_")) == counts["write_rows"]
            with report.open("a") as f:
                print(json.dumps(result, default=int, sort_keys=True), file=f)
            print(series, n, round(elapsed, 2), dict(counts), dict(meter.counts), baseline, end, flush=True)


async def retention(url, n, report):
    """Measure the standing suffix while an earlier observation blocks the current attempt."""
    from tests.baseline.forest import lab
    from tests.engine.test_loops import app as forest, ran

    async with lab(url, forest, size=n) as (rows, edit, tick, drain), connection(forest, batch_size=n) as socket:
        worker = Meter(socket)
        samples = {}
        name = rows("SELECT current_database()")[0][0]
        with psycopg.connect(url, dbname=name, autocommit=True) as db:
            db.execute("SET search_path=mw")

            async def sample(phase):
                await asyncio.sleep(1.5)
                samples[phase] = dict(
                    arrangements=arrangements(db),
                    volume=volume(db),
                    candidates=scalar(db, "SELECT count(*) FROM candidates"),
                    callbacks=len(ran),
                    wire=dict(worker.counts),
                )
                ran.clear()
                worker.counts.clear()

            await drain(worker)
            assert ran == list(range(n))
            await sample("standing")
            edit({0: 0})
            assert await tick(worker)
            assert ran == [0]
            await sample("blocked")
            pos = n // 2 + 1
            edit({pos: 4})
            assert not rows("SELECT * FROM work")
            assert rows("SELECT provider FROM needed_calls") == [("permission",)]
            await sample("dormant_edit")
            edit({0: 2})
            await drain(worker)
            # Restoring the old input makes the first leaf reusable. Only
            # the edit inside the previously passive suffix needs Python.
            assert ran == [pos], ran
            positions = list(ran)
            await sample("resumed")
            samples["resumed"]["positions"] = positions
            await drain(worker, prune=True)
            assert not ran
            await sample("pruned")
            live = samples["standing"]["candidates"]
            assert samples["blocked"]["candidates"] == samples["dormant_edit"]["candidates"] == live + 2
            assert samples["pruned"]["volume"]["nodes"] == live
            result = dict(series="retention", n=n, version=scalar(db, "SELECT mz_version()"), samples=samples)
            with report.open("a") as f:
                print(json.dumps(result, default=int, sort_keys=True), file=f)
            print("retention", n, {k: v["candidates"] for k, v in samples.items()}, flush=True)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--container")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--series", default="agent,cursor,full,keys,fanout")
    parser.add_argument("--sizes", type=str)
    args = parser.parse_args()
    sizes = {
        "agent": [16, 32, 64],
        "full": [16, 32, 64],
        "cursor": [32, 64, 128, 256, 512],
        "keys": [1, 1001, 10000],
        "fanout": [16],
        "retention": [64, 512],
    }
    for series in args.series.split(","):
        for n in map(int, args.sizes.split(",")) if args.sizes else sizes[series]:
            url = os.getenv("MZ_URL", DEFAULT_URL)
            if series == "retention":
                await retention(url, n, args.output)
            else:
                await run(url, series, n, args.container, args.output)


if __name__ == "__main__":
    asyncio.run(main())
