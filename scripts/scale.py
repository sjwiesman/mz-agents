"""How many durable workflows can be in flight at once: parks cases in waves and measures each step.

    uv run python scripts/scale.py --engine ddir --waves 1000,4000,5000,10000
    uv run python scripts/scale.py --engine materialize --waves 1000,4000

Each case reads its order row, asks an observable, sends a notification, and then waits for a `go` signal: a
case parked mid-flight, holding its reads, its call's answer and its effect. Every wave starts its cases
in one write and waits until each has sent its notification and the runtime is idle. After each wave:

park_seconds        from the wave's write until every case of it is parked and the runtime idle
cases_per_second    the wave's cases over park_seconds
probe_ms            the median, over five, of starting a case that asks an observable and returns, to its result
memory_mb           resident memory: the ddir server, or the Materialize container, and this process,
                    which holds the runtime and the endpoint
idle_ticks          ddir only: ticks per second while nothing is written, which deadlines alone cause

After the last wave every parked case is signalled in one write, and finish_seconds is the time until all
have finished. Prints one JSON object per line.

With `--noop N` it measures what DBOS's queue benchmark measures instead: N workflows with no steps,
started in one durable write, and the time until every one has run and its result is sealed.
"""

from __future__ import annotations

import argparse
import json
import os
import resource
import statistics
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pydantic import BaseModel

from mz_workflows import Ctx, Workflow, action, observable, view


class Order(BaseModel):
    total: int


class Note(BaseModel):
    id: str


orders = view("scale.orders", key="id", row=Order)


@observable("scale.price")
async def price(total: int) -> int:
    raise NotImplementedError


@action("scale.notify", key=("id",))
async def notify(args: Note, idempotency_key: str) -> None: ...


parked = Workflow("scale_parked")


@parked.run
async def park(ctx: Ctx, inp: dict) -> str:
    order = ctx.rows(orders)[ctx.key]
    cents = await ctx.observe(price, order.total)
    await ctx.commit(notify, Note(id=ctx.key))
    reply = await ctx.signal("go")
    return f"{cents} {reply}"


# DBOS's benchmark workflow: no steps, nothing to read or call. Durable all the same: the start is
# written before the body runs, and the case's result is sealed after.
noop = Workflow("scale_noop")


@noop.run
async def nothing(ctx: Ctx, inp: dict) -> int:
    return 1


probe = Workflow("scale_probe")


@probe.run
async def ping(ctx: Ctx, inp: dict) -> int:
    return await ctx.observe(price, 1)


def rss_mb(pid: int) -> float:
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    return int(out or 0) / 1024


def self_mb() -> float:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (1024 * 1024) if sys.platform == "darwin" else peak / 1024


class Ddir:
    def __init__(self, concurrency: int | None, invoke_batch: int, fsync: bool) -> None:
        from mz_workflows.ddir.testing import DdirSimulation

        self.sim = DdirSimulation(
            parked,
            noop,
            probe,
            actions=[notify],
            observables=[price],
            views=[orders],
            time_scale=1,
            concurrency=concurrency,
            invoke_batch=invoke_batch,
            wal_sync=fsync,
        )

    def start(self, ids: list[str]) -> None:
        store_rows = []

        def rows(store: Any) -> list:
            cols = ["total"]
            for i in ids:
                store_rows.extend(store.world_rows("scale.orders", i, {"total": 100}, cols, []))
                store_rows.extend(store.record_start(parked.name, i, {}))
            return store_rows

        self.sim._write_with(rows)

    def start_noop(self, ids: list[str]) -> None:
        self.sim._write_with(lambda s: [r for i in ids for r in s.record_start(noop.name, i, {})])

    def done_noop(self) -> int:
        return sum(1 for wf, _, status, _ in self.sim._mirror("case_results") if wf == noop.name and status == 1)

    def signal(self, ids: list[str]) -> None:
        self.sim._write_with(lambda s: [r for i in ids for r in s.record_event(parked.name, i, "go", "ok")])

    def done(self) -> int:
        return sum(1 for wf, _, status, _ in self.sim._mirror("case_results") if wf == parked.name and status == 1)

    def memory(self) -> dict:
        return {"server": round(rss_mb(self.sim.server.process.pid)), "runtime": round(self_mb())}

    def idle_ticks(self) -> float:
        engine = self.sim.runtime.engine
        assert engine is not None, "the runtime has started"
        before = engine.ticks
        time.sleep(2)
        return (engine.ticks - before) / 2

    def close(self) -> None:
        self.sim.close()


CONTAINER = "mz-workflows-dev"  # The local Materialize's container; $MZ_CONTAINER overrides it.


class Materialize:
    def __init__(self) -> None:
        from mz_workflows.testing import Simulation

        self.sim = Simulation(parked, noop, probe, actions=[notify], observables=[price], views=[orders], time_scale=1)

    def start(self, ids: list[str]) -> None:
        for chunk in range(0, len(ids), 1000):
            part = ids[chunk : chunk + 1000]
            values = ", ".join(["(%s, '100'::jsonb)"] * len(part))
            self.sim._sql(f'INSERT INTO "scale"."orders" (id, total) VALUES {values}', part)
            values = ", ".join(["('scale_parked', %s, 'start', '{}'::jsonb, now())"] * len(part))
            self.sim._sql(f"INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES {values}", part)

    def start_noop(self, ids: list[str]) -> None:
        for chunk in range(0, len(ids), 1000):
            part = ids[chunk : chunk + 1000]
            values = ", ".join(["('scale_noop', %s, 'start', '{}'::jsonb, now())"] * len(part))
            self.sim._sql(f"INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES {values}", part)

    def done_noop(self) -> int:
        return self.sim._query("SELECT count(*) FROM finished WHERE workflow = 'scale_noop'")[0][0]

    def signal(self, ids: list[str]) -> None:
        for chunk in range(0, len(ids), 1000):
            part = ids[chunk : chunk + 1000]
            values = ", ".join(["('scale_parked', %s, 'event', 'go', '\"ok\"'::jsonb, now())"] * len(part))
            self.sim._sql(f"INSERT INTO facts (workflow, case_id, kind, name, payload, at) VALUES {values}", part)

    def done(self) -> int:
        return self.sim._query("SELECT count(*) FROM finished WHERE workflow = 'scale_parked'")[0][0]

    def memory(self) -> dict:
        out = (
            subprocess.run(
                [
                    "docker",
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{.MemUsage}}",
                    os.environ.get("MZ_CONTAINER", "mz-workflows-dev"),
                ],
                capture_output=True,
                text=True,
            )
            .stdout.split("/")[0]
            .strip()
        )
        return {"materialize": out, "runtime": round(self_mb())}

    def idle_ticks(self) -> None:
        return None

    def close(self) -> None:
        self.sim.close()


def wait(check: Any, what: str, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out waiting for {what}")
        time.sleep(0.05)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--engine", choices=["ddir", "materialize"], required=True)
    p.add_argument("--waves", default="1000,4000,5000", help="cases to add per wave, comma-separated")
    p.add_argument("--timeout", type=float, default=1800, help="seconds to wait for one wave")
    p.add_argument("--noop", type=int, default=0, help="instead of waves: start this many no-op cases at once")
    p.add_argument("--concurrency", type=int, default=None, help="ddir: handlers in flight per queue")
    p.add_argument("--invoke-batch", type=int, default=16, help="ddir: invocations per /invoke batch")
    p.add_argument("--no-fsync", action="store_true", help="ddir: do not fsync the log (diagnosis only)")
    p.add_argument("--shards", type=int, default=1, help="with --noop: split the cases over this many shards")
    p.add_argument("--at", type=float, default=0.0, help=argparse.SUPPRESS)  # A shard's start, in wall-clock seconds.
    p.add_argument("--first", type=int, default=0, help=argparse.SUPPRESS)  # A shard's first case number.
    args = p.parse_args()
    if args.shards > 1:
        shard_main(args)
        return
    run = Ddir(args.concurrency, args.invoke_batch, not args.no_fsync) if args.engine == "ddir" else Materialize()
    try:
        if args.noop:
            ids = [f"n{args.first + i}" for i in range(args.noop)]
            if args.at:
                time.sleep(max(0.0, args.at - time.time()))
            began = time.monotonic()
            run.start_noop(ids)
            started = time.monotonic() - began
            wait(lambda: run.done_noop() >= args.noop, f"{args.noop} no-op cases", args.timeout)
            took = time.monotonic() - began
            result = {
                "engine": args.engine,
                "noop": args.noop,
                "start_seconds": round(started, 2),
                "total_seconds": round(took, 2),
                "workflows_per_second": round(args.noop / took, 1),
                "memory_mb": run.memory(),
            }
            print(json.dumps(result))
            return
        run.sim.observable(price).returns(lambda total: total * 100)
        total = 0
        for size in [int(w) for w in args.waves.split(",")]:
            ids = [f"c{total + i}" for i in range(size)]
            began = time.monotonic()
            run.start(ids)
            total += size
            wait(lambda n=total: len(run.sim.action(notify).applied()) >= n, f"{total} notifications", args.timeout)
            run.sim.settle(timedelta(seconds=args.timeout))
            took = time.monotonic() - began
            probes = []
            for k in range(5):
                t = time.monotonic()
                run.sim.start(probe, f"p{total}-{k}").result(timedelta(seconds=120))
                probes.append((time.monotonic() - t) * 1000)
            print(
                json.dumps(
                    {
                        "engine": args.engine,
                        "parked": total,
                        "park_seconds": round(took, 2),
                        "cases_per_second": round(size / took, 1),
                        "probe_ms": round(statistics.median(probes), 1),
                        "memory_mb": run.memory(),
                        "idle_ticks": run.idle_ticks(),
                    }
                ),
                flush=True,
            )
        ids = [f"c{i}" for i in range(total)]
        began = time.monotonic()
        run.signal(ids)
        wait(lambda: run.done() >= total, f"{total} finished cases", args.timeout)
        print(
            json.dumps({"engine": args.engine, "finished": total, "finish_seconds": round(time.monotonic() - began, 2)})
        )
    finally:
        run.close()


def shard_main(args: argparse.Namespace) -> None:
    """Runs `--noop` cases over `--shards` shards, each its own process with its own engine and runtime, all
    starting at one wall-clock instant, and prints the throughput of the whole: every case over the time the
    slowest shard took."""
    per = args.noop // args.shards
    at = time.time() + 15  # Time for every shard to start its server and runtime.
    procs = [
        subprocess.Popen(
            [
                sys.executable,
                __file__,
                "--engine",
                args.engine,
                "--noop",
                str(per),
                "--first",
                str(i * per),
                "--at",
                str(at),
                "--invoke-batch",
                str(args.invoke_batch),
                *([] if args.concurrency is None else ["--concurrency", str(args.concurrency)]),
                *(["--no-fsync"] if args.no_fsync else []),
            ],
            stdout=subprocess.PIPE,
            text=True,
        )
        for i in range(args.shards)
    ]
    results = [json.loads(p.communicate()[0].strip().splitlines()[-1]) for p in procs]
    slowest = max(r["total_seconds"] for r in results)
    total = per * args.shards
    print(
        json.dumps(
            {
                "engine": args.engine,
                "noop": total,
                "shards": args.shards,
                "total_seconds": slowest,
                "workflows_per_second": round(total / slowest, 1),
                "per_shard": [r["workflows_per_second"] for r in results],
            }
        )
    )


if __name__ == "__main__":
    main()
