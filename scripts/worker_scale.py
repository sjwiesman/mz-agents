"""Whether CPU-bound invocations per second scale with worker processes, and whether a fetch-heavy
workload keeps the workers busy within the global invoke cap.

    uv run python scripts/worker_scale.py --workers 1,2,4,8,16 --seconds 10
    uv run python scripts/worker_scale.py --workers 4 --cpu-ms 0.25 --fetch-ms 6.2 --cap 64

For each worker count it starts the runtime's listener and dispatcher in this process, and
`mz-workflows serve scripts.worker_scale:ENDPOINT --workers N` as a child. Lanes lease an invoke credit
and send an invocation whose body spends about `--cpu-ms` of CPU and reads nothing, for `--seconds`. No
engine is involved, so the dispatcher, the adaptive invoke limit and the workers are all that is measured.
With `--fetch-ms`, the body also reads one row it is not sent: each invocation fetches it, and the runtime
answers after `--fetch-ms`, as a read of the engine would. `--cap` is the global invoke cap (default: the
lanes). Prints one JSON object per worker count: invocations per second, its ratio to one worker, the
share of each worker's time spent in the body's loop (`body_cpu`) and on any CPU work (`worker_cpu`, from
/proc where there is one), the most invocations in flight at once against the cap, and the adaptive invoke
limit each connection settled at.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pydantic import BaseModel  # noqa: E402

from mz_workflows import Workflow, view  # noqa: E402
from mz_workflows.sdk import Endpoint  # noqa: E402

LOOPS = int(os.environ.get("WORKER_SCALE_LOOPS", "0"))  # Set by the driver from --cpu-ms.
CPU_MS = 0.0

wf = Workflow("w")


@wf.run
def burn(ctx, inp) -> int:
    x = 0
    for i in range(LOOPS):
        x += i * i
    return ctx.end(x & 1)


class Cell(BaseModel):
    v: int


cells = view("scale.cells", key="id", row=Cell)
fetching = Workflow("f")


@fetching.run
def read_then_burn(ctx, inp) -> int:
    v = ctx.rows(cells, fields=("v",)).get(ctx.case_id).v
    x = 0
    for i in range(LOOPS):
        x += i * i
    return ctx.end((x & 1) + v)


ENDPOINT = Endpoint([wf, fetching], views=[cells], code_version="scale")


def cpu_seconds(pids: list[int]) -> float | None:
    """The CPU time the processes `pids` used so far, from /proc, or None where there is no /proc."""
    total = 0
    try:
        for pid in pids:
            fields = Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()
            total += int(fields[11]) + int(fields[12])  # utime and stime, in clock ticks.
    except OSError:
        return None
    return total / os.sysconf("SC_CLK_TCK")


def loops_for(cpu_ms: float) -> int:
    """The loop count that takes about `cpu_ms` of CPU in this interpreter."""
    n = 200_000
    t = time.process_time()
    x = 0
    for i in range(n):
        x += i * i
    return max(1, int(n * cpu_ms / ((time.process_time() - t) * 1000)))


async def measure(workers: int, seconds: float, lanes_per_worker: int, fetch_ms: float, cap: int | None) -> dict:
    import importlib

    from mz_workflows.protocol.v2 import pb
    from mz_workflows.protocol.v2.codec import SentInvoke
    from mz_workflows.runtime.dispatch import Dispatcher, Kind, serve_invocation
    from mz_workflows.runtime.listener import listen, port_of
    from mz_workflows.runtime.registry import Registry

    # The manifest the workers send, built from the module they import, not from `__main__`.
    endpoint = importlib.import_module("scripts.worker_scale").ENDPOINT
    lanes = workers * lanes_per_worker
    cap = cap or lanes
    d = Dispatcher(Registry([endpoint.manifest()]).pool_of, limits={Kind.INVOKE: cap})
    server = await listen(d, "127.0.0.1", 0)
    url = f"ws://127.0.0.1:{port_of(server)}"
    child = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "mz_workflows.cli",
            "serve",
            "scripts.worker_scale:ENDPOINT",
            "--runtime",
            url,
            "--workers",
            str(workers),
            "--log-level",
            "warning",
        ],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
    )
    pool = endpoint.code_version
    try:
        deadline = time.monotonic() + 60
        while sum(not c.closed for c in d.pools.get(pool, ())) < workers:
            if time.monotonic() > deadline or child.poll() is not None:
                raise RuntimeError(f"{workers} workers did not connect")
            await asyncio.sleep(0.05)

        def invoke(case: str) -> pb.Invoke:
            return pb.Invoke(
                invocation_id=str(uuid.uuid4()),
                code_version=pool,
                workflow="w",
                case_id=case,
                reason="scale",
                read_at=1,
                values=[pb.Entry(key=f"input:w/{case}", value=b"null")],
            )

        done = peak = 0
        stop = time.monotonic() + seconds

        async def fetch(keys: list[str]) -> dict[str, str]:
            await asyncio.sleep(fetch_ms / 1000)
            return dict.fromkeys(keys, "1")

        async def lane(k: int) -> None:
            nonlocal done
            case = f"c{k}"
            msg = invoke(case)
            while time.monotonic() < stop:
                lease = await d.lease(pool, Kind.INVOKE)
                assert lease is not None  # No timeout: it waits for one.
                if fetch_ms:
                    sent = SentInvoke(
                        invocation_id=str(uuid.uuid4()),
                        code_version=pool,
                        workflow="f",
                        case_id=case,
                        reason="scale",
                        read_at=1,
                        values={f"input:f/{case}": "null"},
                        absent=frozenset(),
                        timers={},
                    )
                    try:
                        await serve_invocation(lease, sent, fetch)
                    finally:
                        lease.release()
                else:
                    msg.invocation_id = str(uuid.uuid4())
                    await d.send(lease, msg)
                done += 1

        async def sample() -> None:
            nonlocal peak
            while time.monotonic() < stop:
                peak = max(peak, d.invokes())
                await asyncio.sleep(0.002)

        warm = time.monotonic()
        stop = warm + 2  # Lets the adaptive limits settle.
        await asyncio.gather(*(lane(k) for k in range(lanes)))
        done = 0
        pids = [int(c.worker.rpartition(":")[2].partition("/")[0]) for c in d.pools.get(pool, ()) if not c.closed]
        used = cpu_seconds(pids)
        start = time.monotonic()
        stop = start + seconds
        await asyncio.gather(sample(), *(lane(k) for k in range(lanes)))
        elapsed = time.monotonic() - start
        after = cpu_seconds(pids)
        worker_cpu = None if used is None or after is None else round((after - used) / elapsed / workers, 2)
        limits = sorted(c.invoke.value for c in d.pools.get(pool, ()) if not c.closed)
        per_second = done / elapsed
        return {
            "workers": workers,
            "per_second": round(per_second, 1),
            "body_cpu": round(per_second * CPU_MS / 1000 / workers, 2),
            "worker_cpu": worker_cpu,
            "peak_in_flight": peak,
            "cap": cap,
            "invoke_limits": limits,
            "window_us": [  # Mean queued, cpu and wait per answer in each connection's limit window.
                [round(x / max(1, len(c.invoke._answers))) for x in (c.invoke._queued, c.invoke._cpu, c.invoke._wait)]
                for c in d.pools.get(pool, ())
                if not c.closed
            ],
        }
    finally:
        child.terminate()
        try:
            child.wait(30)
        except subprocess.TimeoutExpired:
            child.kill()
        server.close()
        await server.wait_closed()
        await d.close()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--workers", default="1,2,4,8", help="worker counts, comma-separated")
    p.add_argument("--seconds", type=float, default=10.0)
    p.add_argument("--cpu-ms", type=float, default=2.0, help="CPU per invocation")
    p.add_argument("--fetch-ms", type=float, default=0.0, help="each invocation fetches one row, answered after this")
    p.add_argument("--cap", type=int, default=None, help="the global invoke cap (default: the lanes)")
    p.add_argument("--lanes-per-worker", type=int, default=8)
    p.add_argument("--no-queue-guard", action="store_true", help="let invoke limits rise however long answers queue")
    a = p.parse_args()
    global CPU_MS
    CPU_MS = a.cpu_ms
    if a.no_queue_guard:
        from mz_workflows.runtime.limits import InvokeLimit

        tick = InvokeLimit.tick

        def unguarded(self: InvokeLimit, now: float) -> bool:
            queued, self._queued = self._queued, 0
            try:
                return tick(self, now)
            finally:
                self._queued = queued

        InvokeLimit.tick = unguarded
    os.environ["WORKER_SCALE_LOOPS"] = str(loops_for(a.cpu_ms))
    os.environ["MZ_WORKFLOWS_BUILD"] = "worker-scale"  # One build for this process and the workers.
    base = None
    for n in (int(x) for x in a.workers.split(",")):
        r = asyncio.run(measure(n, a.seconds, a.lanes_per_worker, a.fetch_ms, a.cap))
        base = base or r["per_second"]
        r["speedup"] = round(r["per_second"] / base, 2)
        print(json.dumps(r), flush=True)


if __name__ == "__main__":
    main()
