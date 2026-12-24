"""Measure Python allocation peaks at fixed depth as the number of completed siblings grows."""

import asyncio
import gc
import time
import tracemalloc

from pydantic import BaseModel

from mz_workflows import App, Ctx
from mz_workflows.sdk.worker import evaluate
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.inputs import AssignmentId, Evaluation
from mz_workflows_runtime.stream import Stream


class Row(BaseModel):
    count: int


app = App("siblings")
rows = app.view("app.rows", "id", Row)


@app.compute()
async def child(ctx: Ctx, key: int) -> bool:
    return True


@app.workflow(over=rows, uses=[child])
async def root(ctx: Ctx, row: Row) -> bool:
    for i in range(row.count):
        await ctx.call(child, 10_000_000 + i)
    return True


class Sink:
    peeks = 0
    staged = 0

    async def peek(self, *args):
        self.peeks += 1
        return []

    async def put(self, stage):
        self.staged += len(stage.rows)


async def worker(n):
    frames = size = 0

    async def exchange(batch):
        nonlocal frames, size
        frames += 1
        size += batch.ByteSize()
        if batch.facts[-1].HasField("lookup"):
            return pb.Frame(found=pb.Found(reference=pb.Reference(occurrence=str(batch.first))))

    invoke = pb.Invoke(owner="root:k", fn="root", args=Row(count=n).model_dump_json())
    result = await evaluate(app, invoke, exchange, 1)
    assert result.count == 2 * n + 1
    return {"batches": frames, "batch_bytes": size}


async def relay(n):
    sink = Sink()
    job = Evaluation(AssignmentId(1, 1), ("root", "k"), "root", Row(count=n).model_dump_json())
    deployed = load(app.build_artifact())
    stream = Stream(sink, deployed, job, sink)  # ty: ignore[invalid-argument-type]
    end = pb.Fact(end=pb.End(result="true"))
    for i in range(n):
        call = pb.Fact(lookup=pb.Lookup(caller="root", fn="child", args=f"[{10_000_000 + i}]"))
        await stream.batch(pb.Batch(first=2 * i + 1, facts=[call]))
        await stream.batch(pb.Batch(first=2 * i + 2, facts=[end]))
        assert len(stream.stack) == 1
    await stream.batch(pb.Batch(first=2 * n + 1, facts=[end]))
    await stream.finish(pb.Finish(count=2 * n + 1))
    assert not stream.stack and not stream.rows
    return {"peeks": sink.peeks, "staged": sink.staged}


async def main():
    for run in (worker, relay):
        await run(512)
        for n in (512, 4096, 16384):
            gc.collect()
            tracemalloc.start()
            start = time.perf_counter()
            metrics = await run(n)
            elapsed = time.perf_counter() - start
            _, peak = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            print(run.__name__, n, {"peak_bytes": peak, "ms": round(elapsed * 1000), **metrics})


if __name__ == "__main__":
    asyncio.run(main())
