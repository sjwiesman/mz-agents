"""Measure the Python worker and the runtime's relay separately on the same traffic.

    uv run python -m scripts.measure_stream --children 512 4096 --repeat 5

A root asks for distinct children at a constant depth. `exhaust` is one assignment that runs out of
calls, so it ends without a result. `complete` follows the root through as many assignments as it needs
to return. Every assignment of the root starts from the top and asks again for the children that are
done, so the number of lookups grows with the square of the children.

The SDK and the relay first run together. The relay checks every fact, and a workload with the wrong
number of results is an error. Each side then runs alone on the recorded traffic, without sockets or
DDIR. Times and allocations come from different runs, because tracing slows the code down. The peaks are
those of tracemalloc, which does not see the native storage of protobuf.
"""

import argparse
import asyncio
import gc
import json
import platform
import time
import tracemalloc
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from importlib.metadata import version
from statistics import median
from typing import Any, cast

from pydantic import BaseModel

from mz_workflows import App, Ctx
from mz_workflows.sdk.worker import evaluate
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.codec import Tagged, Update
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.inputs import AssignmentId, CallEnd, Evaluation, Question, Stage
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
        # The offset gives every child arguments of the same length.
        await ctx.call(child, 10_000_000 + i)
    return True


BINDINGS = app.bindings
DEPLOYED = load(app.build_artifact())
OWNER = ("root", "k")
# Fix the workload across SDKs, even if their defaults change.
BUDGET = 128


@dataclass
class Run:
    """The traffic of one assignment. answers has None for a batch that gets no reply."""

    job: Evaluation
    batches: list[pb.Batch] = field(default_factory=list)
    answers: list[pb.Frame | None] = field(default_factory=list)
    peeks: list[list[Update]] = field(default_factory=list)
    finish: pb.Finish = field(default_factory=pb.Finish)

    @property
    def invoke(self) -> pb.Invoke:
        return pb.Invoke(owner=":".join(self.job.owner), fn=self.job.fn, args=self.job.args)


class Engine:
    """The part of DDIR that this workload needs. tests/ddir/test_budget.py compares the two.

    An answer can be reused once the assignment that computed it has finished.
    """

    def __init__(self):
        self.results: dict[Tagged, str] = {}
        self.ends: list[tuple[Tagged, Tagged]] = []
        self.peeks: list[list[Update]] = []

    async def peek(self, index: str, epoch: int, key: Any) -> list[Update]:
        assert index == "reuse", f"unexpected lookup in {index}"
        result = self.results.get(key[1])
        self.peeks.append([] if result is None else [Update(key, result)])
        return self.peeks[-1]

    async def put(self, stage: Stage):
        for channel, row in stage.rows:
            if channel == "end":
                _, _, site = cast(Any, row.value)
                self.ends.append((site.question, site.end))

    def publish(self) -> tuple[str, str] | None:
        """Accept the finished assignment, and return the call that its budget did not cover."""
        gap = None
        for question, end in self.ends:
            match CallEnd.of(end):
                case CallEnd.WORK_LIMIT:
                    # Only a call can end this way, so its question has a function and arguments.
                    gap = cast(tuple[str, str], question.payload)
                case CallEnd.RETURNED:
                    self.results[question] = cast(str, end.payload)
        self.ends.clear()
        return gap


class Script:
    """Repeat recorded lookups and discard what the relay stages."""

    def __init__(self, peeks: list[list[Update]]):
        self.peeks = iter(peeks)

    async def peek(self, *_: Any) -> list[Update]:
        return next(self.peeks)

    async def put(self, stage: Stage):
        pass


def relay_of(run: Run, engine: Engine | Script) -> Stream:
    return Stream(engine, DEPLOYED, run.job, engine)  # ty: ignore[invalid-argument-type]


async def record(children: int, budget: int = BUDGET, *, complete: bool = True) -> list[Run]:
    """Run the root once, or until it returns. The call that ran out of budget goes before the root."""
    engine = Engine()
    start = ("root", Row(count=children).model_dump_json())
    runs: list[Run] = []
    question = start
    while True:
        if len(runs) >= 2 * children + 1:
            raise AssertionError("the worker failed to finish the root after all child assignments")
        run = Run(Evaluation(AssignmentId(1, len(runs) + 1), OWNER, *question))
        runs.append(run)
        await _record(run, engine, budget)
        gap = engine.publish()
        # The engine knows a root by its owner and stores no arguments for it.
        if not complete or Question.ROOT("root") in engine.results:
            break
        question = gap or start
    found = describe(runs)
    expected = children + 1 if complete or children <= budget else budget
    if found["results"] != expected:
        raise AssertionError(f"expected {expected} results: {found}")
    return runs


async def _record(run: Run, engine: Engine, budget: int):
    engine.peeks = run.peeks
    stream = relay_of(run, engine)

    async def exchange(batch: pb.Batch) -> pb.Frame | None:
        found = await stream.batch(batch)
        assert found is None or isinstance(found, pb.Found)
        answer = None if found is None else pb.Frame(found=found)
        run.batches.append(batch)
        run.answers.append(answer)
        return answer

    run.finish = await evaluate(BINDINGS, run.invoke, exchange, run.job.id.epoch, budget)
    await stream.finish(run.finish)


def describe(runs: list[Run]) -> dict[str, int]:
    """Count the work in the traffic. Only an end with a result completes a call."""
    ends = Counter(
        fact.end.WhichOneof("outcome")
        for run in runs
        for batch in run.batches
        for fact in batch.facts
        if fact.HasField("end")
    )
    return {
        "assignments": len(runs),
        "results": ends["result"],
        "gaps": ends["gap"],
        "suspended": ends["suspended"],
        "facts": sum(run.finish.count for run in runs),
        "batches": sum(len(run.batches) for run in runs),
        "batch_bytes": sum(batch.ByteSize() for run in runs for batch in run.batches),
        "answer_bytes": sum(answer.ByteSize() for run in runs for answer in run.answers if answer is not None),
    }


async def worker(run: Run, budget: int):
    """The SDK with recorded answers."""
    answers = iter(run.answers)

    async def exchange(batch: pb.Batch) -> pb.Frame | None:
        return next(answers)

    finish = await evaluate(BINDINGS, run.invoke, exchange, run.job.id.epoch, budget)
    assert finish == run.finish and not list(answers), "the worker left its recording"


async def relay(run: Run, budget: int):
    """The relay with recorded batches and lookups. The budget belongs to the worker."""
    script = Script(run.peeks)
    stream = relay_of(run, script)
    for batch in run.batches:
        await stream.batch(batch)
    await stream.finish(run.finish)
    assert not list(script.peeks), "the relay left its recording"


async def measure(
    layer: Callable[[Run, int], Awaitable[None]], runs: list[Run], budget: int, repeat: int
) -> dict[str, Any]:
    async def once() -> float:
        start = time.perf_counter()
        for run in runs:
            await layer(run, budget)
        return (time.perf_counter() - start) * 1000

    await once()
    gc.collect()
    times = [await once() for _ in range(repeat)]
    gc.collect()
    tracemalloc.start()
    try:
        await once()
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return {"median_ms": round(median(times), 2), "ms": [round(ms, 2) for ms in times], "peak_bytes": peak}


def positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise ValueError("expected a positive number")
    return value


async def main(children: list[int], repeat: int):
    versions = {name: version(name) for name in ("greenlet", "protobuf", "pydantic")}
    print(json.dumps({"python": platform.python_version(), "platform": platform.platform(), **versions}))
    # One call over the budget is enough. Asking for more changes nothing in a single assignment.
    for workload, n in [("exhaust", BUDGET + 1), *(("complete", n) for n in children)]:
        runs = await record(n, complete=workload == "complete")
        print(json.dumps({"workload": workload, "children": n, "budget": BUDGET, **describe(runs)}), flush=True)
        for layer in (worker, relay):
            found = await measure(layer, runs, BUDGET, repeat)
            print(json.dumps({"workload": workload, "children": n, "layer": layer.__name__, **found}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--children", type=positive, nargs="+", default=[512, 4096], help="Sizes to complete")
    parser.add_argument("--repeat", type=positive, default=5, help="Timed runs after one warmup")
    options = parser.parse_args()
    asyncio.run(main(options.children, options.repeat))
