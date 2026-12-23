"""Small jobs cannot starve a large one, and repeated failures pause the farm."""

import asyncio
from collections import defaultdict
from datetime import timedelta

from pydantic import BaseModel, PositiveInt

from mz_workflows import App, Ctx, EffectFailed, wait_for


class Job(BaseModel):
    id: str
    gpus: PositiveInt


app = App("renders")
jobs = app.view("app.jobs", "key", Job)
farm = app.pool("gpus", limit=4, reusable=True)
failures = app.counter("failures", window=timedelta(seconds=5))

# The demo's render farm stands in for an external service. A job runs until
# the demo sets its result.
started: list[str] = []
finished: defaultdict[str, asyncio.Future] = defaultdict(lambda: asyncio.get_running_loop().create_future())


def room_to_run(job: Job):
    yield farm.take("studio", job.gpus)
    yield wait_for(failures.count("studio") <= 1)
    yield failures.add("studio", when="failed")


@app.action(key=lambda job: job.id, rules=room_to_run)
async def render(job: Job) -> str:
    started.append(job.id)
    if not await finished[job.id]:
        raise EffectFailed("render crashed")
    return job.id


@app.workflow(over=jobs, commit=[render])
async def produce(ctx: Ctx, job: Job) -> str:
    try:
        await ctx.commit(render, job)
        return "rendered"
    except EffectFailed:
        return "crashed"
