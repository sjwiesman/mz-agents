"""The endpoint `test_rolling_restart` serves from worker processes: each case observes, acts once, and
ends. The action appends its order and idempotency key to the file named by `$ROLLING_LOG`."""

from __future__ import annotations

import asyncio
import os

from pydantic import BaseModel

from mz_workflows import Ctx, Endpoint, Workflow, action, observable


class Note(BaseModel):
    id: str


@observable("rolling.price")
async def price(n: int) -> int:
    await asyncio.sleep(0.02)
    return n * 2


@action("rolling.notify", key=("id",))
async def notify(args: Note, idempotency_key: str) -> None:
    await asyncio.sleep(0.02)
    with open(os.environ["ROLLING_LOG"], "a") as f:
        f.write(f"{args.id} {idempotency_key}\n")


wf = Workflow("rolling")


@wf.run
async def run(ctx: Ctx, inp: dict) -> int:
    cents = await ctx.observe(price, inp["n"])
    await ctx.commit(notify, Note(id=ctx.case_id))
    return ctx.end(cents)


ENDPOINT = Endpoint([wf], actions=[notify], observables=[price], code_version="rolling")
