"""Whole worker connections, and the application that they belong to.

traces.json has the frames of each connection in order, as ProtoJSON with the field names of the schema.
Each one names the side that sends it. They are worked out by hand from docs/protocol.md, and no command
regenerates them. To replay one, send the frames of the runtime and compare those of the worker as
messages. `$fingerprint` stands for the ID of the artifact, which this command writes and prints:

    uv run mz-workflows-sdk build tests.protocol.traces:app --out traces.pb
"""

import json
from pathlib import Path

from google.protobuf.json_format import ParseDict
from pydantic import BaseModel

from mz_workflows import App, Ctx
from mz_workflows_contracts.protocol import runtime_pb2 as pb

type Trace = list[tuple[str, pb.Frame]]


class Order(BaseModel):
    zone: str


class Rate(BaseModel):
    price: int


app = App("traces")
orders = app.view("app.orders", "id", Order)
rates = app.view("app.rates", "zone", Rate)


@app.compute(uses=[rates])
async def price(ctx: Ctx, zone: str) -> int:
    rate = ctx.rows(rates).get(zone)
    return rate.price if rate else 0


@app.workflow(over=orders, uses=[price])
async def total(ctx: Ctx, order: Order) -> int:
    first = await ctx.call(price, order.zone)
    return first + await ctx.call(price, order.zone)


@app.workflow(over=orders, uses=[rates])
async def need(ctx: Ctx, order: Order) -> int:
    """Look first and then wait, so that the frames are the same in every language."""
    found = ctx.rows(rates).get(order.zone)
    return (found or ctx.rows(rates)[order.zone]).price


@app.action(key="self")
async def book(zone: str) -> str:
    raise AssertionError("no trace asks for the provider")


@app.workflow(over=orders, commit=[book])
async def ship(ctx: Ctx, order: Order) -> str:
    return await ctx.commit(book, order.zone)


def unnamed(raw: bytes) -> pb.Frame:
    """A frame of a worker, without what its hello says about the language and the code."""
    frame = pb.Frame.FromString(raw)
    if frame.HasField("hello"):
        frame.hello.ClearField("language")
        frame.hello.ClearField("code")
    return frame


def traces() -> dict[str, Trace]:
    cases = json.loads(Path(__file__).with_name("traces.json").read_text(encoding="utf-8"))
    return {name: [_frame(*item) for step in steps for item in step.items()] for name, steps in cases.items()}


def _frame(side: str, data: dict) -> tuple[str, pb.Frame]:
    frame = ParseDict(data, pb.Frame())
    if frame.HasField("hello") and frame.hello.manifest == "$fingerprint":
        frame.hello.manifest = app.fingerprint
    return side, frame
