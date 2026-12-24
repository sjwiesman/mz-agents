"""The application of the live check, and a worker for it on the Python SDK.

The embedded workers bind the same declarations to callbacks of their own. This worker takes the same
two arguments as they do, so it shows that the check passes without the Rust core:

    uv run --locked python -m tests.conformance.embedded.reference <artifact-path> <websocket-address>
"""

import asyncio
import sys
from pathlib import Path

from pydantic import BaseModel

from mz_workflows import App, Ctx
from mz_workflows.sdk.worker import serve
from tests.protocol import traces


class Order(BaseModel):
    zone: str


class Rate(BaseModel):
    price: int


# The declarations of tests/protocol/traces.py without its action, which phase 1 cannot serve.
app = App("traces")
orders = app.view("app.orders", "id", Order)
rates = app.view("app.rates", "zone", Rate)


@app.compute(uses=[rates])
async def price(ctx: Ctx, zone: str) -> int:
    rate = ctx.read(rates, zone)
    return rate.price if rate else 0


@app.workflow(over=orders, uses=[price])
async def total(ctx: Ctx, order: Order) -> int:
    first = await ctx.call(price, order.zone)
    return first + await ctx.call(price, order.zone)


def main() -> None:
    path, address = sys.argv[1:]
    artifact = Path(path).read_bytes()
    for known in (app, traces.app):
        if known.build_artifact() == artifact:
            asyncio.run(serve(known, address))
            return
    sys.exit("unknown artifact")


if __name__ == "__main__":
    main()
