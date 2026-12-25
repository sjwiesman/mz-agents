"""The shipping application on the Python SDK, and the Python worker of `mixed`.

It builds the same artifact as the Java and TypeScript examples, so the workers can share jobs. With only
a path it writes the artifact there and prints its fingerprint. With an address and a log it serves the
artifact at that path.

    uv run --locked python -m tests.conformance.embedded.shipping <artifact-path>
    uv run --locked python -m tests.conformance.embedded.shipping <artifact-path> <websocket-address> <log-path>
"""

import asyncio
import os
import sys
from datetime import timedelta
from pathlib import Path

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx, EffectFailed, EffectUnknown
from mz_workflows.sdk.worker import serve
from mz_workflows_contracts import application_id


class Order(BaseModel):
    id: str
    zone: str
    boxes: int


class Rate(BaseModel):
    price: int


def shipping(log: Path) -> App:
    """Declare the application. Its carrier is a log with one operation ID for each booking.

    Declaring it does not touch the log. Workers can share one, and a repeated booking is a repeated line.
    """
    app = App("shipping-1")
    orders = app.view("app.orders", "id", Order)
    rates = app.view("app.rates", "zone", Rate)
    # The trucks have room for five boxes in total.
    trucks = app.pool("trucks", limit=5)

    @app.compute(uses=[rates])
    async def quote(ctx: Ctx, order: Order) -> int:
        rate = ctx.read(rates, order.zone)
        if rate is None:
            raise LookupError(f"no rate for zone {order.zone}")
        return rate.price * order.boxes

    def room(order: Order):
        yield trucks.take("all", order.boxes)

    @app.action(key="id", timeout=timedelta(seconds=5), rules=room)
    async def book(ctx: ActionCtx, order: Order) -> str:
        with log.open("a", encoding="utf-8") as lines:
            lines.write(f"{ctx.id}\n")
        return f"truck-{ctx.key}"

    @book.lookup(every=timedelta(seconds=30))
    async def find(ctx: ActionCtx, order: Order) -> str:
        if log.exists() and ctx.id in log.read_text(encoding="utf-8").splitlines():
            return f"truck-{ctx.key}"
        # A missing booking proves nothing, because the request can still arrive.
        raise EffectUnknown("not listed yet")

    @app.workflow(over=orders, uses=[quote], commit=[book])
    async def ship(ctx: Ctx, order: Order) -> str:
        price = await ctx.call(quote, order)
        try:
            truck = await ctx.commit(book, order)
        except EffectFailed:
            return "declined"
        return f"{truck}/{price}"

    return app


def main() -> None:
    match sys.argv[1:]:
        case [path]:
            artifact = shipping(Path(os.devnull)).build_artifact()
            Path(path).write_bytes(artifact)
            print(application_id(artifact))
        case [path, address, log]:
            app = shipping(Path(log))
            if app.build_artifact() != Path(path).read_bytes():
                sys.exit("the artifact is not the one that this application builds")
            asyncio.run(serve(app, address))
        case _:
            sys.exit("usage: shipping <artifact-path> [<websocket-address> <log-path>]")


if __name__ == "__main__":
    main()
