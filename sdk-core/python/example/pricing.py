"""A worker for the application `traces`: the price of an order, asked for twice.

The declarations are in tests/conformance/embedded/reference.py. run.sh starts this with the path of their
artifact and the address of a runtime.
"""

import signal
import sys
from pathlib import Path

from mz_sdk_python import Context, View, Worker
from pydantic import BaseModel


class Order(BaseModel):
    zone: str


class Rate(BaseModel):
    price: int


rates = View("app.rates", Rate)
worker = Worker()


@worker.compute
def price(ctx: Context, zone: str) -> int:
    rate = ctx.read(rates, zone)
    return rate.price if rate else 0


@worker.workflow
def total(ctx: Context, order: Order) -> int:
    # The core remembers the first answer, so the second call sends no request.
    return ctx.call(price, order.zone) + ctx.call(price, order.zone)


def main() -> None:
    path, url = sys.argv[1:]
    # Exiting through an exception unwinds the callbacks and closes the socket.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    worker.serve(Path(path).read_bytes(), url)


if __name__ == "__main__":
    main()
