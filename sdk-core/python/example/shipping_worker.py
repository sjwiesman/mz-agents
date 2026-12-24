"""The code of the shipping application, the same as sdk-java/example/shipping/ShippingApp.java.

ship.sh starts this with the path of the artifact, the address of a runtime and the path of a log, which
stands in for a carrier.
"""

import signal
import sys
from pathlib import Path
from typing import Protocol

from example.shipping import BOOK, RATES, TRUCKS, Order
from mz_sdk_python import ActionContext, Context, EffectRefused, EffectUnknown, Worker


class Declined(Exception):
    """The carrier will not take the order."""


class Carrier(Protocol):
    """The client of an existing service."""

    def reserve(self, request: ActionContext, order: Order) -> str:
        """Book a truck and return its number, or raise Declined."""
        ...

    def find(self, request: ActionContext) -> str | None:
        """Find an earlier booking."""
        ...


class LogCarrier:
    """Books by adding the operation ID to a file, one line for each call of reserve.

    Workers in several processes can share the file, and it shows a repeated booking as a repeated line.
    """

    def __init__(self, path: Path):
        self.path = path

    def reserve(self, request: ActionContext, order: Order) -> str:
        with self.path.open("a", encoding="utf-8") as log:
            log.write(f"{request.id}\n")
        return self._truck(request)

    def find(self, request: ActionContext) -> str | None:
        booked = self.path.exists() and request.id in self.path.read_text(encoding="utf-8").splitlines()
        return self._truck(request) if booked else None

    def _truck(self, request: ActionContext) -> str:
        return f"truck-{request.key}"


def shipping(carrier: Carrier) -> Worker:
    """Bind the declarations to this code and a carrier."""
    worker = Worker()

    @worker.compute
    def quote(ctx: Context, order: Order) -> int:
        rate = ctx.read(RATES, order.zone)
        if rate is None:
            raise LookupError(f"no rate for zone {order.zone}")
        return rate.price * order.boxes

    @worker.workflow
    def ship(ctx: Context, order: Order) -> str:
        price = ctx.call(quote, order)
        try:
            truck = ctx.commit(BOOK, order).await_result()
        except EffectRefused:
            return "declined"
        return f"{truck}/{price}"

    def book(request: ActionContext, order: Order) -> str:
        # Any other error leaves the outcome unknown, because the carrier may have the booking.
        try:
            return carrier.reserve(request, order)
        except Declined as declined:
            raise EffectRefused(str(declined)) from declined

    def find(request: ActionContext, order: Order) -> str:
        # A missing booking proves nothing, because the request can still arrive.
        truck = carrier.find(request)
        if truck is None:
            raise EffectUnknown("not listed yet")
        return truck

    worker.action(BOOK, apply=book, lookup=find, rules=lambda order: [TRUCKS.take("all", order.boxes)])
    return worker


def main() -> None:
    path, url, log = sys.argv[1:]
    # Exiting through an exception unwinds the callbacks and closes the socket.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    shipping(LogCarrier(Path(log))).serve(Path(path).read_bytes(), url)


if __name__ == "__main__":
    main()
