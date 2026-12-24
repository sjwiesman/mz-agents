"""What the shipping application declares, the same as sdk-java/example/shipping/Shipping.java.

Loading this module needs no carrier and no connection. export.sh runs it to write the artifact.
"""

import sys
from datetime import timedelta
from pathlib import Path

from mz_sdk_python.declarations import Action, Application, Compute, Pool, View, Workflow, build
from pydantic import BaseModel


class Order(BaseModel, frozen=True):
    id: str
    zone: str
    boxes: int


class Rate(BaseModel, frozen=True):
    price: int


ORDERS = View("app.orders", Order, "id")
RATES = View("app.rates", Rate, "zone")

# The trucks have room for five boxes in total.
TRUCKS = Pool("trucks", 5)

# The price of an order in its zone.
QUOTE = Compute("quote", Order, int, reads=(RATES,))

# Books a truck. The receipt is its number.
BOOK = Action(
    "book",
    Order,
    str,
    key="id",
    timeout=timedelta(seconds=5),
    lookup_every=timedelta(seconds=30),
    limited_by=(TRUCKS,),
)

SHIP = Workflow("ship", ORDERS, str, calls=(QUOTE,), commits=(BOOK,))

# The workflow brings in everything it uses.
APPLICATION = Application("shipping-1", (SHIP,))


def main() -> None:
    (path,) = sys.argv[1:]
    artifact = build(APPLICATION)
    Path(path).write_bytes(artifact.data)
    print(artifact.fingerprint)


if __name__ == "__main__":
    main()
