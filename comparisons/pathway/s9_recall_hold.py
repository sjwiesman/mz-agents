"""S9. Hold every recalled order, for as long as it is recalled.

`recalled_orders` is the set of holds. `maintain` holds an order when its row
is inserted and releases it when the row is retracted. A row that returns is a
new insertion, and the ledger gives it the next issue, so its hold has a new
idempotency key. The mail goes with the hold, once per issue.

An update of `customer_id` is a retraction and an insertion in one batch, in
either order. Insertion first keeps the hold. Retraction first releases and
holds again, and mails the new address.
"""

from __future__ import annotations

from comparisons.common.services import mail, warehouse
from comparisons.pathway.app import Ledger, Sources, maintain


def wire(src: Sources, ledger: Ledger) -> None:
    async def hold(row: dict, key: str) -> None:
        await warehouse.hold(row["order_id"], key)
        await mail.send(row["customer_id"], "Your order is on hold", "A product in your order was recalled.")

    async def release(row: dict, key: str) -> None:
        await warehouse.release(row["order_id"], key)

    maintain(src.recalled_orders, ledger, "hold", lambda r: r["order_id"], hold, release)
