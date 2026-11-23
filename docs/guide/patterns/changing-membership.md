# Fan out over a changing set

This recipe runs one case for every member of a set that changes over time, and releases what a member held when it leaves the set. It is for developers who would otherwise write a consumer that starts one workflow per new row, signals it when the row goes away, and reconciles in a loop.

## The problem

The quality team keeps a table of recalled orders, `quality.recalled_orders`, one row per order while it is recalled. While an order is on the list, the warehouse must hold its shipment and the customer must be told. When the row is deleted, the hold must be released. An order can be recalled, released, and recalled again.

## The code

```python
from datetime import timedelta

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Idempotent, Retry, Workflow, action, view
from support.clients import warehouse
from support.common import DAY, Email, send_mail

RECALL_WINDOW = timedelta(days=365)


class Recalled(BaseModel):
    customer_id: str
    since: str  # When this recall started, as the quality team records it.


recalled_orders = view("quality.recalled_orders", key="order_id", row=Recalled)


class Hold(BaseModel):
    order_id: str


@action("warehouse.release", key=("order_id",), settle=timedelta(seconds=30), idempotency=Idempotent(ttl=DAY))
async def release(args: Hold, idempotency_key: str) -> None:
    await warehouse.release(args.order_id, idempotency_key=idempotency_key)


@action(
    "warehouse.hold",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    undo=release,
)
async def hold(args: Hold, idempotency_key: str) -> None:
    await warehouse.hold(args.order_id, idempotency_key=idempotency_key)


wf = Workflow("recall_hold", cases=recalled_orders)


@wf.run
async def hold_order(ctx: Ctx, r: Recalled) -> str:
    ctx.keep_open(RECALL_WINDOW)
    order_id = ctx.key
    await ctx.act(hold, Hold(order_id=order_id))
    ctx.act(send_mail, Email(
        ref=order_id,
        purpose=f"recall:{r.since}",  # One notice per recall, not one per order.
        customer_id=r.customer_id,
        subject="Your order is on hold",
        body="A product in your order was recalled. We are holding the shipment.",
    ))
    return "held"


ENDPOINT = Endpoint([wf], actions=[hold, release, send_mail], views=[recalled_orders], code_version="recall-1")
```

`Workflow("recall_hold", cases=recalled_orders)` makes the table the set of cases. Each row starts a case whose case ID is the row's key and whose input is the row. Deleting the row removes the case. Everything the case owned that was confirmed becomes an orphan, and the hold's declared `undo=release` releases it. There is no code for "the order left the list". See [Ownership](../concepts/ownership.md) and [Undo](../concepts/undo.md).

`ctx.keep_open(RECALL_WINDOW)` keeps the case open, so it keeps reading its row and stays a member of the set. Without it the body returns, the case is sealed, and a sealed case stands whatever its source rows say: deleting the row would release nothing.

## When the data changes

| The recall row | What happens |
|---|---|
| Is inserted | A case starts. The hold is sent once its settle window passes, then the notice. |
| Is deleted after the hold | The case is removed. The hold is an orphan, and `release` is sent once. |
| Is deleted before the hold is sent | The hold is withdrawn. Nothing reaches the warehouse. |
| Is deleted during the hold call | The hold completes, then `release` is sent. |
| Is deleted and inserted again with no time between | The hold stays. Nothing is sent. |
| Is deleted, the hold is released, and the order is recalled again | The case exists again, and its run declares the hold again. The engine released the hold, not this case, so the declaration reads the hold's next issue and the order is held once more. The new `since` gives a new notice. |
| Is recalled again with exactly the same row as before | The same as the row above. The hold runs again. Only the notice depends on `since`, and with an identical `since` it is the notice already sent, so it is not sent again. |
| Changes `customer_id` | The body runs again. The hold is the same effect and is not repeated. The notice has other arguments under the same business key, which the notice already sent holds, so it is never sent. |
| Stays past the 365-day window | The case is sealed. Deleting the row afterwards releases nothing. |

## Pitfalls

- **Keep the case open as long as membership matters.** A sealed case owns what its sealed run declared, permanently. Choose a `keep_open` window longer than any membership, or use `ctx.keep_open(until=...)` with a deadline taken from the row.
- **Only compensated effects run again.** The hold comes back on a second recall because its undo compensated it, and `hold` keeps the default `redo_after_undo=True`. An effect with no undo, such as a mail, that was orphaned and is declared again is the same confirmed effect and is not sent again. Put what distinguishes one membership period from the next, here `since`, into the arguments of effects that must repeat.
- **Flapping is absorbed, not replayed.** A row deleted and re-inserted inside the hold's settle window sends nothing. If the warehouse must see every transition, this is the wrong tool. Read a log of recall events instead.
- **Keep the business key stable.** The case's own key, `order_id`, is the hold's business key. If the hold's arguments carried a field that changes while the order is recalled, each change would declare another version of the key. The confirmed hold keeps the key, so the new version is never sent, and awaiting it raises `EffectSupersededError`.

## See also

- [Ownership](../concepts/ownership.md), [Undo](../concepts/undo.md), [Acceptance and seals](../concepts/acceptance-and-seals.md)
- [Track a policy with an entitlement](tracked-entitlement.md), the same shape for one long-lived case
- [Reference](../reference/index.md) for `Workflow(cases=)`, `ctx.keep_open` and `@action(undo=)`
