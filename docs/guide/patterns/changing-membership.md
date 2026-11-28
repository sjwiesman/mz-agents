# Fan out over a changing set

This recipe runs one case for every member of a set that changes over time, and releases what a member held when it leaves the set. It is for developers who would otherwise write a consumer that starts one workflow per new row, signals it when the row goes away, and reconciles in a loop.

## The problem

The quality team keeps a table of recalled orders, `quality.recalled_orders`, one row per order while it is recalled. While an order is on the list, the warehouse must hold its shipment and the customer must be told. When the row is deleted, the hold must be released. An order can be recalled, released, and recalled again. Once the warehouse destroys a recalled order, its hold is final.

## The code

```python
from datetime import timedelta

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Idempotent, Retry, Workflow, action, view
from support.clients import warehouse
from support.common import DAY, Email, send_mail


class Recalled(BaseModel):
    customer_id: str


class Destruction(BaseModel):
    destroyed_at: str


recalled_orders = view("quality.recalled_orders", key="order_id", row=Recalled)
destructions = view("quality.destruction_orders", key="order_id", row=Destruction)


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


wf = Workflow("recall_hold", cases=recalled_orders, grace=timedelta(0))


@wf.run
async def hold_order(ctx: Ctx, r: Recalled) -> str:
    order_id = ctx.key
    ctx.maintain(hold, Hold(order_id=order_id))
    ctx.commit(send_mail, Email(
        ref=order_id,
        purpose="recall",
        customer_id=r.customer_id,
        subject="Your order is on hold",
        body="A product in your order was recalled. We are holding the shipment.",
    ), once_per="case")                  # one notice per recall: a recall again tells the customer again
    if order_id in ctx.rows(destructions):
        ctx.commit(hold, Hold(order_id=order_id))  # destroyed: the hold stays for good
        return ctx.end("destroyed")
    return "held"


ENDPOINT = Endpoint(
    [wf], actions=[hold, release, send_mail], views=[recalled_orders, destructions], code_version="recall-1"
)
```

`Workflow("recall_hold", cases=recalled_orders)` makes the table the set of cases. Each stay of a row in it is a case: it starts when the row is inserted and ends when the row is deleted. The input is the row, and `ctx.key` is the row key.

The two effects answer the question in [Choosing maintain or commit](../programming/maintain-or-commit.md) differently:

- **The hold is a picture of current data**, so the body maintains it. When the row leaves, the case ends and the engine undoes what the case maintains and did not commit: the hold's declared `undo=release` releases it. There is no code for "the order left the list".
- **The notice is a decision at a moment**, so the body commits it. It is sent once per recall, `once_per="case"`, and stays sent when the row leaves.

When a destruction order exists, the body commits the hold and returns `ctx.end("destroyed")`, so the hold stays in force after the row leaves. Ending keeps nothing by itself: a run that ended while it still maintained the hold would fail.

## When the data changes

| The recall row | What happens |
|---|---|
| Is inserted | A case starts. The hold and the notice are sent once their settle windows pass. |
| Is deleted after the hold | The case ends. `release` is sent once. The notice stays sent. |
| Is deleted before the hold is sent | The case ends. The hold and the notice are withdrawn. Nothing reaches the warehouse or the customer. |
| Is deleted during the hold call | The hold completes, then `release` is sent. |
| Is deleted and inserted again with no time between | The hold stays. Nothing is sent. |
| Is deleted, the hold is released, and the order is recalled again | A new case starts (`order_id~1`). It maintains the hold, which the engine undid, so the engine holds the order again under the hold's next issue. The new case commits its own notice, so the customer is told again. |
| Changes `customer_id` after the notice was sent | The body runs again. The hold is the same effect and is not repeated. The notice was sent with other args, so nothing is sent and the engine records a notice for the operator. |
| Gets a destruction order | The run returns `ctx.end("destroyed")`. The hold is committed. Deleting the row afterwards releases nothing. |

## Pitfalls

- **Choose the cases view by what its rows leaving means.** Here a row leaving means the reason for the hold is gone, so undoing the hold is right. If an effect must outlive the row, commit it, or end the case from the body before the row leaves. See [Choosing maintain or commit](../programming/maintain-or-commit.md).
- **A new stay starts fresh.** A row back after it left is a new case with no memory: its commits are sent again, its approvals are asked again. `grace=` is required with `cases=`: write how long an absence may last before it counts as leaving, `timedelta(0)` for none. A row back within `grace` resumes the same case and nothing is undone. Before a truncate and reload, pause the workflow ([runbook](../operations/runbooks.md#before-a-truncate-and-reload)).
- **Flapping is absorbed, not replayed.** A row deleted and re-inserted inside the hold's settle window sends nothing. If the warehouse must see every transition, this is the wrong observable. Read a log of recall events instead.
- **Keep the business key stable.** The case's own key, `order_id`, is the hold's business key. If the hold's args carried a field that changes while the order is recalled, each change would update the hold: through the action's `update=` if it declares one, otherwise by releasing it and holding it again.

## See also

- [Choosing maintain or commit](../programming/maintain-or-commit.md), [Undo](../concepts/undo.md), [Ownership](../concepts/ownership.md)
- [Track a policy with an entitlement](tracked-entitlement.md), the same shape with in-place updates
- [Reference](../reference/index.md) for `Workflow(cases=, grace=)`, `ctx.maintain`, `ctx.commit`, `ctx.end` and `@action(undo=)`
