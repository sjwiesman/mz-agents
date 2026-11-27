# Wait on a data condition

This recipe waits until a row in another system reaches a state, with a deadline, and acts on whichever comes first. It is for developers who would otherwise write a polling loop or wire a change event to a waiting workflow.

## The problem

A parcel was lost. The workflow reships the order and then waits. When the carrier's integration marks the new shipment `delivered` in `support.shipments`, the customer gets a survey. If it is not delivered within seven days, the customer gets an apology. The carrier integration writes the table, and you do not control when.

## The code

```python
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Idempotent, Retry, Workflow, action, view
from support.clients import carrier
from support.common import DAY, Email, send_mail

DELIVERY_DEADLINE = timedelta(days=7)


class Shipment(BaseModel):
    status: Literal["in_transit", "delivered", "lost"]


shipments = view("support.shipments", key="tracking_no", row=Shipment)


class ReshipCase(BaseModel):
    ticket_id: str
    order_id: str
    customer_id: str


class Reship(BaseModel):
    order_id: str


@action(
    "carrier.reship",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=2)),
)
async def reship(args: Reship, idempotency_key: str) -> str:
    """Returns the new tracking number."""
    return await carrier.reship(args.order_id, idempotency_key=idempotency_key)


TEXT = {
    "survey": ("How did we do?", "Your replacement arrived. Tell us how we did."),
    "apology": ("Sorry for the delay", "Your replacement is late. We are on it."),
}

wf = Workflow("reship_follow_up")


@wf.run
async def follow_up(ctx: Ctx, c: ReshipCase) -> str:
    tracking_no = await ctx.commit(reship, Reship(order_id=c.order_id))
    delivered = await ctx.rows(shipments).until(
        tracking_no, lambda s: s.status == "delivered", timeout=DELIVERY_DEADLINE
    )
    purpose = "survey" if delivered else "apology"
    subject, body = TEXT[purpose]
    ctx.commit(send_mail, Email(ref=c.ticket_id, purpose=purpose, customer_id=c.customer_id,
                                subject=subject, body=body))
    return ctx.end(purpose)


ENDPOINT = Endpoint([wf], actions=[reship, send_mail], views=[shipments], code_version="reship-1")
```

Start a case from your application with `client.start("reship_follow_up", ticket_id, ReshipCase(...))`.

`ctx.rows(view).until(key, predicate, timeout=)` is one read of the row plus a named deadline. Awaiting it returns the row once the predicate holds, or `None` once the deadline passes first. The run that waits records the row it read. When the row changes, or the deadline fires, the engine runs the body again. The deadline is fixed by the first run that waits, so a re-run does not push it back. See [Time](../concepts/time.md).

The reship's result is the tracking number. `await ctx.commit(...)` returns what the action body returned, so the body can wait on a row it learns about from its own effect. The reship and the mail are committed: each is a decision at a moment, a fact once sent. See [Choosing maintain or commit](../programming/maintain-or-commit.md).

The body returns `ctx.end(purpose)` once it has mailed, so the case ends and later changes to the shipment run nothing.

## When the data changes

| The shipment | What happens |
|---|---|
| Is delivered before the body first waits | The first read already sees `delivered`. The survey goes out. |
| Is delivered during the wait | The change re-runs the body, `rows.until` returns the row, and the survey goes out. |
| Is delivered between "check the row" and "start waiting" | Cannot happen. The check and the subscription are the same read at one timestamp. |
| Is never delivered | At the deadline `rows.until` returns `None` and the apology goes out. |
| Is `delivered`, then corrected to `in_transit` before the survey is sent | The body returns `ctx.end("survey")`, and the case ends shortly after, once the runtime seals it. A correction that lands before the seal withdraws the survey and the wait resumes. One that lands after it is not seen, and the survey is sent. |
| Is `delivered` and then `lost`, with no run in between | No survey. The body reads values and only ever sees `lost`. |
| Changes for some other tracking number | Nothing. The body read one row, and only that row re-runs it. |

## Pitfalls

- **The race you do not have to write around.** In engines where the event source and the wait registration are two operations, a change that lands between "check" and "register" is seen only at the deadline. The usual fix is a second read after registering. Here there is nothing to fix, because a read is the subscription.
- **A wait is reactive only while the case lives.** Once the case ends with `ctx.end`, later changes are not seen. If you must honour corrections for a while, keep the case live and end it later, for example with `ctx.sleep_until(...)` before `ctx.end`, and maintain what a correction should take back.
- **States, not transitions.** A status that passes through `delivered` and moves on before a run reads it is never seen as delivered. If you must react to each status event, read a log with one row per event.
- **Waiting costs no process.** A waiting case is a recorded run with its reads and a timer. No endpoint memory, poll or connection is held per case.
- **A late delivery after the apology.** `rows.until` reads the row on every run. If the case is still live, a delivery after the deadline makes a later run return the row. The body above ends the case right after the apology, so it does not happen.

## See also

- [Runs and reads](../concepts/runs-and-reads.md), [Reacting to change](../concepts/reacting-to-change.md), [Time](../concepts/time.md)
- [Human approval with a timeout](human-approval.md), for a wait on a person
- [Reference](../reference/index.md) for `rows.until`, `ctx.sleep`, `ctx.signal` and `ctx.first`
