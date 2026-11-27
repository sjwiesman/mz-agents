# Track a policy with an entitlement

This recipe keeps an external entitlement in step with a policy: granted while the policy says so, changed in place when the policy changes, revoked when it stops, granted again when it applies again. It is for developers who would otherwise write an entity workflow that reconciles "granted" against "entitled" in a loop.

## The problem

Gold and platinum customers get faster shipping, a perk granted in the shipping provider's system: expedited for gold, next-day for platinum. The loyalty team's table `loyalty.customers` holds every customer and says which tier each one is in. A customer may move between tiers several times a year. The perk must follow the tier.

## The code

```python
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Idempotent, Retry, Workflow, action, view
from support.clients import perks
from support.common import DAY


class Customer(BaseModel):
    tier: Literal["standard", "gold", "platinum"]


customers = view("loyalty.customers", key="customer_id", row=Customer)  # Every customer.

SPEED = {"gold": "expedited", "platinum": "next_day"}


class Perk(BaseModel):
    customer_id: str
    speed: Literal["expedited", "next_day"]


@action("perks.revoke", key=("customer_id",), settle=timedelta(seconds=30), idempotency=Idempotent(ttl=DAY))
async def revoke(args: Perk, idempotency_key: str) -> None:
    await perks.revoke(args.customer_id, idempotency_key=idempotency_key)


@action("perks.change", key=("customer_id",), settle=timedelta(seconds=30), idempotency=Idempotent(ttl=DAY))
async def change(args: Perk, idempotency_key: str) -> None:
    await perks.set_speed(args.customer_id, args.speed, idempotency_key=idempotency_key)


@action(
    "perks.grant",
    key=("customer_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    undo=revoke,
    update=change,
)
async def grant(args: Perk, idempotency_key: str) -> None:
    await perks.grant(args.customer_id, args.speed, idempotency_key=idempotency_key)


wf = Workflow("shipping_perk", cases=customers, grace=timedelta(0))


@wf.run
async def track(ctx: Ctx, c: Customer) -> str:
    if c.tier in SPEED:
        ctx.maintain(grant, Perk(customer_id=ctx.key, speed=SPEED[c.tier]))
    return c.tier


ENDPOINT = Endpoint([wf], actions=[grant, change, revoke], views=[customers], code_version="perks-1")
```

Each customer is one case for as long as the row is in `loyalty.customers`. The body states what should be true for the tier it reads, and the perk is a picture of current data, so the body maintains it. See [Choosing maintain or commit](../programming/maintain-or-commit.md).

- **A gold or platinum run maintains the grant.** The gate sends it once its settle window passes.
- **A standard run maintains nothing.** Once it is accepted, a grant not yet sent is withdrawn, and a confirmed one is revoked through `undo=revoke`.
- **A gold run after that maintains the grant again**, and the engine grants it again under the effect's next issue. The body tracks no periods, issues or earlier grants.
- **A move between gold and platinum maintains the same business key with other args.** The action declares `update=change`, so the engine calls `change` with the new args. Without `update=`, it would revoke the old perk and grant the new one.
- **A customer deleted from the table ends the case.** The grant is undone.

The grant is fire and forget: the body does not await it. A body that wants to report the grant's outcome reads the handle and returns:

```python
handle = ctx.maintain(grant, Perk(customer_id=ctx.key, speed=SPEED[c.tier]))
return "granted" if handle.confirmed else "granting"
```

Do not await it. A grant that changes the speed replaces the one the case holds under the same business key, and a run that awaits it stays pending. A pending run holds what earlier runs declared, so the grant it replaces is never updated, and the await never returns. Reading `confirmed` lets the run finish, and the body runs again when the grant confirms.

## When the data changes

| The tier | What happens |
|---|---|
| Is gold at the first run | The grant is sent once its settle window passes. |
| Turns platinum after the grant | `change` is sent with `speed="next_day"`. |
| Turns standard after the grant | Once the standard run is accepted, `revoke` is sent once. |
| Turns gold again after the revoke | The grant runs again under its next issue. |
| Turns gold again while the revoke is in flight | The revoke finishes, then the grant runs again. One revoke and one new grant are sent. |
| Has three gold periods in the year | Three grants and two revokes reach the provider. |
| Goes gold, standard, gold within the revoke's settle window | Nothing is sent. The revoke never left the gate. |
| Turns standard during the grant call | The grant completes, then `revoke` is sent. |
| Turns standard and back to gold before the standard run is accepted | Nothing is sent. A run that is not accepted withdraws nothing. |
| Leaves the table | The case ends and the perk is revoked. A row back later is a new case that grants again. |

## Pitfalls

- **Maintain needs an undo.** `ctx.maintain` raises `UsageError` for an action without `undo=`, since the engine must be able to take the effect back. `update=` needs `undo=` too, and the endpoint must serve both actions.
- **An effect the case undoes itself stays undone.** The engine redoes an effect it undid because a run stopped declaring it. An effect the case undid with `ctx.undo()` is not redone. To declare it again, pass its error as `reissue=`.
- **Flaps inside a settle window are absorbed.** That suits an entitlement. If the provider must see every tier change, read a log of tier changes instead.
- **Keep the args to what the perk is.** If `Perk` carried the tier's start date, each period would update the perk through `change` even when the speed is the same.

## Long-lived cases

A cases view over every customer has rows that never leave, so its cases never end. That is the point of this recipe, and it has a cost to plan for:

- **The case reads forever.** Every change to a field the body read runs the body again, for as long as the row exists. Read only the fields the decision needs, with `fields=`, so unrelated changes run nothing.
- **Each run can observe.** An observable answer is recorded and reused while its arguments are unchanged, and answers are shared across the stays of one row. An observable whose arguments change with the data is called again on every such change, for months. A budget on observations is a good idea for a long-lived case. Observables take no `budget=`, so bound the calls in the body: call a model only on the fields that matter, and round or bucket its inputs so small changes reuse the recorded answer.
- **Nothing is archived.** Maintenance archives cases that ended. A case that never ends keeps its state in the engine.

When the work has a natural end, say so in the body with `return ctx.end(...)`, or choose a cases view whose rows leave. See [Decisions that must not be revised](stop-reacting.md).

## See also

- [Choosing maintain or commit](../programming/maintain-or-commit.md), [Undo](../concepts/undo.md), [Effects](../concepts/effects.md)
- [Fan out over a changing set](changing-membership.md), the same shape with a view whose rows come and go
- [Reference](../reference/index.md) for `ctx.maintain` and `@action(undo=, update=)`
