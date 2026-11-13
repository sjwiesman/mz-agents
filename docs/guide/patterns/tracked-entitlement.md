# Track a policy with an entitlement

This recipe keeps an external entitlement in step with a policy for as long as a case is open: granted while the policy says so, revoked when it stops, granted again when it applies again. It is for developers who would otherwise write an entity workflow that reconciles "granted" against "entitled" in a loop.

## The problem

Gold customers get expedited shipping, a perk granted in the shipping provider's system. The loyalty team's table `loyalty.customers` says who is gold. A customer may move between gold and standard several times a year. The perk must follow the tier for the membership year.

## The code

```python
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Idempotent, Retry, Workflow, action, view
from support.clients import perks
from support.common import DAY

MEMBERSHIP = timedelta(days=365)


class Customer(BaseModel):
    tier: Literal["standard", "gold"]


customers = view("loyalty.customers", key="customer_id", row=Customer)


class Perk(BaseModel):
    customer_id: str


@action("perks.revoke", key=("customer_id",), settle=timedelta(seconds=30), idempotency=Idempotent(ttl=DAY))
async def revoke(args: Perk, idempotency_key: str) -> None:
    await perks.revoke(args.customer_id, idempotency_key=idempotency_key)


@action(
    "perks.grant",
    key=("customer_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    undo=revoke,
)
async def grant(args: Perk, idempotency_key: str) -> None:
    await perks.grant(args.customer_id, idempotency_key=idempotency_key)


wf = Workflow("gold_perk")


@wf.run
async def track(ctx: Ctx, customer_id: str) -> str:
    ctx.keep_open(MEMBERSHIP)
    if ctx.get(customers, customer_id, fields=("tier",)).tier != "gold":
        return "standard"
    ctx.act(grant, Perk(customer_id=customer_id))
    return "gold"


ENDPOINT = Endpoint([wf], actions=[grant, revoke], views=[customers], code_version="perks-1")
```

Start one case per customer per membership year, for example `client.start("gold_perk", "cust-1", "cust-1")`.

The body states what should be true for the tier it reads. A gold run declares the grant. A standard run declares nothing, so once it is accepted the grant is withdrawn if it was never sent, or revoked through `undo=revoke` if it was. When the customer is gold again, the body declares the grant again. The engine compensated the grant with its revoke, and the case did not ask for that undo, so the new declaration reads the grant's next issue: a new effect that the gate sends like a first grant. The perk is granted once more. The body does not track periods, issues or earlier grants. See [Undo](../concepts/undo.md) and [Effects](../concepts/effects.md).

The grant is fire and forget: the body does not await it. A body that wants to report the grant's outcome can `await ctx.act(grant, ...)` and catch `EffectFailedError`.

## When the data changes

| The tier | What happens |
|---|---|
| Is gold at the first run | The grant is sent once its settle window passes. |
| Turns standard after the grant | Once the standard run is accepted, the grant is an orphan and `revoke` is sent once. |
| Turns gold again after the revoke | The grant runs again under its next issue. |
| Turns gold again while the revoke is in flight | The revoke finishes, then the grant runs again under its next issue. One revoke and one new grant are sent. |
| Has three gold periods in the year | Three grants and two revokes reach the provider. |
| Goes gold, standard, gold within the revoke's settle window | Nothing is sent. The revoke never left the gate. |
| Turns standard during the grant call | The grant completes, then `revoke` is sent. |
| Turns standard and back to gold before the standard run is accepted | Nothing is sent. A run that is not accepted withdraws nothing. |
| Changes after the membership year | Nothing. The case is sealed and keeps whatever its last run declared. |

## Pitfalls

- **A grant comes back only through its undo.** The perk is granted again because `revoke` compensated it. If the action had no `undo=`, the orphaned grant would go to the workflow's revisit handler, or stay in the `orphans` view, and declaring it again would not resend it. Give every entitlement action an undo.
- **Keep the default `redo_after_undo=True` on the grant.** The grant should track the tier, so a revoked grant must come back when the tier does. An action declared with `redo_after_undo=False` would stay revoked: the next gold run would declare the revoked grant, send nothing, and only a `reissue=` in the body would grant it again.
- **The last run decides at the end of the window.** When the `keep_open` timer fires, the body runs once more and the case is sealed with what that run declares. A customer who is gold on the last day keeps the perk after the case ends. Start the next year's case, or revoke in the final run if the perk must not outlive the year.
- **Flaps inside a settle window are absorbed.** That suits an entitlement. If the provider must see every tier change, read a log of tier changes instead.
- **Keep the args to the business key.** If `Perk` carried the tier's start date, each gold period would be a different effect under the same business key, and a new period would wait behind the old one until it was revoked. That works, but it is more than the body needs.

## See also

- [Ownership](../concepts/ownership.md), [Undo](../concepts/undo.md), [Effects](../concepts/effects.md)
- [Fan out over a changing set](changing-membership.md), the same shape with one case per member
- [Reference](../reference/index.md) for `ctx.keep_open` and `@action(undo=)`
