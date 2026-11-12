"""S10. Expedited shipping for as long as the customer is gold.

A case per customer, started from code, kept open for the membership year.
The body reads `customers.tier`. A gold customer's run declares the grant. A
run that returns without it withdraws it: a grant not yet sent is dropped, and
a confirmed one is revoked by the undo the action declares.

A revoked grant never runs again under its ID, so a customer who returns to
gold needs `reissue=`. The body re-runs from the top, so it walks every earlier
gold period before it reaches the current one.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from comparisons.common.services import perks
from comparisons.mz_agents.s1_refund import DAY
from mz_agents.sdk import Ctx, EffectUndoneError, Idempotent, Retry, Workflow, action, view

MEMBERSHIP = timedelta(days=365)


class Customer(BaseModel):
    tier: Literal["standard", "gold"]


class Perk(BaseModel):
    customer_id: str


customers = view("loyalty.customers", key="customer_id", row=Customer)


@action("perks.revoke", key=("customer_id",), settle=timedelta(seconds=30), idempotency=Idempotent(ttl=DAY))
async def revoke(args: Perk, idempotency_key: str) -> None:
    await perks.revoke(args.customer_id, idempotency_key)


@action(
    "perks.grant",
    key=("customer_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    undo=revoke,
)
async def grant(args: Perk, idempotency_key: str) -> None:
    await perks.grant(args.customer_id, idempotency_key)


wf = Workflow("s10_gold_perk")


@wf.run
async def track(ctx: Ctx, customer_id: str) -> str:
    ctx.keep_open(MEMBERSHIP)
    if ctx.get(customers, customer_id).tier != "gold":
        return "standard"
    perk = Perk(customer_id=customer_id)
    granted = ctx.act(grant, perk)
    while True:
        try:
            await granted
            return "gold"
        except EffectUndoneError as revoked:  # An earlier gold period ended. This one is a new issue.
            granted = ctx.act(grant, perk, reissue=revoked)
