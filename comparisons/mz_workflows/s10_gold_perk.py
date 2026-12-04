"""S10. Expedited shipping for as long as the customer is gold.

A case per customer, started from code. The body reads `customers.tier`, and
the perk is a picture of it, so a gold customer's run maintains the grant. A
run that returns without it withdraws it: a grant not yet sent is dropped, and
a confirmed one is revoked by the undo the action declares.

A customer who returns to gold maintains the grant again, and the engine
grants it again under the effect's next issue. The case stays live for as long
as the customer is a member: `client.stop` ends it and revokes the grant.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from comparisons.common.services import perks
from comparisons.mz_workflows.s1_refund import DAY
from mz_workflows import Ctx, Idempotent, Retry, Workflow, action, view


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
    if ctx.rows(customers)[customer_id].tier != "gold":
        return "standard"
    await ctx.maintain(grant, Perk(customer_id=customer_id))
    return "gold"
