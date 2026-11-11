"""S8. The refund rule changes while 1,000 cases wait on an approval.

Version 2 of S1's `RefundWorkflow`: the auto-approve limit doubles for gold
customers. Serve it as a new deployment at a new URL and register it:

    restate deployments register http://refunds-v2:9080

New tickets run version 2. The 1,000 waiting invocations stay pinned to the
deployment they started on, which must keep serving until they finish (at most
four hours here). They decided the old limit before suspending, so the new
rule reaches them only through a call that runs on version 2: `apply_tier_rule`
is a shared handler only this deployment has, and a new invocation of it is
routed to the newest deployment. `poke_waiting_cases` calls it once per case in
the reviewers' inbox. A gold case now under its limit gets its `approval`
promise resolved with True, so the old code wakes, withdraws the inbox item and
refunds. Any other case is left waiting on its original promise and timer.
"""

from __future__ import annotations

import httpx
import restate
from restate import TerminalError, WorkflowContext, WorkflowSharedContext

from comparisons.common.services import Ticket, db, llm
from comparisons.restate.s1_refund import (
    ReviewItem,
    ask_reviewer,
    issue_refund,
    load,
    notify,
    review_inbox,
)

GOLD_FACTOR = 2

refund_workflow = restate.Workflow("RefundWorkflow")


async def tier_limit(ctx: restate.Context, customer_id: str) -> int:
    limit = await ctx.run_typed("load auto limit", db.auto_limit_cents)
    tier = await ctx.run_typed("load tier", db.customer_tier, customer_id=customer_id)
    return limit * GOLD_FACTOR if tier == "gold" else limit


@refund_workflow.main()
async def run(ctx: WorkflowContext, ticket: Ticket) -> str:
    order, payment = await load(ctx, ticket)
    remedy = await ctx.run_typed("decide remedy", llm.remedy, ticket=ticket, order=order, payment=payment)

    if remedy.kind == "reply_only":
        await notify(
            ctx, ticket.customer_id, "About your request", "We looked into your ticket and replied in the thread."
        )
        return "replied"

    over = remedy.amount_cents > await tier_limit(ctx, ticket.customer_id)  # The change.
    if over and not await ask_reviewer(ctx, ticket, remedy):
        await notify(ctx, ticket.customer_id, "About your refund", "We could not approve a refund for this order.")
        return "declined"

    try:
        await ctx.run_typed(
            "issue refund",
            issue_refund,
            order_id=ticket.order_id,
            amount_cents=remedy.amount_cents,
            idempotency_key=f"refund:{ticket.ticket_id}",
        )
    except TerminalError:
        await notify(ctx, ticket.customer_id, "About your refund", "The payment provider declined the refund.")
        return "refused"

    await notify(ctx, ticket.customer_id, "Refund issued", f"We refunded {remedy.amount_cents / 100:.2f}.")
    return "refunded"


@refund_workflow.handler()
async def approve(ctx: WorkflowSharedContext, approved: bool) -> None:
    await ctx.promise("approval", type_hint=bool).resolve(approved)


@refund_workflow.handler()
async def apply_tier_rule(ctx: WorkflowSharedContext, item: ReviewItem) -> bool:
    """Resolves the approval of a waiting case that the gold rule auto-approves. Returns whether it did.

    The amount comes from the inbox item, because version 1 keeps no state the handler could read. The
    case reports "refunded" through the reviewer's path, so its history shows an approval no person gave.
    """
    if item.amount_cents > await tier_limit(ctx, item.customer_id):
        return False
    await ctx.promise("approval", type_hint=bool).resolve(True)
    return True


def poke_waiting_cases(ingress: str = "http://localhost:8080") -> int:
    """Run once by the operator after registering the deployment. Returns how many cases it moved."""
    with httpx.Client(base_url=ingress, timeout=30) as http:
        items = http.post("/restate/call/ReviewInbox/refunds/pending").json()
        moved = 0
        for item in items:
            r = http.post(f"/restate/call/RefundWorkflow/{item['ticket_id']}/apply_tier_rule", json=item)
            moved += bool(r.json())
        return moved


# The inbox is served again unchanged, so the old deployment can go once its invocations drain.
app = restate.app([refund_workflow, review_inbox])
