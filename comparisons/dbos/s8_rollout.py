"""S8. The refund rule changes while 1,000 cases wait on an approval.

Version 2 of S1's `handle_ticket`: the auto-approve limit doubles for gold
customers. It replaces the S1 function under the same workflow name and the
same pinned `application_version`, so a restarted process recovers the waiting
cases onto this code.

Two mechanisms, because a waiting case has already passed the limit check:

- `DBOS.patch_async("gold-tier-limit")` gates the new rule where S1 decides.
  New cases take it. A recovered waiting case has another checkpoint at that
  position, so `patch` returns False and it keeps the old branch.
- `poke_waiting_cases` sends a `recheck` message on the approval topic to every
  case in the reviewer inbox. Version 2 reads it as "check the rule again": a
  gold case now under its limit stops waiting and refunds, and any other case
  waits again until four hours after it started.

The poke must go out only after every process runs this code and has
recovered its cases. A version 1 process that receives it treats it as a
decision.

`DBOS.fork_workflow(id, start_step, application_version=...)` is the other
way to move a case: it re-runs the case from the limit check on new code under
a new workflow ID, with the original then cancelled. It restarts the four-hour
wait, which S8 forbids, so it is not used here.
"""

from __future__ import annotations

import time

from dbos import DBOS

from comparisons.common.services import PermanentFailure, Remedy, Ticket, db
from comparisons.dbos.s1_refund import (
    APPROVAL_TIMEOUT_S,
    APPROVAL_TOPIC,
    auto_limit,
    decide_remedy,
    issue_refund,
    load_order,
    pending_approvals,
    refund_key,
    send_mail,
)

GOLD_FACTOR = 2


@DBOS.step(name="s8.tier_limit", retries_allowed=True)
async def tier_limit(customer_id: str) -> int:
    limit = await db.auto_limit_cents()
    return limit * GOLD_FACTOR if await db.customer_tier(customer_id) == "gold" else limit


@DBOS.step(name="s8.seconds_left")
async def seconds_left(workflow_id: str) -> float:
    """What is left of the approval wait. Version 1 recorded no start time for the wait, so it counts from
    the workflow's start, a few seconds earlier. A checkpointed step, so replay sees the same number."""
    status = await DBOS.get_workflow_status_async(workflow_id)
    assert status is not None and status.created_at is not None
    return status.created_at / 1000 + APPROVAL_TIMEOUT_S - time.time()


async def request_approval(ticket: Ticket, remedy: Remedy) -> bool:
    wf = DBOS.workflow_id
    assert wf is not None
    await DBOS.update_workflow_attributes_async(
        wf,
        {"awaiting_approval": True, "order_id": ticket.order_id, "amount_cents": remedy.amount_cents},
        merge=True,
    )
    decision = await DBOS.recv_async(APPROVAL_TOPIC, timeout_seconds=APPROVAL_TIMEOUT_S)
    # Only a message sent to this code is a recheck, past the end of any history, so no patch is needed.
    while decision is not None and decision.get("recheck"):
        if remedy.amount_cents <= await tier_limit(ticket.customer_id):
            decision = {"approved": True}
            break
        left = await seconds_left(wf)
        decision = await DBOS.recv_async(APPROVAL_TOPIC, timeout_seconds=left) if left > 0 else None
    await DBOS.update_workflow_attributes_async(wf, {"awaiting_approval": False}, merge=True)
    return bool(decision and decision["approved"])


@DBOS.workflow(name="s1.handle_ticket")
async def handle_ticket(ticket: Ticket) -> str:
    order, payment = await load_order(ticket.order_id)
    remedy = await decide_remedy(ticket, order, payment)

    if remedy.kind == "reply_only":
        outcome = "We looked into your order and have replied to your ticket."
    else:
        if await DBOS.patch_async("gold-tier-limit"):
            limit = await tier_limit(ticket.customer_id)
        else:
            limit = await auto_limit()
        if remedy.amount_cents > limit and not await request_approval(ticket, remedy):
            outcome = "We could not approve a refund for this order."
        else:
            try:
                await issue_refund(ticket.order_id, remedy.amount_cents, refund_key(ticket.ticket_id))
                outcome = f"We refunded {remedy.amount_cents / 100:.2f}."
            except PermanentFailure:
                outcome = "Our payment provider declined the refund. An agent will contact you."

    await send_mail(ticket.customer_id, f"Ticket {ticket.ticket_id}", outcome)
    return outcome


async def poke_waiting_cases() -> int:
    """Run once by the operator after the rolling restart. Returns how many cases it poked."""
    waiting = await pending_approvals()
    for row in waiting:
        await DBOS.send_async(row["workflow_id"], {"recheck": True}, APPROVAL_TOPIC,
                              idempotency_key="recheck-gold-tier-limit")
    return len(waiting)
