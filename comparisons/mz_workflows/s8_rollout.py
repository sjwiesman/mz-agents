"""S8. The refund rule changes while 1,000 cases wait on an approval.

Version 2 of S1: the auto-approve limit doubles for gold customers. Only
`choose` changes, and in it one line. Serve version 2 beside version 1, deploy
the engine from both, and move the cases:

    mz-workflows deploy comparisons.mz_workflows.endpoint:ENDPOINT comparisons.mz_workflows.s8_rollout:ENDPOINT
    mz-workflows run --listen 127.0.0.1:8766
    mz-workflows serve comparisons.mz_workflows.endpoint:ENDPOINT --runtime ws://127.0.0.1:8766     # comparisons-1
    mz-workflows serve comparisons.mz_workflows.s8_rollout:ENDPOINT --runtime ws://127.0.0.1:8766   # comparisons-2

    mz-workflows rollout plan s1_refund --to comparisons-2 --endpoint comparisons.mz_workflows.s8_rollout:ENDPOINT
    mz-workflows rollout apply s1_refund --to comparisons-2 --endpoint comparisons.mz_workflows.s8_rollout:ENDPOINT

The plan dry-runs version 2 against each waiting case's recorded reads and
writes nothing: it lists the gold cases whose request is withdrawn and whose
refund is declared, and the standard cases that stay unchanged. Apply refuses
a rollout that would undo a confirmed effect unless forced. It
re-runs every waiting case's body and its `choose` step on version
2, against what they recorded. No replay rule applies and no version branch is
written:

- The model is not asked again: the remedy observable's prompt is unchanged, so its answer replays.
- A gold customer's refund now under the limit leaves the reviewers' queue, and
  the body refunds it.
- A refund still over the limit asks for the same approval, whose material is
  unchanged, so the request, any answer given and its deadline are kept.
- A finished `choose` is fixed, so no refund already made is re-decided.

Every run records its assigned version, so cases started while version 1 was
served alone move too.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel

from comparisons.common.services import Ticket
from comparisons.mz_workflows.s1_refund import (
    Choice,
    ask_approval,
    choose_remedy,
    orders,
    payment_state,
    policy,
    refund,
    remedy_prompt,
    resolve,
    reverse_refund,
    send_mail,
)
from mz_workflows import Ctx, Endpoint, Workflow, view


class Customer(BaseModel):
    tier: Literal["standard", "gold"]


customers = view("support.customers", key="customer_id", row=Customer)

wf = Workflow("s1_refund")


@wf.step
async def choose(ctx: Ctx, t: Ticket) -> Choice:
    order, pay = ctx.rows(orders)[t.order_id], ctx.rows(payment_state, fields=("refunded_cents",))[t.order_id]
    remedy = await ctx.observe(choose_remedy, remedy_prompt(t, order, pay))
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return Choice(kind="reply_only")
    gold = ctx.rows(customers)[t.customer_id].tier == "gold"  # The change.
    if not await ask_approval(ctx, t, remedy.amount_cents, limit_factor=2 if gold else 1):
        return Choice(kind="declined", amount_cents=remedy.amount_cents)
    return Choice(kind="refund", amount_cents=remedy.amount_cents)


@wf.run
async def ticket(ctx: Ctx, t: Ticket) -> str:
    return await resolve(ctx, t, await ctx.step(choose, t))


ENDPOINT = Endpoint(
    [wf],
    actions=[refund, reverse_refund, send_mail],
    observables=[choose_remedy],
    views=[orders, payment_state, policy, customers],
    code_version="comparisons-2",
)
