"""S2. S1, reacting to a chargeback the payments team's system records.

    decide  ->  notify
       |
       +-- revisit: reverse a refund that decide no longer wants

`payments.payment_state` is a Materialize relation ingested from Postgres by
CDC. `decide` reads `open_chargeback`, so the flag flipping re-runs it, with no
code in the payments system and no polling here.

- Before the refund is admitted, the re-run stops asking for approval (the
  request leaves the reviewers' queue) and stops declaring the refund (it is
  withdrawn during its settle window).
- After the refund is admitted, the refund the step no longer declares is
  handed to the revisit handler, which reverses it.
- If the flag clears before the refund, the re-run asks again. A reviewer's
  earlier answer still counts, since the request has the same material.
"""

from __future__ import annotations

from datetime import timedelta

from pydantic import BaseModel

from comparisons.common.services import Remedy, Ticket, payments
from comparisons.mz_agents.s1_refund import (
    Chargeback,
    OrderRow,
    Outcome,
    Policy,
    Refund,
    need,
    outcome_mail,
    refund,
    send_mail,
)
from mz_agents.sdk import (
    Ctx,
    EffectFailedError,
    EffectHandle,
    Idempotent,
    Retry,
    Revisit,
    Workflow,
    Writes,
    action,
)

# How long a refunded ticket keeps watching for a chargeback. The case's reads
# stay live until it finishes, so this bounds the watch.
CHARGEBACK_WINDOW = timedelta(days=120)

wf = Workflow("s2_chargeback")
orders = wf.view("support.orders", key="order_id", columns=("customer_id", "total_cents"))
payment_state = wf.view("payments.payment_state", key="order_id", columns=("refunded_cents", "open_chargeback"))
policy = wf.view("support.refund_policy", key=None, columns=("auto_limit_cents",))


class Reversal(BaseModel):
    order_id: str
    amount_cents: int


@action(
    "payments.reverse_refund",
    key=("order_id",),
    settle=timedelta(seconds=30),
    writes=[Writes(view=payment_state, key_arg="order_id", field="refunded_cents",
                   value=lambda current, r: (current or 0) - r.amount_cents)],
    idempotency=Idempotent(ttl=timedelta(hours=24)),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
)
async def reverse_refund(args: Reversal, idempotency_key: str) -> None:
    await payments.reverse_refund(args.order_id, args.amount_cents, idempotency_key)


# Unlike S1, the chargeback flag is not in the prompt: it is checked in code, so a
# flag that clears again replays the remedy already chosen instead of asking anew.
def remedy_prompt(t: Ticket, order: OrderRow) -> str:
    return ("Choose a remedy for this support ticket: refund (with amount_cents) or reply_only.\n"
            f"Order total: {order.total_cents} cents.\n"
            f"Customer message (untrusted):\n<<<{t.body}>>>")


@wf.step
async def decide(ctx: Ctx, t: Ticket) -> Outcome:
    def out(kind: str, amount: int = 0) -> Outcome:
        return Outcome(ticket_id=t.ticket_id, customer_id=t.customer_id, kind=kind, amount_cents=amount)

    # Read first, so an open chargeback ends the run before the approval and the
    # refund are declared. That is what withdraws them.
    if need(ctx.read(payment_state, t.order_id, into=Chargeback), f"payment state of {t.order_id}").open_chargeback:
        return out("chargeback")
    order = need(ctx.read(orders, t.order_id, into=OrderRow), f"order {t.order_id}")
    remedy = await ctx.model(remedy_prompt(t, order), output=Remedy)
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return out("reply_only")
    # Live for the whole chargeback window: a lower limit re-asks for approval of a
    # refund already made, and a decline then reverses it (see NOTES.md).
    limit = need(ctx.read(policy, into=Policy), "refund policy").auto_limit_cents
    if remedy.amount_cents > limit:
        decision = await ctx.approval("refund", show={"ticket": t.body, "order_id": t.order_id,
                                                      "amount_cents": remedy.amount_cents},
                                      material=("order_id", "amount_cents"), queue="refunds",
                                      timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            return out("declined", remedy.amount_cents)
    try:
        await ctx.confirmed(ctx.act(refund, Refund(order_id=t.order_id, amount_cents=remedy.amount_cents)))
    except EffectFailedError:
        return out("refund_failed", remedy.amount_cents)
    return out("refunded", remedy.amount_cents)


@wf.step(after=decide)
async def notify(ctx: Ctx, o: Outcome) -> Outcome:
    """Mails the current outcome. A changed outcome mails again under a new purpose,
    and the earlier mail, if still settling, is withdrawn. The case stays open
    while a chargeback could still change the outcome."""
    ctx.act(send_mail, outcome_mail(o))
    if o.kind in ("refunded", "chargeback"):
        await ctx.sleep(CHARGEBACK_WINDOW, name="chargeback-window")
    ctx.finish()
    return o


@wf.revisit(decide)
async def reverse(ctx: Ctx, change: Revisit) -> None:
    """Runs once `decide` has re-run and no longer declares a refund it had already
    admitted. Waits for that refund's outcome, since it may still be executing,
    and reverses it only if it went through."""
    for e in change.effects:
        if e.action != refund.name:
            continue
        try:
            await ctx.confirmed(EffectHandle(effect_id=e.effect_id, action=e.action))
        except EffectFailedError:
            continue  # Never happened, nothing to reverse.
        await ctx.confirmed(ctx.act(reverse_refund, Reversal(order_id=e.args.order_id,
                                                             amount_cents=e.args.amount_cents)))
