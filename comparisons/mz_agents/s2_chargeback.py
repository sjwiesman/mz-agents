"""S2. S1, reacting to a chargeback the payments team's system records.

`payments.payment_state` is a Materialize relation ingested from Postgres by
CDC. The body reads `open_chargeback` first, so the flag flipping re-runs it,
with no code in the payments system and no polling here. The case stays
reactive for the chargeback window, then seals.

- Before the refund is admitted, the run that returns "chargeback" no longer
  reaches `choose`: the step's approval leaves the reviewers' queue, and the
  refund is withdrawn inside its settle window.
- After the refund is admitted, the run that returns "chargeback" no longer
  declares it. The refund is orphaned, and `reverse` reverses it.
- If the flag clears before the refund, the body reaches `choose` again, which
  kept its model answer and any reviewer's answer.
- If the flag clears after the reversal, awaiting the refund raises
  EffectUndoneError, and the body reports the reversal.
"""

from __future__ import annotations

from datetime import timedelta

from comparisons.common.services import Ticket
from comparisons.mz_agents.s1_refund import (
    Refund,
    choose,
    outcome_mail,
    payment_state,
    refund,
    reverse_refund,
    send_mail,
)
from mz_agents.sdk import Ctx, EffectFailedError, EffectUndoneError, Revisit, Workflow

WINDOW = timedelta(days=120)

wf = Workflow("s2_chargeback")
choose = wf.step(choose)  # S1's step, run by this workflow.


@wf.run
async def ticket(ctx: Ctx, t: Ticket) -> str:
    ctx.keep_open(WINDOW)  # Completed runs stay reactive for 120 days, then the case seals.
    if ctx.get(payment_state, t.order_id, fields=("open_chargeback",)).open_chargeback:
        ctx.act(send_mail, outcome_mail(t, "chargeback"))
        return "chargeback"  # A completed run that omits the refund: it is orphaned.
    choice = await ctx.step(choose, t)  # Fixed once chosen: order, policy, model answer, approval.
    if choice.kind != "refund":
        ctx.act(send_mail, outcome_mail(t, choice.kind, choice.amount_cents))
        return choice.kind
    try:
        await ctx.act(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents))
    except EffectUndoneError:  # A chargeback was opened and cleared after the reversal.
        ctx.act(send_mail, outcome_mail(t, "reversed"))
        return "reversed"
    except EffectFailedError:
        ctx.act(send_mail, outcome_mail(t, "refund_failed"))
        return "refund_failed"
    ctx.act(send_mail, outcome_mail(t, "refunded", choice.amount_cents))
    return "refunded"


@wf.revisit
async def reverse(ctx: Ctx, change: Revisit) -> None:
    """Reverses an orphaned refund once it went through. A refund still executing
    is listed as admitted or attempting, and the handler re-runs when its state
    changes. Orphaned mails need nothing."""
    for e in change.effects:
        if e.action == refund.name and e.state == "confirmed":
            ctx.act(reverse_refund, e.args, compensates=e.effect_id)
