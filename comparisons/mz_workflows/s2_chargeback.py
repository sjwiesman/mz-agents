"""S2. S1, reacting to a chargeback the payments team's system records.

`payments.payment_state` is a Materialize relation ingested from Postgres by
CDC. The body reads `open_chargeback` first, so the flag flipping re-runs it,
with no code in the payments system and no polling here.

A refund is reversible for the 120-day chargeback window, then final, so the
body maintains it with `commit_after=WINDOW`. The mails are committed: each is
sent once and stays sent.

- Before the refund is admitted, the run that returns "chargeback" no longer
  reaches `choose`: the step's approval leaves the reviewers' queue, and the
  refund is withdrawn inside its settle window.
- After the refund is admitted, the run that returns "chargeback" no longer
  declares it, and once it is confirmed the engine declares its undo,
  `reverse_refund`.
- If the flag clears before the refund, the body reaches `choose` again, which
  kept its model answer and any reviewer's answer.
- If the flag clears after the reversal, the body maintains the refund again,
  and the engine pays it again under the effect's next issue.
- Once the refund has been confirmed for the window, it is committed: a later
  chargeback mails the customer and leaves the refund in place.

The case stays live and keeps watching the flag. `client.stop` ends it, and
undoes a refund not committed yet.
"""

from __future__ import annotations

from datetime import timedelta

from comparisons.common.services import Ticket
from comparisons.mz_workflows.s1_refund import (
    Refund,
    choose,
    outcome_mail,
    payment_state,
    refund,
    send_mail,
)
from mz_workflows import Ctx, EffectFailedError, Workflow

WINDOW = timedelta(days=120)

wf = Workflow("s2_chargeback")
choose = wf.step(choose)  # S1's step, run by this workflow.


@wf.run
async def ticket(ctx: Ctx, t: Ticket) -> str:
    if ctx.rows(payment_state, fields=("open_chargeback",))[t.order_id].open_chargeback:
        ctx.commit(send_mail, outcome_mail(t, "chargeback"))
        return "chargeback"  # A done run that omits the refund: the engine undoes it.
    choice = await ctx.step(choose, t)  # Fixed once chosen: order, policy, model answer, approval.
    if choice.kind != "refund":
        ctx.commit(send_mail, outcome_mail(t, choice.kind, choice.amount_cents))
        return ctx.end(choice.kind)
    try:
        await ctx.maintain(refund, Refund(order_id=t.order_id, amount_cents=choice.amount_cents), commit_after=WINDOW)
    except EffectFailedError:
        ctx.commit(send_mail, outcome_mail(t, "refund_failed"))
        return ctx.end("refund_failed")
    ctx.commit(send_mail, outcome_mail(t, "refunded", choice.amount_cents))
    return "refunded"
