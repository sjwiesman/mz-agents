"""S2 with change data capture: a refund that follows a live decision.

The decision is a table. Each ticket's `outcome` is recomputed whenever its
inputs change: the chargeback flag, the policy, the reviewer's answer and the
clock. Three outputs follow it:

- `refunds`, the tickets whose outcome is "refund". `maintain` refunds on
  insertion and reverses on retraction, so a chargeback that opens after the
  refund reaches `payments.reverse_refund` as a retraction.
- `pending`, the requests a person must answer. It is written to the reviewers'
  queue table as a snapshot, so a request leaves the queue when its row is
  retracted and returns when it is inserted again. No withdrawal code.
- `replies`, the outcomes that only mail the customer.

The model is asked once per ticket. `asof_now_join` reads the order and payment
at the ticket's arrival and never updates, and the UDF's answer is memoized
until the row is deleted and cached on disk across restarts. Without that the
refund itself, which changes `refunded_cents`, would ask the model again.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pathway as pw

from comparisons.common.services import Order, PaymentState, Ticket, llm, mail, payments
from comparisons.pathway.app import Ledger, Sources, maintain, once

APPROVAL_TIMEOUT = timedelta(hours=4)
CHARGEBACK_WINDOW = timedelta(days=120)
NEVER = datetime(2200, 1, 1, tzinfo=UTC)  # No answer. Timestamps are i64 nanoseconds.

TEXT = {
    "refunded": "We refunded {amount:.2f}.",
    "declined": "We reviewed your request and cannot refund this order.",
    "reply_only": "Thanks for writing in. We looked into your order.",
    "refund_failed": "We could not issue your refund and have passed it to a specialist.",
    "chargeback": "A chargeback is in progress for this order, so we cannot refund it directly.",
    "reversed": "Your refund was reversed because of a chargeback. A specialist will follow up.",
}


@pw.udf(
    executor=pw.udfs.async_executor(retry_strategy=pw.udfs.ExponentialBackoffRetryStrategy(max_retries=5)),
    cache_strategy=pw.udfs.DiskCache(),
)
async def remedy_cents(ticket_id: str, order_id: str, customer_id: str, body: str, total: int, refunded: int) -> int:
    """The refund the model proposes, or 0 for a reply."""
    order = Order(order_id, customer_id, total, None)
    r = await llm.remedy(Ticket(ticket_id, order_id, customer_id, body), order, PaymentState(order_id, refunded, False))
    return r.amount_cents if r.kind == "refund" and 0 < r.amount_cents <= total else 0


def decisions(src: Sources) -> pw.Table:
    accounts = src.orders.join(src.payment_state, pw.left.order_id == pw.right.order_id).select(
        pw.left.order_id, pw.left.total_cents, pw.right.refunded_cents
    )
    seen = src.tickets.asof_now_join(accounts, pw.left.order_id == pw.right.order_id).select(
        *pw.left,
        amount=remedy_cents(
            pw.left.ticket_id,
            pw.left.order_id,
            pw.left.customer_id,
            pw.left.body,
            pw.right.total_cents,
            pw.right.refunded_cents,
        ),
    )
    live = (
        seen.join_left(src.payment_state, pw.left.order_id == pw.right.order_id, id=pw.left.id)
        .select(*pw.left, chargeback=pw.coalesce(pw.right.open_chargeback, False))
        .join_left(src.approvals, pw.left.ticket_id == pw.right.ticket_id, id=pw.left.id)
        .select(*pw.left, approved=pw.right.approved, decided_at=pw.coalesce(pw.right.decided_at, NEVER))
        .join(src.refund_policy, id=pw.left.id)
        .select(*pw.left, limit=pw.right.auto_limit_cents)
        .join(src.clock, id=pw.left.id)
        .select(*pw.left, now=pw.right.now)
    )
    deadline = pw.this.opened_at + APPROVAL_TIMEOUT
    answered = pw.this.decided_at <= deadline
    asks = pw.this.amount > pw.this.limit
    return live.select(
        pw.this.ticket_id,
        pw.this.order_id,
        pw.this.customer_id,
        pw.this.body,
        pw.this.amount,
        outcome=pw.if_else(
            pw.this.amount == 0,
            "reply_only",
            pw.if_else(
                asks & ((answered & ~pw.coalesce(pw.this.approved, False)) | (~answered & (pw.this.now >= deadline))),
                "declined",
                pw.if_else(
                    # After the window a refund is final: a chargeback no longer retracts it.
                    pw.this.chargeback & (pw.this.now < pw.this.opened_at + CHARGEBACK_WINDOW),
                    "chargeback",
                    pw.if_else(~asks | answered, "refund", "pending"),
                ),
            ),
        ),
    )


def wire(src: Sources, ledger: Ledger) -> pw.Table:
    """Attaches the effects and returns the reviewers' queue, which `app` writes
    to Postgres with `pw.io.postgres.write(..., output_table_type="snapshot")`."""
    d = decisions(src)

    async def mail_outcome(row: dict, outcome: str) -> None:
        body = TEXT[outcome].format(amount=row["amount"] / 100)
        await mail.send(row["customer_id"], "About your support request", body)

    async def refund(row: dict, key: str) -> None:
        await payments.refund(row["order_id"], row["amount"], key)
        await mail_outcome(row, "refunded")

    async def reverse(row: dict, key: str) -> None:
        await payments.reverse_refund(row["order_id"], row["amount"], key)
        await mail_outcome(row, "reversed")

    maintain(
        d.filter(pw.this.outcome == "refund"),
        ledger,
        "refund",
        lambda r: r["ticket_id"],
        refund,
        reverse,
        on_failure=lambda row, key: mail_outcome(row, "refund_failed"),
    )

    async def reply(row: dict, key: str) -> None:
        await mail_outcome(row, row["outcome"])

    replies = d.filter((pw.this.outcome != "refund") & (pw.this.outcome != "pending"))
    once(replies, ledger, "mail", lambda r: f"{r['ticket_id']}:{r['outcome']}", reply)
    pending = d.filter(pw.this.outcome == "pending")
    return pending.select(pw.this.ticket_id, pw.this.order_id, pw.this.body, pw.this.amount)
