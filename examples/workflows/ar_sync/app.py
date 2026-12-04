"""AR payment sync: every posted payment in the operating system is mirrored into the accounting system.

    cases: pull_ar_payments (a payment leaves when it is reversed)
    body:  read the payment and its invoice applications  ->  maintain post_payment
           read its period  ->  end the case once the period is closed

The usual way to build this is notify-then-fetch: a sink publishes "payment X
changed" to Kafka, a consumer reads the message, and calls an API that queries
the payment back out of Materialize. The message and the query are two reads at
two timestamps, so the query can run before the change it was told about is
visible to it, and come back empty. Fixing that means carrying the sink's
timestamp into every query.

Here there is no message and no second read. Each payment row is a case. A
change to the row, or to its applications, wakes the case, and the body reads
the payment at the timestamp that woke it. What it posts is always the payment
as one transaction left it: never missing, never half applied.

Why the posting is maintained. Ask of the effect: if the reason for this goes
away, should it be taken back? The reason is a posted payment in the operating
system. While the payment stands, the accounting system should hold it, as it
is now:

- A correction re-runs the body, which maintains the same business key (the
  payment number) with other args. The engine calls `update_payment`, and the
  payment is edited in place.
- A reversal takes the row out of the cases view. The case ends, and the engine
  calls `void_payment`.
- A payment keyed in and reversed within the settle window is never sent.

Why the case ends at period close. Once an AR period is closed, the books for it
are final, and a change to one of its payments is an adjusting entry for a
person to make, not an edit. The body reads the period, and once it is closed it
commits the posting and returns `ctx.end`: later corrections and reversals of
that payment leave the accounting system alone.

Serve it with `mz-workflows serve examples.workflows.ar_sync.app:ENDPOINT`.
"""

from __future__ import annotations

from datetime import date, timedelta

from pydantic import BaseModel

from mz_workflows import Ctx, Endpoint, Idempotent, Retry, Workflow, action, view


class Application(BaseModel):
    invoice: str
    amount_cents: int


class Payment(BaseModel):
    customer_id: str
    amount_cents: int
    currency: str
    paid_on: date
    period: str
    applications: list[Application]


class Period(BaseModel):
    closed: bool


class Posting(BaseModel):
    payment_number: str
    customer_id: str
    amount_cents: int
    currency: str
    paid_on: date
    applications: list[Application]


payments = view("mastermind.pull_ar_payments", key="payment_number", row=Payment)
periods = view("mastermind.ar_periods", key="period", row=Period)

ar_sync = Workflow("ar_sync", cases=payments, grace=timedelta(0))

# A stand-in for the accounting system, so the demo can inspect it.
LEDGER: dict[str, dict] = {}  # payment number -> the posted payment
CALLS: list[tuple[str, str]] = []  # (action, payment number), in the order the accounting system saw them

DAY = timedelta(days=1)
RETRY = Retry(max_attempts=5, backoff=timedelta(seconds=1))
SETTLE = timedelta(seconds=20)  # A payment keyed in and reversed within the window is never sent.


@action("accounting.void_payment", key=("payment_number",), idempotency=Idempotent(ttl=DAY), retry=RETRY)
async def void_payment(args: Posting, idempotency_key: str) -> None:
    LEDGER.pop(args.payment_number, None)
    CALLS.append(("void", args.payment_number))


@action("accounting.update_payment", key=("payment_number",), idempotency=Idempotent(ttl=DAY), retry=RETRY)
async def update_payment(args: Posting, idempotency_key: str) -> None:
    LEDGER[args.payment_number] = args.model_dump(mode="json")
    CALLS.append(("update", args.payment_number))


@action(
    "accounting.post_payment",
    key=("payment_number",),
    settle=SETTLE,
    idempotency=Idempotent(ttl=DAY),
    retry=RETRY,
    undo=void_payment,
    update=update_payment,
)
async def post_payment(args: Posting, idempotency_key: str) -> None:
    LEDGER[args.payment_number] = args.model_dump(mode="json")
    CALLS.append(("post", args.payment_number))


@ar_sync.run
async def sync(ctx: Ctx, p: Payment) -> str:
    posting = Posting(
        payment_number=ctx.key,
        customer_id=p.customer_id,
        amount_cents=p.amount_cents,
        currency=p.currency,
        paid_on=p.paid_on,
        applications=p.applications,
    )
    ctx.maintain(post_payment, posting)
    if ctx.rows(periods)[p.period].closed:
        ctx.commit(post_payment, posting)  # The books are final: the posting stays as it is.
        return ctx.end("closed")
    return "posted"


ENDPOINT = Endpoint(
    [ar_sync],
    actions=[post_payment, update_payment, void_payment],
    views=[payments, periods],
    code_version="ar-sync-1",
)
