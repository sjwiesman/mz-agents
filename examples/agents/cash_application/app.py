"""Prepare a versioned allocation for treasury review. Only approved requests reach the ledger adapter."""

import hashlib
import re
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from examples.agents.cash_application.script import reply
from mz_workflows import ActionCtx, App, Ctx
from mz_workflows.agents import Turn


class Receipt(BaseModel):
    payment: str
    account: str
    currency: str
    cents: int = Field(gt=0)
    memo: str
    prepared_by: str


class References(BaseModel):
    documents: list[str] = Field(max_length=20)
    ambiguous: bool


class Balance(BaseModel):
    account: str
    currency: str
    revision: int
    open_cents: int


class Line(BaseModel):
    document: str
    revision: int
    cents: int


class Allocation(BaseModel):
    payment: str
    account: str
    currency: str
    cents: int
    lines: list[Line]


class Approval(BaseModel):
    fingerprint: str
    reviewer: str


class WorkItem(BaseModel):
    payment: str
    reason: Literal["manual_match", "missing_document", "account_mismatch", "amount_break", "approval"]
    residual_cents: int | None = None
    proposal: Allocation | None = None
    fingerprint: str | None = None


class Submitted(BaseModel):
    request_id: str


app = App("cash-application-1")
receipts = app.view("app.unapplied", "payment", Receipt)
balances = app.view("app.open_items", "document", Balance)
approvals = app.view("app.approvals", "payment", Approval)


requests = app.pool("requests", limit=5, window=timedelta(minutes=10))


def one_request(turn: Turn):
    yield requests.take("remittances", 1)


model = app.model("model", provider.adapter(reply), rules=one_request)
reader = app.agent(
    "reader",
    case=Receipt,
    model=model,
    output=References,
    instructions="Extract the invoice and credit note identifiers settled by this remittance. Preserve complete "
    "identifiers. Exclude deferred and disputed items. Mark unclear allocations or partial settlements ambiguous.",
)


@app.action(key=lambda item: item.payment)
async def review(item: WorkItem) -> WorkItem:
    print("Open exception", item.payment, item.reason)
    return item


@review.update
async def revise(previous: WorkItem, item: WorkItem) -> WorkItem:
    print("Update exception", item.payment, item.reason, "residual cents", item.residual_cents)
    return item


@review.undo
async def close(item: WorkItem) -> None:
    print("Close exception", item.payment)


@app.action(key=lambda allocation: allocation.payment)
async def submit(op: ActionCtx, allocation: Allocation) -> Submitted:
    # A real ledger must deduplicate payment IDs and atomically check the open-item revisions.
    print("Queue approved allocation", allocation.model_dump_json())
    return Submitted(request_id=op.id)


@app.workflow(over=receipts, uses=[balances, approvals, reader], maintain=[review], commit=[submit])
async def reconcile(ctx: Ctx, cash: Receipt) -> WorkItem | Submitted:
    run = await ctx.freeze(reader, cash, cash.memo)
    if run.stopped:
        return await ctx.maintain(review, WorkItem(payment=cash.payment, reason="manual_match"))
    refs = run.output
    ids = set(refs.documents)
    mentioned = set(re.findall(r"\b(?:INV|CR)-[0-9]+\b", cash.memo))
    if refs.ambiguous or not ids or len(ids) != len(refs.documents) or not ids <= mentioned:
        return await ctx.maintain(review, WorkItem(payment=cash.payment, reason="manual_match"))

    lines = []
    for document in sorted(ids):
        item = ctx.read(balances, document)
        if item is None:
            return await ctx.maintain(review, WorkItem(payment=cash.payment, reason="missing_document"))
        if item.account != cash.account or item.currency != cash.currency:
            return await ctx.maintain(review, WorkItem(payment=cash.payment, reason="account_mismatch"))
        if not item.open_cents or (item.open_cents < 0) != document.startswith("CR-"):
            return await ctx.maintain(review, WorkItem(payment=cash.payment, reason="manual_match"))
        lines.append(Line(document=document, revision=item.revision, cents=item.open_cents))

    residual = cash.cents - sum(line.cents for line in lines)
    if residual:
        return await ctx.maintain(
            review, WorkItem(payment=cash.payment, reason="amount_break", residual_cents=residual)
        )

    allocation = Allocation(
        payment=cash.payment, account=cash.account, currency=cash.currency, cents=cash.cents, lines=lines
    )
    # A net-zero correction can change the split across invoices. Approval binds every line and revision.
    fingerprint = hashlib.sha256(allocation.model_dump_json().encode()).hexdigest()
    approval = ctx.read(approvals, cash.payment)
    if not approval or approval.reviewer == cash.prepared_by or approval.fingerprint != fingerprint:
        return await ctx.maintain(
            review, WorkItem(payment=cash.payment, reason="approval", proposal=allocation, fingerprint=fingerprint)
        )
    return await ctx.commit(submit, allocation)
