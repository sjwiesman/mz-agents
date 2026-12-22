"""Prepare a versioned allocation for treasury review. Only approved requests reach the ledger adapter."""

import hashlib
import re
from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from mz_workflows import ActionCtx, App, Ctx
from mz_workflows.agents import Agent, Limits, Reply, Request, run_agent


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


requests = app.pool("requests", limit=5, window_ms=600_000)


def one_request(request: Request):
    yield requests.take("remittances", 1)


@app.observable(version=provider.VERSION, rules=one_request, timeout_ms=provider.TIMEOUT_MS)
async def model(request: Request) -> Reply:
    return await provider.complete(request)


reader = Agent(
    "remittance",
    model,
    Receipt,
    References,
    "Extract the invoice and credit note identifiers settled by this remittance. Preserve complete identifiers. "
    "Exclude deferred and disputed items. Mark unclear allocations or partial settlements ambiguous.",
    limits=Limits(turns=1, calls=0),
)


@app.compute(loops=[reader])
async def interpret(ctx: Ctx, receipt: Receipt) -> References:
    return (await run_agent(ctx, reader, receipt.model_dump_json(include={"memo"}), bindings=receipt)).output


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


@app.workflow(over=receipts, reads=[balances, approvals], calls=[interpret], maintain=[review], commit=[submit])
async def reconcile(ctx: Ctx, cash: Receipt) -> WorkItem | Submitted:
    refs = await ctx.step(interpret, cash)
    ids = set(refs.documents)
    mentioned = set(re.findall(r"\b(?:INV|CR)-[0-9]+\b", cash.memo))
    if refs.ambiguous or not ids or len(ids) != len(refs.documents) or not ids <= mentioned:
        return await ctx.maintain(review, WorkItem(payment=cash.payment, reason="manual_match"))

    lines = []
    for document in sorted(ids):
        item = ctx.rows(balances).get(document)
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
    approval = ctx.rows(approvals).get(cash.payment)
    if not approval or approval.reviewer == cash.prepared_by or approval.fingerprint != fingerprint:
        return await ctx.maintain(
            review, WorkItem(payment=cash.payment, reason="approval", proposal=allocation, fingerprint=fingerprint)
        )
    return await ctx.commit(submit, allocation)
