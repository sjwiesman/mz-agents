"""Invoice decisions and scripted providers for the local demo."""

import json
import os
from datetime import datetime

from pydantic import BaseModel

from mz_workflows import App, Ctx, Operation


class Invoice(BaseModel):
    id: str
    po: str
    qty: int
    remind_at: datetime


class Receipt(BaseModel):
    qty: int


class Terms(BaseModel):
    allowed: bool


app = App("invoices-2")
invoices = app.view("billing.invoices", "id", Invoice)
receipts = app.view("billing.receipts", "po", Receipt)
terms = app.view("billing.terms", "id", Terms)


def record(action: str, op: Operation[str, str]) -> None:
    with open(os.environ["INVOICE_REQUESTS"], "a") as log:
        print(json.dumps([action, op.key, op.id, op.sequence]), file=log)


@app.action("maintain", key=lambda invoice: invoice)
async def hold(op: Operation[str, str]) -> str:
    record("set" if op.target else "clear", op)
    if op.target == "lost":
        raise TimeoutError("scripted lost response")
    return f"hold-{op.sequence}"


@app.action("commit", key=lambda invoice: invoice)
async def remind(op: Operation[str, str]) -> str:
    record("reminder", op)
    return f"sent-{op.key}"


@app.compute(reads=[receipts])
async def fully_received(ctx: Ctx, po: str, qty: int) -> bool:
    receipt = ctx.rows(receipts).get(po)
    return receipt is not None and receipt.qty >= qty


@app.workflow(over=invoices, calls=[fully_received], reads=[terms], actions=[hold, remind])
async def review(ctx: Ctx, invoice: Invoice) -> str:
    if await ctx.compute(fully_received, invoice.po, invoice.qty):
        return "matched"
    ctx.maintain(hold, invoice.id)
    await ctx.sleep_until(invoice.remind_at)
    permission = ctx.rows(terms).get(invoice.id)
    if permission and permission.allowed:
        return await ctx.commit(remind, invoice.id)
    return "short"


@app.workflow(over=invoices, reads=[review])
async def report(ctx: Ctx, invoice: Invoice) -> str:
    return ctx.rows(review)[invoice.id]
