"""Invoice decisions and scripted providers for the local demo."""

import json
import os
from datetime import datetime

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx, HelperCtx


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


def record(action: str, op: ActionCtx) -> None:
    with open(os.environ["INVOICE_REQUESTS"], "a") as log:
        print(json.dumps([action, op.key, op.id]), file=log)


@app.action(key=lambda invoice: invoice)
async def hold(op: ActionCtx, target: str) -> str:
    record("set", op)
    return op.id


@hold.undo
async def clear(op: ActionCtx, receipt: str) -> None:
    record("clear", op)


@app.action(key=lambda invoice: invoice)
async def remind(op: ActionCtx, target: str) -> str:
    record("reminder", op)
    return f"sent-{op.key}"


@app.compute(uses=[receipts])
async def fully_received(ctx: HelperCtx, po: str, qty: int) -> bool:
    receipt = ctx.read(receipts, po)
    return receipt is not None and receipt.qty >= qty


@app.workflow(over=invoices, uses=[fully_received, terms], maintain=[hold], commit=[remind])
async def review(ctx: Ctx, invoice: Invoice) -> str:
    if await ctx.call(fully_received, invoice.po, invoice.qty):
        return "matched"
    ctx.maintain(hold, invoice.id)
    await ctx.sleep_until(invoice.remind_at)
    permission = ctx.read(terms, invoice.id)
    if permission and permission.allowed:
        return await ctx.commit(remind, invoice.id)
    return "short"


@app.workflow(over=invoices, uses=[review])
async def report(ctx: Ctx, invoice: Invoice) -> str | None:
    return ctx.read(review, invoice.id)
