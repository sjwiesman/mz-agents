from pydantic import BaseModel

from mz_workflows import App, Ctx


class Invoice(BaseModel):
    id: str
    po: str
    qty: int


class Receipt(BaseModel):
    qty: int


app = App("invoices-1")
invoices = app.view("billing.invoices", "id", Invoice)
receipts = app.view("billing.receipts", "po", Receipt)


@app.compute(reads=[receipts])
async def fully_received(ctx: Ctx, po: str, qty: int) -> bool:
    receipt = ctx.rows(receipts).get(po)
    return receipt is not None and receipt.qty >= qty


@app.workflow(over=invoices, calls=[fully_received])
async def review(ctx: Ctx, invoice: Invoice) -> str:
    if await ctx.compute(fully_received, invoice.po, invoice.qty):
        return "matched"
    return "short"


@app.workflow(over=invoices, reads=[review])
async def report(ctx: Ctx, invoice: Invoice) -> str:
    return ctx.rows(review)[invoice.id]
