"""S6. A monthly statement over up to 200 pages of invoices.

Start one case per (customer, month):
`client.start("s6_statement", "cust-1:2026-10", {"customer_id": "cust-1", "month": "2026-10"})`.

Each page is one iteration of `ctx.loop`: an observation, folded into the running
totals the iteration leaves as its state. A sealed iteration is a checkpoint,
so a run for page 150 starts from the totals of page 149 instead of replaying
the pages before it, and a crash on page 150 fetches no earlier page again.
The statement mail is committed, and returning `ctx.end` ends the case.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from pydantic import BaseModel

from comparisons.common.services import InvoicePage, invoices
from comparisons.mz_workflows.s1_refund import Email, send_mail
from mz_workflows import Ctx, Retry, Workflow, observable


class StatementRequest(BaseModel):
    customer_id: str
    month: str  # YYYY-MM


class Statement(BaseModel):
    pages: int
    totals_cents: dict[str, int]


class Running(BaseModel):
    """The statement so far, and the cursor of the next page."""

    cursor: str | None = None
    pages: int = 0
    totals_cents: dict[str, int] = {}

    def add(self, page: InvoicePage) -> Running:
        totals = dict(self.totals_cents)
        for inv in page.invoices:
            totals[inv.currency] = totals.get(inv.currency, 0) + inv.total_cents
        return Running(cursor=page.next_cursor, pages=self.pages + 1, totals_cents=totals)


@observable("invoices.list_page", version="1", retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)))
async def list_page(customer_id: str, cursor: str | None) -> InvoicePage:
    return await invoices.list_page(customer_id, cursor)


def month_end(month: str) -> datetime:
    year, mon = map(int, month.split("-"))
    return datetime(year + mon // 12, mon % 12 + 1, 1, tzinfo=UTC)


wf = Workflow("s6_statement")


@wf.run
async def build(ctx: Ctx, req: StatementRequest) -> Statement:
    await ctx.sleep_until(month_end(req.month), name="month-closed")
    pages = ctx.loop("pages", init=Running())
    async for it in pages:
        page = await ctx.observe(list_page, req.customer_id, it.state.cursor)
        it.state = it.state.add(page)
        if page.next_cursor is None:
            it.stop()
    done = pages.state
    lines = "\n".join(f"{currency}: {cents / 100:.2f}" for currency, cents in sorted(done.totals_cents.items()))
    ctx.commit(
        send_mail,
        Email(
            ref=ctx.key,
            purpose="statement",
            customer_id=req.customer_id,
            subject=f"Your statement for {req.month}",
            body=lines,
        ),
    )
    return ctx.end(Statement(pages=done.pages, totals_cents=done.totals_cents))
