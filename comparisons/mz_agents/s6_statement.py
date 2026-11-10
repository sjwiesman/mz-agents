"""S6. A monthly statement over up to 200 pages of invoices.

    build

Start one case per (customer, month):
`client.start("s6_statement", "cust-1:2026-10", {"customer_id": "cust-1", "month": "2026-10"})`.

Each page is a tool call whose answer is recorded in the case's ledger before
the next page is requested, so a crash on page 150 resumes with pages 1 to 149
answered from the ledger. The step re-runs from the top for every new page and
re-folds the recorded pages into the totals. The accumulator is never stored:
it is recomputed from the recorded answers.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime, timedelta

from pydantic import BaseModel

from comparisons.common.services import InvoicePage, invoices
from comparisons.mz_agents.s1_refund import Email, send_mail
from mz_agents.sdk import Ctx, Retry, Workflow, tool

wf = Workflow("s6_statement")


class StatementRequest(BaseModel):
    customer_id: str
    month: str  # YYYY-MM


class Statement(BaseModel):
    pages: int
    totals_cents: dict[str, int]


@tool("invoices.list_page", version="1", retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)))
async def list_page(customer_id: str, cursor: str | None) -> InvoicePage:
    return await invoices.list_page(customer_id, cursor)


def month_end(month: str) -> datetime:
    year, mon = map(int, month.split("-"))
    return datetime(year + mon // 12, mon % 12 + 1, 1, tzinfo=UTC)


@wf.step
async def build(ctx: Ctx, req: StatementRequest) -> Statement:
    await ctx.sleep_until(month_end(req.month), name="month-closed")
    totals: dict[str, int] = defaultdict(int)
    cursor: str | None = None
    pages = 0
    while True:
        # One round per unanswered page: the await ends the run until the answer
        # is recorded, then the step replays every earlier page from the ledger.
        page = await ctx.tool(list_page, req.customer_id, cursor)
        pages += 1
        for inv in page.invoices:
            totals[inv.currency] += inv.total_cents
        if page.next_cursor is None:
            break
        cursor = page.next_cursor
    lines = "\n".join(f"{currency}: {cents / 100:.2f}" for currency, cents in sorted(totals.items()))
    ctx.act(send_mail, Email(ref=ctx.key, purpose="statement", customer_id=req.customer_id,
                             subject=f"Your statement for {req.month}", body=lines))
    ctx.finish()
    return Statement(pages=pages, totals_cents=dict(totals))
