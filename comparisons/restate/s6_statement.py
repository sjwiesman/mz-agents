"""S6. Monthly statement over up to 200 invoice pages.

One workflow per customer and month, keyed "customer_id:YYYY-MM", so a
scheduler that fires twice gets the same run. Each page is one ctx.run whose
journaled result is that page's per-currency subtotal and the next cursor, not
the raw invoices, so the journal stays small and a crash on page 150 replays
149 subtotals from the journal without calling the invoices API.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass

import restate
from restate import WorkflowContext

from comparisons.common.services import invoices, mail


@dataclass
class PageSummary:
    totals: dict[str, int]
    next_cursor: str | None


async def summarize_page(customer_id: str, cursor: str | None) -> PageSummary:
    page = await invoices.list_page(customer_id, cursor)
    totals: Counter[str] = Counter()
    for inv in page.invoices:
        totals[inv.currency] += inv.total_cents
    return PageSummary(dict(totals), page.next_cursor)


monthly_statement = restate.Workflow("MonthlyStatement")


@monthly_statement.main()
async def run(ctx: WorkflowContext, customer_id: str) -> dict[str, int]:
    totals: Counter[str] = Counter()
    cursor: str | None = None
    page_no = 0
    while True:
        summary = await ctx.run_typed(f"page {page_no}", summarize_page, customer_id=customer_id, cursor=cursor)
        totals.update(summary.totals)
        page_no += 1
        cursor = summary.next_cursor
        if cursor is None:
            break

    lines = "\n".join(f"{currency}: {cents / 100:.2f}" for currency, cents in sorted(totals.items()))
    await ctx.run_typed(
        "email statement",
        mail.send,
        to_customer_id=customer_id,
        subject=f"Your statement for {ctx.key().split(':', 1)[1]}",
        body=lines or "No invoices this month.",
    )
    return dict(totals)
