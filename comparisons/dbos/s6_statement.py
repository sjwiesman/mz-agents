"""S6. Monthly statement over up to 200 invoice pages.

Each page fetch is a step, so its result is checkpointed. After a crash on
page 150 the workflow replays and reads pages 1 to 149 from checkpoints
instead of calling `invoices.list_page` again.
"""

from __future__ import annotations

from collections import defaultdict

from dbos import DBOS, SetWorkflowID

from comparisons.common.services import InvoicePage, invoices
from comparisons.dbos.s1_refund import send_mail


@DBOS.step(name="s6.fetch_page", retries_allowed=True, max_attempts=8)
async def fetch_page(customer_id: str, cursor: str | None) -> InvoicePage:
    return await invoices.list_page(customer_id, cursor)


@DBOS.workflow(name="s6.monthly_statement")
async def monthly_statement(customer_id: str, month: str) -> dict[str, int]:
    totals: dict[str, int] = defaultdict(int)
    cursor: str | None = None
    while True:
        page = await fetch_page(customer_id, cursor)
        for inv in page.invoices:
            totals[inv.currency] += inv.total_cents
        cursor = page.next_cursor
        if cursor is None:
            break
    body = "\n".join(f"{cur}: {cents / 100:.2f}" for cur, cents in sorted(totals.items()))
    await send_mail(customer_id, f"Your statement for {month}", body)
    return dict(totals)


async def build_statement(customer_id: str, month: str) -> None:
    # One statement per customer and month, however often it is requested.
    with SetWorkflowID(f"statement-{customer_id}-{month}"):
        await DBOS.start_workflow_async(monthly_statement, customer_id, month)
