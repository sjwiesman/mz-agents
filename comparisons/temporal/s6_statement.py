"""S6. Monthly statement over a paginated invoice API.

Start with id ``statement:{customer_id}:{month}`` and
``WorkflowIDReusePolicy.REJECT_DUPLICATE`` so a second start for the same month
is refused while the closed run is still within namespace retention.

Each page is one activity, so a crash on page 150 replays pages 1 to 149 from
history and refetches only page 150. The activity returns per-currency sums
rather than invoices, which keeps history small. The run continues-as-new every
``PAGES_PER_RUN`` pages, carrying the cursor and the running totals.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from temporalio import activity, workflow

with workflow.unsafe.imports_passed_through():
    from comparisons.common.services import invoices
    from comparisons.temporal import activities as acts
    from comparisons.temporal.activities import SHORT

PAGES_PER_RUN = 50


@dataclass
class PageTotals:
    totals: dict[str, int]
    next_cursor: str | None


@dataclass
class StatementState:
    customer_id: str
    month: str
    cursor: str | None = None
    totals: dict[str, int] = field(default_factory=dict)
    pages_done: int = 0


@activity.defn
async def fetch_page_totals(customer_id: str, cursor: str | None) -> PageTotals:
    page = await invoices.list_page(customer_id, cursor)
    totals: dict[str, int] = {}
    for inv in page.invoices:
        totals[inv.currency] = totals.get(inv.currency, 0) + inv.total_cents
    return PageTotals(totals, page.next_cursor)


@workflow.defn
class StatementWorkflow:
    def __init__(self) -> None:
        self._pages_done = 0

    @workflow.run
    async def run(self, state: StatementState) -> dict[str, int]:
        for _ in range(PAGES_PER_RUN):
            page = await workflow.execute_activity(
                fetch_page_totals, args=[state.customer_id, state.cursor], **SHORT
            )
            for currency, cents in page.totals.items():
                state.totals[currency] = state.totals.get(currency, 0) + cents
            state.cursor = page.next_cursor
            state.pages_done += 1
            self._pages_done = state.pages_done
            if state.cursor is None:
                break
        else:
            workflow.continue_as_new(state)

        lines = "\n".join(f"{cur}: {cents / 100:.2f}" for cur, cents in sorted(state.totals.items()))
        await workflow.execute_activity(
            acts.send_email,
            args=[state.customer_id, f"Your statement for {state.month}", lines or "No invoices this month."],
            **SHORT,
        )
        return state.totals

    @workflow.query
    def pages_done(self) -> int:
        return self._pages_done


ACTIVITIES = [fetch_page_totals]
