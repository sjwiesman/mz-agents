# Page through results with a loop

This recipe fetches a paginated API page by page and folds the pages into a running total, with each page a checkpoint. It is for developers who build statements, exports, or any accumulation over a long sequence, and who need a crash halfway not to fetch everything again.

## The problem

At the end of each month, every customer gets a statement that totals their invoices by currency. The billing API returns invoices a page at a time, with a cursor to the next page, and a large customer has hundreds of pages. A runtime restart at page 150 must not fetch pages 1 to 149 again.

## The code

```python
from datetime import UTC, datetime, timedelta

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Retry, Workflow, observable
from support.clients import invoices
from support.common import Email, send_mail


class StatementRequest(BaseModel):
    customer_id: str
    month: str  # YYYY-MM


class Invoice(BaseModel):
    currency: str
    total_cents: int


class InvoicePage(BaseModel):
    invoices: list[Invoice]
    next_cursor: str | None


class Running(BaseModel):
    """The statement so far, and the cursor of the next page."""
    cursor: str | None = None
    pages: int = 0
    totals_cents: dict[str, int] = {}

    def add(self, page: InvoicePage) -> "Running":
        totals = dict(self.totals_cents)
        for inv in page.invoices:
            totals[inv.currency] = totals.get(inv.currency, 0) + inv.total_cents
        return Running(cursor=page.next_cursor, pages=self.pages + 1, totals_cents=totals)


@observable("invoices.list_page", version="1", retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)))
async def list_page(customer_id: str, month: str, cursor: str | None) -> InvoicePage:
    return await invoices.list_page(customer_id, month, cursor)


def month_end(month: str) -> datetime:
    year, mon = map(int, month.split("-"))
    return datetime(year + mon // 12, mon % 12 + 1, 1, tzinfo=UTC)


wf = Workflow("statement")


@wf.run
async def build(ctx: Ctx, req: StatementRequest) -> Running:
    await ctx.sleep_until(month_end(req.month), name="month-closed")
    pages = ctx.loop("pages", init=Running())
    async for it in pages:
        page = await ctx.observe(list_page, req.customer_id, req.month, it.state.cursor)
        it.state = it.state.add(page)
        if page.next_cursor is None:
            it.stop()
    done = pages.state
    lines = "\n".join(f"{cur}: {cents / 100:.2f}" for cur, cents in sorted(done.totals_cents.items()))
    ctx.commit(send_mail, Email(
        ref=ctx.key,
        purpose="statement",
        customer_id=req.customer_id,
        subject=f"Your statement for {req.month}",
        body=lines,
    ))
    return ctx.end(done)


ENDPOINT = Endpoint([wf], actions=[send_mail], observables=[list_page], code_version="statements-1")
```

Start one case per customer and month: `client.start("statement", "cust-1:2026-10", {"customer_id": "cust-1", "month": "2026-10"})`.

`ctx.loop(name, init=)` runs iterations until one calls `it.stop()`. Iteration *i* sees the state iteration *i - 1* left in `it.state`, starting from `init`. Each iteration is a sealed scope: once it ends and is sealed, its state is the loop's checkpoint. A later run of the body reads only the newest checkpoint and starts after it, so a run costs the same at page 200 as at page 2. Once the stopping iteration is sealed, a run skips the loop and reads `pages.state`. See [Acceptance and seals](../concepts/acceptance-and-seals.md).

`ctx.sleep_until(..., name=)` waits for an absolute time taken from data. The waiting run is the case's decision until the month closes: it declares nothing yet, and nothing earlier is held. See [Time](../concepts/time.md).

## When things change

| Situation | What happens |
|---|---|
| The runtime restarts at page 150 | The next run starts from the checkpoint of page 149. No earlier page is fetched again. |
| An invoice is added to a page already folded in | Not seen. The observable's answer is a recorded observation, and the iteration is sealed. |
| A page call fails after its retries | Awaiting the observable raises `ObservableError` and the run fails. The error result expires after the runtime's error-retry interval, the call opens again, and the loop resumes at that page. |
| The case is started before the month ends | The body waits on the timer. Nothing is fetched until the month closes. |
| The billing API would answer a repeated call differently | The first answer recorded for the call is the one the loop uses. Later runs read it and do not call again. |

## Pitfalls

- **Long sequential loops are slow.** Each iteration costs at least one pass through the engine, where a replay-based engine appends to a local log. A loop of hundreds of fast iterations is a poor fit. If the pages do not need checkpoints, fetch several in one observation and fold them there.
- **Nothing here is reactive.** The loop reads no data that changes, so the reactive model adds nothing to it. Use it for its checkpoints.
- **Keep the state small.** Each sealed iteration stores the state it left. A state that carries every invoice grows with the loop. Carry totals and a cursor.
- **The loop is reused only for the same input and `init`.** Changing either raises `StepInputChangedError` on await.
- **Observables must be safe to repeat.** An observation can run more than once around a crash. Fetching a page is safe. Marking invoices as billed is an action.

## See also

- [Acceptance and seals](../concepts/acceptance-and-seals.md), [Runs and reads](../concepts/runs-and-reads.md), [Time](../concepts/time.md)
- [An agent loop with observables](agent-loop.md), for `ctx.each` over events
- [Reference](../reference/index.md) for `ctx.loop`, `ctx.observe` and `ctx.sleep_until`
