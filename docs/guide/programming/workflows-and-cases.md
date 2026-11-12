# Workflows and cases

This page shows how to declare a workflow, where its cases come from, how the body receives its input and how a case ends. It is for anyone writing their first real workflow.

A **workflow** is a named body. A **case** is one instance of the workflow, identified by a case ID, such as one support ticket. The engine runs the body once per case and again whenever something the case read changes. See [How it works](../concepts/how-it-works.md) for the full cycle.

## Declare a workflow

```python
from datetime import timedelta
from pydantic import BaseModel
from mz_agents import Ctx, Workflow, view


class Ticket(BaseModel):
    order_id: str
    customer_id: str
    channel: str
    body: str


class Remedy(BaseModel):
    kind: str
    amount_cents: int = 0
    rationale: str


tickets = view("support.open_tickets", key="case_id", row=Ticket)

wf = Workflow("order_exception", cases=tickets)


@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ctx.log("handling ticket", order_id=ticket.order_id)
    return Remedy(kind="reply_only", rationale="nothing to do yet")
```

- `Workflow(name, cases=..., children=...)` names the workflow. The name is stable: it appears in every key and every row the engine writes for the case.
- `@wf.run` declares the body. A workflow has exactly one body. The body takes `ctx` and the case input, and returns the case's result.
- The return value must be JSON-able: a pydantic model, a dataclass, or plain JSON values.

## Where cases come from

A case starts in one of three ways.

**From a relation.** Pass `cases=` a [view](reading-data.md) keyed by the case ID column. Each row of the relation starts a case, and the row is the body's input. Your application inserts a row into `support.open_tickets`, and the case `case_id` exists. You do not call the engine at all.

```python
wf = Workflow("order_exception", cases=tickets)    # tickets is keyed by case_id
```

Deleting the row of a case that has not finished cancels it. Deleting the row of a finished case changes nothing: a finished case exists whatever its sources say.

**From code.** Declare the workflow without `cases=`, and start cases with `Client.start`:

```python
fraud_review = Workflow("fraud_review")

with Client(url) as client:
    handle = client.start("fraud_review", "cust-1", FraudInput(customer_id="cust-1"))
    print(handle.result(timedelta(seconds=30)).output)
```

`input` is any JSON-able value, or `None` for no input. See [Client](../reference/client.md).

**From a parent.** Another workflow declares the case with `ctx.child`. See [Child cases](child-cases.md).

## The input

The annotation of the body's second parameter is the type the input is validated into. With `cases=` and no annotation, the input is the view's row model. A case started with `None` receives `None`.

```python
@fraud_review.run
async def assess(ctx: Ctx, inp: FraudInput) -> FraudVerdict:
    ...
```

The input is itself a read. A body never runs on an input it cannot see: until the case's row or `input:` key is visible, the run waits.

## What `ctx` gives you

| Attribute | Meaning |
|---|---|
| `ctx.key` | The case ID, as a string |
| `ctx.now` | The snapshot's time, an aware UTC `datetime`. Use it in place of the wall clock |
| `ctx.workflow` | The `Workflow` being run |
| `ctx.reason` | Why this run started, for logs only. Never branch on it |
| `ctx.log(msg, level=, **fields)` | A structured log line, kept once per recorded run |

Everything else on `ctx` reads data, asks for something, or declares something. The [Ctx reference](../reference/ctx.md) lists every method.

## How a case ends

Returning from the body ends the case. The engine checks that the run's reads are still current, then **accepts** the run. The acceptance of a run that returns is the **case seal**: the case is **finished**, its output is the result, and nothing re-runs it. See [Acceptance and seals](../concepts/acceptance-and-seals.md).

A run that raises an exception **fails**. A failed case is not final: it runs again when anything that run read changes. Raising is the right response to data you cannot proceed without, because the case resumes by itself when the data arrives.

```python
def need(row, what: str):
    if row is None:
        raise LookupError(f"no {what}")    # fails the run, which re-runs when the row appears
    return row
```

`ctx.get` is the alternative: it waits for the row instead of failing. See [Reading data](reading-data.md).

## Keep a case open

Some decisions must keep tracking the data after the body returns. A refund may need reversing if a chargeback arrives a month later. `ctx.keep_open` keeps the case reactive for a period:

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ctx.keep_open(timedelta(days=120))
    if ctx.get(payments, ticket.order_id, fields=("open_chargeback",)).open_chargeback:
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    ...
```

While the window is open, a run that returns is accepted but does not end the case. Its return value is what the case currently decides, and the engine withdraws or undoes what it omits. When the timer fires, the body runs once more and that run ends the case. See [Timers and waiting on data](timers-and-waiting.md).

## Read the result

From an application, `Client.result(workflow, case_id)` returns a `CaseResult` with `status` `"done"` or `"failed"`, or `None` while the case has neither finished nor failed. `CaseHandle.result(timeout=)` waits for one. `Client.describe` and `mz-agents why` say where a case stands and what it waits on. See [Client](../reference/client.md) and [Operations](../operations/index.md).

## Related

- [How it works](../concepts/how-it-works.md)
- [Runs and reads](../concepts/runs-and-reads.md)
- [Reference: `Workflow`](../reference/declarations.md#workflow)
