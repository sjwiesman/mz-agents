# Workflows and cases

This page shows how to declare a workflow, where its cases come from, how the body receives its input and how a case ends. It is for anyone writing their first real workflow.

A **workflow** is a named body. A **case** is one instance of the workflow, identified by a case ID, such as one stay of a support ticket in the view of open tickets. The engine runs the body once per case and again whenever something the case read changes, for as long as the case lives. See [How it works](../concepts/how-it-works.md) for the full cycle.

## Declare a workflow

```python
from datetime import timedelta
from pydantic import BaseModel
from mz_workflows import Ctx, Workflow, view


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

wf = Workflow("order_exception", cases=tickets, grace=timedelta(0))


@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ctx.log("handling ticket", order_id=ticket.order_id)
    return Remedy(kind="reply_only", rationale="nothing to do yet")
```

- `Workflow(name, cases=..., grace=..., children=...)` names the workflow. The name is stable: it appears in every key and every row the engine writes for the case.
- `@wf.run` declares the body. A workflow has exactly one body. The body takes `ctx` and the case input, and returns the case's current outcome. Returning does not end the case.
- The return value must be JSON-able: a pydantic model, a dataclass, or plain JSON values.

## Where cases come from

A case starts in one of three ways.

**From a relation.** Pass `cases=` a [view](reading-data.md) keyed by a row key column. A row entering the relation starts a case, and the row is the body's input. Your application inserts a row into `support.open_tickets`, and the case exists. You do not call the engine at all.

```python
wf = Workflow("order_exception", cases=tickets, grace=timedelta(0))    # tickets is keyed by case_id
```

A case of a relation is one **stay** of its row: it starts when the row enters the relation and ends when the row leaves. What the row leaving should mean decides which relation to use. See [Choosing the cases view](maintain-or-commit.md#choosing-the-cases-view).

**From code.** Declare the workflow without `cases=`, and start cases with `Client.start`:

```python
fraud_review = Workflow("fraud_review")

with Client(url) as client:
    handle = client.start("fraud_review", "cust-1", FraudInput(customer_id="cust-1"))
    print(handle.result(timedelta(seconds=30)).output)
```

`input` is any JSON-able value, or `None` for no input. See [Client](../reference/client.md).

**From a parent.** Another workflow declares the case with `ctx.child`. See [Child cases](child-cases.md).

## Stays and case IDs

A row that leaves the cases view and comes back starts a new case, with no memory of the last one: no recorded approvals, no sealed steps, no timers. Each stay has its own case ID:

| Stay | `ctx.stay` | `ctx.case_id` |
|---|---|---|
| The row's first stay | `0` | `t-1` |
| The row back after leaving once | `1` | `t-1~1` |
| The row back after leaving twice | `2` | `t-1~2` |

`ctx.key` is the row key, `t-1`, in every stay. Observable answers are shared by every stay of a row, so a new stay that asks the same prompt reuses the answer. Approvals belong to one stay, so a new stay asks the person again.

`grace=` keeps a stay alive across a short absence:

```python
tickets_wf = Workflow("support_chat", cases=open_tickets, grace=timedelta(minutes=10))
```

A row that comes back within `grace` resumes the same case, and nothing is undone. A row that stays away longer ends the case when `grace` has passed, counted from when it left. `grace=` is required with `cases=` and refused without it. A case that ends because its row left undoes what it maintains, so there is no default: `grace=timedelta(0)` ends the case as soon as the row leaves, and is a choice to write.

`Client.stays(workflow, key)` lists the case IDs of a row's stays, oldest first.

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
| `ctx.key` | The row key, for a case of a cases view. Otherwise the case ID |
| `ctx.stay` | Which stay of its row the case is: `0` for the first, `n` for the row's n-th return |
| `ctx.case_id` | The case ID: `ctx.key` for stay 0, `ctx.key~n` after |
| `ctx.now` | The snapshot's time, an aware UTC `datetime`. Use it in place of the wall clock |
| `ctx.workflow` | The `Workflow` being run |
| `ctx.reason` | Why this run started, for logs only. Never branch on it |
| `ctx.log(msg, level=, **fields)` | A structured log line, kept once per recorded run |

Everything else on `ctx` reads data, asks for something, or declares something. The [Ctx reference](../reference/ctx.md) lists every method.

## How a case ends

Returning from the body does not end the case. The return value is the case's **current outcome**, and the body runs again whenever something it read changes. A case ends in one of three ways:

| The case ends when | Maintained effects | Unsent commits |
|---|---|---|
| The body returns `ctx.end(value)` | committed | still sent |
| Its row leaves the cases view, after `grace` | undone | withdrawn |
| `Client.stop` or `mz-workflows stop` | undone | withdrawn |

Either way, what was committed and sent stays. See [Choosing maintain or commit](maintain-or-commit.md).

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    remedy = await ctx.step(choose, await ctx.step(triage, ticket))
    if remedy.kind == "refund":
        ctx.maintain(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
    order = ctx.rows(orders)[ticket.order_id]
    await ctx.sleep_until(order.paid_at + timedelta(days=120), name="window")
    return ctx.end(remedy)
```

Until the window closes, the case keeps tracking the data, and a run that omits the refund undoes it. When the timer fires, the body commits the refund and `ctx.end` ends the case. The engine checks that the ending run's reads are still current, then **accepts** it and **seals** the case: `value` is the case's result, and nothing re-runs it. See [Acceptance and seals](../concepts/acceptance-and-seals.md).

A result states a decision unless the body awaited the effect behind it. `ctx.end("wiped")` after a `ctx.commit(wipe, ...)` that was not awaited says the wipe was decided, and the gate may not have sent it yet. To end with a fact, await the effect first:

```python
await ctx.commit(wipe, Wipe(env_id=ctx.key))
return ctx.end("wiped")
```

`ctx.end` raises `UsageError` inside a step, an iteration, a check or an undo.

A workflow without a cases view lives until its body returns `ctx.end` or it is stopped.

A run that raises an exception **fails**. A failed case is not final: it runs again when anything that run read changes.

For a row you cannot proceed without, use `ctx.rows(view)[key]`. While the row is absent the run waits, and the body runs again once the row appears:

```python
order = ctx.rows(orders)[ticket.order_id]
```

See [Reading data](reading-data.md).

## Long-lived cases

A case whose row never leaves, and whose body never returns `ctx.end`, lives for as long as the workflow does. An entitlement workflow over every subscription is one. Such a case keeps its reads registered, and every change to a row it read runs the body again. Each run that calls an observable with new arguments calls the observable again, and a model behind it costs money each time. So for a long-lived case:

- Read only the fields the decision needs, with `fields=`, so unrelated changes do not run the body.
- Pass an observable only what its answer should depend on. An observable's answer is memoized by its arguments, so a run with the same arguments calls nothing. See [Observables](observables.md).
- Bound what the case can spend. A [budget](actions.md#limit-the-rate-and-value-of-effects) limits the rate and value of an action's effects. Budgets apply to actions only, so bound observations in the observable body or the service behind it, such as a per-row rate limit on a model call.

## Read the outcome and the result

- `Client.outcome(workflow, key)` returns the case's current outcome: what its newest done run that still holds returned, or the value it ended with. It reads a live case.
- `Client.result(workflow, key)` returns a `CaseResult` with `status` `"done"` once the case ended with `ctx.end`, or `"failed"` when its latest run raised. It returns `None` while the case has neither ended with `ctx.end` nor failed. `CaseHandle.result(timeout=)` waits for one.

For a workflow with a cases view, `key` is the row key, and both read the row's newest stay. `Client.describe` and `mz-workflows why` say where a case stands and what it waits on. See [Client](../reference/client.md) and [Operations](../operations/index.md).

## Related

- [How it works](../concepts/how-it-works.md)
- [Runs and reads](../concepts/runs-and-reads.md)
- [Reference: `Workflow`](../reference/declarations.md#workflow)
