# Programming guide

This guide shows you how to write workflows with the mz-workflows Python SDK, one task per page. It is for Python developers who have read [Getting started](../getting-started.md) and want to build real workflows and agents.

Every page is a worked how-to with complete code. The examples share one system: a support agent that reads tickets, decides on a remedy, refunds orders and emails customers. The pages link to the [concepts](../concepts/index.md) that explain why the engine behaves as it does, and to the [reference](../reference/index.md) for every parameter.

## The shape of a workflow

A workflow is an ordinary `async def` function, called the **body**. The engine runs the body for each **case**, one stay of a row in the workflow's cases view, from the top, against one consistent snapshot of the data. Each execution is a **run**. When anything the body read changes, the engine runs it again, and what it returns is the case's current outcome. The body never does I/O itself. It reads through `ctx`, asks models, observables and people through `ctx`, and declares external writes, called **effects**:

- `ctx.maintain` declares an effect that holds while the case declares it. A run that stops declaring it, or the row leaving, undoes it.
- `ctx.commit` declares an effect that happens once and stays.

Effects are admitted through a **gate**, once per business key. A case ends when its row leaves, when it is stopped, or when the body returns `ctx.end(value)`, which keeps what the body committed.

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ev = await ctx.step(triage, ticket)              # a step: fixed once it returns
    remedy = await ctx.step(choose, ev)              # a model and maybe a person
    if remedy.kind == "refund":
        ctx.maintain(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
    ctx.commit(send_email, Email(case_id=ctx.case_id, purpose="remedy", customer_id=ticket.customer_id,
                                 body=remedy.rationale))
    order = ctx.rows(orders)[ev.order_id]
    await ctx.sleep_until(order.paid_at + timedelta(days=120), name="window")
    return ctx.end(remedy)                           # the refund is permanent from here
```

## Tasks

| Page | You learn to |
|---|---|
| [Workflows and cases](workflows-and-cases.md) | Declare a workflow, start its cases from a table or from code, type the input, read the outcome, end a case, use stays and `grace` |
| [Reading data](reading-data.md) | Declare views, read rows with `ctx.rows`, read only the fields you need, read events |
| [Observables](observables.md) | Call an observable, put a model behind one, run calls in parallel, control memoization with arguments, `version` and keyed steps |
| [Giving a model tools](agents.md) | Offer views, observables and actions to a model with `mz_workflows.agents`, bind what the case decides, and run the model over them |
| [Asking people](approvals.md) | Request an approval, bind it to material fields, time it out, serve a reviewers' queue |
| [Choosing maintain or commit](maintain-or-commit.md) | Decide whether each effect is maintained or committed, and choose the cases view |
| [Declaring effects](actions.md) | Write an action, choose its business key, settle window, idempotency class and retry policy, classify failures, declare `undo=` and `update=` |
| [Keeping and retracting a decision](standing.md) | Read what the case last decided with `ctx.standing`, decide nothing with `ctx.keep`, and guard taking an effect back with `ctx.retracting` |
| [Handling effect outcomes](effect-outcomes.md) | Await an effect, handle `failed` and `unknown`, reissue, use `on_unknown=` |
| [Steps](steps.md) | Fix a decision once it is made, key a step, time it out |
| [Loops](loops.md) | Iterate with `ctx.each` and `ctx.loop`, and choose between them |
| [Choices and parallel waits](choices.md) | Take the first of several waits with `ctx.first`, wait for several with `ctx.all` |
| [Child cases](child-cases.md) | Start or join another workflow's case, share it, retain its result |
| [Timers and waiting on data](timers-and-waiting.md) | Sleep, wait for a row to satisfy a predicate, wait for an event, end a case at a time |
| [Sagas and `ctx.undo()`](sagas.md) | Declare undo actions, unwind a sequence of bookings |
| [The endpoint and code versions](endpoint-and-versions.md) | Serve your code, name a code version, roll out a change safely |
| [Testing workflows](testing.md) | Unit test steps in memory, check stability, run the real engine, place a change at a chosen point of a case's life, test how a case ends |

## Rules every body keeps

These follow from how the engine works. The [guarantees](../concepts/guarantees.md) page says what each one buys you.

- **The body is a function of what it reads.** Use `ctx.now` for the time. Do no I/O, no randomness, and no reading of process state outside `ctx`. A body that awaits anything other than a `ctx` call fails with `UsageError`.
- **Await every `Pending` you create.** An observation, approval or child that you create and never await fails the run. The one exception is the handle `ctx.maintain` and `ctx.commit` return, which you may leave unawaited to fire and forget.
- **Ask for each effect: if the reason goes away, should it be taken back?** Yes: `ctx.maintain`. No: `ctx.commit`. See [Choosing maintain or commit](maintain-or-commit.md).
- **Return `ctx.end(value)` when the work is done.** A plain return keeps the case live.
- **Return when you change your mind.** A run that returns lets the engine withdraw what it omits. A run that waits holds everything earlier runs declared. See [ownership](../concepts/ownership.md).
- **Decide inside a step when your own effect changes what you read.** See [Steps](steps.md) and the `changes=` lint in [Declaring effects](actions.md).
- **Pass an observable only what the answer should depend on.** An observable's arguments, a model's prompt among them, are the memo key of its answer. See [Observables](observables.md).

## Where to go next

- The [reference](../reference/index.md) lists every public name with its exact signature.
- [Patterns](../patterns/index.md) shows larger designs built from these pieces.
- [Operations](../operations/index.md) covers deploying, running and operating the engine.
