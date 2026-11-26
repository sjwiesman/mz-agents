# Steps

This page shows how to use a step to fix a decision once it is made, so later changes to the data it read do not reopen it. It is for anyone whose workflow makes a decision that must not be re-made, such as a remedy a reviewer approved.

A body re-runs from the top whenever anything it read changes. That is what keeps a pending decision current. Once a decision is made and acted on, you usually want it to stay made. A **step** is a part of the body that is live while it runs and **sealed** once it returns: a later run that reaches the step gets the same result without running it, whatever the step's reads have become. See [Acceptance and seals](../concepts/acceptance-and-seals.md).

## Declare and run a step

```python
@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    paid = ctx.get(payments, ev.order_id, fields=("refunded_cents",))
    rules = ctx.get(policy)
    remedy = guard(await ctx.observe(decide, decide_prompt(ev.intent, ev.tracking)), ev, paid)
    if remedy.kind == "refund" and remedy.amount_cents > rules.auto_limit_cents:
        decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"),
                                      queue="refunds", timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            return Remedy(kind="reply_only", rationale=decision.note or "a reviewer declined the refund")
    return remedy


@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ev = await ctx.step(triage, ticket)
    remedy = await ctx.step(choose, ev)
    ...
```

- `@wf.step` declares a step of the workflow: `async def fn(ctx, *args) -> T`. Its arguments and return value must be JSON-able. Its parameter annotations are the types its arguments are validated into.
- `await ctx.step(fn, *args)` runs it inline, in the case's own run, and returns its result. What the step raises, the await raises.
- A step may make observations and ask approvals, commit effects, declare children, and run other steps. `ctx.maintain` inside a step raises `UsageError`, and so does `ctx.end`.

## What a step fixes

While the step runs, its reads are live like any other: a chargeback that opens while `choose` waits for the reviewer re-runs it, and the approval request leaves the queue. Once the step returns and the engine seals it, three things hold:

- A later run that reaches `ctx.step(choose, ev)` reads the seal and gets the same `Remedy` without running the step.
- A change to the policy or payment rows does not re-run the step, and does not re-ask the reviewer about a refund already made.
- The step's reads stop counting against the case. Only reads outside sealed steps re-run the body.

This is also how you read a field your own effect changes. `choose` reads `refunded_cents` inside the step. The refund changes that field, but the step is sealed by then, so its decision stands. A body that read the field outside a step would be rolled back by its own refund. See [Declare what an action changes](actions.md#declare-what-an-action-changes).

## Effects in a step

A step is a decision taken once, so what it does is a fact. Inside a step, declare effects with `ctx.commit`:

```python
@wf.step
async def onboard(ctx: Ctx, m: Merchant) -> str:
    report = await ctx.observe(credit_report, m.tax_id)
    decision = await ctx.approval("open", show=report, queue="onboarding")
    if decision.outcome != "approved":
        return "declined"
    acct = await ctx.commit(open_account, Account(merchant_id=m.id))
    return acct.account_id
```

A committed effect declared in a step is a fact once sent, whether or not later runs still reach the step. Before it is sent, it is withdrawn if no accepted run reaches the step any more. Effects that should follow the data, such as access or a hold, belong in the body outside the step, declared with `ctx.maintain`. See [Choosing maintain or commit](maintain-or-commit.md).

## A step's identity

A step's identity within the case is the step's name plus the hash of its arguments.

- **Without `key=`**, other arguments are another step instance. If a later accepted run stops reaching an instance, that instance is dropped: its effects that were not sent yet are withdrawn. Effects it sent stay.
- **With `key=`**, the step is named by the key, and reaching it with other arguments raises `StepInputChangedError`. Use a key when the step must run exactly once whatever its inputs become:

```python
summary = await ctx.step(summarize, history, key="summary")
```

## Time out a step

With `timeout=`, the await raises `ChildTimeoutError` once the step has waited past the deadline. The deadline is fixed when the step first waits.

```python
try:
    remedy = await ctx.step(choose, ev, timeout=timedelta(hours=8))
except ChildTimeoutError:
    remedy = Remedy(kind="escalate", rationale="no decision in time")
```

## What to put in a step

- A decision that should stay made once acted on.
- A decision that reads a field its own effect changes.
- Reads of a row many cases share, such as a policy row, so that a policy change re-runs only cases still deciding.
- Expensive work whose result you want fixed, so later runs read one seal.

Keep in the body what must keep tracking the data, such as the chargeback check that withdraws a maintained refund.

## Errors

`ctx.step` raises `UsageError` if the step belongs to another workflow or takes another number of arguments. Two steps of one workflow cannot share a name.

## Test a step

`run_step(choose, ev, rows=..., answers=...)` runs one step in memory. Calling a step directly, `await choose(ctx, ev)`, also works when you already have a `ctx`. See [Testing workflows](testing.md).

## Related

- [Acceptance and seals](../concepts/acceptance-and-seals.md)
- [Choosing maintain or commit](maintain-or-commit.md)
- [Reference: `@wf.step`](../reference/declarations.md#workflowstep), [`ctx.step`](../reference/ctx.md#ctxstep)
