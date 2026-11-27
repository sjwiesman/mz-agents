# Child cases

This page shows how a workflow starts or joins a case of another workflow and waits for its result. It is for anyone who splits work into separate workflows, such as a fraud review shared by every ticket of one customer.

A **child** is a case that a parent declares. It is a full case with its own runs, reads and effects. It exists while some live parent declares it, and once it ends with `ctx.end` it exists for good. See [Parents and children](../concepts/parents-and-children.md).

## Start or join a child

```python
class FraudInput(BaseModel):
    customer_id: str


class FraudVerdict(BaseModel):
    risk: Literal["low", "medium", "high", "unknown"]
    reason: str


fraud_review = Workflow("fraud_review")


@fraud_review.run
async def assess(ctx: Ctx, inp: FraudInput) -> FraudVerdict:
    s = ctx.rows(signals).get(inp.customer_id)
    if s is None:
        return ctx.end(FraudVerdict(risk="unknown", reason="no risk signals"))
    ...


@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    ...
    if remedy.kind == "refund" and remedy.amount_cents > rules.fraud_review_over_cents:
        verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                                  output=FraudVerdict)
        if verdict.risk != "low":
            return Remedy(kind="escalate", rationale=f"fraud review: {verdict.risk}")
    ...
```

`ctx.child(workflow, key, input=None, *, output=None, timeout=None, retain=None)` declares the case `key` of `workflow` and returns a `Pending` to await for its result, validated into `output`.

A child delivers its result when it ends with `ctx.end(value)`: awaiting it returns `value`. A child body that returns without `ctx.end` keeps running, and its parent keeps waiting. So a child that answers a question ends as soon as it has the answer.

Serve both workflows from one endpoint. By default a workflow may start every other workflow its endpoint serves. Restrict that with `Workflow(children=[...])`.

## Children are shared

Every parent that declares the same (workflow, key) waits on one case. Key children by what makes them the same work. Here the fraud review is keyed by customer, so three tickets from one customer share one review and one set of model votes.

Because the child is shared, every parent must pass equal input. Awaiting raises `ChildInputMismatchError` when the child ran on another parent's input. Its `expected` and `got` attributes show both. Either pass equal input or put what differs into the key.

## When the child fails

If the child's latest run fails, awaiting raises `ChildFailedError` with the child's error. A failed run is not final: the child runs again when its reads change, and the parent runs again when the child does.

```python
try:
    verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                              output=FraudVerdict)
except ChildFailedError as e:
    return Remedy(kind="escalate", rationale=f"fraud review failed: {e.error}")
```

## Time out the wait

With `timeout=`, awaiting raises `ChildTimeoutError` if the child has neither ended nor failed by the deadline. The deadline is fixed when the body first awaits the child. The child keeps running while the parent declares it.

```python
try:
    verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                              output=FraudVerdict, timeout=timedelta(hours=1))
except ChildTimeoutError:
    return Remedy(kind="escalate", rationale="the fraud review did not end in time")
```

## Retain a result for a while

Without `retain=`, an ended child keeps its result for as long as the engine keeps the case, and every later parent that declares it reads that result. With `retain=`, the result expires that long after the child ends. After that, the next parent to declare the child runs it afresh. Its effects keep their identity, so those that already happened are not repeated.

```python
verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                          output=FraudVerdict, retain=timedelta(days=30))
```

A child declared with several retentions keeps the longest. A child some parent declares without `retain` keeps its result.

## What a parent owns of its child

A child that has not ended is part of what its parent declares. Until the parent's latest run declares the child, the child runs, but none of its effects are admitted. If an accepted run of the parent stops declaring a live child, the child stops existing, unless another parent still declares it. Its maintained effects are undone, and its commits that were not sent are withdrawn. What it committed stays. A child that ended with `ctx.end` is never undone by a parent dropping it.

## Children of a parent that ended

How the parent ends decides what happens to the children it declares:

- **The parent's row leaves, or the parent is stopped.** Its children end the same way, unless another parent still declares them: their maintained effects are undone, and their unsent commits are withdrawn.
- **The parent ends with `ctx.end`.** A run awaits every child it declares, so most of its children have ended by then. A child the ending run declared and did not get a result from, because its await raised `ChildTimeoutError` or `ChildFailedError`, keeps running and ends on its own. The parent's end commits what the child maintains: an effect the child stops declaring afterwards stays, and is not undone. See [Parents and children](../concepts/parents-and-children.md) and [Ownership](../concepts/ownership.md).

## Rules

- `ctx.child` raises `UsageError` on await if the parent may not start that workflow, or if one run starts the same child twice with different input.
- Child nesting must be acyclic. A workflow that declares itself, directly or through others, fails at a recursion limit.
- A check may not start a child.

## Related

- [Parents and children](../concepts/parents-and-children.md)
- [Reference: `ctx.child`](../reference/ctx.md#ctxchild), [child errors](../reference/errors.md#child-and-step-errors)
