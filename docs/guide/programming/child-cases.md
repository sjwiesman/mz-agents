# Child cases

This page shows how a workflow starts or joins a case of another workflow and waits for its result. It is for anyone who splits work into separate workflows, such as a fraud review shared by every ticket of one customer.

A **child** is a case that a parent declares. It is a full case with its own runs, reads and effects. It exists while some running parent declares it, and once it finishes it exists for good. See [Parents and children](../concepts/parents-and-children.md).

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
    s = ctx.read(signals, inp.customer_id)
    if s is None:
        return FraudVerdict(risk="unknown", reason="no risk signals")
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

With `timeout=`, awaiting raises `ChildTimeoutError` if the child has neither finished nor failed by the deadline. The deadline is fixed when the body first awaits the child. The child keeps running while the parent declares it.

```python
try:
    verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                              output=FraudVerdict, timeout=timedelta(hours=1))
except ChildTimeoutError:
    return Remedy(kind="escalate", rationale="the fraud review did not finish in time")
```

## Retain a result for a while

Without `retain=`, a finished child keeps its result for as long as the engine keeps the case, and every later parent that declares it reads that result. With `retain=`, the result expires that long after the child finishes. After that, the next parent to declare the child runs it afresh. Its effects keep their identity, so those that already happened are not repeated.

```python
verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                          output=FraudVerdict, retain=timedelta(days=30))
```

A child declared with several retentions keeps the longest. A child some parent declares without `retain` keeps its result.

## What a parent owns of its child

A child that has not finished is part of what its parent declares. Until the parent's latest run declares the child, the child runs, but none of its effects are admitted. If an accepted run of the parent stops declaring an unfinished child, the child stops existing, and its confirmed effects are undone or revisited like any withdrawn effect, unless another parent still declares it. A finished child is never undone by a parent dropping it. See [Parents and children](../concepts/parents-and-children.md) and [Ownership](../concepts/ownership.md).

## Rules

- `ctx.child` raises `UsageError` on await if the parent may not start that workflow, or if one run starts the same child twice with different input.
- Child nesting must be acyclic. A workflow that declares itself, directly or through others, fails at a recursion limit.
- A check may not start a child.

## Related

- [Parents and children](../concepts/parents-and-children.md)
- [Reference: `ctx.child`](../reference/ctx.md#ctxchild), [child errors](../reference/errors.md#child-and-step-errors)
