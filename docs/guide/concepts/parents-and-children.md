# Parents and children

This page explains child cases: how a parent declares one, when a child's effects may be admitted, what happens when a parent drops a child or ends, and why a child that ended keeps its effects. It is for workflow authors who split work across workflows.

## Declaring a child

A large refund needs a fraud review. The review is its own workflow, `fraud_review`, with one case per customer:

```python
fraud_review = Workflow("fraud_review")      # cases come only from parents

@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    ...
    if remedy.kind == "refund" and remedy.amount_cents > rules.fraud_review_over_cents:
        try:
            verdict = await ctx.child(fraud_review, ev.customer_id,
                                      FraudInput(customer_id=ev.customer_id),
                                      output=FraudVerdict, timeout=timedelta(hours=1),
                                      retain=timedelta(days=30))
        except ChildTimeoutError:
            return Remedy(kind="escalate", rationale="the fraud review did not end in time")
        if verdict.risk != "low":
            return Remedy(kind="escalate", rationale=f"fraud review: {verdict.risk}")
    ...
```

`ctx.child(workflow, key, input, output=...)` declares a **child** case, named (workflow, key). Awaiting it reads the child's result, the value the child's body passed to `ctx.end`. A child whose body only returns plain values stays live, and a parent that awaits it waits. End the child with `return ctx.end(verdict)`:

```python
@fraud_review.run
async def assess(ctx: Ctx, inp: FraudInput) -> FraudVerdict:
    s = ctx.rows(signals).get(ctx.key)
    if s is None:
        return ctx.end(FraudVerdict(risk="unknown", reason="no risk signals for customer"))
    ...
```

| The child | `await ctx.child(...)` |
|---|---|
| ended with `ctx.end` | returns its result, validated into `output` |

| latest run failed | raises `ChildFailedError`. The parent re-runs when the child does |
| ran on another parent's input | raises `ChildInputMismatchError` |
| not ended by `timeout=` | raises `ChildTimeoutError`. The child keeps running while the parent declares it |
| still live | the parent's run is pending on it |

## A child exists while a parent wants it

A live child exists while an owning run of an existing case declares it. It is a declaration of the parent, like an effect, and the [ownership](ownership.md) rules apply to it.

Children are shared. Every parent that declares the same (workflow, key) gets the same case. Two tickets from one customer wait on one fraud review. The child's input comes from the first parent to declare it, so pass equal input for an equal key, or key the child by whatever makes its input differ.

`retain=timedelta(days=30)` keeps an ended child's result for that long. A ticket that declares the same review within 30 days reads the result without running the review again. After the result expires, the next parent to declare the child runs it afresh.

## Settled: when a child's effects may be admitted

A child runs as soon as it exists. Its effects may only be admitted, though, once it is **settled**: the latest run of a parent that [stands](ownership.md#levels-of-certainty) declares it.

| Parent's latest run | The child |
|---|---|
| declares it, and the parent stands | settled. Its effects may be admitted, its steps may be sealed |
| declares it, but is rolled back or failed | runs, nothing is admitted |
| omits it, but is not accepted | held. Runs, nothing is admitted |
| omits it, and is accepted | no longer exists, unless another parent declares it or it ended with `ctx.end` |

A pending parent run settles its child. A parent that awaits its child is pending on it by definition. If that were not enough, neither would ever end.

So nothing is admitted for a child on behalf of a parent that is still deciding whether it wants the child. If a chargeback rolls the ticket back while the fraud review runs, the review keeps computing but sends nothing until the ticket's next run declares it again.

## Dropping a child

When a parent's accepted run omits a live child, and no other parent declares it, the child stops existing. Every effect the child maintained and did not commit becomes an orphan and is undone. What it committed stays. See [Undo](undo.md).

```mermaid
flowchart LR
    subgraph before["before"]
        P1["ticket run 6<br/>declares fraud_review"] --> C1["fraud_review<br/>owns a hold on the card"]
    end
    subgraph after["after an accepted run omits the child"]
        P2["ticket run 8<br/>accepted, no fraud_review"]
        C2["fraud_review<br/>no longer exists"] -.-> O["the card hold<br/>orphan, undone"]
    end
    before --> after
```

The undo waits for the parent too. A parent that is re-deciding may declare the dropped child again, and the child would then own its effects again. So a confirmed effect of a dropped child is undone only once the child's parents, to any depth, are [decided](ownership.md#levels-of-certainty). While a parent is pending or rolled back, nothing confirmed for a child it dropped is undone.

## When the parent ends

- **The parent ends with `ctx.end`.** Its ending run's children keep running, as that run declared them, and end on their own. The parent's end commits what they maintain: an effect a child stops declaring afterwards is not undone.
- **The parent's row leaves, or `client.stop` stops it.** The live children it declared end the same way: what they maintained and did not commit is undone, and their unsent commits are withdrawn.

## A child that ended keeps its effects

Once a child ends with `ctx.end`, it exists for good, whatever its parents declare afterwards. It is settled, what its ending run maintains is committed, and it owns exactly what that run declared.

So a parent that drops an ended child withdraws nothing from it. If the fraud review ended and its effects were confirmed, and the ticket later takes another branch, the review's effects stay. Other cases may have read the review's result, and undoing its work behind their backs would make that result false.

If you want an ended child's work reversed, the parent must do it explicitly, with an effect of its own that reverses it.

## Next

Read [Time](time.md) for timers, deadlines and the clock.
