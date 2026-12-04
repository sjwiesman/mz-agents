# Handling effect outcomes

This page shows what awaiting an effect's handle, from `ctx.maintain` or `ctx.commit`, returns or raises for each way an effect can end, and how to respond: going on with a result, taking a failure path, reissuing, or letting an operator settle an effect whose outcome is unknown. It is for anyone who awaits an effect and must handle it not going to plan.

An awaited effect is a read of its outcome. The run waits until the gate has a final answer, then the body runs again and the await returns or raises. See [Effects](../concepts/effects.md) for the states an effect passes through.

## The outcomes at a glance

| The effect ends | Awaiting its handle |
|---|---|
| `confirmed`: the target wrote | returns the action body's result, validated into its return annotation |
| `failed`: the target refused, and no request for the effect wrote | raises `EffectFailedError` |
| `unknown`: the effect may have written, and the engine cannot tell | waits for an operator's decision, then returns, reissues or raises `EffectAbandonedError`. With `on_unknown="raise"`, raises `EffectUnknownError` at once |
| `compensated`: it was maintained, confirmed, then undone by this case's `ctx.undo()` | raises `EffectUndoneError`, a subclass of `EffectFailedError` that carries the original result |
| `compensated` by the engine after a withdrawal, then maintained again | the case declares the next issue, and the await returns that issue's outcome. See [An undone effect declared again](#an-undone-effect-declared-again) |
| never sent, because another version of its business key holds the key in a final state | raises `EffectSupersededError` |
| not final by the `timeout=` deadline | raises `EffectTimeoutError` |

Every one of these errors is an `EffectError`, with `effect_id`, `state` and `issue` attributes. Catch `EffectError` to handle them all.

## Go on with the result

```python
receipt = await ctx.maintain(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
ctx.log("refunded", refund_id=receipt.refund_id)
```

The result is a value the body reads, so a booking reference or a refund ID flows into later decisions.

## Handle a failure

A `failed` effect is one the engine knows did not write: every request was refused cleanly, by `PermanentError`, a type in `permanent=`, or a retryable refusal with no attempt left.

```python
try:
    await ctx.maintain(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
except EffectFailedError as e:
    remedy = Remedy(kind="escalate", rationale=f"the payment provider refused the refund: {e}")
```

`EffectUndoneError` and `EffectAbandonedError` are subclasses of `EffectFailedError`, so this handler catches them too. Catch a subclass first when you handle it differently.

A failed effect keeps its business key against other versions. If your body declares a refund of $40 and it fails, no other refund of that order runs in its place, whatever another case wants, unless an operator's conflict resolution chooses another version. The body that sees the failure decides whether the key is used again, by reissuing.

## Reissue a failed effect

A failed effect is never sent again under its ID. To try it again, pass the error to `ctx.maintain` or `ctx.commit` as `reissue=`. That declares the effect under its next **issue**, which is a different effect ID, a different idempotency key and a fresh attempt budget. The args may differ from the failed effect's, under the same action and business key: a refused booking of hotel A may be reissued as hotel B. The failed effect yields its business key to that reissue alone, and the reissue takes its place among the run's declarations.

```python
try:
    await ctx.maintain(reship, Reship(order_id=o))
except EffectFailedError as e:
    if e.state == "failed" and ctx.now < deadline:
        await ctx.maintain(reship, Reship(order_id=o), reissue=e)
    else:
        raise
```

`reissue=` on `ctx.maintain` takes the error of a `failed` effect, `EffectFailedError`, or of a `compensated` one, `EffectUndoneError`, of the same action and business key. It raises `UsageError` for an error of another action or key, for an `EffectUnknownError`, an `EffectAbandonedError` and an `EffectSupersededError`. An effect whose outcome is unknown is reissued only on an operator's decision, as the next section shows.

Passing an `EffectUndoneError` as `reissue=` declares a compensated effect anew. A body sees that error only for an effect its own case undid with `ctx.undo()`:

```python
try:
    await ctx.maintain(ship, shipment)
except EffectUndoneError as e:
    await ctx.maintain(ship, shipment, reissue=e)
```

`ctx.commit` takes `reissue=` for a `failed` effect only: a commit is never redone after it was sent, but a failed one did not write.

```python
sent = ctx.outcome(send_invoice, mail, once_per="row")
if sent is not None and sent.reissuable:
    ctx.commit(send_invoice, mail, reissue=sent.error)
else:
    ctx.commit(send_invoice, mail)
```

## Read an outcome without declaring

`ctx.outcome(action, args, *, reissue=None, once_per=None)` reads what became of the effect `ctx.maintain(action, args, reissue=reissue)` would declare, or with `once_per`, the one `ctx.commit` would. It declares nothing and does not wait: it returns None while the effect has no final state, and the body runs again when the outcome appears. `EffectHandle.outcome` is the same read on a handle. Both name exactly the effect the declaration names, the next issue after an engine undo or an operator's `reissue` included.

The `EffectOutcome` has `state`, `result` and `error`, the error an await would raise. `stored_failure` is true for a `failed` effect and for one an operator abandoned: facts that are stored and never change. `reissuable` is true when `error` may be passed as `reissue=`: a `failed` effect, and a `compensated` one.

A reissue is a decision, so make it on a condition that cannot loop forever. Each reissue that fails raises again, and your body reaches the `except` again on the next run.

## Unknown effects

An effect is `unknown` when the engine cannot tell whether it happened and cannot safely try again. Typical causes:

- A `NotIdempotent` action whose response was lost, or whose runtime crashed after the request may have left.
- An `Idempotent` action that stayed uncertain past its idempotency window, or ran out of attempts while uncertain.
- An action body that raised an exception it did not classify. See [Classify failures](actions.md#classify-failures).
- A refusal that followed an uncertain request, which says nothing about the earlier request.

Only a person can settle such an effect, by checking the target. So by default awaiting an `unknown` effect waits for an **operator's decision** and applies it. The run is pending meanwhile, like any wait, and `mz-workflows why` names the decision the case waits for. The operator writes one of three choices, once:

| Decision | Meaning | Awaiting the effect |
|---|---|---|
| `done` | The operator found the write at the target | returns the result the operator recorded, validated into the action's return annotation |
| `reissue` | The operator chose to send it again, accepting that both requests may have written | sends the effect again under a new issue and returns that effect's outcome |
| `abandon` | The operator chose to give it up | raises `EffectAbandonedError`, a subclass of `EffectFailedError` |

Your code needs no special handling for the default. An `except EffectFailedError` that handles a refusal also handles an abandoned effect:

```python
try:
    receipt = await ctx.maintain(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
except EffectFailedError as e:      # failed, or abandoned by an operator
    return Remedy(kind="escalate", rationale=f"the refund did not go through: {e}")
```

On `done` and `abandon` the original effect stays `unknown`, keeps its business key, and is never undone. On `reissue` the original stays `unknown` and yields its key to the reissue. If the reissue itself ends `unknown`, the await waits for a decision on the reissue.

### Decide as an operator

Operators list unknown effects and decide them through the client or the CLI:

```python
with Client(url) as client:
    for e in client.unknown_effects():
        print(e.effect_id, e.action, e.args, e.decision)
    client.decide("9f86d081884c7d65", "done", by="ann", result={"refund_id": "re_123"},
                  note="found at the provider")
```

`Client.decide(effect_id, choice, *, by, result=None, note=None)` takes `"done"`, `"reissue"` or `"abandon"`. `result` is allowed only with `"done"`. A decision is written once, only while the effect is `unknown`, and is never changed. The CLI form is `mz-workflows decide`. See [Client](../reference/client.md#clientdecide) and [Operations](../operations/index.md).

### Raise instead of waiting

When the body has something better to do than wait for a person, pass `on_unknown="raise"`. An `unknown` effect then raises `EffectUnknownError` at once:

```python
try:
    await ctx.commit(send_email, notice, on_unknown="raise")
except EffectUnknownError:
    ctx.log("the notice may not have been sent, continuing")
```

The effect is still `unknown` and still awaits an operator. A later declaration of the same effect in the default `"wait"` mode waits for the decision. You cannot reissue it with `reissue=`.

A body that does not catch `EffectUnknownError` fails its run, and the case holds what it owns until the run is replaced.

## An undone effect declared again

Every `ctx.maintain` reads which issue of the effect your case uses. When the engine undid a maintained effect because an accepted run withdrew it, or because the case's row left, and your case declares the effect again, the case gets the next issue: a new effect ID that the gate sends like a first declaration, settle window included. The await returns that issue's outcome, and an unawaited declaration is sent too. You do not need `reissue=`.

For example, a chargeback opens, the refund is withdrawn and reversed, and then the chargeback is settled for the customer. The next run maintains the refund again under its next issue, and the customer is refunded again.

A case that asked for the undo itself, with `ctx.undo()`, keeps the undone issue. Its await raises `EffectUndoneError`, and the effect runs again only through `reissue=`. That is what lets a saga reach `ctx.undo()` again on a later run and find nothing to undo. See [Sagas and `ctx.undo()`](sagas.md).

A brief flap sends nothing extra. A declaration before the undo is sent stops the undo. One while the undo is in flight moves to the next issue only after the undo confirms.

A committed effect is never undone by the engine, so it is never done again either. When a repeat would be wrong, such as money paid out or goods shipped, commit the effect, or maintain it and commit it once it should stand (then end the case with `ctx.end`, if it is done). See [Choosing maintain or commit](maintain-or-commit.md).

## Time out the wait

With `timeout=`, the await raises `EffectTimeoutError` if the effect has no final outcome for the body by the deadline. The deadline is fixed when the body first awaits the effect. The effect itself keeps going: a timeout stops the body waiting, not the gate.

```python
try:
    ref = await ctx.commit(rebook, args, timeout=timedelta(hours=1))
except EffectTimeoutError:
    return {"action": "rebook_pending"}
```

## Related

- [Effects](../concepts/effects.md)
- [Declaring effects](actions.md)
- [Reference: `ctx.maintain`](../reference/ctx.md#ctxmaintain), [`ctx.commit`](../reference/ctx.md#ctxcommit), [effect errors](../reference/errors.md#effect-errors), [`Client.decide`](../reference/client.md#clientdecide)
