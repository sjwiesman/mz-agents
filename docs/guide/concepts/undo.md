# Undo

This page explains how the engine reverses maintained effects: when it undoes one, updates one or does one again, the order it uses, why an undo waits, and `ctx.undo()` for sagas. It is for workflow authors who declare `undo=` on actions or write compensating workflows. Committed effects are never undone by the engine. See [Effects](effects.md#maintained-and-committed).

## Two ways an effect is undone

| Trigger | You write | The engine |
|---|---|---|
| A confirmed maintained effect that no case owns any more, an **orphan** | `undo=` on the action, and `ctx.maintain` | undoes it once every case that declared it has decided |
| Your body catches a failure and wants to unwind, a **saga** | `await ctx.undo()` | undoes the case's confirmed, maintained, not yet committed effects, newest first |

Both send the same undo effect. A target is undone at most once, whichever way asked for it.

## Declaring an undo

```python
@action("payments.reverse", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=24)),
        retry=Retry(max_attempts=5))
async def reverse(args: Reversal, idempotency_key: str) -> None:
    await provider.reverse(args.order_id, args.receipt_id, idempotency_key=idempotency_key)

@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        idempotency=Idempotent(ttl=timedelta(hours=24)), retry=Retry(max_attempts=5),
        undo=reverse,
        undo_args=lambda r, receipt: Reversal(order_id=r.order_id, receipt_id=receipt.id))
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    ...
```

`undo=` names the action that reverses a confirmed effect. `ctx.maintain` needs it: maintaining an action without `undo=` raises `UsageError`. `undo_args(args, result)` builds its arguments from the original arguments and what the original returned. The default is the original arguments. Your endpoint must serve the undo action too.

An undo is an effect like any other. It passes the [gate](effects.md) with its own action's settle window, retry policy and idempotency window. A retryable refusal of an undo is retried. An uncertain undo is sent again inside its window.

## Compensating orphans

A maintained effect becomes an **orphan** when it was sent (it is `attempting` or `confirmed`), is not committed, and no case owns it. That happens when:

- an accepted run of the only case that maintained it omits it (see [Ownership](ownership.md))
- an accepted run that returns `ctx.end` omits it
- a parent's accepted run drops a live child that owned it (see [Parents and children](parents-and-children.md))
- the case that owned it ends because its row left the cases view, or because `client.stop` stopped it.

The engine starts an **undo case** for each confirmed orphan. The undo case declares the undo action against the orphan. When the undo is `confirmed`, the orphan is `compensated`, or **lapsed**: undone because its reason went away. Its business key is free. A case that maintains the effect again after that gets its next issue, and the effect runs again. See [An undone effect declared again](effects.md#an-undone-effect-declared-again). The engine's `orphans` view lists the maintained effects no live case declares, awaiting their undo.

A committed effect is never an orphan. Once sent, it stays, whatever the case's runs declare, and whether the case ends by `ctx.end`, by its row leaving, or by `client.stop`. A maintained effect that was committed, by `ctx.end`, `commit_after=`, `commit_at=` or a later `ctx.commit`, stays the same way.

## Updating a maintained effect

A run that maintains the same action and business key with other args asks for an **update**. A ticket that maintained a $40 refund and now maintains $45 for the same order:

- With `update=` on the action, the engine calls that action with the new args, in place.
- Without it, the engine undoes the $40 refund and then sends the $45 one.

```python
@action("billing.set_tier", key=("account_id",), undo=clear_tier, update=change_tier)
async def set_tier(args: Tier, idempotency_key: str) -> None:
    ...
```

`update=` needs `undo=`, and the endpoint must serve the update action. `update_args=(args, result)` builds the update's arguments from the new args and what the replaced effect returned, as `undo_args` does for the undo, so an update can address the object the effect made. The update's result becomes the effect's, and the next update or undo is built from it. The engine's `updates` view lists maintained effects being updated in place.

```mermaid
sequenceDiagram
    participant T as Ticket case
    participant G as Gate
    participant P as Payment provider
    G->>P: refund (confirmed)
    Note over T: chargeback, run 7 returns reply_only
    Note over T: run 7 accepted, the refund is withdrawn
    Note over G: the refund is a confirmed orphan
    G->>G: undo case declares reverse(refund)
    Note over G: waits until every asker is decided
    G->>P: reverse
    P-->>G: ok
    Note over G: refund is compensated, its key is free
```

### Newest first

Orphans that one case declared are undone newest confirmed first, one at a time. If a ticket paid a refund and then booked a reship, the reship is withdrawn before the refund is reversed. The order holds even after the runs that declared them have been cleaned up.

### What has no undo

An action without `undo=` cannot be maintained, so its effects are committed. An email cannot be unsent: commit it, and it stays once sent.

## Why an undo waits

An undo cannot be taken back. So the engine sends it only when every case that might still want the effect has made up its mind.

The **askers** of an effect are every case that ever declared it, plus every parent of such a case, to any depth. An orphan's undo waits until every asker that still exists is **decided**: its latest run is accepted and still valid. See [Ownership](ownership.md#levels-of-certainty).

Why parents count: a parent that is re-deciding may declare the dropped child again, and the child would then own the effect again. Undoing it in between would undo work the parent is about to want back.

An undo also stops waiting and starts sending only while the target is still an orphan. If a case owns the target again before the undo's request is sent, the undo is not sent. If the request was already sent, it runs to its end.

### The cost of waiting

The wait holds while an asker is pending on anything, even something unrelated. A ticket that drops a refund and then waits four hours on an approval for something else keeps the reversal waiting for those four hours. If you want a quick reversal, return after you change your mind rather than awaiting something new.

## When an undo fails

An undo that ends `failed` or `unknown` is not started again. Its target stays `confirmed` and keeps its business key. An `unknown` undo may have written, so the payment may be reversed at the provider while the engine still says `confirmed`. Older orphans of the same case wait behind it, because the target is still confirmed. Operators see these in the list of stuck compensations. See [Operations](../operations/index.md).

## Sagas: `ctx.undo()`

A **saga** is a workflow that performs several effects and, if one fails, undoes the ones that succeeded. `ctx.undo()` is the explicit form of undo, for that pattern.

A replacement for a damaged order reserves stock, books a courier and charges a reshipping fee. If any step fails, unwind:

```python
@wf.run
async def replace(ctx: Ctx, req: Replacement) -> str:
    try:
        await ctx.maintain(reserve_stock, Reserve(order_id=req.order_id, sku=req.sku))
        await ctx.maintain(book_courier, Courier(order_id=req.order_id, address=req.address))
        await ctx.maintain(charge_fee, Fee(order_id=req.order_id, amount_cents=req.fee_cents))
    except EffectFailedError:          # also an undone effect, on a later run
        await ctx.undo()
        return ctx.end("unwound")
    return ctx.end("replaced")         # commits all three
```

`await ctx.undo()`:

1. waits for everything of its case that is still open:
   - every effect the case owns that is `attempting`, until it reaches a final state
   - every idle effect the calling run names, until the gate sends it and it reaches a final state, or a re-run stops naming it
   - every effect the case owns that is `unknown`, until an operator decides it. See [Unknown effects](../operations/unknown-effects.md)
2. undoes the confirmed effects the case maintains and has not committed, newest confirmed first, one at a time
3. returns once every undo is confirmed, and raises `EffectFailedError` if one ends `failed`.

An idle effect that only an earlier run named is not waited for. It is held, and the acceptance of the saga's run withdraws it.

The case asked for these undos, so it keeps the undone issues. Awaiting an undone effect raises `EffectUndoneError`, which is an `EffectFailedError`. So on every later run the saga reaches `ctx.undo()` again and finds nothing left to undo. See [An undone effect declared again](effects.md#an-undone-effect-declared-again).

### What `ctx.undo()` leaves in place

`ctx.undo()` undoes confirmed, maintained effects only. It leaves in place:

- an `unknown` effect. The write may be at the target, but the engine has no `confirmed` record for it, so it sends no undo. If the write should go, an operator reverses it by hand.
- a committed effect, such as a mail, or a maintained effect already committed by `commit_after=` or `commit_at=`.

### Shared effects

Effects are shared by content, so another case may own the same effect. A saga does not undo an effect another case still owns. The undo waits until every case that owns the effect asks for its undo, or stops owning it. Two sagas that share one courier booking undo it once, when both ask.

The undo also waits for every other case that declared the effect, and does not ask, to be decided. The saga's own case does not wait for itself: it asks while it stands, even though its run is pending on the undo.

### When the saga changes its mind

The undo is a declaration of the saga's latest run, like any effect. If that run is rolled back before the undo is sent, the request is withdrawn at no cost. If the undo was already sent, it runs to its end. A later run of the saga that maintains the effect again keeps the undone issue, so awaiting it raises `EffectUndoneError`, and the body passes that error as `reissue=` to run the effect again.

## Next

Read [Parents and children](parents-and-children.md) for how undo crosses case boundaries.
