# Undo

This page explains how the engine reverses committed effects: automatic compensation of orphans, the order it uses, why an undo waits, and `ctx.undo()` for sagas. It is for workflow authors who declare `undo=` on actions or write compensating workflows.

## Two ways an effect is undone

| Trigger | You write | The engine |
|---|---|---|
| A committed effect that no case owns any more, an **orphan** | `undo=` on the action | undoes it once every case that declared it has decided |
| Your body catches a failure and wants to unwind, a **saga** | `await ctx.undo()` | undoes the case's confirmed effects, newest first |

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

`undo=` names the action that reverses a confirmed effect. `undo_args(args, result)` builds its arguments from the original arguments and what the original returned. The default is the original arguments. Your endpoint must serve the undo action too.

An undo is an effect like any other. It passes the [gate](effects.md) with its own action's settle window, retry policy and idempotency window. A retryable refusal of an undo is retried. An uncertain undo is sent again inside its window.

## Compensating orphans

An effect becomes an **orphan** when it was sent (it is `attempting` or `confirmed`) and no case owns it. That happens when:

- an accepted run of the only case that declared it omits it (see [Ownership](ownership.md))
- a parent's accepted run drops an unfinished child that owned it (see [Parents and children](parents-and-children.md))
- the case that owned it is cancelled.

When a confirmed orphan's action declares an undo, the engine starts an **undo case** for it. The undo case declares the undo action with `compensates=` the orphan's ID. When the undo is `confirmed`, the orphan is `compensated`: its business key is free. A case that declares the effect again after that gets its next issue, and the effect runs again. See [An undone effect declared again](effects.md#an-undone-effect-declared-again).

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

Orphans that one case declared are undone newest confirmed first, one at a time. If a ticket paid a refund and then sent a reship, the reship is cancelled before the refund is reversed. The order holds even after the runs that declared them have been cleaned up.

### What has no undo

An orphan whose action declares no `undo=` goes to the workflow's `@wf.revisit` handler, if it has one. The handler is a full workflow body that receives the orphans and decides what to do, for example declaring a recall with `compensates=`. Without a handler, the orphan is listed for an operator. An email cannot be unsent, so a sent email that is no longer wanted simply stays listed.

## Why an undo waits

An undo cannot be taken back. So the engine sends it only when every case that might still want the effect has made up its mind.

The **askers** of an effect are every case that ever declared it, plus every parent of such a case, to any depth. An orphan's undo waits until every asker that still exists is **decided**: its latest run is accepted and still valid. See [Ownership](ownership.md#levels-of-commitment).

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
        await ctx.act(reserve_stock, Reserve(order_id=req.order_id, sku=req.sku))
        await ctx.act(book_courier, Courier(order_id=req.order_id, address=req.address))
        await ctx.act(charge_fee, Fee(order_id=req.order_id, amount_cents=req.fee_cents))
    except EffectFailedError:          # also an undone effect, on a later run
        await ctx.undo()
        return "unwound"
    return "replaced"
```

`await ctx.undo()`:

1. waits for everything of its case that is still open:
   - every effect the case owns that is `attempting`, until it reaches a final state
   - every idle effect the calling run names, until the gate sends it and it reaches a final state, or a re-run stops naming it
   - every effect the case owns that is `unknown`, until an operator decides it
2. undoes the confirmed effects whose action declares `undo=`, newest confirmed first, one at a time, including those declared in steps the body still reaches
3. returns once every undo is confirmed, and raises `EffectFailedError` if one ends `failed`.

An idle effect that only an earlier run named is not waited for. It is held, and the acceptance of the saga's run withdraws it.

The case asked for these undos, so it keeps the undone issues. Awaiting an undone effect raises `EffectUndoneError`, which is an `EffectFailedError`. So on every later run the saga reaches `ctx.undo()` again and finds nothing left to undo. See [An undone effect declared again](effects.md#an-undone-effect-declared-again).

### What `ctx.undo()` leaves in place

`ctx.undo()` undoes confirmed effects only. An `unknown` effect is never undone, whatever the operator decided:

| The operator decided | What `ctx.undo()` does with the effect |
|---|---|
| `done` | Leaves it in place. The write is at the target, but the engine has no `confirmed` record for it, so it sends no undo. If the write should go, the operator reverses it by hand. |
| `reissue` | Leaves it in place. `ctx.undo()` declares no reissue. Only `ctx.act` does. |
| `abandon` | Leaves it in place. |

An effect whose action has no `undo=`, such as a mail, also stays.

### Order you write yourself

A body can also declare an undo by hand, with `ctx.act(cancel, args, compensates=effect_id)`. The engine does not order such undos for you. Without `ctx.undo()`, the order of the lines you write, and what each one awaits, is the order.

### Shared effects

Effects are shared by content, so another case may own the same effect. A saga does not undo an effect another case still owns. The undo waits until every case that owns the effect asks for its undo, or stops owning it. Two sagas that share one courier booking undo it once, when both ask.

The undo also waits for every other case that declared the effect, and does not ask, to be decided. The saga's own case does not wait for itself: it asks while it stands, even though its run is pending on the undo.

### When the saga changes its mind

The undo is a declaration of the saga's latest run, like any effect. If that run is rolled back before the undo is sent, the request is withdrawn at no cost. If the undo was already sent, it runs to its end. A later run of the saga that wants the effect again keeps the undone issue, so awaiting it raises `EffectUndoneError`, and the body passes that error as `reissue=` to run the effect again.

## Next

Read [Parents and children](parents-and-children.md) for how undo crosses case boundaries.
