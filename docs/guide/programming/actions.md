# Declaring effects with actions

This page shows how to declare an action, the external write a workflow requests, and how to choose its business key, settle window, idempotency class, retry policy and failure classification. It is for anyone whose workflow changes a system the engine does not control: a payment provider, a mailer, a warehouse.

An **action** is the declaration of a kind of write. An **effect** is one declared write of that action with specific arguments. A body declares an effect with `ctx.act`. Nothing runs at that point. The effect waits at the **gate**, which sends it once the effect has been declared long enough and nothing blocks it, and admits it at most once under its business key. If a later accepted run omits the effect, it is **withdrawn** before it is sent, or **undone** after. See [Effects](../concepts/effects.md).

## Write an action

```python
from datetime import timedelta
from pydantic import BaseModel
from mz_agents import Changes, Idempotent, PermanentError, Retry, RetryableError, action


class Refund(BaseModel):
    order_id: str
    amount_cents: int


class RefundReceipt(BaseModel):
    refund_id: str


@action(
    "payments.refund",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=timedelta(hours=24)),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    permanent=(CardDeclined,),
    retryable=(ProviderBusy,),
    undo=reverse,
    changes=[Changes(payments, "order_id", "refunded_cents")],
)
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    r = await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)
    return RefundReceipt(refund_id=r.id)
```

The body is `fn(args, idempotency_key)`, sync or async. It runs in your endpoint only after the gate sends the effect. Pass `idempotency_key` to the target so the target can deduplicate repeats. It equals the effect ID. The return value is recorded with the confirmed effect, and `await ctx.act(...)` returns it validated into the return annotation. It must be JSON-able.

Declare the effect from a body:

```python
receipt = await ctx.act(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
```

Pass every action to `Endpoint(actions=[...])`, including the undo actions.

## Choose the business key

`key=` names the argument fields that identify the business object the effect acts on. The engine locks on the pair (action, business key): at most one effect of a business key is admitted and stands uncompensated.

An effect's ID is a hash of its action, business key, arguments and issue number. It is not scoped to a case. Two tickets about one order that both decide on a $40 refund declare the same effect, and it is admitted once.

Two effects with the same business key and different arguments are two **versions** of that key. If cases want both before either is sent, they are in **conflict**. `on_conflict=` decides:

- `"hold"`, the default: neither is admitted until an operator chooses one with `Client.resolve_conflict`. See [Operations](../operations/index.md).
- `"first"`: the version whose settle window ended first is admitted, and the others are superseded. Awaiting a superseded effect raises `EffectSupersededError`.

Choose the key to match what the target considers one thing. For a refund, `("order_id",)` means one refund per order. For an email, `("case_id", "purpose")` means one email per case and purpose:

```python
@action("email.send", key=("case_id", "purpose"), settle=timedelta(seconds=1), idempotency=NotIdempotent())
async def send_email(args: Email, idempotency_key: str) -> None:
    await mail.send(args.customer_id, args.body, idempotency_key=idempotency_key)
```

Adding a field with a default to the args model changes no effect ID, because identity leaves out fields equal to their default.

## Choose a settle window

`settle=` is how long an effect must stay declared before the gate sends it. Inputs arrive asynchronously, and a decision made at one snapshot may be about to be reversed by a row in flight. The window keeps a decision that flips back and forth from ever reaching the target. It is a heuristic: an input that arrives after the admission still reverses the decision, and the consequence is an undo.

Use a short window for cheap, reversible effects and a longer one for effects that are expensive to undo. The default is no window.

## Choose an idempotency class

The idempotency class says how long the target deduplicates repeats of one idempotency key. It is the **idempotency window**: the time in which the gate may send an effect again with the same key when it cannot tell whether an earlier request wrote.

- `Idempotent(ttl=...)`: the target deduplicates by idempotency key and replays the first result for at least `ttl` plus one request timeout. An effect whose outcome is uncertain is sent again with the same key inside that window.
- `NotIdempotent()`, the default: the target promises nothing. The window is 0. An effect whose outcome is uncertain ends `unknown` at once.

Declare `Idempotent` only when the target really deduplicates. A false promise can write twice.

## Choose a retry policy

`retry=Retry(max_attempts=, backoff=)` bounds the requests of one effect. `max_attempts` counts every request for the effect ID over its whole life, across refusals, re-declarations and restarts. It never restarts. `backoff` is the wait before the second attempt, doubled for each later one. The default is `Retry()`, a single attempt.

A fresh attempt budget needs a new effect ID, which a [reissue](effect-outcomes.md#reissue-a-failed-effect) provides.

## Classify failures

The action body tells the gate what happened to each request. The gate can see only the body start and end, not the requests the body sends, so the body's classification is what the engine believes.

| The body | Means | The gate |
|---|---|---|
| returns | the write happened | records `confirmed` with the result |
| raises `RetryableError`, or a type in `retryable=` | this request did not write, and trying again may work | makes the effect idle again and retries it, up to `max_attempts`, then records `failed` |
| raises `PermanentError`, or a type in `permanent=` | this request did not write, and trying again will not help | records `failed` |
| raises `OutcomeUnknownError` | this request may have written | treats the effect as uncertain: sends again with the same key inside the idempotency window, up to `max_attempts`, then records `unknown` |
| raises any other exception | the SDK cannot tell whether the request was sent | the same as `OutcomeUnknownError` |

The last row is the important one. An exception you do not classify is answered `unknown`, whatever caused it. With `Idempotent`, the effect is sent again with the same key inside its window, up to `max_attempts`, then ends `unknown`. With `NotIdempotent`, it ends `unknown` at once and waits for an operator. See [Handling effect outcomes](effect-outcomes.md#unknown-effects).

So classify every failure you understand:

```python
@action(
    "payments.refund",
    key=("order_id",),
    idempotency=Idempotent(ttl=timedelta(hours=24)),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    permanent=(CardDeclined, RefundExceedsCharge),
    retryable=(ProviderBusy,),
)
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    if args.amount_cents <= 0:
        raise PermanentError("refund amount must be positive")   # fails before any request
    try:
        r = await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)
    except httpx.ConnectError as e:
        raise RetryableError("provider unreachable") from e        # the request never left
    return RefundReceipt(refund_id=r.id)
```

- `permanent=` lists exception types that mean "this request did not write, and retrying cannot fix it". The effect fails at once.
- `retryable=` lists exception types that mean "this request did not write". You promise that a listed type is raised only when no request was sent. It is treated as a clean `retryable` refusal, counts toward `max_attempts`, and ends `failed` when attempts run out.
- A type may appear in only one of the two lists. `@action` raises `UsageError` when a type is in both, or when a type in one list is a subclass of a type in the other.
- Raise `PermanentError` for a failure in your own code before the first request, such as invalid arguments.
- A timeout waiting for the target's answer is not a refusal. Let it propagate, or raise `OutcomeUnknownError`.

A refusal says nothing about an earlier request for the same effect. A gateway in front of the target may refuse a request for an effect the target already wrote. So after a request whose outcome was uncertain, a later refusal records `unknown`, never `failed`. A `failed` effect is one the engine knows did not write.

A timeout or transport failure between the runtime and your endpoint is a lost response. It leaves the effect uncertain and is not counted against `max_attempts`.

## Declare an undo

`undo=` names the action that reverses a confirmed effect of this one. `undo_args=` builds the undo's arguments from the effect's arguments and result. By default the undo takes the effect's own arguments.

```python
@action("payments.reverse", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=24)),
        retry=Retry(max_attempts=5))
async def reverse(args: Reversal, idempotency_key: str) -> None:
    await provider.reverse(args.refund_id, idempotency_key=idempotency_key)


@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        idempotency=Idempotent(ttl=timedelta(hours=24)), retry=Retry(max_attempts=5),
        undo=reverse,
        undo_args=lambda r, receipt: Reversal(order_id=r.order_id, refund_id=receipt.refund_id))
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    ...
```

With an undo declared, the engine compensates a confirmed refund that no case wants, and `ctx.undo()` can unwind it in a saga. An undo is an action like any other and takes the same parameters. Give it enough retries: an undo with `max_attempts=1` leaves its target in place after one transient refusal. See [Sagas and `ctx.undo()`](sagas.md) and [Undo](../concepts/undo.md).

An action with no undo goes to the workflow's [revisit handler](revisit-handlers.md) when it needs reversing.

### After an undo: run again or stay undone

When the engine undoes an effect because an accepted run withdrew it, and a case later declares the effect again, the default is to run it again under its next issue. That matches the data: the body asks for the refund again, so the refund is paid again. `redo_after_undo=` chooses per action.

```python
# Default: a refund reversed after a chargeback is paid again if the chargeback is withdrawn.
@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        idempotency=Idempotent(ttl=timedelta(hours=24)), retry=Retry(max_attempts=5),
        undo=reverse)
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    ...


# A reversal is final: the refund is paid again only if the body reissues it.
@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        idempotency=Idempotent(ttl=timedelta(hours=24)), retry=Retry(max_attempts=5),
        undo=reverse, redo_after_undo=False)
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    ...
```

With `redo_after_undo=False`, a case that declares the effect again gets the undone issue. Awaiting it raises `EffectUndoneError`, a declaration that is not awaited sends nothing, and the body runs it again only by passing that error as `reissue=`. Use it where a repeat is wrong, such as money paid out or goods shipped. Keep the default where the action states a fact that should track the data, such as a stock hold or an entitlement.

A case that asked for the undo itself, with `ctx.undo()` or its own `ctx.act(..., compensates=)`, keeps the undone issue under either setting. See [An undone effect declared again](effect-outcomes.md#an-undone-effect-declared-again).

## Declare what an action changes

`changes=[Changes(view, key_arg, field)]` names the view fields this action's effects change. It predicts nothing. It powers a lint: a body that reads one of these fields outside a step, in a run that declares an effect changing it for the same row, fails with `UsageError`.

```python
@action("payments.refund", key=("order_id",), changes=[Changes(payments, "order_id", "refunded_cents")], ...)
```

Such a body would see its own effect, decide again, and withdraw the effect it just made. Read the field inside a [step](steps.md), which is fixed once it returns.

## Limit the rate and value of effects

`budget=Budget(...)` limits how fast an action's effects are sent, shared by every effect of the action across all cases and workflows. An effect over budget waits at the gate until older spend leaves the window. Nothing fails.

```python
@action("payments.refund", key=("order_id",),
        budget=Budget(rate=Rate(100, per=timedelta(minutes=1)),
                      value=lambda r: r.amount_cents, value_limit=5_000_000, window=timedelta(days=1)))
```

## Hold effects while a check fails

`@action.hold_while` declares a circuit breaker. While the check returns `True` for an effect, the effect waits at the gate. The check may only read, and it fails closed: an effect is held until the check has returned `False` on current data.

```python
health = view("ops.service_health", key="service", row=Health)


@refund.hold_while
def provider_down(ctx: Ctx, args: Refund) -> bool:
    row = ctx.read(health, "payments", fields=("healthy",))
    return row is None or not row.healthy
```

Operators can also pause a whole action or workflow with `Client.pause`. See [Operations](../operations/index.md).

## Fire and forget

`ctx.act` declares the effect when it is called. Leave the handle unawaited when the body does not need the outcome:

```python
ctx.act(send_email, Email(case_id=ctx.key, purpose="chargeback", customer_id=t.customer_id, body=NOTICE))
return Remedy(kind="reply_only", rationale="a chargeback is in progress")
```

The effect still passes the gate and is still withdrawn if a later accepted run omits it.

## Test an action

Calling an action runs its body directly, so a unit test can exercise it without the engine: `await refund(Refund(order_id="o-1", amount_cents=4000), "test-key")`. `Action.with_body(fn)` returns a copy with a scripted body. In a `Simulation`, `sim.action(refund)` scripts it. See [Testing workflows](testing.md).

## Related

- [Effects](../concepts/effects.md)
- [Handling effect outcomes](effect-outcomes.md)
- [Reference: `@action`](../reference/declarations.md#action-decorator), [`Idempotent`](../reference/declarations.md#idempotent), [`Retry`](../reference/declarations.md#retry), [errors an action raises](../reference/errors.md#errors-an-action-or-tool-body-raises)
