# Declaring effects with actions

This page shows how to declare an action, the external write a workflow requests, and how to choose its business key, settle window, idempotency class, retry policy and failure classification. It is for anyone whose workflow changes a system the engine does not control: a payment provider, a mailer, a warehouse.

An **action** is the declaration of a kind of write. An **effect** is one declared write of that action with specific arguments. A body declares an effect with `ctx.maintain` or `ctx.commit`. Nothing runs at that point. The effect waits at the **gate**, which sends it once the effect has been declared long enough and nothing blocks it, and admits it at most once under its business key.

- A **maintained** effect holds while the case declares it. If a later accepted run omits it, it is **withdrawn** before it is sent, or **undone** after.
- A **committed** effect is sent once for its obligation: by default, once for the row across its stays (`once_per=`). Before it is sent, a run that omits it withdraws it. Once sent, it is a fact.

[Choosing maintain or commit](maintain-or-commit.md) shows which to use. See [Effects](../concepts/effects.md).

## Write an action

The example below is a refund. Two parameters it does not use are worth knowing first:

- `detail=("reason",)` names args fields the effect carries that are no part of what it is: a reason, a note, the wording of a message. Two declarations that differ only in detail fields are one effect, and the value it was sent with stands. Use it for any free text, above all text a model writes. A key field cannot be detail, nor a budget's `per` field. Adding or removing a detail field changes the ID of every effect of the action, so the engine undoes and redoes the ones live cases maintain: roll it out like any change of code version. See [Giving a model tools](agents.md#a-model-that-words-things-differently).
- `description=` says what the effect does, for a model that is offered the action.



```python
from datetime import timedelta
from pydantic import BaseModel
from mz_workflows import Changes, Idempotent, PermanentError, Retry, RetryableError, action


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
    undo=reverse,
    changes=[Changes(payments, "order_id", "refunded_cents")],
)
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    r = await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)
    return RefundReceipt(refund_id=r.id)
```

The body is `fn(args, idempotency_key)`, sync or async. It runs in your endpoint only after the gate sends the effect. Pass `idempotency_key` to the target so the target can deduplicate repeats. It equals the effect ID. The return value is recorded with the confirmed effect, and awaiting the effect's handle returns it validated into the return annotation. It must be JSON-able.

Declare the effect from a body:

```python
receipt = await ctx.maintain(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
await ctx.commit(send_email, Email(case_id=ctx.case_id, purpose="refund", customer_id=t.customer_id, body=text))
```

Pass every action to `Endpoint(actions=[...])`, including the undo and update actions.

## Choose the business key

`key=` names the argument fields that identify the business object the effect acts on. The engine locks on the pair (action, business key): at most one effect of a business key is admitted and stands uncompensated.

A maintained effect's ID is a hash of its action, business key, arguments and issue number. It is not scoped to a case. Two tickets about one order that both maintain a $40 refund declare the same effect, and it is admitted once.

A committed effect's ID is a hash of its obligation, the action and business key in the scope `once_per` names, and its issue. It does not depend on the arguments, so each business key is committed once in that scope: by default once for the row across its stays.

Two distinct effects with the same business key are two **versions** of that key. If cases want both before either is sent, they are in **conflict**. `on_conflict=` decides:

- `"hold"`, the default: neither is admitted until an operator chooses one with `Client.resolve_conflict`. See [Operations](../operations/index.md).
- `"first"`: the version whose settle window ended first is admitted, and the others are superseded. Awaiting a superseded effect raises `EffectSupersededError`.

Business keys are enforced among live cases only. A confirmed or failed effect of a case that ended, and that stays because it was committed or the case ended with `ctx.end`, releases its key. The next case of the same row can act on the key again.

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
| raises `RetryableError`, or a type in `retryable=` | this request did not write, and trying again may work | retries it, up to `max_attempts`, then records `failed` ([the engine retries inside one execution](../operations/architecture.md#not-yet-in-the-engine)) |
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
    retryable=(httpx.ConnectError,),                               # the request never left
)
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    if args.amount_cents <= 0:
        raise PermanentError("refund amount must be positive")   # fails before any request
    r = await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)
    return RefundReceipt(refund_id=r.id)
```

- `permanent=` lists exception types that mean "this request did not write, and retrying cannot fix it". The effect fails at once.
- `retryable=` lists exception types that mean "this request did not write, and trying again may work", such as a connection that was never opened. A type cannot be in both lists.
- Raise `RetryableError` only when no request was sent. It is a clean refusal, counts toward `max_attempts`, and ends `failed` when attempts run out.
- Raise `PermanentError` for a failure in your own code before the first request, such as invalid arguments.
- A timeout waiting for the target's answer is not a refusal. Let it propagate, or raise `OutcomeUnknownError`.

A refusal says nothing about an earlier request for the same effect. A gateway in front of the target may refuse a request for an effect the target already wrote. So after a request whose outcome was uncertain, a later refusal records `unknown`, never `failed`. A `failed` effect is one the engine knows did not write.

A timeout or a lost connection between the runtime and your worker, or a worker that dies while the body runs, is a lost response. It leaves the effect uncertain and is not counted against `max_attempts`.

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

`ctx.maintain` needs an undo, and raises `UsageError` for an action without one. A maintained effect promises to hold only while the case declares it, and the undo is how the engine keeps that promise. The engine declares the undo when:

- an accepted run stops declaring the effect,
- the case's row leaves the cases view, after the workflow's `grace=`,
- the case is stopped with `Client.stop`,
- the body awaits `ctx.undo()`. See [Sagas and `ctx.undo()`](sagas.md).

An effect that was committed, by `ctx.commit`, by `commit_after=` or `commit_at=`, or by the case ending with `ctx.end`, is never undone by the engine. An action without an undo can still be committed. An undo is an action like any other and takes the same parameters. Give it enough retries: an undo with `max_attempts=1` leaves its target in place after one transient refusal. See [Undo](../concepts/undo.md).

### Declared again after an undo

When a run declares a maintained effect again after the engine undid it, the engine does it again under the effect's next issue. The body asks for the refund again, so the refund is paid again:

```python
@wf.run
async def handle(ctx: Ctx, req: RefundRequest) -> str:
    if req.order_id in ctx.rows(chargebacks):
        return "held for chargeback"          # the refund is undone
    ctx.maintain(refund, Refund(order_id=req.order_id, amount_cents=req.amount_cents))
    return "refunded"                         # a withdrawn chargeback refunds again
```

An effect the case undid itself with `ctx.undo()` is not done again. Awaiting it raises `EffectUndoneError`, and the body declares it again only by passing that error as `reissue=`. See [An undone effect declared again](effect-outcomes.md#an-undone-effect-declared-again).

## Update a maintained effect in place

`update=` names the action that changes a maintained effect to new arguments. It applies when a case maintains the same business key with other arguments than the confirmed effect. The update action is called with the new arguments, the new effect takes the key, and the old one is retired once the update confirms. `update=` needs `undo=`, and the endpoint must serve the update action.

Most targets address what an effect made by the handle they returned: a comment ID, a message timestamp, a record ID. `update_args=` builds the update's arguments from the new arguments and what the replaced effect returned, as `undo_args=` does for the undo:

```python
class Comment(BaseModel):
    comment_id: int


class Edit(BaseModel):
    issue_id: str
    comment_id: int
    body: str


def at(c: BotComment, posted: Comment) -> Edit:
    return Edit(issue_id=c.issue_id, comment_id=posted.comment_id, body=c.body)


@action("github.edit_comment", key=("issue_id",))
async def edit_comment(args: Edit, idempotency_key: str) -> Comment:
    await github.edit(args.comment_id, args.body)
    return Comment(comment_id=args.comment_id)


@action("github.delete_comment", key=("issue_id",))
async def delete_comment(args: Edit, idempotency_key: str) -> None:
    await github.delete(args.comment_id)


@action(
    "github.comment",
    key=("issue_id",),
    undo=delete_comment,
    undo_args=at,
    update=edit_comment,
    update_args=at,
)
async def post_comment(args: BotComment, idempotency_key: str) -> Comment:
    return Comment(comment_id=await github.comment(args.issue_id, args.body))
```

A body that maintains `post_comment` with a different `body` edits the comment. Without `update=`, the engine undoes the old arguments and does the new ones: the comment is deleted and posted again.

An update's result becomes the effect's result, so the next update and the eventual undo are built from the latest one. That is why an update action returns what the action it updates returns, and the endpoint refuses one that is annotated with another type. An edit that returns nothing from the target returns the handle it was given, as `edit_comment` does. Without `update_args=`, the update action takes the new arguments as they are.

If `update_args` raises, for example because the replaced effect returned no handle, the update fails without running and the replaced effect stays as it is.

## Declare what an action changes

`changes=[Changes(view, key_arg, field)]` names the view fields this action's effects change. It predicts nothing. It powers a lint: a body that reads one of these fields outside a step, in a run that declares an effect changing it for the same row, fails with `UsageError`.

```python
@action("payments.refund", key=("order_id",), changes=[Changes(payments, "order_id", "refunded_cents")], ...)
```

Such a body would see its own effect, decide again, and withdraw the effect it just made. Read the field inside a [step](steps.md), which is fixed once it returns.

## Limit the rate and value of effects

`budget=Budget(...)` limits how fast an action's effects are sent and how much they spend. By default it is shared by every effect of the action across all cases and workflows, and an effect over budget waits at the gate until older spend leaves the window.

```python
@action("payments.refund", key=("order_id",),
        budget=Budget(rate=Rate(100, per=timedelta(minutes=1)),
                      value=lambda r: r.amount_cents, value_limit=5_000_000, window=timedelta(days=1)))
```

`per=` gives each value of some argument fields a budget of its own, and `on_exceed="fail"` refuses an effect over budget instead of holding it. The refused effect ends `failed` with nothing written, and awaiting it raises `BudgetExceededError`, an `EffectFailedError`. An action may declare several budgets as a list, and an effect is sent only when all of them have room:

```python
@action("payments.refund", key=("order_id",), undo=reverse,
        budget=[Budget(value=lambda r: r.amount_cents, value_limit=5_000_000, name="daily"),
                Budget(per=("customer_id",), rate=Rate(3, per=timedelta(days=30)),
                       on_exceed="fail", name="per_customer")])
async def refund(args: Refund, idempotency_key: str) -> None: ...


@wf.run
async def handle(ctx: Ctx, t: Ticket) -> str:
    try:
        await ctx.maintain(refund, Refund(order_id=t.order_id, customer_id=t.customer_id, amount_cents=c))
    except BudgetExceededError:
        return "refund_limit_reached"
    ...
```

The admission that decides a budget is atomic: the gate serializes admissions in each partition and rechecks spend after reserving, so two cases cannot both take the last of a budget. An effect that ends `failed` never counts, and an undone one gives its spend back unless the budget sets `count_undone=True`. Effects competing for the last of a budget are admitted in the order their settle windows ended. The `budget_usage` view shows what each partition has used; see [Observability](../operations/observability.md).

## Hold effects while a check fails

`@action.hold_while` declares a circuit breaker. While the check returns `True` for an effect, the effect waits at the gate. The check may only read, and it fails closed: an effect is held until the check has returned `False` on current data.

```python
health = view("ops.service_health", key="service", row=Health)


@refund.hold_while
def provider_down(ctx: Ctx, args: Refund) -> bool:
    row = ctx.rows(health, fields=("healthy",)).get("payments")
    return row is None or not row.healthy
```

Operators can also pause a whole action or workflow with `Client.pause`. See [Operations](../operations/index.md).

## Fire and forget

`ctx.maintain` and `ctx.commit` declare the effect when they are called. Leave the handle unawaited when the body does not need the outcome:

```python
ctx.commit(send_email, Email(case_id=ctx.case_id, purpose="chargeback", customer_id=t.customer_id, body=NOTICE))
return Remedy(kind="reply_only", rationale="a chargeback is in progress")
```

The effect still passes the gate, and is still withdrawn if a later accepted run omits it before it is sent.

## Test an action

Calling an action runs its body directly, so a unit test can exercise it without the engine: `await refund(Refund(order_id="o-1", amount_cents=4000), "test-key")`. `Action.with_body(fn)` returns a copy with a scripted body. In a `Simulation`, `sim.action(refund)` scripts it. See [Testing workflows](testing.md).

## Related

- [Choosing maintain or commit](maintain-or-commit.md)
- [Effects](../concepts/effects.md)
- [Handling effect outcomes](effect-outcomes.md)
- [Reference: `@action`](../reference/declarations.md#action-decorator), [`Idempotent`](../reference/declarations.md#idempotent), [`Retry`](../reference/declarations.md#retry), [errors an action raises](../reference/errors.md#errors-an-action-or-observable-body-raises)
