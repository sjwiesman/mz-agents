# Effects

This page explains how an external write, such as a refund, reaches the outside world: the two ways a body declares it, how the engine identifies it, when the gate sends it, how it retries, and what `failed` and `unknown` mean. It is for workflow authors who write actions and for operators who handle stuck effects.

## Actions and effects

An **action** is a kind of external write, declared with `@action`. An **effect** is one write of that action with particular arguments, declared by a run with `ctx.maintain` or `ctx.commit`.

```python
@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        idempotency=Idempotent(ttl=timedelta(hours=24)), retry=Retry(max_attempts=5),
        permanent=(CardDeclined,), undo=reverse)
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    return await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)

@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ...
    receipt = await ctx.maintain(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
```

`ctx.maintain` and `ctx.commit` each declare the effect and return a handle. Nothing is sent at that line. Awaiting the handle reads the effect's outcome: the run is pending until the effect reaches a final state, and the next run gets the result. A handle you do not await is fire and forget.

The action body runs in your endpoint only when the gate sends the effect. It receives the arguments and an **idempotency key**. Pass that key to the target so it can recognize a repeated request.

## Maintained and committed

The two declarations differ in what happens when the reason for the effect goes away.

| | `ctx.maintain(action, args)` | `ctx.commit(action, args)` |
|---|---|---|
| Means | this should be so for as long as the case says it | do this one time |
| An accepted run stops declaring it | undone through `undo=`, or withdrawn if not sent | withdrawn if not sent. Once sent, it stays |
| A run declares it again after an undo | done again, under its next issue | not applicable |
| Same business key, other args | updated: through `update=`, or by undoing the old args and doing the new | after it was sent, nothing is sent and the engine records a **notice** |
| The case returns `ctx.end` | committed, sent or not | stays |
| The row leaves, or `client.stop` | undone | stays if sent, withdrawn if not |
| Needs | `undo=` on the action | nothing |
| In a step | `UsageError` | allowed |
| Identity | the action, business key, args and issue, shared by every case | its obligation (action, business key, and the row, case or nothing `once_per` names), whatever the args |

`maintain` can turn into `commit` in three ways: the case ends with `ctx.end`, the declaration passes `commit_after=` or `commit_at=` (see [Time](time.md#commit-times)), or a later run calls `ctx.commit` with the same args. In the last case the commit keeps the maintained effect's ID and commits it without sending again. [Choosing maintain or commit](../programming/maintain-or-commit.md) says which to use when.

Once sent, a committed effect is reversed only by an operator.

## The gate

The **gate** is the part of the engine that admits effects. It is the only path from a declaration to an external write. An effect passes the gate when all of these hold:

| Condition | Why |
|---|---|
| The effect is **idle**: it is known not to have written | Only an effect that has not written is sent on this path |
| It is **valid**: the latest run of a live case that [stands](ownership.md#levels-of-certainty) declares it, or the ending run of a case that ended with `ctx.end` committed it | Nothing is admitted for a case that is still deciding |
| It has been declared for the action's **settle window** | A decision that flaps never reaches the target. See [Reacting to change](reacting-to-change.md#the-settle-window) |
| It has no **conflict** on its business key | No last writer wins on one order |
| No other effect holds its business key | One write per business key |
| The action is not paused, its `hold_while` check passes, and it is under every budget | Operator and safety controls. A budget declared with `on_exceed="fail"` refuses an effect over it instead: it ends `failed`, with nothing written |

A pending run's effects may be admitted. Awaiting the outcome is how a body waits for its effect, so a pending run that is valid lets its effects through.

The unit of admission is the effect, not the run. A run that declares a refund and an email has not declared an atomic pair. The email can go out while the refund waits on its budget.

## Identity by content

A maintained effect's ID is a hash of its action, its business key, its arguments and its **issue** number. It is not tied to a case or a run. Three things follow:

- **A re-run declares the same effect.** The same arguments give the same ID, so a re-run that maintains the refund again is not a second refund.
- **Two cases can share an effect.** Two tickets about the same order that both maintain a $40 refund declare one effect, and it is sent once. Both cases own it.
- **The ID is the idempotency key** passed to the action body. A retry of the same effect carries the same key.

A commit is an **obligation**: its action and business key in a scope, `once_per=`. `"row"` (the default) is once for the row across its stays, and for a case started by `Client.start` or `ctx.child` the row is the case. `"case"` is once for each stay, for work that belongs to an episode. `"key"` is once for the business key, across cases and workflows. A committed effect's ID is a hash of its obligation and its issue, and does not depend on the args. The commitment that records it, at admission or at a conversion, records it for the obligation, and `ctx.commit` reads that record without waiting: when an effect is recorded for its issue, the run declares that effect, with the args it was sent with. So a re-run, a returning row, or another case of a `"key"` obligation, commits nothing more: with other args it sends nothing and records a notice in the engine's `notices` view. The gate never admits a second effect of an obligation while one is in flight, confirmed or `unknown`. Within one run, committing one key twice with different args, or committing a key the run maintains with other args, raises `UsageError`.

### Choosing a key

The business key says what one write is about. One effect per key is the gate's rule among live cases, for maintained effects whatever their IDs, so a workflow that needs two effects on one object puts what tells them apart into `key=`: two refunds of one order for two tickets key on the ticket as well as the order. For a commit, the key and `once_per` together say what happens once.

Arguments equal to their declared default are left out of the identity, so adding a field with a default to `Refund` changes no existing effect's ID.

## Business keys, versions and conflicts

`key=("order_id",)` names the **business key**: the fields that say which business object the effect acts on. The gate allows one write per (action, business key) at a time.

Two effects with the same action and business key but different arguments are two **versions** of that key. A $40 refund and a $45 refund for order o-3 are two versions.

A version is **contended** when some case wants another version of the same key that has not been sent. A contended version has a **conflict**, and what happens depends on `on_conflict`:

- **`"hold"`** (the default): neither version is sent until an operator chooses one with `client.resolve_conflict(action, key, effect_id, resolver=...)`.
- **`"first"`**: the version whose settle window ended first is sent.

A case wants the versions its latest run declares. So a single ticket that changes its mind from $40 to $45 while pending does not conflict with itself: the $40 version is held, and the $45 version is what the case wants. Once the $40 refund was maintained and confirmed, the change is an **update**: the engine calls the action's `update=` with the new args, or without one undoes the $40 refund and then sends the $45 one. The engine's `updates` view lists maintained effects being updated in place.

Once a version is sent, the key's lock decides. Another version of the same key then waits. If the key's holder reaches a final state, awaiting the other version raises `EffectSupersededError`.

Conflicts and key locks are enforced among live cases. A confirmed or failed effect of a case that ended and keeps it (committed, or ended with `ctx.end`) releases its key, so each new stay of a stock row can order again.

## Attempts

Each request the gate sends is an **attempt**. Before each attempt the gate writes a durable record that the attempt is starting, so after a crash it knows a request may be in flight.

The action body classifies the outcome of each request:

| The body | Means | The engine treats it as |
|---|---|---|
| returns | the write happened | `ok` |
| raises `RetryableError` | this request did not write, and a later one may succeed | a retryable refusal |
| raises `PermanentError`, or a type listed in `permanent=` | this request did not write, and retrying will not help | a permanent refusal |
| raises `OutcomeUnknownError` | this request may have written | `unknown` |
| raises any other exception | the SDK cannot tell whether a request left | `unknown` |

A **lost response**, where no answer reaches the runtime at all (a timeout, a dropped connection, a crash), also means the request may have written.

### Refusals

A refusal says the request did not write. A clean retryable refusal makes the effect idle again, and the gate tries again after the retry backoff, as long as the effect is still wanted and attempts remain. A permanent refusal ends the effect `failed`.

A retry passes through the gate's conditions again. If the case dropped the refund in the meantime, the retry is not sent.

A refusal says nothing about an **earlier** request. A gateway may refuse a request for an effect that the target already wrote. So if an earlier attempt was uncertain, a later refusal cannot prove the effect never happened. The effect then ends `unknown`, never `failed`.

### Unclassified exceptions

The SDK sees the action body start and end. It does not see the requests the body sends. So an exception the body does not classify could have been raised before the request left or after the target wrote. The SDK answers `unknown`.

What happens next depends on the idempotency class:

- **`Idempotent(ttl=...)`:** the effect is sent again with the same idempotency key, inside its window, up to `max_attempts`, and then ends `unknown`.
- **`NotIdempotent()`:** the effect ends `unknown` at once.

If you know a failure means no request was sent, say so. Raise `PermanentError` or `RetryableError` yourself, or list a permanent exception type:

```python
@action("payments.refund", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=24)),
        retry=Retry(max_attempts=5),
        permanent=(CardDeclined,))          # the provider refused for good
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    try:
        return await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)
    except ProviderRateLimited as e:        # refused before writing: try again
        raise RetryableError(str(e)) from e
```

A `RetryableError` is your promise that no request was sent. It is treated as a clean retryable refusal, counts toward `max_attempts`, and ends the effect `failed` when attempts run out.

A bug in an action body that raises before any request ends every effect of that action `unknown`, because nothing but your classification tells the two apart. An operator then reconciles each one.

### The idempotency window

An effect is **uncertain** when an attempt may have written and the gate has no answer: a lost response, a crash, or an `unknown` answer. The only way to find out is to ask again with the same idempotency key, which is safe only while the target still remembers that key.

The **idempotency window** is how long the gate may send an uncertain effect again. It is the action's idempotency class:

| Class | Window | An uncertain effect |
|---|---|---|
| `Idempotent(ttl=timedelta(hours=24))` | `ttl`, less one request timeout | is sent again with the same key while the window is open, then ends `unknown` |
| `NotIdempotent()` (the default) | 0 | ends `unknown` at once |

`Idempotent(ttl=)` is a promise about the target: it deduplicates by idempotency key and replays the first result for at least `ttl`. Use it only when that is true.

A `NotIdempotent` effect whose runtime crashed between recording the attempt and sending the request also ends `unknown`. The engine cannot tell the two moments apart, so it may end `unknown` without having been sent.

### `max_attempts`

`Retry(max_attempts=n)` bounds the attempts of one effect ID over its **whole life**. The count never restarts. An effect that was refused, dropped, and declared again continues its count. A fresh budget needs a new effect ID, which a [reissue](#reissue) gives.

The count is read when a retryable refusal or an `unknown` answer arrives. A retryable refusal with no attempt left ends the effect `failed` (or `unknown`, if an earlier attempt was uncertain). An `unknown` answer with no attempt left ends it `unknown`. A lost response does not end an effect by the count: the window bounds it.

The default is `Retry()`, one attempt. With one attempt, an unclassified exception ends the effect `unknown` at once, even for an `Idempotent` action.

## The life of an effect

An effect has five stored states, and a sixth that the engine reads from its undo.

| State | Meaning | Holds its business key |
|---|---|---|
| `idle` | Not sent yet, or refused cleanly with attempts left. Known not to have written. | no |
| `attempting` | A request may be in flight. | yes |
| `confirmed` | The target wrote. The result is recorded. | yes |
| `failed` | The target refused, and no request for the effect wrote. | yes |
| `unknown` | The effect may have written, and the engine cannot tell. | yes |
| `compensated` | Confirmed, and then its undo confirmed. | no |

Beside its state, an effect is **maintained** (in force, and can still be undone), **committed** (permanent), or **lapsed** (undone because its reason went away). The engine's `committed` view lists the effects that are facts, and `orphans` the maintained effects no live case declares, awaiting their undo.

```mermaid
stateDiagram-v2
    [*] --> idle: declared
    idle --> attempting: admitted by the gate
    attempting --> confirmed: ok
    attempting --> idle: clean retryable refusal, attempts left
    attempting --> attempting: uncertain, window open, sent again
    attempting --> failed: clean permanent refusal, or retryable with no attempt left
    attempting --> unknown: refusal after an uncertain attempt, window closed, or unknown answer with no attempt left
    confirmed --> compensated: its undo confirmed
    failed --> [*]: reissue gets a new effect ID
    unknown --> [*]: an operator reconciles
```

`confirmed`, `failed` and `unknown` are final: the record never changes. A `failed` or `unknown` effect is never sent again under its ID.

### `failed` versus `unknown`

They are different promises, and you handle them differently.

| | `failed` | `unknown` |
|---|---|---|
| Did it write? | No. Every request was refused. | Maybe. |
| Who decides what next | your body, at once | an operator |
| Your body sees | `EffectFailedError` | `EffectUnknownError` |

A `failed` effect is safe to act on: it did not happen. An `unknown` effect may have happened, so nothing writes in its place until a person looks.

## What the body sees

`await ctx.maintain(...)` and `await ctx.commit(...)` return or raise according to the effect's state:

| State | The await |
|---|---|
| `confirmed` | returns what the action body returned |
| `failed` | raises `EffectFailedError` |
| `unknown` | raises `EffectUnknownError` |
| `compensated`, and this case asked for the undo with `ctx.undo()` | raises `EffectUndoneError`, an `EffectFailedError` that carries the original result |
| `compensated` by the engine, and the case maintains it again | the case declares the next issue instead, and the await returns that issue's outcome. See [An undone effect declared again](#an-undone-effect-declared-again) |
| another version holds the key in a final state | raises `EffectSupersededError` |
| `timeout=` passed first | raises `EffectTimeoutError` |

All of these derive from `EffectError`, which carries `effect_id`, `state` and `issue`.

```python
try:
    await ctx.commit(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
except EffectFailedError as e:
    remedy = Remedy(kind="escalate", rationale=f"the payment provider refused the refund: {e}")
```

## `unknown` effects

When an effect ends `unknown`, the engine cannot tell whether it wrote, and does not try again. An operator looks at the target, for example the payment provider's dashboard, and reconciles it. See [Operations](../operations/index.md).

The case still stands, so its other effects keep being admitted. A body that awaits the effect sees `EffectUnknownError`, and can tell the customer there is a delay:

```python
try:
    receipt = await ctx.commit(refund, args)
except EffectUnknownError:
    ctx.commit(send_email, Email(case_id=ctx.key, purpose="refund_delayed",
                                 customer_id=ticket.customer_id, body=DELAY_NOTICE))
    return Remedy(kind="escalate", rationale="the refund's outcome is unknown")
```

An `unknown` effect is never undone and keeps its business key.

## Reissue

A `failed` effect keeps its business key. No other version of the key runs in its place, unless an operator's conflict resolution chooses another version. Your body decides whether the key is used again, by **reissuing**:

```python
try:
    receipt = await ctx.maintain(refund, args)
except EffectFailedError as e:
    receipt = await ctx.maintain(refund, args, reissue=e)   # a new issue, a new effect ID
```

`reissue=` takes the `EffectFailedError` of a `failed` effect, or the `EffectUndoneError` of a `compensated` one, of the same action and business key, with the same or other args. It declares the effect under its next issue: a different effect ID, so a different idempotency key and a fresh `max_attempts` count. A failed effect yields its key to that reissue and to no other effect. The original stays `failed`.

`ctx.commit` takes `reissue=` for a `failed` effect only: a commit is never redone after it was sent, and a failed one did not write. An `unknown` effect is never reissued by your body: an operator's decision `reissue` is, and every declaration of the effect follows it, awaited or not.

## An undone effect declared again

Every `ctx.maintain` reads which **issue** of the effect this case uses. Usually that is the issue the body computed. After an undo, it depends on who asked for the undo.

| Who asked for the undo | The case maintains the effect again | Awaiting it |
|---|---|---|
| The engine, because an accepted run stopped declaring the effect | the next issue: a new effect ID, sent through the gate like a first declaration | returns the next issue's outcome |
| This case, with `ctx.undo()` | the undone issue | raises `EffectUndoneError`. The effect runs again only if you pass that error as `reissue=` |

For example: a chargeback arrives, an accepted run drops the refund, and the engine reverses it. A week later the chargeback is withdrawn, and the next run maintains the same refund again. That run reads the refund's issue as compensated, so it declares the next issue, and the refund is paid again under a new effect ID. This happens whether or not the body awaits the refund, and the run that declares it needs no acceptance first.

A saga is the other row. It undid its own effects, and its next run declares them on the same lines and reaches `ctx.undo()` again. If those lines sent the effects again, the saga would redo what it had just undone. So a case that asked for the undo keeps the undone issue. See [Sagas](undo.md#sagas-ctxundo).

The issue is per case. A saga that undid a booking keeps the undone issue, while another case that maintains the same booking afterwards gets the next one.

A brief flap of the data sends nothing extra:

- A case that declares the effect again before the undo is sent owns it again. The undo is not sent, and the issue stays.
- A case that declares it again while the undo is in flight keeps the issue until the undo confirms, then moves to the next one. That is one undo and one new request, and the end state matches the data.
- A case that declares the next issue and drops it again before the gate sends it sends nothing.

A `failed` or `unknown` effect never moves to a next issue this way. A failed one's next issue comes only from `reissue=`, and an unknown one's only from an operator's decision.

When a write must not happen again once undone, do not maintain it. `ctx.commit` it, or end the case with `ctx.end` once the write should be permanent. See [Choosing maintain or commit](../programming/maintain-or-commit.md).

## Next

Read [Undo](undo.md) for how compensation works and when it waits.
