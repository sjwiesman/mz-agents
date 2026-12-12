# Ctx

This page is the reference for `Ctx`, the object every body receives, and for the types its methods return. Every method is listed with its signature, parameters, return value, exceptions and a minimal example.

A body runs from the top on every run, and every `ctx` read or await looks one key up in the run's snapshot. When the key is present, the value is returned at once. When it is absent, the run ends **pending** and the body runs again when the key appears. See [Runs and reads](../concepts/runs-and-reads.md).

## Summary

| Method | Returns | Kind |
|---|---|---|
| [`ctx.rows(view, *, fields)`](#ctxrows) | `Rows[T]`: `[key]` waits for the row, `.get(key)` returns it or `None` | read |
| [`ctx.rows(view).until(key, predicate, *, timeout, name)`](#rowsuntil) | `Pending[T]`, or `Pending[T \| None]` with `timeout` | read and timer |
| [`ctx.events(name)`](#ctxevents) | `Events`, at once | read |
| [`ctx.observe(observable, *args, expire_after, timeout)`](#ctxobserve) | `Pending[T]` | call |
| [`ctx.approval(name, *, show, material, queue, timeout)`](#ctxapproval) | `PendingApproval` | request to a person |
| [`ctx.maintain(action, args, *, timeout, commit_after, commit_at, reissue)`](#ctxmaintain) | `EffectHandle[R]` | declares a maintained effect |
| [`ctx.commit(action, args, *, once_per, reissue, timeout)`](#ctxcommit) | `EffectHandle[R]` | declares a committed effect |
| [`ctx.end(value)`](#ctxend) | `value`'s type (an `End` marker) | ends the case |
| [`ctx.undo()`](#ctxundo) | `Pending[None]` | declares undos |
| [`ctx.standing()`](#ctxstanding) | `Standing` | read |
| [`ctx.retracting()`](#ctxretracting) | `tuple[StandingEffect, ...]` | read |
| [`ctx.keep(effects=None)`](#ctxkeep) | `Standing` | declares effects |
| [`ctx.outcome(action, args, *, reissue, once_per)`](#ctxoutcome) | `EffectOutcome \| None` | read |
| [`ctx.step(step, *args, key, timeout)`](#ctxstep) | `Pending[T]` | sealed scope |
| [`ctx.child(workflow, key, input, *, output, timeout, retain)`](#ctxchild) | `Pending[T]` | declares a child |
| [`ctx.each(name, items, *, init)`](#ctxeach) | `Each[T, S]` | sealed iterations |
| [`ctx.loop(name, *, init)`](#ctxloop) | `Loop[S]` | sealed iterations |
| [`ctx.first(*waits, name)`](#ctxfirst) | `Pending[tuple[int, Any]]` | sealed choice |
| [`ctx.all(*items)`](#ctxall) | `Pending[tuple[...]]` | parallel wait |
| [`ctx.sleep(duration, *, name)`](#ctxsleep) | `Timer` | timer |
| [`ctx.sleep_until(when, *, name)`](#ctxsleep_until) | `Timer` | timer |
| [`ctx.signal(name, *, timeout)`](#ctxsignal) | `Pending[Any]` | event wait |
| [`ctx.log(msg, *, level, **fields)`](#ctxlog) | `None` | log |

## Attributes

| Attribute | Type | Meaning |
|---|---|---|
| `ctx.key` | `str` | The case's key: the row key of a case of a cases view, else the case ID |
| `ctx.stay` | `int` | For a case of a cases view, which stay of its row it is: 0 for the first, n for the row's n-th return after leaving. Always 0 otherwise |
| `ctx.case_id` | `str` | The case ID: `key`, then `<key>~<stay>` for later stays |
| `ctx.now` | `datetime` | The snapshot's time, an aware UTC datetime. Use it in place of the wall clock. It is the same on every replay of one round |
| `ctx.workflow` | `Workflow` | The workflow being run |
| `ctx.reason` | `str` | Why this run started, such as `"new case"` or `"read row:..."`. For logs only: a body must not branch on it |

## Rules that apply to every method

- A body that awaits anything other than a `ctx` call fails the run with `UsageError`, because bodies may not do their own I/O.
- Every `Pending` a body creates must be awaited, directly or through `ctx.all` or `ctx.first`. One that is never awaited fails the run with `UsageError` naming where it was created. The exceptions are the `EffectHandle`s from `ctx.maintain` and `ctx.commit`, which may be left unawaited to fire and forget.
- The SDK ends a round by raising internal exceptions that derive from `BaseException`. `except Exception` in your code cannot swallow them. Never catch `BaseException` in a body.
- In a check (`@action.hold_while`), only reads are allowed. Every method that calls, asks, declares or waits raises `UsageError` there.

## `Pending`

```python
class Pending(Generic[T]):
    def __await__(self) -> Generator[Any, None, T]
```

Something a body awaits. Creating one does nothing, except through `ctx.maintain` and `ctx.commit`, which declare their effect at once. Awaiting records the declaration and looks the key up: it returns the value or ends the round.

## Reads

### `ctx.rows`

```python
def rows(self, view: View[T], *, fields: Sequence[str] | None = None) -> Rows[T]
```

The rows of `view` as of `ctx.now`, read by key like a dict. Returns at once. Each row comes back as an instance of the view's row model.

| Parameter | Meaning |
|---|---|
| `view` | A view registered on the app |
| `fields` | The fields to read. Default: every field of the row model. The instance holds only these, and reading another raises `AttributeError` |

| On `Rows[T]` | Returns |
|---|---|
| `rows[key]` | The row. While it is absent the run ends **pending**, and the body runs again once the row appears |
| `rows.get(key, default=None)` | The row, or `default` if there is none, at once |
| `key in rows` | Whether the row exists. A premise on every field read |
| `rows.peek(key)` | The row, or `None`, at once, as `get` reads it, but no premise: a change to it does not run the case again and does not keep the run from being accepted. It holds until a premise of its scope changes: after a run waited, the next run's peek in the same step or iteration sees the value the waiting run saw, unless a premise read in that step or iteration changed. A key the run also reads is a premise |
| `await rows.until(key, predicate, *, timeout, name)` | The row once it exists and matches. See [`rows.until`](#rowsuntil) |

Each field read is a key of its own: a change to a column you did not read does not re-run the body. A peeked value takes effect on whatever change next runs the case, so peek what the decision may lag on (a row the case itself writes, a noisy field such as `updated_at`, a setting that should apply from a case's next natural run), never what it must follow. `Client.peeked` and `mz-workflows why` show the peeks that changed since the run. `Rows` cannot be iterated or measured, because a run depends only on the keys it reads: iterating raises `TypeError`.

**Raises** `UsageError` if the view is not registered on the app or a field is not a field of the row model.

```python
order = ctx.rows(orders)[ticket.order_id]          # waits for the order row
refund = ctx.rows(refunds).get(ticket.order_id)    # None if there is none
paid = ctx.rows(payments, fields=("refunded_cents",))[ticket.order_id]
rules = ctx.rows(policy)["default"]            # a one-row policy table, keyed by policy_id
```

### `rows.until`

```python
def until(self, key: Any, predicate: Callable[[T], bool] | None = None, *, name: str | None = None) -> Pending[T]
def until(
    self, key: Any, predicate: Callable[[T], bool] | None = None, *, timeout: timedelta, name: str | None = None
) -> Pending[T | None]
```

A method of the `Rows` that [`ctx.rows`](#ctxrows) returns. Waits until the row `key` exists and, given `predicate`, `predicate(row)` holds, and returns the row. Without a predicate it waits only for the row to exist, as `rows[key]` does, but can take a deadline.

| Parameter | Meaning |
|---|---|
| `key` | The row's key |
| `predicate` | A function of the row. Default: none, so any row satisfies the wait |
| `timeout` | A deadline. Once it passes first, the wait returns `None`. The deadline is fixed when the body first waits, as with `ctx.sleep` |
| `name` | The deadline timer's name. Default: the relation and key |

Only the fields the rows were bound with are read, so the wait wakes only when one of them changes, and the predicate sees a row holding just those. The row is read on every run, so a later run returns it once the predicate holds, even after a timeout returned `None`. In a check, raises `UsageError`.

```python
shipped = await ctx.rows(shipments, fields=("status",)).until(
    tracking_no, lambda s: s.status == "delivered", timeout=timedelta(days=7)
)
order = await ctx.rows(orders).until(ticket.order_id, timeout=timedelta(hours=1))
```

### `ctx.events`

```python
def events(self, name: str) -> Events
```

The payloads of every event of this name sent to the case with `Client.send`, oldest first, as a read-only [`Events`](#events) sequence. It is empty if there are none. The events are read when the sequence is first used. A new event re-runs the body, which sees the whole sequence again. `ctx.each` over it reads only the events its sealed iterations have not consumed.

```python
if ctx.events("closed"):
    return ctx.end("closed")
```

## Calls

### `ctx.observe`

```python
def observable(
    self,
    observable: Observable[..., T],
    *args: Any,
    expire_after: timedelta | None = None,
    timeout: timedelta | None = None,
) -> Pending[T]
```

Calls a declared observable with positional `args`. Await it for the result, validated into the observable's return annotation. The call is memoized within the case by observable, version and arguments: the body runs in a worker only when no answer is recorded. A model is called through an observable whose body asks it. See [Observables](../programming/observables.md).

| Parameter | Meaning |
|---|---|
| `observable` | An observable registered on the app |
| `args` | Positional arguments, JSON-able |
| `expire_after` | The answer expires after this long and is fetched again. A different answer re-runs the body. Without it, the answer is kept for the life of the case |
| `timeout` | A deadline, fixed when the body first awaits the call |

**Raises** on await `ObservableError` if the recorded answer is an error (the body raised `PermanentError`, failed on every retry, or returned something that does not validate into the return annotation), and with `timeout`, `ObservableTimeoutError` if no answer is recorded by the deadline. An answer recorded after the deadline is ignored.

```python
tracking = await ctx.observe(track, order.tracking_no, expire_after=timedelta(minutes=10))
intent = await ctx.observe(classify, classify_prompt(ticket))
votes = await ctx.all(*(ctx.observe(risk_vote, prompt, i) for i in range(3)))  # i tells repeats apart
```

### `ctx.approval`

```python
def approval(
    self,
    name: str,
    *,
    show: Any,
    material: Sequence[str] | None = None,
    queue: str = "default",
    timeout: timedelta | None = None,
) -> PendingApproval
```

Asks a person for a decision. Await it for a [`Decision`](#decision). `answered` tells, without asking, whether awaiting it returns at once: a person has answered, or its `timeout` has passed.

| Parameter | Meaning |
|---|---|
| `name` | Identifies the request within the case, or within the step or iteration that asks |
| `show` | What the reviewer sees, JSON-able |
| `material` | The fields of `show` the answer binds to. Default: all of `show` |
| `queue` | The queue the request is listed in, for `Client.approvals` |
| `timeout` | A deadline, fixed when the body first asks. On expiry the outcome is `"timed_out"` |

A re-run that changes only non-material fields keeps an answer already given. A re-run that changes a material field opens a new request, and the old one leaves the queue unanswered. A request leaves the queue when the body stops asking, and whenever its case does not stand.

**Raises** `UsageError` on await if one run asks the same `name` twice with different material.

```python
decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"),
                              queue="refunds", timeout=timedelta(hours=4))
```

## Effects

### `ctx.maintain`

```python
def maintain(
    self,
    action: Action[A, R],
    args: A | Mapping[str, Any],
    *,
    timeout: timedelta | None = None,
    commit_after: timedelta | None = None,
    commit_at: datetime | None = None,
    reissue: EffectError | None = None,
    on_unknown: Literal["wait", "raise"] = "wait",
) -> EffectHandle[R]
```

Declares that the effect of `action` on `args` should hold for as long as this case declares it, and returns its [handle](#effecthandle). Nothing runs here: the effect waits for the gate, which admits it once it has been declared continuously for the action's settle window and no pause, check, budget or conflict holds it.

When a later run of the case stops declaring it, or the case ends because its row left the cases view or `Client.stop` was called, the engine undoes it with the action's `undo=`. When a run declares it again after that, the engine does it again. Declaring the same business key with other args updates it: through the action's `update=` when it has one, else by undoing the old args and doing the new ones. When the case ends with `ctx.end`, the effect is committed and stays.

| Parameter | Meaning |
|---|---|
| `action` | An action registered on the app that declares `undo=` |
| `args` | The action's args type, or a mapping validated into it |
| `timeout` | A deadline for the await, fixed when the body first awaits. The effect itself keeps going |
| `commit_after` | Commits the effect this long after it confirmed. Until then it is maintained, and after that it stays whatever the case does |
| `commit_at` | Commits the effect at this aware datetime, as `commit_after` does |
| `reissue` | The `EffectFailedError` of a failed effect of this action and args, or the `EffectUndoneError` of one the case undid with `ctx.undo`. Declares the effect under its next issue: a new effect ID, which runs again |
| `on_unknown` | What awaiting an `unknown` effect does: `"wait"` (the default) waits for an operator's decision and applies it, `"raise"` raises `EffectUnknownError` at once |

The effect's identity is (action, args), leaving out the action's `detail=` fields: two cases declaring equal args under one key share one effect. Declaring the same effect on a later run is a no-op. A failed effect, or one `ctx.undo` undid, never runs again under its ID. To declare it again, pass the error as `reissue=`, which bumps the effect's issue. An effect the engine undid because a run stopped declaring it is declared under its next issue when a run declares it again, so it happens again.

**Awaiting the handle:**

| The effect | The await |
|---|---|
| `confirmed` | returns what the action body returned, validated into its return annotation |
| `failed` | raises `EffectFailedError` |
| `failed`, refused by a budget declared with `on_exceed="fail"` | raises `BudgetExceededError`, an `EffectFailedError` naming the budget |
| `compensated` by `ctx.undo` | raises `EffectUndoneError`, an `EffectFailedError`, with the original `result` |
| `unknown`, with `on_unknown="wait"` | waits for an operator's decision (`Client.decide`): `done` returns the result the operator recorded, `abandon` raises `EffectAbandonedError`, an `EffectFailedError`, and `reissue` declares the effect's next issue in place of this one and gives that issue's outcome |
| `unknown`, with `on_unknown="raise"` | raises `EffectUnknownError` |
| `superseded`: another version of its business key holds the key | raises `EffectSupersededError` |
| not final by `timeout` | raises `EffectTimeoutError` |

A handle left unawaited is fire and forget.

**Raises** `UsageError` at once if the action has no `undo=`, inside a step (a step decides once: use `commit`), with both `commit_after` and `commit_at`, with a naive `commit_at`, if the args lack a `key=` field or do not serialize to an object, if `reissue` is the error of another effect, an `EffectUnknownError` or an `EffectAbandonedError` (only an operator's decision reissues an effect that may have written), or if this run commits the same key with other args.

```python
await ctx.maintain(grant_access, Grant(user_id=u.id, plan=u.plan))
ctx.maintain(hold, Hold(order_id=o.order_id), commit_after=timedelta(days=14))   # fire and forget
try:
    await ctx.maintain(reserve, Reserve(sku=row.sku))
except EffectFailedError as e:
    await ctx.maintain(reserve, Reserve(sku=row.sku), reissue=e)
```

See [Choosing maintain or commit](../programming/maintain-or-commit.md) and [Handling effect outcomes](../programming/effect-outcomes.md).

### `ctx.commit`

```python
def commit(
    self,
    action: Action[A, R],
    args: A | Mapping[str, Any],
    *,
    once_per: Literal["row", "case", "key"] = "row",
    reissue: EffectError | None = None,
    timeout: timedelta | None = None,
    on_unknown: Literal["wait", "raise"] = "wait",
) -> EffectHandle[R]
```

Declares an effect of `action` on `args` that happens once for its obligation and is never taken back, and returns its [handle](#effecthandle). Until it is sent it can still be withdrawn: a run that stops declaring it within the action's settle window, or the case's row leaving before it is sent, withdraws it. Once sent it is a fact: no later run, departure or `Client.stop` undoes it. Only an operator can reverse it.

| Parameter | Meaning |
|---|---|
| `action` | An action registered on the app |
| `args` | The action's args type, or a mapping validated into it |
| `once_per` | The scope of the obligation: `"row"`, `"case"` or `"key"` (see below) |
| `reissue` | The `EffectFailedError` of a `failed` effect of this action and business key: declares the commit under its next issue, with these args. A commit is never redone after it was sent, and a failed one did not write |
| `timeout` | A deadline for the await, fixed when the body first awaits. The effect itself keeps going |
| `on_unknown` | As for [`ctx.maintain`](#ctxmaintain). The reissue of an `unknown` commit an operator chose is its next issue, a new effect ID, which the declaration follows awaited or not |

The effect is once for its obligation: (action, business key) in the scope `once_per` names. `"row"` (the default) is once for the row across its stays, and for a case started by `Client.start` or `ctx.child` the row is the case. `"case"` is once for each stay. `"key"` is once for the business key across cases and workflows. Its effect ID is the obligation's for its issue and does not depend on the args. The commit reads its obligation without waiting: when an effect is recorded for it at this issue, the run declares that effect with the args it was sent with, so nothing more is sent, and other args are listed in the engine's `notices`. The gate never admits a second effect of an obligation while one is `attempting`, `confirmed` or `unknown`.

When this case maintains the same args (in this run, or confirmed by an earlier one), `commit` turns that effect into a committed one without sending anything again. It keeps that effect's ID.

`commit` is allowed in a step. A committed effect declared in a step is a fact once sent.

Await the handle as for [`ctx.maintain`](#ctxmaintain), or leave it unawaited to fire and forget.

**Raises** `UsageError` at once if this run maintains the same key with other args, or commits it twice with different args, if the args lack a `key=` field or do not serialize to an object, or if `reissue` is not the error of a `failed` effect of this action and business key.

```python
await ctx.commit(create_po, PurchaseOrder(sku=row.sku, qty=row.reorder_qty))
ctx.commit(send_email, notice)                                     # fire and forget
```

### `ctx.end`

```python
def end(self) -> None
def end(self, value: T) -> T
```

Ends the case: return what this returns from the body. It returns an `End` marker that the body must return as it is. It is typed as `value`, so a body annotated with its case's output type checks that the value it ends with is one.

Ending keeps nothing by itself: a run that returns `ctx.end` while it maintains an effect in the body fails with `UsageError`, unless the run read that effect as failed or undone. Commit what stays with `ctx.commit(action, args)`, which turns a maintained effect into a committed one without sending it again. Effects the ending run does not declare are undone as usual. `value` is the case's result, which `Client.result` and a parent's `ctx.child` read. A body that returns without `end` keeps its case live: its return value is the case's current outcome, and the body re-runs when something it read changes.

The case ends when the runtime seals it, shortly after the run returns, and only if that run's reads still hold.

**Raises** `UsageError` inside a step, an iteration, a check or an undo.

```python
return ctx.end("refunded")
```

### `ctx.undo`

```python
def undo(self) -> Pending[None]
```

Undoes this case's maintained work: every confirmed effect this case maintains that is not committed yet, newest confirmed first. Each undo is declared only once the newer ones have confirmed. Await it: it returns once every one has confirmed, and raises `EffectFailedError` (or another `EffectError`) if one does not. The undo's args are `undo_args(args, result)`, by default the effect's own args.

An undone effect is `compensated`: awaiting it raises `EffectUndoneError`, an `EffectFailedError`, so a saga that undoes on failure reaches `ctx.undo()` again on every later run and finds nothing left to undo. A later run that declares the effect again does not redo it. Pass the error as `reissue=` to declare it anew.

**Raises** on await `UsageError` if the app does not serve the undone action.

```python
try:
    for name, booking in BOOK.items():
        refs[name] = await ctx.maintain(booking, Booking(trip_id=t.trip_id))
except EffectFailedError:   # also an undone booking, on a later run
    await ctx.undo()
    return ctx.end("unwound")
```

### `ctx.standing`

```python
ctx.standing() -> Standing
```

What the case last decided: `output`, what its newest done run returned, as JSON, and `effects`, what that run declared in the body. `Standing.of(action)` gives the effects of one action. A case with no done run has `output` None and no effects. Effects declared in a step or an iteration are not listed.

Each `StandingEffect` has `action`, `key`, `args`, `mode`, `state` and `effect_id`. `state` is None until the effect has a final state, and `happened` is true once it is confirmed. Once it has a state, `args` are the args it was sent with.

It is a read: the body re-runs when the decision or an effect's state changes. See [Keeping and retracting a decision](../programming/standing.md).

### `ctx.retracting`

```python
ctx.retracting() -> tuple[StandingEffect, ...]
```

The standing maintained effects whose action and business key this run has not declared so far: what the engine undoes if the run returns as it is. Call it after declaring what the run wants.

### `ctx.keep`

```python
ctx.keep(effects=None) -> Standing
```

Declares standing effects again, exactly as they were declared, and returns what stands. With no argument it keeps every standing effect, so `return ctx.keep().output` decides nothing. An effect whose action and business key the run already declared is left to the run's declaration.

Raises `UsageError` inside a step or an iteration.

A body that raises [`NoDecision`](errors.md#nodecision) and does not catch it ends the same way: the SDK keeps every standing effect and the run's output is the one that stood.

### `ctx.outcome`

```python
def outcome(
    self,
    action: Action[A, R],
    args: A | Mapping[str, Any],
    *,
    reissue: EffectError | None = None,
    once_per: Literal["row", "case", "key"] | None = None,
) -> EffectOutcome | None
```

What became of exactly the effect `ctx.maintain(action, args, reissue=reissue)` would declare, or with `once_per`, the one `ctx.commit(action, args, reissue=reissue, once_per=once_per)` would. It declares nothing and does not wait: None while the effect has no final state, or is `unknown` with no operator's decision. The body runs again when the outcome appears. The read and the declaration share one resolution of the effect ID and issue: after an issue the engine undid, the next one, and after an operator's `reissue`, the next issue. An `unknown` effect taken as `done` reads `EffectOutcome("unknown", result=...)`, and an abandoned one carries `EffectAbandonedError`. See [`EffectOutcome`](#effectoutcome).

```python
request = ctx.approval("send", show=mail, queue="ap")
if request.answered or ctx.outcome(email, mail, once_per="row") is None:
    decision = await request      # Asks a person only for a mail that can still be sent.
```

**Raises** `UsageError` as the declaration would for its `reissue`, and without `once_per` for an action with no `undo=`.

`request.answered` on an approval says whether awaiting it returns at once: a person has answered, or its `timeout` has passed. Reading it asks nobody. Only awaiting asks.

### `ctx.views`

The views the app registers, as a tuple.

## Scopes

### `ctx.step`

```python
def step(self, step: StepFn[T], *args: Any, key: Any = None, timeout: timedelta | None = None) -> Pending[T]
```

Runs a `@wf.step` of this workflow on `args`, inline, as a sealed scope of the case. Await it for what the step returns, validated into its return annotation. Once the step returns and the engine seals it, every later run that calls it gets the same result without running it, whatever its reads have become.

| Parameter | Meaning |
|---|---|
| `step` | A `StepFn` of this workflow |
| `args` | JSON-able arguments, validated into the step's parameter annotations |
| `key` | Names the step instance. Without it, the instance is named by the hash of `args`, and other args are another instance |
| `timeout` | A deadline, fixed when the step first waits |

A step is unreached when no completed run of the body calls it any more: its maintained effects are undone. A step whose effects were undone that way is not fixed. Calling it again runs it afresh, and each undone effect it declares again is declared under its next issue, so it happens again. Effects that were not undone keep their identity, and are not repeated.

A step decides once, so in a step `ctx.commit` is allowed and `ctx.maintain` raises `UsageError`.

**Raises** on await what the step raises, `StepInputChangedError` when a keyed step is reached with other args, `ChildTimeoutError` once the step has waited past `timeout`, and `UsageError` if the step belongs to another workflow or takes another number of arguments.

```python
remedy = await ctx.step(choose, ev)
summary = await ctx.step(summarize, history, key="summary")
```

### `ctx.child`

```python
def child(
    self,
    workflow: Workflow | str,
    key: Any,
    input: Any = None,
    *,
    output: type[T] | None = None,
    timeout: timedelta | None = None,
    retain: timedelta | None = None,
) -> Pending[T]
```

Starts, or joins, the case `key` of another workflow. Await it for the child's result, the value it ended with through `ctx.end`, validated into `output`. A child the parent stops waiting for keeps running while the parent declares it, and after the parent's case ends. When the parent's case ends because its row left or it was stopped, the children it declared end the same way.

| Parameter | Meaning |
|---|---|
| `workflow` | The child workflow, or its name |
| `key` | The child's case ID. Every parent that declares the same (workflow, key) waits on one case |
| `input` | The child's input, JSON-able |
| `output` | The type the result is validated into |
| `timeout` | A deadline, fixed when the body first awaits the child. The child keeps running |
| `retain` | The result expires this long after the child finishes, and the next parent that declares it runs it afresh. Without it, the result is kept |

**Raises** on await `ChildInputMismatchError` when the child ran on another input, `ChildFailedError` when the child's latest run failed, `ChildTimeoutError` when `timeout` passes first, and `UsageError` if the workflow is not allowed by `Workflow(children=...)` or one run starts the same child twice with different input.

```python
verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                          output=FraudVerdict, timeout=timedelta(hours=1), retain=timedelta(days=30))
```

### `ctx.each`

```python
def each(self, name: str, items: Sequence[T], *, init: S) -> Each[T, S]
```

Loops over `items`, each iteration a sealed scope of the case. Iterate the result with `async for`. Iteration `i` sees the state iteration `i - 1` left, starting from `init`. Read the final state from the loop's `.state` after the loop.

A later run starts after the newest sealed iteration, with the state it left. Over `ctx.events(name)` it reads only the events after that iteration. Iteration `i` is reused only while the body's input, `init` and every item up to `i` are unchanged. A completed run whose items stop reaching an iteration drops it and every later one: their effects are orphaned, and those whose action declares `undo=` are undone. An iteration reached again after that runs afresh, as a step does.

**Raises** `UsageError` when a run reaches one name twice, or when called inside a step, an iteration, a check or an undo. Iterating raises `StepInputChangedError` when the input, `init` or an item before a sealed iteration changed, and `UsageError` when an iteration calls `stop()`.

```python
turns = ctx.each("turns", ctx.events("message"), init=Conversation())
async for it in turns:
    reply = await ctx.observe(write_reply, prompt(it.state, it.item))
    ctx.commit(send_message, Message(conversation_id=ctx.key, index=it.index, text=reply))
    it.state = it.state.with_turn(it.item, reply)
return turns.state
```

### `ctx.loop`

```python
def loop(self, name: str, *, init: S) -> Loop[S]
```

Loops until an iteration calls `it.stop()`, each iteration a sealed scope of the case, as in [`ctx.each`](#ctxeach). `it.item` is `None`. Each sealed iteration is a checkpoint, and a later run reads only the newest. Once the iteration that stopped the loop is sealed, a run skips the loop. The loop is reused only while the body's input and `init` are unchanged.

**Raises** what `ctx.each` raises, except that `stop()` is allowed.

```python
pages = ctx.loop("pages", init=Running())
async for it in pages:
    page = await ctx.observe(list_page, req.customer_id, it.state.cursor)
    it.state = it.state.add(page)
    if page.next_cursor is None:
        it.stop()
return pages.state.total_cents
```

### `ctx.fold`

```python
def fold(self, name: str, *, init: S, step: Transition[S, Any], inputs: Any = None) -> Pending[S]
```

Folds a state through `step` and returns the state of the transition that returned `Stop`. Transition i runs as `await step(r, i, state, inputs)` with the state transition i - 1 returned (`init` for the first) and returns `Continue(state)` or `Stop(state)`. Its reads, observations and approvals belong to the code that awaits the fold: a fold is no scope and is not sealed. `r` is a [`ReplayCtx`](#replayctx-continue-and-stop). A transition whose record from the case's latest run still holds (same incoming state, `inputs`, code version and read values) is not run again; one that peeked or asked for an approval always runs. See [Loops](../programming/loops.md#ctxfold-a-state-folded-through-a-pure-transition).

**Raises** `UsageError` when `step` is a lambda, a closure, a bound method or not async, a transition returns anything but `Continue` or `Stop`, one place reaches one name twice in a run, or the fold runs in a check or a handler.

### `ctx.first`

```python
def first(self, *waits: Pending[Any], name: str) -> Pending[tuple[int, Any]]
```

Awaits whichever of `waits` resolves first and returns `(index, value)`. The choice is a sealed scope named `name`: once sealed, every later run gets the same index and value. Until then, when several waits have resolved by the time a run looks, the earliest in argument order wins. A losing approval leaves the queue, and a losing child keeps running while the case declares it.

**Raises** `UsageError` at once with no waits. On await, raises what a wait raises if no earlier wait has resolved, `UsageError` if `name` is reached twice in one step, iteration or body, and `UsageError` if a sealed index is out of range for the waits passed.

```python
i, value = await ctx.first(ctx.approval("refund", show=offer),
                           ctx.sleep(timedelta(days=2), name="expiry"), name="refund_or_expiry")
```

### `ctx.all`

```python
def all(self, *items: Pending[Any] | None) -> Pending[tuple[Any, ...]]
```

Awaits several `Pending` values at once and returns their values as a tuple, in order. `None` items pass through as `None`. Every unanswered call is issued in the same round. Every item is looked up before anything is raised: if any item waits, the whole waits, otherwise the first error in item order is raised.

```python
intent, tracking = await ctx.all(
    ctx.observe(classify, prompt),
    ctx.observe(track, order.tracking_no) if order.tracking_no else None,
)
```

## Time and waiting

### `ctx.sleep`

```python
def sleep(self, duration: timedelta, *, name: str) -> Timer
```

Waits `duration`, counted from the first run that reached the sleep named `name`. Re-runs do not push the deadline back. `name` must be unique within the case. Await the `Timer` to wait, or read its `fired` (see [`Timer`](#timer)).

```python
await ctx.sleep(timedelta(days=3), name="follow-up")
```

### `ctx.sleep_until`

```python
def sleep_until(self, when: datetime, *, name: str) -> Timer
```

Waits until `when`, an absolute, timezone-aware time, usually taken from data. A re-run that computes another `when` moves the deadline. **Raises** `UsageError` on await, or on reading `fired`, for a naive datetime.

```python
await ctx.sleep_until(order.promised_at, name="promised")
```

### `Timer`

```python
class Timer(Pending[None]):
    @property
    def fired(self) -> bool
```

What `ctx.sleep` and `ctx.sleep_until` return. Await it to wait for the deadline. `fired` says whether the deadline has passed without waiting: the run goes on, and the body runs again when the timer fires. Reading it counts as awaiting the timer.

```python
if ctx.sleep_until(inv.due_at + p.suspend_after, name="suspend").fired:
    ctx.maintain(suspend, Suspension(customer_id=inv.customer_id, invoice_id=ctx.key))
    return "suspended"
return "dunning"
```

A run that waits holds what earlier runs declared. A run that reads `fired` finishes, so a change that moves the deadline out withdraws what it guarded.

### `ctx.signal`

```python
def signal(self, name: str, *, timeout: timedelta | None = None) -> Pending[Any]
```

Waits for the first event `name` sent to the case with `Client.send`, and returns its payload. **Raises** on await `SignalTimeoutError` if no such event arrived by `timeout`. The deadline is fixed when the body first waits, and an event sent after it is ignored.

```python
try:
    answer = await ctx.signal("customer_reply", timeout=timedelta(days=3))
except SignalTimeoutError:
    return ctx.end("closed without reply")
```

## Logging

### `ctx.log`

```python
def log(self, msg: str, *, level: LogLevel = "info", **fields: Any) -> None

LogLevel = Literal["debug", "info", "warning", "error"]
```

Records a log line with structured, JSON-able `fields`. It is kept once per recorded run, not once per round, so it is safe to log from code that replays.

```python
ctx.log("refund declared", order_id=ev.order_id, amount_cents=remedy.amount_cents)
```

## Returned types

### `EffectHandle`

```python
class EffectHandle(Pending[R]):
    effect_id: str
    action: str
    issue: int
    state: str | None      # read
    confirmed: bool        # read
    settled: bool          # read
    outcome: EffectOutcome | None  # read
```

One declared effect, as `ctx.maintain` and `ctx.commit` return it. `effect_id`, `action` and `issue` name it. Await it for the result, or leave it unawaited to fire and forget. `effect_id` is also the idempotency key the action body receives.

`state` is the effect's final state, such as `"confirmed"` or `"failed"`, or None while it has none. `confirmed` is whether it happened, and `settled` whether it has any final state. Reading them does not wait: the body goes on, and runs again when the effect settles. Prefer them to awaiting when the effect may take another's place under its business key. See [Keeping and retracting a decision](../programming/standing.md#act-on-outcomes-without-waiting). `outcome` is the read of [`ctx.outcome`](#ctxoutcome) on this effect.

### `EffectOutcome`

```python
@dataclass(frozen=True)
class EffectOutcome:
    state: str                      # "confirmed", "failed", "unknown", "compensated" or "superseded"
    result: Any = None
    error: EffectError | None = None
    stored_failure: bool            # property
    reissuable: bool                # property
```

What became of an effect, from `ctx.outcome` or `EffectHandle.outcome`. `result` is what the action body returned, or the result an operator recorded for an `unknown` effect taken as `done`. `error` is the error an await would raise, None for a confirmed effect and for one taken as `done`. `stored_failure` is true for a `failed` effect and for an `unknown` one an operator abandoned: each is stored and never changes, though only the first is known not to have written. `reissuable` is true when `error` may be passed as `reissue=`: a `failed` effect, and a `compensated` one. It is false for `superseded`, `unknown` and abandoned.

### `Decision`

```python
@dataclass(frozen=True)
class Decision:
    outcome: ApprovalOutcome
    note: str | None = None
    approver: str | None = None
    edited: Any = None
```

A person's answer to `ctx.approval`. `edited` is the reviewer's replacement for `show` when `outcome` is `"edited"`, as raw JSON: validate it before acting on it. A timed-out `Decision` carries no other field.

### `ApprovalOutcome`

```python
ApprovalOutcome = Literal["approved", "rejected", "edited", "timed_out"]
```

### `Each` and `Loop`

```python
class Each(Generic[T, S]):
    state: S
    def __aiter__(self) -> Each[T, S]
    async def __anext__(self) -> Iteration[T, S]

class Loop(Generic[S]):
    state: S
    def __aiter__(self) -> Loop[S]
    async def __anext__(self) -> Iteration[None, S]
```

The loops `ctx.each` and `ctx.loop` return. Iterate with `async for`. After the loop ends, `state` is the final state. Leaving the loop with `break` or an exception ends no iteration.

### `Iteration`

```python
@dataclass
class Iteration(Generic[T, S]):
    item: T
    index: int
    state: S
    def stop(self) -> None
```

One iteration. `item` is the item, `None` in a `ctx.loop`. `index` counts from 0. `state` is what the previous iteration left, `init` for the first: set it to what the next iteration should see. Every state must be JSON-able, and a state that is a model or dataclass is validated back into the type of `init`. `stop()` makes this iteration the last of a `ctx.loop`. In a `ctx.each` it fails the run with `UsageError`.

### `Events`

```python
class Events(Sequence[Any]):
    name: str
    def tail(self, start: int) -> list[Any]
```

The payloads of the published events of one name, oldest first, as `ctx.events` returns them. It supports `len`, indexing, slicing, iteration and equality with a list. `len` reads the count alone, an index reads the page of 32 events that holds it, and `tail(start)` returns the events after the first `start`, reading only the pages that hold them.

### `ReplayCtx`, `Continue` and `Stop`

```python
class ReplayCtx:
    workflow: Workflow
    key: str
    stay: int
    case_id: str
    views: tuple[View[Any], ...]
    def rows(self, view: View[M], *, fields: Sequence[str] | None = None) -> Rows[M]
    def observe(self, observable: Observable[..., T], /, *args: Any, timeout: timedelta | None = None, **kwargs: Any) -> Pending[T]
    def approval(self, name: str, *, show: Any, material: Sequence[str] | None = None, queue: str = "default", timeout: timedelta | None = None) -> PendingApproval
    def all(self, *items: Pending[Any] | None) -> Pending[tuple[Any, ...]]
    def fold(self, name: str, *, init: S, step: Transition[S, Any], inputs: Any = None) -> Pending[S]
    def log(self, msg: str, **fields: Any) -> None

@dataclass(frozen=True)
class Continue(Generic[S]):
    state: S

@dataclass(frozen=True)
class Stop(Generic[S]):
    state: S
```

What a `ctx.fold` transition receives and returns. Each method behaves as on `Ctx`. While a transition runs, the body's `Ctx` raises `UsageError` for anything `ReplayCtx` does not offer, `ctx.now` included.

### `History`

```python
class History(Sequence[Any]):
    def __init__(self, values: Iterable[Any] = ()) -> None
    def append(self, value: Any) -> History
    def extend(self, values: Iterable[Any]) -> History
    def take(self, n: int) -> History
    def tail(self, n: int) -> list[Any]
    def materialize(self) -> list[Any]
    oid: str
```

An immutable sequence of JSON-able values, stored as content-addressed pieces that histories grown from one another share. `append`, `extend` and `take` return a new `History`. `oid` is a content ID: equal values give equal IDs. A workflow stores a `History` by reference, a run stores only the pieces it built, and an observable receives a `History` argument as a list. See [Loops](../programming/loops.md#history-a-long-sequence-stored-once).

### `End`

```python
class End:
    value: Any
```

What `ctx.end(value)` returns: the body returns it to end its case with `value`. It is defined in `mz_workflows.sdk.ctx` and not exported from `mz_workflows`.
