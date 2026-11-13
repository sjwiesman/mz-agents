# Ctx

This page is the reference for `Ctx`, the object every body receives, and for the types its methods return. Every method is listed with its signature, parameters, return value, exceptions and a minimal example.

A body runs from the top on every run, and every `ctx` read or await looks one key up in the run's snapshot. When the key is present, the value is returned at once. When it is absent, the run ends **pending** and the body runs again when the key appears. See [Runs and reads](../concepts/runs-and-reads.md).

## Summary

| Method | Returns | Kind |
|---|---|---|
| [`ctx.read(view, key, *, fields)`](#ctxread) | a row or `None`, at once | read |
| [`ctx.get(view, key, *, fields)`](#ctxget) | a row, waiting until it exists | read |
| [`ctx.events(name)`](#ctxevents) | `Events`, at once | read |
| [`ctx.model(prompt, *, output, model, params, salt, key)`](#ctxmodel) | `Pending[str]` or `Pending[T]` | call |
| [`ctx.tool(tool, *args, fresh_for, timeout)`](#ctxtool) | `Pending[T]` | call |
| [`ctx.approval(name, *, show, material, queue, timeout)`](#ctxapproval) | `Pending[Decision]` | request to a person |
| [`ctx.act(action, args, *, timeout, reissue, compensates, on_unknown)`](#ctxact) | `EffectHandle[R]` | declares an effect |
| [`ctx.undo()`](#ctxundo) | `Pending[None]` | declares undos |
| [`ctx.step(step, *args, key, timeout)`](#ctxstep) | `Pending[T]` | sealed scope |
| [`ctx.child(workflow, key, input, *, output, timeout, retain)`](#ctxchild) | `Pending[T]` | declares a child |
| [`ctx.each(name, items, *, init)`](#ctxeach) | `Each[T, S]` | sealed iterations |
| [`ctx.loop(name, *, init)`](#ctxloop) | `Loop[S]` | sealed iterations |
| [`ctx.first(*waits, name)`](#ctxfirst) | `Pending[tuple[int, Any]]` | sealed choice |
| [`ctx.all(*items)`](#ctxall) | `Pending[tuple[...]]` | parallel wait |
| [`ctx.sleep(duration, *, name)`](#ctxsleep) | `Pending[None]` | timer |
| [`ctx.sleep_until(when, *, name)`](#ctxsleep_until) | `Pending[None]` | timer |
| [`ctx.until(view, key, predicate, *, timeout, name)`](#ctxuntil) | `Pending[T \| None]` | read and timer |
| [`ctx.signal(name, *, timeout)`](#ctxsignal) | `Pending[Any]` | event wait |
| [`ctx.keep_open(duration, *, until, name)`](#ctxkeep_open) | `None` | timer |
| [`ctx.log(msg, *, level, **fields)`](#ctxlog) | `None` | log |

## Attributes

| Attribute | Type | Meaning |
|---|---|---|
| `ctx.key` | `str` | The case ID |
| `ctx.now` | `datetime` | The snapshot's time, an aware UTC datetime. Use it in place of the wall clock. It is the same on every replay of one run |
| `ctx.workflow` | `Workflow` | The workflow being run |
| `ctx.reason` | `str` | Why this run started, such as `"new case"` or `"read row:..."`. For logs only: a body must not branch on it |

## Rules that apply to every method

- A body that awaits anything other than a `ctx` call fails the run with `UsageError`, because bodies may not do their own I/O.
- Every `Pending` a body creates must be awaited, directly or through `ctx.all` or `ctx.first`. One that is never awaited fails the run with `UsageError` naming where it was created. The exception is the `EffectHandle` from `ctx.act`, which may be left unawaited to fire and forget.
- The SDK ends a round by raising internal exceptions that derive from `BaseException`. `except Exception` in your code cannot swallow them. Never catch `BaseException` in a body.
- In a check (`@action.hold_while`), only reads are allowed. Every method that calls, asks, declares or waits raises `UsageError` there.

## `Pending`

```python
class Pending(Generic[T]):
    def __await__(self) -> Generator[Any, None, T]
```

Something a body awaits. Creating one does nothing, except through `ctx.act`, which declares its effect at once. Awaiting records the declaration and looks the key up: it returns the value or ends the round.

## Reads

### `ctx.read`

```python
def read(self, view: View[T], key: Any = None, *, fields: Sequence[str] | None = None) -> T | None
```

Reads one row of `view` as of `ctx.now`, as an instance of the view's row model. Returns `None` if there is no such row. Returns at once.

| Parameter | Meaning |
|---|---|
| `view` | A view registered on the endpoint |
| `key` | The row's key. Omit it for a single-row view |
| `fields` | The fields to read. Default: every field of the row model. The instance holds only these, and reading another raises `AttributeError` |

Each field read is a key of its own: a change to a column you did not read does not re-run the body.

**Raises** `UsageError` if the view is not registered on the endpoint, a field is not a field of the row model, a key is missing for a keyed view, or a key is given for a single-row view.

```python
order = ctx.read(orders, ticket.order_id)
rules = ctx.read(policy, fields=("auto_limit_cents",))
```

### `ctx.get`

```python
def get(self, view: View[T], key: Any = None, *, fields: Sequence[str] | None = None) -> T
```

Reads like [`ctx.read`](#ctxread), but waits while the row is absent: the run ends pending, and the body runs again once the row appears. Raises what `ctx.read` raises.

```python
order = ctx.get(orders, ticket.order_id)
```

### `ctx.events`

```python
def events(self, name: str) -> Events
```

The payloads of every event of this name sent to the case with `Client.send`, oldest first, as a read-only [`Events`](#events) sequence. It is empty if there are none. The events are read when the sequence is first used. A new event re-runs the body, which sees the whole sequence again. `ctx.each` over it reads only the events its sealed iterations have not consumed.

```python
if not ctx.events("closed"):
    ctx.keep_open(timedelta(days=30))
```

## Calls

### `ctx.model`

```python
def model(
    self,
    prompt: str | list[Any],
    *,
    output: type[T] | None = None,
    model: str = "default",
    params: dict[str, Any] | None = None,
    salt: str | None = None,
    key: str | None = None,
) -> Pending[str] | Pending[T]
```

Asks a model. Await it for the answer: text, or with `output=` the answer validated into that type.

| Parameter | Meaning |
|---|---|
| `prompt` | A string, which is one user message, or a list of chat messages |
| `output` | The type the answer is validated into. The runtime checks the answer against the type's JSON schema |
| `model` | A model alias the runtime configures |
| `params` | Model parameters, part of the call's identity |
| `salt` | Distinguishes deliberate repeats of an identical request |
| `key` | Identifies the call by this name within the case, in place of its content |

Without `key`, the call is memoized within the case by its full content: the alias and its version, the messages, the output schema, the parameters and the salt. With `key`, it is asked once and its answer stays fixed even when a later run builds another prompt.

**Raises** `UsageError` at once if the alias is not configured on the runtime. Awaiting raises `ModelError` if the recorded answer is an error, such as one that did not match the schema, and `StepInputChangedError` if a keyed call's recorded request differs from this one.

```python
intent = await ctx.model(classify_prompt(ticket), output=Intent)
votes = await ctx.all(*(ctx.model(p, output=Vote, salt=f"vote-{i}") for i in range(3)))
summary = await ctx.model(summary_prompt(history), key="summary")
```

### `ctx.tool`

```python
def tool(
    self,
    tool: Tool[..., T],
    *args: Any,
    fresh_for: timedelta | None = None,
    timeout: timedelta | None = None,
) -> Pending[T]
```

Calls a declared tool with positional `args`. Await it for the result, validated into the tool's return annotation. The call is memoized within the case by tool, version and arguments: the body runs in the endpoint only when no answer is recorded.

| Parameter | Meaning |
|---|---|
| `tool` | A tool registered on the endpoint |
| `args` | Positional arguments, JSON-able |
| `fresh_for` | The answer expires after this long and is fetched again. A different answer re-runs the body. Without it, the answer is kept for the life of the case |
| `timeout` | A deadline, fixed when the body first awaits the call |

**Raises** on await `ToolError` if the recorded answer is an error, and with `timeout`, `ToolTimeoutError` if no answer is recorded by the deadline. An answer recorded after the deadline is ignored.

```python
tracking = await ctx.tool(track, order.tracking_no, fresh_for=timedelta(minutes=10))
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
) -> Pending[Decision]
```

Asks a person for a decision. Await it for a [`Decision`](#decision).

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

### `ctx.act`

```python
def act(
    self,
    action: Action[A, R],
    args: A | Mapping[str, Any],
    *,
    timeout: timedelta | None = None,
    reissue: EffectFailedError | None = None,
    compensates: str | None = None,
    on_unknown: Literal["wait", "raise"] = "wait",
) -> EffectHandle[R]
```

Declares an effect of `action` and returns its [handle](#effecthandle). Nothing runs at the call. The effect waits at the gate, which sends it once it has been declared for the action's settle window and no pause, check, budget, conflict or other version of its business key blocks it. Await the handle for what the action body returned, or leave it unawaited to fire and forget.

| Parameter | Meaning |
|---|---|
| `action` | An action registered on the endpoint |
| `args` | The action's args type, or a mapping validated into it |
| `timeout` | A deadline for the await, fixed when the body first awaits. The effect itself keeps going |
| `reissue` | The `EffectFailedError` of a `failed` effect, or the `EffectUndoneError` of a `compensated` one, of this action and args. Declares the effect under its next issue, a new effect ID with a fresh attempt budget, which takes over the business key of the failed effect |
| `compensates` | The effect ID of an effect this one undoes. When this one confirms, the target becomes `compensated` and frees its business key. The target is part of this effect's business key and identity |
| `on_unknown` | What the await does when the effect is `unknown`. `"wait"` waits for an operator's decision and applies it. `"raise"` raises `EffectUnknownError` at once |

The effect's identity is a hash of the action, its business key, its arguments and its issue number. It is not scoped to a case: two cases that declare equal arguments declare one effect. Re-declaring the same effect on a later run is a no-op.

Every call reads which issue of the effect this case uses, whether the handle is awaited or not. The read never makes the run wait. It gives the issue the body computed, except after the engine undid that issue: then a case that did not ask for the undo gets the next issue, with a new effect ID, unless the action has `redo_after_undo=False`. See [An undone effect declared again](../concepts/effects.md#an-undone-effect-declared-again).

**Awaiting the handle:**

| The effect | The await |
|---|---|
| `confirmed` | returns the body's result, validated into its return annotation |
| `failed` | raises `EffectFailedError` |
| `compensated`, and this case declared its undo, or the action has `redo_after_undo=False` | raises `EffectUndoneError`, with the original `result` |
| `compensated` by the engine, in any other case | not reached: the call declared the next issue, and the await follows that issue by this same table |
| `unknown`, `on_unknown="wait"`, no decision yet | waits |
| `unknown`, decision `done` | returns the result the operator recorded, validated into the return annotation |
| `unknown`, decision `reissue` | declares the effect under its next issue and returns that effect's outcome, by this same table |
| `unknown`, decision `abandon` | raises `EffectAbandonedError` |
| `unknown`, `on_unknown="raise"` | raises `EffectUnknownError` |
| idle, and another version of its business key holds the key in a final state | raises `EffectSupersededError` |
| not final by `timeout` | raises `EffectTimeoutError` |

A failed or compensated effect never runs again under its ID. To try a failed effect again, or a compensated one whose await raised `EffectUndoneError`, pass its error as `reissue=`.

**Raises** `UsageError` at once if the args lack a `key` field or do not serialize to an object, if `reissue` is the error of another effect, if `reissue` is an `EffectUnknownError` or an `EffectAbandonedError`, if a budget `value` is not finite, or, inside a revisit handler, if the effect ID is one of the handler's orphans.

```python
receipt = await ctx.act(refund, Refund(order_id="o-1", amount_cents=4000))
ctx.act(send_email, notice)                                     # fire and forget
try:
    await ctx.act(reship, Reship(order_id="o-1"))
except EffectFailedError as e:
    await ctx.act(reship, Reship(order_id="o-1"), reissue=e)
```

See [Handling effect outcomes](../programming/effect-outcomes.md).

### `ctx.undo`

```python
def undo(self) -> Pending[None]
```

Undoes the case's committed work. Awaiting it first waits for what the case has in flight:

- every effect the case owns that is `attempting`
- every idle effect the calling run declares, in the body or in a step or iteration it reaches
- an operator's decision on every effect the case owns that is `unknown` and has no decision

Then it undoes every `confirmed` effect the case owns whose action declares `undo=`, including those of steps and iterations the body still reaches, newest confirmed first, one at a time. Each undo's arguments are `undo_args(args, result)`, by default the effect's own args. It returns `None` once every undo has confirmed.

An `unknown` effect is left in place whatever the operator decided: `done`, `reissue` or `abandon`. On `done` the write is at the target, and the operator reverses it by hand if it should go. `ctx.undo()` never declares a reissue.

If another case also owns an effect, the undo of that effect waits until every owner asks for it or stops owning it.

The case declared these undos, so it keeps the undone issues. Awaiting an undone effect raises `EffectUndoneError`, an `EffectFailedError`. A saga that calls `ctx.undo()` in `except EffectFailedError` reaches it again on every later run and finds nothing left to undo.

The engine orders only the undos `ctx.undo()` declares. An undo you declare yourself with `ctx.act(..., compensates=)` goes to the gate when your body declares it, and the order of such undos is the order your body declares and awaits them.

**Raises** on await `EffectFailedError` if an undo ends `failed`, `UsageError` if the endpoint does not serve an undone action with its `undo=`.

```python
try:
    for kind, book in BOOK.items():
        refs[kind] = await ctx.act(book, Booking(trip_id=t.trip_id))
except EffectFailedError:
    await ctx.undo()
    return None
```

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

A step whose effects were undone because a run withdrew them is voided, and runs afresh when reached again. Its undone effects are declared under their next issue, except those of an action with `redo_after_undo=False`.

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

Starts, or joins, the case `key` of another workflow. Await it for the child's result, validated into `output`.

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

A later run starts after the newest sealed iteration, with the state it left. Over `ctx.events(name)` it reads only the events after that iteration. Iteration `i` is reused only while the body's input, `init` and every item up to `i` are unchanged. An accepted run whose items stop reaching an iteration drops it and every later one, and their effects are withdrawn or undone.

**Raises** `UsageError` when a run reaches one name twice, or when called inside a step, an iteration, a check or a handler. Iterating raises `StepInputChangedError` when the input, `init` or an item before a sealed iteration changed, and `UsageError` when an iteration calls `stop()`.

```python
turns = ctx.each("turns", ctx.events("message"), init=Conversation())
async for it in turns:
    reply = await ctx.model(prompt(it.state, it.item))
    ctx.act(send_message, Message(conversation_id=ctx.key, index=it.index, text=reply))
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
    page = await ctx.tool(list_page, req.customer_id, it.state.cursor)
    it.state = it.state.add(page)
    if page.next_cursor is None:
        it.stop()
return pages.state.total_cents
```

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
    ctx.model(prompt, output=Intent),
    ctx.tool(track, order.tracking_no) if order.tracking_no else None,
)
```

## Time and waiting

### `ctx.sleep`

```python
def sleep(self, duration: timedelta, *, name: str) -> Pending[None]
```

Waits `duration`, counted from the first run that reached the sleep named `name`. Re-runs do not push the deadline back. `name` must be unique within the case.

```python
await ctx.sleep(timedelta(days=3), name="follow-up")
```

### `ctx.sleep_until`

```python
def sleep_until(self, when: datetime, *, name: str) -> Pending[None]
```

Waits until `when`, an absolute, timezone-aware time, usually taken from data. A re-run that computes another `when` moves the deadline. **Raises** `UsageError` on await for a naive datetime.

```python
await ctx.sleep_until(order.promised_at, name="promised")
```

### `ctx.until`

```python
def until(
    self,
    view: View[T],
    key: Any,
    predicate: Callable[[T], bool],
    *,
    timeout: timedelta | None = None,
    name: str | None = None,
) -> Pending[T | None]
```

Waits until the row `key` of `view` exists and `predicate(row)` holds, and returns the row. With `timeout`, returns `None` once the deadline passes first. The deadline is fixed when the body first waits, and its timer is named `name`, by default after the view and key. The row is read on every run, so a later run returns the row once the predicate holds, even after a timeout returned `None`. **Raises** what `ctx.read` raises.

```python
shipped = await ctx.until(shipments, o.order_id, lambda r: r.tracking_no is not None, timeout=timedelta(days=2))
```

### `ctx.signal`

```python
def signal(self, name: str, *, timeout: timedelta | None = None) -> Pending[Any]
```

Waits for the first event `name` sent to the case with `Client.send`, and returns its payload. **Raises** on await `SignalTimeoutError` if no such event arrived by `timeout`. The deadline is fixed when the body first waits, and an event sent after it is ignored.

```python
try:
    answer = await ctx.signal("customer_reply", timeout=timedelta(days=3))
except SignalTimeoutError:
    return "closed without reply"
```

### `ctx.keep_open`

```python
def keep_open(self, duration: timedelta | None = None, *, until: datetime | None = None, name: str = "watch") -> None
```

Keeps the case reactive after the body returns, until `duration` has passed since the first run that called this, or until the aware datetime `until`. A run that returns before the deadline is accepted but does not end the case: its value is what the case currently decides, a change to anything it read re-runs it, and its acceptance withdraws what it omits. When the timer, named `name`, fires, the body runs once more and returning ends the case. A `duration` deadline does not move on re-runs. An `until` deadline moves with the data it is computed from.

**Raises** `UsageError` with neither or both of `duration` and `until`, with a naive `until`, or when called in a step, an iteration, a check or a handler.

```python
ctx.keep_open(timedelta(days=120))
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
```

One declared effect, as `ctx.act` returns it. Await it for the result, or leave it unawaited to fire and forget. `effect_id` is also the idempotency key the action body receives.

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

The payloads of the events of one name, oldest first, as `ctx.events` returns them. It supports `len`, indexing, slicing, iteration and equality with a list. `tail(start)` returns the events after the first `start` without reading the others.
