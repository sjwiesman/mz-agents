# Declarations

This page is the reference for everything you declare at module level: workflows, steps, views, actions, tools and their policies. Declaring runs no workflow code. An [`Endpoint`](endpoint.md) collects the declarations into the manifest the engine is deployed from.

For how-tos, see [Workflows and cases](../programming/workflows-and-cases.md), [Reading data](../programming/reading-data.md), [Declaring effects](../programming/actions.md) and [Tools](../programming/tools.md).

## `Workflow`

```python
class Workflow:
    def __init__(
        self,
        name: str,
        *,
        cases: View[Any] | None = None,
        children: Sequence[str | Workflow] | None = None,
    ) -> None
```

A named workflow: one body, run for each of its cases.

| Parameter | Meaning |
|---|---|
| `name` | A stable name, unique within the endpoint. It appears in every key of the workflow's cases |
| `cases` | A [view](#view-function) keyed by the case ID column. Each row starts a case and is its input. Without it, cases come from `Client.start` or from a parent's `ctx.child` |
| `children` | The workflows this one may start with `ctx.child`, as names or `Workflow` objects. `None`, the default, allows every other workflow the endpoint serves. `()` allows none |

Raises `UsageError` if `cases` is a single-row view (`key=None`).

Attributes: `name`, `cases`, `steps` (a `dict[str, StepFn]` of the declared steps).

```python
tickets = view("support.open_tickets", key="case_id", row=Ticket)
wf = Workflow("order_exception", cases=tickets)
fraud_review = Workflow("fraud_review")
```

### `Workflow.run`

```python
def run(self, fn: Callable[[Ctx, Any], Any]) -> Callable[[Ctx, Any], Any]
```

Decorator. Declares the body, `async def body(ctx, input) -> output`. The annotation of `input` is the type the case input is validated into. With `cases=` and no annotation, the input is the view's row model. The return value is the case's result and must be JSON-able. Returns `fn` unchanged.

A workflow has exactly one body. `Endpoint` raises `UsageError` for none or more than one.

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ...
```

### `Workflow.step`

```python
def step(self, fn: Callable[..., Any]) -> StepFn[Any]
```

Decorator. Declares a step, `async def fn(ctx, *args) -> T`, which the body runs with `await ctx.step(fn, *args)`. A step is a sealed scope of the case: live while it runs and fixed once it returns. Its arguments and return value must be JSON-able, and its parameter annotations are the types its arguments are validated into. Returns a [`StepFn`](#stepfn).

Raises `UsageError` if a step of the same function name is already declared on the workflow.

```python
@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    return await ctx.tool(decide, decide_prompt(ev.intent, ev.tracking))
```

### `Workflow.revisit`

```python
def revisit(self, fn: Callable[[Ctx, Revisit], Any]) -> Callable[[Ctx, Revisit], Any]
```

Decorator. Declares the workflow's revisit handler. It receives the workflow's orphans whose action declares no `undo=`: admitted effects that no case owns, because an accepted run omitted them or a case was cancelled. The handler is a full body that runs as a case of the derived workflow `revisit:<name>`. It may read, call models and tools, ask people and declare effects. A compensating effect names its target with `ctx.act(..., compensates=e.effect_id)`. Returns `fn`.

Raises `UsageError` for a second handler on one workflow. Inside the handler, `ctx.act` raises `UsageError` for the effect ID of an orphan the handler was given.

```python
@shipping.revisit
async def recall(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        if e.action == ship.name:
            ctx.act(recall_shipment, Recall(order_id=e.args.order_id), compensates=e.effect_id)
```

See [Revisit handlers](../programming/revisit-handlers.md).

## `StepFn`

```python
class StepFn(Generic[R]):
    workflow: Workflow
    name: str
    def __call__(self, ctx: Ctx, *args: Any) -> Any
```

A step, as `@wf.step` returns it. Pass it to `ctx.step`. Calling it directly runs the function, which is how a unit test can exercise it with a `ctx` of its own. `name` is the function's name, and `workflow` the workflow it belongs to.

## `view` function

```python
def view(relation: str, *, key: str | None, row: type[T]) -> View[T]
```

Declares a relation that workflows read with `ctx.read`, `ctx.get` and `ctx.until`.

| Parameter | Meaning |
|---|---|
| `relation` | The relation's name in Materialize, optionally schema-qualified |
| `key` | The column a row is read by. `None` declares a relation of exactly one row |
| `row` | A pydantic model with at least one field. Its field names are the columns read. Do not include the key column |

Returns a [`View`](#view-class). Raises `UsageError` if `row` is not a pydantic model with at least one field.

Declare views once, at module level, and register them with `Endpoint(views=[...])`. Several views may read one relation with different models, but a relation has one key: an endpoint that sees two keys for one relation raises `UsageError`.

```python
orders = view("support.orders", key="order_id", row=Order)
policy = view("support.refund_policy", key=None, row=Policy)
```

## `View` class

```python
@dataclass(frozen=True)
class View(Generic[T]):
    relation: str
    key: str | None
    row: type[T]

    @property
    def columns(self) -> tuple[str, ...]
```

A declared view. `columns` is the field names of `row`. Construct views with [`view`](#view-function), which validates `row`.

## `action` decorator

```python
def action(
    name: str,
    *,
    key: Sequence[str],
    args: Any = None,
    settle: timedelta = timedelta(0),
    idempotency: Idempotent | NotIdempotent | None = None,
    retry: Retry | None = None,
    budget: Budget | None = None,
    permanent: tuple[type[BaseException], ...] = (),
    retryable: tuple[type[BaseException], ...] = (),
    on_conflict: Literal["hold", "first"] = "hold",
    undo: Action[Any, Any] | None = None,
    undo_args: Callable[[Any, Any], Any] | None = None,
    redo_after_undo: bool = True,
    changes: Sequence[Changes] = (),
) -> Callable[[Callable[[A, str], R | Awaitable[R]]], Action[A, R]]
```

Declares an action: a kind of external write that bodies declare effects of with `ctx.act`. The decorated body is `fn(args, idempotency_key)`, sync or async. It runs in the endpoint only after the gate sends an effect. `idempotency_key` equals the effect ID. Pass it to the target so the target can deduplicate repeats. The body's return value is recorded with the confirmed effect, and `await ctx.act(...)` returns it validated into the body's return annotation. It must be JSON-able.

| Parameter | Default | Meaning |
|---|---|---|
| `name` | required | A stable name, unique within the endpoint |
| `key` | required | The argument fields that name the business object. The gate locks on (action, business key). Every listed field must be present in the args |
| `args` | the annotation of the body's first parameter | The args type, a pydantic model or dataclass |
| `settle` | `timedelta(0)` | The settle window: how long an effect must stay declared before the gate sends it |
| `idempotency` | `NotIdempotent()` | The idempotency window. See [`Idempotent`](#idempotent) and [`NotIdempotent`](#notidempotent) |
| `retry` | `Retry()`, one attempt | Bounds the requests of one effect ID over its whole life. See [`Retry`](#retry) |
| `budget` | `None` | A rate and value limit shared by every effect of the action. See [`Budget`](#budget) |
| `permanent` | `()` | Exception types that mean "this request did not write, and retrying cannot fix it". The effect fails at once |
| `retryable` | `()` | Exception types that mean "no request was sent". Treated as a clean retryable refusal: the effect is retried, counts toward `max_attempts`, and fails when attempts run out |
| `on_conflict` | `"hold"` | When cases want different versions of one business key: `"hold"` waits for an operator to choose with `Client.resolve_conflict`. `"first"` sends the version whose settle window ended first, and the others are superseded |
| `undo` | `None` | The action that reverses a confirmed effect of this one. The endpoint must serve it too |
| `undo_args` | the effect's own args | `(args, result) -> undo args`, built from the effect's args and what its body returned. Needs `undo` |
| `redo_after_undo` | `True` | What a case gets when it declares an effect again after the engine undid it. `True`: the next issue, which runs again. `False`: the undone issue, so awaiting raises `EffectUndoneError`, an unawaited declaration sends nothing, and only `ctx.act(..., reissue=)` runs it again. A case that asked for the undo itself keeps the undone issue either way. See [An undone effect declared again](../concepts/effects.md#an-undone-effect-declared-again) |
| `changes` | `()` | The view fields this action's effects change, as [`Changes`](#changes). Metadata for a lint |

**How the body's outcome is classified:**

| The body | Answer |
|---|---|
| returns | `ok`: the effect is `confirmed` with the result |
| raises `RetryableError` or a type in `retryable` | `retryable` |
| raises `PermanentError` or a type in `permanent` | `permanent` |
| raises `OutcomeUnknownError` | `unknown` |
| raises any other exception | `unknown` |

An args value that cannot be decoded into the args type is `permanent`, because the body never ran. A result that has no JSON form is recorded as `null`, because the write happened. See [Classify failures](../programming/actions.md#classify-failures) for what the gate does with each answer.

**The `changes` lint:** a workflow body that reads one of the listed fields outside a step or iteration, in a run that declares an effect changing it for the same row, fails with `UsageError`.

**Raises** `UsageError` when `on_conflict` is not `"hold"` or `"first"`, when `undo_args` is given without `undo`, when `undo` is not an `Action`, when an entry of `changes` is not a `Changes`, or when a type is in both `permanent` and `retryable`, or a type in one is a subclass of a type in the other.

```python
@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        idempotency=Idempotent(ttl=timedelta(hours=24)), retry=Retry(max_attempts=5),
        permanent=(CardDeclined,), retryable=(ProviderBusy,), undo=reverse,
        undo_args=lambda r, receipt: Reversal(order_id=r.order_id, refund_id=receipt.refund_id),
        changes=[Changes(payments, "order_id", "refunded_cents")])
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    r = await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)
    return RefundReceipt(refund_id=r.id)
```

## `Action` class

```python
class Action(Generic[A, R]):
    name: str
    key: tuple[str, ...]
    settle: timedelta
    idempotency: Idempotent | NotIdempotent
    retry: Retry
    budget: Budget | None
    permanent: tuple[type[BaseException], ...]
    retryable: tuple[type[BaseException], ...]
    on_conflict: Literal["hold", "first"]
    undo: Action[Any, Any] | None
    undo_args: Callable[[A, R], Any] | None
    redo_after_undo: bool
    changes: tuple[Changes, ...]
    args_type: Any
    result_type: Any

    def __call__(self, args: A, idempotency_key: str) -> Any
    def with_body(self, fn: Callable[[A, str], Any]) -> Action[A, R]
    def hold_while(self, fn: Callable[[Ctx, A], bool | Awaitable[bool]]) -> Callable[..., Any]
```

An action, as `@action` returns it. `A` is the args type and `R` what the body returns.

- **`__call__(args, idempotency_key)`** runs the body directly, for tests.
- **`with_body(fn)`** returns a copy whose body is `fn`, keeping this action's args and result types. Use it to script an action in a test.
- **`args_type`**, **`result_type`**: the resolved args and return types.

### `Action.hold_while`

```python
def hold_while(self, fn: Callable[[Ctx, A], bool | Awaitable[bool]]) -> Callable[..., Any]
```

Decorator. Declares a circuit breaker for the action. While `fn(ctx, args)` returns `True` for an effect, the effect waits at the gate. `fn` may only read (`ctx.read`, `ctx.get`, `ctx.events`) and must return a `bool`. Anything else raises `UsageError`. It fails closed: an effect is held until the check has returned `False` on current data. The check runs as a case of the derived workflow `hold:<action>`, whose cases are effects and whose input is `{effect_id, args}`. Returns `fn`.

```python
@refund.hold_while
def provider_down(ctx: Ctx, args: Refund) -> bool:
    row = ctx.read(health, "payments", fields=("healthy",))
    return row is None or not row.healthy
```

## `tool` decorator

```python
def tool(name: str, *, version: str = "1", retry: Retry | None = None) -> Callable[[Callable[P, R | Awaitable[R]]], Tool[P, R]]
```

Declares a tool: an external read a body makes with `ctx.tool`. The body is sync or async. Its parameters and return annotation define the arguments and the result, which must be JSON-able. A tool may run more than once, so it must be safe to repeat.

| Parameter | Default | Meaning |
|---|---|---|
| `name` | required | A stable name, unique within the endpoint |
| `version` | `"1"` | Part of every call's identity. Bump it when the body's behavior changes, so answers recorded by the old version stop being reused |
| `retry` | `Retry()`, one attempt | Bounds the attempts of one call |

The body is retried on any exception except `PermanentError`, which records an error answer at once. A tool body that raises `OutcomeUnknownError` is retried like `RetryableError`. Bad arguments are an error answer without retry.

```python
@tool("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
async def track(tracking_no: str) -> Tracking:
    return Tracking(status=await carrier.status(tracking_no))
```

## `Tool` class

```python
class Tool(Generic[P, R]):
    name: str
    version: str
    retry: Retry
    param_types: list[Any]
    result_type: Any

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Any
    def with_body(self, fn: Callable[P, Any]) -> Tool[P, R]
```

A tool, as `@tool` returns it. Calling it runs the body directly, for tests. `with_body(fn)` returns a copy whose body is `fn`, keeping this tool's parameter and result types.

## `Retry`

```python
@dataclass(frozen=True, kw_only=True)
class Retry:
    max_attempts: int = 1
    backoff: timedelta = timedelta(0)
```

How an action effect or a tool call is retried.

- **`max_attempts`**: the most requests in all. `1` means no retry. For an action, it counts every request of one effect ID over the effect's whole life, across refusals, re-declarations and runtime restarts, and never restarts. A retryable refusal with no attempt left ends the effect `failed`. An `unknown` answer with no attempt left ends it `unknown`. A fresh budget needs a new effect ID, which a reissue provides.
- **`backoff`**: the wait before the second attempt, doubled before each later one.

An action reuses its idempotency key on every retry.

## `Idempotent`

```python
@dataclass(frozen=True, kw_only=True)
class Idempotent:
    ttl: timedelta
```

The action's target deduplicates requests by idempotency key, and replays the first result, for at least `ttl` plus one request timeout. This gives the action an **idempotency window** of `ttl`. An effect whose outcome is uncertain, after a lost response, a crash, an `unknown` answer or an unclassified exception, is sent again with the same idempotency key while the window is open, up to `max_attempts`. The window opens at the first request after the newest clean retryable refusal, and closes one request timeout before `ttl`. An effect still uncertain when the window closes ends `unknown`.

```python
idempotency=Idempotent(ttl=timedelta(hours=24))
```

## `NotIdempotent`

```python
@dataclass(frozen=True)
class NotIdempotent:
    pass
```

The action's target cannot deduplicate requests. The default. Its idempotency window is 0: an effect whose outcome is uncertain is never sent again, and ends `unknown` at once for an operator to decide. A clean retryable refusal is still retried, because it says no request wrote.

## `Budget`

```python
@dataclass(frozen=True, kw_only=True)
class Budget:
    rate: Rate | None = None
    value: Callable[[Any], float] | None = None
    value_limit: float | None = None
    window: timedelta = timedelta(days=1)
```

Limits on how fast an action's effects are sent, shared by every effect of the action across all cases and workflows. An effect over budget waits at the gate until older spend leaves the window. Nothing fails.

| Field | Meaning |
|---|---|
| `rate` | At most `rate.count` effects sent per sliding window `rate.per` |
| `value` | `args -> the effect's value`, for example `lambda r: r.amount_cents`. Must return a finite number |
| `value_limit` | The most total value sent per `window`. Needs `value` |
| `window` | The sliding window of `value_limit` |

Raises `UsageError` when exactly one of `value` and `value_limit` is given. `ctx.act` raises `UsageError` when `value` returns NaN or an infinity.

```python
budget=Budget(rate=Rate(100, per=timedelta(minutes=1)), value=lambda r: r.amount_cents, value_limit=5_000_000)
```

## `Rate`

```python
@dataclass(frozen=True)
class Rate:
    count: int
    per: timedelta
```

At most `count` effects per sliding window `per`, for `Budget(rate=...)`: `Rate(10, per=timedelta(seconds=1))`.

## `Changes`

```python
@dataclass(frozen=True)
class Changes:
    view: View[Any]
    key_arg: str
    field: str
```

What an action changes: the `field` of the row of `view` whose key is the action's argument `key_arg`. Declared with `@action(changes=[...])`. Raises `UsageError` if `field` is not a field of the view's row model.

```python
Changes(payments, "order_id", "refunded_cents")
```

## `Revisit`

```python
@dataclass(frozen=True)
class Revisit:
    effects: list[AdmittedEffect[Any]]
```

What a [revisit handler](#workflowrevisit) receives: the workflow's admitted effects that no case owns and whose action declares no `undo=`. An effect leaves the list once an effect that compensates it confirms.

## `AdmittedEffect`

```python
@dataclass(frozen=True)
class AdmittedEffect(Generic[A]):
    effect_id: str
    action: str
    args: A
    state: EffectState
```

One orphan, as a revisit handler sees it. `args` are decoded into the action's args type when the endpoint serves the action, and left as JSON otherwise.

## `EffectState`

```python
EffectState = Literal["admitted", "attempting", "confirmed"]
```

The state of an admitted effect in a `Revisit`: `"admitted"` before its request is sent, `"attempting"` while a request for it may be in flight, `"confirmed"` once the target wrote.
