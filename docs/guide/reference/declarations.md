# Declarations

This page is the reference for everything you declare at module level: workflows, steps, views, actions, observables and their policies. Declaring runs no workflow code. An [`Endpoint`](endpoint.md) collects the declarations into the manifest the engine is deployed from.

For how-tos, see [Workflows and cases](../programming/workflows-and-cases.md), [Reading data](../programming/reading-data.md), [Declaring effects](../programming/actions.md) and [Observables](../programming/observables.md).

## `Workflow`

```python
class Workflow:
    def __init__(
        self,
        name: str,
        *,
        cases: View[Any] | None = None,
        grace: timedelta | None = None,
        children: Sequence[str | Workflow] | None = None,
    ) -> None
```

A named workflow: one body, run for each of its cases.

Cases come from a relation (`cases=`, a view keyed by the row key: one case for each stay of a row in it), from code (`Client.start`), or from a parent (`ctx.child`). The body re-runs from the top whenever something it read changes, and what it returns is the case's current outcome. A case ends when its row leaves the view (after `grace`), when `Client.stop` is called, or when the body returns `ctx.end(value)`. A row that comes back within `grace` resumes the same case, and one that comes back later starts a new case.

| Parameter | Meaning |
|---|---|
| `name` | A stable name, unique within the endpoint. It appears in every key of the workflow's cases |
| `cases` | A [view](#view-function) keyed by the row key column. Each stay of a row is a case, and the row is its input. Without it, cases come from `Client.start` or from a parent's `ctx.child`, and live until `ctx.end` or `Client.stop` |
| `grace` | How long a row may be gone from `cases` before its case ends. A row back within it resumes the same case, and nothing is undone. Required with `cases`, and `timedelta(0)` ends the case at once. Needs `cases` |
| `children` | The workflows this one may start with `ctx.child`, as names or `Workflow` objects. `None`, the default, allows every other workflow the endpoint serves. `()` allows none |

Raises `UsageError` if `cases` is given without `grace`, if `grace` is given without `cases`, or if `grace` is negative.

Attributes: `name`, `cases`, `grace`, `steps` (a `dict[str, StepFn]` of the declared steps).

```python
tickets = view("support.open_tickets", key="case_id", row=Ticket)
low_stock = view("inventory.low_stock", key="sku", row=StockLevel)
wf = Workflow("order_exception", cases=tickets, grace=timedelta(0))
stock = Workflow("low_stock", cases=low_stock, grace=timedelta(minutes=5))
fraud_review = Workflow("fraud_review")
```

### `Workflow.run`

```python
def run(self, fn: Callable[[Ctx, Any], Any]) -> Callable[[Ctx, Any], Any]
```

Decorator. Declares the body, `async def body(ctx, input) -> output`. The annotation of `input` is the type the case input is validated into. With `cases=` and no annotation, the input is the view's row model. Its return value is the case's current outcome, and `ctx.end(value)` ends the case with `value` as its result. Both must be JSON-able. Returns `fn` unchanged.

A workflow has exactly one body. `Endpoint` raises `UsageError` for none or more than one.

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ...
    return ctx.end(remedy)
```

### `Workflow.step`

```python
def step(self, fn: Callable[..., Any]) -> StepFn[Any]
```

Decorator. Declares a step, `async def fn(ctx, *args) -> T`, which the body runs with `await ctx.step(fn, *args)`. A step is a sealed scope of the case: live while it runs, re-running when what it read changes, and fixed once it returns. A step decides once: it may `ctx.commit`, and `ctx.maintain` raises `UsageError` in it. Its arguments and return value must be JSON-able, and its parameter annotations are the types its arguments are validated into. Returns a [`StepFn`](#stepfn).

Raises `UsageError` if a step of the same function name is already declared on the workflow.

```python
@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    return await ctx.observe(decide, decide_prompt(ev.intent, ev.tracking))
```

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
def view(relation: str, *, key: str, row: type[T], description: str | None = None, key_type: Any = str) -> View[T]
```

Declares a relation that workflows read with `ctx.rows` and `rows.until`.

| Parameter | Meaning |
|---|---|
| `relation` | The relation's name in Materialize, optionally schema-qualified |
| `key` | The column a row is read by. Every view has one: a table of one row, such as a policy, still needs a key column such as `policy_id` |
| `row` | A pydantic model with at least one field. Its field names are the columns read. Do not include the key column |
| `description` | What a row is, for a model offered the view with `mz_workflows.agents.Read` |
| `key_type` | The type of the key, which is not in the row model. A model that supplies the key through `Read` is given this type |

Returns a [`View`](#view-class). Raises `UsageError` if `key` is not a column name or `row` is not a pydantic model with at least one field.

Declare views once, at module level, and register them with `Endpoint(views=[...])`. Several views may read one relation with different models, but a relation has one key: an endpoint that sees two keys for one relation raises `UsageError`.

```python
orders = view("support.orders", key="order_id", row=Order)
policy = view("support.refund_policy", key="policy_id", row=Policy)
```

## `View` class

```python
@dataclass(frozen=True)
class View(Generic[T]):
    relation: str
    key: str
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
    budget: Budget | Sequence[Budget] | None = None,
    permanent: tuple[type[BaseException], ...] = (),
    retryable: tuple[type[BaseException], ...] = (),
    on_conflict: Literal["hold", "first"] = "hold",
    undo: Action[Any, Any] | None = None,
    undo_args: Callable[[Any, Any], Any] | None = None,
    update: Action[Any, Any] | None = None,
    changes: Sequence[Changes] = (),
) -> Callable[[Callable[[A, str], R | Awaitable[R]]], Action[A, R]]
```

Declares an action: a side effect a body asks for with `ctx.maintain` or `ctx.commit`. The decorated body is `fn(args, idempotency_key)`, sync or async. It runs in the endpoint once the gate admits an effect. `idempotency_key` equals the effect ID. Pass it to the target so the target can deduplicate repeats. The body's return value is recorded with the confirmed effect, and awaiting the effect returns it validated into the body's return annotation. It must be JSON-able.

| Parameter | Default | Meaning |
|---|---|---|
| `name` | required | A stable name, unique within the endpoint |
| `key` | required | The argument fields that name the business object. The gate locks on (action, business key). Every listed field must be present in the args |
| `args` | the annotation of the body's first parameter | The args type, a pydantic model or dataclass |
| `settle` | `timedelta(0)` | The settle window: how long an effect must stay declared before the gate sends it |
| `idempotency` | `NotIdempotent()` | The idempotency window. See [`Idempotent`](#idempotent) and [`NotIdempotent`](#notidempotent) |
| `retry` | `Retry()`, one attempt | Bounds the requests of one effect ID over its whole life. See [`Retry`](#retry) |
| `budget` | `None` | A budget, or a list of them, limiting how often effects are sent and how much they spend, across cases. See [`Budget`](#budget) |
| `permanent` | `()` | Exception types that mean "this request did not write, and retrying cannot fix it". The effect fails at once |
| `retryable` | `()` | Exception types that mean "this request did not write, and trying again may work", like `RetryableError`. List a transport error only when the target cannot have received the request. No type may equal or subclass one in `permanent`: `@action` raises `UsageError` |
| `on_conflict` | `"hold"` | When cases want different versions of one business key: `"hold"` waits for an operator to choose with `Client.resolve_conflict`. `"first"` sends the version whose settle window ended first, and the others are superseded |
| `undo` | `None` | The action that reverses a confirmed effect of this one. The endpoint must serve it too. `ctx.maintain` needs it. The engine declares it for a maintained effect the case stops declaring, or whose case ends because its row left or it was stopped, and `ctx.undo()` declares it too |
| `undo_args` | the effect's own args | `(args, result) -> undo args`, built from the effect's args and what its body returned. Needs `undo` |
| `update` | `None` | The action that changes a maintained effect to new args in place, called with the new args when a case maintains the same business key with other args. Without it, the old args are undone and the new ones done. Needs `undo`. The endpoint must serve it too |
| `changes` | `()` | The view fields this action's effects change, as [`Changes`](#changes). Metadata for a lint |

**How the body's outcome is classified:**

| The body | Answer |
|---|---|
| returns | `ok`: the effect is `confirmed` with the result |
| raises `RetryableError` | `retryable` |
| raises `PermanentError` or a type in `permanent` | `permanent` |
| raises `OutcomeUnknownError` | `unknown` |
| raises a type in `retryable` | `retryable` |
| raises any other exception | `unknown`, for every idempotency class: the body may have written before it raised |

An args value that cannot be decoded into the args type is `permanent`, because the body never ran. A result that has no JSON form is recorded as `null`, because the write happened. See [Classify failures](../programming/actions.md#classify-failures) for what the gate does with each answer.

**The `changes` lint:** a workflow body that reads one of the listed fields outside a step or iteration, in a run that declares an effect changing it for the same row, fails with `UsageError`.

**Raises** `UsageError` when `on_conflict` is not `"hold"` or `"first"`, when `undo_args` is given without `undo`, when `undo` or `update` is not an `Action`, when `update` is given without `undo`, or when an entry of `changes` is not a `Changes`.

```python
@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        idempotency=Idempotent(ttl=timedelta(hours=24)), retry=Retry(max_attempts=5),
        permanent=(CardDeclined,), undo=reverse,
        undo_args=lambda r, receipt: Reversal(order_id=r.order_id, refund_id=receipt.refund_id),
        changes=[Changes(payments, "order_id", "refunded_cents")])
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    r = await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)
    return RefundReceipt(refund_id=r.id)
```

An action whose maintained effects are edited in place declares `update=`:

```python
@action("access.change_plan", key=("user_id",))
async def change_plan(args: Grant, idempotency_key: str) -> None: ...

@action("access.revoke", key=("user_id",))
async def revoke(args: Grant, idempotency_key: str) -> None: ...

@action("access.grant", key=("user_id",), undo=revoke, update=change_plan)
async def grant_access(args: Grant, idempotency_key: str) -> None: ...
```

## `Action` class

```python
class Action(Generic[A, R]):
    name: str
    key: tuple[str, ...]
    settle: timedelta
    idempotency: Idempotent | NotIdempotent
    retry: Retry
    budgets: tuple[tuple[str, Budget], ...]  # (name, budget) for each budget
    permanent: tuple[type[BaseException], ...]
    retryable: tuple[type[BaseException], ...]
    on_conflict: Literal["hold", "first"]
    undo: Action[Any, Any] | None
    undo_args: Callable[[A, R], Any] | None
    update: Action[Any, Any] | None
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

Decorator. Declares a circuit breaker for the action. While `fn(ctx, args)` returns `True` for an effect, the effect waits at the gate. `fn` may only read (`ctx.rows`, `ctx.events`) and must return a `bool`. Anything else raises `UsageError`. It fails closed: an effect is held until the check has returned `False` on current data. The check runs as a case of the derived workflow `hold:<action>`, whose cases are effects and whose input is `{effect_id, args}`. Returns `fn`.

```python
@refund.hold_while
def provider_down(ctx: Ctx, args: Refund) -> bool:
    row = ctx.rows(health, fields=("healthy",)).get("payments")
    return row is None or not row.healthy
```

## `observable` decorator

```python
def observable(name: str, *, version: str = "1", retry: Retry | None = None) -> Callable[[Callable[P, R | Awaitable[R]]], Observable[P, R]]
```

Declares an observable: an external read a body makes with `ctx.observe`. The body is sync or async. Its parameters and return annotation define the arguments and the result, which must be JSON-able. An observable may run more than once, so it must be safe to repeat.

| Parameter | Default | Meaning |
|---|---|---|
| `name` | required | A stable name, unique within the endpoint |
| `version` | `"1"` | Part of every call's identity. Bump it when the body's behavior changes, so answers recorded by the old version stop being reused |
| `retry` | `Retry()`, one attempt | Bounds the attempts of one call |

The body is retried on any exception except `PermanentError`, which records an error answer at once. An observable body that raises `OutcomeUnknownError` is retried like `RetryableError`. Bad arguments are an error answer without retry.

```python
@observable("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
async def track(tracking_no: str) -> Tracking:
    return Tracking(status=await carrier.status(tracking_no))
```

## `Observable` class

```python
class Observable(Generic[P, R]):
    name: str
    version: str
    retry: Retry
    param_types: list[Any]
    result_type: Any

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Any
    def with_body(self, fn: Callable[P, Any]) -> Observable[P, R]
```

An observable, as `@observable` returns it. Calling it runs the body directly, for tests. `with_body(fn)` returns a copy whose body is `fn`, keeping this observable's parameter and result types.

## `Retry`

```python
@dataclass(frozen=True, kw_only=True)
class Retry:
    max_attempts: int = 1
    backoff: timedelta = timedelta(0)
```

How an action effect or an observation is retried.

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
    per: Sequence[str] = ()
    on_exceed: Literal["wait", "fail"] = "wait"
    count_undone: bool = False
    name: str | None = None
```

A limit on how often an action's effects are sent and how much they spend. By default one budget covers every effect of the action, across all cases and workflows. With `per=`, each value of some argument fields gets a budget of its own.

| Field | Meaning |
|---|---|
| `rate` | At most `rate.count` effects sent per sliding window `rate.per`, per partition |
| `value` | `args -> the effect's value`, for example `lambda r: r.amount_cents`. Must return a finite number |
| `value_limit` | The most total value sent per `window`, per partition. Needs `value` |
| `window` | The sliding window of `value_limit` |
| `per` | Argument fields that partition the budget: `per=("customer_id",)` gives each customer its own limits. Default: none, one partition for the whole action |
| `on_exceed` | `"wait"`: an effect over the budget waits at the gate until older spend leaves the window. `"fail"`: the gate refuses it at once. It ends `failed` with nothing written, and awaiting it raises [`BudgetExceededError`](errors.md) |
| `count_undone` | Whether an effect whose undo confirmed still counts. Default `False`: a reversed refund gives its spend back |
| `name` | Names the budget in errors and in the `budget_usage` view. Default `"budget"`, or `"budget1"`, `"budget2"`, ... when an action declares several |

An action may declare several budgets, as a list: an effect is sent only when every one of them has room, and it is refused when it is over any budget declared with `on_exceed="fail"`.

```python
@action("payments.refund", key=("order_id",), undo=reverse,
        budget=[Budget(value=lambda r: r.amount_cents, value_limit=5_000_000, name="daily"),
                Budget(per=("customer_id",), rate=Rate(3, per=timedelta(days=30)),
                       on_exceed="fail", name="per_customer")])
```

What counts: an effect spends from the moment the gate admits it, for each window. An effect that ends `failed` stops counting, because it wrote nothing. An effect whose undo confirmed (it is `compensated`) stops counting unless `count_undone=True`.

Who goes first: when several effects compete for the room left in one partition, the gate admits them in the order their settle windows ended, then by effect ID. A refused effect does not hold room for the effects behind it.

Raises `UsageError` when exactly one of `value` and `value_limit` is given, when neither `rate` nor `value` is given, for an `on_exceed` other than `"wait"` or `"fail"`, for a string `per`, and for two budgets of one action with the same name. A `per` field that is not an argument field fails when the endpoint builds its manifest. `ctx.maintain` and `ctx.commit` raise `UsageError` when `value` returns NaN or an infinity.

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
