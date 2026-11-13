# Errors

This page is the reference for every exception the SDK raises to your code and every exception your tool and action bodies raise to classify their own failures. All are importable from `mz_agents` and `mz_agents.sdk`.

## Hierarchy

```
Exception
└── MzAgentsError
    ├── UsageError
    ├── ModelError
    ├── ToolError
    │   └── ToolTimeoutError              (also TimeoutError)
    ├── EffectError
    │   ├── EffectFailedError
    │   │   ├── EffectUndoneError
    │   │   └── EffectAbandonedError
    │   ├── EffectUnknownError
    │   ├── EffectSupersededError
    │   └── EffectTimeoutError            (also TimeoutError)
    ├── ChildFailedError
    ├── ChildInputMismatchError
    ├── ChildTimeoutError                 (also TimeoutError)
    ├── StepInputChangedError
    ├── SignalTimeoutError                (also TimeoutError)
    ├── RetryableError
    ├── PermanentError
    └── OutcomeUnknownError
```

Exceptions the SDK raises to a body come from awaiting a `Pending`, or at once from a `ctx` method called wrongly. An exception a body does not catch fails its run. A failed run is not final: the case runs again when anything that run read changes.

The SDK also ends rounds with internal exceptions derived from `BaseException`. They are not part of the API. Never catch `BaseException` in a body.

## `MzAgentsError`

```python
class MzAgentsError(Exception)
```

The base of every exception the SDK raises to user code. Catching it catches all of the below.

## `UsageError`

```python
class UsageError(MzAgentsError)
```

The SDK was used wrongly: an undeclared field, a view not registered on the endpoint, a `Pending` never awaited, a body that awaited something other than `ctx`, a naive datetime, an invalid declaration, a reissue of an effect that may not be reissued. Raised in a body, it fails the run. Raised by a declaration or by `Endpoint`, it fails at import or startup.

## `ModelError`

```python
class ModelError(MzAgentsError)
```

Raised by `await ctx.model(...)` when the recorded answer is an error, for example one that did not match the output schema.

## `ToolError`

```python
class ToolError(MzAgentsError)
```

Raised by `await ctx.tool(...)` when the recorded answer is an error: the body raised `PermanentError`, or failed on every retry.

## `ToolTimeoutError`

```python
class ToolTimeoutError(ToolError, TimeoutError)
```

Raised by `await ctx.tool(..., timeout=)` when the deadline passed before the tool answered. An answer arriving after the deadline is ignored.

## Effect errors

### `EffectError`

```python
class EffectError(MzAgentsError):
    effect_id: str
    state: str
    issue: int
```

Raised by `await ctx.act(...)` when the effect did not end `confirmed`. `effect_id` names the effect, `state` is the state it ended in, and `issue` is its issue number. Catch it to handle every subclass.

### `EffectFailedError`

```python
class EffectFailedError(EffectError)
```

The effect failed: the target refused, and no request for the effect wrote. `state` is `"failed"`. Pass the error as `ctx.act(..., reissue=e)` to declare the effect again under its next issue. `reissue=` accepts the errors of `failed` and `compensated` effects only. It raises `UsageError` for the two errors that name an `unknown` effect: `EffectAbandonedError`, which is an `EffectFailedError` by type, and `EffectUnknownError`. A failed effect keeps its business key against other versions until it is reissued, unless an operator's conflict resolution chooses another version.

### `EffectUndoneError`

```python
class EffectUndoneError(EffectFailedError):
    result: object
```

The effect was confirmed, then an effect that compensates it confirmed. `state` is `"compensated"`, and `result` is what the action body returned the first time. Passing it as `reissue=` declares the effect anew.

A body sees it only where the case keeps the undone issue: the case declared the undo itself, with `ctx.undo()` or `ctx.act(..., compensates=)`, or the action has `redo_after_undo=False`. A case whose effect the engine undid after a withdrawal declares the next issue instead, and its await follows that issue. See [An undone effect declared again](../concepts/effects.md#an-undone-effect-declared-again).

### `EffectAbandonedError`

```python
class EffectAbandonedError(EffectFailedError):
    decided_by: str
    note: str | None
```

The effect was `unknown`, and an operator decided `abandon`. `state` is `"unknown"`: the effect may have written, it keeps its business key, and it is never undone. `decided_by` and `note` are from the operator's decision. Raised by `await ctx.act(...)` in the default `on_unknown="wait"` mode. Because it is an `EffectFailedError`, a body's failure path handles it. It cannot be passed as `reissue=`: `ctx.act` raises `UsageError`.

### `EffectUnknownError`

```python
class EffectUnknownError(EffectError)
```

The effect's outcome cannot be known. `state` is `"unknown"`. Raised only by `await ctx.act(..., on_unknown="raise")`. The effect still awaits an operator's decision, and a later `ctx.act` of the same effect in `"wait"` mode waits for it. It cannot be passed as `reissue=`: `ctx.act` raises `UsageError`.

### `EffectSupersededError`

```python
class EffectSupersededError(EffectError)
```

The effect is idle, and another version of its business key, with equal key fields and different arguments, holds the key in a final state. This effect never runs.

### `EffectTimeoutError`

```python
class EffectTimeoutError(EffectError, TimeoutError)
```

Raised by `await ctx.act(..., timeout=)` when the deadline passed before the effect had a final outcome for the body. `state` is `"timed_out"`. The effect itself keeps going.

## Child and step errors

### `ChildFailedError`

```python
class ChildFailedError(MzAgentsError):
    workflow: str
    case_id: str
    error: str | None
```

Raised by `await ctx.child(...)` when the child's latest run failed. `error` is that run's error. The parent runs again when the child does.

### `ChildInputMismatchError`

```python
class ChildInputMismatchError(MzAgentsError):
    workflow: str
    case_id: str
    expected: object
    got: object
```

Raised by `await ctx.child(...)` when the child ran on an input other than the one this parent passes. `expected` is this parent's input, `got` the child's. Pass equal input, or key the child by what makes its input differ.

### `ChildTimeoutError`

```python
class ChildTimeoutError(MzAgentsError, TimeoutError):
    workflow: str
    case_id: str
```

Raised by `await ctx.child(..., timeout=)` when the deadline passed before the child finished or failed. The child keeps running while the parent declares it. Also raised by `await ctx.step(..., timeout=)` when the step waited past its deadline: `case_id` is then `<case>/<scope>`.

### `StepInputChangedError`

```python
class StepInputChangedError(MzAgentsError):
    what: str
    expected: object
    got: object
```

A keyed scope or call was reached again with other input. Raised by `await ctx.step(fn, ..., key=k)` when the step keyed `k` already ran on other args, by `await ctx.model(..., key=k)` when the call keyed `k` was asked with another request, and by `ctx.each` or `ctx.loop` when the body's input, `init` or an item before a sealed iteration changed. `expected` is what this run passes, `got` what the recorded one ran on. Use a new key to ask again, or no key to make the input part of the identity.

### `SignalTimeoutError`

```python
class SignalTimeoutError(MzAgentsError, TimeoutError):
    name: str
```

Raised by `await ctx.signal(name, timeout=)` when the deadline passed before the first event of that name arrived. An event arriving after the deadline is ignored.

## Errors an action or tool body raises

Raise these from your own action and tool bodies to tell the engine what happened. See [Classify failures](../programming/actions.md#classify-failures).

### `RetryableError`

```python
class RetryableError(MzAgentsError)
```

This request did not write, and trying again may work. For an action, a clean `retryable` refusal: the effect is retried with the same idempotency key, counts toward `max_attempts`, and ends `failed` when attempts run out. For a tool, the call is retried up to its `max_attempts`. Types listed in `@action(retryable=...)` are treated the same way.

### `PermanentError`

```python
class PermanentError(MzAgentsError)
```

This request did not write, and retrying cannot fix it. For an action, the effect becomes `failed` at once. For a tool, the call's answer becomes an error, and the body's await raises `ToolError`. Types listed in `@action(permanent=...)` are treated the same way. Raise it for a failure in your own code before the first request.

### `OutcomeUnknownError`

```python
class OutcomeUnknownError(MzAgentsError)
```

This request may or may not have written, for example on a timeout waiting for the target. For an action, the answer `unknown`: an `Idempotent` action is sent again with the same idempotency key inside its idempotency window, up to `max_attempts`, then ends `unknown`. A `NotIdempotent` action ends `unknown` at once. Either way an `unknown` effect goes to an operator. Any exception an action body raises that is not `RetryableError`, `PermanentError`, or a type in `permanent=` or `retryable=` is treated exactly like this one. For a tool, it is retried like `RetryableError`.
