# Errors

This page is the reference for every exception the SDK raises to your code and every exception your observable and action bodies raise to classify their own failures. All are importable from `mz_workflows` and `mz_workflows.sdk`.

## Hierarchy

```
Exception
└── MzWorkflowsError
    ├── UsageError
    ├── ObservableError
    │   └── ObservableTimeoutError              (also TimeoutError)
    ├── EffectError
    │   ├── EffectFailedError
    │   │   ├── EffectUndoneError
    │   │   ├── EffectAbandonedError
    │   │   └── BudgetExceededError
    │   ├── EffectUnknownError
    │   ├── EffectSupersededError
    │   └── EffectTimeoutError            (also TimeoutError)
    ├── ChildFailedError
    ├── ChildInputMismatchError
    ├── ChildTimeoutError                 (also TimeoutError)
    ├── StepInputChangedError
    ├── SignalTimeoutError                (also TimeoutError)
    ├── NoDecision
    ├── ApprovalClosedError
    ├── RetryableError
    ├── PermanentError
    └── OutcomeUnknownError
```

Exceptions the SDK raises to a body come from awaiting a `Pending`, or at once from a `ctx` method called wrongly. An exception a body does not catch fails its run, except [`NoDecision`](#nodecision), which ends it with what stood. A failed run is not final: the case runs again when anything that run read changes.

The SDK also ends rounds with internal exceptions derived from `BaseException`. They are not part of the API. Never catch `BaseException` in a body.

## `MzWorkflowsError`

```python
class MzWorkflowsError(Exception)
```

The base of every exception the SDK raises to user code. Catching it catches all of the below.

## `UsageError`

```python
class UsageError(MzWorkflowsError)
```

The SDK was used wrongly: an undeclared field, a view not registered on the endpoint, a `Pending` never awaited, a body that awaited something other than `ctx`, a naive datetime, an invalid declaration, `ctx.maintain` on an action without `undo=` or inside a step, `ctx.end` outside the body. Raised in a body, it fails the run. Raised by a declaration or by `Endpoint`, it fails at import or startup.

## `ObservableError`

```python
class ObservableError(MzWorkflowsError)
```

Raised by `await ctx.observe(...)` when the recorded answer is an error: the body raised `PermanentError`, failed on every retry, or returned something that does not validate into the observable's return annotation.

## `ObservableTimeoutError`

```python
class ObservableTimeoutError(ObservableError, TimeoutError)
```

Raised by `await ctx.observe(..., timeout=)` when the deadline passed before the observable answered. An answer arriving after the deadline is ignored.

## Effect errors

### `EffectError`

```python
class EffectError(MzWorkflowsError):
    effect_id: str
    state: str
    issue: int
    action: str | None
    key: str | None
```

Raised by awaiting an effect (`ctx.maintain`, `ctx.commit`) when it did not end `confirmed`, and carried by `EffectOutcome.error`. `effect_id` names the effect, `state` is the state it ended in, `issue` is its issue number, and `action` and `key` its action's name and business key. Catch it to handle every subclass.

### `EffectFailedError`

```python
class EffectFailedError(EffectError)
```

The effect failed: its body raised `PermanentError`, or ran out of retries. `state` is `"failed"`, and it did not write. Pass it as `ctx.maintain(..., reissue=e)` or `ctx.commit(..., reissue=e)` to declare the effect again under a new issue, with the same or other args under the same business key. A failed effect keeps its business key against other versions until it is reissued, unless an operator's conflict resolution chooses another version.

### `BudgetExceededError`

```python
class BudgetExceededError(EffectFailedError):
    budget: str | None
```

The gate refused the effect because admitting it would exceed a budget of its action declared with `on_exceed="fail"`. `budget` names that budget. Nothing was written, so `state` is `"failed"` and the effect keeps its business key like any failed effect. Pass the error as `ctx.maintain(..., reissue=e)` to try again under a new issue, for example once a read shows the budget has room. See [`Budget`](declarations.md#budget).

### `EffectUndoneError`

```python
class EffectUndoneError(EffectFailedError):
    result: object
```

The effect was confirmed, then the case undid it with `ctx.undo`. `state` is `"compensated"`, and `result` is what the action body returned the first time. Its ID never runs again: `ctx.maintain(..., reissue=e)` declares it anew.

An effect the engine undid because a run stopped declaring it raises nothing: a run that declares it again declares its next issue, so it happens again, and the await follows that issue.

### `EffectAbandonedError`

```python
class EffectAbandonedError(EffectFailedError):
    decided_by: str | None
```

An operator decided to give up an `unknown` effect (`Client.decide(effect_id, "abandon", ...)`), and the body awaited it with `on_unknown="wait"`. `state` is `"unknown"`: the effect may still have written, keeps its business key and is never undone. `decided_by` names the operator. An `except EffectFailedError` that handles a refusal handles it too. It cannot be passed as `reissue=`. See [Unknown effects](../operations/unknown-effects.md).

### `EffectUnknownError`

```python
class EffectUnknownError(EffectError)
```

The effect's outcome cannot be known, and the body awaited it with `on_unknown="raise"`. `state` is `"unknown"`. The effect may have written, keeps its business key, and still awaits an operator's decision. It cannot be passed as `reissue=`.

### `EffectSupersededError`

```python
class EffectSupersededError(EffectError)
```

Another version of the effect, with equal key fields and different args, holds its key, so this one never runs. `state` is `"superseded"`.

### `EffectTimeoutError`

```python
class EffectTimeoutError(EffectError, TimeoutError)
```

Raised by awaiting an effect declared with `timeout=` when the deadline passed before the effect settled. `state` is `"timed_out"`. The effect itself keeps going.

## Child and step errors

### `ChildFailedError`

```python
class ChildFailedError(MzWorkflowsError):
    workflow: str
    case_id: str
    error: str | None
```

Raised by `await ctx.child(...)` when the child's latest run failed. `error` is that run's error. The parent runs again when the child does.

### `ChildInputMismatchError`

```python
class ChildInputMismatchError(MzWorkflowsError):
    workflow: str
    case_id: str
    expected: object
    got: object
```

Raised by `await ctx.child(...)` when the child ran on an input other than the one this parent passes. `expected` is this parent's input, `got` the child's. Pass equal input, or key the child by what makes its input differ.

### `ChildTimeoutError`

```python
class ChildTimeoutError(MzWorkflowsError, TimeoutError):
    workflow: str
    case_id: str
```

Raised by `await ctx.child(..., timeout=)` when the deadline passed before the child ended or failed. The child keeps running while the parent declares it. Also raised by `await ctx.step(..., timeout=)` when the step waited past its deadline: `case_id` is then `<case>/<scope>`.

### `StepInputChangedError`

```python
class StepInputChangedError(MzWorkflowsError):
    what: str
    expected: object
    got: object
```

A keyed step or a loop was reached again with other input. Raised by `await ctx.step(fn, ..., key=k)` when the step keyed `k` already ran on other args, and by `ctx.each` or `ctx.loop` when the body's input, `init` or an item before a sealed iteration changed. `expected` is what this run passes, `got` what the recorded one ran on. Use a new key to ask again, or no key to make the input part of the identity.

### `SignalTimeoutError`

```python
class SignalTimeoutError(MzWorkflowsError, TimeoutError):
    name: str
```

Raised by `await ctx.signal(name, timeout=)` when the deadline passed before the first event of that name arrived. An event arriving after the deadline is ignored.

## `NoDecision`

Raise it from a workflow body, or from a step or an iteration, when the code cannot decide this time. Left uncaught, the run decides nothing: it ends done, with every standing effect declared again and the output that stood, as `return ctx.keep().output` would have it. It is an ordinary exception and may be caught. In a check or an undo it fails the run.

`mz_workflows.agents.AgentTurnLimitError` is a `NoDecision`: `run_agent` raises it when a model reaches `max_turns`.

## `ApprovalClosedError`

```python
class ApprovalClosedError(MzWorkflowsError):
    fingerprint: str
```

Raised by `Client.respond` (and the simulations' `respond`) for a request that is no longer asked: its material changed, its case moved on or ended, or its timeout passed. Nothing is recorded. List the requests still open with `Client.approvals` and answer the current one.

## Errors an action or observable body raises

Raise these from your own action and observable bodies to tell the engine what happened. See [Classify failures](../programming/actions.md#classify-failures).

### `RetryableError`

```python
class RetryableError(MzWorkflowsError)
```

This request did not write, and trying again may work. For an action, a clean `retryable` refusal: the effect is retried with the same idempotency key, counts toward `max_attempts`, and ends `failed` when attempts run out. For an observable, the call is retried up to its `max_attempts`.

### `PermanentError`

```python
class PermanentError(MzWorkflowsError)
```

This request did not write, and retrying cannot fix it. For an action, the effect becomes `failed` at once. For an observable, the call's answer becomes an error, and the body's await raises `ObservableError`. Types listed in `@action(permanent=...)` are treated the same way. Raise it for a failure in your own code before the first request.

### `OutcomeUnknownError`

```python
class OutcomeUnknownError(MzWorkflowsError)
```

This request may or may not have written, for example on a timeout waiting for the target. For an action, the answer `unknown`: an `Idempotent` action is sent again with the same idempotency key inside its idempotency window, up to `max_attempts`, then ends `unknown`. A `NotIdempotent` action ends `unknown` at once. Either way an `unknown` effect goes to an operator. Any other exception an action body raises, one that is not `RetryableError`, `PermanentError` or a type in `permanent=`, is treated like `RetryableError` for an `Idempotent` action and like this one otherwise. For an observable, it is retried like `RetryableError`.
