"""The errors the SDK and your code raise.

Every exception workflow code can see derives from `MzWorkflowsError`:

- `UsageError`: the SDK was used wrongly (an undeclared column, a set in a value).
- `ObservableError`: an observation's recorded answer is an error.
- `EffectError` and its subclasses: awaiting an effect did not end in
  `confirmed`, or an operator abandoned it.
- `ChildFailedError`, `ChildInputMismatchError`, `ChildTimeoutError`: `await
  ctx.child(...)` did not return the child's output, or `await ctx.step(...,
  timeout=)` waited past its deadline.
- `SignalTimeoutError`, `ObservableTimeoutError`: a wait's `timeout=` passed first.
- `StepInputChangedError`: a keyed step or loop was reached again with other
  input.
- `RetryableError`, `PermanentError`, `OutcomeUnknownError`: raised *by* observable
  and action bodies to classify their own failures.

`Interrupt` and its subclasses are how a round ends early. They derive from
BaseException, so `except Exception` in workflow code cannot swallow them.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any


class MzWorkflowsError(Exception):
    """Base of every exception the SDK raises to user code."""


class UsageError(MzWorkflowsError):
    """Workflow code used the SDK wrongly, for example reading an undeclared column.
    Raised in a step, it fails the run like any other uncaught exception."""


class ObservableError(MzWorkflowsError):
    """Raised by `await ctx.observe(...)` when the recorded answer is an error: the
    body raised PermanentError, or failed on every retry."""


class ObservableTimeoutError(ObservableError, TimeoutError):
    """`await ctx.observe(..., timeout=)` passed its deadline before the observable
    answered. An answer arriving after the deadline is ignored."""


class EffectError(MzWorkflowsError):
    """Raised by awaiting an effect (`ctx.maintain`, `ctx.commit`) when it did not end confirmed.
    `state` is the state it ended in, `effect_id` names it and `issue` is its
    issue. `action` and `key` are its action's name and business key, None when
    not known. Catch this to handle every subclass."""

    def __init__(
        self,
        effect_id: str,
        state: str,
        message: str | None = None,
        *,
        issue: int = 0,
        action: str | None = None,
        key: str | None = None,
    ) -> None:
        super().__init__(message or f"effect {effect_id} is {state}")
        self.effect_id = effect_id
        self.state = state
        self.issue = issue
        self.action = action
        self.key = key


class EffectFailedError(EffectError):
    """The effect failed: its body raised PermanentError, or ran out of retries.
    It did not write. Pass it as `ctx.maintain(..., reissue=e)` or
    `ctx.commit(..., reissue=e)` to declare the effect again under a new issue,
    with the same or other args under the same business key."""


class EffectUndoneError(EffectFailedError):
    """The effect was confirmed, then the case undid it with `ctx.undo`.
    `result` is what the action body returned the first time. Its ID never runs
    again: `ctx.maintain(..., reissue=e)` declares it anew."""

    def __init__(
        self, effect_id: str, state: str, message: str | None = None, *, result: object = None, **kw: Any
    ) -> None:
        super().__init__(effect_id, state, message, **kw)
        self.result = result


class BudgetExceededError(EffectFailedError):
    """The gate refused the effect because admitting it would exceed a budget of
    its action declared with `on_exceed="fail"`. Nothing was written. `budget`
    names the budget. Pass it as `ctx.maintain(..., reissue=e)` to try again under a
    new issue, for example once a read shows the budget has room."""

    def __init__(
        self, effect_id: str, state: str, message: str | None = None, *, budget: str | None = None, **kw: Any
    ) -> None:
        super().__init__(effect_id, state, message, **kw)
        self.budget = budget


class EffectAbandonedError(EffectFailedError):
    """An operator decided to give up an `unknown` effect (`Client.decide(..., "abandon")`). It may
    still have written: it stays `unknown`, keeps its business key and is never undone.
    `decided_by` names the operator. It cannot be passed as `reissue=`."""

    def __init__(
        self, effect_id: str, state: str, message: str | None = None, *, decided_by: str | None = None, **kw: Any
    ) -> None:
        super().__init__(effect_id, state, message, **kw)
        self.decided_by = decided_by


class EffectUnknownError(EffectError):
    """The effect's outcome cannot be known, so an operator must decide it. Raised by awaiting an
    `unknown` effect declared with `on_unknown="raise"`. It cannot be passed as `reissue=`."""


class EffectSupersededError(EffectError):
    """Another version of the effect, with equal key fields and different args,
    holds its key, so this one never runs."""


class EffectTimeoutError(EffectError, TimeoutError):
    """Awaiting an effect declared with `timeout=` passed its deadline before the effect settled."""


class ChildFailedError(MzWorkflowsError):
    """Raised by `await ctx.child(...)` when the child case's latest run failed.
    `error` is that run's error. The parent re-runs when the child does."""

    def __init__(self, workflow: str, case_id: str, error: str | None) -> None:
        super().__init__(f"child {workflow}/{case_id} failed: {error}")
        self.workflow, self.case_id, self.error = workflow, case_id, error


class ChildInputMismatchError(MzWorkflowsError):
    """Raised by `await ctx.child(...)` when the child case ran on an input other
    than the one this parent passes: `expected` is this parent's, `got` the
    child's. A sealed child never runs again, so pass equal input, or key the
    child by what makes its input differ."""

    def __init__(self, workflow: str, case_id: str, expected: object, got: object) -> None:
        super().__init__(f"child {workflow}/{case_id} ran on input {got!r}, not {expected!r}")
        self.workflow, self.case_id, self.expected, self.got = workflow, case_id, expected, got


class ChildTimeoutError(MzWorkflowsError, TimeoutError):
    """`await ctx.child(..., timeout=)` passed its deadline before the child
    sealed or failed, and the child keeps running while the parent declares it.
    Or `await ctx.step(..., timeout=)` waited past its deadline: `case_id` is
    then `<case>/<scope>`."""

    def __init__(self, workflow: str, case_id: str, timeout: object) -> None:
        super().__init__(f"child {workflow}/{case_id} did not finish in {timeout}")
        self.workflow, self.case_id = workflow, case_id


class StepInputChangedError(MzWorkflowsError):
    """Raised by `await ctx.step(fn, ..., key=k)` when the step keyed `k` already
    ran on other args, and by `ctx.each` or `ctx.loop` when the input, `init` or
    an item before a sealed iteration changed. `expected` is what this run
    passes, `got` what the recorded one ran on. A keyed step is fixed once it
    ran: use a new key to run it again, or no key to make the args part of its
    identity."""

    def __init__(self, what: str, expected: object, got: object) -> None:
        super().__init__(f"{what} ran on {got!r}, not {expected!r}")
        self.what, self.expected, self.got = what, expected, got


class SignalTimeoutError(MzWorkflowsError, TimeoutError):
    """`await ctx.signal(name, timeout=)` passed its deadline before the first
    event of that name arrived. An event arriving after the deadline is
    ignored."""

    def __init__(self, name: str, timeout: object) -> None:
        super().__init__(f"no {name!r} event in {timeout}")
        self.name = name


class NoDecision(MzWorkflowsError):
    """Raise from a workflow body when it cannot decide this time: a model that did not finish, an
    answer that makes no sense. Left uncaught, the run decides nothing: what the case last decided
    stands, its effects and its output, as `return ctx.keep().output` would have it. The body runs
    again when something it read changes.

    It is an ordinary exception. Catch it to decide something else instead. Raised in a step or an
    iteration, it ends that scope unsealed and goes on to the body. In a check or an undo there is
    no decision to keep, and it fails the run like any other error."""


class ApprovalClosedError(MzWorkflowsError):
    """`Client.respond` was given a request that is no longer asked: its material changed, its case
    moved on or ended, or it timed out. Nothing was recorded."""

    def __init__(self, fingerprint: str) -> None:
        super().__init__(
            f"approval {fingerprint} is no longer asked: its material changed, its case moved on or ended, "
            f"or it timed out"
        )
        self.fingerprint = fingerprint


class RetryableError(MzWorkflowsError):
    """Raised by an observable or action body for a transient failure. From an action body it
    promises that this request wrote nothing, as a type listed in `@action(retryable=)` does. The
    runtime retries up to the Retry policy's `max_attempts`, an action with the same idempotency
    key."""


class PermanentError(MzWorkflowsError):
    """Raised by an observable or action body for a failure retrying cannot fix. An
    action may also list its own exception types in `@action(permanent=...)`.
    The runtime records it at once: an observation's answer becomes an ObservableError, and an
    effect becomes `failed`."""


class OutcomeUnknownError(MzWorkflowsError):
    """Raised by an action body when the request may or may not have taken effect,
    for example on a timeout. Any exception an action body does not classify, and
    whose type `@action(permanent=, retryable=)` does not list, is answered the
    same way. An Idempotent action is retried with the same key within its `ttl`.
    Otherwise the effect becomes `unknown` and goes to an operator. An observable
    body raising it is retried like RetryableError."""


class Interrupt(BaseException):
    """A signal that stops this run of the workflow early.

    Ends a round. Never catch this in workflow code."""


class NeedKeys(Interrupt):
    """The run stopped because it needs data it does not have yet.

    The body touched keys missing from the snapshot. The worker fetches them and runs the body again."""

    def __init__(self, keys: list[str]) -> None:
        super().__init__(f"needs {keys}")
        self.keys = keys


class Suspend(Interrupt):
    """The run stopped to wait for something.

    The body waits (status `pending`). `keys` are the keys read whose values
    made it wait, reported as `suspended_on`."""

    def __init__(self, keys: Sequence[str]) -> None:
        super().__init__(f"waits on {list(keys)}")
        self.keys = list(keys)


class Unhold(Interrupt):
    """The run read `key` as a premise after it peeked a held value of it that the snapshot no longer has.
    A key both read and peeked is a premise, so the round runs again without holding it."""

    def __init__(self, key: str) -> None:
        super().__init__(f"read {key} after peeking a held value of it")
        self.key = key
