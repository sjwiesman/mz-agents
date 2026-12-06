"""The code that runs your workflows, observables and actions when the runtime asks.

`handle_invoke` is a pure function of (workflow code, invocation): the same
request always produces the same response. `run_tool` and `run_act` run user
bodies and classify their failures as retryable, permanent or unknown, which
decides whether the runtime retries. `run_act` returns the body's return value
as `Ok.result`, which the runtime records with the confirmed effect.
`invoke_batch` and `observe_batch` answer the batches `/invoke` and `/observe` carry,
one item at a time.
"""

from __future__ import annotations

import asyncio
import contextvars
import functools
import inspect
import logging
import time
import traceback
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ValidationError

from mz_workflows.protocol.canonical import PROTOCOL_VERSION
from mz_workflows.protocol.keys import input_key, outcome_key, row_id_text, row_key
from mz_workflows.protocol.models import (
    ActFailure,
    ActRequest,
    ErrorInfo,
    InvokeRequest,
    InvokeResponse,
    ObserveFailure,
    ObserveRequest,
    Ok,
    Replaced,
)
from mz_workflows.protocol.verify import sleeps_until
from mz_workflows.sdk._pending import drive
from mz_workflows.sdk._round import ABSENT
from mz_workflows.sdk.ctx import Ctx, End
from mz_workflows.sdk.declarations import Action, Workflow
from mz_workflows.sdk.errors import (
    NeedKeys,
    NoDecision,
    OutcomeUnknownError,
    PermanentError,
    RetryableError,
    Suspend,
    Unhold,
    UsageError,
)
from mz_workflows.sdk.jsonable import from_json, normalize_world, to_json
from mz_workflows.tracing import span

if TYPE_CHECKING:
    from mz_workflows.sdk.endpoint import Endpoint

log = logging.getLogger(__name__)


class NotFound(LookupError):
    """The request asked for something this endpoint does not have.

    Unknown workflow, observable or action: HTTP 404."""


class VersionMismatch(Exception):
    """The request was for a different version of the code.

    The request names another code version: HTTP 409."""


def _input(ctx: Ctx, wf: Workflow) -> Any:
    """The body's input: the case row, every column of the `cases` view, or the
    case's `input:` key, which is JSON null for a case given no input (None).
    Raises Suspend while the row or key is absent: the case is not visible at
    the run's `read_at`, so the body waits for it rather than running on
    nothing. The probe records the read, so the key appearing re-runs it."""
    if wf.cases is not None:
        cols = wf.cases.columns
        keys = [row_key(wf.cases.relation, ctx.key, c) for c in cols]
        vals = ctx._round.probe(keys)
        if all(v is ABSENT for v in vals):
            raise Suspend(keys)
        val = {c: (None if v is ABSENT else normalize_world(v)) for c, v in zip(cols, vals, strict=False)}
    else:
        key = input_key(wf.name, ctx.case_id)
        (val,) = ctx._round.probe([key])
        if val is ABSENT:
            raise Suspend([key])
        if val is None:
            return None
    ctx._round.input_json = val
    return from_json(wf.input_type, val)


def _lint_changes(endpoint: Endpoint, wf: Workflow, ctx: Ctx) -> None:
    """Raises UsageError when a workflow body read a field that an effect it
    declares changes for the same row (`@action(changes=...)`). The body would
    see its own effect and decide again, so such a decision belongs in a step,
    which is fixed once it returns. Reads and effects inside steps and
    iterations are not checked."""
    if not wf.seals:
        return
    reads = {k for k, r in ctx._round.reads.items() if r.scope is None}
    for e in ctx._round.effects.values():
        if e.scope is not None:
            continue
        a = endpoint.action(e.action)
        if a is None or not a.changes or not isinstance(e.args, dict):
            continue
        args = to_json(a.decode_args(e.args))  # Fields at their default are not in e.args.
        for c in a.changes:
            if (
                isinstance(args, dict)
                and c.key_arg in args
                and row_key(c.view.relation, row_id_text(args[c.key_arg]), c.field) in reads
            ):
                raise UsageError(f"reads {c.field} that {a.name} changes: decide inside a step")


def _error(e: BaseException) -> ErrorInfo:
    return ErrorInfo(type=type(e).__name__, message=str(e), traceback="".join(traceback.format_exception(e)))


RunStatus = Literal["pending", "done", "failed"]


def handle_invoke(endpoint: Endpoint, request: InvokeRequest, workflow: Workflow | None = None) -> InvokeResponse:
    """Runs one round of a workflow's body. Raises NotFound or VersionMismatch
    for a request this endpoint cannot serve. A failed run reports only its
    reads, and a `needs` response reports only the missing keys. A `done` run
    is `finished`, so its case ends, when the body returned `ctx.end(value)`:
    `value` is then its output. A done or
    pending run reports the steps and iterations that ended in it
    (`scopes_done`). `workflow` runs in place of the workflow the request
    names, as `run_step` does to run one step alone."""
    wf = workflow or endpoint.workflow(request.workflow)
    if wf is None:
        raise NotFound(f"unknown workflow {request.workflow!r}")
    if request.code_version != endpoint.code_version:
        raise VersionMismatch(f"this endpoint serves {endpoint.code_version!r}, not {request.code_version!r}")
    while True:
        try:
            with span("body", workflow=request.workflow, case_id=request.case_id, round=request.round) as s:
                response = _invoke(endpoint, request, wf)
                s.set_attribute("mz_workflows.status", response.status)
                return response
        except Unhold as e:  # A key read after a held peek of it is a premise: run again without holding it.
            request = request.model_copy(update={"held": [h for h in request.held if h.key != e.key]})


def _invoke(endpoint: Endpoint, request: InvokeRequest, wf: Workflow) -> InvokeResponse:
    """One execution of `wf`'s body on `request`, as `handle_invoke` describes."""
    ctx = Ctx(wf, request, endpoint.children_of(wf), endpoint.views, endpoint._actions)
    status: RunStatus = "done"
    output, error, ended = None, None, False
    waits: list[str] = []
    try:
        output, ended = _decide(ctx, wf)
    except NeedKeys as e:
        return _needs([*ctx._round.deferred, *e.keys])
    except Suspend as e:
        status, waits = "pending", e.keys
    except Exception as e:  # noqa: BLE001 - a user-code failure is a failed run, re-run when a read changes
        status, error = "failed", _error(e)
    if ctx._round.deferred:
        return _needs(ctx._round.deferred)
    if status != "failed":
        try:
            _lint_changes(endpoint, wf, ctx)
        except UsageError as e:
            status, error, output = "failed", _error(e), None

    return _invoke_response(ctx, status, output, error, waits, ended)


def _decide(ctx: Ctx, wf: Workflow) -> tuple[Any, bool]:
    """Runs the body. A body that raises NoDecision ends as a run that decided nothing."""
    try:
        return _run_body(ctx, wf)
    except NoDecision as e:
        if not wf.seals:
            raise  # A check or an undo has no decision to keep.
        return _keep(ctx, e), False


def _keep(ctx: Ctx, why: NoDecision) -> Any:
    """Ends a body that raised NoDecision as a run that decided nothing: what stands is declared
    again, and its output is the run's. Returns the output."""
    rnd = ctx._round
    while rnd.scope is not None:  # Raised in a step or an iteration: the body is where it ends.
        rnd.leave()
    stood = ctx.keep().output
    ctx.log("no decision: kept what the case last decided", level="warning", reason=str(why))
    return stood


def _needs(keys: list[str]) -> InvokeResponse:
    return InvokeResponse(protocol=PROTOCOL_VERSION, status="needs", missing=list(dict.fromkeys(keys)))


def _run_body(ctx: Ctx, wf: Workflow) -> tuple[Any, bool]:
    """The body's output as JSON, and whether it ended its case (it returned `ctx.end(value)`)."""
    result = wf.body(ctx, _input(ctx, wf))
    if inspect.iscoroutine(result):
        result = drive(result)
    if unawaited := ctx._round.unawaited():
        raise UsageError(
            "never awaited, so it did nothing: " + ", ".join(f"{p._what}(...) at {p._where}" for p in unawaited)
        )
    if isinstance(result, End):
        _check_end(ctx)
        return to_json(result.value), True
    return to_json(result), False


def _check_end(ctx: Ctx) -> None:
    """Raises UsageError when a body that returns `ctx.end` maintains an effect in the body, other than one
    it read as failed, undone or unknown: ending keeps nothing by itself, so what stays is committed and what
    goes is no longer declared."""
    rnd = ctx._round

    def keeps(e: Any) -> bool:
        # A maintained effect the run read as failed or undone keeps nothing, ended or not, and one it read as
        # unknown is never undone by the engine: committing either changes nothing.
        seen = rnd._values.get(outcome_key(e.effect_id))
        return not (isinstance(seen, dict) and seen.get("state") in ("failed", "compensated", "unknown"))

    maintained = [
        e for e in rnd.effects.values() if e.scope is None and e.mode != "commit" and e.compensates is None and keeps(e)
    ]
    if maintained:
        what = ", ".join(sorted({f"{e.action} {e.key}" for e in maintained}))
        raise UsageError(
            f"ending keeps nothing by itself: commit what stays with ctx.commit, and stop declaring what goes "
            f"(maintained: {what})"
        )


def _invoke_response(
    ctx: Ctx,
    status: RunStatus,
    output: Any,
    error: ErrorInfo | None,
    waits: list[str],
    ended: bool,
) -> InvokeResponse:
    """Failed rounds publish only reads and logs; other rounds publish their emissions. A pending round
    that waits only on timers not yet due is a timed wait and says until when (`sleeps_until`)."""
    rnd = ctx._round
    reads = rnd.all_reads()
    suspended_on = list(dict.fromkeys(waits))  # Every wait reads the keys it waits on.
    if status == "failed":
        return InvokeResponse(protocol=PROTOCOL_VERSION, status="failed", reads=reads, error=error, logs=rnd.logs)
    return InvokeResponse(
        protocol=PROTOCOL_VERSION,
        status=status,
        reads=reads,
        calls=list(rnd.calls.values()),
        approvals=list(rnd.approvals.values()),
        effects=list(rnd.effects.values()),
        children=list(rnd.children.values()),
        output=output,
        finished=status == "done" and ended,
        logs=rnd.logs,
        suspended_on=suspended_on if status == "pending" else [],
        scopes_done=list(rnd.scopes_done.values()),
        sleeps_until=sleeps_until(status, suspended_on, reads, rnd.read_at),
    )


# How many observable bodies of one batch run at once, and the threads sync observable and
# action bodies run on: the default executor's min(32, CPUs + 4) would cap them lower.
BODY_CONCURRENCY = 64
_BODIES = ThreadPoolExecutor(max_workers=BODY_CONCURRENCY, thread_name_prefix="mz-workflows-body")


async def _call(fn: Any, *args: Any) -> Any:
    """Runs an observable or action body. A sync body runs in a worker thread, in the
    caller's context (the time scale is a context variable), so a blocking call
    in it cannot stall the endpoint's other requests."""
    if inspect.iscoroutinefunction(fn):
        return await fn(*args)
    ctx = contextvars.copy_context()
    loop = asyncio.get_running_loop()
    result = await loop.run_in_executor(_BODIES, functools.partial(ctx.run, fn, *args))
    if inspect.isawaitable(result):
        result = await result
    return result


async def run_tool(endpoint: Endpoint, request: ObserveRequest) -> Ok | ObserveFailure:
    observable = endpoint.observable(request.observable)
    if observable is None or observable.version != request.version:
        raise NotFound(f"unknown observable {request.observable}@{request.version}")
    args = request.args if isinstance(request.args, list) else [request.args]
    # Bad arguments are permanent: the same request would fail the same way.
    try:
        if len(args) != len(observable.param_types):
            raise UsageError(f"{observable.name} takes {len(observable.param_types)} arguments, not {len(args)}")
        decoded = [from_json(t, a) for t, a in zip(observable.param_types, args, strict=True)]
    except Exception as e:  # noqa: BLE001
        return ObserveFailure(status="error", error_class="permanent", error=_error(e))
    try:
        result = await _call(observable._fn, *decoded)
    except PermanentError as e:
        return ObserveFailure(status="error", error_class="permanent", error=_error(e))
    except Exception as e:  # noqa: BLE001 - observables are repeatable, so anything else is retryable
        return ObserveFailure(status="error", error_class="retryable", error=_error(e))
    try:
        return Ok(status="ok", result=to_json(result, allow_sets=True))
    except Exception as e:  # noqa: BLE001 - the same body returns the same unserializable value
        return ObserveFailure(status="error", error_class="permanent", error=_error(e))


async def run_act(endpoint: Endpoint, request: ActRequest) -> Ok | ActFailure:
    action = endpoint.action(request.action)
    if action is None:
        raise NotFound(f"unknown action {request.action}")
    # The body has not run, so a decoding failure is permanent, never unknown.
    try:
        if request.replaces is None:
            args = action.decode_args(request.args)
        else:
            args = _update_args(endpoint, action, request.args, request.replaces)
    except Exception as e:  # noqa: BLE001
        return ActFailure(status="error", error_class="permanent", error=_error(e))
    try:
        result = await _call(action._fn, args, request.idempotency_key)
    except Exception as e:  # noqa: BLE001 - every exception is classified, never raised
        return ActFailure(status="error", error_class=_classify(action, e), error=_error(e))
    # The body succeeded: report ok whatever the result. Failing now would make
    # the runtime retry, and so repeat, an action that already happened.
    try:
        return Ok(status="ok", result=to_json(result, allow_sets=True))
    except Exception:
        log.warning("action %s succeeded but its result has no JSON form; recording null", action.name, exc_info=True)
        return Ok(status="ok", result=None)


def _update_args(endpoint: Endpoint, update: Action[Any, Any], args: Any, replaces: Replaced) -> Any:
    """The args the update action `update` runs with, replacing the effect `replaces`: its action's
    `update_args` of the new args and the result the replaced effect confirmed with."""
    original = endpoint.action(replaces.action)
    if original is None:
        raise UsageError(f"unknown action {replaces.action}, whose effect the update replaces")
    if original.update is None or original.update.name != update.name:
        raise UsageError(f"{update.name} is not the update of {original.name}")
    return original.update_of(args, replaces.result)


def _classify(action: Action[Any, Any], e: Exception) -> Literal["retryable", "permanent", "unknown"]:
    """The answer for an exception an action body raised. A type the action lists in `permanent=` is
    `permanent`, then the SDK's own classes, then a type listed in `retryable=`. Any other exception is
    `unknown` for every idempotency class: the body may have written before it raised."""
    if isinstance(e, action.permanent):
        return "permanent"
    if isinstance(e, RetryableError):
        return "retryable"
    if isinstance(e, PermanentError):
        return "permanent"
    if isinstance(e, OutcomeUnknownError):
        return "unknown"
    if isinstance(e, action.retryable):
        return "retryable"
    return "unknown"


# Batches. An item is answered {"response": ...} or {"error": {"type", "message"}}:
# the refusal a lone request would have got as an HTTP status (bad_request,
# not_found, code_version), `internal`, or `deadline`.


def _item_error(type_: str, message: str) -> dict[str, Any]:
    return {"error": {"type": type_, "message": message}}


def _answer(response: BaseModel) -> dict[str, Any]:
    return {"response": response.model_dump(by_alias=True)}


def _refused(e: BaseException) -> dict[str, Any]:
    if isinstance(e, ValidationError):
        return _item_error("bad_request", str(e))
    if isinstance(e, NotFound):
        return _item_error("not_found", str(e))
    if isinstance(e, VersionMismatch):
        return _item_error("code_version", str(e))
    log.error("a batch item failed", exc_info=e)
    return _item_error("internal", f"{type(e).__name__}: {e}")


def invoke_batch(endpoint: Endpoint, items: list[Any], deadline: float | None = None) -> list[dict[str, Any]]:
    """Runs one round for each invocation, one after another: bodies are
    synchronous and CPU-bound, so running them at once gains nothing. A body
    cannot be stopped midway, so the deadline (a `time.monotonic()` instant)
    is checked between items: those not started by then are answered
    `deadline`. One item's refusal never fails the others."""
    out: list[dict[str, Any]] = []
    for raw in items:
        if deadline is not None and time.monotonic() >= deadline:
            out.append(_item_error("deadline", "not started before the batch's deadline"))
            continue
        try:
            out.append(_answer(handle_invoke(endpoint, InvokeRequest.model_validate(raw))))
        except Exception as e:  # noqa: BLE001 - one item's refusal is its own answer
            out.append(_refused(e))
    return out


async def _concurrently(
    items: list[Any], run: Callable[[Any], Awaitable[dict[str, Any]]], deadline: float | None
) -> list[dict[str, Any]]:
    """Runs `run` on every item, at most BODY_CONCURRENCY at once. An item not
    done by `deadline` is cancelled and answered `deadline`."""
    gate = asyncio.Semaphore(BODY_CONCURRENCY)

    async def one(raw: Any) -> dict[str, Any]:
        async with gate:
            try:
                return await run(raw)
            except Exception as e:  # noqa: BLE001 - one item's refusal is its own answer
                return _refused(e)

    tasks = [asyncio.ensure_future(one(raw)) for raw in items]
    if not tasks:
        return []
    timeout = None if deadline is None else max(0.0, deadline - time.monotonic())
    await asyncio.wait(tasks, timeout=timeout)
    out: list[dict[str, Any]] = []
    for t in tasks:
        if t.done():
            out.append(t.result())
        else:
            t.cancel()
            out.append(_item_error("deadline", "not finished before the batch's deadline"))
    return out


async def observe_batch(endpoint: Endpoint, items: list[Any], deadline: float | None = None) -> list[dict[str, Any]]:
    """Runs the observations concurrently. An observable not done by the deadline is
    cancelled: observables are repeatable, and the runtime takes `deadline` as no
    answer and tries again. A sync body already running in a thread finishes
    there, and its answer is dropped."""

    async def run(raw: Any) -> dict[str, Any]:
        return _answer(await run_tool(endpoint, ObserveRequest.model_validate(raw)))

    return await _concurrently(items, run, deadline)
