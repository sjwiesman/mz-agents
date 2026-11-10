"""Running a workflow body, a tool or an action for one endpoint request.

`handle_invoke` is a pure function of (workflow code, invocation): the same
request always produces the same response. `run_tool` and `run_act` run user
bodies and classify their failures as retryable, permanent or unknown, which
decides whether the runtime retries. `run_act` returns the body's return value
as `Ok.result`, which the runtime records with the confirmed effect.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import traceback
from collections.abc import Coroutine
from typing import TYPE_CHECKING, Any

from mz_agents.protocol.canonical import PROTOCOL_VERSION
from mz_agents.protocol.keys import input_key, row_id_text, row_key
from mz_agents.protocol.models import (
    ActFailure,
    ActRequest,
    ErrorInfo,
    InvokeRequest,
    InvokeResponse,
    Ok,
    ToolFailure,
    ToolRequest,
)
from mz_agents.sdk.ctx import _ABSENT, Ctx, _ScopeDone
from mz_agents.sdk.declarations import Idempotent, Workflow
from mz_agents.sdk.errors import NeedKeys, PermanentError, RetryableError, UsageError, Suspend, OutcomeUnknownError
from mz_agents.sdk.jsonable import from_json, normalize_world, to_json

if TYPE_CHECKING:
    from mz_agents.sdk.endpoint import Endpoint

log = logging.getLogger(__name__)


class NotFound(LookupError):
    """Unknown workflow, tool or action: HTTP 404."""


class VersionMismatch(Exception):
    """The request names another code version: HTTP 409."""


def _drive(coro: Coroutine) -> Any:
    """Runs a body coroutine to completion without an event loop. Every ctx await
    resolves synchronously, so the coroutine never yields. One that does awaited
    something other than ctx, which is a UsageError."""
    try:
        coro.send(None)
    except StopIteration as stop:
        return stop.value
    finally:
        coro.close()
    raise UsageError("a body awaited something other than ctx (bodies may not do their own I/O)")


def _input(ctx: Ctx, wf: Workflow) -> Any:
    """The body's input: the case row, every column of the `cases` view, or the
    case's `input:` key, which is JSON null for a case given no input (None).
    Raises Suspend while the row or key is absent: the case is not visible at
    the run's `read_at`, so the body waits for it rather than running on
    nothing. The probe records the read, so the key appearing re-runs it."""
    if wf.cases is not None:
        cols = wf.cases.columns
        keys = [row_key(wf.cases.relation, ctx.key, c) for c in cols]
        vals = ctx._probe(keys)
        if all(v is _ABSENT for v in vals):
            raise Suspend(keys)
        val = {c: (None if v is _ABSENT else normalize_world(v)) for c, v in zip(cols, vals)}
    else:
        key = input_key(wf.name, ctx.key)
        (val,) = ctx._probe([key])
        if val is _ABSENT:
            raise Suspend([key])
        if val is None:
            return None
    ctx._input_json = val
    return from_json(wf.input_type, val)


def _lint_changes(endpoint: Endpoint, wf: Workflow, ctx: Ctx) -> None:
    """Raises UsageError when a workflow body read a field that an effect it
    declares changes for the same row (`@action(changes=...)`). The body would
    see its own effect and decide again, so such a decision belongs in a step,
    which is fixed once it returns. Steps and iterations are not checked."""
    if wf._derived is not None or not wf.seals:
        return
    for e in ctx._effects.values():
        a = endpoint.action(e.action)
        if a is None or not a.changes or not isinstance(e.args, dict):
            continue
        args = to_json(a.decode_args(e.args))  # Fields at their default are not in e.args.
        for c in a.changes:
            if isinstance(args, dict) and c.key_arg in args and \
                    row_key(c.view.relation, row_id_text(args[c.key_arg]), c.field) in ctx._reads:
                raise UsageError(f"reads {c.field} that {a.name} changes: decide inside a step")


def _error(e: BaseException) -> ErrorInfo:
    return ErrorInfo(type=type(e).__name__, message=str(e),
                     traceback="".join(traceback.format_exception(e)))


def handle_invoke(endpoint: Endpoint, request: InvokeRequest) -> InvokeResponse:
    """Runs one round of a workflow's body. Raises NotFound or VersionMismatch
    for a request this endpoint cannot serve. A failed run reports only its
    reads, and a `needs` response reports only the missing keys. A `done` run
    is `finished`, so its case seals, unless the workflow is a check or handler
    or the body called `ctx.keep_open` and its timer has not fired. An
    iteration's run that ends before reaching its loop records the reads the
    code outside the loop made, so a change to them wakes it."""
    wf = endpoint.workflow(request.workflow)
    if wf is None:
        raise NotFound(f"unknown workflow {request.workflow!r}")
    if request.code_version != endpoint.code_version:
        raise VersionMismatch(f"this endpoint serves {endpoint.code_version!r}, not {request.code_version!r}")

    ctx = Ctx(wf, request, endpoint.children_of(wf), endpoint.views, endpoint._actions)
    status, output, error = "done", None, None
    waits: list[str] = []
    try:
        try:
            result = wf.body(ctx, _input(ctx, wf))
            if inspect.iscoroutine(result):
                result = _drive(result)
        except _ScopeDone as done:
            result = done.state
        else:
            if ctx._scope is not None:
                # A body that leaves the loop early, or never reaches it, in an iteration's run.
                if ctx._entered is None:
                    name, index = ctx._scope["name"], ctx._scope["index"]
                    raise UsageError(
                        f"iteration {index} of ctx.each({name!r}) re-ran the body, which returned without reaching "
                        f"the loop. Code before a ctx.each loop must reach it on every run: move decisions that can "
                        f"change into the loop body, or into a step")
                result = ctx._entered.state
        if unawaited := ctx._unawaited():
            raise UsageError("never awaited, so it did nothing: "
                             + ", ".join(f"{p._what}(...) at {p._where}" for p in unawaited))
        output = to_json(result)
    except NeedKeys as e:
        return InvokeResponse(protocol=PROTOCOL_VERSION, status="needs", missing=list(dict.fromkeys(e.keys)))
    except Suspend as e:
        status, waits = "pending", e.keys
    except Exception as e:  # noqa: BLE001 - a user-code failure is a failed run, re-run when a read changes
        status, error = "failed", _error(e)
    if status != "failed":
        try:
            _lint_changes(endpoint, wf, ctx)
        except UsageError as e:
            status, error, output = "failed", _error(e), None

    if ctx._scope is not None and ctx._entered is None:
        # The run ended in code outside the loop, so only those reads can wake it.
        for k, r in ctx._outer_reads.items():
            ctx._reads.setdefault(k, r)
    reads = list(ctx._reads.values())
    suspended_on = list(dict.fromkeys(waits))  # Every wait reads the keys it waits on.
    if status == "failed":
        return InvokeResponse(protocol=PROTOCOL_VERSION, status="failed", reads=reads, error=error, logs=ctx._logs)
    return InvokeResponse(
        protocol=PROTOCOL_VERSION,
        status=status,
        reads=reads,
        calls=list(ctx._calls.values()),
        approvals=list(ctx._approvals.values()),
        effects=list(ctx._effects.values()),
        children=list(ctx._children.values()),
        output=output,
        finished=status == "done" and wf.seals and not ctx._open,
        logs=ctx._logs,
        suspended_on=suspended_on if status == "pending" else [],
    )


async def _call(fn: Any, *args: Any) -> Any:
    """Runs a tool or action body. A sync body runs in a worker thread, so a
    blocking call in it cannot stall the endpoint's other requests."""
    if inspect.iscoroutinefunction(fn):
        return await fn(*args)
    result = await asyncio.to_thread(fn, *args)
    if inspect.isawaitable(result):
        result = await result
    return result


async def run_tool(endpoint: Endpoint, request: ToolRequest) -> Ok | ToolFailure:
    tool = endpoint.tool(request.tool)
    if tool is None or tool.version != request.version:
        raise NotFound(f"unknown tool {request.tool}@{request.version}")
    args = request.args if isinstance(request.args, list) else [request.args]
    # Bad arguments are permanent: the same request would fail the same way.
    try:
        if len(args) != len(tool.param_types):
            raise UsageError(f"{tool.name} takes {len(tool.param_types)} arguments, not {len(args)}")
        decoded = [from_json(t, a) for t, a in zip(tool.param_types, args)]
    except Exception as e:  # noqa: BLE001
        return ToolFailure(status="error", error_class="permanent", error=_error(e))
    try:
        result = await _call(tool._fn, *decoded)
    except PermanentError as e:
        return ToolFailure(status="error", error_class="permanent", error=_error(e))
    except Exception as e:  # noqa: BLE001 - tools are repeatable, so anything else is retryable
        return ToolFailure(status="error", error_class="retryable", error=_error(e))
    try:
        return Ok(status="ok", result=to_json(result, allow_sets=True))
    except Exception as e:  # noqa: BLE001 - the same body returns the same unserializable value
        return ToolFailure(status="error", error_class="permanent", error=_error(e))


async def run_act(endpoint: Endpoint, request: ActRequest) -> Ok | ActFailure:
    action = endpoint.action(request.action)
    if action is None:
        raise NotFound(f"unknown action {request.action}")
    # The body has not run, so a decoding failure is permanent, never unknown.
    try:
        args = action.decode_args(request.args)
    except Exception as e:  # noqa: BLE001
        return ActFailure(status="error", error_class="permanent", error=_error(e))
    try:
        result = await _call(action._fn, args, request.idempotency_key)
    except action.permanent as e:
        cls, err = "permanent", e
    except RetryableError as e:
        cls, err = "retryable", e
    except PermanentError as e:
        cls, err = "permanent", e
    except OutcomeUnknownError as e:
        cls, err = "unknown", e
    except Exception as e:  # noqa: BLE001 - unclassified: retryable if the target dedupes, else unknown
        cls, err = ("retryable" if isinstance(action.idempotency, Idempotent) else "unknown"), e
    else:
        # The body succeeded: report ok whatever the result. Failing now would make
        # the runtime retry, and so repeat, an action that already happened.
        try:
            return Ok(status="ok", result=to_json(result, allow_sets=True))
        except Exception:  # noqa: BLE001
            log.warning("action %s succeeded but its result has no JSON form; recording null", action.name,
                        exc_info=True)
            return Ok(status="ok", result=None)
    return ActFailure(status="error", error_class=cls, error=_error(err))
