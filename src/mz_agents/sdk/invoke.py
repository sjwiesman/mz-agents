"""Running a step, a tool or an action for one request (protocol §5, §8).

`handle_invoke` is a pure function of (workflow code, invocation): the same
request always produces the same response.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import traceback
from collections.abc import Coroutine
from typing import TYPE_CHECKING, Any

from mz_agents.protocol.keys import input_key, output_key, row_key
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
from mz_agents.sdk.ctx import _ABSENT, Ctx
from mz_agents.sdk.declarations import Idempotent, Step
from mz_agents.sdk.errors import NeedKeys, PermanentError, RetryableError, SdkError, Suspend, UnknownOutcome
from mz_agents.sdk.jsonable import from_json, normalize_world, to_json

if TYPE_CHECKING:
    from mz_agents.sdk.endpoint import Endpoint

log = logging.getLogger(__name__)


class NotFound(LookupError):
    """Unknown workflow, step, tool or action: HTTP 404."""


class VersionMismatch(Exception):
    """The request names another code version: HTTP 409."""


def _drive(coro: Coroutine) -> Any:
    """Runs a step coroutine to completion without an event loop. Every ctx await
    resolves synchronously, so the coroutine never yields; one that does awaited
    something other than ctx."""
    try:
        coro.send(None)
    except StopIteration as stop:
        return stop.value
    finally:
        coro.close()
    raise SdkError("a step awaited something other than ctx (steps may not do their own I/O)")


def _step_input(ctx: Ctx, step: Step) -> Any:
    wf = ctx.workflow
    if step.after is not None:
        (val,) = ctx._probe([output_key(wf.name, ctx.key, step.after.name)])
    elif wf.case_source is not None:
        cols = wf.case_columns()
        vals = ctx._probe([row_key(wf.case_source.relation, ctx.key, c) for c in cols])
        val = _ABSENT if all(v is _ABSENT for v in vals) else {
            c: (None if v is _ABSENT else normalize_world(v)) for c, v in zip(cols, vals)}
    else:
        (val,) = ctx._probe([input_key(wf.name, ctx.key)])
    return None if val is _ABSENT else from_json(step.input_type, val)


def _finite(value: Any) -> None:
    """JSON has no NaN or Infinity. Found in a response, they would make the
    endpoint answer 500, which the runtime retries forever (§9)."""
    try:
        json.dumps(value, allow_nan=False)
    except ValueError as e:
        raise SdkError(f"value has no JSON form (NaN or Infinity): {e}") from None


def _error(e: BaseException) -> ErrorInfo:
    return ErrorInfo(type=type(e).__name__, message=str(e),
                     traceback="".join(traceback.format_exception(e)))


def handle_invoke(endpoint: Endpoint, request: InvokeRequest) -> InvokeResponse:
    wf = endpoint.workflow(request.workflow)
    if wf is None:
        raise NotFound(f"unknown workflow {request.workflow!r}")
    step = wf.step_named(request.step)
    if step is None:
        raise NotFound(f"unknown step {request.workflow}.{request.step}")
    if request.code_version != endpoint.code_version:
        raise VersionMismatch(f"this endpoint serves {endpoint.code_version!r}, not {request.code_version!r}")

    ctx = Ctx(wf, step, request, wf.children(endpoint.workflows))
    status, output, error = "done", None, None
    try:
        result = step.fn(ctx, _step_input(ctx, step))
        if inspect.iscoroutine(result):
            result = _drive(result)
        output = to_json(result)
    except NeedKeys as e:
        return InvokeResponse(protocol=0, status="needs", missing=list(dict.fromkeys(e.keys)))
    except Suspend:
        status = "pending"
    except Exception as e:  # noqa: BLE001 - a user-code failure is a failed run (§9)
        status, error = "failed", _error(e)

    reads = list(ctx._reads.values())
    if status == "failed":
        response = InvokeResponse(protocol=0, status="failed", reads=reads, error=error, logs=ctx._logs)
    else:
        response = InvokeResponse(
            protocol=0,
            status=status,
            reads=reads,
            calls=list(ctx._calls.values()),
            approvals=list(ctx._approvals.values()),
            effects=list(ctx._effects.values()),
            writes=list(ctx._writes.values()),
            children=list(ctx._children.values()),
            output=output if status == "done" else None,
            finished=ctx._finished and status == "done",
            logs=ctx._logs,
        )
    try:
        _finite(response.model_dump(mode="json"))
    except SdkError as e:  # Logs and predicted writes are user values too; drop them all.
        return InvokeResponse(protocol=0, status="failed", reads=reads, error=_error(e))
    return response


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
            raise SdkError(f"{tool.name} takes {len(tool.param_types)} arguments, not {len(args)}")
        decoded = [from_json(t, a) for t, a in zip(tool.param_types, args)]
    except Exception as e:  # noqa: BLE001
        return ToolFailure(status="error", error_class="permanent", error=_error(e))
    try:
        result = await _call(tool.fn, *decoded)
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
        args = from_json(action.args_type, request.args)
    except Exception as e:  # noqa: BLE001
        return ActFailure(status="error", error_class="permanent", error=_error(e))
    try:
        result = await _call(action.fn, args, request.idempotency_key)
    except RetryableError as e:
        cls, err = "retryable", e
    except PermanentError as e:
        cls, err = "permanent", e
    except UnknownOutcome as e:
        cls, err = "unknown", e
    except Exception as e:  # noqa: BLE001 - classified by the action's idempotency (§8.2)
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
