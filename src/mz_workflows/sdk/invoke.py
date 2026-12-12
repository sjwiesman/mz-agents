"""The code that runs your workflows, observables and actions when the runtime asks.

An `Invocation` runs a workflow's body on a request. One attempt is one execution of the body from the top
against the invocation's snapshot. An attempt that reads a key the snapshot lacks ends as a `Miss`: the
keys are fetched at the request's `read_at`, added to the snapshot, and the body runs again from the top.
`handle_invoke` does that to an answer, and is a pure function of (workflow code, request, the values
fetched): the same ones always produce the same response.

`run_tool` and `run_act` run user bodies and classify their failures as retryable, permanent or unknown,
which decides whether the runtime retries. `run_act` returns the body's return value as `Ok.result`, which
the runtime records with the confirmed effect. `observe_item` and `act_item` answer one protocol message
each.
"""

from __future__ import annotations

import asyncio
import contextvars
import inspect
import logging
import traceback
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from pydantic import ValidationError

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
    Snapshot,
)
from mz_workflows.protocol.v2 import codec, pb
from mz_workflows.protocol.v2.codec import BadValue, LazyValues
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
from mz_workflows.sdk.history import SPACE, ObjectSpace
from mz_workflows.sdk.jsonable import from_json, normalize_world, to_json
from mz_workflows.tracing import span

if TYPE_CHECKING:
    from mz_workflows.sdk.app import App

log = logging.getLogger(__name__)


class NotFound(LookupError):
    """The request asked for something this app does not have.

    Unknown workflow, observable or action: the item is refused `not_found`."""


class VersionMismatch(Exception):
    """The request was for a different version of the code.

    The request names another code version: the item is refused `code_version`."""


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


def _lint_changes(app: App, wf: Workflow, ctx: Ctx) -> None:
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
        a = app.action(e.action)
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


MAX_FETCHES = 64  # Fetches `Invocation.run` makes before it gives up.


@dataclass(frozen=True)
class Miss:
    """An attempt that ended on keys the snapshot lacks: the ones it stopped on and every one it went on
    without, each once."""

    keys: list[str]


class Invocation:
    """One invocation of a workflow's body: the request, the snapshot grown by what was fetched for it, and
    the held peeks still in force.

    `attempt` runs the body once from the top. A failed run reports only its reads. A `done` run is
    `finished`, so its case ends, when the body returned `ctx.end(value)`: `value` is then its output. A done
    or pending run reports the steps and iterations that ended in it (`scopes_done`). `workflow` runs in
    place of the workflow the request names, as `run_step` does to run one step alone.

    Raises NotFound or VersionMismatch for a request this app cannot serve."""

    def __init__(self, app: App, request: InvokeRequest, workflow: Workflow | None = None) -> None:
        wf = workflow or app.workflow(request.workflow)
        if wf is None:
            raise NotFound(f"unknown workflow {request.workflow!r}")
        if request.code_version != app.code_version:
            raise VersionMismatch(f"this app serves {app.code_version!r}, not {request.code_version!r}")
        self.app = app
        self.workflow = wf
        self.attempts = 0
        self._request = request
        values = request.snapshot.values
        self._values: LazyValues | dict[str, Any] = values if isinstance(values, LazyValues) else dict(values)
        self._absent = set(request.snapshot.absent)
        self._held = list(request.held)

    @property
    def request(self) -> InvokeRequest:
        """The request with the snapshot as it stands and the held peeks still in force."""
        snapshot = Snapshot.model_construct(values=self._values, absent=sorted(self._absent))
        return self._request.model_copy(update={"snapshot": snapshot, "held": self._held})

    def add(self, present: Mapping[str, Any], absent: Iterable[str] = ()) -> None:
        """Adds fetched keys to the snapshot. `present` holds values as the request's snapshot holds them:
        JSON text for a request decoded from a message, parsed values otherwise."""
        if isinstance(self._values, LazyValues):
            self._values.add(present)
        else:
            self._values.update(present)
        self._absent.update(absent)

    def attempt(self) -> InvokeResponse | Miss:
        """Runs the body once from the top on the snapshot as it stands. A key read after a held peek of it
        is a premise: the body runs again at once without holding it, and no later attempt holds it. Raises
        BadValue when a value the body reads is not JSON."""
        while True:
            values = self._values.fresh() if isinstance(self._values, LazyValues) else self._values
            request = self._request.model_copy(
                update={"snapshot": Snapshot.model_construct(values=values, absent=self._absent), "held": self._held}
            )
            self.attempts += 1
            try:
                with span("body", workflow=request.workflow, case_id=request.case_id, attempt=self.attempts) as s:
                    result = _invoke(self.app, request, self.workflow)
                    s.set_attribute("mz_workflows.status", "miss" if isinstance(result, Miss) else result.status)
                    return result
            except Unhold as e:
                self._held = [h for h in self._held if h.key != e.key]

    def run(self, fetch: Callable[[list[str]], Mapping[str, Any]], *, max_fetches: int = MAX_FETCHES) -> InvokeResponse:
        """Runs attempts to an answer. `fetch(keys)` returns the present values of the keys an attempt
        missed, as `add` takes them, and every key it leaves out is absent. Raises RuntimeError after
        `max_fetches` fetches, or when an attempt misses only keys it was given."""
        for fetched in range(max_fetches + 1):
            result = self.attempt()
            if not isinstance(result, Miss):
                return result
            if fetched == max_fetches:
                break
            keys = [k for k in result.keys if k not in self._values and k not in self._absent]
            if not keys:
                raise RuntimeError(f"{self._request.workflow}/{self._request.case_id}: an attempt learned no new key")
            found = fetch(keys)
            self.add({k: v for k, v in found.items() if k in keys}, [k for k in keys if k not in found])
        raise RuntimeError(
            f"{self._request.workflow}/{self._request.case_id}: fetched keys more than {max_fetches} times"
        )


def handle_invoke(
    app: App,
    request: InvokeRequest,
    fetch: Callable[[list[str]], Mapping[str, Any]],
    workflow: Workflow | None = None,
) -> InvokeResponse:
    """Runs an invocation to its answer, as `Invocation.run` does."""
    return Invocation(app, request, workflow).run(fetch)


def _invoke(app: App, request: InvokeRequest, wf: Workflow) -> InvokeResponse | Miss:
    """One execution of `wf`'s body on `request`, as `Invocation.attempt` describes."""
    ctx = Ctx(wf, request, app.children_of(wf), app.views, app._actions)
    objects = ObjectSpace(ctx._round.object)
    token = SPACE.set(objects)
    try:
        return _attempt(app, wf, ctx, objects)
    finally:
        SPACE.reset(token)


def _attempt(app: App, wf: Workflow, ctx: Ctx, objects: ObjectSpace) -> InvokeResponse | Miss:
    """Runs the body in `ctx`, its Histories stored to and read from `objects`."""
    status: RunStatus = "done"
    output, error, ended = None, None, False
    waits: list[str] = []
    try:
        output, ended = _decide(ctx, wf)
    except NeedKeys as e:
        return _miss([*ctx._round.deferred, *e.keys])
    except Suspend as e:
        status, waits = "pending", e.keys
    except BadValue:
        raise  # The snapshot's bytes are not JSON: the item is refused, and no run is recorded.
    except Exception as e:  # noqa: BLE001 - a user-code failure is a failed run, re-run when a read changes
        status, error = "failed", _error(e)
    if ctx._round.deferred:
        return _miss(ctx._round.deferred)
    if status != "failed":
        try:
            _lint_changes(app, wf, ctx)
        except UsageError as e:
            status, error, output = "failed", _error(e), None

    return _invoke_response(ctx, status, output, error, waits, ended, objects)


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


def _miss(keys: list[str]) -> Miss:
    return Miss(list(dict.fromkeys(keys)))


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
    objects: ObjectSpace,
) -> InvokeResponse:
    """Failed runs publish only reads and logs; other runs publish their emissions. A pending run that
    waits only on timers not yet due is a timed wait and says until when (`sleeps_until`)."""
    rnd = ctx._round
    reads = rnd.all_reads()
    suspended_on = list(dict.fromkeys(waits))  # Every wait reads the keys it waits on.
    if status == "failed":
        return InvokeResponse(status="failed", reads=reads, error=error, logs=rnd.logs)
    folds = {fid: objects.store(records) for fid, records in rnd.fold_records.items()}
    return InvokeResponse(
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
        objects=objects.out,
        folds=folds,
    )


# How many observable bodies of one batch run at once, and the threads sync observable and
# action bodies run on: the default executor's min(32, CPUs + 4) would cap them lower.
BODY_CONCURRENCY = 64
_BODIES = ThreadPoolExecutor(max_workers=BODY_CONCURRENCY, thread_name_prefix="mz-workflows-body")


_TrackBody = Callable[[asyncio.Future], None]


async def _call(fn: Any, *args: Any, track: _TrackBody | None = None) -> Any:
    """Runs an observable or action body. A sync body runs in a worker thread, in the
    caller's context (the time scale is a context variable), so a blocking call
    in it cannot stall the worker's other items."""
    if inspect.iscoroutinefunction(fn):
        return await fn(*args)
    ctx = contextvars.copy_context()
    loop = asyncio.get_running_loop()
    job = _BODIES.submit(ctx.run, fn, *args)
    future = asyncio.wrap_future(job, loop=loop)
    if track is None:
        result = await future
    else:
        # Cancelling the observation can stop queued work, but a running thread
        # must stay visible to the watchdog until it actually finishes.
        track(future)
        try:
            result = await asyncio.shield(future)
        except asyncio.CancelledError:
            job.cancel()
            raise
    if inspect.isawaitable(result):
        result = await result
    return result


async def run_tool(app: App, request: ObserveRequest, *, track: _TrackBody | None = None) -> Ok | ObserveFailure:
    observable = app.observable(request.observable)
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
        result = await _call(observable._fn, *decoded, track=track)
    except PermanentError as e:
        return ObserveFailure(status="error", error_class="permanent", error=_error(e))
    except Exception as e:  # noqa: BLE001 - observables are repeatable, so anything else is retryable
        return ObserveFailure(status="error", error_class="retryable", error=_error(e))
    try:
        return Ok(status="ok", result=to_json(result, allow_sets=True))
    except Exception as e:  # noqa: BLE001 - the same body returns the same unserializable value
        return ObserveFailure(status="error", error_class="permanent", error=_error(e))


async def run_act(app: App, request: ActRequest) -> Ok | ActFailure:
    action = app.action(request.action)
    if action is None:
        raise NotFound(f"unknown action {request.action}")
    # The body has not run, so a decoding failure is permanent, never unknown.
    try:
        if request.replaces is None:
            args = action.decode_args(request.args)
        else:
            args = _update_args(app, action, request.args, request.replaces)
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


def _update_args(app: App, update: Action[Any, Any], args: Any, replaces: Replaced) -> Any:
    """The args the update action `update` runs with, replacing the effect `replaces`: its action's
    `update_args` of the new args and the result the replaced effect confirmed with."""
    original = app.action(replaces.action)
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


# Items. Each request message is answered with one result message: the body's outcome, or an ItemError when
# the item was refused (bad_request, not_found, code_version) or failed without its body's answer (internal).


def item_error(e: BaseException) -> pb.ItemError:
    """The ItemError for an exception that kept an item from running to a result."""
    if isinstance(e, (ValidationError, BadValue)):
        return pb.ItemError(type=pb.ItemError.BAD_REQUEST, message=str(e))
    if isinstance(e, NotFound):
        return pb.ItemError(type=pb.ItemError.NOT_FOUND, message=str(e))
    if isinstance(e, VersionMismatch):
        return pb.ItemError(type=pb.ItemError.CODE_VERSION, message=str(e))
    log.error("an item failed", exc_info=e)
    return pb.ItemError(type=pb.ItemError.INTERNAL, message=f"{type(e).__name__}: {e}")


def _check_version(app: App, code_version: str) -> None:
    if code_version and code_version != app.code_version:
        raise VersionMismatch(f"this app serves {app.code_version!r}, not {code_version!r}")


async def observe_item(app: App, message: pb.Observe, *, track: _TrackBody | None = None) -> pb.ObserveResult:
    """Runs the observation `message` carries. An observable is repeatable, so a caller may cancel it."""
    try:
        _check_version(app, message.code_version)
        return codec.observe_result(await run_tool(app, codec.observe_request(message), track=track))
    except Exception as e:  # noqa: BLE001 - one item's refusal is its own answer
        return pb.ObserveResult(error=item_error(e))


async def act_item(app: App, message: pb.Act) -> pb.ActResult:
    """Runs the act `message` carries. An `error` means the body did not run."""
    try:
        _check_version(app, message.code_version)
        request = codec.act_request(message)
        if app.action(request.action) is None:
            raise NotFound(f"unknown action {request.action}")
    except Exception as e:  # noqa: BLE001 - one item's refusal is its own answer
        return pb.ActResult(error=item_error(e))
    return codec.act_result(await run_act(app, request))
