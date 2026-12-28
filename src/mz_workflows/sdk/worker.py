"""Run Python functions for the Rust core, which decides what each of their requests means.

The core works with names, numbers and canonical JSON. This module has the objects, types and code
behind them. It turns the answers of the core into values and exceptions, and carries its frames without
reading them. process.py has the connection. It keeps only the values supplied for the current invocation.
"""

import asyncio
import logging
import signal
import sys
from collections.abc import Awaitable, Callable, Iterable, Mapping
from contextlib import suppress
from copy import copy
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any, ClassVar, NoReturn, Protocol, cast, overload

from greenlet import getcurrent, greenlet
from pydantic import BaseModel, TypeAdapter
from websockets.exceptions import ConnectionClosed

from mz_workflows.sdk.app import (
    Action,
    ActionCtx,
    App,
    Compute,
    Decision,
    EffectFailed,
    EffectUnknown,
    Function,
    View,
    Workflow,
    encode,
)
from mz_workflows.sdk.driver import Blocked, Declined as Declined, Driver, Rejected, Transfer, blame
from mz_workflows.sdk.export import Bindings
from mz_workflows.sdk.loops import Loop
from mz_workflows.sdk.policy import Measured, Observable, ObservationFailed, Retryable, integer, milliseconds
from mz_workflows.sdk.process import MAX_WORKERS, Over, Process, Seat, leaving_threads_behind, watch
from mz_workflows.sdk.source import digest
from mz_workflows_contracts.application_pb2 import Function as Grants
from mz_workflows_contracts.protocol import runtime_pb2 as runtime
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_host import host_pb2 as pb

log = logging.getLogger(__name__)

Exchange = Callable[[runtime.Batch], Awaitable[runtime.Frame | None]]

_UNSET: Any = object()
# How an action or an observation can end.
_TERMINALS = ("result", "refusal", "unknown")


@dataclass(frozen=True)
class Review[T]:
    """Wait for a row that approves or rejects a decision.

        Review(votes, accept="approved", release={"rejected": "no", "expired": "no answer"},
               timeout=timedelta(hours=1))

    mw.pending_decisions lists what waits, with an admission_id. The view must be in uses= of the
    decision, be keyed by that admission_id and have a text field named outcome. The first row whose
    outcome is a known label decides, for good.

    Args:
        view: Where the answers appear.
        accept: The outcome that publishes the proposed value and keeps what the rules took.
        release: Other outcomes, each with the result to publish. They give back what was taken.
        timeout: Give up after this long and publish the result for "expired", which release must have.
    """

    view: View
    accept: str
    release: dict[str, T]
    timeout: timedelta | None = None

    @property
    def timeout_ms(self) -> int | None:
        """The timeout in milliseconds. The engine uses this."""
        return None if self.timeout is None else milliseconds(self.timeout)


@dataclass(frozen=True)
class Proposal[T]:
    """Return this from a decision that has rules or needs approval.

        return Proposal("paid", otherwise="late", deadline=payment.pay_by)

    Args:
        value: The result if the rules pass and the reviewer accepts.
        otherwise: The result if a rule refuses it. Give one exactly when the decision has rules.
        review: Wait for somebody to approve. The rules hold what they took meanwhile.
        deadline: Publish otherwise if the rules still wait at this time. It needs a timezone.
            Without one a decision can wait forever.
    """

    value: T
    otherwise: T = _UNSET
    review: Review[T] | None = None
    deadline: datetime | None = None


def epoch_ms(when: datetime) -> int:
    """Round upward so a sub-millisecond deadline never fires early."""
    if when.utcoffset() is None:
        raise ValueError("expected a timezone-aware deadline")
    return -((datetime(1970, 1, 1, tzinfo=UTC) - when.astimezone(UTC)) // timedelta(milliseconds=1))


class EffectHandle[R]:
    """What ctx.maintain, ctx.commit and a call of an observable return.

    Await it for the receipt or the answer, or pass several to ctx.all. Awaiting it twice gives the
    same answer.
    """

    def __init__(self, ctx: "Ctx", action: Action[Any, R] | Observable[..., R], id: int):
        self.ctx, self.action, self.id = ctx, action, id

    @property
    def answer(self) -> runtime.Answer | None:
        """What came of it, if that is known yet. The engine uses this. Await the handle instead."""
        found = self.ctx._ask(pb.Input(inspect=pb.Inspect(token=self.ctx.id, handle=self.id)))
        if not found.HasField("answer"):
            return None
        return runtime.Answer(acquired=found.answer.acquired, **_terminal(found.answer))

    def __await__(self):
        return self._one().__await__()

    async def _one(self) -> R:
        return (await self.ctx.all(self))[0]


def _terminal(answer: pb.Answer) -> dict[str, str]:
    """The one outcome that an answer has, by its name."""
    return {name: getattr(answer, name) for name in _TERMINALS if answer.HasField(name)}


def owned(known: Mapping[str, Any], item: Any, problem: str) -> str:
    """The name of an object of this app. The core sees only names, and another app may use the same ones."""
    name = getattr(item, "name", None)
    if not isinstance(name, str) or known.get(name) is not item:
        raise ProtocolError(problem)
    return name


class ReadCtx:
    """What every function can do: read.

    A decision takes this. Everything else takes Ctx, which adds calls and changes. A tool that only
    reads rows can ask for this one.
    """

    access: ClassVar[int] = 0

    def __init__(self, driver: Driver, run: pb.Run):
        # The token names this call. The core accepts it only while the call has control.
        self.driver, self.id = driver, run.token
        self.fn, self.raw = driver.app.functions[run.fn], run.args

    def _advance(self, operation: pb.Input, denied: str | None = None) -> Transfer:
        """Give the core an operation of this call. denied says what a missing grant means."""
        try:
            return self.driver.advance(operation)
        except Rejected as exc:
            if denied and exc.code == pb.Rejected.CODE_NOT_GRANTED:
                raise ProtocolError(denied) from None
            raise

    def _resumed(self, transfer: Transfer) -> pb.Resume:
        """The answer for this call, unless it has to stop."""
        if isinstance(transfer, pb.Resume):
            return transfer
        assert isinstance(transfer, pb.Unwind), "only an answer or an unwind returns to the call"
        self.driver.stopped.add(self.id)
        raise Blocked()

    def _ask(self, operation: pb.Input, denied: str | None = None) -> pb.Resume:
        return self._resumed(self._advance(operation, denied))

    @overload
    def rows[M: BaseModel](self, source: View[M]) -> "Rows[M]": ...
    @overload
    def rows[R](self, source: Workflow[R] | Decision[R]) -> "Rows[R]": ...
    def rows(self, source: Any) -> "Rows[Any]":
        """Look up the rows of a view, or the results of a workflow or decision, by key.

        List the source in uses=. The function runs again when a row that it looked up changes, and also
        when a missing one appears.

            customer = ctx.rows(customers)[order.customer]       # waits until there is one
            customer = ctx.rows(customers).get(order.customer)   # None if there is none
        """
        # The core knows a source only by its name, and another application can use the same one.
        known = self.driver.app.views if isinstance(source, View) else self.driver.app.functions
        owned(known, source, _undeclared(source))
        return Lookups(self, source)

    def _read(self, source: Any, key: str, *, required: bool) -> Any:
        if not isinstance(key, str):
            raise TypeError("keys must be text")
        name = source.name if isinstance(source, View) else source.source
        # Filling the message in place is cheaper than passing one in, which protobuf copies.
        operation = pb.Input()
        request = operation.read
        request.token, request.source, request.key, request.required = self.id, name, key, required
        found = self._ask(operation, _undeclared(source))
        if not found.HasField("value"):
            return None
        if isinstance(source, View):
            return source.model.model_validate_json(found.value, strict=True)
        return (source.element or source.result).validate_json(found.value, strict=True)


def _undeclared(source: Any) -> str:
    return f"undeclared view: add {getattr(source, 'name', source)!r} to uses="


class Rows[R](Protocol):
    """What ctx.rows returns, which is the only way to get one.

    It looks up one key at a time, as of the moment that the run reads.

        rows[key]       the row. Without one the function stops here, and runs again once there is one
        rows.get(key)   the row, or None if there is none

    Waiting is no decision. What the workflow holds stays as it is, and mw.missing_rows lists the key.
    To let go of something when a row is missing, use get and return.

    A workflow that has the row but no result yet makes both of them wait. A decision that is not made yet
    counts as missing. A result that is itself None exists, so rows[key] returns it.
    """

    def __getitem__(self, key: str) -> R: ...

    def get(self, key: str) -> R | None:
        """Get the row at this key, or None if there is none. The function runs again when that changes."""
        ...

    # Without these two Python would try rows[0], rows[1] and so on.
    def __contains__(self, key: object) -> NoReturn:
        raise TypeError("use rows.get(key) is not None. It runs again when the row changes, not only when it appears")

    def __iter__(self) -> NoReturn:
        raise TypeError("rows are looked up by key. List the keys in a view to go through them")


class Lookups(Rows[Any]):
    """The rows of a source that ctx.rows has checked."""

    def __init__(self, ctx: ReadCtx, source: View | Workflow | Decision):
        self._ctx, self._source = ctx, source

    def __getitem__(self, key: str) -> Any:
        return self._ctx._read(self._source, key, required=True)

    def get(self, key: str) -> Any:
        return self._ctx._read(self._source, key, required=False)


class Ctx(ReadCtx):
    """What everything except a decision can do: read, call, and change things.

        ctx.call           ask a compute, an observable or an agent, and follow the answer
        ctx.freeze         keep the first answer of a compute
        ctx.loop           repeat a step over many rows
        ctx.all            ask for several things at once
        ctx.maintain       hold something for as long as this asks for it
        ctx.commit         do something once and keep it
        ctx.sleep_until    go on at a later time

    A function can hold and commit only what it lists in maintain= and commit=.
    """

    access: ClassVar[int] = 1

    @property
    def read_at(self) -> int:
        """When this run reads, in milliseconds since 1970.

        A later time alone does not run the function again. Use ctx.sleep_until for that. A decision
        cannot use the clock.
        """
        return self._ask(pb.Input(clock=pb.Clock(token=self.id))).read_at_ms

    def call[**P, R](self, fn: Compute[P, R] | Observable[P, R], *args: P.args, **kwargs: P.kwargs) -> Awaitable[R]:
        """Ask a compute, an observable or an agent, and follow its answer.

            rate = await ctx.call(exchange_rate, "EUR")

        List it in uses= and pass arguments by position. The function runs again when the answer
        changes. Equal calls within one workflow row share an answer. Rows do not share answers.
        Use ctx.freeze to keep the first answer of a compute.

        An observable starts once it is awaited. Pass several to ctx.all to ask them at once. Await
        computes and agents one at a time.

        Raises:
            ObservationFailed: The observable has no answer to give. Asking again does not help. Catch
                it, because an exception that leaves a workflow ends the run without a result.
        """
        if kwargs:
            raise TypeError("pass arguments by position, so equal calls are equal questions")
        if isinstance(fn, Observable):
            denied = f"unauthorized observation: add {fn.name} to uses="
            name = owned(self.driver.app.observables, fn, denied)
            request = pb.ObserveRequest(token=self.id, name=name, args=encode(fn.args, args))
            return EffectHandle(self, fn, self._ask(pb.Input(observe=request), denied).handle)
        return self._call(fn, args, freeze=False)

    async def all(self, *handles: Awaitable) -> tuple:
        """Wait for several observables and actions together, and return their answers in order.

            rate, slot = await ctx.all(ctx.call(exchange_rate, "EUR"), ctx.maintain(hold_dock, want))

        They are independent. If one is refused, the others still go ahead and stay. Use one allocation
        to take several things together or not at all, and separate awaits if one step depends on
        another.

        Raises:
            EffectFailed, ObservationFailed: The first refusal in argument order, once all have answered.
        """
        for h in handles:
            if not isinstance(h, EffectHandle):
                raise TypeError("ctx.all takes observables and actions. Await computes and agents one at a time")
            # A tool has a context of its own for the call that runs it.
            if (h.ctx.driver, h.ctx.id) != (self.driver, self.id):
                raise ProtocolError("handle belongs to a different execution")
        known = cast(tuple[EffectHandle, ...], handles)
        found = self._ask(pb.Input(wait=pb.Wait(token=self.id, handles=[h.id for h in known])))
        if found.HasField("unknown"):
            raise EffectUnknown(found.unknown)
        if found.HasField("refusal"):
            raise (ObservationFailed if found.observation_failed else EffectFailed)(found.refusal)
        return tuple(
            h.action.result.validate_json(raw, strict=True) for h, raw in zip(known, found.results, strict=True)
        )

    async def loop[S, I](self, fn: Loop[S, I], *, init: S, inputs: I) -> S:
        """Run a loop from app.loop until it returns Stop, and return its last state.

            total = await ctx.loop(add_page, init=0, inputs=job.id)

        List the loop in uses=, and not only what it reads. A change runs the step that read it again.
        Later steps run only if the state they get has changed.

        Args:
            init: The state that the first step gets.
            inputs: What every step gets unchanged. A step cannot see any other variable.
        """
        if fn.step not in self.fn.calls:
            raise ProtocolError(f"undeclared loop: add {fn.name} to uses=")
        end = await fn.run(self, encode(fn.state, init), encode(fn.inputs, inputs))
        return fn.state.validate_json(end.state, strict=True)

    async def _call(self, fn: Function, args: tuple, *, freeze: bool) -> Any:
        denied = f"undeclared call: add {fn.name} to uses="
        name = owned(self.driver.app.functions, fn, denied)
        if freeze and (fn.maintained or fn.committed):
            denied = f"cannot freeze {name}: it acts, so it has to keep reacting"
        # Filled in place, as in read.
        operation = pb.Input()
        request = operation.call
        request.token, request.fn, request.args, request.freeze = self.id, name, encode(fn.args, args), freeze
        transfer = self._advance(operation, denied)
        if isinstance(transfer, pb.Run):
            transfer = await Ctx(self.driver, transfer).execute()
        return fn.result.validate_json(self._resumed(transfer).value, strict=True)

    async def freeze[**P, R](self, fn: Compute[P, R], *args: P.args, **kwargs: P.kwargs) -> R:
        """Ask a compute or a read-only agent once and keep its first answer for this row.

            enough = await ctx.freeze(received, order.id, order.units)

        Later changes to what it read do not reach the caller. Use ctx.call to follow them. The answer
        belongs to these exact arguments, so add a revision to the arguments to ask again. It survives
        if the row goes away and comes back.

        A compute that lists actions cannot be frozen, because its holds have to keep following its answer.
        To freeze an observable, wrap it in a compute. Read permissions and other things that must be
        current outside the frozen call.
        """
        if kwargs:
            raise TypeError("pass arguments by position, so equal calls are equal questions")
        return await self._call(fn, args, freeze=True)

    def maintain[T, R](
        self, action: Action[T, R], value: T, *, promote_after: timedelta | None = None
    ) -> EffectHandle[R]:
        """Hold this for as long as the workflow asks for it, then undo it.

        Use commit for something that must stay. List the action in maintain=. An action needs an undo
        handler, and an allocation gives back what it took on its own.

        The hold ends when a later run no longer asks for it, or when the row leaves the view. If the
        target changes, the update handler changes the hold. Without that handler the workflow waits and
        the old hold stays. An allocation needs no handler and moves the difference. If the new amount
        does not fit, the old one stays held. If another workflow row holds the key, this waits.

        Await it for the receipt. Without an await it starts when the workflow returns or sleeps, and
        the workflow does not hear of a failure.

        Args:
            promote_after: Make the hold permanent after this long. The action must be in commit= too.

        Raises:
            EffectFailed: It was refused and nothing is held. If a rule or a short pool refused it, the
                engine tries again when the numbers change, and then runs the workflow again. If the
                provider refused it, that is final for this row and target. Catch it and return a
                result, because an exception that leaves a workflow ends the run without one.
            EffectUnknown: Nobody knows whether it happened. See Ctx.commit.
        """
        delay = None
        if promote_after is not None:
            delay = -((-promote_after) // timedelta(milliseconds=1))
        return self._declare("maintain", action, value, delay)

    def commit[T, R](self, action: Action[T, R], value: T) -> EffectHandle[R]:
        """Do this once and keep it, even if the workflow stops asking or its row goes away.

        Use maintain for something that should be undone when it is no longer wanted. List the action in
        commit=.

        The key of the action says what "once" means. All workflows share it, so a rerun or another
        workflow with the same key and target gets the first receipt and sends nothing. A different
        target for a used key never resolves, and the workflow waits. So the target must hold only what
        defines the request, and a new attempt needs a new key.

        If this row already holds the same target, the hold becomes permanent and nothing more is taken.
        If it holds another target for this key, the commit waits, so change the hold first.

        Await it for the receipt. Without an await it starts when the workflow returns or sleeps, and
        the workflow does not hear of a failure.

        Raises:
            EffectFailed: It was refused and nothing happened. That is final for this key. Catch it and
                return a result, because an exception that leaves a workflow ends the run without one.
            EffectUnknown: Nobody knows whether it happened. Leave this alone unless you want to publish
                something in the meantime. The workflow pauses, and goes on from here once a lookup
                handler or a person finds out.
        """
        return self._declare("commit", action, value)

    def _declare[T, R](self, kind: str, action: Action[T, R], value: T, delay: int | None = None) -> EffectHandle[R]:
        denied = f"unauthorized {kind}"
        name = owned(self.driver.app.actions, action, denied)
        if delay is not None:
            denied = f"promotion requires commit authority: list {name} in maintain= and commit="
        request = pb.Declare(
            token=self.id,
            action=name,
            target=encode(action.payload, value),
            maintain=kind == "maintain",
            promote_after_ms=delay,
        )
        return EffectHandle(self, action, self._ask(pb.Input(declare=request), denied).handle)

    def _compensate(self, inverse: Action, forward: EffectHandle) -> EffectHandle:
        """Ask for the reversal of a commit that this call obtained."""
        found = self._ask(pb.Input(compensate=pb.Compensate(token=self.id, handle=forward.id)))
        return EffectHandle(self, inverse, found.handle)

    def _enter_tool(self, tool: Grants, effects: Mapping[str, Mapping[str, Any]]) -> None:
        """Hold this call to the grants of one tool. effects is what the run of the agent has asked for so far."""
        remembered = {
            key: pb.Remembered(
                kind=effect["kind"],
                target=effect["target"],
                promote_after_ms=effect.get("promote_after_ms"),
                answer=pb.Answer(**{name: effect[name] for name in _TERMINALS if effect.get(name) is not None}),
            )
            for key, effect in effects.items()
        }
        function = tool.SerializeToString(deterministic=True)
        self._ask(pb.Input(enter_tool=pb.EnterTool(token=self.id, function=function, effects=remembered)))

    def _leave_tool(self) -> dict[str, Any]:
        """End the tool once everything that it asked for has an answer, however the tool ended.

        It returns every effect of the run. refusal and unknown are there if the tool never looked at one.
        """
        left = self._ask(pb.Input(leave_tool=pb.LeaveTool(token=self.id))).left
        effects = {
            key: {
                "kind": effect.kind,
                "target": effect.target,
                "promote_after_ms": effect.promote_after_ms if effect.HasField("promote_after_ms") else None,
                **dict.fromkeys(_TERMINALS),
                **_terminal(effect.answer),
            }
            for key, effect in left.effects.items()
        }
        missed = {name: getattr(left, name) for name in ("refusal", "unknown") if left.HasField(name)}
        return {"effects": effects, **missed}

    def _for_tool(self) -> "Ctx":
        """The context that a tool of this call gets. The core knows both by the same token."""
        return copy(self)

    async def sleep_until(self, when: datetime) -> None:
        """Go on at this time. Code after it runs only then.

            ctx.maintain(hold, order.id)
            await ctx.sleep_until(order.expires_at)
            ctx.commit(send_reminder, order.id)

        What the workflow asked for before it sleeps starts now. The row has no current result until the
        workflow returns. If something it read changes, it runs again and may never get here. The time
        must have a timezone.
        """
        self._ask(pb.Input(sleep=pb.Sleep(token=self.id, deadline_ms=epoch_ms(when))))

    def _decide(self, returned: Any) -> Transfer:
        """End a decision with what it returned. The core then asks for its rules."""
        result = self.fn.result
        proposal = returned if isinstance(returned, Proposal) else Proposal(returned)
        decide = pb.Decide(token=self.id, result=encode(result, proposal.value))
        if proposal.otherwise is not _UNSET:
            decide.otherwise = encode(result, proposal.otherwise)
        if proposal.deadline is not None:
            decide.deadline_ms = epoch_ms(proposal.deadline)
        if proposal.review is not None:
            decide.pending.CopyFrom(self._until(proposal.review))
        try:
            return self._advance(pb.Input(decide=decide))
        except Rejected as exc:
            if proposal.review is None or exc.code != pb.Rejected.CODE_INVALID_INPUT:
                raise
            raise ProtocolError(
                f"{exc}. A Review needs an outcome view listed in uses= and distinct labels on a decision "
                "without a page, and a result for expired if it has a timeout"
            ) from None

    def _until(self, review: Any) -> pb.Review:
        if (
            not isinstance(review, Review)
            or not isinstance(review.view, View)
            or self.driver.app.views.get(review.view.name) is not review.view
            or not isinstance(review.release, dict)
            or not all(isinstance(label, str) for label in (review.accept, *review.release))
        ):
            raise ProtocolError("expected a Review of a view of this app with text labels")
        return pb.Review(
            source=review.view.name,
            accept=review.accept,
            release={label: encode(self.fn.result, value) for label, value in review.release.items()},
            timeout_ms=review.timeout_ms,
        )

    async def execute(self) -> Transfer:
        """Run the function that this context belongs to. The engine uses this.

        It returns what the core does next, which is for the caller of the function.
        """
        stopped = self.driver.stopped
        try:
            value = self.fn.body(self, *self.fn.arguments(self.raw))
            if self.fn.final:
                return self._decide(value)
            result = await value
            # A body that caught Blocked can still return. The core then refuses its result.
            complete = pb.Complete(token=self.id, result=encode(self.fn.result, result))
            return self._advance(pb.Input(complete=complete))
        except Blocked:
            pass
        except Exception as exc:
            if self.id in stopped:
                # The suspension came first, so it stands.
                log.exception("Cleanup in %s failed", self.fn.name)
            elif self.driver.closed is not None:
                raise
            elif isinstance(exc, EffectUnknown) and (transfer := self._pause()):
                return transfer
            elif self.driver.rethrow:
                raise
            else:
                # Running it again on the same rows would fail again. The engine keeps the failure until one
                # of them changes, and the worker goes on with other jobs.
                log.exception("%s failed", self.fn.name)
                return self._advance(pb.Input(fail=pb.Fail(token=self.id, reason=blame(exc))))
        stopped.discard(self.id)
        return self._advance(pb.Input(unwound=pb.Unwound(token=self.id)))

    def _pause(self) -> Transfer | None:
        """Stop until an unknown outcome is settled. It is None if this call has seen no such outcome."""
        try:
            return self._advance(pb.Input(pause=pb.Pause(token=self.id)))
        except Rejected:
            return None


def _unwind(fn: str, stop: Callable[[], Any]):
    """Run the cleanup in the user's code. The error that led here stands, whatever goes wrong now."""
    try:
        stop()
    except Exception:
        log.exception("Cleanup in %s failed", fn)


class Transport(Protocol):
    """What a job needs of a WebSocket."""

    async def send(self, message: bytes, /) -> None: ...
    async def recv(self) -> str | bytes | None: ...


async def _job(driver: Driver, raw: str | bytes, transport: Transport, batch_size: int) -> None:
    """Run one assignment to its end. An error ends the session."""
    try:
        _, transfer = driver.receive(raw, batch_size)
        if isinstance(transfer, pb.RunProvider):
            result = await _handle(driver.app, transfer)
            frames, _ = driver.step(pb.Input(provider_result=result))
            for frame in frames:
                await transport.send(frame)
        else:
            assert isinstance(transfer, pb.Run), "an assignment runs a function or a provider"
            await _call_function(driver, transfer, transport)
    except BaseException as exc:
        driver.fail(exc)
        raise


async def _call_function(driver: Driver, call: pb.Run, transport: Transport) -> None:
    """Run a function in a greenlet, and do its input and output outside of it."""
    driver.switch = getcurrent().switch
    body = Ctx(driver, call).execute()

    def run() -> None:
        try:
            body.send(None)
            while True:
                # The code awaits something else, for example asyncio.sleep. Nothing would ever wake it.
                body.throw(ProtocolError("workflow code can suspend only through the SDK"))
        except StopIteration:
            return

    task = greenlet(run)
    try:
        asked = task.switch()
        while not task.dead:
            frames, waits = asked
            for frame in frames:
                await transport.send(frame)
            asked = task.switch(await transport.recv() if waits else None)
    except BaseException as exc:
        # The core refuses every operation from here on, so the user's code cannot ask for anything as it unwinds.
        driver.fail(exc)
        if not task.dead:
            _unwind(call.fn, task.throw)
        raise


KINDS = {
    pb.RunProvider.APPLY: "apply",
    pb.RunProvider.UPDATE: "update",
    pb.RunProvider.UNDO: "undo",
    pb.RunProvider.LOOKUP: "lookup",
}


async def _handle(app: Bindings, run: pb.RunProvider) -> pb.ProviderResult:
    """Run the handler that the core chose, with typed arguments."""
    if run.kind == pb.RunProvider.OBSERVE:
        observable = app.observables[run.name]
        args = observable.args.validate_json(run.args, strict=True)
        return await _outcome(run, observable.result, ObservationFailed, observable.body, args)
    action = app.actions[run.name]
    given: list[Any] = [KINDS[run.kind], ActionCtx(run.operation, run.owner, run.key)]
    if run.HasField("receipt"):
        given.append(action.result.validate_json(run.receipt, strict=True))
    if run.HasField("target"):
        given.append(action.payload.validate_json(run.target, strict=True))
    schema = action.outcome(run.kind == pb.RunProvider.UNDO)
    return await _outcome(run, schema, EffectFailed, action.invoke, given)


async def _outcome(
    run: pb.RunProvider,
    schema: TypeAdapter,
    refusal: type[Exception],
    call: Callable[..., Awaitable],
    args: Iterable[Any],
) -> pb.ProviderResult:
    """Call a handler and describe what came of it. The core decides what that means."""
    try:
        async with asyncio.timeout(run.timeout_ms / 1000):
            returned = await call(*args)
    except refusal as exc:
        return pb.ProviderResult(token=run.token, refusal=str(exc))
    except Retryable as exc:
        return pb.ProviderResult(token=run.token, retryable=str(exc))
    except EffectUnknown as exc:
        return pb.ProviderResult(token=run.token, unknown=str(exc))
    except TimeoutError:
        return pb.ProviderResult(token=run.token, timed_out=True)
    except Exception:
        # The error could hold anything, so only the log gets it.
        log.exception("Provider %s failed", run.name)
        return pb.ProviderResult(token=run.token, failed=True)
    value, usage = (returned.value, _units(returned.units)) if isinstance(returned, Measured) else (returned, None)
    try:
        return pb.ProviderResult(token=run.token, returned=encode(schema, value), usage=usage)
    except Exception:
        # Validators and serializers of the user's types can raise anything, and the handler is already done.
        log.exception("Provider %s returned an invalid value", run.name)
        return pb.ProviderResult(token=run.token, invalid=True, usage=usage)


def _units(units: Any) -> int:
    """The core takes only whole numbers, and -1 is no valid usage."""
    try:
        return integer(units)
    except ValueError:
        return -1


async def _work(bound: Bindings, code: str, batch_size: int, seat: Seat) -> None:
    """Be one worker, in the event loop of its thread. Every worker has its own clients and its own session."""
    for observable in bound.observables.values():
        if observable.start:
            observable.start()
    driver = Driver(bound, code=code)
    try:
        [hello] = driver.hello
        await seat.open(hello, driver.leave)
        # The runtime can close the connection as soon as it has the last frame. If the process heard of the end
        # only after that, it would take the job for an interrupted one.
        driver.done = lambda: seat.job(False)
        while True:
            raw = await seat.recv()
            seat.job(True)
            await _job(driver, raw, seat, batch_size)
    except Exception as exc:
        # The session is over. The runtime hears why, unless it has ended this worker itself.
        if not isinstance(exc, (Over, ConnectionClosed)):
            with suppress(Over, ConnectionClosed):
                for frame in driver.last:
                    await seat.send(frame)
        raise
    finally:
        driver.close()


async def serve(
    app: App,
    url: str,
    *,
    workers: int = 1,
    batch_size: int = 128,
    code: str | None = None,
    stop: asyncio.Event | None = None,
) -> None:
    """Be a worker process: run the jobs of a runtime until the connection ends.

    Each worker runs one job at a time. More of them share the connection, and each has its own thread and event
    loop, so that one that computes or blocks does not hold up the others for long. Only one thread at a time
    runs Python code. Start more processes for work that keeps a processor busy.

    code identifies what this process runs, such as a commit. The runtime refuses a worker that has the build of
    another one and other code. By default it is a hash of the files that define the handlers.

    Another worker takes the place of one that fails. serve raises if they keep failing, if the runtime refuses
    them or if the connection is lost.

    Set stop to leave without losing work. The workers finish the jobs that they have, get no other ones, and
    this returns. A cancellation ends them at once. The runtime then runs each job again on another worker, and
    an action that was under way has an unknown outcome.
    """
    if not 0 <= batch_size <= 1024:
        raise ValueError("batch_size must be between 0 and 1024")
    if not 1 <= workers <= MAX_WORKERS:
        raise ValueError(f"workers must be between 1 and {MAX_WORKERS}")
    # Every worker of this process runs what it has loaded, even if the files change later.
    bound = app.bindings
    work = partial(_work, bound, digest(bound) if code is None else code, batch_size)
    await Process(url, work, workers=workers, stop=stop).run()


def serve_until_stopped(
    app: App, url: str, *, workers: int = 1, batch_size: int = 128, code: str | None = None
) -> None:
    """Run some workers as the whole work of this process.

    The first SIGTERM or Ctrl+C lets the current jobs finish. The second one stops at once, and the process
    exits with the status of that signal.
    """

    async def run() -> None:
        stop, loop = asyncio.Event(), asyncio.get_running_loop()
        work = asyncio.create_task(serve(app, url, workers=workers, batch_size=batch_size, code=code, stop=stop))
        interrupted = 0

        def ask(number: int) -> None:
            nonlocal interrupted
            if stop.is_set():
                interrupted = number
                work.cancel()
                return
            stop.set()
            print("Stopping after the current job. Repeat to stop at once.", file=sys.stderr, flush=True)

        for number in (signal.SIGTERM, signal.SIGINT):
            # Windows has no such handlers, so there the first signal stops at once.
            with suppress(NotImplementedError):
                loop.add_signal_handler(number, ask, number)
        if workers > 1:
            watch(loop)
        try:
            await work
        except asyncio.CancelledError:
            if not interrupted:
                raise
            sys.exit(128 + interrupted)

    with leaving_threads_behind():
        asyncio.run(run())


class _Simulated:
    """A runtime for one job, which answers the batches of the worker with `exchange`."""

    def __init__(self, assignment: runtime.Frame, exchange: Exchange | None = None):
        self.pin = runtime.Frame(id=assignment.id, assignment=assignment.assignment)
        self.exchange = exchange
        self.reply: runtime.Frame | None = None
        # The finish or the outcome.
        self.end = runtime.Frame()

    async def send(self, message: bytes, /) -> None:
        frame = runtime.Frame.FromString(message)
        if self.exchange and frame.HasField("batch"):
            self.reply = await self.exchange(frame.batch)
        else:
            self.end = frame

    async def recv(self) -> bytes | None:
        if self.reply is None:
            return None
        reply = runtime.Frame()
        reply.CopyFrom(self.reply)
        reply.MergeFrom(self.pin)
        return reply.SerializeToString()


async def _simulate(
    app: Bindings, frame: runtime.Frame, exchange: Exchange | None = None, batch_size: int = 128
) -> runtime.Frame:
    """Run one job in a session of its own, and return the frame that ends it."""
    driver = Driver(app, rethrow=True)
    try:
        transport = _Simulated(frame, exchange)
        await _job(driver, frame.SerializeToString(), transport, batch_size)
        return transport.end
    finally:
        driver.close()


async def evaluate(
    app: App | Bindings, invoke: runtime.Invoke, exchange: Exchange, read_at: int = 0, batch_size: int = 128
) -> runtime.Finish:
    """Run a function without a connection. A test uses this. Without a time it reads at 1."""
    bound = app.bindings if isinstance(app, App) else app
    pin = runtime.AssignmentId(slot=1, epoch=read_at or 1)
    frame = runtime.Frame(id="1", assignment=pin, invoke=invoke)
    return (await _simulate(bound, frame, exchange, batch_size)).finish


async def perform(app: App | Bindings, frame: runtime.Frame) -> runtime.Outcome:
    """Run a handler without a connection, and report how it ended. A test uses this.

    It fills in the assignment and the key of an action if the frame has none.
    """
    kind = frame.WhichOneof("message")
    if kind not in ("act", "inquire", "observe"):
        raise ProtocolError("expected a request for a provider")
    bound = app.bindings if isinstance(app, App) else app
    pinned = runtime.Frame()
    pinned.CopyFrom(frame)
    pinned.id = frame.id or "1"
    pinned.assignment.slot = frame.assignment.slot or 1
    pinned.assignment.epoch = frame.assignment.epoch or 1
    if kind != "observe":
        act = pinned.act if kind == "act" else pinned.inquire
        action = bound.actions.get(act.action)
        if action and act.HasField("target") and not act.key:
            _, act.key = action.identify(act.target)
    return (await _simulate(bound, pinned)).outcome


# A lookup is a request like any other. The core tells them apart by their frames.
inquire = perform


async def call_provider(observable: Observable, *args: Any) -> runtime.Outcome:
    """Ask an observable without its app or a connection. A test uses this."""
    app = App("provider")
    app.observables[observable.name] = observable
    query = runtime.Query(name=observable.name, args=encode(observable.args, args))
    return await perform(app, runtime.Frame(observe=runtime.Observe(query=query)))
