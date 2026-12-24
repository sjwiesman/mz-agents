"""Run Python functions for the core, which decides what each of their requests means.

The core works with names, numbers and canonical JSON. This module has the objects, types, policies
and code behind them. It turns the events of the core into values and exceptions, and carries its
batches over a WebSocket. It keeps only the values supplied for the current invocation.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, cast, overload

from greenlet import getcurrent, greenlet
from pydantic import BaseModel
from websockets.asyncio.client import connect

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
from mz_workflows.sdk.export import Bindings
from mz_workflows.sdk.loops import Loop
from mz_workflows.sdk.policy import Measured, Observable, ObservationFailed, Retryable, RuleSet, integer, milliseconds
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import VERSION, ProtocolError, decode, reply
from mz_workflows_contracts.rules_pb2 import Rules
from mz_workflows_core import events
from mz_workflows_core.batch import answer_kind
from mz_workflows_core.invocation import Invocation

if TYPE_CHECKING:
    from mz_workflows.agents.tools import Effects

log = logging.getLogger(__name__)

Exchange = Callable[[pb.Batch], Awaitable[pb.Frame | None]]


class _Blocked(BaseException):
    """Unwinds a call that cannot go on, past any `except Exception` in the user's code.

    Code that catches it anyway gets it again from the next use of its context.
    """


_UNSET: Any = object()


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
    def answer(self) -> pb.Answer | None:
        """What came of it, if that is known yet. The engine uses this. Await the handle instead."""
        return self.ctx.driver.core.answer(self.ctx.id, self.id)

    def __await__(self):
        return self._one().__await__()

    async def _one(self) -> R:
        return (await self.ctx.all(self))[0]


class Driver:
    """Send what the core has staged, and bring back what it asked for.

    User code runs in a greenlet, so that a plain ctx.read can wait. `switch` gives a batch to
    `evaluate` and returns with the reply, or None if the batch has none.
    """

    def __init__(self, app: Bindings, core: Invocation, switch: Callable[[pb.Batch], pb.Frame | None]):
        self.app, self.core, self.switch = app, core, switch

    def send(self) -> pb.Frame | None:
        answer = None
        while batch := self.core.take():
            answer = self.switch(batch)
        return answer

    def settle(self, event: events.Event | None) -> events.Event:
        """The event of a command. A command without one has asked the runtime."""
        answer = self.send()
        return self.core.receive(answer) if event is None else event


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

    def __init__(self, driver: Driver, call: events.Enter):
        self.driver, self.id = driver, call.call
        self.fn, self.raw = driver.app.functions[call.fn], call.args
        self.effects: Effects | None = None

    @property
    def core(self) -> Invocation:
        """The core, for a call that can still go on. One that has to stop unwinds again. The engine uses this."""
        if self.driver.core.stopped(self.id):
            raise _Blocked()
        return self.driver.core

    def _settle(self, event: events.Event | None) -> Any:
        """The event of a command, unless it says that this call has to stop."""
        found = self.driver.settle(event)
        if isinstance(found, events.Blocked):
            raise _Blocked()
        return found

    @overload
    def read[M: BaseModel](self, source: View[M], key: str) -> M | None: ...
    @overload
    def read[R](self, source: Workflow[R] | Decision[R], key: str) -> R | None: ...
    def read(self, source: Any, key: str) -> Any:
        """Get the row of a view, or the result of a workflow or decision, at this key.

        It returns None if there is none. List the source in uses=. The function runs again when the
        answer changes, and also when a missing row appears.

            terms = ctx.read(customers, order.customer)

        A workflow that has the row but no result yet makes this wait. A decision that is not made yet
        reads as None, and so does a result that is itself None.
        """
        if not isinstance(key, str):
            raise TypeError("keys must be text")
        app = self.driver.app
        known = app.views if isinstance(source, View) else app.functions
        owned(known, source, f"undeclared view: add {getattr(source, 'name', source)!r} to uses=")
        name = source.name if isinstance(source, View) else source.source
        payload = self._settle(self.core.read(self.id, name, key)).payload
        if payload is None:
            return None
        if isinstance(source, View):
            return source.model.model_validate_json(payload, strict=True)
        return (source.element or source.result).validate_json(payload, strict=True)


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
        return self.core.clock(self.id)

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
                it, because an exception that leaves a workflow stops the runtime.
        """
        if kwargs:
            raise TypeError("pass arguments by position, so equal calls are equal questions")
        if isinstance(fn, Observable):
            name = owned(self.driver.app.observables, fn, f"unauthorized observation: add {fn.name} to uses=")
            return EffectHandle(self, fn, self.core.observe(self.id, name, encode(fn.args, args)))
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
            if h.ctx is not self:
                raise ProtocolError("handle belongs to a different execution")
        known = cast(tuple[EffectHandle, ...], handles)
        ids = [h.id for h in known]
        rules = [self._question_rules(name, raw) for name, raw in self.core.questions(self.id, ids)]
        found = self._settle(self.core.wait(self.id, ids, rules))
        if isinstance(found, events.Unknown):
            raise EffectUnknown(found.reason)
        if isinstance(found, events.Refused):
            raise (ObservationFailed if found.observation else EffectFailed)(found.reason)
        return tuple(
            h.action.result.validate_json(raw, strict=True) for h, raw in zip(known, found.results, strict=True)
        )

    def _rules(self, of: RuleSet, arguments: Callable[[], tuple]) -> Rules | None:
        """Rules see their arguments as the runtime does, whatever the caller did to its own objects."""
        return self.driver.app.request_rules(of, *arguments()) if of.policy else None

    def _question_rules(self, name: str, raw: str) -> Rules | None:
        observable = self.driver.app.observables[name]
        return self._rules(observable.rules, lambda: observable.args.validate_json(raw, strict=True))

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
        state, given = encode(fn.state, init), encode(fn.inputs, inputs)
        # Each part is as wide as everything before it, so the caller of a long loop makes few calls.
        stopped, lo, width = False, 0, 1
        while not stopped:
            stopped, lo, state = await fn.run(self, lo, width, state, given)
            width = lo
        return fn.state.validate_json(state, strict=True)

    async def _call(self, fn: Function, args: tuple, *, freeze: bool) -> Any:
        name = owned(self.driver.app.functions, fn, f"undeclared call: add {fn.name} to uses=")
        event = self._settle(self.core.call(self.id, name, encode(fn.args, args), freeze=freeze))
        if isinstance(event, events.Enter):
            event = self._settle(await Ctx(self.driver, event).execute())
        return fn.result.validate_json(event.value, strict=True)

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
                result, because an exception that leaves a workflow stops the runtime.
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
                return a result, because an exception that leaves a workflow stops the runtime.
            EffectUnknown: Nobody knows whether it happened. Leave this alone unless you want to publish
                something in the meantime. The workflow pauses, and goes on from here once a lookup
                handler or a person finds out.
        """
        return self._declare("commit", action, value)

    def _declare[T, R](self, kind: str, action: Action[T, R], value: T, delay: int | None = None) -> EffectHandle[R]:
        name = owned(self.driver.app.actions, action, f"unauthorized {kind}")
        self.core.authorize(self.id, name, kind, delay)
        raw = encode(action.payload, value)

        def declare() -> EffectHandle[R]:
            rules = self._rules(action.rules, lambda: (action.payload.validate_json(raw, strict=True),))
            handle = self.core.declare(self.id, name, kind, raw, promote_after_ms=delay, rules=rules)
            self.driver.send()
            return EffectHandle(self, action, handle)

        return self.effects.declare(self, action, kind, raw, declare) if self.effects else declare()

    def _compensate(self, inverse: Action, forward: EffectHandle) -> EffectHandle:
        """Ask for the reversal of a commit that this call obtained."""
        handle = self.core.compensate(self.id, forward.id)
        self.driver.send()
        return EffectHandle(self, inverse, handle)

    def _recall[R](self, action: Action[Any, R], answer: pb.Answer) -> EffectHandle[R]:
        """A handle for something that an earlier step of the same loop declared and awaited."""
        return EffectHandle(self, action, self.core.recall(self.id, answer))

    async def sleep_until(self, when: datetime) -> None:
        """Go on at this time. Code after it runs only then.

            ctx.maintain(hold, order.id)
            await ctx.sleep_until(order.expires_at)
            ctx.commit(send_reminder, order.id)

        What the workflow asked for before it sleeps starts now. The row has no current result until the
        workflow returns. If something it read changes, it runs again and may never get here. The time
        must have a timezone.
        """
        if self.core.sleep(self.id, epoch_ms(when)):
            raise _Blocked()

    def _final(self, returned: Any) -> pb.Final:
        """The wire form of a decision. The runtime supplies the keys."""
        fn = self.fn
        proposal = returned if isinstance(returned, Proposal) else Proposal(returned)
        final = pb.Final(result=encode(fn.result, proposal.value))
        if proposal.otherwise is not _UNSET:
            final.otherwise = encode(fn.result, proposal.otherwise)
        if proposal.deadline is not None:
            final.deadline_ms = epoch_ms(proposal.deadline)
        if proposal.review is not None:
            final.pending.CopyFrom(self._until(proposal.review))
        rules = self._rules(fn.rules, lambda: fn.arguments(self.raw))
        if rules is not None:
            final.rules.CopyFrom(rules)
        return final

    def _until(self, review: Any) -> pb.Until:
        if (
            not isinstance(review, Review)
            or not isinstance(review.view, View)
            or self.driver.app.views.get(review.view.name) is not review.view
            or not isinstance(review.release, dict)
            or not all(isinstance(label, str) for label in (review.accept, *review.release))
        ):
            raise ProtocolError("expected a Review of a view of this app with text labels")
        return pb.Until(
            source=review.view.name,
            accept=review.accept,
            release={label: encode(self.fn.result, value) for label, value in review.release.items()},
            timeout_ms=review.timeout_ms,
        )

    async def execute(self) -> events.Event:
        """Run the function that this context belongs to. The engine uses this."""
        core = self.driver.core
        try:
            value = self.fn.body(self, *self.fn.arguments(self.raw))
            if self.fn.final:
                return self.core.decide(self.id, self._final(value))
            result = await value
            # A body that caught _Blocked can still return. self.core raises it again before the result counts.
            return self.core.complete(self.id, encode(self.fn.result, result))
        except _Blocked:
            pass
        except Exception as exc:
            if core.stopped(self.id):
                # The suspension came first, so it stands.
                log.exception("Cleanup in %s failed", self.fn.name)
            # EffectUnknown is a mistake if this call has seen no unknown outcome.
            elif not (isinstance(exc, EffectUnknown) and core.pause(self.id)):
                raise
        return core.suspend(self.id)


def _unwind(fn: str, stop: Callable[[], Any]):
    """Run the cleanup in the user's code. The error that led here stands, whatever goes wrong now."""
    try:
        stop()
    except Exception:
        log.exception("Cleanup in %s failed", fn)


async def evaluate(
    app: App | Bindings, invoke: pb.Invoke, exchange: Exchange, read_at: int = 0, batch_size: int = 128
) -> pb.Finish:
    bound = app.bindings if isinstance(app, App) else app
    core = Invocation(bound.names, invoke.fn, invoke.args, read_at=read_at, budget=batch_size)
    driver = Driver(bound, core, getcurrent().switch)
    body = Ctx(driver, core.root).execute()

    def run() -> events.Event:
        try:
            body.send(None)
        except StopIteration as done:
            return driver.settle(done.value)
        core.close()
        _unwind(invoke.fn, body.close)
        raise ProtocolError("workflow code can suspend only through the SDK")

    task = greenlet(run)
    try:
        found = task.switch()
        while not task.dead:
            found = task.switch(await exchange(found))
    except BaseException:
        # The core refuses every command from here on, so the user's code cannot ask for anything as it unwinds.
        core.close()
        if not task.dead:
            _unwind(invoke.fn, task.throw)
        raise
    return pb.Finish(count=found.count)


async def perform(app: App | Bindings, frame: pb.Frame) -> pb.Outcome:
    request = frame.act
    action = app.actions[request.action]
    return await call_provider(
        action,
        ActionCtx(request.operation, request.owner, request.key),
        action.payload.validate_json(request.target, strict=True) if request.HasField("target") else None,
        action.payload.validate_json(request.previous, strict=True) if request.HasField("previous") else None,
        action.result.validate_json(request.receipt, strict=True) if request.HasField("receipt") else None,
    )


async def inquire(app: App | Bindings, frame: pb.Frame) -> pb.Outcome:
    """Ask the provider what became of an operation that this worker or another one sent."""
    request = frame.inquire
    action = app.actions[request.action]
    assert action.finder
    outcome = await call_provider(
        action,
        ActionCtx(request.operation, request.owner, request.key),
        action.payload.validate_json(request.target, strict=True),
        invoke=action.finder,
    )
    # The usage was settled with the call. A lookup that could not run is asked again.
    outcome.ClearField("usage")
    return pb.Outcome(unknown=outcome.retryable) if outcome.HasField("retryable") else outcome


async def call_provider(provider: Action | Observable, *args: Any, invoke: Callable | None = None) -> pb.Outcome:
    invoke = invoke or (provider.invoke if isinstance(provider, Action) else provider.body)
    try:
        async with asyncio.timeout(provider.timeout_ms / 1000):
            receipt = await invoke(*args)
    except Retryable as exc:
        return pb.Outcome(retryable=str(exc))
    except (EffectFailed, ObservationFailed) as exc:
        if isinstance(provider, Observable) != isinstance(exc, ObservationFailed):
            return pb.Outcome(unknown=type(exc).__name__)
        return pb.Outcome(refusal=str(exc))
    except EffectUnknown as exc:
        return pb.Outcome(unknown=str(exc) or "the outcome is unknown")
    except TimeoutError:
        return pb.Outcome(unknown=f"no answer within {provider.timeout_ms / 1000:g} seconds")
    except Exception as exc:
        # A transport or handler failure gives no evidence of non-delivery. The message could hold
        # anything, so only the log gets it.
        log.exception("Provider %s failed", provider.name)
        return pb.Outcome(unknown=type(exc).__name__)
    schema = provider.outcome(args[1] is None) if isinstance(provider, Action) else provider.result
    value, usage = (receipt.value, integer(receipt.units)) if isinstance(receipt, Measured) else (receipt, None)
    try:
        return pb.Outcome(result=encode(schema, value), usage=usage)
    except ValueError:
        if isinstance(provider, Observable):
            raise
        # The write happened, and what came back is not a receipt.
        log.exception("Action %s returned an invalid receipt", provider.name)
        return pb.Outcome(unknown="the receipt was invalid", usage=usage)


async def serve(app: App, url: str, *, batch_size: int = 128) -> None:
    if not 0 <= batch_size <= 1024:
        raise ValueError("batch_size must be between 0 and 1024")
    bound = app.bindings
    for provider in bound.observables.values():
        if provider.start:
            provider.start()
    async with connect(url, max_size=8 << 20) as socket:
        await socket.send(pb.Frame(hello=pb.Hello(manifest=bound.fingerprint, version=VERSION)).SerializeToString())
        async for raw in socket:
            pin = decode(raw, "invoke", "act", "observe", "inquire")
            if pin.assignment.slot <= 0 or pin.assignment.epoch <= 0:
                raise ProtocolError("invalid assignment")
            if pin.HasField("observe"):
                query = pin.observe.query
                provider = bound.observables[query.name]
                args = provider.args.validate_json(query.args, strict=True)
                await socket.send(reply(pin, outcome=await call_provider(provider, *args)))
                continue
            if pin.HasField("act"):
                await socket.send(reply(pin, outcome=await perform(bound, pin)))
                continue
            if pin.HasField("inquire"):
                await socket.send(reply(pin, outcome=await inquire(bound, pin)))
                continue

            async def exchange(batch: pb.Batch, pin=pin) -> pb.Frame | None:
                await socket.send(reply(pin, batch=batch))
                kind = answer_kind(batch)
                return decode(await socket.recv(), kind, pin=pin) if kind else None

            try:
                result = await evaluate(bound, pin.invoke, exchange, pin.assignment.epoch, batch_size)
            except Exception as exc:  # noqa: BLE001
                await socket.send(reply(pin, failure=type(exc).__name__))
            else:
                await socket.send(reply(pin, finish=result))
