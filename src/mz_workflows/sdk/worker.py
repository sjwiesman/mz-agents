"""A worker keeps only the values supplied for the current invocation."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, cast, overload

from greenlet import getcurrent, greenlet
from pydantic import BaseModel
from websockets.asyncio.client import connect

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import MAX_BATCH, MAX_FACTS, VERSION, ProtocolError, decode, reply
from mz_workflows.sdk.app import (
    Action,
    ActionCtx,
    App,
    Compute,
    Decision,
    EffectFailed,
    EffectUnknown,
    Function,
    Loop,
    View,
    Workflow,
    encode,
)
from mz_workflows.sdk.policy import Measured, Observable, ObservationFailed, Retryable, integer, milliseconds
from mz_workflows.sdk.spans import MAX_DEPTH, SPAN, Boundary, Continue, Span, Stop, scope

if TYPE_CHECKING:
    from mz_workflows.agents.tools import Effects

log = logging.getLogger(__name__)

Exchange = Callable[[pb.Batch], Awaitable[pb.Frame | None]]


class _Blocked(BaseException):
    pass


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

    def __init__(
        self,
        ctx: "Ctx",
        action: Action[Any, R] | Observable[..., R],
        request: pb.Query | pb.Fact,
    ):
        self.query = request if isinstance(request, pb.Query) else None
        self.id = ctx.batch.emit(request) if isinstance(request, pb.Fact) else 0
        self.ctx, self.action = ctx, action
        self.answer: pb.Answer | None = None

    @classmethod
    def answered(cls, ctx: "Ctx", action: Action[Any, R], answer: pb.Answer) -> "EffectHandle[R]":
        """A handle for something an earlier step of the same loop already declared and awaited. The engine
        uses this.
        """
        handle = cls.__new__(cls)
        handle.query, handle.id, handle.ctx, handle.action, handle.answer = None, -1, ctx, action, answer
        return handle

    def __await__(self):
        return self._one().__await__()

    def value(self) -> R:
        """The receipt or answer, once it has arrived. The engine uses this. Await the handle instead."""
        assert self.answer
        if self.answer.HasField("unknown"):
            self.ctx.doubted = True
            raise EffectUnknown(self.answer.unknown)
        if self.answer.HasField("refusal"):
            raise (ObservationFailed if self.query else EffectFailed)(self.answer.refusal)
        return self.action.result.validate_json(self.answer.result, strict=True)

    async def _one(self) -> R:
        return (await self.ctx.all(self))[0]


class Batch:
    """The sequence number of a declaration is its ID for the rest of the invocation."""

    def __init__(self, remaining: int, send: Callable[[pb.Batch], pb.Frame | None]):
        self.remaining, self.send = remaining, send
        self.count = 0
        self.active: set[tuple[str, str]] = set()
        self.pending = pb.Batch(first=1)

    def emit(self, fact: pb.Fact) -> int:
        if self.count >= MAX_FACTS:
            raise ProtocolError("invocation fact limit exceeded")
        if len(self.pending.facts) >= MAX_BATCH or self.pending.ByteSize() + fact.ByteSize() > 65536:
            self.flush()
        self.count += 1
        self.pending.facts.append(fact)
        return self.count

    def flush(self) -> pb.Frame | None:
        if not self.pending.facts:
            return None
        batch, self.pending = self.pending, pb.Batch(first=self.count + 1)
        return self.send(batch)

    def ask(self, fact: pb.Fact) -> pb.Frame:
        self.emit(fact)
        answer = self.flush()
        if answer is None:
            raise ProtocolError("missing lookup response")
        return answer


class ReadCtx:
    """What every function can do: read.

    A decision takes this. Everything else takes Ctx, which adds calls and changes. A tool that only
    reads rows can ask for this one.
    """

    access: ClassVar[int] = 0

    def __init__(self, fn: Function, raw: str, read_at: int, batch: Batch, span: Span | None = None):
        self.fn, self.raw, self.span = fn, raw, span
        self.batch = batch
        self.names: set[str] = set()
        self._read_at = read_at
        self.reads: dict[tuple[str, str], pb.Values] = {}
        self.computed: dict[tuple[str, str], tuple[pb.Reference, str]] = {}
        self.end = pb.End(suspended=True)
        self.effects: Effects | None = None
        self.doubted = False

    def pause(self, exc: EffectUnknown):
        """Stop until somebody settles the outcome that this call read. The engine uses this.

        Any other exception is a mistake.
        """
        if not self.doubted:
            raise exc
        self.end.paused = True

    @staticmethod
    def remember(cache: dict, key, value):
        """Keep a bounded number of parsed values. The engine uses this."""
        if len(cache) >= 128:
            del cache[next(iter(cache))]
        cache[key] = value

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
        if not any(source is v for v in self.fn.reads):
            raise ProtocolError(f"undeclared view: add {getattr(source, 'name', source)!r} to uses=")
        name = source.name if isinstance(source, View) else source.source
        values = self.reads.get((name, key))
        if values is None:
            query = pb.Fetch(fn=self.fn.name, source=name, key=key)
            values = self.batch.ask(pb.Fact(fetch=query)).values
            self.remember(self.reads, (name, key), values)
        else:
            self.batch.emit(pb.Fact(reread=values.read_id))
        if values.blocked:
            raise _Blocked()
        if not values.HasField("payload"):
            return None
        if isinstance(source, View):
            return source.model.model_validate_json(values.payload, strict=True)
        return (source.element or source.result).validate_json(values.payload, strict=True)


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
        if self.fn.final:
            raise ProtocolError("a decision cannot depend on the clock")
        return self._read_at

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
            if not any(fn is o for o in self.fn.observes):
                raise ProtocolError(f"unauthorized observation: add {fn.name} to uses=")
            return EffectHandle(self, fn, pb.Query(name=fn.name, args=encode(fn.args, args)))
        return self._call(fn, args, step=False)

    async def all(self, *handles: Awaitable) -> tuple:
        """Wait for several observables and actions together, and return their answers in order.

            rate, slot = await ctx.all(ctx.call(exchange_rate, "EUR"), ctx.maintain(hold_dock, want))

        They are independent. If one is refused, the others still go ahead and stay. Use one allocation
        to take several things together or not at all, and separate awaits if one step depends on
        another.

        Raises:
            EffectFailed, ObservationFailed: The first refusal in argument order, once all have answered.
        """
        effects = {}
        queries = {}
        for h in handles:
            if not isinstance(h, EffectHandle):
                raise TypeError("ctx.all takes observables and actions. Await computes and agents one at a time")
            if h.ctx is not self:
                raise ProtocolError("handle belongs to a different execution")
            if h.answer:
                continue
            if isinstance(h.query, pb.Query):
                queries[h.query.name, h.query.args] = h.query
            else:
                effects[h.id] = h
        known = cast(tuple[EffectHandle, ...], handles)
        if effects or queries:
            fetch = pb.Fetch(fn=self.fn.name, effects=effects, observations=queries.values())
            values = self.batch.ask(pb.Fact(fetch=fetch)).values
            answers = dict(zip(effects, values.answers, strict=True))
            observations = dict(zip(queries, values.observations, strict=True))
            if any(not a.WhichOneof("terminal") for a in (*answers.values(), *observations.values())):
                raise _Blocked()
            for h in known:
                if not h.answer:
                    query = h.query
                    h.answer = observations[query.name, query.args] if isinstance(query, pb.Query) else answers[h.id]
        return tuple(h.value() for h in known)

    async def loop[S, I](self, fn: Loop[S, I], *, init: S, inputs: I, name: str | None = None) -> S:
        """Run a loop from app.loop until it returns Stop, and return its last state.

            total = await ctx.loop(add_page, init=0, inputs=job.id)

        List the loop in uses=, and not only what it reads. A change runs the step that read it again.
        Later steps run only if the state they get has changed.

        Args:
            init: The state that the first step gets.
            inputs: What every step gets unchanged. A step cannot see any other variable.
            name: Needed only to run the same loop twice in one function.
        """
        name = fn.name if name is None else name
        if self.fn.loops.get(fn.name) is not fn:
            raise ProtocolError(f"undeclared loop: add {fn.name} to uses=")
        if not isinstance(name, str) or not name or name in self.names:
            raise ValueError("expected a unique nonempty loop name")
        self.names.add(name)
        path, depth = scope(SPAN if self.span else self.fn.name, self.raw, self.fn.driver is not None)
        if depth > MAX_DEPTH:
            raise ValueError("loop nesting limit exceeded")
        initial = encode(fn.state, init)
        span = Span(self.fn.name, fn.name, path, name, initial, encode(fn.inputs, inputs), depth, 0, 1, initial)
        while True:
            boundary = await self._span(span)
            if boundary is None:
                raise _Blocked()
            if boundary.stopped:
                return fn.state.validate_json(boundary.state, strict=True)
            span = span.following(boundary)

    async def _span(self, span: Span) -> Boundary | None:
        # Consecutive ranges double in width, so a change reruns few of them.
        raw = span.encode()
        found = self.batch.ask(pb.Fact(lookup=pb.Lookup(caller=self.fn.name, fn=SPAN, args=raw))).found
        if found.HasField("result"):
            return Boundary.decode(found.result)
        return await Ctx(self.fn, raw, self._read_at, self.batch, span).range()

    async def _call(self, fn: Function, args: tuple, *, step: bool) -> Any:
        if fn not in self.fn.calls:
            raise ProtocolError(f"undeclared call: add {fn.name} to uses=")
        raw = encode(fn.args, args)
        key = (fn.name, raw)
        if not step and key in self.computed:
            reference, value = self.computed[key]
            self.batch.emit(pb.Fact(repeat=reference))
        else:
            request = pb.Lookup(caller=self.fn.name, fn=fn.name, args=raw, step=step)
            found = self.batch.ask(pb.Fact(lookup=request)).found
            if found.HasField("result"):
                value = found.result
            elif self.batch.remaining == 0:
                # The engine starts a later run at this call, so a long computation continues there.
                self.batch.emit(pb.Fact(end=pb.End(gap=True)))
                raise _Blocked()
            else:
                self.batch.remaining -= 1
                value = await Ctx(fn, raw, self._read_at, self.batch).execute()
                if value is None:
                    raise _Blocked()
            if step and not found.sealed:
                self.end.step = True
                raise _Blocked()
            if not step:
                self.remember(self.computed, key, (found.reference, value))
        return fn.result.validate_json(value, strict=True)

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
        if fn.maintained or fn.committed:
            raise ProtocolError(f"cannot freeze {fn.name}: it acts, so it has to keep reacting")
        return await self._call(fn, args, step=True)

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
            if not self.fn.allows(action, "commit"):
                raise ProtocolError("promotion requires commit authority")
            delay = integer(-((-promote_after) // timedelta(milliseconds=1)), minimum=1)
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
        spec = self.fn.loops[self.span.transition] if self.span else self.fn
        if not self.fn.allows(action, kind) or action not in (
            spec.maintained if kind == "maintain" else spec.committed
        ):
            raise ProtocolError(f"unauthorized {kind}")
        raw = encode(action.payload, value)

        def declare() -> EffectHandle[R]:
            declaration = pb.Declaration(action=action.name, payload=raw, kind=kind, promote_after_ms=delay)
            return EffectHandle(self, action, pb.Fact(declare=declaration))

        return self.effects.declare(self, action, kind, raw, declare) if self.effects else declare()

    async def sleep_until(self, when: datetime) -> None:
        """Go on at this time. Code after it runs only then.

            ctx.maintain(hold, order.id)
            await ctx.sleep_until(order.expires_at)
            ctx.commit(send_reminder, order.id)

        What the workflow asked for before it sleeps starts now. The row has no current result until the
        workflow returns. If something it read changes, it runs again and may never get here. The time
        must have a timezone.
        """
        deadline = epoch_ms(when)
        if self.read_at < deadline:
            self.end.deadline_ms = deadline
            raise _Blocked()

    def _final(self, returned: Any) -> tuple[str, pb.Final]:
        """The wire form of a decision. The runtime supplies the keys."""
        fn = self.fn
        proposal = returned if isinstance(returned, Proposal) else Proposal(returned)
        if (proposal.otherwise is not _UNSET) != (fn.rules.policy is not None):
            raise ProtocolError("return a Proposal with otherwise exactly when the decision has rules")
        if proposal.deadline is not None and fn.rules.policy is None:
            raise ProtocolError("a deadline needs rules to wait for")
        review = proposal.review
        if review is not None and (
            not isinstance(review, Review)
            or not isinstance(review.view, View)
            or not isinstance(review.release, dict)
            or fn.inputs().get(review.view.name) is not review.view
            or not fn.allows_pending(review.view.name, review.accept, review.release, review.timeout_ms)
        ):
            raise ProtocolError(
                "expected a Review with an outcome view listed in uses= and distinct labels on a decision "
                "without a page, and a result for expired if it has a timeout"
            )
        raw = encode(fn.result, proposal.value)
        final = pb.Final(result=raw)
        if proposal.otherwise is not _UNSET:
            final.otherwise = encode(fn.result, proposal.otherwise)
        if proposal.deadline is not None:
            # Any time in the past means the same thing, and zero on the wire means no deadline.
            final.deadline_ms = max(epoch_ms(proposal.deadline), 1)
        if review:
            final.pending.CopyFrom(
                pb.Until(
                    source=review.view.name,
                    accept=review.accept,
                    release={k: encode(fn.result, v) for k, v in review.release.items()},
                    timeout_ms=review.timeout_ms,
                )
            )
        return raw, final

    async def range(self) -> Boundary | None:
        """Run a range of loop steps. The engine uses this."""
        span = self.span
        assert span
        answer = None
        if self.batch.remaining == 0 and (span.width > 1 or self.batch.count):
            self.end.gap = True
        elif span.width == 1:
            self.batch.remaining = max(0, self.batch.remaining - 1)
            spec = self.fn.loops[span.transition]
            state = spec.state.validate_json(span.state, strict=True)
            inputs = spec.inputs.validate_json(span.inputs, strict=True)
            try:
                control = await spec.body(self, span.lo, state, inputs)
            except _Blocked:
                pass
            except EffectUnknown as exc:
                self.pause(exc)
            else:
                if type(control) not in (Continue, Stop):
                    raise ValueError("a loop must return Continue or Stop")
                answer = Boundary(isinstance(control, Stop), span.lo + 1, encode(spec.state, control.state))
                self.end.transition.CopyFrom(pb.Transition(stopped=answer.stopped, end=answer.end, state=answer.state))
        else:
            answer = await self._span(span.half())
            if answer and not answer.stopped:
                answer = await self._span(span.half(answer))
            self.end.composed = answer is not None
        self.batch.emit(pb.Fact(end=self.end))
        return answer

    async def execute(self) -> str | None:
        """Run the function that this context belongs to. The engine uses this."""
        raw, question = None, (self.fn.name, self.raw)
        if question in self.batch.active:
            raise ProtocolError(f"{self.fn.name} calls itself with the same arguments")
        self.batch.active.add(question)
        try:
            value = self.fn.body(self, *self.fn.arguments(self.raw))
            if self.fn.final:
                raw, final = self._final(value)
                self.end.final.CopyFrom(final)
            else:
                value = await value
                raw = self.end.result = encode(self.fn.result, value)
        except _Blocked:
            pass
        except EffectUnknown as exc:
            self.pause(exc)
        self.batch.active.discard(question)
        self.batch.emit(pb.Fact(end=self.end))
        return raw


async def evaluate(
    app: App, invoke: pb.Invoke, exchange: Exchange, read_at: int = 0, batch_size: int = 128
) -> pb.Finish:
    span = Span.decode(invoke.args) if invoke.fn == SPAN else None
    fn = app.functions[span.base if span else invoke.fn]
    batch = Batch(batch_size, getcurrent().switch)
    ctx = Ctx(fn, invoke.args, read_at, batch, span)
    body = ctx.range() if span else ctx.execute()

    def execute():
        try:
            body.send(None)
        except StopIteration:
            batch.flush()
            return
        body.close()
        raise ProtocolError("workflow code can suspend only through the SDK")

    task = greenlet(execute)
    try:
        request = task.switch()
        while not task.dead:
            request = task.switch(await exchange(request))
    finally:
        if not task.dead:
            task.throw()
    return pb.Finish(count=batch.count)


async def perform(app: App, frame: pb.Frame) -> pb.Outcome:
    request = frame.act
    action = app.actions[request.action]
    return await call_provider(
        action,
        ActionCtx(request.operation, request.owner, request.key),
        action.payload.validate_json(request.target, strict=True) if request.HasField("target") else None,
        action.payload.validate_json(request.previous, strict=True) if request.HasField("previous") else None,
        action.result.validate_json(request.receipt, strict=True) if request.HasField("receipt") else None,
    )


async def inquire(app: App, frame: pb.Frame) -> pb.Outcome:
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
    for provider in app.observables.values():
        if provider.start:
            provider.start()
    async with connect(url, max_size=8 << 20) as socket:
        await socket.send(pb.Frame(hello=pb.Hello(manifest=app.manifest, version=VERSION)).SerializeToString())
        async for raw in socket:
            pin = decode(raw, "invoke", "act", "observe", "inquire")
            if pin.assignment.slot <= 0 or pin.assignment.epoch <= 0:
                raise ProtocolError("invalid assignment")
            if pin.HasField("observe"):
                query = pin.observe.query
                provider = app.observables[query.name]
                args = provider.args.validate_json(query.args, strict=True)
                await socket.send(reply(pin, outcome=await call_provider(provider, *args)))
                continue
            if pin.HasField("act"):
                await socket.send(reply(pin, outcome=await perform(app, pin)))
                continue
            if pin.HasField("inquire"):
                await socket.send(reply(pin, outcome=await inquire(app, pin)))
                continue

            async def exchange(request: pb.Batch, pin=pin) -> pb.Frame | None:
                await socket.send(reply(pin, batch=request))
                match request.facts[-1].WhichOneof("site"):
                    case "fetch":
                        return decode(await socket.recv(), "values", pin=pin)
                    case "lookup":
                        return decode(await socket.recv(), "found", pin=pin)
                return None

            try:
                result = await evaluate(app, pin.invoke, exchange, pin.assignment.epoch, batch_size)
            except Exception as exc:  # noqa: BLE001
                await socket.send(reply(pin, failure=type(exc).__name__))
            else:
                await socket.send(reply(pin, finish=result))
