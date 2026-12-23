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
    Decision,
    EffectFailed,
    EffectUnknown,
    Function,
    Helper,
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
    """The first matching outcome keyed by admission ID accepts or releases the proposed value.

    With a timeout the engine gives up that long after it admits the value, and publishes the
    one released for the label expired. A vote at that same moment comes too late.
    """

    view: View
    accept: str
    release: dict[str, T]
    timeout: timedelta | None = None

    @property
    def timeout_ms(self) -> int | None:
        return None if self.timeout is None else milliseconds(self.timeout)


@dataclass(frozen=True)
class Proposal[T]:
    """Return this from a decision whose rules or reviewer have a say.

    The engine publishes otherwise if a rule refuses the value. A decision still waiting for
    its rules at the deadline gets otherwise too.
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
    """A declaration can be awaited repeatedly within the same execution."""

    def __init__(
        self,
        ctx: "HelperCtx",
        action: Action[Any, R] | Observable[..., R],
        request: pb.Query | pb.Fact,
    ):
        self.query = request if isinstance(request, pb.Query) else None
        self.id = ctx.batch.emit(request) if isinstance(request, pb.Fact) else 0
        self.ctx, self.action = ctx, action
        self.answer: pb.Answer | None = None

    @classmethod
    def answered(cls, ctx: "HelperCtx", action: Action[Any, R], answer: pb.Answer) -> "EffectHandle[R]":
        """A handle for something an earlier step of the same loop already declared and awaited."""
        handle = cls.__new__(cls)
        handle.query, handle.id, handle.ctx, handle.action, handle.answer = None, -1, ctx, action, answer
        return handle

    def __await__(self):
        return self._one().__await__()

    def value(self) -> R:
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
    """What every function can do."""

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
        """Stop until somebody settles the outcome this call read. Any other exception is a mistake."""
        if not self.doubted:
            raise exc
        self.end.paused = True

    @staticmethod
    def remember(cache: dict, key, value):
        if len(cache) >= 128:
            del cache[next(iter(cache))]
        cache[key] = value

    @overload
    def read[M: BaseModel](self, source: View[M], key: str) -> M | None: ...
    @overload
    def read[R](self, source: Workflow[R] | Decision[R], key: str) -> R | None: ...
    def read(self, source: Any, key: str) -> Any:
        """The row of a view or the result of another workflow at this key, or None if there is none.

        The function runs again when the answer changes. Reading a workflow that has a row for
        the key but no result yet waits for the result.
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


class HelperCtx(ReadCtx):
    """What helpers and loops can do. They read and ask, and change nothing."""

    access: ClassVar[int] = 1

    @property
    def read_at(self) -> int:
        """The time of this execution in milliseconds. Use sleep_until to react to a later time."""
        if self.fn.final:
            raise ProtocolError("a decision cannot depend on the clock")
        return self._read_at

    def call[**P, R](self, fn: Helper[P, R] | Observable[P, R], *args: P.args, **kwargs: P.kwargs) -> Awaitable[R]:
        """Ask a helper, an observable or an agent. The answer stays current.

        An observable starts only once it is awaited. Pass several to ctx.all to ask them at once.
        """
        if kwargs:
            raise TypeError("pass arguments by position, so equal calls are equal questions")
        if isinstance(fn, Observable):
            if not any(fn is o for o in self.fn.observes):
                raise ProtocolError(f"unauthorized observation: add {fn.name} to uses=")
            return EffectHandle(self, fn, pb.Query(name=fn.name, args=encode(fn.args, args)))
        return fn.body(self, *args) if fn.step else self._call(fn, args, step=False)

    async def all(self, *handles: Awaitable) -> tuple:
        """Wait for several observables or actions at once and return their answers in order.

        Raises the first refusal in argument order once all the answers have arrived.
        """
        effects = {}
        queries = {}
        for h in handles:
            if not isinstance(h, EffectHandle):
                raise TypeError("ctx.all takes observables and actions. Await helpers and agents one at a time")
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
        """Run the loop until it stops and return its last state.

        Only the steps after a change run again. Name each use to run the same loop twice.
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
            else:
                value = await Ctx(fn, raw, self._read_at, self.batch).execute()
                if value is None:
                    raise _Blocked()
            if step and not found.sealed:
                self.end.step = True
                raise _Blocked()
            if not step:
                self.remember(self.computed, key, (found.reference, value))
        return fn.result.validate_json(value, strict=True)


class Ctx(HelperCtx):
    """What a workflow can do. It can also change things."""

    access: ClassVar[int] = 2

    async def freeze[**P, R](self, fn: Helper[P, R], *args: P.args, **kwargs: P.kwargs) -> R:
        """Keep the first valid answer of a helper or a read-only agent. Later changes no longer reach it."""
        if kwargs:
            raise TypeError("pass arguments by position, so equal calls are equal questions")
        if not self.fn.driver or fn not in self.fn.calls:
            raise ProtocolError("freeze needs a workflow and a helper or read-only agent listed in uses=")
        return await self._call(fn, args, step=True)

    def maintain[T, R](
        self, action: Action[T, R], value: T, *, promote_after: timedelta | None = None
    ) -> EffectHandle[R]:
        """Keep this true for as long as the workflow asks for it. Await it if you need the receipt."""
        delay = None
        if promote_after is not None:
            if not self.fn.allows(action, "commit"):
                raise ProtocolError("promotion requires commit authority")
            delay = integer(-((-promote_after) // timedelta(milliseconds=1)), minimum=1)
        return self._declare("maintain", action, value, delay)

    def commit[T, R](self, action: Action[T, R], value: T) -> EffectHandle[R]:
        """Do this once, for good. Await it if you need the receipt."""
        return self._declare("commit", action, value)

    def _declare[T, R](self, kind: str, action: Action[T, R], value: T, delay: int | None = None) -> EffectHandle[R]:
        if not self.fn.allows(action, kind) or (self.span and not self.fn.loops[self.span.transition].acts):
            raise ProtocolError(f"unauthorized {kind}")
        raw = encode(action.payload, value)

        def declare() -> EffectHandle[R]:
            declaration = pb.Declaration(action=action.name, payload=raw, kind=kind, promote_after_ms=delay)
            return EffectHandle(self, action, pb.Fact(declare=declaration))

        return self.effects.declare(self, action, kind, raw, declare) if self.effects else declare()

    async def sleep_until(self, when: datetime) -> None:
        """Continue at this time. What the workflow asked for before it sleeps goes ahead."""
        if not self.fn.driver:
            raise ProtocolError("sleep_until requires a workflow")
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
        raw = None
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
