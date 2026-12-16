"""A worker keeps only the values supplied for the current invocation."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from greenlet import getcurrent, greenlet
from websockets.asyncio.client import connect

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.sdk.app import Action, ActionCtx, App, EffectFailed, Function, View, encode
from mz_workflows.sdk.policy import Measured, Observable, ObservationFailed, Retryable, integer
from mz_workflows.sdk.spans import MAX_DEPTH, SPAN, Boundary, Continue, Span, Stop, scope

Exchange = Callable[[pb.Fetch | pb.Lookup], Awaitable[pb.Frame]]


class _Blocked(BaseException):
    pass


class _Unset:
    """Distinguish omitted alternatives from a typed JSON null."""


_UNSET = _Unset()


@dataclass(frozen=True, kw_only=True)
class Review[T]:
    """Wait for a unique row with approved: bool, keyed by the pending review ID."""

    from_view: View
    on_rejected: T
    expires_at: datetime | None = None
    expires_after: timedelta | None = None
    on_expired: T | _Unset = _UNSET
    on_superseded: T | _Unset = _UNSET

    def __post_init__(self):
        if self.expires_at is not None and self.expires_after is not None:
            raise ValueError("choose either expires_at or expires_after")
        timed = self.expires_at is not None or self.expires_after is not None
        if timed != (self.on_expired is not _UNSET):
            raise ValueError("a deadline and on_expired must be supplied together")
        if self.expires_at is not None and (
            not isinstance(self.expires_at, datetime) or self.expires_at.utcoffset() is None
        ):
            raise ValueError("expires_at requires a timezone-aware datetime")
        if self.expires_after is not None and (
            not isinstance(self.expires_after, timedelta) or self.expires_after <= timedelta(0)
        ):
            raise ValueError("expires_after requires a positive timedelta")

    def _encode(self, fn: Function) -> pb.Review:
        if (
            not isinstance(self.from_view, View)
            or fn.inputs().get(self.from_view.name) is not self.from_view
            or not fn.allows_review(self.from_view.name)
        ):
            raise ProtocolError("Review requires a declared view with approved: bool on a single decision")
        if (fn.requires is not None) != (self.on_superseded is not _UNSET):
            raise ProtocolError("on_superseded is required exactly for reviews guarded by Current")
        message = pb.Review(source=self.from_view.name, on_rejected=encode(fn.result, self.on_rejected))
        if self.on_superseded is not _UNSET:
            message.on_superseded = encode(fn.result, self.on_superseded)
        if self.on_expired is not _UNSET:
            message.on_expired = encode(fn.result, self.on_expired)
        if self.expires_at is not None:
            message.expires_at_ms = _millis(self.expires_at - datetime(1970, 1, 1, tzinfo=UTC))
        if self.expires_after is not None:
            message.expires_after_ms = _millis(self.expires_after)
        return message


def _millis(delta: timedelta) -> int:
    """Round up so a sub-millisecond deadline never fires early."""
    whole, remainder = divmod(delta, timedelta(milliseconds=1))
    return whole + bool(remainder)


@dataclass(frozen=True)
class _Final:
    value: Any
    otherwise: Any
    review: pb.Review | None


class Rows:
    def __init__(self, ctx: "Ctx", source: View | Function):
        self.ctx, self.source = ctx, source

    def get(self, key: str, default=None):
        if not isinstance(key, str):
            raise TypeError("keys must be text")
        source = self.source
        name = source.name if isinstance(source, View) else source.source
        values = self.ctx.reads.get((name, key))
        if values is None:
            query = pb.Fetch(fn=self.ctx.fn.name, source=name, key=key)
            values = self.ctx.exchange(query).values
            self.ctx.reads[name, key] = values
        self.ctx.trace.slots.add(read=values.handle)
        if values.blocked:
            raise _Blocked()
        if not values.HasField("payload"):
            return default
        if isinstance(source, View):
            return source.model.model_validate_json(values.payload, strict=True)
        return (source.element or source.result).validate_json(values.payload, strict=True)

    def __getitem__(self, key: str):
        missing = object()
        result = self.get(key, missing)
        if result is missing:
            raise KeyError(key)
        return result


class EffectHandle[R]:
    """A declaration can be awaited repeatedly within the same execution."""

    def __init__(
        self,
        ctx: "Ctx",
        action: Action[Any, R] | Observable[R],
        payload: str,
        declaration: pb.Declaration | None = None,
    ):
        self.request = declaration or pb.Query(name=action.name, args=payload)
        self.key = (declaration is None, self.request.SerializeToString(deterministic=True))
        self.ctx, self.trace = ctx, ctx.trace
        self.action = action

    def __await__(self):
        return self._one().__await__()

    async def _one(self) -> R:
        return (await self.ctx.all(self))[0]


@dataclass
class Batch:
    remaining: int
    cold: set[str]


class DecisionCtx:
    """Only direct snapshot reads and predeclared outcomes are available."""

    def __init__(self, ctx: "Ctx"):
        self.rows = ctx.rows
        self._fn = ctx.fn

    def finalize[T](self, value: T, *, otherwise: Any = _UNSET, review: Review[T] | None = None) -> T:
        """Return this marker directly from a decision. The runtime supplies the keys."""
        if (otherwise is not _UNSET) != (self._fn.admission is not None):
            raise ProtocolError("otherwise is required exactly for final allocations")
        if review is not None and not isinstance(review, Review):
            raise ProtocolError("expected Review")
        return cast(T, _Final(value, otherwise, review._encode(self._fn) if review else None))


class Ctx:
    def __init__(
        self,
        fn: Function,
        result: pb.RoundResult,
        exchange: Callable[[pb.Fetch | pb.Lookup], pb.Frame],
        read_at: int,
        batch: Batch,
    ):
        self.batch = batch
        self.names: set[str] = set()
        self._read_at = read_at
        self.answers: dict[tuple[bool, bytes], pb.Answer] = {}
        self.fn, self.result, self.exchange = fn, result, exchange
        self.reads: dict[tuple[str, str], pb.Values] = {}
        self.computed: dict[tuple[str, str], tuple[pb.Slot, str | None]] = {}
        self.trace = pb.Trace()

    @property
    def read_at(self) -> int:
        if self.fn.final:
            raise ProtocolError("final workflows cannot depend on the clock")
        return self._read_at

    async def sleep_until(self, when: datetime) -> None:
        if not self.fn.driver:
            raise ProtocolError("sleep_until requires a workflow")
        if when.utcoffset() is None:
            raise ValueError("expected a timezone-aware deadline")
        delta = when.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
        deadline = _millis(delta)
        if self.read_at < deadline:
            self.trace.deadline_ms = deadline
            raise _Blocked()

    def maintain[T, R](
        self, action: Action[T, R], value: T, *, promote_after: timedelta | None = None
    ) -> EffectHandle[R]:
        delay = None
        if promote_after is not None:
            if not self.fn.allows(action, "commit"):
                raise ProtocolError("promotion requires commit authority")
            delay = integer(-((-promote_after) // timedelta(milliseconds=1)), minimum=1)
        return self._declare("maintain", action, value, delay)

    def commit[T, R](self, action: Action[T, R], value: T) -> EffectHandle[R]:
        return self._declare("commit", action, value)

    def _declare[T, R](self, kind: str, action: Action[T, R], value: T, delay: int | None = None) -> EffectHandle[R]:
        if not self.fn.allows(action, kind):
            raise ProtocolError(f"unauthorized {kind}")
        raw = encode(action.payload, value)
        declaration = pb.Declaration(action=action.name, payload=raw, kind=kind, promote_after_ms=delay)
        self.trace.slots.add(declare=declaration)
        return EffectHandle(self, action, raw, declaration)

    def observe[R](self, fn: Observable[R], *args: Any) -> EffectHandle[R]:
        if fn not in self.fn.observes:
            raise ProtocolError("unauthorized observation")
        return EffectHandle(self, fn, encode(fn.args, args))

    async def step(self, fn: Function, *args: Any) -> Any:
        if not self.fn.driver or fn not in self.fn.calls:
            raise ProtocolError("step requires an authorized workflow call")
        lookup = pb.Lookup(caller=self.fn.name, fn=fn.name, args=encode(fn.args, args), step=True)
        hit = self.exchange(lookup).found
        if hit.HasField("result"):
            self.trace.slots.add(sealed=hit.handle)
            return fn.result.validate_json(hit.result, strict=True)
        # A blocked helper stops here. Only a complete child can be proposed.
        await self.compute(fn, *args)
        self.trace.proposal = hit.handle
        raise _Blocked()

    async def all(self, *handles: EffectHandle) -> tuple:
        # Discover the whole wait set at this pin before recording a suspension.
        keys = []
        for handle in handles:
            if handle.ctx is not self or handle.trace is not self.trace:
                raise ProtocolError("handle belongs to a different execution")
            keys.append(handle.key)
        missing = {h.key: h.request for h in handles if h.key not in self.answers}
        if missing:
            effects = {k: v for k, v in missing.items() if isinstance(v, pb.Declaration)}
            observations = {k: v for k, v in missing.items() if isinstance(v, pb.Query)}
            request = pb.Fetch(
                fn=self.fn.name,
                effects=effects.values(),
                observations=observations.values(),
            )
            batch = self.exchange(request).values
            self.answers.update(zip(effects, batch.answers, strict=True))
            self.answers.update(zip(observations, batch.observations, strict=True))
        for key in dict.fromkeys(keys):
            answer = self.answers[key]
            if not answer.WhichOneof("terminal"):
                (self.trace.missing if key[0] else self.trace.waits).append(answer.handle)
        if self.trace.missing or self.trace.waits:
            raise _Blocked()
        for key in dict.fromkeys(keys):
            token = self.answers[key].handle
            if key[0]:
                self.trace.slots.add(observation=token)
            else:
                self.trace.slots.add(receipt=token)
        results = []
        for h, key in zip(handles, keys, strict=True):
            answer = self.answers[key]
            if answer.HasField("refusal"):
                raise (ObservationFailed if key[0] else EffectFailed)(answer.refusal)
            results.append(h.action.result.validate_json(answer.result, strict=True))
        return tuple(results)

    def rows(self, view: View | Function) -> Rows:
        if not any(view is v for v in self.fn.reads):
            raise ProtocolError("undeclared view")
        return Rows(self, view)

    async def loop(self, name: str, *, init: Any, inputs: Any, transition: Callable) -> Any:
        """Run consecutive power-of-two ranges until the first Stop."""
        callback = getattr(transition, "__name__", None)
        spec = self.fn.loops.get(callback)
        if not isinstance(callback, str) or spec is None or spec.body is not transition:
            raise ProtocolError("undeclared transition")
        if not isinstance(name, str) or not name or name in self.names:
            raise ValueError("expected a unique nonempty loop name")
        self.names.add(name)
        path, depth = scope(self.trace.fn, self.trace.args, self.fn.driver is not None)
        if depth > MAX_DEPTH:
            raise ValueError("loop nesting limit exceeded")
        initial = encode(spec.state, init)
        span = Span(self.fn.name, callback, path, name, initial, encode(spec.inputs, inputs), depth, 0, 1, initial)
        while True:
            slot, boundary = await self._span(span)
            self.trace.slots.append(slot)
            if boundary is None:
                raise _Blocked()
            if boundary.stopped:
                return spec.state.validate_json(boundary.state, strict=True)
            span = span.following(boundary)

    async def _span(self, span: Span) -> tuple[pb.Slot, Boundary | None]:
        raw = span.encode()
        if span.seed not in self.batch.cold:
            found = self.exchange(pb.Lookup(caller=self.fn.name, fn=SPAN, args=raw)).found
            if found.cold:
                self.batch.cold.add(span.seed)
            if found.HasField("result"):
                return pb.Slot(cached=found.handle), Boundary.decode(found.result)
        answer = None
        if self.batch.remaining == 0:
            self.result.nodes.add(fn=SPAN, args=raw, gap=True)
        elif span.width == 1:
            child = Ctx(self.fn, self.result, self.exchange, self.read_at, self.batch)
            value = await child.evaluate(raw, span)
            if value is not None:
                answer = Boundary.decode(value)
        else:
            # Only a continuation permits discovering the right question.
            trace = pb.Trace(fn=SPAN, args=raw)
            left, answer = await self._span(span.half())
            trace.slots.append(left)
            if answer and not answer.stopped:
                right, answer = await self._span(span.half(answer))
                trace.slots.append(right)
            if answer:
                trace.result = answer.encode()
            self.result.nodes.append(trace)
        return pb.Slot(local=len(self.result.nodes) - 1), answer

    async def compute(self, fn: Function, *args: Any) -> Any:
        if fn not in self.fn.calls:
            raise ProtocolError("undeclared compute")
        raw = encode(fn.args, args)
        key = (fn.name, raw)
        if key not in self.computed:
            response = self.exchange(pb.Lookup(caller=self.fn.name, fn=fn.name, args=raw))
            found = response.found
            if found.HasField("result"):
                slot = pb.Slot(cached=found.handle)
                value = found.result
            else:
                child = Ctx(fn, self.result, self.exchange, self.read_at, self.batch)
                value = await child.evaluate(raw)
                slot = pb.Slot(local=len(self.result.nodes) - 1)
            self.computed[key] = (slot, value)
        slot, value = self.computed[key]
        self.trace.slots.append(slot)
        if value is None:
            raise _Blocked()
        return fn.result.validate_json(value, strict=True)

    async def evaluate(self, raw: str, span: Span | None = None) -> str | None:
        if span:
            if span.width != 1:
                raise ProtocolError("only leaves are executable")
            self.batch.remaining = max(0, self.batch.remaining - 1)
        self.trace = pb.Trace(fn=SPAN if span else self.fn.name, args=raw)
        try:
            if span:
                spec = self.fn.loops[span.transition]
                state = spec.state.validate_json(span.state, strict=True)
                inputs = spec.inputs.validate_json(span.inputs, strict=True)
                control = await spec.body(self, span.lo, state, inputs)
                if type(control) not in (Continue, Stop):
                    raise ValueError("a transition must return Continue or Stop")
                self.trace.result = Boundary(
                    isinstance(control, Stop), span.lo + 1, encode(spec.state, control.state)
                ).encode()
            else:
                value = await self.fn.body(self, *self.fn.arguments(raw))
                if self.fn.final:
                    if not isinstance(value, _Final):
                        raise ProtocolError("expected return ctx.finalize(value)")
                    self.trace.finalized = True
                    if value.otherwise is not _UNSET:
                        self.trace.otherwise = encode(self.fn.result, value.otherwise)
                    if value.review is not None:
                        self.trace.review.CopyFrom(value.review)
                    value = value.value
                self.trace.result = encode(self.fn.result, value)
        except _Blocked:
            pass
        self.result.nodes.append(self.trace)
        return self.trace.result if self.trace.HasField("result") else None


async def evaluate(
    app: App, invoke: pb.Invoke, exchange: Exchange, read_at: int = 0, batch_size: int = 128
) -> pb.RoundResult:
    result = pb.RoundResult()
    span = Span.decode(invoke.args) if invoke.fn == SPAN else None
    fn = app.functions[span.base if span else invoke.fn]
    # Synchronous rows[...] can discover missing inputs anywhere inside a
    # transition. Park this invocation's Python stack while the connection
    # obtains each answer. No callback has to replay its prefix for a fetch.
    ctx = Ctx(fn, result, getcurrent().switch, read_at, Batch(batch_size, set()))
    body = ctx._span(span) if span and span.width > 1 else ctx.evaluate(invoke.args, span)

    def execute():
        try:
            body.send(None)
        except StopIteration:
            return
        else:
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
    return result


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


async def call_provider(provider: Action | Observable, *args: Any) -> pb.Outcome:
    try:
        async with asyncio.timeout(provider.timeout_ms / 1000):
            receipt = await (provider.invoke(*args) if isinstance(provider, Action) else provider.body(*args))
    except Retryable as exc:
        return pb.Outcome(retryable=str(exc))
    except (EffectFailed, ObservationFailed) as exc:
        if isinstance(provider, Observable) != isinstance(exc, ObservationFailed):
            return pb.Outcome(unknown=True)
        return pb.Outcome(refusal=str(exc))
    except Exception:  # noqa: BLE001
        # A transport or handler failure gives no evidence of non-delivery.
        return pb.Outcome(unknown=True)
    schema = provider.outcome(args[1] is None) if isinstance(provider, Action) else provider.result
    if isinstance(receipt, Measured):
        return pb.Outcome(result=encode(schema, receipt.value), usage=integer(receipt.units))
    return pb.Outcome(result=encode(schema, receipt))


async def serve(app: App, url: str, *, batch_size: int = 128) -> None:
    if not 0 <= batch_size <= 1024:
        raise ValueError("batch_size must be between 0 and 1024")
    async with connect(url, max_size=8 << 20) as socket:
        await socket.send(pb.Frame(hello=pb.Hello(manifest=app.manifest)).SerializeToString())
        async for raw in socket:
            pin = decode(raw, "invoke", "act", "observe")
            if pin.HasField("observe"):
                query = pin.observe.query
                provider = app.observables[query.name]
                args = provider.args.validate_json(query.args, strict=True)
                await socket.send(reply(pin, outcome=await call_provider(provider, *args)))
                continue
            if pin.HasField("act"):
                await socket.send(reply(pin, outcome=await perform(app, pin)))
                continue

            async def exchange(request: pb.Fetch | pb.Lookup, pin=pin) -> pb.Frame:
                if isinstance(request, pb.Fetch):
                    await socket.send(reply(pin, fetch=request))
                    return decode(await socket.recv(), "values", pin=pin)
                await socket.send(reply(pin, lookup=request))
                return decode(await socket.recv(), "found", pin=pin)

            try:
                result = await evaluate(app, pin.invoke, exchange, int(pin.read_at), batch_size)
            except Exception as exc:  # noqa: BLE001
                await socket.send(reply(pin, failure=type(exc).__name__))
            else:
                await socket.send(reply(pin, result=result))
