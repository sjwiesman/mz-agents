"""A worker keeps only the values supplied for the current invocation."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from greenlet import getcurrent, greenlet
from websockets.asyncio.client import connect

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import MAX_BATCH, MAX_FACTS, VERSION, ProtocolError, decode, reply
from mz_workflows.sdk.app import Action, ActionCtx, App, EffectFailed, Function, View, encode
from mz_workflows.sdk.policy import Measured, Observable, ObservationFailed, Retryable, integer
from mz_workflows.sdk.spans import MAX_DEPTH, SPAN, Boundary, Continue, Span, Stop, scope

Exchange = Callable[[pb.Batch], Awaitable[pb.Frame | None]]


class _Blocked(BaseException):
    pass


@dataclass(frozen=True)
class Until[T]:
    """The first matching outcome keyed by admission ID accepts or releases the pending result.

    With timeout_ms the engine gives up that long after it admits the result, and publishes the
    one released for the label expired. A vote at that same moment comes too late.
    """

    view: View
    accept: str
    release: dict[str, T]
    timeout_ms: int | None = None


_UNSET = object()


def epoch_ms(when: datetime) -> int:
    """Round upward so a sub-millisecond deadline never fires early."""
    if when.utcoffset() is None:
        raise ValueError("expected a timezone-aware deadline")
    return -((datetime(1970, 1, 1, tzinfo=UTC) - when.astimezone(UTC)) // timedelta(milliseconds=1))


@dataclass(frozen=True)
class _Final:
    value: Any
    otherwise: Any
    pending: Until | None
    deadline_ms: int | None = None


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
            values = self.ctx.batch.ask(pb.Fact(fetch=query)).values
            self.ctx.remember(self.ctx.reads, (name, key), values)
        else:
            self.ctx.batch.emit(pb.Fact(reread=values.read_id))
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
        request: pb.Query | pb.Fact,
    ):
        self.query = request if isinstance(request, pb.Query) else None
        self.id = ctx.batch.emit(request) if isinstance(request, pb.Fact) else 0
        self.ctx, self.action = ctx, action
        self.answer: pb.Answer | None = None

    def __await__(self):
        return self._one().__await__()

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


class Ctx:
    def __init__(self, fn: Function, raw: str, read_at: int, batch: Batch, span: Span | None = None):
        self.fn, self.raw, self.span = fn, raw, span
        self.batch = batch
        self.names: set[str] = set()
        self._read_at = read_at
        self.reads: dict[tuple[str, str], pb.Values] = {}
        self.computed: dict[tuple[str, str], tuple[pb.Reference, str]] = {}
        self.end = pb.End(suspended=True)

    @staticmethod
    def remember(cache: dict, key, value):
        if len(cache) >= 128:
            del cache[next(iter(cache))]
        cache[key] = value

    @property
    def read_at(self) -> int:
        if self.fn.final:
            raise ProtocolError("final workflows cannot depend on the clock")
        return self._read_at

    def finalize[T](
        self,
        value: T,
        *,
        otherwise: Any = _UNSET,
        pending: Until | None = None,
        deadline: datetime | None = None,
    ) -> T:
        """Return this marker directly from a final workflow. The runtime supplies the keys.

        The engine publishes otherwise if a rule refuses the value. A decision still waiting for
        its rules at the deadline gets otherwise too.
        """
        if not self.fn.final:
            raise ProtocolError("finalize requires a final workflow")
        if (otherwise is not _UNSET) != (self.fn.rules.policy is not None):
            raise ProtocolError("otherwise is required exactly when the workflow has rules")
        if deadline is not None and self.fn.rules.policy is None:
            raise ProtocolError("a deadline needs rules to wait for")
        if pending is not None and (
            not isinstance(pending, Until)
            or not isinstance(pending.view, View)
            or not isinstance(pending.release, dict)
            or self.fn.inputs().get(pending.view.name) is not pending.view
            or not self.fn.allows_pending(pending.view.name, pending.accept, pending.release, pending.timeout_ms)
        ):
            raise ProtocolError(
                "expected Until with a declared outcome view and distinct labels on a single final decision, "
                "and a result for expired if it has a timeout"
            )
        # Any time in the past means the same thing, and zero on the wire means no deadline.
        deadline_ms = None if deadline is None else max(epoch_ms(deadline), 1)
        return cast(T, _Final(value, otherwise, pending, deadline_ms))

    async def sleep_until(self, when: datetime) -> None:
        if not self.fn.driver:
            raise ProtocolError("sleep_until requires a workflow")
        deadline = epoch_ms(when)
        if self.read_at < deadline:
            self.end.deadline_ms = deadline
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
        return EffectHandle(self, action, pb.Fact(declare=declaration))

    def observe[R](self, fn: Observable[R], *args: Any) -> EffectHandle[R]:
        if fn not in self.fn.observes:
            raise ProtocolError("unauthorized observation")
        return EffectHandle(self, fn, pb.Query(name=fn.name, args=encode(fn.args, args)))

    async def step(self, fn: Function, *args: Any) -> Any:
        if not self.fn.driver or fn not in self.fn.calls:
            raise ProtocolError("step requires an authorized workflow call")
        return await self._call(fn, args, step=True)

    async def all(self, *handles: EffectHandle) -> tuple:
        effects = {}
        queries = {}
        for h in handles:
            if h.ctx is not self:
                raise ProtocolError("handle belongs to a different execution")
            if isinstance(h.query, pb.Query):
                queries[h.query.name, h.query.args] = h.query
            else:
                effects[h.id] = h
        if not handles:
            return ()
        fetch = pb.Fetch(fn=self.fn.name, effects=effects, observations=queries.values())
        values = self.batch.ask(pb.Fact(fetch=fetch)).values
        answers = dict(zip(effects, values.answers, strict=True))
        observations = dict(zip(queries, values.observations, strict=True))
        if any(not a.WhichOneof("terminal") for a in (*answers.values(), *observations.values())):
            raise _Blocked()
        results = []
        for h in handles:
            query = h.query
            answer = observations[query.name, query.args] if isinstance(query, pb.Query) else answers[h.id]
            h.answer = answer
            if answer.HasField("refusal"):
                raise (ObservationFailed if not h.id else EffectFailed)(answer.refusal)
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
        path, depth = scope(SPAN if self.span else self.fn.name, self.raw, self.fn.driver is not None)
        if depth > MAX_DEPTH:
            raise ValueError("loop nesting limit exceeded")
        initial = encode(spec.state, init)
        span = Span(self.fn.name, callback, path, name, initial, encode(spec.inputs, inputs), depth, 0, 1, initial)
        while True:
            boundary = await self._span(span)
            if boundary is None:
                raise _Blocked()
            if boundary.stopped:
                return spec.state.validate_json(boundary.state, strict=True)
            span = span.following(boundary)

    async def _span(self, span: Span) -> Boundary | None:
        raw = span.encode()
        found = self.batch.ask(pb.Fact(lookup=pb.Lookup(caller=self.fn.name, fn=SPAN, args=raw))).found
        if found.HasField("result"):
            return Boundary.decode(found.result)
        return await Ctx(self.fn, raw, self._read_at, self.batch, span).range()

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
            else:
                if type(control) not in (Continue, Stop):
                    raise ValueError("a transition must return Continue or Stop")
                answer = Boundary(isinstance(control, Stop), span.lo + 1, encode(spec.state, control.state))
                self.end.transition.CopyFrom(pb.Transition(stopped=answer.stopped, end=answer.end, state=answer.state))
        else:
            answer = await self._span(span.half())
            if answer and not answer.stopped:
                answer = await self._span(span.half(answer))
            self.end.composed = answer is not None
        self.batch.emit(pb.Fact(end=self.end))
        return answer

    async def compute(self, fn: Function, *args: Any) -> Any:
        return await self._call(fn, args, step=False)

    async def _call(self, fn: Function, args: tuple, *, step: bool) -> Any:
        if fn not in self.fn.calls:
            raise ProtocolError("undeclared compute")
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

    async def execute(self) -> str | None:
        raw = None
        try:
            value = await self.fn.body(self, *self.fn.arguments(self.raw))
            if self.fn.final:
                if not isinstance(value, _Final):
                    raise ProtocolError("expected return ctx.finalize(value)")
                raw = encode(self.fn.result, value.value)
                terminal = pb.Final(result=raw)
                if value.otherwise is not _UNSET:
                    terminal.otherwise = encode(self.fn.result, value.otherwise)
                if value.deadline_ms is not None:
                    terminal.deadline_ms = value.deadline_ms
                if pending := value.pending:
                    terminal.pending.CopyFrom(
                        pb.Until(
                            source=pending.view.name,
                            accept=pending.accept,
                            release={k: encode(self.fn.result, v) for k, v in pending.release.items()},
                            timeout_ms=pending.timeout_ms,
                        )
                    )
                self.end.final.CopyFrom(terminal)
            else:
                raw = self.end.result = encode(self.fn.result, value)
        except _Blocked:
            pass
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
        await socket.send(pb.Frame(hello=pb.Hello(manifest=app.manifest, version=VERSION)).SerializeToString())
        async for raw in socket:
            pin = decode(raw, "invoke", "act", "observe")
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
