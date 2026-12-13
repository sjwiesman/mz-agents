"""A worker keeps only the values supplied for the current invocation."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from websockets.asyncio.client import connect

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.sdk.app import Action, App, EffectFailed, Function, Operation, View, encode
from mz_workflows.sdk.policy import Measured, Observable, ObservationFailed, Retryable, integer

Exchange = Callable[[pb.Fetch | pb.Lookup], Awaitable[pb.Frame]]


class _Miss(BaseException):
    pass


class _Blocked(BaseException):
    pass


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
            raise _Miss(name, key)
        self.ctx.trace.slots.add(read=values.handle)
        if values.blocked:
            raise _Blocked()
        if not values.HasField("payload"):
            return default
        if isinstance(source, View):
            return source.model.model_validate_json(values.payload, strict=True)
        return source.result.validate_json(values.payload, strict=True)

    def __getitem__(self, key: str):
        missing = object()
        result = self.get(key, missing)
        if result is missing:
            raise KeyError(key)
        return result


class EffectHandle[R]:
    """A declaration can be awaited repeatedly within the same execution."""

    def __init__(self, ctx: "Ctx", action: Action[Any, R] | Observable[R], payload: str):
        self.ctx, self.trace = ctx, ctx.trace
        self.action, self.payload = action, payload

    def __await__(self):
        return self._one().__await__()

    async def _one(self) -> R:
        return (await self.ctx.all(self))[0]


class Ctx:
    def __init__(self, fn: Function, result: pb.RoundResult, exchange: Exchange, read_at: int = 0):
        self.read_at = read_at
        self.answers: dict[tuple[bool, str, str], pb.Answer] = {}
        self.fn, self.result, self.exchange = fn, result, exchange
        self.reads: dict[tuple[str, str], pb.Values] = {}
        self.computed: dict[tuple[str, str], tuple[pb.Slot, str | None]] = {}
        self.trace = pb.Trace()

    async def sleep_until(self, when: datetime) -> None:
        if not self.fn.driver:
            raise ProtocolError("sleep_until requires a workflow")
        if when.utcoffset() is None:
            raise ValueError("expected a timezone-aware deadline")
        # Round upward so a sub-millisecond deadline never fires early.
        delta = when.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
        deadline = -((-delta) // timedelta(milliseconds=1))
        if self.read_at < deadline:
            self.trace.deadline_ms = deadline
            raise _Blocked()

    def maintain[T, R](self, action: Action[T, R], value: T) -> EffectHandle[R]:
        return self._declare("maintain", action, value)

    def commit[T, R](self, action: Action[T, R], value: T) -> EffectHandle[R]:
        return self._declare("commit", action, value)

    def _declare[T, R](self, kind: str, action: Action[T, R], value: T) -> EffectHandle[R]:
        if action not in self.fn.actions or action.kind != kind:
            raise ProtocolError(f"unauthorized {kind}")
        raw = encode(action.payload, value)
        self.trace.slots.add(declare=pb.Declaration(action=action.name, payload=raw))
        return EffectHandle(self, action, raw)

    def observe[R](self, fn: Observable[R], *args: Any) -> EffectHandle[R]:
        if fn not in self.fn.observes:
            raise ProtocolError("unauthorized observation")
        return EffectHandle(self, fn, encode(fn.args, args))

    async def step(self, fn: Function, *args: Any) -> Any:
        if not self.fn.driver or fn not in self.fn.calls:
            raise ProtocolError("step requires an authorized workflow call")
        lookup = pb.Lookup(caller=self.fn.name, fn=fn.name, args=encode(fn.args, args), step=True)
        hit = (await self.exchange(lookup)).found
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
            keys.append((isinstance(handle.action, Observable), handle.action.name, handle.payload))
        missing = dict.fromkeys(k for k in keys if k not in self.answers)
        if missing:
            effects = [k for k in missing if not k[0]]
            observations = [k for k in missing if k[0]]
            request = pb.Fetch(
                fn=self.fn.name,
                effects=[pb.Declaration(action=a, payload=p) for _, a, p in effects],
                observations=[pb.Query(name=a, args=p) for _, a, p in observations],
            )
            batch = (await self.exchange(request)).values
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

    async def compute(self, fn: Function, *args: Any) -> Any:
        if fn not in self.fn.calls:
            raise ProtocolError("undeclared compute")
        raw = encode(fn.args, args)
        key = (fn.name, raw)
        if key not in self.computed:
            response = await self.exchange(pb.Lookup(caller=self.fn.name, fn=fn.name, args=raw))
            found = response.found
            if found.HasField("result"):
                slot = pb.Slot(cached=found.handle)
                value = found.result
            else:
                child = Ctx(fn, self.result, self.exchange)
                value = await child.evaluate(raw)
                slot = pb.Slot(local=len(self.result.nodes) - 1)
            self.computed[key] = (slot, value)
        slot, value = self.computed[key]
        self.trace.slots.append(slot)
        if value is None:
            raise _Blocked()
        return fn.result.validate_json(value, strict=True)

    async def evaluate(self, raw: str) -> str | None:
        while True:
            self.trace = pb.Trace(fn=self.fn.name, args=raw)
            try:
                value = await self.fn.body(self, *self.fn.arguments(raw))
                self.trace.result = encode(self.fn.result, value)
            except _Miss as miss:
                source, key = miss.args
                frame = await self.exchange(pb.Fetch(fn=self.fn.name, source=source, key=key))
                self.reads[source, key] = frame.values
                continue
            except _Blocked:
                pass
            self.result.nodes.append(self.trace)
            return self.trace.result if self.trace.HasField("result") else None


async def evaluate(app: App, invoke: pb.Invoke, exchange: Exchange, read_at: int = 0) -> pb.RoundResult:
    result = pb.RoundResult()
    await Ctx(app.functions[invoke.fn], result, exchange, read_at).evaluate(invoke.args)
    return result


async def perform(app: App, frame: pb.Frame) -> pb.Outcome:
    request = frame.act
    action = app.actions[request.action]
    op = Operation(
        request.operation,
        request.owner,
        request.key,
        request.sequence,
        action.payload.validate_json(request.target, strict=True) if request.HasField("target") else None,
        action.payload.validate_json(request.previous, strict=True) if request.HasField("previous") else None,
        action.result.validate_json(request.receipt, strict=True) if request.HasField("receipt") else None,
    )
    return await call_provider(action, op)


async def call_provider(provider: Action | Observable, *args: Any) -> pb.Outcome:
    try:
        async with asyncio.timeout(provider.retry.timeout_ms / 1000):
            receipt = await provider.body(*args)
    except Retryable as exc:
        return pb.Outcome(retryable=str(exc))
    except (EffectFailed, ObservationFailed) as exc:
        if isinstance(provider, Observable) != isinstance(exc, ObservationFailed):
            return pb.Outcome(unknown=True)
        return pb.Outcome(refusal=str(exc))
    except Exception:  # noqa: BLE001
        # A transport or handler failure gives no evidence of non-delivery.
        return pb.Outcome(unknown=True)
    if isinstance(receipt, Measured):
        return pb.Outcome(result=encode(provider.result, receipt.value), usage=integer(receipt.units))
    return pb.Outcome(result=encode(provider.result, receipt))


async def serve(app: App, url: str) -> None:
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
                result = await evaluate(app, pin.invoke, exchange, int(pin.read_at))
            except Exception as exc:  # noqa: BLE001
                await socket.send(reply(pin, failure=type(exc).__name__))
            else:
                await socket.send(reply(pin, result=result))
