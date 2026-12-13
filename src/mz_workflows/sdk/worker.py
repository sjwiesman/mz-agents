"""A worker keeps only the values supplied for the current invocation."""

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from websockets.asyncio.client import connect

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.sdk.app import Action, App, EffectFailed, Function, Operation, View, encode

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

    def __init__(self, ctx: "Ctx", action: Action[Any, R], payload: str):
        self.ctx, self.trace = ctx, ctx.trace
        self.action, self.payload = action, payload

    def __await__(self):
        return self._one().__await__()

    async def _one(self) -> R:
        return (await self.ctx.all(self))[0]


class Ctx:
    def __init__(self, fn: Function, result: pb.RoundResult, exchange: Exchange, read_at: int = 0):
        self.read_at = read_at
        self.answers: dict[tuple[str, str], pb.Answer] = {}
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

    async def all(self, *handles: EffectHandle) -> tuple:
        # Discover the whole wait set at this pin before recording a suspension.
        keys = []
        for handle in handles:
            if handle.ctx is not self or handle.trace is not self.trace:
                raise ProtocolError("handle belongs to a different execution")
            keys.append((handle.action.name, handle.payload))
        missing = dict.fromkeys(k for k in keys if k not in self.answers)
        if missing:
            request = pb.Fetch(fn=self.fn.name, effects=[pb.Declaration(action=a, payload=p) for a, p in missing])
            batch = (await self.exchange(request)).values.answers
            self.answers.update(zip(missing, batch, strict=True))
        answers = [self.answers[k] for k in keys]
        waits = dict.fromkeys(a.handle for a in answers if not a.WhichOneof("terminal"))
        if waits:
            self.trace.waits.extend(waits)
            raise _Blocked()
        for token in dict.fromkeys(a.handle for a in answers):
            self.trace.slots.add(receipt=token)
        results = []
        for h, answer in zip(handles, answers, strict=True):
            if answer.HasField("refusal"):
                raise EffectFailed(answer.refusal)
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
        frame.id,
        request.owner,
        request.key,
        request.sequence,
        action.payload.validate_json(request.target, strict=True) if request.HasField("target") else None,
        action.payload.validate_json(request.previous, strict=True) if request.HasField("previous") else None,
        action.result.validate_json(request.receipt, strict=True) if request.HasField("receipt") else None,
    )
    try:
        receipt = await action.body(op)
    except EffectFailed as exc:
        return pb.Outcome(refusal=str(exc))
    except Exception:  # noqa: BLE001
        # A transport or handler failure gives no evidence of non-delivery.
        return pb.Outcome(unknown=True)
    return pb.Outcome(result=encode(action.result, receipt))


async def serve(app: App, url: str) -> None:
    async with connect(url, max_size=8 << 20) as socket:
        await socket.send(pb.Frame(hello=pb.Hello(manifest=app.manifest)).SerializeToString())
        async for raw in socket:
            pin = decode(raw, "invoke", "act")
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
