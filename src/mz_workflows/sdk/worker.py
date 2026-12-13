"""A worker keeps only the values supplied for the current invocation."""

from collections.abc import Awaitable, Callable
from typing import Any

from websockets.asyncio.client import connect

from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError, decode, reply
from mz_workflows.sdk.app import App, Function, View, encode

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


class Ctx:
    def __init__(self, fn: Function, result: pb.RoundResult, exchange: Exchange):
        self.fn, self.result, self.exchange = fn, result, exchange
        self.reads: dict[tuple[str, str], pb.Values] = {}
        self.computed: dict[tuple[str, str], tuple[pb.Slot, str | None]] = {}
        self.trace = pb.Trace()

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


async def evaluate(app: App, invoke: pb.Invoke, exchange: Exchange) -> pb.RoundResult:
    result = pb.RoundResult()
    await Ctx(app.functions[invoke.fn], result, exchange).evaluate(invoke.args)
    return result


async def serve(app: App, url: str) -> None:
    async with connect(url, max_size=8 << 20) as socket:
        await socket.send(pb.Frame(hello=pb.Hello(manifest=app.manifest)).SerializeToString())
        async for raw in socket:
            pin = decode(raw, "invoke")

            async def exchange(request: pb.Fetch | pb.Lookup, pin=pin) -> pb.Frame:
                if isinstance(request, pb.Fetch):
                    await socket.send(reply(pin, fetch=request))
                    return decode(await socket.recv(), "values", pin=pin)
                await socket.send(reply(pin, lookup=request))
                return decode(await socket.recv(), "found", pin=pin)

            try:
                result = await evaluate(app, pin.invoke, exchange)
            except Exception as exc:  # noqa: BLE001
                await socket.send(reply(pin, failure=type(exc).__name__))
            else:
                await socket.send(reply(pin, result=result))
