"""Workers in the runtime's own process, connected over in-memory channels.

Tests, the simulations and the example harness serve an Endpoint to a dispatcher without a socket: `link`
joins a `Worker` to a `Dispatcher` with a `memory_pair`, and both ends run the code they run over a
WebSocket. `Faults` fails chosen items on such a link, and `stub` connects a scripted worker with no
Endpoint behind it, for tests of the runtime's failure handling.
"""

from __future__ import annotations

import asyncio
import inspect
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

from mz_workflows.protocol import Manifest, wire
from mz_workflows.protocol.session import Closed, MemoryChannel, memory_pair
from mz_workflows.protocol.v2 import pb
from mz_workflows.runtime.dispatch import Dispatcher, Kind
from mz_workflows.sdk.endpoint import Endpoint
from mz_workflows.sdk.worker import Capacity, Worker

KindName = Literal["invoke", "observe", "act"]
_ANSWER_FIELD = {"invoke": "round", "observe": "observed", "act": "acted"}
_ANSWER_TYPE = {"invoke": pb.RoundResult, "observe": pb.ObserveResult, "act": pb.ActResult}


@dataclass
class _Fault:
    kind: str
    error: int
    after_running: bool
    times: int


class Faults:
    """Items to fail on the links it is given to. `fail` queues a fault, and each matching item sent
    afterwards uses one up."""

    def __init__(self) -> None:
        self._faults: list[_Fault] = []
        self._lock = threading.Lock()

    def fail(
        self,
        kind: KindName,
        *,
        refuse: bool = False,
        timeout: bool = False,
        after_running: bool = False,
        times: int = 1,
    ) -> None:
        """Fails the next `times` items of `kind`. By default the worker answers that it failed the item
        (`internal`); with `timeout`, that the item passed its deadline; with `refuse`, that it serves no
        such name (`not_found`). The item's body does not run unless `after_running`: then it runs first,
        and only its answer is replaced."""
        error = pb.ItemError.NOT_FOUND if refuse else pb.ItemError.DEADLINE if timeout else pb.ItemError.INTERNAL
        with self._lock:
            self._faults.append(_Fault(kind, error, after_running, times))

    def _take(self, kind: str) -> _Fault | None:
        with self._lock:
            for f in self._faults:
                if f.kind == kind and f.times > 0:
                    f.times -= 1
                    return f
        return None

    def attach(self, channel: MemoryChannel) -> None:
        """Applies the faults to the items sent on `channel`, the runtime's end of a link."""
        replaced: dict[int, tuple[str, int]] = {}

        def answer(request_id: int, kind: str, error: int) -> bytes:
            message = pb.WorkerMessage(id=request_id)
            failed = _ANSWER_TYPE[kind](error=pb.ItemError(type=error, message="injected"))  # ty: ignore[invalid-argument-type]
            getattr(message, _ANSWER_FIELD[kind]).CopyFrom(failed)
            return message.SerializeToString()

        def outgoing(data: bytes) -> bool:
            message = pb.RuntimeMessage.FromString(data)
            kind = message.WhichOneof("body")
            if kind not in _ANSWER_FIELD:
                return True
            fault = self._take(kind)
            if fault is None:
                return True
            if fault.after_running:
                replaced[message.id] = (kind, fault.error)
                return True
            channel.inject(answer(message.id, kind, fault.error))
            return False

        def incoming(data: bytes) -> bytes | None:
            if not replaced:
                return data
            message = pb.WorkerMessage.FromString(data)
            swap = replaced.pop(message.id, None)
            return data if swap is None else answer(message.id, *swap)

        channel.outgoing = outgoing
        channel.incoming = incoming


@dataclass(eq=False)
class Link:
    """One in-process worker connected to a dispatcher. `runtime_end` is the dispatcher's channel."""

    worker: Worker
    dispatcher: Dispatcher
    worker_end: MemoryChannel
    runtime_end: MemoryChannel
    tasks: list[asyncio.Task] = field(default_factory=list)

    @property
    def code_version(self) -> str:
        return self.worker.endpoint.code_version

    @property
    def connected(self) -> bool:
        return not self.runtime_end.closed and bool(self.worker.connection)

    def in_flight(self, kind: KindName) -> int:
        """The items of `kind` the runtime has leased or sent on this link and has no answer to."""
        for conns in self.dispatcher.pools.values():
            for c in conns:
                if c.channel is self.runtime_end:
                    return c.held[Kind(kind)]
        return 0

    def kill(self) -> None:
        """Ends the connection as a crashed worker's does: at once, with nothing answered. Call it on the
        link's event loop."""
        self.worker_end.drop()

    async def stop(self) -> None:
        """Drains the worker: in-flight items are answered, then the connection closes."""
        self.worker.drain()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def worker_closed(self) -> Closed:
        """The close the worker's side of the connection ended with, once it has."""
        return await self.tasks[1]

    async def closed(self) -> None:
        """Waits until both ends have seen the connection end."""
        await asyncio.gather(*self.tasks, return_exceptions=True)


async def link(
    dispatcher: Dispatcher,
    endpoint: Endpoint,
    *,
    capacity: Capacity | None = None,
    name: str | None = None,
    faults: Faults | None = None,
) -> Link:
    """Connects a new worker serving `endpoint` to `dispatcher` and returns once the dispatcher accepted
    or refused it: `connected` tells which. The worker inherits the calling task's context."""
    worker_end, runtime_end = memory_pair()
    if faults is not None:
        faults.attach(runtime_end)
    worker = Worker(endpoint, name=name) if capacity is None else Worker(endpoint, name=name, capacity=capacity)
    joined = Link(worker, dispatcher, worker_end, runtime_end)
    joined.tasks = [
        asyncio.create_task(dispatcher.serve(runtime_end, peer="in-process"), name="link-runtime"),
        asyncio.create_task(worker.serve(worker_end), name="link-worker"),
    ]
    while not worker.connection and not any(t.done() for t in joined.tasks):
        await asyncio.sleep(0)
    return joined


async def link_all(
    dispatcher: Dispatcher, endpoints: Sequence[Endpoint], *, faults: Faults | None = None
) -> list[Link]:
    """One worker per endpoint, each connected to `dispatcher`."""
    return [await link(dispatcher, e, faults=faults) for e in endpoints]


@dataclass(eq=False)
class Stub:
    """A scripted worker connected to a dispatcher: it serves a manifest with no Endpoint behind it.
    `connected` is whether the dispatcher accepted it, and `closed` the close it ended with, if it has."""

    worker_end: MemoryChannel
    runtime_end: MemoryChannel
    tasks: list[asyncio.Task] = field(default_factory=list)
    connected: bool = False
    closed: Closed | None = None
    drained: bool = False

    def kill(self) -> None:
        """Ends the connection as a crashed worker's does."""
        self.worker_end.drop()

    def drain(self) -> None:
        """Tells the runtime to send no new work."""
        self.drained = True
        self.worker_end.send(pb.WorkerMessage(draining=pb.Draining()).SerializeToString())

    async def ended(self) -> None:
        await asyncio.gather(*self.tasks, return_exceptions=True)


Answer = Callable[[str, Any], Any]


async def stub(
    dispatcher: Dispatcher,
    manifest: Manifest,
    answer: Answer,
    *,
    capacity: Capacity | None = None,
    max_message_bytes: int = 0,
    faults: Faults | None = None,
) -> Stub:
    """Connects a scripted worker that says it serves `manifest`, and returns once the dispatcher accepted
    or refused it. Each item is answered with what `answer(kind, message)` returns or awaits: a
    `RoundResult`, `ObserveResult` or `ActResult`, or None to never answer. `kind` is `invoke`, `observe`
    or `act`, and `message` the `Invoke`, `Observe` or `Act` sent.

    For an `Invoke`, `answer` may return a `Fetch` instead: the stub sends it, adds the `Values` the runtime
    answers with to the `Invoke`'s values and absent keys, and calls `answer` again with it. An invocation
    cancelled while it waits for `Values` is answered as cancelled."""
    worker_end, runtime_end = memory_pair()
    if faults is not None:
        faults.attach(runtime_end)
    capacity = capacity or Capacity()
    made = Stub(worker_end, runtime_end)
    accepted = asyncio.Event()

    fetching: dict[int, Any] = {}  # The Invoke of each invocation waiting for Values.

    async def one(request_id: int, kind: str, message: Any) -> None:
        result = answer(kind, message)
        if inspect.isawaitable(result):
            result = await result
        if result is None:
            return
        reply = pb.WorkerMessage(id=request_id)
        if isinstance(result, pb.Fetch):
            fetching[request_id] = message
            reply.fetch.CopyFrom(result)
        else:
            getattr(reply, _ANSWER_FIELD[kind]).CopyFrom(result)
        try:
            worker_end.send(reply.SerializeToString())
        except Closed:
            pass

    def start(request_id: int, kind: str, message: Any) -> None:
        task = asyncio.create_task(one(request_id, kind, message))
        items.add(task)
        task.add_done_callback(items.discard)

    def control(message: pb.RuntimeMessage) -> None:
        """Applies a `Values` or a `Cancel` to the invocation waiting for it."""
        invoke = fetching.get(message.id)
        if invoke is None:
            return
        if message.WhichOneof("body") == "cancel":
            del fetching[message.id]
            cancelled = pb.RoundResult(error=pb.ItemError(type=pb.ItemError.DEADLINE, message="cancelled"))
            try:
                worker_end.send(pb.WorkerMessage(id=message.id, round=cancelled).SerializeToString())
            except Closed:
                pass
            return
        invoke.values.extend(message.values.present)
        invoke.absent.extend(message.values.absent)
        if not message.values.more:
            del fetching[message.id]
            start(message.id, "invoke", invoke)

    items: set[asyncio.Task] = set()

    async def serve() -> None:
        try:
            hello = pb.Hello(
                worker="stub",
                manifest=wire.dumps(manifest.model_dump(mode="json", by_alias=True)).encode("utf-8"),
                capacity=pb.Capacity(invoke=capacity.invoke, observe=capacity.observe, act=capacity.act),
                max_message_bytes=max_message_bytes,
            )
            worker_end.send(pb.WorkerMessage(hello=hello).SerializeToString())
            welcome = pb.RuntimeMessage.FromString(await worker_end.recv())
            made.connected = welcome.WhichOneof("body") == "welcome"
            accepted.set()
            while True:
                message = pb.RuntimeMessage.FromString(await worker_end.recv())
                kind = message.WhichOneof("body")
                if kind in _ANSWER_FIELD:
                    start(message.id, kind, getattr(message, kind))
                elif kind in ("values", "cancel"):
                    control(message)
        except Closed as e:
            made.closed = e
        finally:
            accepted.set()
            for t in items:
                t.cancel()

    made.tasks = [
        asyncio.create_task(dispatcher.serve(runtime_end, peer="stub"), name="stub-runtime"),
        asyncio.create_task(serve(), name="stub-worker"),
    ]
    await accepted.wait()
    while made.connected and not dispatcher.connected(manifest.code_version) and made.closed is None:
        await asyncio.sleep(0)
    return made
