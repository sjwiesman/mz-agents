"""A worker: one process's connection to the runtime, serving an App.

    serve(app, runtime="ws://localhost:8766")

A worker opens one WebSocket to the runtime, sends `Hello` with the app's manifest and its capacity
per kind of work, and answers each `Invoke`, `Observe` and `Act` it is sent as it finishes, in any order.
It listens on nothing. When the connection is lost or refused it connects again with backoff, and on
`drain` (SIGTERM under `serve`) it tells the runtime to send no new work, answers what it has, and
disconnects.

Three kinds of thread run in a worker. The I/O loop holds the connection and runs async observable and
action bodies. One body thread runs workflow bodies, one attempt at a time: every invocation ready to run
is handed to it in one hop. Sync observable and action bodies run on a pool of their own.

An invocation whose body reads a key its snapshot lacks ends that attempt. The worker sends one `Fetch`
naming the keys, adds the `Values` the runtime answers with to the invocation's snapshot, and runs the body
again from the top. While it waits, the invocation holds its snapshot and no thread. A `Cancel` ends it:
the worker drops the snapshot and answers the item as cancelled.
"""

from __future__ import annotations

import asyncio
import contextvars
import ipaddress
import logging
import os
import signal
import socket
import ssl as ssl_module
import sys
import threading
import time
from collections import deque
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit

from mz_workflows.protocol import wire
from mz_workflows.protocol.canonical import SUBPROTOCOL
from mz_workflows.protocol.session import Channel, Closed, WebSocketChannel
from mz_workflows.protocol.v2 import codec, pb
from mz_workflows.sdk.app import App, _sdk_version
from mz_workflows.sdk.invoke import Invocation, Miss, act_item, item_error, observe_item

log = logging.getLogger(__name__)

MAX_MESSAGE_BYTES = 16 * 1024 * 1024
SIZE_SLACK = 1024 * 1024  # The transport's own limit sits this far above the declared one, so it never fires.
TOKEN_ENV = "MZ_WORKFLOWS_TOKEN"
SWITCH_INTERVAL = 0.00025  # Seconds. How long the body thread may hold the GIL while the I/O loop waits for it.


@dataclass(frozen=True)
class Capacity:
    """The most items of each kind a worker takes at once. The defaults fit the 64 threads sync observable
    and action bodies share."""

    invoke: int = 64
    observe: int = 48
    act: int = 16


@dataclass
class _Running:
    kind: str
    started: float
    deadline_ms: int


@dataclass(eq=False)
class _Invoked:
    """One invocation on a connection, from its `Invoke` to its answer. Times are in seconds."""

    id: int
    message: pb.Invoke
    received: float
    ready: float  # When it last became ready to run: received, or its `Values` arrived.
    state: Invocation | None = None  # Set by the first attempt.
    started: float | None = None  # When the first attempt started.
    queued: float = 0.0
    cpu: float = 0.0
    wait: float = 0.0
    asked: float = 0.0  # When its `Fetch` was sent.
    present: dict[str, bytes] = field(default_factory=dict)  # Of the `Values` received so far for one Fetch.
    absent: list[str] = field(default_factory=list)

    def result(self, result: pb.RoundResult) -> pb.RoundResult:
        """`result` with this invocation's timing."""
        result.timing.queued_us = int(self.queued * 1e6)
        result.timing.cpu_us = int(self.cpu * 1e6)
        result.timing.wait_us = int(self.wait * 1e6)
        if self.started is not None:
            result.timing.run_us = int((time.monotonic() - self.started) * 1e6)
        return result


def _deadline_error(message: str) -> pb.ItemError:
    return pb.ItemError(type=pb.ItemError.DEADLINE, message=message)


class _Connection:
    """One connection's state: what is in flight on it, the invocations ready for the body thread, and
    those waiting for `Values`. Everything but `invokes` and `running` is touched on the I/O loop only."""

    def __init__(self, worker: Worker, channel: Channel, limit: int) -> None:
        self.worker = worker
        self.channel = channel
        self.limit = limit  # The largest message the runtime accepts.
        self.loop = asyncio.get_running_loop()
        self.context = contextvars.copy_context()
        self.in_flight = 0
        self.running: dict[int, _Running] = {}
        self.tasks: dict[int, asyncio.Task] = {}
        self.cancelled: set[int] = set()
        self.invokes: deque[_Invoked] = deque()
        self.ready: set[int] = set()  # Invocations handed to the body thread whose attempt has not ended.
        self.fetching: dict[int, _Invoked] = {}  # Invocations waiting for `Values`.
        self.lock = threading.Lock()
        self.pumping = False
        self.draining = False
        self.done = asyncio.Event()
        self.close_reason = Closed(1000, "drained")
        self.io_cpu = time.thread_time()  # The I/O loop thread's CPU time when it last answered an invocation.

    # Answers.

    def answer(self, request_id: int, field: str, result: Any) -> bytes | None:
        """The encoded answer to `request_id`, cut down when it is larger than the runtime accepts."""
        message = pb.WorkerMessage(id=request_id)
        getattr(message, field).CopyFrom(result)
        data = message.SerializeToString()
        if len(data) <= self.limit:
            return data
        why = f"a {len(data)} byte answer; the runtime accepts {self.limit}"
        if field == "acted" and result.WhichOneof("outcome") == "result":
            # The body ran: failing now would make the runtime send again an action that happened.
            log.warning("an action succeeded but its result is too large to send; recording null (%s)", why)
            small = pb.ActResult(result=b"null", warning=f"result dropped: {why}")
        elif field == "acted" and result.HasField("failure"):
            # The body ran and may have written. Keep its classification even if
            # the exception and traceback are too large to report.
            small = pb.ActResult()
            setattr(small.failure, "class", getattr(result.failure, "class"))
            small.failure.error.type = result.failure.error.type[:64]
            small.failure.error.message = f"diagnostics dropped: {why}"
        else:
            small = type(result)(error=pb.ItemError(type=pb.ItemError.TOO_LARGE, message=why))
        if result.HasField("timing"):
            small.timing.CopyFrom(result.timing)
        message = pb.WorkerMessage(id=request_id)
        getattr(message, field).CopyFrom(small)
        if message.ByteSize() > self.limit:
            compact = getattr(message, field)
            compact.ClearField("timing")
            if field == "acted" and compact.HasField("failure"):
                compact.failure.error.type = "Error"
                compact.failure.error.ClearField("message")
            elif compact.HasField("error"):
                compact.error.ClearField("message")
            elif field == "acted":
                compact.warning = "result dropped"
        if message.ByteSize() > self.limit:
            return None
        return message.SerializeToString()

    def send(self, request_id: int, data: bytes | None) -> None:
        """Sends one item's terminal message. Runs on the I/O loop."""
        self.running.pop(request_id, None)
        self.tasks.pop(request_id, None)
        self.cancelled.discard(request_id)
        self.in_flight -= 1
        if data is None:
            self.close_reason = Closed(1009, "answer exceeds the negotiated limit")
            self.done.set()
            return
        try:
            self.channel.send(data)
        except Closed:
            pass
        if self.draining and self.in_flight == 0:
            self.done.set()

    # Invocations: the body thread.

    def invoke(self, request_id: int, message: pb.Invoke) -> None:
        now = time.monotonic()
        self._ready(_Invoked(request_id, message, now, now))

    def _ready(self, item: _Invoked) -> None:
        """Hands an invocation to the body thread for its next attempt."""
        self.ready.add(item.id)
        self.invokes.append(item)
        with self.lock:
            if self.pumping:
                return
            self.pumping = True
        self.loop.run_in_executor(self.worker._body_thread, self.context.run, self._pump)

    def _pump(self) -> None:
        """Runs one attempt of every invocation ready so far, one after another. An attempt that ends with
        an answer is answered, and one that misses keys goes back to the I/O loop to fetch them."""
        while True:
            try:
                item = self.invokes.popleft()
            except IndexError:
                with self.lock:
                    if not self.invokes:
                        self.pumping = False
                        return
                continue
            started = time.monotonic()
            item.queued += started - item.ready
            late = item.message.deadline_ms and started - item.received >= item.message.deadline_ms / 1000
            outcome: pb.RoundResult | Miss
            if item.id in self.cancelled:
                outcome = pb.RoundResult(error=_deadline_error("cancelled"))
            elif late:
                which = "started" if item.started is None else "finished"
                outcome = pb.RoundResult(error=_deadline_error(f"not {which} before its deadline"))
            else:
                if item.started is None:
                    item.started = started
                self.running[item.id] = _Running("invoke", started, item.message.deadline_ms)
                cpu = time.thread_time()
                outcome = self._attempt(item)
                item.cpu += time.thread_time() - cpu
            try:
                if isinstance(outcome, Miss):
                    self.loop.call_soon_threadsafe(self._fetch, item, outcome.keys)
                else:
                    self.loop.call_soon_threadsafe(self._answered, item, outcome)
            except RuntimeError:  # The loop closed under us.
                return

    def _attempt(self, item: _Invoked) -> pb.RoundResult | Miss:
        """One attempt of the invocation's body. A refusal or a failure of the worker, not of the body, is
        the result's `error`."""
        try:
            if item.state is None:
                item.state = Invocation(self.worker.app, codec.invoke_request(item.message))
            outcome = item.state.attempt()
            return outcome if isinstance(outcome, Miss) else codec.round_result(outcome)
        except Exception as e:  # noqa: BLE001 - one item's refusal is its own answer
            return pb.RoundResult(error=item_error(e))

    def _answered(self, item: _Invoked, outcome: pb.RoundResult) -> None:
        """Answers an invocation. Runs on the I/O loop: the CPU the loop spent since the last invocation it
        answered (reading, decoding and writing messages) counts in this one's `cpu_us`, so that summed over
        answers, `cpu_us` is the CPU the connection's invocations cost the worker."""
        now = time.thread_time()
        item.cpu += now - self.io_cpu
        self.io_cpu = now
        self.ready.discard(item.id)
        self.send(item.id, self.answer(item.id, "round", item.result(outcome)))

    def _fetch(self, item: _Invoked, keys: list[str]) -> None:
        """Asks the runtime for the keys an attempt missed. The invocation waits, off the body thread, for
        the `Values`. Runs on the I/O loop."""
        self.ready.discard(item.id)
        self.running.pop(item.id, None)
        if item.id in self.cancelled:
            self.cancel(item)
            return
        message = pb.WorkerMessage(id=item.id, fetch=pb.Fetch(keys=keys))
        item.asked = time.monotonic()
        self.fetching[item.id] = item
        try:
            self.channel.send(message.SerializeToString())
        except Closed:
            del self.fetching[item.id]

    def values(self, request_id: int, message: pb.Values) -> None:
        """Adds a `Values` to the snapshot of the invocation that fetched, and runs the body again once the
        last one for its `Fetch` is in. One for an invocation that is not waiting is dropped."""
        item = self.fetching.get(request_id)
        if item is None:
            return
        if message.read_at != item.message.read_at:
            del self.fetching[request_id]
            why = f"Values at read_at {message.read_at} for an Invoke at {item.message.read_at}"
            result = pb.RoundResult(error=pb.ItemError(type=pb.ItemError.BAD_REQUEST, message=why))
            self.send(request_id, self.answer(request_id, "round", item.result(result)))
            return
        item.present.update((e.key, e.value) for e in message.present)
        item.absent.extend(message.absent)
        if message.more:
            return
        del self.fetching[request_id]
        assert item.state is not None
        item.state.add(item.present, item.absent)
        item.present, item.absent = {}, []
        item.ready = time.monotonic()
        item.wait += item.ready - item.asked
        self._ready(item)

    def cancel_item(self, request_id: int, task: asyncio.Task | None) -> None:
        """Applies a `Cancel`. `task` is the observation's task. An act's body cannot be stopped, and an
        attempt on the body thread ends by itself: its invocation is answered as cancelled then, unless
        that attempt was its last."""
        if task is not None:
            self.cancelled.add(request_id)
            task.cancel()
        elif request_id in self.fetching:
            self.cancel(self.fetching[request_id])
        elif request_id in self.ready:
            self.cancelled.add(request_id)

    def cancel(self, item: _Invoked) -> None:
        """Ends an invocation that is not on the body thread: its snapshot is dropped, and it is answered
        as cancelled."""
        self.fetching.pop(item.id, None)
        result = item.result(pb.RoundResult(error=_deadline_error("cancelled")))
        self.send(item.id, self.answer(item.id, "round", result))

    # Observations and acts: tasks on the I/O loop.

    async def observe(self, request_id: int, message: pb.Observe) -> None:
        started = time.monotonic()
        running = self.running[request_id] = _Running("observe", started, message.deadline_ms)

        def track(body: asyncio.Future) -> None:
            self.worker._threads[body] = running
            body.add_done_callback(self.worker._finished)

        try:
            result = await asyncio.wait_for(
                observe_item(self.worker.app, message, track=track),
                message.deadline_ms / 1000 if message.deadline_ms else None,
            )
        except TimeoutError:
            result = pb.ObserveResult(error=_deadline_error("not finished before its deadline"))
        except asyncio.CancelledError:
            if request_id not in self.cancelled:
                raise
            result = pb.ObserveResult(error=_deadline_error("cancelled"))
        result.timing.run_us = int((time.monotonic() - started) * 1e6)
        self.send(request_id, self.answer(request_id, "observed", result))

    async def act(self, request_id: int, message: pb.Act) -> None:
        started = time.monotonic()
        self.running[request_id] = _Running("act", started, message.deadline_ms)
        result = await act_item(self.worker.app, message)
        result.timing.run_us = int((time.monotonic() - started) * 1e6)
        self.send(request_id, self.answer(request_id, "acted", result))


class Worker:
    """Serves `app` to a runtime over one connection at a time.

    `capacity` is declared in `Hello` and holds for the connection's life. `max_message_bytes` is the
    largest message the worker accepts. A body still running `grace` seconds past its deadline cannot be
    stopped: the worker tells the runtime it is draining, closes the connection and calls `on_hung`,
    which under `serve` ends the process so a supervisor restarts it."""

    def __init__(
        self,
        app: App,
        *,
        capacity: Capacity = Capacity(),  # noqa: B008 - frozen
        name: str | None = None,
        max_message_bytes: int = MAX_MESSAGE_BYTES,
        grace: float = 60.0,
        on_hung: Callable[[], None] | None = None,
    ) -> None:
        self.app = app
        self.capacity = capacity
        self.name = name or f"{socket.gethostname()}:{os.getpid()}"
        self.max_message_bytes = max_message_bytes
        self.grace = grace
        self.on_hung = on_hung
        self.connection = ""  # The runtime's name for the current connection.
        self._body_thread = ThreadPoolExecutor(max_workers=1, thread_name_prefix="mz-workflows-invoke")
        self._conn: _Connection | None = None
        self._draining = False
        self._drained: asyncio.Event | None = None  # Set by `drain`, to cut short a wait between connections.
        self._acts: set[asyncio.Task] = set()
        self._threads: dict[asyncio.Future, _Running] = {}
        self._watchdog: asyncio.Task | None = None

    def _finished(self, body: asyncio.Future) -> None:
        del self._threads[body]
        if not body.cancelled():
            body.exception()  # Retrieve exceptions even if the observation already timed out.

    def hello(self) -> pb.WorkerMessage:
        manifest = self.app.manifest()
        return pb.WorkerMessage(
            hello=pb.Hello(
                worker=self.name,
                sdk=pb.SdkInfo(name=manifest.sdk.name, version=_sdk_version()),
                manifest=wire.dumps(manifest.model_dump(mode="json", by_alias=True)).encode("utf-8"),
                capacity=pb.Capacity(invoke=self.capacity.invoke, observe=self.capacity.observe, act=self.capacity.act),
                max_message_bytes=self.max_message_bytes,
            )
        )

    def close(self) -> None:
        """Frees the worker's threads once it serves no connection. An invocation still running ends by
        itself."""
        if self._watchdog is not None:
            self._watchdog.cancel()
        self._body_thread.shutdown(wait=False, cancel_futures=True)

    def drain(self) -> None:
        """Asks the runtime for no new work. The connection closes once what is in flight is answered,
        and `run` returns instead of connecting again. Call it on the worker's event loop."""
        self._draining = True
        if self._drained is not None:
            self._drained.set()
        conn = self._conn
        if conn is None or conn.draining:
            return
        conn.draining = True
        try:
            conn.channel.send(pb.WorkerMessage(draining=pb.Draining()).SerializeToString())
        except Closed:
            pass
        if conn.in_flight == 0:
            conn.done.set()

    async def serve(self, channel: Channel) -> Closed:
        """Serves one connection until it closes, and returns its close. Sends `Hello`, waits for
        `Welcome`, then answers items. Observations in flight when it closes are cancelled; an action
        body in flight runs to its end and its answer is dropped."""
        try:
            channel.send(self.hello().SerializeToString())
            welcome = pb.RuntimeMessage.FromString(await channel.recv())
        except Closed as e:
            return e
        if welcome.WhichOneof("body") != "welcome":
            await channel.close(1002, "expected Welcome")
            return Closed(1002, "expected Welcome")
        w = welcome.welcome
        self.connection = w.connection
        log.info(
            "connected as %s serving %s: declared invoke %d, observe %d, act %d; the runtime will use at most "
            "%d, %d, %d",
            w.connection,
            w.code_version,
            self.capacity.invoke,
            self.capacity.observe,
            self.capacity.act,
            w.effective.invoke,
            w.effective.observe,
            w.effective.act,
        )
        conn = self._conn = _Connection(self, channel, w.limits.max_message_bytes or MAX_MESSAGE_BYTES)
        if self._draining:
            conn.draining = True
            channel.send(pb.WorkerMessage(draining=pb.Draining()).SerializeToString())
            conn.done.set()
        reader = asyncio.create_task(self._read(conn), name="worker-read")
        drained = asyncio.create_task(conn.done.wait(), name="worker-drained")
        if self._watchdog is None or self._watchdog.done():
            self._watchdog = asyncio.create_task(self._watch(), name="worker-watchdog")
        watchdog = self._watchdog
        try:
            done, _ = await asyncio.wait({reader, drained, watchdog}, return_when=asyncio.FIRST_COMPLETED)
            if reader in done:
                return reader.result()
            if watchdog in done:
                watchdog.result()
                conn.close_reason = Closed(1001, "a body is hung")
            await channel.close(conn.close_reason.code, conn.close_reason.reason)
            return conn.close_reason
        finally:
            for t in (reader, drained):
                t.cancel()
            for t in list(conn.tasks.values()):
                if t not in self._acts:
                    t.cancel()
            conn.fetching.clear()
            self._conn = None

    async def _read(self, conn: _Connection) -> Closed:
        channel = conn.channel
        while True:
            try:
                data = await channel.recv()
            except Closed as e:
                return e
            msg = pb.RuntimeMessage.FromString(data)
            body = msg.WhichOneof("body")
            if body == "invoke":
                conn.in_flight += 1
                conn.invoke(msg.id, msg.invoke)
            elif body == "observe":
                conn.in_flight += 1
                conn.tasks[msg.id] = asyncio.create_task(conn.observe(msg.id, msg.observe), name=f"observe:{msg.id}")
            elif body == "act":
                conn.in_flight += 1
                task = conn.tasks[msg.id] = asyncio.create_task(conn.act(msg.id, msg.act), name=f"act:{msg.id}")
                self._acts.add(task)
                task.add_done_callback(self._acts.discard)
            elif body == "values":
                conn.values(msg.id, msg.values)
            elif body == "cancel":
                task = conn.tasks.get(msg.id)
                conn.cancel_item(msg.id, None if task in self._acts else task)

    async def _watch(self) -> None:
        """Watch synchronous observations through cancellation and reconnects."""
        while True:
            await asyncio.sleep(min(1.0, max(self.grace / 4, 0.01)))
            conn = self._conn
            running = list(conn.running.values()) if conn else []
            running.extend(self._threads.values())
            now = time.monotonic()
            hung = next(
                (r for r in running if r.deadline_ms and now - r.started > r.deadline_ms / 1000 + self.grace), None
            )
            if hung is None:
                continue
            log.error(
                "a %s body is still running %.0fs past its deadline and cannot be stopped: draining",
                hung.kind,
                time.monotonic() - hung.started - hung.deadline_ms / 1000,
            )
            self._draining = True
            if self._drained is not None:
                self._drained.set()
            if conn is not None:
                try:
                    conn.channel.send(pb.WorkerMessage(draining=pb.Draining()).SerializeToString())
                except Closed:
                    pass
            if self.on_hung is not None:
                await asyncio.sleep(0)  # Let the writer take the message.
                self.on_hung()
            return

    async def run(
        self,
        url: str,
        *,
        token: str | None = None,
        ssl: ssl_module.SSLContext | None = None,
        backoff: float = 1.0,
        backoff_cap: float = 30.0,
    ) -> None:
        """Connects to the runtime's WebSocket at `url` and serves until drained. A connection that is
        refused (the runtime is down, the token is wrong, the manifest is not deployed) or lost is opened
        again after a backoff that doubles from `backoff` to `backoff_cap` seconds while it keeps failing."""
        from websockets.asyncio.client import connect
        from websockets.exceptions import InvalidHandshake

        headers = {"Authorization": f"Bearer {token}"} if token else None
        drained = self._drained = asyncio.Event()
        delay = backoff
        while not self._draining:
            try:
                async with connect(
                    url,
                    subprotocols=[SUBPROTOCOL],  # ty: ignore[invalid-argument-type]
                    additional_headers=headers,
                    max_size=self.max_message_bytes + SIZE_SLACK,
                    compression=None,
                    ssl=ssl,
                ) as ws:
                    closed = await self.serve(WebSocketChannel(ws))
                if closed.code in (1000, 1001, 1012):
                    delay = backoff
                log.warning("disconnected from %s: %s", url, closed)
            except (OSError, InvalidHandshake, TimeoutError) as e:
                log.warning("could not connect to %s: %s", url, e)
            if self._draining:
                return
            try:
                await asyncio.wait_for(drained.wait(), delay)
            except TimeoutError:
                pass
            delay = min(delay * 2, backoff_cap)


def is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False


def check_runtime_url(url: str, *, insecure: bool = False) -> ssl_module.SSLContext | None:
    """The TLS context to connect to the runtime at `url` with, None for `ws://`. Raises ValueError for a
    URL that is not `ws://` or `wss://`, and for `ws://` to a host that is not loopback unless `insecure`.
    With `insecure`, a `wss://` certificate is not verified."""
    parts = urlsplit(url)
    if parts.scheme not in ("ws", "wss") or not parts.hostname:
        raise ValueError(f"{url!r} is not a ws:// or wss:// URL")
    if parts.scheme == "ws":
        if not insecure and not is_loopback(parts.hostname):
            raise ValueError(
                f"{url!r} is not encrypted: a worker sends its token and receives snapshots and action "
                f"arguments on this connection. Use wss://, or pass insecure to allow it"
            )
        return None
    context = ssl_module.create_default_context()
    if insecure:
        context.check_hostname = False
        context.verify_mode = ssl_module.CERT_NONE
    return context


def connect_url(runtime: str) -> str:
    """The URL of the runtime's `/connect` path, given the runtime's URL with or without it."""
    url = runtime.rstrip("/")
    return url if urlsplit(url).path.endswith("/connect") else url + "/connect"


def serve(
    app: App,
    *,
    runtime: str,
    token: str | None = None,
    insecure: bool = False,
    capacity: Capacity = Capacity(),  # noqa: B008 - frozen
    name: str | None = None,
    switch_interval: float | None = SWITCH_INTERVAL,
) -> None:
    """Serves `app` to the runtime listening at `runtime` (`ws://host:port` or `wss://host:port`)
    until interrupted, connecting again with backoff whenever the connection is lost or refused. SIGTERM
    drains: in-flight work is answered first. `token` (default `$MZ_WORKFLOWS_TOKEN`) is the runtime's
    bearer token. `ws://` is accepted for loopback hosts only, and a `wss://` certificate is verified,
    unless `insecure`. A hung body ends the process, for a supervisor to restart it. `name` is the worker's
    name in `Hello` (default `host:pid`).

    `serve` owns the process: it sets the interpreter's switch interval to `switch_interval` seconds, so the
    I/O loop gets the GIL back from a busy body thread quickly. The setting applies to every thread in the
    process. None leaves the interpreter's own."""
    url = connect_url(runtime)
    context = check_runtime_url(url, insecure=insecure)
    token = token or os.environ.get(TOKEN_ENV)
    if switch_interval is not None:
        sys.setswitchinterval(switch_interval)

    async def main() -> None:
        worker = Worker(app, capacity=capacity, name=name, on_hung=lambda: os._exit(70))
        loop = asyncio.get_running_loop()
        try:
            loop.add_signal_handler(signal.SIGTERM, worker.drain)
        except NotImplementedError:  # pragma: no cover - no signal handlers on this platform
            pass
        await worker.run(url, token=token, ssl=context)

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
