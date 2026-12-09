"""Worker connections, and sending work down them under leases.

Workers connect to the runtime. Each connection declares, in its `Hello`, the manifest it serves and a
ceiling per kind of work (invoke, observe, act). A connection whose manifest is in the deployed set joins
the pool of its code version.

A `Lease` is one credit of one kind on one connection. Work takes a lease before it holds anything else,
and `send` hands one item to the lease's connection in one synchronous step: before it nothing reached the
worker (`NotSent`), and after it any failure is a lost response (`Lost`). The item's one terminal message
returns the credit.

`serve_invocation` runs one invocation on a lease: it sends the `Invoke`, answers each `Fetch` the worker
sends for keys the body read and the snapshot lacked with `Values`, and returns the answer. Every invoker
uses it, with its own read at the invocation's time as the fetch.
"""

from __future__ import annotations

import asyncio
import enum
import inspect
import itertools
import logging
import time
from collections import OrderedDict, deque
from collections.abc import Awaitable, Callable, Hashable, Mapping
from dataclasses import dataclass, field
from typing import Any

from google.protobuf.message import DecodeError, Message
from pydantic import ValidationError

from mz_workflows.protocol import InvokeResponse, Manifest, manifest_hash, wire
from mz_workflows.protocol.session import BAD_HELLO, NOT_DEPLOYED, Channel, Closed
from mz_workflows.protocol.v2 import pb
from mz_workflows.protocol.v2.codec import SentInvoke, invoke_response, values_messages
from mz_workflows.runtime.watch import Park
from mz_workflows.tracing import span

log = logging.getLogger("mz_workflows.runtime")

MAX_MESSAGE_BYTES = 16 * 1024 * 1024
ENVELOPE_BYTES = 64 * 1024  # Room kept in a message for everything but a snapshot's keys and values.
HELLO_TIMEOUT = 10.0
POISON_LOSSES = 3  # Abnormal connection losses in a row after which an item is poison.
SUSPECT_MEMORY = 4096


class Kind(enum.Enum):
    INVOKE = "invoke"
    OBSERVE = "observe"
    ACT = "act"


_REQUEST = {Kind.INVOKE: "invoke", Kind.OBSERVE: "observe", Kind.ACT: "act"}
_ANSWER = {"round": Kind.INVOKE, "observed": Kind.OBSERVE, "acted": Kind.ACT}


class NotSent(Exception):
    """The lease's connection closed before the item was handed to it. Nothing reached the worker."""


class Lost(Exception):
    """The item was sent and has no answer: its connection closed, it passed its deadline, or the worker
    failed it (`internal`, `deadline`) without the body's answer. `closed` is whether the connection
    closed."""

    def __init__(self, message: str, *, closed: bool = False) -> None:
        super().__init__(message)
        self.closed = closed


class Refused(Park):
    """The worker refused the item without running it (`bad_request`, `not_found`, `code_version`,
    `too_large`), or the item is larger than the worker accepts and was not sent. Nothing is recorded,
    and the work is parked. `type` is the refusal, in lower case."""

    def __init__(self, type_: str, message: str) -> None:
        super().__init__(f"{type_}: {message}")
        self.type = type_


class ProtocolViolation(Exception):
    """The worker's answer or one of its fetches broke the protocol. Nothing is recorded."""


class Restart(Exception):
    """An invocation reached a limit of its read (`max_fetches`, `max_hold`) and was cancelled before its
    answer. `learned` are the keys its fetches named, in order: a new invocation at a new `read_at` sends
    them with its snapshot. The lease cannot send again until `given_up()` returns: await it after the
    read is closed."""

    def __init__(self, learned: list[str], fetches: int, given_up: Callable[[], Awaitable[None]] | None = None) -> None:
        super().__init__(f"restarted after {fetches} fetches")
        self.learned = learned
        self.fetches = fetches
        self._given_up = given_up

    async def given_up(self) -> None:
        """Waits until the worker gave the cancelled invocation up. Raises Lost when it does not answer
        within the dispatcher's timeout, or its connection closed."""
        if self._given_up is not None:
            await self._given_up()


class Throttled(Exception):
    """The worker did not run the item and asks for it again after `retry_after` seconds."""

    def __init__(self, retry_after: float) -> None:
        super().__init__(f"throttled for {retry_after}s")
        self.retry_after = retry_after


@dataclass
class _Item:
    id: int
    kind: Kind
    future: asyncio.Future
    lease: Lease
    keep: bool
    late: Callable[[Message], None] | None
    fetches: asyncio.Queue[list[str]] | None = None  # The keys of each Fetch received and not yet answered.
    ended: asyncio.Event = field(default_factory=asyncio.Event)  # Its terminal message came, or its connection closed.
    overdue_at: float | None = None
    timer: asyncio.TimerHandle | None = None
    expired: bool = False
    cancelled: bool = False  # The worker was told to give it up.


@dataclass(eq=False)
class Connection:
    """One worker's connection. `held` counts, per kind, the leases out on it and the items in flight."""

    name: str
    pool: str
    worker: str
    channel: Channel
    limits: dict[Kind, int]
    max_message_bytes: int
    held: dict[Kind, int] = field(default_factory=lambda: dict.fromkeys(Kind, 0))
    items: dict[int, _Item] = field(default_factory=dict)
    draining: bool = False
    closed: bool = False
    isolating: int = 0  # Suspect items leased or in flight: no act is sent meanwhile.

    def overdue(self, kind: Kind) -> bool:
        """Whether an item of `kind` passed its deadline with no terminal message."""
        now = time.monotonic()
        return any(i.kind is kind and i.overdue_at is not None and i.overdue_at <= now for i in self.items.values())

    def room(self, kind: Kind, *, suspect: bool = False) -> int:
        if self.closed or self.draining or self.overdue(kind):
            return 0
        if kind is Kind.ACT and self.isolating:
            return 0
        if suspect and self.held[Kind.ACT]:
            return 0
        return self.limits[kind] - self.held[kind]


class Lease:
    """One credit of one kind on one connection. `release` gives it back before it is sent, or after a
    kept lease's last item was answered. A lease whose item was sent is given back by the item's terminal
    message: releasing a kept lease while its item is in flight gives it back then."""

    def __init__(self, dispatcher: Dispatcher, connection: Connection, kind: Kind, key: Hashable, suspect: bool):
        self._dispatcher = dispatcher
        self.connection = connection
        self.kind = kind
        self.key = key
        self._suspect = suspect
        self._in_flight = False
        self._released = False
        self._done = False  # Released by its holder while an item was in flight.

    @property
    def alive(self) -> bool:
        """Whether an item can still be handed to the connection."""
        return not self._released and not self.connection.closed

    @property
    def pool(self) -> str:
        return self.connection.pool

    def release(self) -> None:
        """Gives the credit back. Does nothing once given back. While an item sent on it is in flight, the
        item's terminal message gives it back."""
        if self._released:
            return
        if self._in_flight:
            self._done = True
            return
        self._released = True
        self._dispatcher._free(self)


class Dispatcher:
    """Accepts worker connections and hands out leases on them.

    `pool_of` maps a manifest hash to the code version it is deployed as, or None when it is not in the
    deployed set. `limits` is the most items of each kind the runtime keeps in flight on one connection.
    An item is sent with `deadline` seconds for the worker to answer in, and is lost when no terminal
    message came `timeout` seconds after it was sent; from then its credit is overdue, and its connection
    gets no more work of that kind until the terminal message arrives.

    Each of `listeners` is called with `(pool, kind, room)` when credit of `kind` frees in `pool`, and each
    of `pool_listeners` with `(pool, connected)` when a pool gains its first worker or loses its last."""

    def __init__(
        self,
        pool_of: Callable[[str], str | None],
        *,
        limits: dict[Kind, int] | None = None,
        max_message_bytes: int = MAX_MESSAGE_BYTES,
        deadline: float = 48.0,
        timeout: float = 60.0,
        ping_interval: float = 20.0,
        max_fetches: int = 8,
        max_keys: int = 10_000,
        max_hold: float = 5.0,
    ) -> None:
        self.pool_of = pool_of
        self.limits = {Kind.INVOKE: 16, Kind.OBSERVE: 128, Kind.ACT: 32} | (limits or {})
        self.max_message_bytes = max_message_bytes
        self.deadline = deadline
        self.timeout = timeout
        self.ping_interval = ping_interval
        self.max_fetches = max_fetches
        self.max_keys = max_keys
        self.max_hold = max_hold
        self.pools: dict[str, list[Connection]] = {}
        self.listeners: list[Callable[[str, Kind, int], None]] = []
        self.pool_listeners: list[Callable[[str, bool], None]] = []
        self.sent = dict.fromkeys(Kind, 0)  # Items handed to a connection, for tests and metrics.
        self._ids = itertools.count(1)
        self._names = itertools.count(1)
        self._waiters: dict[tuple[str, Kind], deque[tuple[asyncio.Future, Hashable]]] = {}
        self._losses: OrderedDict[Hashable, int] = OrderedDict()
        self._closing = False

    # Pools.

    def connected(self, pool: str) -> bool:
        """Whether a worker of `pool` is connected and taking work."""
        return any(not c.closed and not c.draining for c in self.pools.get(pool, ()))

    def room(self, pool: str, kind: Kind) -> int:
        """The credits of `kind` free in `pool`."""
        return sum(max(0, c.room(kind)) for c in self.pools.get(pool, ()))

    def waiting(self) -> bool:
        """Whether a `lease` call waits on a pool that has a connected worker."""
        return any(
            self.connected(pool) and any(not fut.done() for fut, _ in waiters)
            for (pool, _), waiters in self._waiters.items()
        )

    # Leases.

    def try_lease(self, pool: str, kind: Kind, *, key: Hashable = None) -> Lease | None:
        """A lease on the connection of `pool` with the most room for `kind`, or None. Never waits. `key`
        names the item for the suspect rules: an item lost with its connection is sent next only to a
        connection with no act leased or in flight, and no act is leased there while it runs."""
        suspect = key is not None and key in self._losses
        best, most = None, 0
        for c in self.pools.get(pool, ()):
            room = c.room(kind, suspect=suspect)
            if room > most:
                best, most = c, room
        if best is None:
            return None
        best.held[kind] += 1
        if suspect:
            best.isolating += 1
        return Lease(self, best, kind, key, suspect)

    async def lease(self, pool: str, kind: Kind, *, timeout: float | None = None, key: Hashable = None) -> Lease | None:
        """A lease of `kind` in `pool`, waiting for one, in arrival order, for at most `timeout` seconds
        (for ever when None). None when the time ran out. For background tasks: a queue handler raises
        `Waiting` instead, so it holds no queue slot while it waits."""
        got = self.try_lease(pool, kind, key=key)
        if got is not None:
            return got
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        waiters = self._waiters.setdefault((pool, kind), deque())
        entry = (fut, key)
        waiters.append(entry)
        try:
            return await asyncio.wait_for(asyncio.shield(fut), timeout)
        except TimeoutError:
            return self._abandon(fut)
        except asyncio.CancelledError:
            if (got := self._abandon(fut)) is not None:
                got.release()
            raise
        finally:
            if entry in waiters:
                waiters.remove(entry)

    @staticmethod
    def _abandon(fut: asyncio.Future) -> Lease | None:
        """Stops waiting on `fut`. Returns the lease it was already given, if any."""
        if fut.done() and not fut.cancelled():
            return fut.result()
        fut.cancel()
        return None

    def _free(self, lease: Lease) -> None:
        conn = lease.connection
        conn.held[lease.kind] -= 1
        if lease._suspect:
            conn.isolating -= 1
        if not conn.closed:
            self._notify(conn.pool, lease.kind)
            if lease.kind is Kind.ACT or lease._suspect:
                # A suspect waits for a connection with no act, and an act for one with no suspect.
                for kind in Kind:
                    if kind is not lease.kind:
                        self._notify(conn.pool, kind)

    def _notify(self, pool: str, kind: Kind) -> None:
        waiters = self._waiters.get((pool, kind))
        while waiters:
            fut, key = waiters[0]
            if fut.done():
                waiters.popleft()
                continue
            got = self.try_lease(pool, kind, key=key)
            if got is None:
                break
            waiters.popleft()
            fut.set_result(got)
        room = self.room(pool, kind)
        if room > 0:
            for listener in self.listeners:
                listener(pool, kind, room)

    # Suspects.

    def losses(self, key: Hashable) -> int:
        """How many times in a row the item `key` was in flight on a connection that closed without
        draining."""
        return self._losses.get(key, 0)

    def poisoned(self, key: Hashable) -> bool:
        return self.losses(key) >= POISON_LOSSES

    def forget(self, key: Hashable) -> None:
        self._losses.pop(key, None)

    # Sending.

    def send(
        self,
        lease: Lease,
        message: pb.Invoke | pb.Observe | pb.Act,
        *,
        keep: bool = False,
        late: Callable[[Message], None] | None = None,
    ) -> asyncio.Future:
        """Hands `message` to the lease's connection and returns a future of its answer: the `RoundResult`,
        `ObserveResult` or `ActResult` when the body's outcome is in it.

        Raises NotSent when the connection closed first, and Refused (`too_large`) when the message is
        larger than the worker accepts; either way nothing was sent and the lease is given back. The
        future raises Lost, Refused or Throttled. With `keep`, the lease is not given back when the answer
        arrives: it can send again, and the caller releases it. `late` is called with the terminal message
        of an item the future already gave up on at its deadline. A worker that sends a `Fetch` for an
        item sent this way breaks the protocol: `serve_invocation` sends the invocations that may fetch."""
        return self._hand(lease, message, keep, late).future

    def _hand(
        self,
        lease: Lease,
        message: pb.Invoke | pb.Observe | pb.Act,
        keep: bool,
        late: Callable[[Message], None] | None = None,
        fetches: asyncio.Queue[list[str]] | None = None,
    ) -> _Item:
        conn = lease.connection
        if lease._in_flight or lease._released:
            raise RuntimeError("a lease sends one item at a time")
        if not lease.alive:
            lease.release()
            raise NotSent(f"connection {conn.name} closed before the item was handed to it")
        request = pb.RuntimeMessage(id=next(self._ids))
        getattr(request, _REQUEST[lease.kind]).CopyFrom(message)
        data = request.SerializeToString()
        if len(data) > conn.max_message_bytes:
            lease.release()
            raise Refused("too_large", f"a {len(data)} byte message; the worker accepts {conn.max_message_bytes}")
        loop = asyncio.get_running_loop()
        item = _Item(request.id, lease.kind, loop.create_future(), lease, keep, late, fetches)
        try:
            conn.channel.send(data)
        except Closed:
            lease.release()
            raise NotSent(f"connection {conn.name} closed before the item was handed to it") from None
        lease._in_flight = True
        conn.items[item.id] = item
        self.sent[lease.kind] += 1
        item.timer = loop.call_later(self.timeout, self._expire, conn, item)
        return item

    @staticmethod
    def _tell(conn: Connection, message: pb.RuntimeMessage) -> None:
        """Sends a control message about an item in flight: `values` or `cancel`. Lost with the connection."""
        try:
            conn.channel.send(message.SerializeToString())
        except Closed:
            pass

    def _abandon_item(self, conn: Connection, item: _Item, reason: pb.Cancel.Reason) -> None:
        """Stops waiting for an invocation's answer: the worker is told, the item's future is settled, and
        its credit comes back with its terminal message."""
        if item.id not in conn.items or item.cancelled:
            return
        item.cancelled = True
        item.fetches = None
        if not item.future.done():
            item.future.cancel()
        self._tell(conn, pb.RuntimeMessage(id=item.id, cancel=pb.Cancel(reason=reason)))

    def _expire(self, conn: Connection, item: _Item) -> None:
        """The item got no terminal message in time: its future is lost, and its credit stays out."""
        if item.id not in conn.items or item.expired:
            return
        item.expired = True
        item.overdue_at = time.monotonic()
        if not item.future.done():
            item.future.set_exception(Lost(f"no answer from {conn.name} within {self.timeout}s"))
        if item.kind is not Kind.ACT and not conn.closed:  # An act's body cannot be stopped.
            self._tell(conn, pb.RuntimeMessage(id=item.id, cancel=pb.Cancel(reason=pb.Cancel.DEADLINE)))
        log.warning(
            "%s: %s item %d is overdue; no more %s work goes there",
            conn.name,
            item.kind.value,
            item.id,
            item.kind.value,
        )

    def _terminal(self, conn: Connection, item: _Item, answer: Any) -> None:
        if item.timer is not None:
            item.timer.cancel()
        item.ended.set()
        lease = item.lease
        lease._in_flight = False
        if lease.key is not None:
            self._losses.pop(lease.key, None)
        outcome: Any = answer
        error = None
        which = answer.WhichOneof("outcome") if item.kind is not Kind.INVOKE else None
        item_error = None
        if item.kind is Kind.INVOKE:
            if answer.HasField("error"):
                item_error = answer.error
        elif which == "error":
            item_error = answer.error
        elif which == "throttled":
            error = Throttled(answer.throttled.retry_after_ms / 1000)
        elif which is None:
            error = Lost(f"{conn.name} answered with no outcome")
        if item_error is not None:
            name = pb.ItemError.Type.Name(item_error.type).lower()
            if item_error.type in (pb.ItemError.INTERNAL, pb.ItemError.DEADLINE):
                error = Lost(f"{conn.name} failed the item: {name}: {item_error.message}")
            else:
                error = Refused(name, item_error.message)
        if item.future.done():
            if item.late is not None and error is None:
                try:
                    item.late(outcome)
                except Exception:  # a late answer's handler must not break the connection
                    log.exception("%s: handling a late answer failed", conn.name)
        elif error is not None:
            item.future.set_exception(error)
        else:
            item.future.set_result(outcome)
        if not item.keep or lease._done or conn.closed:
            lease.release()

    # Connections.

    async def serve(self, channel: Channel, *, peer: str = "") -> None:
        """Runs one worker connection until it closes: reads its `Hello`, answers `Welcome` or closes with
        the reason, and routes its answers. Every item in flight when it closes is lost."""
        conn = await self._hello(channel, peer)
        if conn is None:
            return
        try:
            while True:
                data = await channel.recv()
                try:
                    msg = pb.WorkerMessage.FromString(data)
                except DecodeError:
                    await channel.close(1002, "a message did not decode")
                    return
                body = msg.WhichOneof("body")
                if body == "draining":
                    if not conn.draining:
                        conn.draining = True
                        log.info("%s is draining", conn.name)
                        self._pool_changed(conn.pool, was=True)
                    continue
                item = conn.items.get(msg.id)
                if (
                    body == "fetch"
                    and item is not None
                    and item.kind is Kind.INVOKE
                    and (item.fetches is not None or item.future.done())
                ):
                    if item.fetches is not None:  # Else its answer is no longer waited for: nothing to fetch.
                        item.fetches.put_nowait(list(msg.fetch.keys))
                    continue
                kind = _ANSWER.get(body or "")
                if kind is None or item is None or item.kind is not kind:
                    await channel.close(1002, f"message {body or 'empty'} for unknown request {msg.id}")
                    return
                del conn.items[msg.id]
                self._terminal(conn, item, getattr(msg, body))
        except Closed as e:
            if not self._closing and not conn.draining:
                log.warning("%s closed: %s", conn.name, e)
        finally:
            self._closed(conn)

    async def _hello(self, channel: Channel, peer: str) -> Connection | None:
        try:
            data = await asyncio.wait_for(channel.recv(), HELLO_TIMEOUT)
            msg = pb.WorkerMessage.FromString(data)
            if msg.WhichOneof("body") != "hello":
                raise ValueError("the first message must be Hello")
            hello = msg.hello
            manifest = Manifest.model_validate(wire.loads(hello.manifest))
        except (Closed, TimeoutError):
            await channel.close(BAD_HELLO, "no Hello")
            return None
        except (DecodeError, ValueError) as e:
            await channel.close(BAD_HELLO, f"bad Hello: {str(e)[:80]}")
            return None
        digest = manifest_hash(manifest)
        pool = self.pool_of(digest)
        if pool is None or self._closing:
            reason = f"code version {manifest.code_version} with manifest {digest[:12]} is not deployed: deploy first"
            log.warning("refused worker %s%s: %s", hello.worker, f" at {peer}" if peer else "", reason)
            await channel.close(NOT_DEPLOYED, reason)
            return None
        ceilings = {
            Kind.INVOKE: hello.capacity.invoke,
            Kind.OBSERVE: hello.capacity.observe,
            Kind.ACT: hello.capacity.act,
        }
        limits = {k: min(ceilings[k], self.limits[k]) for k in Kind}
        conn = Connection(
            name=f"{pool}#{next(self._names)}",
            pool=pool,
            worker=hello.worker,
            channel=channel,
            limits=limits,
            max_message_bytes=hello.max_message_bytes or MAX_MESSAGE_BYTES,
        )
        welcome = pb.RuntimeMessage(
            welcome=pb.Welcome(
                code_version=pool,
                connection=conn.name,
                effective=pb.Capacity(invoke=limits[Kind.INVOKE], observe=limits[Kind.OBSERVE], act=limits[Kind.ACT]),
                limits=pb.Limits(
                    max_message_bytes=self.max_message_bytes,
                    max_fetches=self.max_fetches,
                    max_keys=self.max_keys,
                    max_hold_ms=int(self.max_hold * 1000),
                ),
                ping_interval_ms=int(self.ping_interval * 1000),
            )
        )
        try:
            channel.send(welcome.SerializeToString())
        except Closed:
            return None
        was = self.connected(pool)
        self.pools.setdefault(pool, []).append(conn)
        log.info("worker %s connected as %s (%s)", hello.worker, conn.name, {k.value: v for k, v in limits.items()})
        self._pool_changed(pool, was=was)
        for kind in Kind:
            self._notify(pool, kind)
        return conn

    def _pool_changed(self, pool: str, *, was: bool) -> None:
        now = self.connected(pool)
        if now == was:
            return
        if now:
            log.info("code version %s has a worker again", pool)
        elif not self._closing:
            log.warning("code version %s has no worker: its work waits", pool)
        for listener in self.pool_listeners:
            listener(pool, now)

    def _closed(self, conn: Connection) -> None:
        if conn.closed:
            return
        was = self.connected(conn.pool)
        conn.closed = True
        conns = self.pools.get(conn.pool, [])
        if conn in conns:
            conns.remove(conn)
        items, conn.items = conn.items, {}
        for item in items.values():
            if item.timer is not None:
                item.timer.cancel()
            item.ended.set()
            lease = item.lease
            lease._in_flight = False
            if lease.key is not None and not conn.draining and not self._closing and not item.expired:
                self._losses[lease.key] = self._losses.get(lease.key, 0) + 1
                self._losses.move_to_end(lease.key)
                while len(self._losses) > SUSPECT_MEMORY:
                    self._losses.popitem(last=False)
            if not item.future.done():
                item.future.set_exception(Lost(f"connection {conn.name} closed", closed=True))
            lease.release()
        self._pool_changed(conn.pool, was=was)

    async def close(self, code: int = 1012, reason: str = "the runtime is restarting") -> None:
        """Closes every connection. Items in flight are lost."""
        self._closing = True
        for conns in list(self.pools.values()):
            for conn in list(conns):
                try:
                    await conn.channel.close(code, reason)
                except Exception:  # noqa: BLE001 - closing is best effort
                    pass
                self._closed(conn)


Fetch = Callable[[list[str]], Mapping[str, str] | Awaitable[Mapping[str, str]]]


async def serve_invocation(
    lease: Lease,
    invoke: SentInvoke,
    fetch: Fetch,
    *,
    max_fetches: int | None = None,
    max_hold: float | None = None,
    max_keys: int = 10_000,
    opened: float | None = None,
) -> tuple[SentInvoke, InvokeResponse]:
    """Runs one invocation on the lease's worker and returns it as sent, with every key its fetches were
    answered with, and its answer. The lease is kept: the caller releases it.

    `fetch(keys)` is the engine's read at `invoke.read_at`: it returns the JSON text of each key that is
    present, and every key it leaves out is absent. It is called, or awaited, once per `Fetch`, with the
    keys the worker named that were not sent yet. A value is recorded from what `fetch` returned, never
    from the worker.

    A read that can be held only so long passes `max_fetches` and `max_hold` (seconds): a `Fetch` past
    either gets `Cancel{RESTART}` in place of `Values`, and Restart is raised at once. `max_hold` counts
    from `opened`, the `time.monotonic()` at which the caller's read began (default: when the Invoke is
    sent). The caller closes its read, awaits `Restart.given_up()`, and invokes again at a new `read_at`,
    with a new invocation ID and the learned keys.

    Raises ProtocolViolation when a `Fetch` names no key that was not sent or the answer breaks a
    structural rule, RuntimeError when its fetches name more than `max_keys` keys, Refused (`too_large`) when
    one value is larger than a message the worker accepts, and what `Dispatcher.send` raises and its future
    raises: NotSent, Lost, Refused. Errors of `fetch` propagate. In each case the worker is told to give
    the invocation up, and nothing was answered.

    The invocation is one `serve` span, with the number of fetches it answered (`fetches`) and the time
    `fetch` took (`fetch_ms`)."""
    dispatcher, conn = lease._dispatcher, lease.connection
    what = f"{invoke.workflow}/{invoke.case_id}"
    fetches: asyncio.Queue[list[str]] = asyncio.Queue()
    values: dict[str, str] = {}
    absent: set[str] = set()
    learned: list[str] = []
    started = time.monotonic() if opened is None else opened
    count = 0
    fetching = 0.0  # Seconds spent in `fetch`.
    with span("serve", keys=len(invoke.values) + len(invoke.absent)) as s:
        item = dispatcher._hand(lease, invoke.message(int(dispatcher.deadline * 1000)), True, None, fetches)
        asked = asyncio.ensure_future(fetches.get())
        try:
            while True:
                await asyncio.wait({item.future, asked}, return_when=asyncio.FIRST_COMPLETED)
                if item.future.done():
                    break
                keys = [k for k in dict.fromkeys(asked.result()) if not invoke.knows(k) and k not in values]
                keys = [k for k in keys if k not in absent]
                asked = asyncio.ensure_future(fetches.get())
                if not keys:
                    raise ProtocolViolation(f"{what}: a Fetch named no key that was not sent")
                count += 1
                learned += keys
                if len(learned) > max_keys:
                    raise RuntimeError(f"{what}: fetched more than {max_keys} keys")
                over = max_fetches is not None and count > max_fetches
                if over or (max_hold is not None and time.monotonic() - started > max_hold):
                    dispatcher._abandon_item(conn, item, pb.Cancel.RESTART)

                    async def given_up(item: _Item = item) -> None:
                        try:
                            await asyncio.wait_for(item.ended.wait(), dispatcher.timeout)
                        except TimeoutError:
                            raise Lost(f"no answer from {conn.name} to a cancelled invocation") from None
                        if conn.closed:
                            raise Lost(f"connection {conn.name} closed", closed=True)

                    raise Restart(learned, count - 1, given_up)
                reading = time.monotonic()
                found = fetch(keys)
                if inspect.isawaitable(found):
                    found = await found
                fetching += time.monotonic() - reading
                present = {k: found[k] for k in keys if k in found}
                gone = [k for k in keys if k not in found]
                try:
                    messages = values_messages(invoke.read_at, present, gone, conn.max_message_bytes - ENVELOPE_BYTES)
                except ValueError as e:
                    limit = conn.max_message_bytes
                    raise Refused("too_large", f"{what}: the value of {e} is over the {limit} bytes") from None
                values.update(present)
                absent.update(gone)
                for m in messages:
                    dispatcher._tell(conn, pb.RuntimeMessage(id=item.id, values=m))
            s.set_attribute("mz_workflows.fetches", count)
            s.set_attribute("mz_workflows.fetch_ms", round(fetching * 1000, 3))
            try:
                res = invoke_response(item.future.result())
            except (ValidationError, ValueError) as e:
                raise ProtocolViolation(f"{what}: {e}") from e
            s.set_attribute("mz_workflows.status", res.status)
            return invoke.with_values(values, absent), res
        finally:
            asked.cancel()
            dispatcher._abandon_item(conn, item, pb.Cancel.SUPERSEDED)
