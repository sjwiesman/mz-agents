"""Worker connections, and sending work down them under leases.

Workers connect to the runtime. Each connection declares, in its `Hello`, the manifest it serves and a
ceiling per kind of work (invoke, observe, act). A connection whose manifest is in the deployed set joins
the pool of its code version.

A `Lease` is one credit of one kind on one connection. Work takes a lease before it holds anything else,
and `send` hands one item to the lease's connection in one synchronous step: before it nothing reached the
worker (`NotSent`), and after it any failure is a lost response (`Lost`). The item's one terminal message
returns the credit.
"""

from __future__ import annotations

import asyncio
import enum
import itertools
import logging
import time
from collections import OrderedDict, deque
from collections.abc import Callable, Hashable
from dataclasses import dataclass, field
from typing import Any

from google.protobuf.message import DecodeError, Message

from mz_workflows.protocol import Manifest, manifest_hash, wire
from mz_workflows.protocol.session import BAD_HELLO, NOT_DEPLOYED, Channel, Closed
from mz_workflows.protocol.v2 import pb
from mz_workflows.runtime.watch import Park

log = logging.getLogger("mz_workflows.runtime")

MAX_MESSAGE_BYTES = 16 * 1024 * 1024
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
    overdue_at: float | None = None
    timer: asyncio.TimerHandle | None = None
    expired: bool = False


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
    message."""

    def __init__(self, dispatcher: Dispatcher, connection: Connection, kind: Kind, key: Hashable, suspect: bool):
        self._dispatcher = dispatcher
        self.connection = connection
        self.kind = kind
        self.key = key
        self._suspect = suspect
        self._in_flight = False
        self._released = False

    @property
    def alive(self) -> bool:
        """Whether an item can still be handed to the connection."""
        return not self._released and not self.connection.closed

    @property
    def pool(self) -> str:
        return self.connection.pool

    def release(self) -> None:
        """Gives the credit back. Does nothing once given back, or while an item sent on it is in flight
        (the terminal message gives it back)."""
        if self._released or self._in_flight:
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
        max_keys: int = 10_000,
        max_hold: float = 5.0,
    ) -> None:
        self.pool_of = pool_of
        self.limits = {Kind.INVOKE: 16, Kind.OBSERVE: 128, Kind.ACT: 32} | (limits or {})
        self.max_message_bytes = max_message_bytes
        self.deadline = deadline
        self.timeout = timeout
        self.ping_interval = ping_interval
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
        of an item the future already gave up on at its deadline."""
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
        item = _Item(request.id, lease.kind, loop.create_future(), lease, keep, late)
        try:
            conn.channel.send(data)
        except Closed:
            lease.release()
            raise NotSent(f"connection {conn.name} closed before the item was handed to it") from None
        lease._in_flight = True
        conn.items[item.id] = item
        self.sent[lease.kind] += 1
        item.timer = loop.call_later(self.timeout, self._expire, conn, item)
        return item.future

    def _expire(self, conn: Connection, item: _Item) -> None:
        """The item got no terminal message in time: its future is lost, and its credit stays out."""
        if item.id not in conn.items or item.expired:
            return
        item.expired = True
        item.overdue_at = time.monotonic()
        if not item.future.done():
            item.future.set_exception(Lost(f"no answer from {conn.name} within {self.timeout}s"))
        if item.kind is not Kind.ACT and not conn.closed:  # An act's body cannot be stopped.
            cancel = pb.RuntimeMessage(id=item.id, cancel=pb.Cancel(reason=pb.Cancel.DEADLINE))
            try:
                conn.channel.send(cancel.SerializeToString())
            except Closed:
                pass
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
        if not item.keep or conn.closed:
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
                kind = _ANSWER.get(body or "")
                item = conn.items.get(msg.id)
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
