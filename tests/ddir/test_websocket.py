"""The ddir engine served over a real WebSocket: the runtime listens on a loopback port and a `Worker` on its
own thread and event loop dials it, as `mz-workflows serve` does. Every message on the socket is recorded,
so the tests check the protocol as sent: each invocation is one `Invoke` and one answer, with `Fetch` and
`Values` in between when a body reads a key its snapshot lacks, and no restart."""

from __future__ import annotations

import asyncio
import threading
import time
from collections import Counter, defaultdict
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import pytest

from mz_workflows.ddir.server import server_binary
from mz_workflows.protocol.session import Channel, WebSocketChannel
from mz_workflows.protocol.v2 import pb
from mz_workflows.runtime.listener import listen, port_of
from mz_workflows.sdk.timescale import scaled
from mz_workflows.sdk.worker import Worker
from tests.sim.test_body import ask, chat, flags, gates, mail, mark, orders, stepper

WAIT = timedelta(seconds=60)


@dataclass
class Wire:
    """Every message sent either way on the connections it wrapped, by request id."""

    sent: dict[int, list[str]] = field(default_factory=lambda: defaultdict(list))
    answered: dict[int, list[str]] = field(default_factory=lambda: defaultdict(list))
    invokes: Counter[str] = field(default_factory=Counter)
    fetched: list[list[str]] = field(default_factory=list)
    cancels: list[int] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def wrap(self, channel: Channel) -> Channel:
        return _Recorded(channel, self)

    def runtime_sent(self, data: bytes) -> None:
        message = pb.RuntimeMessage.FromString(data)
        body = message.WhichOneof("body")
        with self.lock:
            self.sent[message.id].append(body or "")
            if body == "invoke":
                self.invokes[message.invoke.invocation_id] += 1
            elif body == "cancel":
                self.cancels.append(message.cancel.reason)

    def worker_sent(self, data: bytes) -> None:
        message = pb.WorkerMessage.FromString(data)
        body = message.WhichOneof("body")
        with self.lock:
            self.answered[message.id].append(body or "")
            if body == "fetch":
                self.fetched.append(list(message.fetch.keys))

    def invoke_ids(self) -> list[int]:
        with self.lock:
            return [i for i, bodies in self.sent.items() if "invoke" in bodies]


class _Recorded:
    """A channel that records what passes through it to a `Wire` and otherwise behaves as `inner`."""

    def __init__(self, inner: Channel, wire: Wire) -> None:
        self._inner = inner
        self._wire = wire

    @property
    def closed(self) -> bool:
        return self._inner.closed

    def send(self, data: bytes) -> None:
        self._inner.send(data)
        self._wire.runtime_sent(data)

    async def recv(self) -> bytes:
        data = await self._inner.recv()
        self._wire.worker_sent(data)
        return data

    async def close(self, code: int = 1000, reason: str = "") -> None:
        await self._inner.close(code, reason)


@dataclass
class Served:
    sim: Any
    wire: Wire
    url: str


@pytest.fixture(scope="module")
def served() -> Iterator[Served]:
    if server_binary() is None:
        pytest.skip("set $MZ_WORKFLOWS_DDIR_SERVER to a ddir_server binary")
    from mz_workflows.ddir.testing import DdirSimulation

    with DdirSimulation(
        chat, stepper, actions=[mail, mark], observables=[ask], views=[flags, gates, orders], time_scale=1800
    ) as sim:
        sim.observable(ask).returns("verdict")
        sim.stop_workers()
        wire = Wire()
        dispatcher = sim.runtime.dispatcher
        serve = dispatcher.serve

        async def recorded(channel: Channel, *, peer: str = "") -> None:
            await serve(wire.wrap(channel), peer=peer)

        dispatcher.serve = recorded
        server = sim._call(listen(dispatcher, "127.0.0.1", 0))
        url = f"ws://127.0.0.1:{port_of(server)}/connect"

        worker = Worker(sim.endpoint, name="socket")
        loop = asyncio.new_event_loop()

        def run() -> None:
            async def main() -> None:
                with scaled(sim._factor):
                    await worker.run(url, backoff=0.05)

            loop.run_until_complete(main())

        thread = threading.Thread(target=run, name="socket-worker", daemon=True)
        thread.start()
        deadline = time.monotonic() + WAIT.total_seconds()
        while not dispatcher.connected(sim.endpoint.code_version):
            assert time.monotonic() < deadline, "the worker did not connect over the socket"
            time.sleep(0.02)
        try:
            yield Served(sim, wire, url)
        finally:
            loop.call_soon_threadsafe(worker.drain)
            thread.join(WAIT.total_seconds())
            worker.close()

            async def close() -> None:
                server.close()
                await server.wait_closed()

            sim._call(close())


def test_the_worker_is_on_a_socket_and_not_in_memory(served: Served) -> None:
    sim = served.sim
    assert not sim.workers, "the in-memory workers are stopped"
    [conn] = sim.runtime.dispatcher.pools[sim.endpoint.code_version]
    assert isinstance(conn.channel, _Recorded) and isinstance(conn.channel._inner, WebSocketChannel)


def test_a_case_that_fetches_observes_and_commits_runs_over_the_socket(served: Served) -> None:
    sim, wire = served.sim, served.wire
    sim.table(orders).insert({"id": "w1", "total": 10})
    sim.start(chat, "w1", {"gate": "w1"})
    sim.send(chat, "w1", "message", {"text": "hi", "order": "w1"})
    sim.settle()
    sim.table(gates).insert({"id": "w1", "open": True})
    assert sim.case(chat, "w1").result(WAIT).output == 1
    sim.settle()
    assert [m.id for m in sim.action(mail).applied() if m.id.startswith("w1/")] == ["w1/0"]
    assert sim.observable(ask).calls() == [("answer hi for a total of 10",)]
    assert wire.invoke_ids(), "invocations went over the socket"
    assert any("row:" in k for keys in wire.fetched for k in keys), "a body fetched a row mid-invocation"


def test_each_invocation_is_one_invoke_and_one_answer(served: Served) -> None:
    """Phase 2's exit check: a body that reads keys its snapshot lacks fetches them and goes on, so an
    invocation is one `Invoke` and one `RoundResult`, with every `Fetch` answered by `Values` under the
    `Invoke`'s id, and no restart."""
    sim, wire = served.sim, served.wire
    sim.table(flags).insert({"id": "s1", "n": 2})
    sim.start(stepper, "s1", {"flag": "s1", "gate": "s1"})
    sim.settle()
    sim.table(gates).insert({"id": "s1", "open": True})
    sim.case(stepper, "s1").result(WAIT)
    sim.settle()

    with wire.lock:
        assert not wire.cancels, "no invocation was cancelled or restarted"
        repeated = {i: n for i, n in wire.invokes.items() if n != 1}
        assert not repeated, f"an invocation was sent more than once: {repeated}"
        for request_id, bodies in wire.sent.items():
            if "invoke" not in bodies:
                continue
            answers = wire.answered.get(request_id, [])
            assert answers.count("round") == 1, f"invoke {request_id} answered {answers}"
            assert answers[-1] == "round", f"invoke {request_id}: the answer is last, got {answers}"
            fetches = answers.count("fetch")
            assert bodies == ["invoke", *["values"] * fetches], f"invoke {request_id}: sent {bodies}"
        assert wire.fetched, "the workload fetched, so the check covers mid-invocation reads"
