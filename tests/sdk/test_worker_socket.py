"""How a worker of the async SDK ends a job and its connection, on the native core and a real socket.

The traces cover the frames of a job that succeeds. These tests cover the ways in which one stops.
"""

import asyncio
import signal
import subprocess
import sys
from collections.abc import Callable
from contextlib import suppress
from typing import Any

import pytest
from pydantic import BaseModel
from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosed, ConnectionClosedError

from mz_workflows import App, Ctx
from mz_workflows.sdk import worker
from mz_workflows.sdk.process import Process, Seat
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.packet_pb2 import Cause
from tests.wire import serve


class Order(BaseModel):
    zone: str


class Rate(BaseModel):
    price: int


def pricing(log: list[str], before: Callable[[], None] = lambda: None) -> App:
    """A workflow that reads one row. It logs the price and its cleanup."""
    app = App("pricing")
    orders = app.view("app.orders", "id", Order)
    rates = app.view("app.rates", "zone", Rate)

    @app.workflow(over=orders, uses=[rates])
    async def total(ctx: Ctx, order: Order) -> int:
        try:
            before()
            rate = ctx.rows(rates).get(order.zone)
            assert rate
            log.append(f"price {rate.price}")
            return rate.price
        finally:
            log.append("cleanup")

    return app


def frame(epoch: int = 10, **message: Any) -> pb.Frame:
    return pb.Frame(assignment=pb.AssignmentId(slot=1, epoch=epoch), **message)


def invoke(epoch: int = 10) -> pb.Frame:
    return frame(epoch, invoke=pb.Invoke(owner="total:A", fn="total", args='{"zone":"West"}'))


def waits(sent: pb.Frame) -> bool:
    """Whether the worker waits after this frame, for a row or for the next job."""
    return not sent.HasField("batch") or sent.batch.facts[-1].HasField("fetch")


def kinds(sent: list[pb.Frame]) -> list[str | None]:
    return [message.WhichOneof("message") for message in sent]


async def converse(app: App, sent: list[pb.Frame], *replies: pb.Frame, code: int | None = 1000) -> None:
    """Send a reply whenever the worker waits, and then close. Without a code, cancel the worker instead.

    `sent` gets every frame of the worker. An error of the worker is raised once its connection is over.
    """
    waiting, done = asyncio.Event(), asyncio.Event()

    async def peer(socket: ServerConnection) -> None:
        async def receive() -> pb.Frame:
            sent.append(pb.Frame.FromString(await socket.recv(decode=False)))
            return sent[-1]

        try:
            with suppress(ConnectionClosed):
                await receive()
                for reply in replies:
                    await socket.send(reply.SerializeToString())
                    while not waits(await receive()):
                        pass
                waiting.set()
                if code is not None:
                    await socket.close(code)
                while True:
                    await receive()
        finally:
            done.set()

    async with asyncio.timeout(10), serve(peer, "127.0.0.1", 0) as server:
        address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/connect"
        working = asyncio.create_task(worker.serve(app, address))
        if code is None:
            await waiting.wait()
            working.cancel()
        try:
            await working
        finally:
            await done.wait()


def test_a_blocked_row_ends_the_job_and_the_next_one_starts_from_the_top():
    log: list[str] = []
    sent: list[pb.Frame] = []
    blocked = frame(values=pb.Values(read_id=1, blocked=True))
    found = frame(11, values=pb.Values(read_id=1, payload='{"price":4}'))
    asyncio.run(converse(pricing(log), sent, invoke(), blocked, invoke(11), found))
    assert log == ["cleanup", "price 4", "cleanup"]
    ends = [fact.end for message in sent for fact in message.batch.facts if fact.HasField("end")]
    assert ends == [pb.End(suspended=True), pb.End(result="4")]
    assert [message.assignment.epoch for message in sent if message.HasField("finish")] == [10, 11]


def test_an_error_ends_its_call_and_its_details_stay_here():
    log: list[str] = []
    sent: list[pb.Frame] = []

    def fail() -> None:
        raise ValueError("secret")

    asyncio.run(converse(pricing(log, fail), sent, invoke()))
    assert log == ["cleanup"]
    assert kinds(sent) == ["hello", "batch", "finish"]
    failure = sent[1].batch.facts[-1].end.failure
    assert failure.startswith("ValueError at test_worker_socket.py:") and "secret" not in str(sent)


def test_a_cancelled_worker_unwinds_its_job_and_sends_nothing_more():
    log: list[str] = []
    sent: list[pb.Frame] = []
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(converse(pricing(log), sent, invoke(), code=None))
    assert log == ["cleanup"]
    assert kinds(sent) == ["hello", "batch"]


@pytest.mark.parametrize("code", [1000, 1001, 1011])
def test_the_close_code_says_whether_an_idle_worker_failed(code: int):
    sent: list[pb.Frame] = []
    if code == 1011:
        with pytest.raises(ConnectionClosedError):
            asyncio.run(converse(pricing([]), sent, code=code))
    else:
        asyncio.run(converse(pricing([]), sent, code=code))
    assert kinds(sent) == ["hello"]


@pytest.mark.parametrize("code", [1000, 1001, 1011])
def test_a_close_during_a_job_unwinds_it(code: int):
    log: list[str] = []
    sent: list[pb.Frame] = []
    # The job did not finish, so the worker reports even a normal close.
    with pytest.raises(ConnectionClosed):
        asyncio.run(converse(pricing(log), sent, invoke(), code=code))
    assert log == ["cleanup"]
    assert kinds(sent) == ["hello", "batch"]


def test_a_worker_that_stops_finishes_its_job_and_the_one_on_its_way():
    log: list[str] = []
    sent: list[pb.Frame] = []

    async def run() -> None:
        stop = asyncio.Event()

        async def peer(socket: ServerConnection) -> None:
            async def receive(count: int) -> None:
                for _ in range(count):
                    sent.append(pb.Frame.FromString(await socket.recv(decode=False)))

            found = pb.Values(read_id=1, payload='{"price":4}')
            await receive(1)
            await socket.send(invoke().SerializeToString())
            await receive(1)
            # The worker waits for a row, so it is in the middle of a job.
            stop.set()
            await receive(1)
            await socket.send(frame(values=found).SerializeToString())
            await receive(2)
            # The runtime had assigned this one before it heard.
            await socket.send(invoke(11).SerializeToString())
            await receive(1)
            await socket.send(frame(11, values=found).SerializeToString())
            await receive(2)
            await socket.close()

        async with asyncio.timeout(10), serve(peer, "127.0.0.1", 0) as server:
            address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/connect"
            await worker.serve(pricing(log), address, stop=stop)

    asyncio.run(run())
    job = ["batch", "batch", "finish"]
    assert kinds(sent) == ["hello", "batch", "leave", *job[1:], *job]
    assert log == ["price 4", "cleanup"] * 2


SCRIPT = """
import sys
from mz_workflows.sdk.worker import serve_until_stopped
from tests.sdk.test_worker_socket import pricing
serve_until_stopped(pricing([]), sys.argv[1])
"""


@pytest.mark.skipif(sys.platform == "win32", reason="needs POSIX signals")
@pytest.mark.parametrize("patient", [True, False])
def test_the_first_signal_waits_for_the_runtime_and_the_second_does_not(patient):
    async def run() -> int:
        connected, left = asyncio.Event(), asyncio.Event()

        async def peer(socket: ServerConnection) -> None:
            with suppress(ConnectionClosed):
                async for raw in socket:
                    if pb.Frame.FromString(raw).HasField("leave"):
                        left.set()
                        if patient:
                            return
                    connected.set()

        async with asyncio.timeout(30), serve(peer, "127.0.0.1", 0) as server:
            address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/connect"
            process = await asyncio.create_subprocess_exec(
                sys.executable, "-c", SCRIPT, address, stderr=subprocess.DEVNULL
            )
            await connected.wait()
            process.send_signal(signal.SIGTERM)
            await left.wait()
            if not patient:
                process.send_signal(signal.SIGTERM)
            return await process.wait()

    assert asyncio.run(run()) == (0 if patient else 128 + signal.SIGTERM)


def test_a_process_can_stop_while_a_replacement_fails_to_start():
    stop = asyncio.Event()
    starts = 0

    async def work(seat: Seat) -> None:
        nonlocal starts
        starts += 1
        if starts == 1:
            await seat.open(b"hello", b"goodbye")
            await seat.recv()
        stop.set()
        # The process now waits for this worker to leave, and it never gets to say hello.
        await asyncio.sleep(0.05)
        raise RuntimeError("no credentials")

    async def peer(socket: Any) -> None:
        assert await socket.recv() == b"hello"
        await socket.end(Cause.CAUSE_FAILED, "for a test")
        await socket.wait_closed()

    async def run() -> None:
        async with asyncio.timeout(10), serve(peer, "127.0.0.1", 0) as server:
            address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/connect"
            await Process(address, work, stop=stop).run()

    asyncio.run(run())
    assert starts == 2
