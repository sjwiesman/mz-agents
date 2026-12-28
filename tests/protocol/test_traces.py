"""Replay each trace against the SDK over a socket, and against the relay that gives the answers in it."""

import asyncio
from contextlib import suppress

import pytest
from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosed

from mz_workflows.sdk import worker
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.codec import Update
from tests.protocol.relay import Relay
from tests.protocol.traces import Trace, app, traces
from tests.wire import serve

TRACES = traces()
# What DDIR has at the pin of a trace. There is no receipt, and the trace of a missing row has no rate.
PINNED = {("rows", ("app.rates", "West")): (0, '{"price":4}')}


async def replay(trace: Trace) -> list[pb.Frame]:
    """Send the runtime's frames to a real worker in the order of the trace, and return what it sends."""
    sent: list[pb.Frame] = []

    async def peer(socket: ServerConnection):
        # A worker that leaves the trace can close the connection. The frames so far then show where.
        with suppress(ConnectionClosed):
            for side, frame in trace:
                if side == "runtime":
                    await socket.send(frame.SerializeToString())
                else:
                    sent.append(pb.Frame.FromString(await socket.recv(decode=False)))
            await socket.close()
            # Frames beyond the end of the trace arrive before the worker's side of the close.
            async for raw in socket:
                assert isinstance(raw, bytes)
                sent.append(pb.Frame.FromString(raw))

    async with asyncio.timeout(10), serve(peer, "127.0.0.1", 0) as server:
        await worker.serve(app, f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/connect", code="")
    return sent


@pytest.mark.parametrize("name", TRACES)
def test_the_worker_sends_the_frames_of_the_trace(name):
    trace = TRACES[name]
    assert asyncio.run(replay(trace)) == [frame for side, frame in trace if side == "worker"]


@pytest.mark.parametrize("name", TRACES)
def test_the_runtime_gives_the_answers_of_the_trace(name):
    _, (_, pin), *exchange = TRACES[name]
    relay = Relay(app, pin.invoke, epoch=pin.assignment.epoch)
    pinned = {} if name == "missing row" else PINNED
    relay.db.peek.side_effect = lambda index, _, key: (
        [Update(key, pinned[index, key])] if (index, key) in pinned else []
    )

    async def run():
        answers = []
        for side, frame in exchange:
            if side == "runtime":
                continue
            if frame.HasField("finish"):
                await relay.stream.finish(frame.finish)
            elif answer := await relay.exchange(frame.batch):
                answer.assignment.CopyFrom(pin.assignment)
                answers.append(answer)
        return answers

    assert asyncio.run(run()) == [frame for side, frame in exchange if side == "runtime"]
