"""Check the public SDKs against one another at assignment boundaries."""

import asyncio
import subprocess
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from websockets.asyncio.server import ServerConnection, serve

from mz_workflows_contracts import application_id, decode_application, rules_pb2 as rules
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import VERSION
from tests.conformance.embedded.check import ROOT, START
from tests.conformance.embedded.mixed import launched


@asynccontextmanager
async def paired(python: str, java: str) -> AsyncGenerator[tuple[ServerConnection, ServerConnection]]:
    """Export independently, then serve the same bytes. Connections are returned in argument order."""
    commands = (("sdk-core/python/launch.sh", python), ("sdk-java/launch.sh", "example.shipping/shipping." + java))
    with TemporaryDirectory() as directory:
        artifacts = [Path(directory) / name for name in ("python.pb", "java.pb")]
        for command, path in zip(commands, artifacts, strict=True):
            subprocess.run([*command, path], check=True, timeout=START, cwd=ROOT)
        artifact = artifacts[0].read_bytes()
        assert artifact == artifacts[1].read_bytes()
        decode_application(artifact)
        hello = pb.Frame(hello=pb.Hello(version=VERSION, manifest=application_id(artifact)))
        connections: asyncio.Queue[ServerConnection] = asyncio.Queue()

        async def accept(socket: ServerConnection) -> None:
            await connections.put(socket)
            await socket.wait_closed()

        async with serve(accept, "127.0.0.1", 0) as server, AsyncExitStack() as stack, asyncio.timeout(START):
            address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            hosts = []
            for command in commands:
                await stack.enter_async_context(launched(*command, str(artifacts[0]), address))
                socket = await connections.get()
                assert pb.Frame.FromString(await socket.recv(decode=False)) == hello
                hosts.append(socket)
            yield hosts[0], hosts[1]


async def invoke(socket: ServerConnection, fn: str, epoch: int, expected: pb.End) -> None:
    pin = pb.AssignmentId(slot=1, epoch=epoch)
    invoke = pb.Invoke(fn=fn, owner=fn + ":A", args='{"id":"A"}')
    await socket.send(pb.Frame(assignment=pin, invoke=invoke).SerializeToString())
    batch = pb.Batch(first=1, facts=[pb.Fact(end=expected)])
    for frame in (pb.Frame(assignment=pin, batch=batch), pb.Frame(assignment=pin, finish=pb.Finish(count=1))):
        actual = pb.Frame.FromString(await socket.recv(decode=False))
        assert actual == frame, (actual, frame)


async def reminders() -> None:
    proposal = pb.Final(result='"yes"', otherwise='"no"')
    proposal.rules.rules.add().take.CopyFrom(rules.Take(pool="trucks", key="all", units=rules.Amount(constant=1)))
    async with paired("reminders", "Reminders") as (python, java):
        for first, second in ((python, java), (java, python)):
            await invoke(first, "remind", 1000, pb.End(deadline_ms=2000))
            await invoke(second, "remind", 2100, pb.End(result="2100"))
            await invoke(second, "approve", 2200, pb.End(final=proposal))
    print("Timer replay and decision policy in both directions passed")


if __name__ == "__main__":
    asyncio.run(reminders())
