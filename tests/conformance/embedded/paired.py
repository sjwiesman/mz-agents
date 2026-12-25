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
from tests.conformance.embedded.mixed import launched, until


@asynccontextmanager
async def paired(
    python: str | tuple[str, ...], java: str, *, export: Path | None = None
) -> AsyncGenerator[tuple[ServerConnection, ServerConnection]]:
    """Export independently, then serve the same bytes. Connections are returned in argument order.

    Python is the name of an example, or a command that takes the arguments of launch.sh after its name.
    """
    commands = (
        ("sdk-core/python/launch.sh", python) if isinstance(python, str) else python,
        ("sdk-java/launch.sh", "example.shipping/shipping." + java),
    )
    with TemporaryDirectory() as directory:
        artifacts = [Path(directory) / name for name in ("python.pb", "java.pb")]
        for command, path in zip(commands, artifacts, strict=True):
            subprocess.run([*command, path], check=True, timeout=START, cwd=ROOT)
        artifact = artifacts[0].read_bytes()
        assert artifact == artifacts[1].read_bytes()
        decode_application(artifact)
        if export is not None:
            export.write_bytes(artifact)
        hello = pb.Frame(hello=pb.Hello(version=VERSION, manifest=application_id(artifact)))
        connections: asyncio.Queue[ServerConnection] = asyncio.Queue()

        async def accept(socket: ServerConnection) -> None:
            await connections.put(socket)
            await socket.wait_closed()

        async with serve(accept, "127.0.0.1", 0) as server, AsyncExitStack() as stack, asyncio.timeout(START):
            address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            hosts = []
            for command in commands:
                process = await stack.enter_async_context(launched(*command, str(artifacts[0]), address))
                await until(lambda: not connections.empty(), {command[1]: process}, START, "worker connection")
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


ROW = '{"id":"A"}'


async def run(
    socket: ServerConnection, fn: str, epoch: int, *answers: pb.Answer, model: ServerConnection | None = None
) -> list[pb.Fact]:
    """Execute fresh computes and supply scripted receipts in declaration order."""
    pin = pb.AssignmentId(slot=1, epoch=epoch)
    job = pb.Invoke(fn=fn, owner=fn + ":A", args=ROW)
    await socket.send(pb.Frame(assignment=pin, invoke=job).SerializeToString())
    facts: list[pb.Fact] = []
    pending = list(answers)
    while True:
        frame = pb.Frame.FromString(await socket.recv(decode=False))
        assert frame.assignment == pin
        if frame.HasField("finish"):
            assert frame.finish.count == len(facts) and not pending
            return facts
        assert frame.HasField("batch") and frame.batch.first == len(facts) + 1, frame
        facts.extend(frame.batch.facts)
        last = facts[-1]
        reply = pb.Frame(assignment=pin)
        if last.HasField("lookup"):
            reply.found.reference.CopyFrom(pb.Reference(position=len(facts), occurrence=str(len(facts))))
        elif last.fetch.observations:
            assert model is not None
            (query,) = last.fetch.observations
            request = pb.Frame(assignment=pb.AssignmentId(slot=2, epoch=len(facts)), observe=pb.Observe(query=query))
            await model.send(request.SerializeToString())
            answer = pb.Frame.FromString(await model.recv(decode=False))
            assert answer.assignment == request.assignment and answer.outcome.HasField("result"), answer
            reply.values.observations.add(result=answer.outcome.result)
        elif last.HasField("fetch"):
            assert len(last.fetch.effects) == 1 and pending
            reply.values.answers.append(pending.pop(0))
        else:
            continue
        await socket.send(reply.SerializeToString())


async def returns() -> None:
    async with paired("returns", "Returns") as (python, java):
        loops = [await run(socket, "count", 10) for socket in (python, java)]
        assert loops[0] == loops[1]
        assert [fact.lookup.fn for fact in loops[0] if fact.HasField("lookup")] == [
            "items",
            "items",
            "items$range",
            "items",
        ]
        assert loops[0][-1] == pb.Fact(end=pb.End(result="3"))
        # Resume a partially completed saga on the other worker. Only an acquired pick may be reversed.
        picked = pb.Answer(result='"A"', acquired=True)
        refused = pb.Answer(refusal="closed")
        undone = pb.Answer(result="null")
        for first, second in ((python, java), (java, python)):
            stopped = await run(first, "pack", 20, picked, pb.Answer())
            assert stopped[-1] == pb.Fact(end=pb.End(suspended=True))
            replay = await run(second, "pack", 30, picked, refused, undone)
            assert replay[:-3] == stopped[:-1]
            assert replay[:-3] == [
                pb.Fact(declare=pb.Declaration(action="pick", payload=ROW, kind="commit")),
                pb.Fact(fetch=pb.Fetch(fn="pack", effects=[1])),
                pb.Fact(declare=pb.Declaration(action="send", payload=ROW, kind="commit")),
                pb.Fact(fetch=pb.Fetch(fn="pack", effects=[3])),
            ]
            assert replay[-3:] == [
                pb.Fact(compensate=1),
                pb.Fact(fetch=pb.Fetch(fn="pack", effects=[5])),
                pb.Fact(end=pb.End(result='{"failed_action":"send","reason":"closed","status":"compensated"}')),
            ]
            uncertain = await run(first, "pack", 40, picked, pb.Answer(unknown="late"))
            assert uncertain == [*stopped[:-1], pb.Fact(end=pb.End(paused=True))]
            shared = await run(second, "pack", 50, pb.Answer(result='"A"'), refused)
            assert shared == [*stopped[:-1], replay[-1]]
    print("Loop steps, saga replay, compensation and unknown outcomes in both directions passed")


async def advice() -> None:
    """The other worker answers each model request. A proposal must never issue a write."""
    async with paired("advice", "Advice") as (python, java):
        first = await run(python, "advise", 60, model=java)
        second = await run(java, "advise", 60, model=python)
        assert first == second
        assert not any(fact.HasField("declare") for fact in first)
        assert sum(len(fact.fetch.observations) for fact in first) == 2
        assert first[-1] == pb.Fact(end=pb.End(result='"check"'))
        assert first[-2] == pb.Fact(
            end=pb.End(
                result=(
                    '{"detail":"","output":{"message":"check"},"proposals":'
                    '[{"action":"refund","target":{"id":"A"}}],"stopped":null}'
                )
            )
        )
    print("Agent turns and proposal without writes in both directions passed")


async def holds() -> None:
    """Apply a hold on one worker and release it on the other."""
    async with paired("holds", "Holds") as (python, java):
        for first, second in ((python, java), (java, python)):
            receipt = '"seat-A"'
            facts = [
                pb.Fact(declare=pb.Declaration(action="reserve", kind="maintain", payload=ROW)),
                pb.Fact(fetch=pb.Fetch(fn="hold", effects=[1])),
            ]
            assert await run(first, "hold", 10, pb.Answer()) == [*facts, pb.Fact(end=pb.End(suspended=True))]
            act = pb.Act(action="reserve", owner="hold:A", key="A", operation="reserve-A", target=ROW)
            for epoch, (socket, result) in enumerate(((second, receipt), (first, "null")), 11):
                if epoch == 12:
                    assert await run(second, "hold", epoch, pb.Answer(result=receipt)) == [
                        *facts,
                        pb.Fact(end=pb.End(result=receipt)),
                    ]
                    act.ClearField("target")
                    act.previous, act.receipt = ROW, receipt
                pin = pb.AssignmentId(slot=1, epoch=epoch)
                await socket.send(pb.Frame(assignment=pin, act=act).SerializeToString())
                reply = pb.Frame.FromString(await socket.recv(decode=False))
                assert reply == pb.Frame(assignment=pin, outcome=pb.Outcome(result=result)), reply
    print("Reversible holds in both directions passed")


if __name__ == "__main__":
    asyncio.run(reminders())
    asyncio.run(returns())
    asyncio.run(advice())
    asyncio.run(holds())
