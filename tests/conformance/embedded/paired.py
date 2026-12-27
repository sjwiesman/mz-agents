"""Check the public SDKs against one another at assignment boundaries.

The first worker is the async Python SDK. The second is Java, or the SDK that MZ_SECOND_SDK names: java or typescript.
The variable applies to every check that uses `paired`. The TypeScript examples have to be built.
"""

import asyncio
import os
import subprocess
import sys
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from websockets.asyncio.server import ServerConnection

from mz_workflows_contracts import application_id, decode_application, rules_pb2 as rules
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import VERSION
from tests.conformance.embedded.check import ROOT, START
from tests.conformance.embedded.mixed import launched, until
from tests.protocol.traces import unnamed
from tests.wire import serve

SECOND_SDK = os.environ.get("MZ_SECOND_SDK", "java")
if SECOND_SDK not in ("java", "typescript"):
    sys.exit(f"MZ_SECOND_SDK is java or typescript, not {SECOND_SDK!r}")
# The names of the two workers, in the order of their connections.
HOSTS = ("python", SECOND_SDK)


# The public examples, by the names of their Java classes.
EXAMPLES = {
    "Advice": "examples.agents.advice.app",
    "Holds": "examples.workflows.holds.app",
    "Reminders": "examples.workflows.reminders.app",
    "Returns": "examples.workflows.returns.app",
}
# The applications that a check declares for itself.
CHECKS = {
    "Providers": "tests.conformance.embedded.providers",
    "Dispatch": "tests.conformance.embedded.agent_workflow",
}


def python_command(command: str, example: str) -> tuple[str, ...]:
    """The SDK command `build` or `serve` for an example, by the name of its Java class.

    The interpreter is isolated, and the command itself adds the working directory to the import path.
    Public examples can run with just the installed wheels in PYTHON_CONSUMER.
    Test applications import the harness, so they always use the test interpreter.
    """
    consumer = os.environ.get("PYTHON_CONSUMER")
    executable = sys.executable
    if example in CHECKS:
        module = CHECKS[example]
    else:
        module = EXAMPLES[example]
        if consumer:
            executable = str(Path(consumer) / "bin/python")
    return (executable, "-I", "-m", "mz_workflows.sdk.cli", command, module)


def second_command(example: str) -> tuple[str, ...]:
    """The command of an example on the second SDK. It takes an artifact to write, or also an address to serve it."""
    if SECOND_SDK == "typescript":
        return ("node", f"sdk-typescript/build/examples/{example.lower()}.js")
    return ("sdk-java/launch.sh", "example.shipping/shipping." + example)


@asynccontextmanager
async def paired(
    example: str, *, export: Path | None = None
) -> AsyncGenerator[tuple[ServerConnection, ServerConnection]]:
    """Export independently, then serve the same bytes. Connections are returned in the order of HOSTS.

    The example name matches the Java class. The hello of a worker shows which artifact it serves.
    """
    second = second_command(example)
    with TemporaryDirectory() as directory:
        exported, other = (Path(directory) / f"{name}.pb" for name in HOSTS)
        for command in ((*python_command("build", example), "--out", str(exported)), (*second, str(other))):
            subprocess.run(command, check=True, timeout=START, cwd=ROOT)
        artifact = exported.read_bytes()
        assert artifact == other.read_bytes(), f"{' and '.join(HOSTS)} build different artifacts"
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
            workers = (
                (*python_command("serve", example), "--connect", address),
                (*second, str(exported), address),
            )
            sockets = []
            for name, command in zip(HOSTS, workers, strict=True):
                process = await stack.enter_async_context(launched(*command))
                await until(lambda: not connections.empty(), {name: process}, START, "worker connection")
                socket = await connections.get()
                actual = unnamed(await socket.recv(decode=False))
                assert actual == hello, f"{name} said {actual}, expected {hello}"
                sockets.append(socket)
            yield sockets[0], sockets[1]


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
    async with paired("Reminders") as (python, other):
        for first, second in ((python, other), (other, python)):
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
    async with paired("Returns") as (python, other):
        loops = [await run(socket, "count", 10) for socket in (python, other)]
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
        for first, second in ((python, other), (other, python)):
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
    async with paired("Advice") as (python, other):
        first = await run(python, "advise", 60, model=other)
        second = await run(other, "advise", 60, model=python)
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
    async with paired("Holds") as (python, other):
        for first, second in ((python, other), (other, python)):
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
