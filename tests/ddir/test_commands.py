"""An authorized operation carries exactly the fields that apply, from the dataflow to the worker's frame."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from mz_workflows import ActionCtx, App
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime.codec import NONE, Update, checked, present, some
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.engine import deliver
from mz_workflows_runtime.inputs import COMMAND, AssignmentId, Command, Operation, Outcome, ProviderReply, Service, Slot
from mz_workflows_runtime.programs import source
from mz_workflows_runtime.providers import settled

from .desk import drive


def catalog():
    app = App("commands")

    @app.action(key="self")
    async def hold(units: int) -> None: ...

    @hold.update
    async def resize(receipt: None, units: int) -> None: ...

    @hold.undo
    async def remove(receipt: None) -> None: ...

    @hold.lookup()
    async def find(ctx: ActionCtx, units: int) -> None: ...

    @app.observable()
    async def ask(units: int) -> int:
        return units

    return load(app.build_artifact())


async def forward(command: Command, outcome: pb.Outcome | None = None):
    """Send one command through the provider adapter. Returns the frame and the settlement."""
    job, slot, events, socket = Service(AssignmentId(1, 3)), Slot(1), asyncio.Queue(), AsyncMock()
    reply = pb.Frame(id=command.operation, assignment=pb.AssignmentId(slot=1, epoch=3))
    reply.outcome.CopyFrom(outcome or pb.Outcome(result="null"))
    socket.recv.return_value = reply.SerializeToString()
    slot.delivery.put_nowait(command)
    settlement = await deliver(socket, catalog(), events, job, slot)
    [sent] = socket.send.await_args.args
    return pb.Frame.FromString(sent), settlement


def applies(command: Command) -> dict[str, str | int]:
    fields = {name: present(getattr(command, name)) for name in ("target", "previous", "receipt", "disputed", "limit")}
    return {name: value for name, value in fields.items() if value is not None}


def test_each_command_says_only_what_applies():
    async def scenario(desk):
        async def sent(kind: Operation, **expected):
            """Authorize the running call, and compare what leaves for the worker."""
            await desk.cut()
            [row] = [r for r in await desk.db.peek("send", desk.db.epoch) if r.diff > 0]
            command = Command(*checked(COMMAND, row.value))
            assert command.kind == kind() and command.owner == ("claim", "X")
            assert applies(command) == expected
            frame, _ = await forward(command)
            act = frame.inquire if kind is Operation.LOOKUP else frame.act
            assert frame.HasField("inquire") == (kind is Operation.LOOKUP) != frame.HasField("act")
            assert act.operation == expected.get("disputed", command.operation)
            for name in ("target", "previous", "receipt"):
                assert act.HasField(name) == (name in expected)
                assert getattr(act, name) == expected.get(name, "")
            return command.operation

        desk.pending += [
            ("actions", Update("hold", 0, -1)),
            ("actions", Update("hold", 1)),
            ("lookups", Update("hold", 5)),
        ]
        # A create in doubt has no earlier hold, and neither has its lookup.
        desk.ask("X", lambda: [])
        assert await desk.cut() == ["X"]
        created = await sent(Operation.MAINTAIN, target="1")
        desk.settle("X", Outcome.UNKNOWN)
        settled_at = desk.db.epoch + 1
        assert await desk.cut() == []
        assert await desk.cut(settled_at + 5) == ["X"]
        assert await sent(Operation.LOOKUP, target="1", disputed=created) != created
        desk.settle("X")
        await desk.cut()
        # The lookup answered for the original operation, so its receipt is there to replace.
        desk.ask("X", lambda: [], target="2")
        assert await desk.cut() == ["X"]
        replaced = await sent(Operation.MAINTAIN, target="2", previous="1", receipt="null")
        desk.settle("X", Outcome.UNKNOWN)
        settled_at = desk.db.epoch + 1
        assert await desk.cut() == []
        assert await desk.cut(settled_at + 5) == ["X"]
        await sent(Operation.LOOKUP, target="2", previous="1", receipt="null", disputed=replaced)
        desk.settle("X")
        await desk.cut()
        desk.withdraw("X")
        assert await desk.cut() == ["X"]
        await sent(Operation.UNDO, previous="2", receipt="null")

    drive(scenario, extra=source("program/dispatch"))


COMMIT = Command("op", ("claim", "X"), Operation.COMMIT(), "hold", "1", some("1"), NONE, NONE, NONE, NONE)


@pytest.mark.parametrize(
    "command",
    [
        COMMIT._replace(target=NONE),
        COMMIT._replace(disputed=some("other")),
        COMMIT._replace(kind=Operation.UNDO()),
        COMMIT._replace(kind=Operation.LOOKUP()),
        COMMIT._replace(kind=Operation.LOOKUP(), target=NONE, disputed=some("other")),
    ],
)
def test_a_command_with_the_wrong_fields_is_never_sent(command):
    with pytest.raises(ProtocolError, match="invalid command"):
        asyncio.run(forward(command))


def test_present_but_empty_is_not_absent():
    """An empty receipt of a hold and a hold without one are different things to a provider."""
    frame, _ = asyncio.run(forward(COMMIT._replace(previous=some(""), receipt=some(""))))
    assert frame.act.HasField("previous") and frame.act.HasField("receipt")
    frame, _ = asyncio.run(forward(COMMIT))
    assert not frame.act.HasField("previous") and not frame.act.HasField("receipt")


@pytest.mark.parametrize(
    "reply, action, observation",
    [
        (pb.Outcome(result="null"), Outcome.SUCCESS("null"), Outcome.SUCCESS("null")),
        (pb.Outcome(refusal=""), Outcome.REFUSAL(""), Outcome.REFUSAL("")),
        (pb.Outcome(unknown=""), Outcome.UNKNOWN(""), None),
        (pb.Outcome(retryable="busy"), None, None),
        (pb.Outcome(), None, None),
        (pb.Outcome(usage=0), None, None),
    ],
)
def test_a_status_is_decoded_once(reply, action, observation):
    for observing, expected in (False, action), (True, observation):
        if expected is None:
            with pytest.raises(ProtocolError, match="definitive"):
                settled("hold", reply, observing=observing)
        else:
            assert settled("hold", reply, observing=observing) == expected


def test_an_unknown_reply_keeps_its_reason_and_reports_no_usage():
    _, settlement = asyncio.run(forward(COMMIT, pb.Outcome(unknown="timed out")))
    assert settlement.outcome == ProviderReply(Outcome.UNKNOWN("timed out"), NONE)
