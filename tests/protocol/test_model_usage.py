"""The usage a model reports, from its adapter over the wire to the settlement of the call."""

import asyncio
from datetime import timedelta
from typing import Any

import pytest

from mz_workflows import App, Measured, ObservationFailed
from mz_workflows.agents import Reply, Request
from mz_workflows.agents.testing import Scripted, answer
from mz_workflows.sdk.app import encode
from mz_workflows.sdk.worker import call_provider
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError, decode, reply
from mz_workflows_runtime.codec import NONE, checked, optional, some
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.inputs import AssignmentId, Command, Operation, Outcome, ProviderReply, Service, Slot
from mz_workflows_runtime.providers import deliver

REQUEST = Request(agent="a", account="a", instructions="", prompt="", history=[], tools=[], output={})
BOUND = Scripted([]).bound(REQUEST)
ANSWER = answer(n=1)
# No JSON integer on the wire is this long.
TOO_LONG = Reply(output=2**63)


class Slow(Scripted):
    async def turn(self, request: Request) -> Reply:
        await asyncio.sleep(60)
        return ANSWER


def settle(adapter: Scripted, timeout: timedelta | None = None) -> tuple[pb.Outcome, ProviderReply]:
    """Let the runtime deliver one call to a worker. Return what crossed the wire and what it settled."""
    app = App("usage")
    model: Any = app.model("model", adapter, timeout=timeout)
    outcomes: list[pb.Outcome] = []

    class Worker:
        async def send(self, raw: bytes):
            self.pin = decode(raw, "observe")

        async def recv(self) -> bytes:
            args = model.args.validate_json(self.pin.observe.query.args, strict=True)
            outcomes.append(await call_provider(model, *args))
            return reply(self.pin, outcome=outcomes[0])

    async def run():
        socket: Any = Worker()
        slot, target = Slot(1), encode(model.args, (REQUEST,))
        kind = Operation.OBSERVE()
        command = Command("op", ("run", "1"), kind, "model", "", some(target), NONE, NONE, NONE, some(BOUND))
        slot.delivery.put_nowait(command)
        return await deliver(socket, load(app.build_artifact()), asyncio.Queue(), Service(AssignmentId(1, 3)), slot)

    settled = asyncio.run(run()).outcome
    assert isinstance(settled, ProviderReply)
    return outcomes[0], settled


@pytest.mark.parametrize("turn, stopped", [(ANSWER, None), (TOO_LONG, "schema")], ids=["answer", "schema"])
@pytest.mark.parametrize("units", [None, 0, 7, BOUND])
def test_a_report_arrives_as_it_was_made(turn, stopped, units):
    """Without a report the whole estimate stands. Zero gives all of it back."""
    outcome, settled = settle(Scripted([turn if units is None else Measured(turn, units)]))
    assert outcome.HasField("usage") == (units is not None)
    assert settled.usage == optional(units)
    assert Outcome.of(settled.outcome) is Outcome.SUCCESS
    assert Reply.model_validate_json(checked(str, settled.outcome.payload)).stopped == stopped


def test_a_report_above_the_bound_is_refused():
    with pytest.raises(ProtocolError, match="reservation"):
        settle(Scripted([Measured(ANSWER, BOUND + 1)]))


def test_a_refused_request_reports_nothing():
    def refuse(request: Request) -> Reply:
        raise ObservationFailed("no")

    outcome, settled = settle(Scripted(refuse))
    assert outcome == pb.Outcome(refusal="no")
    assert settled == ProviderReply(Outcome.REFUSAL("no"), NONE)


def test_a_timeout_reports_nothing_and_settles_nothing():
    app = App("usage")
    limit = timedelta(milliseconds=1)
    model: Any = app.model("model", Slow([]), timeout=limit)
    outcome = asyncio.run(call_provider(model, REQUEST))
    assert outcome.HasField("unknown") and not outcome.HasField("usage")
    with pytest.raises(ProtocolError, match="definitive"):
        settle(Slow([]), limit)
