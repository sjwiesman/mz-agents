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
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.inputs import DONE, NOTHING, OBSERVE, REFUSED, AssignmentId, Command, ProviderReply
from mz_workflows_runtime.providers import request, settle as record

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
    command = Command("op", ("run", "1"), OBSERVE, "model", "", encode(model.args, (REQUEST,)), "", "", "", BOUND)
    deployed = load(app.build_artifact())
    query = request(deployed, AssignmentId(1, 3), command).observe.query
    outcome = asyncio.run(call_provider(model, *model.args.validate_json(query.args, strict=True)))
    settled = record(deployed, command, outcome)
    assert isinstance(settled, ProviderReply)
    return outcome, settled


@pytest.mark.parametrize("turn, stopped", [(ANSWER, None), (TOO_LONG, "schema")], ids=["answer", "schema"])
@pytest.mark.parametrize("units", [None, 0, 7, BOUND])
def test_a_report_arrives_as_it_was_made(turn, stopped, units):
    """The runtime reads -1 as no report and keeps the whole estimate. Zero gives all of it back."""
    outcome, settled = settle(Scripted([turn if units is None else Measured(turn, units)]))
    assert outcome.HasField("usage") == (units is not None)
    assert settled.usage == (-1 if units is None else units)
    assert settled.success == DONE and Reply.model_validate_json(settled.value).stopped == stopped


def test_a_report_above_the_bound_is_no_answer():
    _, settled = settle(Scripted([Measured(ANSWER, BOUND + 1)]))
    assert settled == ProviderReply(NOTHING, "the usage is above what the rules had set aside", -1)


def test_a_refused_request_reports_nothing():
    def refuse(request: Request) -> Reply:
        raise ObservationFailed("no")

    outcome, settled = settle(Scripted(refuse))
    assert outcome == pb.Outcome(refusal="no")
    assert settled == ProviderReply(REFUSED, "no", -1)


def test_a_timeout_reports_nothing_and_settles_nothing():
    app = App("usage")
    limit = timedelta(milliseconds=1)
    model: Any = app.model("model", Slow([]), timeout=limit)
    outcome = asyncio.run(call_provider(model, REQUEST))
    assert outcome.HasField("unknown") and not outcome.HasField("usage")
    # Nothing happened that anybody has to find out about, so the engine can ask again.
    _, settled = settle(Slow([]), limit)
    assert settled.success == NOTHING and settled.usage == -1
