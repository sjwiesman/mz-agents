"""Run the shipping example on the native core, against a scripted runtime on a socket.

cargo has to build the extension first. The README of the host has the commands.
"""

from pathlib import Path
from typing import Any

import pytest
from example.shipping import APPLICATION, Order
from example.shipping_worker import Declined, LogCarrier, shipping
from mz_sdk_python import ActionContext
from mz_sdk_python.declarations import build
from test_python_host import runtime

from mz_workflows_contracts.protocol import runtime_pb2 as pb

ARTIFACT = build(APPLICATION).data
ORDER = '{"boxes":3,"id":"A","zone":"West"}'
ACT = pb.Act(owner="ship:A", action="book", key="A", target=ORDER, operation="op-1")


def frame(**message: Any) -> pb.Frame:
    return pb.Frame(assignment=pb.AssignmentId(slot=1, epoch=10), **message)


def outcome(carrier: Any, **request: pb.Act) -> pb.Outcome:
    """Run one provider job, which ends with its outcome and no finish."""
    with runtime(frame(**request)) as (url, sent):
        shipping(carrier).serve(ARTIFACT, url)
    hello, answer = sent
    assert hello.HasField("hello")
    return answer.outcome


@pytest.mark.parametrize(
    ("answer", "result"),
    [(pb.Answer(result='"truck-1"'), '"truck-1/12"'), (pb.Answer(refusal="full"), '"declined"')],
    ids=["booked", "refused"],
)
def test_ship(tmp_path: Path, answer: pb.Answer, result: str):
    replies = (
        frame(invoke=pb.Invoke(owner="ship:A", fn="ship", args=ORDER)),
        frame(found=pb.Found(reference=pb.Reference(position=0, occurrence="1"))),
        frame(values=pb.Values(read_id=1, payload='{"price":4}')),
        frame(values=pb.Values(answers=[answer])),
    )
    log = tmp_path / "log"
    with runtime(*replies) as (url, sent):
        shipping(LogCarrier(log)).serve(ARTIFACT, url)
    facts = [fact for message in sent for fact in message.batch.facts]
    (declared,) = [fact.declare for fact in facts if fact.HasField("declare")]
    (rule,) = declared.rules.rules
    assert (declared.action, declared.payload) == ("book", ORDER)
    assert (rule.take.pool, rule.take.key, rule.take.units.constant) == ("trucks", "all", 3)
    assert facts[-1].end.result == result
    assert sent[-1].HasField("finish")
    # Only a provider job books.
    assert not log.exists()


def test_a_booking_is_logged_once_and_a_lookup_finds_it(tmp_path: Path):
    log = tmp_path / "log"
    carrier = LogCarrier(log)
    assert outcome(carrier, inquire=ACT) == pb.Outcome(unknown="not listed yet")
    assert outcome(carrier, act=ACT) == pb.Outcome(result='"truck-A"')
    assert outcome(carrier, inquire=ACT) == pb.Outcome(result='"truck-A"')
    assert log.read_text() == "op-1\n"


def test_a_carrier_that_declines_refuses_the_request():
    class Full:
        def reserve(self, request: ActionContext, order: Order) -> str:
            raise Declined("no trucks")

        def find(self, request: ActionContext) -> str | None:
            return None

    assert outcome(Full(), act=ACT) == pb.Outcome(refusal="no trucks")
