"""The policy and the handlers of the shipping application that every language shares."""

import asyncio
from pathlib import Path

import pytest

from mz_workflows.sdk.worker import evaluate, inquire, perform
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from tests.conformance.embedded.shipping import shipping

ORDER = '{"boxes":3,"id":"A","zone":"West"}'
ACT = pb.Act(owner="ship:A", action="book", key="A", target=ORDER, operation="op-1")


@pytest.mark.parametrize(
    ("answer", "result"),
    [(pb.Answer(result='"truck-A"'), '"truck-A/12"'), (pb.Answer(refusal="full"), '"declined"')],
    ids=["booked", "refused"],
)
def test_ship(tmp_path: Path, answer: pb.Answer, result: str):
    log = tmp_path / "log"
    facts: list[pb.Fact] = []

    async def exchange(batch: pb.Batch) -> pb.Frame | None:
        facts.extend(batch.facts)
        last = batch.facts[-1]
        if last.HasField("lookup"):
            return pb.Frame(found=pb.Found(reference=pb.Reference(position=0, occurrence="1")))
        if not last.HasField("fetch"):
            return None
        if last.fetch.effects:
            return pb.Frame(values=pb.Values(answers=[answer]))
        return pb.Frame(values=pb.Values(read_id=1, payload='{"price":4}'))

    asyncio.run(evaluate(shipping(log), pb.Invoke(owner="ship:A", fn="ship", args=ORDER), exchange))
    (declared,) = [fact.declare for fact in facts if fact.HasField("declare")]
    (rule,) = declared.rules.rules
    assert (declared.action, declared.payload) == ("book", ORDER)
    assert (rule.take.pool, rule.take.key, rule.take.units.constant) == ("trucks", "all", 3)
    assert facts[-1].end.result == result
    # Only a provider job books.
    assert not log.exists()


def test_a_lookup_finds_only_a_logged_booking(tmp_path: Path):
    log = tmp_path / "log"
    app = shipping(log)
    lookup, booked = pb.Frame(inquire=ACT), pb.Outcome(result='"truck-A"')
    assert asyncio.run(inquire(app, lookup)) == pb.Outcome(unknown="not listed yet")
    assert asyncio.run(perform(app, pb.Frame(act=ACT))) == booked
    assert asyncio.run(inquire(app, lookup)) == booked
    assert log.read_text(encoding="utf-8") == "op-1\n"
