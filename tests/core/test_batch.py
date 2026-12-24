import pytest

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import MAX_BATCH, MAX_FACTS, ProtocolError
from mz_workflows_core.batch import Batch


def recorded(answer: pb.Frame | None = None) -> tuple[Batch, list[pb.Batch]]:
    sent = []

    def send(batch: pb.Batch) -> pb.Frame | None:
        sent.append(batch)
        return answer

    return Batch(send), sent


def test_numbers_continue_across_batches():
    batch, sent = recorded()
    ids = [batch.emit(pb.Fact(reread=1)) for _ in range(MAX_BATCH + 1)]
    assert ids == list(range(1, MAX_BATCH + 2))
    batch.flush()
    batch.flush()
    assert [(part.first, len(part.facts)) for part in sent] == [(1, MAX_BATCH), (MAX_BATCH + 1, 1)]


def test_a_large_fact_starts_a_batch():
    batch, sent = recorded()
    for _ in range(2):
        batch.emit(pb.Fact(end=pb.End(result="x" * 40_000)))
    assert [len(part.facts) for part in sent] == [1]


def test_a_question_sends_what_came_before_it():
    answer = pb.Frame(id="a")
    batch, sent = recorded(answer)
    batch.emit(pb.Fact(reread=1))
    assert batch.ask(pb.Fact(fetch=pb.Fetch(key="k"))) == answer
    assert [len(part.facts) for part in sent] == [2]


def test_errors():
    batch, _ = recorded()
    with pytest.raises(ProtocolError, match="missing lookup response"):
        batch.ask(pb.Fact(fetch=pb.Fetch(key="k")))
    batch.count = MAX_FACTS
    with pytest.raises(ProtocolError, match="fact limit"):
        batch.emit(pb.Fact(reread=1))
