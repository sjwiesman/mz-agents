import pytest

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import MAX_BATCH, MAX_FACTS, ProtocolError
from mz_workflows_core.batch import Batch, answer_kind


def test_numbers_continue_across_batches():
    batch = Batch()
    ids = [batch.emit(pb.Fact(reread=1)) for _ in range(MAX_BATCH + 1)]
    assert ids == list(range(1, MAX_BATCH + 2))
    batch.flush()
    batch.flush()
    assert [(part.first, len(part.facts)) for part in batch.ready] == [(1, MAX_BATCH), (MAX_BATCH + 1, 1)]


def test_a_large_fact_starts_a_batch():
    batch = Batch()
    for _ in range(2):
        batch.emit(pb.Fact(end=pb.End(result="x" * 40_000)))
    assert [len(part.facts) for part in batch.ready] == [1]


def test_a_batch_is_taken_once_and_only_when_it_is_complete():
    batch = Batch()
    batch.emit(pb.Fact(reread=1))
    assert batch.take() is None
    batch.flush()
    assert batch.take() == pb.Batch(first=1, facts=[pb.Fact(reread=1)])
    assert batch.take() is None


def test_the_last_fact_says_what_answers_a_batch():
    fetch, lookup, other = pb.Fact(fetch=pb.Fetch()), pb.Fact(lookup=pb.Lookup()), pb.Fact(reread=1)
    assert answer_kind(pb.Batch(facts=[other, fetch])) == "values"
    assert answer_kind(pb.Batch(facts=[other, lookup])) == "found"
    assert answer_kind(pb.Batch(facts=[other])) is None


def test_the_number_of_facts_is_bounded():
    batch = Batch()
    batch.count = MAX_FACTS
    with pytest.raises(ProtocolError, match="fact limit"):
        batch.emit(pb.Fact(reread=1))
