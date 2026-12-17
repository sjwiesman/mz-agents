"""Encode the ordered facts in a verified final reply."""

from typing import NamedTuple
from uuid import uuid4

from mz_workflows.runtime.evidence import FinalProof

from .server import pulse


class Review(NamedTuple):
    source: str
    accept: str
    request: str


class Proposal(NamedTuple):
    id: str
    pin: int
    size: int
    review: Review
    shortage: str


class LegInput(NamedTuple):
    position: int
    lane: tuple[str, str]
    units: int
    credit: int


def decision(job, proof: FinalProof, ticket: int, epoch: int):
    pending = proof.pending
    review = Review(pending.source, pending.accept, job.args) if pending else Review("", "", "")
    proposal = Proposal(uuid4().hex, job.epoch, len(proof.values), review, proof.otherwise or "")
    yield from pulse("proposals", ticket, proposal, epoch)
    for position, value in enumerate(proof.values, 1):
        yield from pulse("results", ticket, (position, value), epoch)
    for _, source, key, value, _ in proof.reads:
        yield from pulse("final_reads", ticket, ((source, key), int(value is None)), epoch)
    for i, leg in enumerate(proof.terms):
        lane = leg.capacity.prefix, leg.key
        yield from pulse("legs", ticket, LegInput(i, lane, leg.units, int(leg.credit)), epoch)
    if pending:
        for label, result in pending.release.items():
            yield from pulse("branches", ticket, (label, result), epoch)
