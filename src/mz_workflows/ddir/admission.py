"""Project source changes and validated policy quotes onto typed DDIR inputs."""

import json
from typing import NamedTuple

from mz_workflows import App
from mz_workflows.runtime.accounting import changes
from mz_workflows.runtime.cycle import finalize
from mz_workflows.runtime.evidence import FinalProof
from mz_workflows.runtime.graph import Work

from .codec import Update
from .server import pulse


# The integer ticket orders one batch in DDIR. Proposal.id is the admission identifier a
# reviewer will still be able to name in a later batch.
class Proposal(NamedTuple):
    key: tuple[str, str]
    id: str
    body: str
    success: str
    shortage: str
    pending: int


class GuardInput(NamedTuple):
    source: str
    key: str
    readiness: int = 0


class Leg(NamedTuple):
    lane: str
    consumed: int
    credited: int
    pending: int


def project(app: App, updates: list[tuple[str, Update]], epoch: int):
    """Source edits advance revision guards even for deletions and ABA changes."""
    # A guard records that a key changed, independent of its value. A deletion followed by
    # reinsertion can invalidate a final proposal even when the bytes look identical again.
    guards = set()
    tracked = app.guarded_sources() | {c.over.name for c in app.capacities.values()}
    for channel, row in updates:
        # Loading a source changes the reliability of every read, including reads of absent
        # rows. The source therefore has a revision of its own.
        if channel == "blocked_sources":
            if row.key in tracked:
                assert isinstance(row.key, str)
                guards.add(GuardInput(row.key, "", 1))
            continue
        if channel == "rows":
            assert isinstance(row.key, tuple)
            source, key = row.key
            assert isinstance(source, str) and isinstance(key, str)
            if source in tracked:
                guards.add(GuardInput(source, key))
    for guard in guards:
        yield from pulse("edits", guard, epoch, epoch)


def decision(app: App, job, proof: FinalProof, ticket: int, epoch: int):
    fn = app.functions[proof.fn]
    work = Work(":".join(job.owner), job.fn, job.owner[1], 0, "", job.fn, job.args, None, str(job.epoch))
    proposal = finalize(fn, work, proof, job.epoch)
    # Source revisions protect ordinary reads. Permanent outputs bind only once, so the
    # vulnerable case is an absence that could have become a publication during the run.
    # admission.ddp checks those keys directly.
    guards = set()
    for _, source, key, value, _ in proof.reads:
        if not source.startswith("@"):
            guards.update((GuardInput(source, key), GuardInput(source, "", 1)))
        elif value is None:
            yield from pulse("negatives", ticket, (source[1:], key), epoch)
    pending = proof.pending
    # Policy can depend on a price the workflow did not explicitly fetch. Guard that input and
    # its readiness as part of the same proposal.
    if fn.allocation:
        for (prefix, key), leg in changes(app, fn, job.args).items():
            source = app.capacities[prefix].over.name
            guards.update((GuardInput(source, key), GuardInput(source, "", 1)))
            yield from pulse(
                "legs", ticket, Leg(prefix + key, leg.consumed, leg.credited, int(pending is not None)), epoch
            )
    for guard in guards:
        yield from pulse("checks", guard, (ticket, job.epoch), epoch)
    for body in proposal.writes.values():
        data = json.loads(body)
        yield from pulse(
            "proposals",
            ticket,
            Proposal(
                (fn.name, data["key"]),
                proposal.ticket,
                body,
                data["encoded"],
                proof.otherwise or "",
                int(pending is not None),
            ),
            epoch,
        )
        # Record the allowed review outcomes now. A later reviewer selects a branch and cannot
        # supply a replacement payload.
        if pending:
            for label, result in {**pending.release, pending.accept: data["encoded"]}.items():
                yield from pulse(
                    "branches",
                    ticket,
                    ((pending.source, proposal.ticket, label), (int(label == pending.accept), result)),
                    epoch,
                )
