"""Project source changes and validated policy quotes onto typed DDIR inputs."""

import json
from typing import NamedTuple

from mz_workflows import App, FinalPage
from mz_workflows.protocol.framed import digest
from mz_workflows.runtime.accounting import changes
from mz_workflows.runtime.cycle import finalize
from mz_workflows.runtime.evidence import FinalProof
from mz_workflows.runtime.graph import Work
from mz_workflows.sdk.app import View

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
        assert isinstance(row.key, tuple) and isinstance(row.value, str)
        source, key = row.key
        assert isinstance(source, str) and isinstance(key, str)
        if source not in tracked:
            continue
        guards.add(GuardInput(source, key))
        # These projections only describe possible evidence. admission.ddp still checks
        # readiness and uniqueness. A malformed limit must never silently become zero supply.
        fields = json.loads(row.value)
        if isinstance(fields.get("outcome"), str):
            yield "labels", Update(row.key, (fields["outcome"], row.value), row.diff)
        for c in app.capacities.values():
            if c.over.name != source or not isinstance(c.over, View):
                continue
            amount, price = fields.get(c.limit), fields.get(c.price) if c.price else 1
            if type(amount) is int and type(price) is int and 0 <= amount < 2**63 and 0 < price < 2**63:
                yield "limits", Update(row.key, (c.prefix + key, amount, price), row.diff)
        for fn in app.functions.values():
            if not fn.final or not fn.driver or fn.driver.name != source:
                continue
            keys = [key]
            # A page is one indivisible decision. Emitting a partial membership list could admit
            # the valid bookings while hiding a malformed or repeated key.
            if isinstance(fn.final, FinalPage):
                items = fields.get(fn.final.items)
                if not isinstance(items, list) or not 1 <= len(items) <= fn.final.limit:
                    continue
                keys = [item.get(fn.final.key) if isinstance(item, dict) else None for item in items]
                if not all(isinstance(k, str) and k for k in keys) or len(keys) != len(set(keys)):
                    continue
            for member in keys:
                assert isinstance(member, str)
                yield "members", Update((fn.name, key), (fn.name, member), row.diff)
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
        for lane, leg in changes(app, fn, job.args).items():
            prefix, key = lane.split("/", 2)[1:]
            source = app.capacities["capacity/" + prefix + "/"].over.name
            guards.update((GuardInput(source, key), GuardInput(source, "", 1)))
            yield from pulse("legs", ticket, Leg(lane, leg.consumed, leg.credited, int(pending is not None)), epoch)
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


def sampling(app: App, d, lane: str):
    # An observable stock count needs to be reconciled with the physical operation that can
    # change it. The local allocation and the provider action have separate resource identities.
    provider = app.actions[d.action].applied_by
    if not provider:
        return None
    resource = digest("resource", [provider.name, d.key])
    c = next(c for c in app.capacities.values() if lane.startswith(c.prefix))
    assert not isinstance(c.over, View) and c.over.ttl_ms
    return resource, c.over.name, json.dumps([lane[len(c.prefix) :]], ensure_ascii=False), c.over.ttl_ms
