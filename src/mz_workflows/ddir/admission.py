"""Project source changes and validated policy quotes onto typed DDIR inputs."""

import json

from mz_workflows import App, Claim, FinalPage
from mz_workflows.protocol.framed import digest
from mz_workflows.runtime.accounting import changes
from mz_workflows.runtime.cycle import finalize
from mz_workflows.runtime.evidence import FinalProof, Proof
from mz_workflows.runtime.graph import Work
from mz_workflows.sdk.app import View

from .codec import Update
from .server import pulse


def project(app: App, updates: list[tuple[int, Update]], epoch: int):
    """Ticket zero advances revision guards even for deletions and ABA changes."""
    guards = set()
    tracked = app.guarded_sources() | {c.over.name for c in app.resources.values() if isinstance(c.over, View)}
    for channel, row in updates:
        if channel == 2:
            if row.key in tracked:
                guards.add(("$blocked", row.key))
            continue
        assert isinstance(row.key, tuple) and isinstance(row.value, str)
        source, key = row.key
        assert isinstance(source, str) and isinstance(key, str)
        if source not in tracked:
            continue
        guards.add(("$input", f"{len(source)}:{source}{key}"))
        fields = json.loads(row.value)
        if isinstance(fields.get("outcome"), str):
            yield 17, Update(row.key, (fields["outcome"], row.value), row.diff)
        for c in app.resources.values():
            if not isinstance(c.over, View) or c.over.name != source:
                continue
            amount, price = fields.get(str(c.limit)), fields.get(c.price) if c.price else 1
            if type(amount) is int and type(price) is int and 0 <= amount < 2**63 and 0 < price < 2**63:
                yield 15, Update(row.key, (c.prefix + key, amount, price), row.diff)
        for fn in app.functions.values():
            if not fn.final or not fn.driver or fn.driver.name != source:
                continue
            keys = [key]
            if isinstance(fn.final, FinalPage):
                items = fields.get(fn.final.items)
                if not isinstance(items, list) or not 1 <= len(items) <= fn.final.limit:
                    continue
                keys = [item.get(fn.final.key) if isinstance(item, dict) else None for item in items]
                if not all(isinstance(k, str) and k for k in keys) or len(keys) != len(set(keys)):
                    continue
            for member in keys:
                assert isinstance(member, str)
                yield 16, Update((fn.name, key), (fn.name, member), row.diff)
    for guard in guards:
        yield from pulse(0, (0, guard, 1), (epoch - 1, epoch, ""), epoch)


def decision(app: App, job, proof: FinalProof, ticket: int, epoch: int):
    fn = app.functions[proof.fn]
    work = Work(":".join(job.owner), job.fn, job.owner[1], 0, "", job.fn, job.args, None, str(job.millis))
    proposal = finalize(fn, work, proof, job.epoch)
    guards = {("$" + scope, key) for scope, key in proposal.reads if scope != "final"}
    for _, source, key, value, _ in proof.reads:
        if source.startswith("@") and value is None:
            yield from pulse(21, ticket, (source[1:], key), epoch)
    pending = proof.pending
    if fn.admission:
        for lane, leg in changes(app, fn, job.args).items():
            resource, key = partition(app, lane)
            if resource.over is not None:
                source = resource.name
                guards.update({("$input", f"{len(source)}:{source}{key}"), ("$blocked", source)})
            yield from internal(app, lane, epoch)
            yield from pulse(19, ticket, (lane, leg.consumed, leg.credited, int(pending is not None)), epoch)
    for guard in guards:
        yield from pulse(0, (ticket, guard, 0), (job.epoch, epoch, ""), epoch)
    for body in proposal.writes.values():
        data = json.loads(body)
        yield from pulse(
            18,
            ticket,
            (
                (fn.name, data["key"]),
                proposal.ticket,
                body,
                data["encoded"],
                proof.otherwise or "",
                int(pending is not None),
            ),
            epoch,
        )
        if pending:
            for label, result in {**pending.release, pending.accept: data["encoded"]}.items():
                yield from pulse(
                    20,
                    ticket,
                    ((pending.source, proposal.ticket, label), (int(label == pending.accept), result)),
                    epoch,
                )


def partition(app: App, lane: str):
    prefix, key = lane.removeprefix("/").split("/", 2)[1:]
    return app.resources["resource/" + prefix + "/"], key


def internal(app: App, lane: str, epoch: int):
    resource, _ = partition(app, lane)
    if isinstance(resource.limit, int):
        yield from pulse(24, lane, (resource.limit, resource.window_ms), epoch)


def node_claims(app: App, node: Proof, question: tuple[str, str], ticket: int, epoch: int):
    """Attach a node's claims and the exact authority for each partition."""

    def service(r: str, target: str, claim: Claim, *, placement=False, inverse=False):
        c = claim.resource
        if not isinstance(c.limit, int) or app.resources.get(c.prefix) is not c:
            raise ValueError("dispatch requires a registered internal resource")
        if claim.kind == "credit":
            raise ValueError("dispatch cannot issue credits")
        mode = {"consume": 0, "reserve": 1, "hold": 2}[claim.kind]
        lane = "/" + claim.lane if inverse else claim.lane
        yield from pulse(24, lane, (c.limit, c.window_ms), epoch)
        if placement:
            # Only an external hold can need a later, independently funded undo.
            yield from pulse(24, "/" + lane, (c.limit, c.window_ms), epoch)
        yield from pulse(13, ticket, (question, (r, target, lane, claim.units, mode)), epoch)

    for d in node.declarations:
        action = app.actions[d.action]
        for lane, n in (d.allocation or {}).items():
            yield from internal(app, lane, epoch)
            yield from pulse(13, ticket, (question, (d.resource, d.payload, lane, n, 0)), epoch)
            if provider := action.applied_by:
                resource = digest("resource", [provider.name, d.key])
                c, key = partition(app, lane)
                assert c.over and not isinstance(c.over, View) and c.over.ttl_ms
                sample = resource, c.over.name, json.dumps([key], ensure_ascii=False), c.over.ttl_ms
                yield from pulse(26, ticket, (question, (d.resource, d.payload, lane, n, sample)), epoch)
        for claim in d.quotes:
            yield from service(
                d.resource, d.payload, claim, placement=d.kind == "maintain", inverse=action.inverse_of is not None
            )
    for obs in node.observations:
        for claim in obs.quotes:
            yield from service(obs.fingerprint, obs.args, claim)
