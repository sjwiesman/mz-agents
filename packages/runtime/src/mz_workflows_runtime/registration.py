"""What the dataflow knows about the active build, and how that changes when another one takes over."""

from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import replace

from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_contracts.values import digest

from .codec import Change, Update
from .registry import Deployed, driver, load
from .rules import UNIT, account, fact


def genuine(fingerprint: str, artifact: bytes) -> Deployed:
    deployed = load(artifact)
    if deployed.fingerprint != fingerprint:
        raise ProtocolError("an installed build does not match its fingerprint")
    return deployed


def transition(before: Iterable[Change], after: Iterable[Change]) -> Iterator[Change]:
    """Retract what only the first has, and add what only the second has."""
    before, after = list(before), list(after)
    for rows, others, diff in ((before, after, -1), (after, before, 1)):
        spare = Counter(others)
        for channel, row in rows:
            if spare[channel, row]:
                spare[channel, row] -= 1
            else:
                yield channel, replace(row, diff=diff)


def registration(
    deployed: Deployed, session: str, timeout: float, earlier: Iterable[Deployed] = ()
) -> Iterator[Change]:
    """What the dataflow knows about the active build, for as long as it is active.

    The nonce differs between sessions. The ID of every operation begins with it, and its text tells a refusal by a
    rule from the refusals of a provider.

    A hold can outlast the build that made it. Its action keeps its rows even if the active build no longer has
    the action, so an undo that no worker can carry out ends in mw.failures instead of nowhere.
    """
    app = deployed.specification
    yield "active", Update((), deployed.fingerprint)
    yield "tracked", Update("@code")
    for fn in app.functions:
        yield "rows", Update(("@code", fn.name), deployed.fingerprint)
    leases = deployed.leases(timeout)
    owners: dict[str, Deployed] = {}
    for build in (deployed, *earlier):
        for name in build.actions:
            owners.setdefault(name, build)
    for name, build in sorted(owners.items()):
        leases[name] = build.leases(timeout)[name]
        yield from _action(build, name)
    for fn in app.functions:
        if over := driver(fn):
            yield "bindings", Update(over, (fn.name, "@" + fn.name))
        if any(deployed.actions[name].HasField("inverse") for name in fn.commit):
            yield "sagas", Update(fn.name)
    for obs in app.observables:
        yield "capabilities", Update((1, obs.name), (0, obs.ttl_ms or -1))
    for name, lease in sorted(leases.items()):
        yield "leases", Update(name, lease)
    yield "constants", Update(UNIT, 1)
    for source in sorted(deployed.tracked):
        yield "tracked", Update(source)
    for view in app.views:
        for field in view.live_fields:
            yield "live_names", Update(view.name, fact(view.name, field, ""))
    for pool in app.pools:
        live = pool.live
        for measure, field in (("limit", live.field), ("price", live.price_field)):
            if field:
                prefixes = account(pool.name, ""), fact(live.view, field, "")
                yield "pools", Update(live.view, (measure, *prefixes))
        if pool.sampled_by:
            yield "sample_sources", Update(pool.name, pool.sampled_by)
    for fn in app.functions:
        if fn.HasField("decision"):
            yield "final_names", Update(fn.name)
            if fn.decision.HasField("page"):
                yield "pages", Update(fn.name, fn.decision.page.limit)
    yield "nonce", Update((), (digest("nonce", session)[:32], "a rule failed: "))


def _action(build: Deployed, name: str) -> Iterator[Change]:
    action = build.actions[name]
    local = build.local(action)
    if local:
        yield "local_names", Update(name)
    if action.HasField("inverse"):
        yield "inverses", Update(name, (action.inverse.action, "null"))
    if action.provider.lookup_ms:
        yield "lookups", Update(name, action.provider.lookup_ms)
    if build.resendable(name):
        yield "resends", Update(name)
    yield "capabilities", Update((0, name), (int(local or action.provider.update), -1))
