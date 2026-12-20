"""Reconstruct evidence, replay branches and change a rule without changing the core runner."""

import asyncio
from collections import Counter, defaultdict

from research.agents.model import Tape

from .cases import APPS, PROGRAMS, ROUTES, Decision, travel
from .judgment import PATH, observe
from .runner import compare, evaluate, simulate
from .world import World


def explain(frames, owner, labels):
    """Reconstruct each change and the last source time of all its reads.
    This requires the matching policy and model recording for the run.
    """
    state = World(1)
    stamps = {}
    for t, (delta, changes) in enumerate(frames):
        state.facts.update(delta)
        stamps.update(dict.fromkeys(delta, t))
        if owner not in changes:
            continue
        outcome, used = evaluate(owner, state, labels)
        assert outcome == changes[owner]
        evidence = {k: (state.facts[*owner, k], stamps[*owner, k]) for k in sorted(used)}
        yield t, outcome, evidence


def audit_routes(run):
    """Remove each static subscription in isolation. A missed output
    transition on the original trace is sufficient to refute the mutation.
    """
    needed = defaultdict(Counter)
    for t, (delta, changes) in enumerate(run.frames):
        if not t:
            continue
        affected = defaultdict(set)
        for a, i, k in delta:
            if k in ROUTES[a].split():
                affected[a, i].add(k)
        for a, i in changes:
            keys = affected[a, i]
            assert keys
            if len(keys) == 1:
                needed[a].update(keys)
    return {a: (len(ROUTES[a].split()), len(needed[a]), needed[a].total()) for a in APPS}


def inject(w, delta, key, v):
    w.facts[key] = delta[key] = v


def fork(t, w, delta):
    # At hour 60 the first ticket is cancelled. A later withdrawal keeps
    # the replacement from being authorized. The refund must still settle.
    if t == 76:
        inject(w, delta, ("travel", 0, "grant"), 0)


def same_cut(t, w, delta):
    if t == 4:
        inject(w, delta, ("service", 1, "permit"), 0)


def embargo(get, labels):
    d = travel(get, labels)
    if d.verb == "book" and get("embargo"):
        return Decision("hold_for_clearance")
    return d


def lift(t, w, delta):
    if t == 0:
        for i in range(w.copies):
            inject(w, delta, ("travel", i, "embargo"), 1)
    if t == 2:
        inject(w, delta, ("travel", 1, "embargo"), 0)


async def extension(labels):
    args = dict(hours=6, copies=2, programs=PROGRAMS | {"travel": embargo}, change=lift)
    ref = await simulate("scan", labels, **args)
    naive = await simulate("events", labels, **args)
    updated = await simulate("events", labels, routes=ROUTES | {"travel": ROUTES["travel"] + " embargo"}, **args)
    compare(ref, updated)
    for mode in ("index", "ddir"):
        compare(ref, await simulate(mode, labels, **args))
    return [
        next(t for t, a, i, v, *_ in run.effects if a == "travel" and i == 1 and v == "book")
        for run in (ref, naive, updated)
    ]


async def main():
    labels = await observe(Tape(path=PATH))
    ref = await simulate("scan", labels)
    print("subscription counts, single-field mutations caught, missed transitions", audit_routes(ref))
    for app in APPS:
        print(app, Counter(d.verb for _, changes in ref.frames for (a, _), d in changes.items() if a == app))
    for t, d, evidence in explain(ref.frames[:211], ("travel", 0), labels):
        print(t, d, evidence)
    branch = await simulate("index", labels, change=fork, hours=211, copies=12)
    assert branch.frames[:76] == ref.frames[:76]
    print("withdrawal", branch.frames[210][1]["travel", 0])
    print("new clearance field, hours of booking", await extension(labels))


if __name__ == "__main__":
    asyncio.run(main())
