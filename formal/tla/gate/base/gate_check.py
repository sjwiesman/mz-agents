"""Explicit-state check of the effects gate. A line-for-line mirror of the Gate.tla in this directory, the model as
first written, for a machine without TLC. The model in the parent directory is finer and has no Python mirror.

Breadth-first search over every interleaving, so a reported trace is a shortest one. Usage:

    python3 gate_check.py            # all four configurations
    python3 gate_check.py adopt      # one of: solo, multi, nofix, adopt
"""

from __future__ import annotations

import sys
from collections import deque

RUNTIMES = ("A", "B")
EFFECTS = ("e1", "e2")
NON_IDEM = {"e1"}
MAX_FLIPS = 2
MAX_CRASHES = 2

IDLE = ("idle",)
DOWN = ("down",)

# name: (CheckHolders, Adopt, Solo)
CONFIGS = {
    "solo": (True, True, True),
    "multi": (True, False, False),
    "nofix": (False, False, False),
    "adopt": (True, True, False),
}


def head(outbox, e, o):
    for i in range(len(outbox) - 1, -1, -1):
        if outbox[i][0] == e and outbox[i][1] == o:
            return i
    return None


def effect_state(outbox, e):
    heads = [h for o in RUNTIMES if (h := head(outbox, e, o)) is not None]
    live = [h for h in heads if outbox[h][2] != "released"]
    return max(live) if live else max(heads) if heads else None


def claimed(outbox):
    return any((s := effect_state(outbox, e)) is not None and outbox[s][2] != "released" for e in EFFECTS)


def others(outbox, e, r):
    return {
        (f, o)
        for f in EFFECTS
        for o in RUNTIMES
        if (f, o) != (e, r) and (h := head(outbox, f, o)) is not None and outbox[h][2] != "released"
    }


def successors(state, check_holders, adopt, solo):
    outbox, adm, pc, acts, flips, crashes = state

    def step(label, outbox=outbox, adm=adm, pc=pc, acts=acts, flips=flips, crashes=crashes):
        return label, (outbox, adm, pc, acts, flips, crashes)

    def setpc(r, v):
        return tuple(v if q == r else pc[i] for i, q in enumerate(RUNTIMES))

    if flips < MAX_FLIPS:
        for e in EFFECTS:
            yield step(f"Flip({e})", adm=adm ^ frozenset({e}), flips=flips + 1)
    for i, r in enumerate(RUNTIMES):
        p = pc[i]
        st = p[0]
        if st == "idle":
            for e in EFFECTS:
                if e in adm and not claimed(outbox):
                    yield step(f"Pick({r},{e})", pc=setpc(r, ("picked", e)))
                s = effect_state(outbox, e)
                if adopt and s is not None and outbox[s][2] in ("admitted", "attempting"):
                    yield step(f"AdoptRead({r},{e})", pc=setpc(r, ("adopting", e, outbox[s][2], outbox[s][1])))
        elif st == "picked":
            yield step(f"Reserve({r})", outbox=outbox + ((p[1], r, "admitted"),), pc=setpc(r, ("reserved", p[1])))
        elif st == "reserved":
            e = p[1]
            if e in adm and (not check_holders or not others(outbox, e, r)):
                yield step(f"Recheck({r}) passes", pc=setpc(r, ("go", e)))
            else:
                yield step(f"Recheck({r}) releases", outbox=outbox + ((e, r, "released"),), pc=setpc(r, IDLE))
        elif st == "go":
            e = p[1]
            k = EFFECTS.index(e)
            yield step(
                f"Attempt({r}): POST /act {e}",
                outbox=outbox + ((e, r, "attempting"),),
                acts=acts[:k] + (acts[k] + 1,) + acts[k + 1 :],
                pc=setpc(r, ("acting", e)),
            )
        elif st == "acting":
            for s in ("confirmed", "failed"):
                yield step(f"Finish({r},{s})", outbox=outbox + ((p[1], r, s),), pc=setpc(r, IDLE))
        elif st == "adopting":
            _, e, s, o = p
            if s == "admitted":
                yield step(
                    f"AdoptWrite({r}): released in the name of {o}",
                    outbox=outbox + ((e, o, "released"),),
                    pc=setpc(r, ("picked", e)),
                )
            elif e in NON_IDEM:
                yield step(f"AdoptWrite({r}): unknown", outbox=outbox + ((e, r, "unknown"),), pc=setpc(r, IDLE))
            else:
                yield step(f"AdoptWrite({r}): resume", pc=setpc(r, ("go", e)))
        if st != "down" and crashes < MAX_CRASHES:
            yield step(f"Crash({r})", pc=setpc(r, DOWN), crashes=crashes + 1)
        if st == "down" and (not solo or all(q == DOWN for q in pc)):
            yield step(f"Start({r})", pc=setpc(r, IDLE))


def violated(state):
    outbox, _, _, acts, _, _ = state
    for k, e in enumerate(EFFECTS):
        if e in NON_IDEM and acts[k] > 1:
            return f"ActOnce: NotIdempotent {e} was sent {acts[k]} times"
        if acts[k] > 0 and not any(row[0] == e and row[2] == "attempting" for row in outbox):
            return f"ActsAreRecorded: {e}"
    if sum(1 for a in acts if a > 0) > 1:
        return "OneEffectPerKey: two effects of one key were both sent"
    return None


def check(name):
    check_holders, adopt, solo = CONFIGS[name]
    inits = []
    for bits in range(1 << len(EFFECTS)):
        adm = frozenset(e for k, e in enumerate(EFFECTS) if bits >> k & 1)
        pc = tuple(DOWN if solo and i > 0 else IDLE for i in range(len(RUNTIMES)))
        inits.append(((), adm, pc, (0,) * len(EFFECTS), 0, 0))
    parent = {s: None for s in inits}
    queue = deque(inits)
    while queue:
        s = queue.popleft()
        bad = violated(s)
        if bad:
            trace = []
            while parent[s] is not None:
                s, label = parent[s][0], parent[s][1]
                trace.append(label)
            print(f"[{name}] CheckHolders={check_holders} Adopt={adopt} Solo={solo}: VIOLATION after {len(parent)} states")
            print(f"    {bad}")
            for n, label in enumerate(reversed(trace), 1):
                print(f"    {n:2}. {label}")
            return False
        for label, t in successors(s, check_holders, adopt, solo):
            if t not in parent:
                parent[t] = (s, label)
                queue.append(t)
    print(f"[{name}] CheckHolders={check_holders} Adopt={adopt} Solo={solo}: all invariants hold, {len(parent)} states")
    return True


if __name__ == "__main__":
    for name in sys.argv[1:] or CONFIGS:
        check(name)
