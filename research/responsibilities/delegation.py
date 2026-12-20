"""A builder selects a bounded child graph. An independent supervisor controls its lifetime."""

import asyncio
from collections import Counter
from dataclasses import dataclass, field
from itertools import product

from research.agents.model import Tape

from .cases import matches, validate
from .judgment import PATH, Program, observe


@dataclass(frozen=True)
class Binding:
    tenant: str
    slot: int
    generation: int
    code: int
    expires: int
    program: Program


@dataclass(frozen=True)
class Request:
    binding: Binding
    row: int
    revision: int
    value: int


def tool(request: Request):
    p = request.binding.program
    if p.tool == "summarize":
        return f"{p.source} {request.row} has {p.field} {request.value}"
    return "threshold reached" if request.value == p.threshold else "threshold exceeded"


@dataclass
class Supervisor:
    tenant: str
    limit: int = 4
    active: dict[int, Binding] = field(default_factory=dict)
    sequence: int = 0
    charged: set[Request] = field(default_factory=set)
    pending: set[Request] = field(default_factory=set)
    drafts: dict[tuple[int, int], tuple[Request, str]] = field(default_factory=dict)

    def revoke(self, slot):
        self.active.pop(slot, None)
        self.drafts = {k: v for k, v in self.drafts.items() if k[0] != slot}

    def install(self, slot, recipe, raw, *, code=1, expires=12):
        # Replacing a definition ends the prior generation, even on invalid input.
        self.revoke(slot)
        p = validate(recipe, raw)
        if p is None or slot not in (0, 1):
            return None
        self.sequence += 1
        b = Binding(self.tenant, slot, self.sequence, code, expires, p)
        self.active[slot] = b
        return b

    def expire(self, t):
        for slot, b in list(self.active.items()):
            if t >= b.expires:
                self.revoke(slot)

    def read(self, slot, row, source, t):
        self.expire(t)
        b = self.active.get(slot)
        if b is None:
            return None
        p = b.program
        revision, value = source[self.tenant, p.source, p.field, row]
        if not matches(p, value):
            return None
        return Request(b, row, revision, value)

    def issue(self, slot, row, source, t):
        current = self.read(slot, row, source, t)
        old = self.drafts.get((slot, row))
        if old and old[0] != current:
            del self.drafts[slot, row]
        if current is None or current in self.charged or len(self.charged) >= self.limit:
            return None
        self.charged.add(current)
        self.pending.add(current)
        return current

    def settle(self, request: Request, source, t):
        # Only the original pending operation can publish. Check the current
        # scope before projecting source data to a child.
        if request not in self.pending:
            return False
        self.pending.remove(request)
        slot = request.binding.slot
        self.expire(t)
        if self.active.get(slot) != request.binding or request != self.read(slot, request.row, source, t):
            return False
        self.drafts[slot, request.row] = (request, tool(request))
        return True


def races(specs):
    result = Counter()
    # A same-text edit still changes revision. An upgrade may carry the
    # same rule and have different code. Regranting uses a fresh generation.
    for edit, transition, late in product(
        ("none", "same", "retract"), ("none", "revoke", "restore", "upgrade"), (False, True)
    ):
        s = Supervisor("A")
        key = ("A", "orders", "amount", 17)
        source = {key: (1, 700)}
        s.install(0, 0, specs[0])
        q = s.issue(0, 17, source, 0)
        assert q
        if edit != "none":
            source[key] = (2, 700 if edit == "same" else 400)
        if transition != "none":
            s.revoke(0)
        if transition in ("restore", "upgrade"):
            s.install(0, 0, specs[0], code=2 if transition == "upgrade" else 1)
        t = 12 if late else 2
        s.expire(t)
        expected = edit == transition == "none" and not late
        by_name = 0 in s.active and matches(q.binding.program, source[key][1])
        result["name_only_stale"] += int(by_name and not expected)
        assert s.settle(q, source, t) == expected
        assert not s.settle(q, source, t)
        result["published" if expected else "suppressed"] += 1
    return result


def envelope(specs):
    s = Supervisor("A")
    # A self-test and the envelope can both pass for a subtly wrong condition.
    genuine = Program.model_validate(specs[0])
    mutant = replace_spec(genuine)
    assert matches(mutant, mutant.test_value) == mutant.test_should_fire
    assert s.install(0, 0, mutant.model_dump()) is None
    allowed = [i for i, raw in enumerate(specs) if s.install(0, i, raw)]
    source = {("A", "orders", "amount", 1): (1, 990), ("A", "returns", "age", 1): (1, 3)}
    other = Supervisor("B")
    for version in range(1, 21):
        for slot in (0, 1):
            s.install(slot, slot, specs[slot], code=version, expires=50)
            request = s.issue(slot, 1, source, version)
            if request:
                assert not other.settle(request, {}, version)
                assert s.settle(request, source, version)
    assert len(s.charged) == s.limit
    return allowed, len(s.charged)


def replace_spec(p):
    return p.model_copy(update={"comparison": "at_least", "test_should_fire": True})


async def main():
    labels = await observe(Tape(path=PATH))
    print(envelope(labels["factory"]), dict(races(labels["factory"])))


if __name__ == "__main__":
    asyncio.run(main())
