"""Exercise the installed resolver with independent, value-based capacity quotes."""

import json
from dataclasses import dataclass, field, replace

from tests.reference.allocation import Allocation, Change, Ctx, Final
from tests.reference.capacity_examples import Trade, admit, exposure

type Key = tuple[str, str]


@dataclass(frozen=True)
class Proposal:
    ticket: str
    seen: int
    writes: dict[Key, str]
    reads: frozenset[Key] = frozenset()

    # A binding requires absence even when the snapshot includes the key.
    # Shortage may select alternate values for a subset of ordinary writes.
    bind: frozenset[Key] = frozenset()
    on_short: dict[Key, str] = field(default_factory=dict)

    def rows(self):
        if not self.writes:
            raise ValueError("a proposal requires at least one write")
        special = self.bind | self.on_short.keys()
        if not special <= self.writes.keys() or any(scope == "quota" for scope, _ in special):
            raise ValueError("bindings and shortage alternatives require ordinary writes")
        for key in self.reads | self.writes.keys():
            bound = 0 if key in self.bind else self.seen
            yield self.ticket, bound, *key, key in self.writes, self.writes.get(key), self.on_short.get(key)


def limits(ticket, seen, values):
    if any(
        type(limit) is not int or limit < 0 or type(price) is not int or price <= 0 for limit, price in values.values()
    ):
        raise ValueError("expected integral capacity and positive integral mark")
    return Proposal(ticket, seen, {("limit", key): json.dumps(value) for key, value in values.items()})


def prepare(db, ticket: str, decision: Final) -> Proposal:
    """A trusted builder obtains all inputs at one pin. Tests use prepared snapshots to force races."""
    allocation = decision.allocation
    identity = allocation.key
    with db.transaction():
        [(pin,)] = db.execute("SELECT epoch FROM closed_prefix").fetchall()
        if db.execute("SELECT ticket FROM bindings WHERE identity=%s", (identity,)).fetchone():
            raise ValueError("already bound")
        quotes = {}
        changes = {}
        for key, change in allocation.changes.items():
            row = db.execute("SELECT price,available,cumulative FROM room WHERE k=%s", (key,)).fetchone()
            if not row:
                raise ValueError("capacity unavailable")
            price, available, cumulative = map(int, row)
            need, delta = change.value(price)
            # Prior total + delta <= ceiling iff need fits the remaining
            # room after earlier surviving changes since this pin.
            ceiling = cumulative + available - need + delta if need else None
            quotes["quota", key] = json.dumps([delta, ceiling])
            changes[key] = [change.held, change.quantity]

    key = ("choice", identity)
    quotes[key] = json.dumps({"value": decision.value, "changes": changes})
    denied = json.dumps({"value": decision.otherwise, "changes": {}})
    return Proposal(
        ticket,
        pin,
        quotes,
        frozenset(("limit", k) for k in changes),
        bind=frozenset({key}),
        on_short={key: denied},
    )


def resolve_hold(db, ticket: str, held: Trade, outcome: str) -> Proposal:
    """The trusted application supplies the original immutable trade and an authorized outcome."""
    if held.hold_price is None or outcome not in ("booked", "rejected", "expired"):
        raise ValueError("expected a pending trade and a terminal resolution")
    before = admit(Ctx(), held).allocation
    row = db.execute("SELECT body FROM bindings WHERE identity=%s", (before.key,)).fetchone()
    expected = {k: [c.held, c.quantity] for k, c in before.changes.items()}
    if not row or row[0] != {"value": "pending", "changes": expected}:
        raise ValueError("not held")
    after = exposure(replace(held, hold_price=None)).changes if outcome == "booked" else {}
    # The pending result is immutable. One new key owns its entire adjustment.
    # This policy honors approval even when revaluation has consumed the room.
    changes = {}
    for key in before.changes.keys() | after.keys():
        old = before.changes.get(key, Change())
        new = after.get(key, Change())
        changes[key] = Change(0, new.quantity - old.quantity, new.held - old.held)
    allocation = Allocation("resolution/" + before.key, changes)
    return prepare(db, ticket, Final(outcome, allocation, outcome))
