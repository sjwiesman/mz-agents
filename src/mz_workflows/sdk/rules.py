"""Say what must be true before a request goes ahead, and what it uses.

A policy is a function that yields rules. Each rule tests something, moves a number, or does
both. The engine fills in every live value when it decides, so a policy never sees one.

    tokens = app.pool("tokens", limit=100_000, window_ms=60_000)
    failures = app.counter("failures", window_ms=10_000)

    def call_rules(team, prompt):
        yield tokens.take(team, 2_000, estimate=True)
        yield wait_for(failures.count(team) <= 1)
        yield failures.add(team, when="failed")

All tests must pass together, and then all the moves happen together.
"""

from __future__ import annotations

from collections import Counter as Bag, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, replace
from typing import NamedTuple, Protocol

# The unit fact makes a constant one more term in the sum.
UNIT = ""
# The usage a settlement reports. A posting at this rate carries the estimate.
USAGE = "@usage"
EXPIRED = "expired"
BUILT_IN = ("held", "grant", "refuse")
CALL = ("done", "failed")
# Releasing a hold must work even if the pool it came from is used up. The release
# therefore tests a balance of its own with the same limit.
RELEASE = "release:"


# Numbers the engine fills in.


@dataclass(frozen=True, eq=False)
class Amount:
    """A sum of whole-number multiples of facts and balances."""

    facts: dict[str, int]
    accounts: dict[str, int]

    def __add__(self, other: Amount | int) -> Amount:
        other = amount(other)
        return Amount(merge(self.facts, other.facts), merge(self.accounts, other.accounts))

    def __mul__(self, n: int) -> Amount:
        if type(n) is not int:
            raise TypeError("multiply a live amount by a whole number. Compute other products in the view")
        return Amount({k: v * n for k, v in self.facts.items()}, {k: v * n for k, v in self.accounts.items()})

    def __sub__(self, other: Amount | int) -> Amount:
        return self + amount(other) * -1

    def __rsub__(self, other: int) -> Amount:
        return amount(other) - self

    def __le__(self, other: Amount | int) -> Test:
        return Test(self - other)

    def __ge__(self, other: Amount | int) -> Test:
        return Test(other - self)

    def __lt__(self, other: Amount | int) -> Test:
        return Test(self - other + 1)

    def __gt__(self, other: Amount | int) -> Test:
        return Test(other - self + 1)

    def __eq__(self, other):
        raise TypeError("compare live amounts with <= or >=")

    def __bool__(self):
        raise TypeError("a policy cannot branch on a live amount")

    __radd__, __rmul__ = __add__, __mul__


@dataclass(frozen=True)
class Test:
    """The excess must be at most zero."""

    __test__ = False
    excess: Amount

    def __bool__(self):
        raise TypeError("yield require(test) or wait_for(test). The engine tests it when it decides")


def merge(a: dict[str, int], b: dict[str, int]) -> dict[str, int]:
    total = defaultdict(int, a)
    for k, v in b.items():
        total[k] += v
    return {k: v for k, v in total.items() if v}


def amount(value: Amount | int) -> Amount:
    if isinstance(value, Amount):
        return value
    if type(value) is not int:
        raise TypeError("amounts are whole numbers")
    return Amount({UNIT: value} if value else {}, {})


def account(name: str, key: str) -> str:
    if not isinstance(key, str):
        raise ValueError("pool and counter keys must be text")
    return f"{name}/{key}"


class Source(Protocol):
    """A view whose fields the engine can read when it decides."""

    @property
    def name(self) -> str: ...

    def live(self, key: str) -> Row: ...


def fact(view: str, field: str, key: str) -> str:
    return f"{view}.{field}/{key}"


class Row:
    """One row of a view at the moment of the decision. Each attribute is a declared live field."""

    def __init__(self, view: str, key: str, fields: Iterable[str] | None = None):
        if not isinstance(key, str) or not key:
            raise ValueError("expected a nonempty key")
        self._view, self._key, self._fields = view, key, fields

    def __getattr__(self, field: str) -> Amount:
        if field.startswith("_"):
            raise AttributeError(field)
        if self._fields is not None and field not in self._fields:
            raise ValueError(f"{self._view}.{field} is not declared in live=")
        return Amount({fact(self._view, field, self._key): 1}, {})


# Rules a policy can yield.


@dataclass(frozen=True)
class Move:
    """Change one balance. The engine counts what is used, so putting units in a pool is negative."""

    account: str
    units: Amount
    event: str = "grant"
    lasts: int = 0
    live: bool = False
    condition: int = 0


def penalties(moves: tuple[Move, ...]) -> tuple[Move, ...]:
    for move in moves:
        if not isinstance(move, Move) or move.event != "grant":
            raise ValueError("otherwise can only add to a counter or a pool")
    return tuple(replace(move, event="refuse") for move in moves)


@dataclass(frozen=True)
class Check:
    test: Test
    firm: bool
    failure: tuple[Move, ...] = ()

    def otherwise(self, *moves: Move) -> Check:
        """Make these moves if this test fails and the request is refused."""
        if not self.firm:
            raise ValueError("a test that waits never fails")
        return replace(self, failure=self.failure + penalties(moves))


def require(test: Test) -> Check:
    """Refuse the request if the test fails."""
    return Check(test, firm=True)


def wait_for(test: Test) -> Check:
    """Keep the request waiting until the test passes."""
    return Check(test, firm=False)


@dataclass(frozen=True)
class Take:
    pool: Pool
    key: str
    units: Amount
    estimate: bool = False
    failure: tuple[Move, ...] = ()

    def otherwise(self, *moves: Move) -> Take:
        """Make these moves if the pool is short and the request is refused."""
        return replace(self, failure=self.failure + penalties(moves))


@dataclass(frozen=True)
class Pool:
    """Something that can run out. take lowers what is left and add raises it.

    The limit is a number or a field of the view, read at the pool's key. A pool without one
    starts empty. A price field values every unit at the current price. What a request takes
    comes back after window_ms, or when the request ends if the pool is reusable.
    """

    name: str
    over: Source | None = None
    limit: str | int = 0
    price: str | None = None
    window_ms: int = 0
    reusable: bool = False

    def __post_init__(self):
        if self.over is None and (isinstance(self.limit, str) or self.price):
            raise ValueError("a limit or price field needs a view")

    def id(self, key: str) -> str:
        return account(self.name, key)

    def field(self, name: str, key: str) -> Amount:
        assert self.over is not None
        return getattr(self.over.live(key), name)

    def value(self, key: str, units: Amount | int) -> Amount:
        if isinstance(units, int) and units < 0:
            raise ValueError("take or add a positive number of units")
        if self.price is None:
            return amount(units)
        if type(units) is not int:
            raise ValueError("a priced pool counts whole units")
        return self.field(self.price, key) * units

    def used(self, key: str) -> Amount:
        """What requests have taken, less what they have added, before this request moves anything."""
        return Amount({}, {self.id(key): 1})

    def left(self, key: str) -> Amount:
        limit = self.field(self.limit, key) if isinstance(self.limit, str) else self.limit
        return limit - self.used(key)

    def take(self, key: str, units: Amount | int, *, estimate: bool = False) -> Take:
        """Use this much if it is left. A settlement replaces an estimate with the usage it reports."""
        return Take(self, key, self.value(key, units), estimate)

    def add(self, key: str, units: Amount | int) -> Move:
        return Move(self.id(key), self.value(key, units) * -1, live=self.price is not None)


@dataclass(frozen=True)
class Counter:
    """Something to count, without a limit of its own. Each addition lasts for the window, or forever."""

    name: str
    window_ms: int = 0

    def count(self, key: str) -> Amount:
        """The count before this request adds anything."""
        return Amount({}, {account(self.name, key): 1})

    def add(self, key: str, n: int = 1, *, when: str | None = None) -> Move:
        """Count now, or when a held request reaches the named outcome."""
        if when in BUILT_IN:
            raise ValueError("when names an outcome such as failed")
        return Move(account(self.name, key), amount(n), when or "grant", self.window_ms)


type Rule = Check | Take | Move


# What the engine stores.

FACT, ACCOUNT, POST, LIVE_POST = range(4)


class Term(NamedTuple):
    """One flat row of a compiled policy. ledger.ddp explains the parts."""

    part: int
    condition: int
    name: str
    units: int
    event: str = ""
    rate: str = ""
    lasts: int = 0


class CallPolicy(NamedTuple):
    """The rules of one exact request. A reserve_ms of -1 never holds a place."""

    defer_ms: int
    reserve_ms: int
    terms: tuple[Term, ...]


def grouped(rules: Iterable[Rule]) -> tuple[list[Check], dict[tuple[Pool, str], list[Take]], list[Move]]:
    """Takes from one pool are tested together."""
    checks: list[Check] = []
    takes: dict[tuple[Pool, str], list[Take]] = defaultdict(list)
    moves: list[Move] = []
    for rule in rules:
        match rule:
            case Check():
                checks.append(rule)
            case Take():
                takes[rule.pool, rule.key].append(rule)
            case Move():
                moves.append(rule)
            case _:
                raise TypeError("yield require(...), wait_for(...), or a pool or counter change")
    return checks, takes, moves


def call_policy(
    rules: Iterable[Rule], *, defer_ms: int = 0, reserve_after_ms: int | None = 0, release: bool = False
) -> CallPolicy | None:
    """Compile the rules of one provider call, or return nothing if there are none.

    A call always waits. It holds what it takes from the moment a worker starts it until the
    provider answers. An estimated take then becomes the usage the provider reports, and any
    other take stands.

    With release, keep only the takes that come back and charge them to the balances set aside
    for undoing a hold. A pool without a window would fill up for good and block every later
    release.
    """
    checks, takes, moves = grouped(rules)
    if any(check.firm for check in checks) or any(take.failure for group in takes.values() for take in group):
        raise ValueError("a provider call waits. Use wait_for in place of require and otherwise")
    if release:
        checks, moves = [], []
        takes = {k: group for k, group in takes.items() if k[0].reusable or k[0].window_ms}
    terms: Bag[Term] = Bag()
    prefix = RELEASE if release else ""

    def test(condition: int, excess: Amount):
        for name, n in excess.facts.items():
            terms[Term(FACT, condition, name, n)] += 1
        for name, n in excess.accounts.items():
            terms[Term(ACCOUNT, condition, prefix + name, n)] += 1

    def post(name: str, units: Amount, events: Iterable[str], lasts: int = 0, live: bool = False):
        if units.accounts:
            raise ValueError("a move cannot depend on a balance")
        for event in events:
            for rate, n in units.facts.items():
                # A hold keeps the price it was granted at and lasts until the call ends.
                held = event == "held"
                part = LIVE_POST if live and not held else POST
                terms[Term(part, 0, prefix + name, n, event, rate, 0 if held else lasts)] += 1

    for i, check in enumerate(checks):
        test(i, check.test.excess)
    estimates = set()
    for i, ((pool, key), group) in enumerate(takes.items(), len(checks)):
        test(i, sum((take.units for take in group), amount(0)) - pool.left(key))
        measured = [take for take in group if take.estimate]
        if pool.reusable:
            if measured:
                raise ValueError("a reusable pool gets its units back and needs no estimate")
            for take in group:
                post(pool.id(key), take.units, ("held",))
            continue
        if len(measured) > 1:
            raise ValueError("a call makes at most one estimate for each pool")
        for take in group:
            if take.estimate:
                if set(take.units.facts) - {UNIT}:
                    raise ValueError("an estimate is a plain number of units")
                estimates.add(n := take.units.facts.get(UNIT, 0))
                post(pool.id(key), take.units, ("held",))
                for event in CALL:
                    terms[Term(POST, 0, prefix + pool.id(key), n, event, USAGE, pool.window_ms)] += 1
            else:
                post(pool.id(key), take.units, ("held", *CALL), pool.window_ms, pool.price is not None)
    if len(estimates) > 1:
        raise ValueError("one provider reply reports one usage, so every estimate must be the same number")
    for move in moves:
        if move.event not in ("grant", *CALL):
            raise ValueError("a provider call ends as done or failed")
        events = ("held", *CALL) if move.event == "grant" else (move.event,)
        post(move.account, move.units, events, move.lasts, move.live)
    if not terms:
        return None
    # Equal moves add up. Equal rows would collapse in the engine.
    rows = sorted(term._replace(units=term.units * n) for term, n in terms.items())
    return CallPolicy(defer_ms, -1 if reserve_after_ms is None else reserve_after_ms, tuple(rows))
