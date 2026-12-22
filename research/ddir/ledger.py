"""Compile Python admission rules to the rows ledger.ddp reads.

A policy yields rules. Each one tests something, moves a number, or does both. The engine
fills in every live value when it decides, so a policy never sees one.

    wallet = Pool("wallet")
    strikes = Counter("strikes", window_ms=60_000)

    def pay(who, cents):
        yield require(strikes.count(who) <= 0)
        yield wallet.take(who, cents).otherwise(strikes.add(who))

All tests must pass together, and then all the moves happen together.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, replace

from mz_workflows.runtime.codec import Change, Update
from mz_workflows.runtime.programs import source

from .probes import ROOT

LEDGER = source("types") + "\n".join((ROOT / f"{name}.ddp").read_text() for name in ("decide", "ledger"))
INPUTS = ("asks", "fact_terms", "account_terms", "posts", "facts", "settled")

# The unit fact makes a constant one more term in the sum.
UNIT = ""
USAGE = "@usage"
EXPIRED = "expired"
BUILT_IN = ("held", "grant", "refuse")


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


@dataclass(frozen=True)
class View:
    """An indexed view of whole numbers. live(key).field is the value when the engine decides."""

    name: str

    def live(self, key: str) -> Row:
        return Row(self.name, key)


class Row:
    def __init__(self, view: str, key: str):
        self._view, self._key = view, key

    def __getattr__(self, field: str) -> Amount:
        if field.startswith("_"):
            raise AttributeError(field)
        return Amount({f"{self._view}.{field}/{self._key}": 1}, {})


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
    over: View | None = None
    limit: str | int = 0
    price: str | None = None
    window_ms: int = 0
    reusable: bool = False

    def __post_init__(self):
        if self.over is None and (isinstance(self.limit, str) or self.price):
            raise ValueError("a limit or price field needs a view")

    def id(self, key: str) -> str:
        return f"{self.name}/{key}"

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
        return Amount({}, {f"{self.name}/{key}": 1})

    def add(self, key: str, n: int = 1, *, when: str | None = None) -> Move:
        """Count now, or when a held request reaches the named outcome."""
        if when in BUILT_IN:
            raise ValueError("when names an outcome such as failed")
        return Move(f"{self.name}/{key}", amount(n), when or "grant", self.window_ms)


type Rule = Check | Take | Move


def request(
    name: str,
    rules: Iterable[Rule],
    *,
    wait: bool = False,
    deadline: int = 0,
    defer_ms: int = 0,
    reserve_after_ms: int | None = 0,
    settles_on: str | tuple[str, ...] = (),
    timeout_ms: int | None = None,
) -> list[Change]:
    """Turn the rules of one request into rows.

    If a pool is short, the request is refused, or waits if wait is set. It stops waiting at
    the deadline. It lines up as if it arrived defer_ms later, so only requests that arrive in
    that time can pass it. Once it has waited for reserve_after_ms it holds its place, and
    requests behind it cannot take the room it needs. None never reserves, so others may pass
    it indefinitely.

    By default the moves land with the grant. Otherwise the grant holds them until one of the
    outcomes in settles_on. Any other outcome drops them. A held take stays at today's price
    and a held addition gives nobody room.

    A hold lasts until it is settled. With a timeout the engine settles it as expired that long
    after the grant. That drops the moves unless settles_on includes "expired", which suits a
    call that may have run. An estimate then stands as the usage.
    """
    outcomes = (settles_on,) if isinstance(settles_on, str) else settles_on
    if timeout_ms is not None and timeout_ms < 1:
        raise ValueError("a timeout must be positive")
    if timeout_ms is not None and not outcomes:
        raise ValueError("only a held request can time out")
    if set(outcomes) & set(BUILT_IN):
        raise ValueError("settles_on names outcomes such as approved")

    # Takes from one pool are tested together, after the other rules.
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
    for (pool, key), group in takes.items():
        failure = tuple(move for take in group for move in take.failure)
        if wait and failure:
            raise ValueError("a take that waits never fails")
        if pool.reusable and not outcomes:
            raise ValueError("a reusable pool needs settles_on to know when the units come back")
        total = sum((take.units for take in group), amount(0))
        checks.append(Check(total <= pool.left(key), not wait, failure))

    reserve = -1 if reserve_after_ms is None else reserve_after_ms
    rows: list[Change] = [("asks", Update(name, (defer_ms, deadline, reserve, timeout_ms or 0)))]
    for c, check in enumerate(checks):
        for channel, terms in (("fact_terms", check.test.excess.facts), ("account_terms", check.test.excess.accounts)):
            rows.extend((channel, Update(name, (c, int(check.firm), k, n))) for k, n in terms.items())
        moves.extend(replace(move, condition=c) for move in check.failure)

    def post(move: Move, *events: str):
        if move.units.accounts:
            raise ValueError("a move cannot depend on a balance")
        for event in events:
            for rate, n in move.units.facts.items():
                # A hold keeps the price it was granted at and lasts until it settles.
                live, lasts = (0, 0) if event == "held" else (int(move.live), move.lasts)
                rows.append(("posts", Update(name, (event, move.account, n, rate, live, lasts, move.condition))))

    for move in moves:
        if move.event == "grant" and outcomes:
            post(move, "held", *outcomes)
        else:
            post(move, move.event)
    for (pool, key), group in takes.items():
        metered = False
        for take in group:
            move = Move(pool.id(key), take.units, lasts=pool.window_ms, live=pool.price is not None)
            if not outcomes:
                post(move, "grant")
            elif pool.reusable:
                post(move, "held")
            elif take.estimate:
                # Nothing reports usage for a hold that timed out, so its estimate stands.
                post(move, "held", *(event for event in outcomes if event == EXPIRED))
                metered = True
            else:
                post(move, "held", *outcomes)
        if metered:
            # One report covers every estimate this request made on the pool.
            usage = Move(pool.id(key), Amount({USAGE: 1}, {}), lasts=pool.window_ms)
            post(usage, *(event for event in outcomes if event != EXPIRED))
    return rows
