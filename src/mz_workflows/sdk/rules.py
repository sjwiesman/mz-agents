"""Say what must be true before a request goes ahead, and what it uses.

A policy is a function that yields rules. Each rule tests something, moves a number, or does
both. The engine fills in every live value when it decides, so a policy never sees one.

    tokens = app.pool("tokens", limit=100_000, window=timedelta(minutes=1))
    failures = app.counter("failures", window=timedelta(seconds=10))

    def call_rules(team, prompt):
        yield tokens.take(team, 2_000, estimate=True)
        yield wait_for(failures.count(team) <= 1)
        yield failures.add(team, when="failed")

All tests must pass together, and then all the moves happen together.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from typing import NamedTuple, Protocol

from mz_workflows_contracts import rules_pb2 as pb
from mz_workflows_contracts.application import MAX_NUMBER
from mz_workflows_contracts.rules import RESERVED

EXPIRED = "expired"


# Numbers the engine fills in.


class Value(NamedTuple):
    """A live field, or the used, left or count of a balance.

    Another app can have a pool or a view of the same name, so of holds the id of the object.
    """

    kind: str
    of: int
    key: str
    field: str = ""


@dataclass(frozen=True, eq=False)
class Amount:
    """A constant plus whole-number multiples of values. sources has each object by its id."""

    constant: int = 0
    terms: dict[Value, int] = field(default_factory=dict)
    sources: dict[int, Pool | Counter | Source] = field(default_factory=dict)

    @classmethod
    def of(cls, kind: str, source: Pool | Counter | Source, key: str, field: str = "") -> Amount:
        return cls(0, {Value(kind, id(source), text(key), field): 1}, {id(source): source})

    def __add__(self, other: Amount | int) -> Amount:
        other = amount(other)
        terms = dict(self.terms)
        for value, n in other.terms.items():
            if total := terms.pop(value, 0) + n:
                terms[value] = total
        return Amount(self.constant + other.constant, terms, self.sources | other.sources)

    def __mul__(self, n: int) -> Amount:
        if type(n) is not int:
            raise TypeError("multiply a live amount by a whole number. Compute other products in the view")
        return Amount(self.constant * n, {k: v * n for k, v in self.terms.items() if n}, self.sources)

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


def amount(value: Amount | int) -> Amount:
    if isinstance(value, Amount):
        return value
    if type(value) is not int:
        raise TypeError("amounts are whole numbers")
    return Amount(value)


def text(key: str) -> str:
    if not isinstance(key, str) or not key:
        raise ValueError("expected a nonempty text key")
    if "\0" in key:
        raise ValueError("a key cannot contain NUL")
    return key


class Source(Protocol):
    """A view whose fields the engine can read when it decides."""

    @property
    def name(self) -> str: ...

    def live(self, key: str) -> Row: ...


class Row:
    """One row of a view at the moment of the decision. Each attribute is a declared live field."""

    def __init__(self, view: Source, key: str, fields: Iterable[str] | None = None):
        self._view, self._key, self._fields = view, text(key), fields

    def __getattr__(self, field: str) -> Amount:
        if field.startswith("_"):
            raise AttributeError(field)
        if self._fields is not None and field not in self._fields:
            raise ValueError(f"annotate {field} as Live in the model of {self._view.name}")
        return Amount.of("live", self._view, self._key, field)


# Rules a policy can yield.


@dataclass(frozen=True)
class Move:
    """Put units into a pool, or count in a counter. when names the outcome that makes a counter count."""

    source: Pool | Counter
    key: str
    units: Amount
    when: str = ""


def penalties(moves: tuple[Move, ...]) -> tuple[Move, ...]:
    if any(not isinstance(move, Move) or move.when for move in moves):
        raise ValueError("otherwise can only add to a counter or a pool")
    return moves


@dataclass(frozen=True)
class Check:
    test: Test
    firm: bool
    failure: tuple[Move, ...] = ()

    def otherwise(self, *moves: Move) -> Check:
        """Add to a counter or a pool if this test is the one that fails. Only a decision can use it.

            yield require(strikes.count(user) <= 2).otherwise(blocked.add(user))

        The other changes of the request do not happen.
        """
        if not self.firm:
            raise ValueError("a test that waits never fails")
        return replace(self, failure=self.failure + penalties(moves))


def require(test: Test) -> Check:
    """Refuse the request if the test fails.

        yield require(strikes.count(user) <= 2)

    A decision publishes its otherwise result. A commit is refused for good. A hold is refused, and
    tried again when the numbers change. An observable or a model cannot use it.

    Yield it. The test compares live amounts with <=, >=, < or >, and Python cannot evaluate it, so
    do not use it in an if.
    """
    return Check(test, firm=True)


def wait_for(test: Test) -> Check:
    """Keep the request waiting until the test passes.

        yield wait_for(rates.live("EUR").cents <= 120)

    It works everywhere and never refuses, so it has no otherwise. A decision can give up with the
    deadline of its Proposal.
    """
    return Check(test, firm=False)


@dataclass(frozen=True)
class Take:
    pool: Pool
    key: str
    units: Amount
    estimate: bool = False
    failure: tuple[Move, ...] = ()

    def otherwise(self, *moves: Move) -> Take:
        """Add to a counter or a pool if this take is the one that does not fit. Only a decision that does
        not wait can use it.
        """
        return replace(self, failure=self.failure + penalties(moves))


@dataclass(frozen=True)
class Pool:
    """Something that can run out, from app.pool.

        take(key, units)    use some of it. The request needs that much to be left
        add(key, units)     put some back, or fill it
        left(key)           what is left, for a test
        used(key)           what is in use, for a test

    The key is text. Units are whole numbers.
    """

    name: str
    over: Source | None = None
    limit: str | int = 0
    price: str | None = None
    window_ms: int = 0
    reusable: bool = False
    sampled: bool = False

    def __post_init__(self):
        if self.over is None and (isinstance(self.limit, str) or self.price):
            raise ValueError("a limit or price field needs a view")

    def _units(self, units: Amount | int) -> Amount:
        size = amount(units)
        if not size.terms and size.constant < 0:
            raise ValueError("take or add a positive number of units")
        if self.price is not None and type(units) is not int:
            raise ValueError("a priced pool counts whole units")
        return size

    def used(self, key: str) -> Amount:
        """What requests have taken from this key, less what they added. For use in require or wait_for.

        It does not count what this request takes.
        """
        return Amount.of("used", self, key)

    def left(self, key: str) -> Amount:
        """What this key still has. For use in require or wait_for.

        take already tests that its units fit. Use left to keep a reserve, as in
        require(stock.left(sku) >= 10). It does not count what this request takes.
        """
        return Amount.of("left", self, key)

    def take(self, key: str, units: Amount | int, *, estimate: bool = False) -> Take:
        """Use this many units of a key. Yield it from rules.

            yield stock.take(cart.sku, cart.units)

        If they do not fit, a provider call waits. A decision or an allocation is refused, or waits if it
        has wait=True. units can be a Live field.

        Args:
            estimate: For a provider call that reports its usage with Measured. This many units are held
                until then. Without a report the whole estimate counts.
        """
        return Take(self, text(key), self._units(units), estimate)

    def add(self, key: str, units: Amount | int) -> Move:
        """Put units into a key. Yield it from the rules of a decision or a provider call.

            yield stock.take(move.source, move.units)
            yield stock.add(move.destination, move.units)

        A pool with a window gets its units back on its own and refuses this. So does an allocation,
        which gives back what it took when it ends.
        """
        if self.window_ms:
            raise ValueError("a pool with a window gets its units back when the window ends")
        return Move(self, text(key), self._units(units))


@dataclass(frozen=True)
class Counter:
    """Something to count, from app.counter.

        add(key)      count one more
        count(key)    the count, for a test

    The key is text and need not exist before.
    """

    name: str
    window_ms: int = 0

    def count(self, key: str) -> Amount:
        """The count of this key before this request adds anything. For use in require or wait_for."""
        return Amount.of("count", self, key)

    def add(self, key: str, n: int = 1, *, when: str | None = None) -> Move:
        """Count this request. Yield it from rules.

            yield failures.add("carrier", when="failed")

        Args:
            n: How many to add.
            when: Count only if the request ends this way. A provider call ends as done or failed. A
                decision with a review ends as one of the review's labels. Without it the request counts
                as soon as it goes ahead.
        """
        if when in RESERVED:
            raise ValueError("when names an outcome such as failed")
        return Move(self, text(key), amount(n), when or "")


type Rule = Check | Take | Move


def sources(rules: Iterable[Rule]) -> Iterable[Pool | Counter | Source]:
    """Every pool, counter and view that the rules read or change."""
    for rule in rules:
        match rule:
            case Check(test=test, failure=failure):
                yield from test.excess.sources.values()
                yield from sources(failure)
            case Take(pool=pool, units=units, failure=failure):
                yield pool
                yield from units.sources.values()
                yield from sources(failure)
            case Move(source=source, units=units):
                yield source
                yield from units.sources.values()


# What a worker sends.


def logical(rules: Iterable[Rule]) -> pb.Rules:
    """The rules by name. The runtime looks up what the names stand for."""
    return pb.Rules(rules=[_rule(rule) for rule in rules])


def _rule(rule: Rule) -> pb.Rule:
    match rule:
        case Check(test=test, firm=firm, failure=failure):
            on_failure = pb.Check.REFUSE if firm else pb.Check.WAIT
            otherwise = [_add(move) for move in failure]
            return pb.Rule(check=pb.Check(amount=_amount(test.excess), on_failure=on_failure, otherwise=otherwise))
        case Take(pool=pool, key=key, units=units, estimate=estimate, failure=failure):
            otherwise = [_add(move) for move in failure]
            take = pb.Take(pool=pool.name, key=key, units=_amount(units), estimate=estimate, otherwise=otherwise)
            return pb.Rule(take=take)
        case Move():
            return pb.Rule(add=_add(rule))
        case _:
            raise TypeError("yield require(...), wait_for(...), or a pool or counter change")


def _add(move: Move) -> pb.Add:
    add = pb.Add(key=move.key, units=_amount(move.units), when=move.when)
    if isinstance(move.source, Pool):
        add.pool = move.source.name
    else:
        add.counter = move.source.name
    return add


def _amount(of: Amount) -> pb.Amount:
    numbers = (of.constant, *of.terms.values())
    if any(abs(n) > MAX_NUMBER for n in numbers):
        raise ValueError("a number in a rule is at most 10**15")
    found = pb.Amount(constant=of.constant)
    for value, times in of.terms.items():
        name = of.sources[value.of].name
        term = found.terms.add(times=times)
        if value.kind == "live":
            term.live.CopyFrom(pb.LiveField(view=name, key=value.key, field=value.field))
        else:
            getattr(term, value.kind).CopyFrom(pb.Balance(name=name, key=value.key))
    return found
