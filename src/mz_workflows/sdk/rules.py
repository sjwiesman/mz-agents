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

from collections import Counter as Bag, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from typing import NamedTuple, Protocol

# The unit fact makes a constant one more term in the sum.
UNIT = ""
# The usage a settlement reports. A posting at this rate carries the estimate.
USAGE = "@usage"
EXPIRED = "expired"
BUILT_IN = ("held", "grant", "refuse")
# A fact term of an amount that must not be negative. The engine does nothing until it is not.
SIZE = "size"
CALL = ("done", "failed")
# No number in a rule is larger. The engine multiplies and adds in 64 bits.
MOST = 10**15
# How many times one condition can count the same balance.
MOST_COUNTED = 1_000
# Releasing a hold must work even if the pool it came from is used up. The release
# therefore tests a balance of its own with the same limit.
RELEASE = "release:"


# Numbers the engine fills in.


@dataclass(frozen=True, eq=False)
class Amount:
    """A sum of whole-number multiples of facts and balances.

    sources says whose they are, once for each fact and account. Another app can have a pool
    or a view of the same name, so the key also identifies the object.
    """

    facts: dict[str, int]
    accounts: dict[str, int]
    sources: dict[tuple[str, int], tuple[Pool | Counter | Source, str]] = field(default_factory=dict)

    def __add__(self, other: Amount | int) -> Amount:
        other = amount(other)
        return Amount(
            merge(self.facts, other.facts), merge(self.accounts, other.accounts), self.sources | other.sources
        )

    def __mul__(self, n: int) -> Amount:
        if type(n) is not int:
            raise TypeError("multiply a live amount by a whole number. Compute other products in the view")
        facts, accounts = ({k: v * n for k, v in part.items()} for part in (self.facts, self.accounts))
        return Amount(facts, accounts, self.sources)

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
    total = dict(a)
    for k, v in b.items():
        if n := total.pop(k, 0) + v:
            total[k] = n
    return total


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


def balance(source: Pool | Counter, key: str) -> Amount:
    name = account(source.name, key)
    return Amount({}, {name: 1}, {(name, id(source)): (source, key)})


class Source(Protocol):
    """A view whose fields the engine can read when it decides."""

    @property
    def name(self) -> str: ...

    def live(self, key: str) -> Row: ...


def fact(view: str, field: str, key: str) -> str:
    return f"{view}.{field}/{key}"


def sample(pool: str, key: str) -> str:
    """The newest count of a pool whose limit a provider reports."""
    return f"@{pool}/{key}"


class Row:
    """One row of a view at the moment of the decision. Each attribute is a declared live field."""

    def __init__(self, view: Source, key: str, fields: Iterable[str] | None = None):
        if not isinstance(key, str) or not key:
            raise ValueError("expected a nonempty key")
        self._view, self._key, self._fields = view, key, fields

    def __getattr__(self, field: str) -> Amount:
        if field.startswith("_"):
            raise AttributeError(field)
        if self._fields is not None and field not in self._fields:
            raise ValueError(f"annotate {field} as Live in the model of {self._view.name}")
        name = fact(self._view.name, field, self._key)
        return Amount({name: 1}, {}, {(name, id(self._view)): (self._view, self._key)})


# Rules a policy can yield.


@dataclass(frozen=True)
class Move:
    """Change one balance. The engine counts what is used, so putting units in a pool is negative."""

    source: Pool | Counter
    account: str
    units: Amount
    event: str = "grant"
    lasts: int = 0
    live: bool = False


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

    def id(self, key: str) -> str:
        """The engine's name for the balance of a key."""
        return account(self.name, key)

    def field(self, name: str, key: str) -> Amount:
        """A Live field of the view behind this pool. The engine uses this."""
        assert self.over is not None
        return getattr(self.over.live(key), name)

    def value(self, key: str, units: Amount | int) -> Amount:
        """What a number of units counts against the limit, at the current price. The engine uses this."""
        size = amount(units)
        if set(size.facts) == {UNIT} and size.facts[UNIT] < 0:
            raise ValueError("take or add a positive number of units")
        if self.price is None:
            return size
        if type(units) is not int:
            raise ValueError("a priced pool counts whole units")
        return self.field(self.price, key) * units

    def used(self, key: str) -> Amount:
        """What requests have taken from this key, less what they added. For use in require or wait_for.

        It does not count what this request takes.
        """
        return balance(self, key)

    def left(self, key: str) -> Amount:
        """What this key still has. For use in require or wait_for.

        take already tests that its units fit. Use left to keep a reserve, as in
        require(stock.left(sku) >= 10). It does not count what this request takes.
        """
        if self.sampled:
            return Amount({sample(self.name, key): 1}, {}) - self.used(key)
        limit = self.field(self.limit, key) if isinstance(self.limit, str) else self.limit
        return limit - self.used(key)

    def take(self, key: str, units: Amount | int, *, estimate: bool = False) -> Take:
        """Use this many units of a key. Yield it from rules.

            yield stock.take(cart.sku, cart.units)

        If they do not fit, a provider call waits. A decision or an allocation is refused, or waits if it
        has wait=True. units can be a Live field.

        Args:
            estimate: For a provider call that reports its usage with Measured. This many units are held
                until then. Without a report the whole estimate counts.
        """
        return Take(self, key, self.value(key, units), estimate)

    def add(self, key: str, units: Amount | int) -> Move:
        """Put units into a key. Yield it from the rules of a decision or a provider call.

            yield stock.take(move.source, move.units)
            yield stock.add(move.destination, move.units)

        A pool with a window gets its units back on its own and refuses this. So does an allocation,
        which gives back what it took when it ends.
        """
        if self.window_ms:
            raise ValueError("a pool with a window gets its units back when the window ends")
        return Move(self, self.id(key), self.value(key, units) * -1, live=self.price is not None)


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
        return balance(self, key)

    def add(self, key: str, n: int = 1, *, when: str | None = None) -> Move:
        """Count this request. Yield it from rules.

            yield failures.add("carrier", when="failed")

        Args:
            n: How many to add.
            when: Count only if the request ends this way. A provider call ends as done or failed. A
                decision with a review ends as one of the review's labels. Without it the request counts
                as soon as it goes ahead.
        """
        if when in BUILT_IN:
            raise ValueError("when names an outcome such as failed")
        return Move(self, account(self.name, key), amount(n), when or "grant", self.window_ms)


type Rule = Check | Take | Move


def sources(rules: Iterable[Rule]) -> Iterable[Pool | Counter | Source]:
    """Every pool, counter and view that the rules read or change."""
    for rule in rules:
        match rule:
            case Check(test=test, failure=failure):
                yield from (source for source, _ in test.excess.sources.values())
                yield from sources(failure)
            case Take(pool=pool, units=units, failure=failure):
                yield pool
                yield from (source for source, _ in units.sources.values())
                yield from sources(failure)
            case Move(source=source, units=units):
                yield source
                yield from (view for view, _ in units.sources.values())


# What the engine stores.

FACT, ACCOUNT, POST, LIVE_POST, LOWER = range(5)
REFUSE = "refuse"


class Term(NamedTuple):
    """One flat row of a compiled policy. functions/rules.ddp explains the parts."""

    part: int
    condition: int
    name: str
    units: int
    event: str = ""
    rate: str = ""
    lasts: int = 0


class Compiled(NamedTuple):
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


class Terms:
    """Collect flat rows. Equal moves add up, because equal rows would collapse in the engine."""

    def __init__(self, prefix: str = ""):
        self.rows: Bag[Term] = Bag()
        self.sizes: set[tuple[frozenset[tuple[str, int]], str]] = set()
        self.prefix = prefix

    def test(self, condition: int, excess: Amount, *, firm: bool, taken: str = ""):
        event = REFUSE if firm else ""
        for name, n in excess.facts.items():
            self.rows[Term(FACT, condition, name, n, event, taken)] += 1
        for (name, _), (pool, key) in excess.sources.items():
            if isinstance(pool, Pool) and pool.price and name in excess.accounts:
                # The balance is worth nothing without a price, even while nobody uses the pool.
                self.size(pool.field(pool.price, key), taken)
        for name, n in excess.accounts.items():
            self.rows[Term(ACCOUNT, condition, self.prefix + name, n, event, taken)] += 1

    def take(self, condition: int, pool: Pool, key: str, group: list[Take], *, firm: bool, taken: str = ""):
        self.test(condition, sum((take.units for take in group), amount(0)) - pool.left(key), firm=firm, taken=taken)
        if not pool.price:
            # A smaller allocation is welcome at any price, but not at an unknown size.
            for take in group:
                self.size(take.units)

    def size(self, units: Amount, taken: str = ""):
        """Only the engine can tell whether a live amount is negative."""
        if set(units.facts) - {UNIT}:
            self.sizes.add((frozenset(units.facts.items()), taken))

    def move(self, move: Move, events: Iterable[str], condition: int = 0):
        adds = isinstance(move.source, Pool)
        if adds:
            self.size(move.units * -1)
        lowers = adds or move.units.facts.get(UNIT, 0) < 0
        self.post(
            move.account, move.units, events, lasts=move.lasts, live=move.live, condition=condition, lowers=lowers
        )

    def post(
        self,
        name: str,
        units: Amount,
        events: Iterable[str],
        *,
        lasts: int = 0,
        live: bool = False,
        condition: int = 0,
        lowers: bool = False,
    ):
        if units.accounts:
            raise ValueError("a move cannot depend on a balance")
        for event in events:
            for rate, n in units.facts.items():
                # A hold keeps the price it was granted at and lasts until the request ends.
                held = event == "held"
                part = LIVE_POST if live and not held else LOWER if lowers else POST
                self.rows[Term(part, condition, self.prefix + name, n, event, rate, 0 if held else lasts)] += 1

    def finish(self, defer_ms: int = 0, reserve_after_ms: int | None = 0) -> Compiled | None:
        free = max((term.condition for term in self.rows), default=0) + 1
        for condition, (units, taken) in enumerate(sorted((sorted(units), taken) for units, taken in self.sizes), free):
            for name, n in units:
                self.rows[Term(FACT, condition, name, n, SIZE, taken)] += 1
        rows = sorted(term._replace(units=term.units * n) for term, n in self.rows.items())
        if any(abs(term.units) > (MOST_COUNTED if term.part == ACCOUNT else MOST) for term in rows):
            raise ValueError("a number in a rule is at most 10**15, and a balance counts at most 1000 times")
        if not rows:
            return None
        return Compiled(defer_ms, -1 if reserve_after_ms is None else reserve_after_ms, tuple(rows))


def call_policy(
    rules: Iterable[Rule],
    *,
    defer_ms: int = 0,
    reserve_after_ms: int | None = 0,
    release: bool = False,
    firm: bool = True,
) -> Compiled | None:
    """Compile the rules of one provider call, or return nothing if there are none.

    A call waits while a pool is short. A failed require refuses it, unless firm is unset because
    the call only reads. It holds what it takes from the moment a worker starts it until the
    provider answers. An estimated take then becomes the usage the provider reports, and any
    other take stands.

    With release, keep only the takes that come back and charge them to the balances set aside
    for undoing a hold. A pool without a window would fill up for good and block every later
    release.
    """
    checks, takes, moves = grouped(rules)
    if any(check.failure for check in checks) or any(take.failure for group in takes.values() for take in group):
        raise ValueError("a provider call counts how it ended, so use when= in place of otherwise")
    if not firm and any(check.firm for check in checks):
        raise ValueError("a call that only reads waits. Use wait_for in place of require")
    if any(pool.sampled for pool, _ in takes):
        raise ValueError("only an allocation can take from a sampled pool")
    if release:
        checks, moves = [], []
        takes = {k: group for k, group in takes.items() if k[0].reusable or k[0].window_ms}
    terms = Terms(RELEASE if release else "")
    for i, check in enumerate(checks):
        terms.test(i, check.test.excess, firm=check.firm)
    estimates = set()
    for i, ((pool, key), group) in enumerate(takes.items(), len(checks)):
        terms.take(i, pool, key, group, firm=False)
        measured = [take for take in group if take.estimate]
        if pool.reusable:
            if measured:
                raise ValueError("a reusable pool gets its units back and needs no estimate")
            for take in group:
                terms.post(pool.id(key), take.units, ("held",))
            continue
        if len(measured) > 1:
            raise ValueError("a call makes at most one estimate for each pool")
        for take in group:
            if take.estimate:
                if set(take.units.facts) - {UNIT}:
                    raise ValueError("an estimate is a plain number of units")
                estimates.add(n := take.units.facts.get(UNIT, 0))
                terms.post(pool.id(key), take.units, ("held",))
                for event in CALL:
                    terms.rows[Term(POST, 0, terms.prefix + pool.id(key), n, event, USAGE, pool.window_ms)] += 1
            else:
                live = pool.price is not None
                terms.post(pool.id(key), take.units, ("held", *CALL), lasts=pool.window_ms, live=live)
    if len(estimates) > 1:
        raise ValueError("one provider reply reports one usage, so every estimate must be the same number")
    for move in moves:
        if move.event not in ("grant", *CALL):
            raise ValueError("a provider call ends as done or failed")
        terms.move(move, ("held", *CALL) if move.event == "grant" else (move.event,))
    return terms.finish(defer_ms, reserve_after_ms)


def decision_policy(
    rules: Iterable[Rule],
    *,
    accept: str = "",
    release: Iterable[str] = (),
    wait: bool = False,
    defer_ms: int = 0,
    reserve_after_ms: int | None = 0,
) -> Compiled | None:
    """Compile the rules of one final decision, or return nothing if there are none.

    A failed require refuses the decision and a failed wait_for makes it wait. A pool that is short
    does the first, or the second with wait. Without a review its moves land with the grant. With
    one it holds them until the vote. The accept label then makes them for good and any other label
    drops them. A counter can also name the label that adds to it.
    """
    checks, takes, moves = grouped(rules)
    if wait and any(take.failure for group in takes.values() for take in group):
        raise ValueError("a take that waits never fails, so it cannot have otherwise")
    if any(pool.sampled for pool, _ in takes):
        raise ValueError("only an allocation can take from a sampled pool")
    labels = {accept, *release} if accept else set()
    if labels & set(BUILT_IN):
        raise ValueError("a review label cannot be " + ", ".join(BUILT_IN))
    lands = ("held", accept) if accept else ("grant",)
    terms = Terms()
    for i, check in enumerate(checks):
        terms.test(i, check.test.excess, firm=check.firm)
    for i, ((pool, key), group) in enumerate(takes.items(), len(checks)):
        if any(take.estimate for take in group):
            raise ValueError("only a provider call reports the usage that replaces an estimate")
        if pool.reusable and not accept:
            raise ValueError("a reusable pool needs a review, so that the units come back when it ends")
        terms.take(i, pool, key, group, firm=not wait)
        for take in group:
            events = ("held",) if pool.reusable else lands
            terms.post(pool.id(key), take.units, events, lasts=pool.window_ms, live=pool.price is not None)
        checks.append(Check(Test(amount(0)), True, tuple(move for take in group for move in take.failure)))
    for i, check in enumerate(checks):
        for move in check.failure:
            terms.move(move, (REFUSE,), condition=i)
    for move in moves:
        if move.event != "grant" and move.event not in labels:
            raise ValueError(f"no review of this decision ends as {move.event}")
        terms.move(move, lands if move.event == "grant" else (move.event,))
    return terms.finish(defer_ms, reserve_after_ms)


def allocation_policy(
    rules: Iterable[Rule], *, wait: bool = False, defer_ms: int = 0, reserve_after_ms: int | None = 0
) -> Compiled:
    """Compile the rules of one allocation.

    An allocation keeps what it takes until the workflow changes or withdraws it, so nothing it
    uses can expire or be handed to others in the meantime. It is tried again whenever the
    numbers it reads change, so a refusal cannot carry a penalty.
    """
    checks, takes, moves = grouped(rules)
    if any(check.failure for check in checks) or any(take.failure for group in takes.values() for take in group):
        raise ValueError("an allocation is tried again after a refusal, so otherwise would repeat")
    terms = Terms()
    for i, check in enumerate(checks):
        terms.test(i, check.test.excess, firm=check.firm)
    for i, ((pool, key), group) in enumerate(takes.items(), len(checks)):
        if any(take.estimate for take in group):
            raise ValueError("only a provider call reports the usage that replaces an estimate")
        if pool.reusable or pool.window_ms:
            raise ValueError("an allocation keeps what it takes. Use a pool without a window or reusable")
        terms.take(i, pool, key, group, firm=not wait, taken=pool.id(key))
        for take in group:
            terms.post(pool.id(key), take.units, ("grant",), live=pool.price is not None)
    for move in moves:
        if move.event != "grant" or move.lasts:
            raise ValueError("an allocation counts for as long as it exists. Use a counter without a window or when")
        if isinstance(move.source, Pool) or any(n < 0 for n in move.units.facts.values()):
            raise ValueError("an allocation can be withdrawn, so it cannot add to a pool")
        terms.move(move, ("grant",))
    if compiled := terms.finish(defer_ms, reserve_after_ms):
        return compiled
    raise ValueError("empty allocation")
