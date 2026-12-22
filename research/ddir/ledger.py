"""Compile Python admission policies to the rows ledger.ddp reads."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass

from mz_workflows.runtime.codec import Change, Update
from mz_workflows.runtime.programs import source

from .probes import ROOT

LEDGER = source("types") + "\n".join((ROOT / f"{name}.ddp").read_text() for name in ("decide", "ledger"))
INPUTS = ("asks", "fact_terms", "account_terms", "posts", "facts", "settled")

# The unit fact makes a constant one more term in the sum.
UNIT = ""
USAGE = "@usage"
EXPIRED = "expired"


@dataclass(frozen=True, eq=False)
class Amount:
    """A sum of whole-number multiples of facts and balances.

    A policy builds the sum without seeing a value. The engine supplies the values at the cut
    where it decides, so a policy cannot branch on them.
    """

    facts: dict[str, int]
    accounts: dict[str, int]

    def __add__(self, other: Amount | int) -> Amount:
        other = amount(other)
        return Amount(merge(self.facts, other.facts), merge(self.accounts, other.accounts))

    def __mul__(self, n: int) -> Amount:
        if type(n) is not int:
            raise TypeError("multiply an amount by a whole number. Publish other products as a fact")
        return Amount({k: v * n for k, v in self.facts.items()}, {k: v * n for k, v in self.accounts.items()})

    def __sub__(self, other: Amount | int) -> Amount:
        return self + amount(other) * -1

    def __rsub__(self, other: int) -> Amount:
        return amount(other) - self

    def __le__(self, other: Amount | int) -> Condition:
        return Condition(self - other)

    def __ge__(self, other: Amount | int) -> Condition:
        return Condition(other - self)

    def __lt__(self, other: Amount | int) -> Condition:
        return Condition(self - other + 1)

    def __gt__(self, other: Amount | int) -> Condition:
        return Condition(other - self + 1)

    def __eq__(self, other):
        raise TypeError("compare amounts with <= or >=")

    def __bool__(self):
        raise TypeError("a policy cannot branch on a live amount")

    __radd__, __rmul__ = __add__, __mul__


@dataclass(frozen=True)
class Condition:
    """The amount must be at most zero. A firm condition refuses the request instead of waiting."""

    excess: Amount
    firm: bool = True

    def or_wait(self) -> Condition:
        return Condition(self.excess, firm=False)

    def __bool__(self):
        raise TypeError("yield a condition. The engine tests it when it decides")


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


def fact(source: str, key: str) -> Amount:
    """One number from an indexed view, read at the cut that decides."""
    return Amount({f"{source}/{key}": 1}, {})


@dataclass(frozen=True)
class Post:
    account: str
    units: Amount
    event: str = "grant"
    lasts: int = 0
    live: bool = False
    metered: bool = False
    temporary: bool = False

    def rows(self):
        if self.units.accounts:
            raise ValueError("a posting cannot depend on a balance")
        for rate, n in self.units.facts.items():
            yield self.event, self.account, n, rate, int(self.live), self.lasts


@dataclass(frozen=True)
class Draw:
    """Charge an account and test its limit. Draws on one account are tested together."""

    account: Account
    key: str
    units: Amount
    wait: bool = False


@dataclass(frozen=True)
class Account:
    """A family of balances. Limits may be constants, facts or other balances.

    A charge lasts for the window, or forever if it is zero. A metered account charges the
    usage that a settlement reports in place of the amount the request reserved. A temporary
    account counts only outstanding requests, so every outcome gives the charge back.
    """

    name: str
    limit: Callable[[str], Amount | int] | None = None
    price: Callable[[str], Amount] | None = None
    window: int = 0
    metered: bool = False
    temporary: bool = False

    def id(self, key: str) -> str:
        return f"{self.name}/{key}"

    def __getitem__(self, key: str) -> Amount:
        """The balance before this request moves anything."""
        return Amount({}, {self.id(key): 1})

    def value(self, key: str, units: Amount | int) -> Amount:
        if self.price is None:
            return amount(units)
        if type(units) is not int:
            raise ValueError("a priced account counts whole units")
        return self.price(key) * units

    def draw(self, key: str, units: Amount | int, *, wait: bool = False) -> Draw:
        return Draw(self, key, self.value(key, units), wait)

    def post(self, key: str, units: Amount | int, *, on: str = "grant", lasts: int = 0) -> Post:
        return Post(self.id(key), self.value(key, units), on, lasts, self.price is not None)

    def credit(self, key: str, units: Amount | int) -> Post:
        return Post(self.id(key), self.value(key, units) * -1, live=self.price is not None)


type Term = Condition | Draw | Post


def compile(
    name: str,
    policy: Iterable[Term],
    *,
    patience: int = 0,
    until: int = 0,
    on: str | tuple[str, ...] = (),
    timeout: int | None = None,
    reserve_after: int | None = 0,
) -> list[Change]:
    """Turn one policy result into rows.

    A request goes behind anything that arrives within its patience and is less patient.
    Once it has waited for reserve_after it holds its place, so requests behind it cannot
    take the room it needs. None never reserves, so others may pass it indefinitely.

    By default the charges land with the grant. Otherwise the grant holds them until one of
    the outcomes named by on. Any other outcome drops them. A held draw stays at today's price
    and a held credit gives nobody room.

    A hold lasts until it is settled. With a timeout the engine settles it as expired that
    long after the grant. That drops the charges unless on includes "expired", which suits a
    call that may have run. A metered charge then keeps its estimate.
    """
    outcomes = (on,) if isinstance(on, str) else on
    if timeout is not None and timeout < 1:
        raise ValueError("a timeout must be positive")
    posts, conditions = [], []
    draws: dict[tuple[str, bool], tuple[Draw, Amount]] = {}
    for term in policy:
        match term:
            case Condition():
                conditions.append(term)
            case Post():
                posts.append(term)
            case Draw(account, key, units, wait):
                k = account.id(key), wait
                draws[k] = term, units + draws[k][1] if k in draws else units
                live = account.price is not None
                if account.temporary and not outcomes:
                    raise ValueError("a temporary charge needs an outcome to end it")
                posts.append(
                    Post(account.id(key), units, "grant", account.window, live, account.metered, account.temporary)
                )
            case _:
                raise TypeError("a policy yields conditions, draws and postings")
    for (_, wait), (draw, units) in draws.items():
        if draw.account.limit is None:
            raise ValueError("a draw needs an account with a limit")
        test = draw.account[draw.key] + units <= draw.account.limit(draw.key)
        conditions.append(test.or_wait() if wait else test)

    if timeout is not None and not outcomes and all(post.event != "held" for post in posts):
        raise ValueError("only a hold can have a timeout")
    reserve = -1 if reserve_after is None else reserve_after
    rows: list[Change] = [("asks", Update(name, (patience, until, reserve, timeout or 0)))]
    for c, condition in enumerate(conditions):
        for channel, terms in (("fact_terms", condition.excess.facts), ("account_terms", condition.excess.accounts)):
            rows.extend((channel, Update(name, (c, int(condition.firm), k, n))) for k, n in terms.items())
    usage = set()
    for post in posts:
        for event, account, n, rate, live, lasts in post.rows():
            if event != "grant" or not outcomes:
                rows.append(("posts", Update(name, (event, account, n, rate, live, lasts))))
                continue
            rows.append(("posts", Update(name, ("held", account, n, rate, 0, 0))))
            if post.temporary:
                continue
            if post.metered:
                # One report covers every reservation this request made on the account.
                if account not in usage:
                    usage.add(account)
                    rows.extend(
                        ("posts", Update(name, (outcome, account, 1, USAGE, 0, lasts)))
                        for outcome in outcomes
                        if outcome != EXPIRED
                    )
                # Nothing reports usage for a hold that timed out. Bill what it reserved.
                if EXPIRED in outcomes:
                    rows.append(("posts", Update(name, (EXPIRED, account, n, rate, live, lasts))))
                continue
            rows.extend(("posts", Update(name, (outcome, account, n, rate, live, lasts))) for outcome in outcomes)
    return rows
