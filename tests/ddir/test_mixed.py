"""Everything the ledger can do, mixed at random and compared with a plain model at every cut.

The model states the contract. It knows the rules a request yielded, not how they compile.
"""

from collections import Counter as Bag, defaultdict
from dataclasses import dataclass, field, replace
from datetime import timedelta
from random import Random
from typing import NamedTuple
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel

from mz_workflows import App, Live, require, wait_for
from mz_workflows_runtime.bridge import publish
from mz_workflows_runtime.codec import checked
from mz_workflows_runtime.identities import account_name
from mz_workflows_runtime.inputs import DECISION, Decision, Outcome

from .desk import drive, status

# How often each call ends each way. The two in the middle can also settle an unknown outcome.
ENDINGS = [Outcome.SUCCESS] * 3 + [Outcome.REFUSAL] * 2 + [Outcome.UNKNOWN]


class Item(BaseModel):
    sku: str
    units: Live
    price: Live
    size: Live


APP = App("mixed")
ITEMS = APP.view("items", "sku", Item)
POOLS = {
    # The name of this pool is also the name of a live field.
    "items.units": APP.pool("items.units", limit=14),
    "rooms": APP.pool("rooms", over=ITEMS, limit="units"),
    "cash": APP.pool("cash", limit=40, over=ITEMS, price="price"),
}
# Only calls use this one, because the reply can replace an estimate.
WINDOW = APP.pool("win", limit=12, window=timedelta(milliseconds=4))
STRIKES, LOAD = APP.counter("strikes", window=timedelta(milliseconds=4)), APP.counter("load")
COUNTERS = {"strikes": STRIKES, "load": LOAD}
SKUS = "gh"


class Size(NamedTuple):
    """A number of units, with a live part if factor is not zero."""

    base: int
    factor: int = 0
    sku: str = ""


class Take(NamedTuple):
    pool: str
    key: str
    size: Size
    estimate: bool = False


class Add(NamedTuple):
    pool: str
    key: str
    size: Size


class Count(NamedTuple):
    """Add to a counter. A review or a call can name the outcome that does it."""

    counter: str
    key: str
    n: int
    when: str = ""


class Test(NamedTuple):
    """factor * number <= bound, for a balance or a live field."""

    __test__ = False
    firm: bool
    kind: str
    name: str
    key: str
    factor: int
    bound: int
    penalty: Count | None = None


def fact(name, key):
    return f"items.{name}/{key}"


def rules(spec, *, reusable=False):
    """The same rules in the language of the SDK."""

    def units(size):
        return size.base + ITEMS.live(size.sku).size * size.factor if size.factor else size.base

    for rule in spec:
        match rule:
            case Take(pool="win"):
                yield WINDOW.take(rule.key, rule.size.base, estimate=rule.estimate)
            case Take():
                pool = POOLS[rule.pool]
                yield (replace(pool, reusable=True) if reusable else pool).take(rule.key, units(rule.size))
            case Add():
                yield POOLS[rule.pool].add(rule.key, units(rule.size))
            case Count():
                yield COUNTERS[rule.counter].add(rule.key, rule.n, when=rule.when or None)
            case Test():
                if rule.kind == "field":
                    number = getattr(ITEMS.live(rule.key), rule.name)
                elif rule.kind == "pool":
                    number = POOLS[rule.name].used(rule.key)
                else:
                    number = COUNTERS[rule.name].count(rule.key)
                test = number * rule.factor <= rule.bound
                check = require(test) if rule.firm else wait_for(test)
                if rule.penalty:
                    check = check.otherwise(COUNTERS[rule.penalty.counter].add(rule.penalty.key, rule.penalty.n))
                yield check


@dataclass(eq=False)
class Request:
    name: str
    kind: str  # sale, group or call
    spec: tuple
    wait: bool = False
    defer: int = 0
    reserve: int | None = 0
    deadline: int | None = None
    keys: tuple = ()
    absent: tuple = ()
    review: bool = False
    resource: str = ""
    commit: bool = False
    version: int = 1
    arrived: int = 0
    # The version of a hold that was refused. The refusal keeps the arrival, even of a newer version.
    refusal: int = 0
    open: bool = True

    @property
    def refused(self):
        """A refused hold is tested again without being listed or refused again."""
        return self.refusal == self.version

    @property
    def order(self):
        rank = {"sale": 0, "group": 1, "call": 2}[self.kind]
        return self.arrived + self.defer, rank, self.resource, self.name


class Leg(NamedTuple):
    account: str
    rate: str
    units: int


@dataclass
class Condition:
    """The sum of factor * number must be at most zero."""

    firm: bool
    constant: int
    accounts: dict = field(default_factory=dict)
    facts: dict = field(default_factory=dict)
    penalty: Count | None = None


@dataclass
class Reading:
    """What a request asks at today's numbers."""

    conditions: list[Condition]
    legs: list[Leg]
    missing: set[str]
    negative: set[str]


class Model:
    def __init__(self, workers):
        self.workers = workers
        self.granted: list[str] = []
        self.caller: dict[str, str] = {}  # the call that has a resource, or had it and succeeded
        self.doubts: dict[str, tuple[Request, int]] = {}  # calls that may have happened, and when they ended
        self.sized: dict[str, list] = {}  # what each rule of a cleared call comes to
        self.facts: dict[str, int] = {}
        self.booked: Bag = Bag()  # (account, rate) -> units
        self.timed: list = []  # (account, units, end)
        self.held: dict[str, list[Leg]] = {}  # reviews and running calls, at the price of the grant
        self.later: dict[str, Request] = {}
        self.kept: dict[str, list[Leg]] = {}
        self.requests: dict[str, Request] = {}
        self.decided: dict[tuple, tuple[str, str]] = {}
        self.holder: dict[str, tuple[Request, tuple, list[Leg]] | None] = {}  # resource -> its live hold
        self.closed: set[str] = set()
        self.seen = Bag()
        self.cleared: dict[str, list[Leg]] = {}  # what a call takes if a worker starts it

    # Numbers.

    def worth(self, account, permanent=False):
        total = 0
        for (a, rate), n in self.booked.items():
            if a == account and n:
                price = self.facts.get(rate) if rate else 1
                total += n * price if price is not None and price >= 0 else 0
        return total + (0 if permanent else sum(n for a, n, _ in self.timed if a == account))

    def read(self, request) -> Reading:
        out = Reading([], [], set(), set())
        prior = self.prior(request)

        def size(value: Size) -> int:
            if not value.factor:
                return value.base
            number = self.facts.get(name := fact("size", value.sku))
            if number is None:
                out.missing.add(name)
                return value.base
            if (total := value.base + value.factor * number) < 0:
                out.negative.add(name)
            return total

        def valued(pool, key):
            """A balance in a pool with a price means nothing without a valid one."""
            if pool != "cash":
                return ""
            price = self.facts.get(name := fact("price", key))
            if price is None:
                out.missing.add(name)
            elif price < 0:
                out.negative.add(name)
            return name

        taken: dict = defaultdict(int)
        for rule in request.spec:
            if isinstance(rule, Take):
                taken[rule.pool, rule.key] += size(rule.size)
        before = {(leg.account, leg.rate): leg.units for leg in prior}
        for (pool, key), units in taken.items():
            account, rate = f"{pool}/{key}", fact("price", key) if pool == "cash" else ""
            change = units - before.pop((account, rate), 0)
            out.legs.append(Leg(account, rate, change if request.kind == "group" else units))
            if request.kind == "group" and change <= 0:
                continue
            valued(pool, key)
            price = self.facts.get(rate, 0) if rate else 1
            wanted = units * price
            if pool == "rooms":
                limit = self.facts.get(name := fact("units", key))
                if limit is None:
                    out.missing.add(name)
            else:
                limit = {"cash": 40, "win": 12}.get(pool, 14)
            back = (units - change) * price if request.kind == "group" else 0
            firm = not request.wait and request.kind != "call"
            out.conditions.append(Condition(firm, wanted - back - (limit or 0), {account: 1}))
        out.legs += [Leg(a, rate, -n) for (a, rate), n in before.items() if not a.startswith("load")]
        counted = Bag()
        for rule in request.spec:
            match rule:
                case Add():
                    n = size(rule.size)
                    out.legs.append(Leg(f"{rule.pool}/{rule.key}", valued(rule.pool, rule.key), -n))
                case Count(when=""):
                    # A reduction gives nobody room before the request settles, so it does not
                    # cancel what the same request adds.
                    counted[f"{rule.counter}/{rule.key}", rule.n < 0] += rule.n
                case Test():
                    condition = Condition(rule.firm, -rule.bound, penalty=rule.penalty)
                    if rule.kind == "field":
                        name = fact(rule.name, rule.key)
                        condition.facts[name] = rule.factor
                        if name not in self.facts:
                            out.missing.add(name)
                        condition.constant += rule.factor * self.facts.get(name, 0)
                    else:
                        account = f"{rule.name}/{rule.key}"
                        condition.accounts[account] = rule.factor
                        if rule.kind == "pool":
                            valued(rule.name, rule.key)
                        for leg in prior:
                            if leg.account == account:
                                price = self.facts.get(leg.rate, 0) if leg.rate else 1
                                condition.constant -= rule.factor * leg.units * price
                    out.conditions.append(condition)
        for leg in prior:
            if leg.account.startswith("load"):
                counted[leg.account, False] -= leg.units
        out.legs += [Leg(a, "", n) for (a, _), n in counted.items() if n]
        return out

    def prior(self, request):
        held = self.holder.get(request.resource) if request.kind == "group" else None
        return held[2] if held and held[0].name == request.name else []

    def amount(self, leg):
        return leg.units * (self.facts.get(leg.rate, 0) if leg.rate else 1)

    # One cut.

    def offered(self, request):
        """An owner asks for a resource that nobody holds, or for a change to what it holds."""
        if request.kind == "sale":
            return request.open
        if request.kind == "call":
            return request.resource not in self.caller
        held = self.holder.get(request.resource)
        if request.resource in self.closed:
            return False
        return held is None or (held[0].name == request.name and held[1] != (request.version,))

    def open_cut(self, now, votes, settled, withdrawn, found):
        """Finish what already had permission."""
        for name, label in votes.items():
            request, legs = self.later.pop(name), self.kept.pop(name)
            del self.held[name]
            for key in request.keys:
                self.decided[key] = label, "resolved"
            for leg in legs if label == "yes" else ():
                self.post(leg, now)
            self.count(request, label, now)
        for name, (ended, usage) in settled.items():
            del self.held[name]
            request = self.later.pop(name)
            if ended is Outcome.UNKNOWN:
                self.doubts[name] = request, now
            if ended is Outcome.REFUSAL:
                del self.caller[request.resource]
            for rule, units in self.sized[name]:
                match rule:
                    case Take(pool="win"):
                        self.post(
                            Leg(f"win/{rule.key}", "", usage if rule.estimate and usage is not None else units), now
                        )
                    case Add():
                        rate = fact("price", rule.key) if rule.pool == "cash" else ""
                        self.post(Leg(f"{rule.pool}/{rule.key}", rate, -units), now)
            # What a call counts stands however it ends. What it took from a reusable pool comes back.
            self.count(request, "", now)
            self.count(request, "failed" if ended is Outcome.REFUSAL else "done", now)
        for name, happened in found.items():
            # An unknown outcome counted as done. A failure is counted from the time the call ended.
            request, ended = self.doubts.pop(name)
            if happened is Outcome.REFUSAL:
                self.seen["corrected"] += 1
                del self.caller[request.resource]
                self.count(request, "failed", ended)
                self.count(request, "done", ended, -1)
        self.timed = [row for row in self.timed if row[2] > now]
        self.given = Bag()
        for name in withdrawn:
            request = self.requests.pop(name)
            held = self.holder.get(request.resource) if request.kind == "group" else None
            if held and held[0].name == name:
                for leg in held[2]:
                    self.given[leg.account] -= self.amount(leg)
                    self.booked[leg.account, leg.rate] -= leg.units
                self.holder[request.resource] = None
                self.leaving.add(request.resource)

    def post(self, leg, now):
        if leg.account.startswith(("strikes", "win")):
            self.timed.append((leg.account, leg.units, now + 4))
        else:
            self.booked[leg.account, leg.rate] += leg.units

    def count(self, request, event, now, sign=1):
        for rule in request.spec:
            if isinstance(rule, Count) and rule.when == event:
                self.post(Leg(f"{rule.counter}/{rule.key}", "", rule.n * sign), now)

    def step(self, now, *, votes, settled, withdrawn, found):
        self.leaving: set[str] = set()
        self.open_cut(now, votes, settled, withdrawn, found)
        self.waiting, self.refused, self.granted, self.rerun = {}, [], [], set()
        self.unlisted = {r.name for r in self.requests.values() if r.refused}
        line = []
        calls = [r for r in self.requests.values() if r.kind == "call" and self.offered(r)]
        # A call without rules goes first, and its rivals are not tested.
        free = {r.resource: r.name for r in sorted(calls, key=lambda r: r.name, reverse=True) if not r.spec}
        for request in list(self.requests.values()):
            if request.resource in self.leaving:
                request.arrived = request.arrived if request.refusal else 0
                continue
            if not self.offered(request):
                if request.kind != "sale" and not request.refusal:
                    request.arrived = 0
                continue
            if request.kind == "call" and free.get(request.resource, request.name) != request.name:
                request.arrived = 0
                continue
            request.arrived = request.arrived or now
            taken = any(key in self.decided for key in request.keys)
            if taken or any(self.decided.get(key, ("", "pending"))[1] != "pending" for key in request.absent):
                self.drop(request, rerun=not taken)
                continue
            line.append(request)
        high: Bag = Bag()
        low: Bag = Bag()
        doubt_high: Bag = Bag()
        doubt_low: Bag = Bag()
        for legs in self.held.values():
            for leg in legs:
                (high if leg.units > 0 else low)[leg.account] += leg.units
        opening = {a for a, _ in self.booked} | {a for a, _, _ in self.timed}
        for account in opening:
            high[account] += self.worth(account)
            low[account] += self.worth(account)
        lasting = {account: self.worth(account, permanent=True) for account in opening}
        places: dict[str, list[Leg]] = {}
        waiters: list[Request] = []
        bound: set = set()
        won: set[str] = set()

        def move(legs, sides):
            for leg in legs:
                n = self.amount(leg)
                if sides == "both" or n > 0:
                    high[leg.account] += n
                if sides == "both" or n < 0:
                    low[leg.account] += n

        def overtake(keys=(), resource=""):
            """Whoever waits for what was just taken leaves the line. Its place goes with it."""
            for other in list(waiters):
                if {*other.keys, *other.absent} & set(keys) or (resource and other.resource == resource):
                    waiters.remove(other)
                    del self.waiting[other.name]
                    self.seen["overtaken"] += 1
                    if other.name in places:
                        self.seen["place given up"] += 1
                        for leg in places.pop(other.name):
                            n = self.amount(leg)
                            (high if n > 0 else low)[leg.account] -= n
                    if other.kind == "sale":
                        self.drop(other, rerun=not set(other.keys) & set(keys))

        lost = []
        for request in sorted(line, key=lambda r: r.order):
            late = request.deadline is not None and now >= request.deadline
            reading = Reading([Condition(True, 1)], [], set(), set()) if late else self.read(request)
            if reading.missing or reading.negative:
                # A negative amount means nothing until every amount of the request is known.
                names = {("missing", n) for n in reading.missing}
                if not self.unsized(request, reading):
                    names |= {("field", n) for n in reading.negative}
                self.waiting[request.name] = names
                self.seen["unknown"] += 1
                continue
            if request.resource in won or {*request.keys, *request.absent} & bound:
                self.seen["late"] += 1
                if request.kind == "sale":
                    self.drop(request, rerun=not set(request.keys) & bound)
                continue
            failing, sure, rests = [], [], True
            for condition in reading.conditions:
                total, unsure, last = condition.constant, 0, condition.constant
                for account, n in condition.accounts.items():
                    total += n * (high if n > 0 else low)[account]
                    unsure += n * (doubt_high if n > 0 else doubt_low)[account]
                    last += n * lasting.get(account, 0)
                rests = rests and last <= 0
                if total > 0:
                    failing.append(condition)
                    if condition.firm and total > unsure:
                        sure.append(condition)
            if sure:
                self.refused.append(request.name)
                self.seen["refused call"] += request.kind == "call"
                if request.kind != "sale":
                    lost.append(request)
                    if request.commit and not request.refused:
                        overtake(resource=request.resource)
                    continue
                for condition in sure:
                    if condition.penalty:
                        leg = Leg(f"{condition.penalty.counter}/{condition.penalty.key}", "", condition.penalty.n)
                        self.post(leg, now)
                        move([leg], "both")
                self.bind(request, "no", "direct")
                overtake(request.keys)
                bound |= set(request.keys)
                continue
            if failing:
                doubtful = any(condition.firm for condition in failing)
                self.seen["doubtful"] += doubtful
                self.waiting[request.name] = {name for c in failing for name in self.why(c)}
                waiters.append(request)
                due = request.reserve is not None and now >= request.arrived + request.reserve
                self.seen["cannot rest"] += not rests
                self.seen["not due"] += not due
                if due and rests and not doubtful:
                    self.seen["place"] += 1
                    places[request.name] = reading.legs
                    move(reading.legs, "one")
                continue
            self.granted.append(request.name)
            if request.kind == "call":
                move(reading.legs, "one")
                if request.reserve is None or now < request.arrived + request.reserve:
                    for leg in reading.legs:
                        n = self.amount(leg)
                        (doubt_high if n > 0 else doubt_low)[leg.account] += n
                self.cleared[request.name] = reading.legs
                self.sized[request.name] = [
                    (
                        rule,
                        rule.size.base
                        + (rule.size.factor and rule.size.factor * self.facts[fact("size", rule.size.sku)]),
                    )
                    for rule in request.spec
                    if isinstance(rule, Take | Add)
                ]
                overtake(resource=request.resource)
                won.add(request.resource)
            elif request.kind == "sale":
                move(reading.legs, "one" if request.review else "both")
                self.bind(request, "yes", "pending" if request.review else "direct")
                if request.review:
                    self.held[request.name] = [Leg(leg.account, "", self.amount(leg)) for leg in reading.legs]
                    self.kept[request.name], self.later[request.name] = reading.legs, request
                else:
                    for leg in reading.legs:
                        self.post(leg, now)
                overtake(request.keys)
                bound |= set(request.keys)
            else:
                move(reading.legs, "both")
                for leg in reading.legs:
                    self.post(leg, now)
                overtake(resource=request.resource)
                won.add(request.resource)
                self.win(request, reading)
        self.losses = self.settle(lost, won)

    def unsized(self, request, reading):
        """Whether an amount of the request is missing, and not just a number that it tests."""
        amounts = {fact("size", r.size.sku) for r in request.spec if isinstance(r, (Take, Add)) and r.size.factor}
        amounts |= {fact("price", r.key) for r in request.spec if isinstance(r, (Take, Add)) and r.pool == "cash"}
        amounts |= {fact("price", r.key) for r in request.spec if isinstance(r, Test) and r.name == "cash"}
        return bool(amounts & reading.missing)

    def why(self, condition):
        if condition.accounts:
            return {("balance", account) for account in condition.accounts}
        return {("field", name) for name in condition.facts}

    def bind(self, request, value, status):
        request.open = False
        for key in request.keys:
            self.decided[key] = value, status
        del self.requests[request.name]

    def drop(self, request, rerun):
        """Start over. The test does not propose the same request again."""
        request.open = False
        self.requests.pop(request.name, None)
        if rerun:
            self.rerun.add(request.name)

    def win(self, request, reading):
        total: Bag = Bag()
        for leg in [*self.prior(request), *reading.legs]:
            total[leg.account, leg.rate] += leg.units
        legs = [Leg(a, rate, n) for (a, rate), n in total.items() if n]
        if request.commit:
            self.closed.add(request.resource)
        else:
            self.holder[request.resource] = request, (request.version,), legs
        for other in self.requests.values():
            if other.resource == request.resource:
                other.refusal, other.arrived = 0, 0

    def settle(self, lost, won):
        """A resource settles once in a cut. A refused commit goes first, because it closes the resource."""
        first: dict[str, Request] = {}
        for request in sorted(lost, key=lambda r: (not r.commit, r.name)):
            if request.resource not in won and not request.refused:
                first.setdefault(request.resource, request)
        for request in first.values():
            if request.commit:
                self.closed.add(request.resource)
            else:
                request.refusal = request.version
        return {(r.resource, r.name) for r in first.values()}

    def started(self, names):
        for name in names:
            request = self.requests.pop(name)
            self.caller[request.resource] = name
            self.held[name] = [Leg(leg.account, "", self.amount(leg)) for leg in self.cleared[name]]
            self.later[name] = request
        unstaffed = set(self.granted) & {n for n, r in self.requests.items() if r.kind == "call"}
        short = {self.requests[name].resource for name in unstaffed}
        for name, request in self.requests.items():
            if request.kind == "call" and request.resource in short:
                # Its rivals need the same worker.
                self.waiting.setdefault(name, {("worker", "")})
                self.seen["rival call"] += name not in unstaffed
        self.seen["unstaffed"] += len(unstaffed)
        return unstaffed

    def returns(self):
        """Tests that fail once a call that has permission but no worker puts units back."""
        found = []
        for name in self.granted:
            request = self.requests.get(name)
            for rule in request.spec if request and request.kind == "call" else ():
                if isinstance(rule, Add):
                    account = f"{rule.pool}/{rule.key}"
                    held = sum(
                        min(leg.units, 0) for legs in self.held.values() for leg in legs if leg.account == account
                    )
                    found.append(Test(True, "pool", rule.pool, rule.key, -1, -self.worth(account) - held))
        return found

    def used(self):
        total: Bag = Bag()
        for account in {a for a, _ in self.booked} | {a for a, _, _ in self.timed}:
            total[account] += self.worth(account)
        for legs in self.held.values():
            for leg in legs:
                total[leg.account] += max(leg.units, 0)
        return {account: n for account, n in total.items() if n}


def pick_size(random, most):
    if random.random() < 0.3:
        return Size(random.randint(-3, most - 3), random.choice([1, 1, 2]), random.choice(SKUS))
    return Size(random.randint(1, most))


def pick(random, kind, review=False, commit=False):
    """A few rules that this kind of request may yield. What nobody gives back is small."""
    if random.random() < 0.08:
        # Short of a pool and stopped by the field of the same name.
        key = random.choice(SKUS)
        return Take("items.units", key, Size(9)), Test(False, "field", "units", key, 1, 4)
    spec: list = []
    most = 9 if review or kind == "call" or (kind == "group" and not commit) else random.choice([4, 4, 9])
    for _ in range(random.choice([1, 1, 2, 3])):
        pool, key = random.choice(list(POOLS)), random.choice(SKUS)
        if pool == "cash" or (kind == "call" and random.random() < 0.8):
            size = Size(random.randint(1, most))
        else:
            size = pick_size(random, most)
        roll = random.random()
        firm = random.random() < 0.6
        penalty = Count("strikes", key, 1) if kind == "sale" and firm and random.random() < 0.6 else None
        if kind == "call" and random.random() < 0.15:
            estimate = not any(isinstance(rule, Take) and rule.estimate for rule in spec)
            spec.append(Take("win", key, Size(random.choice([2, 3, 5])), estimate and random.random() < 0.6))
        elif roll < 0.6:
            spec.append(Take(pool, key, size))
        elif roll < 0.75 and kind != "group":
            spec.append(Add(pool, key, size))
        elif roll < 0.8:
            when = (
                random.choice(["", "no"]) if review else random.choice(["", "done", "failed"]) if kind == "call" else ""
            )
            counter = "load" if kind == "group" else "strikes"
            spec.append(Count(counter, key, 1 if kind == "group" else random.choice([1, 1, 1, 2, -1]), when))
        elif roll < 0.87:
            spec.append(Test(firm, "field", random.choice(["units", "size", "price"]), key, 1, 4, penalty))
        elif roll < 0.94:
            spec.append(Test(firm, "counter", random.choice(["strikes", "load"]), key, 1, 1, penalty))
        else:
            factor = random.choice([1, 1, -1])
            spec.append(Test(firm, "pool", pool, key, factor, 9 if factor > 0 else 0, penalty))
    if kind == "group" and not any(isinstance(rule, Take | Count) for rule in spec):
        spec.append(Take(pool, key, Size(random.randint(1, 5))))
    return tuple(spec)


def pick_plain(random, kind, review=False, commit=False):
    """Requests for one pool that usually give their units back, so that waiting for a place is worth it."""
    lasts = commit or (kind == "sale" and not review)
    spec: list = [Take("items.units", key, Size(random.randint(1, 3 if lasts else 8))) for key in SKUS]
    return tuple(random.sample(spec, random.choice([1, 1, 1, 2])))


@pytest.mark.parametrize("seed", range(32))
def test_everything_at_once(seed):
    check_everything(seed, 60)


def check_everything(seed, cuts):
    random = Random(seed)
    workers = random.choice([1, 2, 40])
    # Odd seeds use steady numbers and fight for places. Even seeds use everything there is.
    plain = seed % 2 == 1
    choose, pace = (pick_plain, 2) if plain else (pick, 5)

    async def scenario(desk):
        model = Model(workers)
        running: dict[str, int] = {}
        kinds: dict[str, Request] = {}
        lost_workers = 0
        reviews: dict[str, int] = {}
        for t in range(1, cuts):
            for sku in SKUS if t == 1 or not plain else ():
                for name, values in ("units", (4, 8, 15)), ("price", (1, 1, 2, 3, 0, -1)), ("size", (0, 1, 2, 4, -2)):
                    # A number that is missing or negative comes back soon, so that the line keeps moving.
                    old = model.facts.get(fact(name, sku), -1)
                    if t == 1 or random.random() < (0.4 if old < 0 else 0.08):
                        value = random.choice([None, *values, *values]) if t > 1 and old >= 0 else values[1]
                        desk.live(ITEMS, sku, **{name: value})
                        model.facts.pop(fact(name, sku), None)
                        if value is not None:
                            model.facts[fact(name, sku)] = value
            votes = {
                n: random.choice(["yes", "no", "no"]) for n, at in reviews.items() if at < t and random.random() < 0.3
            }
            for name, label in votes.items():
                del reviews[name]
                desk.vote(name, label)
            settled = {
                n: (random.choice(ENDINGS), random.choice([None, 0, 1]))
                for n, at in running.items()
                if at < t - 1 and random.random() < 0.4
            }
            for name, (ended, usage) in settled.items():
                del running[name]
                metered = any(isinstance(rule, Take) and rule.estimate for rule in kinds[name].spec)
                desk.settle(kinds[name].resource, ended, usage=usage if metered else None)
            found = {n: random.choice(ENDINGS[2:4]) for n in model.doubts if random.random() < 0.3}
            for name, happened in found.items():
                desk.find(kinds[name].resource, happened)
            withdrawn = [
                n for n, r in model.requests.items() if r.kind != "sale" and random.random() < (0.2 if plain else 0.08)
            ]
            withdrawn = [n for n in withdrawn if model.requests[n].kind == "group" or t > model.requests[n].arrived]
            for name in withdrawn:
                desk.withdraw(name)
            for request in [r for r in model.requests.values() if r.kind == "group" and r.name not in withdrawn]:
                held = model.holder.get(request.resource)
                if held and held[0].name == request.name and random.random() < 0.15:
                    request.spec, request.version = choose(random, "group", commit=request.commit), request.version + 1
                    allocate(desk, request)
            for i in range(random.choice([0, 1, 2, 3, 4, 5] if plain else [0, 1, 1, 2, 3])):
                kind = random.choice(["sale", "sale", "group", "group", "call"])
                name = f"{t:02}{i}"
                wait = random.random() < 0.7
                review = kind == "sale" and random.random() < 0.5
                commit = kind == "group" and random.random() < 0.4
                request = Request(name, kind, choose(random, kind, review, commit), wait=wait)
                request.defer, request.reserve = random.choice([0, 1, 2, 3]), random.choice([0, 0, 0, 2, None])
                full = [key for key in SKUS if model.worth(f"items.units/{key}", permanent=True) > 5]
                if plain and full and kind == "sale" and not review:
                    # Restock, so that the pool does not fill up for good.
                    request.spec = tuple(Add("items.units", key, Size(5)) for key in full)
                if returns := model.returns() if kind == "sale" and random.random() < 0.3 else []:
                    # It needs every unit in use, and a call without a worker would put some back.
                    request.spec = (random.choice(returns),)
                line: dict = {"defer_ms": request.defer, "reserve_after_ms": request.reserve}
                if kind == "sale":
                    request.deadline = random.choice([None, None, t + 5])
                    page = ()
                    if not review and random.random() < 0.4:
                        page = tuple(f"k{k}" for k in random.sample(range(t // 2, t // 2 + 3), 2))
                    request.keys = tuple(("review", k) for k in page) or (("book", name),)
                    request.review = review
                    others = [r.name for r in model.requests.values() if r.kind == "sale" and r.keys[0][0] != "review"]
                    absent = tuple(random.sample(others, 1)) if others and random.random() < 0.3 else ()
                    request.absent = tuple(("book", k) for k in absent)
                    line |= {"wait": wait, "deadline": request.deadline, "page": page, "absent": absent}
                    desk.decide(name, list(rules(request.spec)), review=("yes", "no") if review else (), **line)
                elif kind == "group":
                    request.resource, request.commit = f"r{random.randrange(t // pace, t // pace + 3):02}", commit
                    allocate(desk, request)
                else:
                    if random.random() < 0.15:
                        request.spec = ()
                    spec = request.spec
                    request.resource = f"c{random.randrange(t // 4, t // 4 + 4):02}" if random.random() < 0.5 else name
                    desk.ask(
                        name, lambda spec=spec: list(rules(spec, reusable=True)), resource=request.resource, **line
                    )
                model.requests[name] = request
                kinds[name] = request
            old = set(desk.running)
            line_before = list(model.requests.values())
            await desk.cut(t)
            model.step(t, votes=votes, settled=settled, withdrawn=withdrawn, found=found)
            try:
                await compare(desk, model, t, old, len(running) + lost_workers)
            except Exception as error:
                story = [f"{k}: {v}" for k, v in (await desk.why()).items()] + ["MODEL"]
                story += [f"{r.order} {r}" for r in sorted(line_before, key=lambda r: r.order)]
                story += [
                    f"{k}={getattr(model, k)}"
                    for k in (
                        "waiting",
                        "granted",
                        "refused",
                        "losses",
                        "rerun",
                        "facts",
                        "held",
                        "booked",
                        "timed",
                        "holder",
                        "closed",
                    )
                ]
                story += [f"ran {set(desk.running) - old} rerun {desk.rerun} withdrawn {withdrawn} votes {votes}"]
                error.add_note("\n".join(story))
                raise
            for name in {desk.callers[resource] for resource in set(desk.running) - old}:
                running[name] = t
                desk.operations[kinds[name].resource] = f"{kinds[name].resource}@{t}"
            for name in model.held:
                if name in model.later and model.later[name].kind == "sale":
                    reviews.setdefault(name, t)
            lost_workers += len(desk.rerun)
            for name in desk.rerun:
                assert name in model.rerun, (t, name, kinds[name])
            for name in list(model.rerun):
                desk.forget(name)
        SEEN.update(model.seen)

    drive(scenario, workers=workers)


SEEN: Bag = Bag()


def allocate(desk, request):
    desk.allocate(
        request.name,
        list(rules(request.spec)),
        resource=request.resource,
        target=str(request.version),
        commit=request.commit,
        wait=request.wait,
        defer_ms=request.defer,
        reserve_after_ms=request.reserve,
    )


async def compare(desk, model, t, old, busy):
    async def peek(name):
        return await desk.db.peek(name, t)

    bindings = await peek("bindings")
    decided = {row.key: Decision(*checked(DECISION, row.value)) for row in bindings}
    now = {key: (found.value, status(found)) for key, found in decided.items()}
    assert now == model.decided, t
    won = {row.key for row in await peek("won_now") if not row.value}
    wins = {(model_resource(model, n), n) for n in model.granted if model_resource(model, n)}
    lost = {row.key for row in await peek("settled_now") if not row.value} - won
    assert lost == model.losses, t
    assert wins == won, t
    started = {desk.callers[resource] for resource in set(desk.running) - old}
    calls = {n for n in model.granted if n in model.requests and model.requests[n].kind == "call"}
    assert started <= calls, t
    unstaffed = model.started(started)
    if unstaffed:
        assert busy + len(started) + len(desk.rerun) >= model.workers, t
    rows = {name: {(reason, item) for reason, item, _ in why} for name, why in (await desk.why()).items()}
    listed = {n: why for n, why in model.waiting.items() if n in model.requests and n not in model.unlisted}
    assert rows == listed, t
    balances = await peek("balances")
    assert {account_name(row.key[1]): row.value for row in balances if row.key[0] == "used"} == model.used(), t
    # The mirror takes every row.
    for kind, found in ("balances", balances), ("waiting", await peek("waiting")), ("bindings", bindings):
        await publish(AsyncMock(), t, {kind: [replace(row, time=t) for row in found]})


def model_resource(model, name):
    request = model.requests.get(name)
    return request.resource if request and request.kind == "group" else ""
