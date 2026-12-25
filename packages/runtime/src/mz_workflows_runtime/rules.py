"""Compile the logical rules of one request into the flat rows that the engine stores.

A worker names pools, counters and live fields. The limits, prices and windows behind those names come
from the application, so a worker cannot supply its own.
"""

from collections import Counter as Bag, defaultdict
from collections.abc import Iterable, Mapping
from typing import NamedTuple

from mz_workflows_contracts import ContractError, check_rules, rules_pb2
from mz_workflows_contracts.application import MAX_NUMBER, Names
from mz_workflows_contracts.application_pb2 import Application, Pool, RuleSettings
from mz_workflows_contracts.rules import MAX_COUNTED, RESERVED
from mz_workflows_contracts.rules_pb2 import Add, Amount, Check, Rules, Take

from .codec import Tagged, optional

# The unit fact makes a constant one more term in the sum.
UNIT = ""
# The usage a settlement reports. A posting at this rate carries the estimate.
USAGE = "@usage"
# A fact term of an amount that must not be negative. The engine does nothing until it is not.
SIZE = "size"
REFUSE = "refuse"
CALL = ("done", "failed")
# Releasing a hold must work even if the pool it came from is used up. The release
# therefore tests a balance of its own with the same limit.
RELEASE = "release:"

FACT, ACCOUNT, POST, LIVE_POST, LOWER = range(5)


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
    """The rules of one exact request. Without a reserve_ms it never holds a place, and zero holds one at once."""

    defer_ms: int
    reserve_ms: Tagged
    terms: tuple[Term, ...]


def account(name: str, key: str) -> str:
    """The balance of one key of a pool or counter."""
    return f"{name}/{key}"


def fact(view: str, field: str, key: str) -> str:
    return f"{view}.{field}/{key}"


def sample(pool: str, key: str) -> str:
    """The newest count of a pool whose limit a provider reports."""
    return f"@{pool}/{key}"


def grouped(rules: Rules) -> tuple[list[Check], dict[tuple[str, str], list[Take]], list[Add]]:
    """Takes from one pool are tested together."""
    checks: list[Check] = []
    takes: dict[tuple[str, str], list[Take]] = defaultdict(list)
    adds: list[Add] = []
    for rule in rules.rules:
        match rule.WhichOneof("rule"):
            case "check":
                checks.append(rule.check)
            case "take":
                takes[rule.take.pool, rule.take.key].append(rule.take)
            case "add":
                adds.append(rule.add)
    return checks, takes, adds


def penalized(rules: Rules) -> bool:
    return any(rule.check.otherwise or rule.take.otherwise for rule in rules.rules)


def used_pools(rules: Rules) -> set[str]:
    """Every pool that the rules test or change."""
    found = set()
    for rule in rules.rules:
        found |= {name for term in rule.check.amount.terms for name in (term.used.name, term.left.name)}
        found |= {rule.take.pool, rule.add.pool}
        found |= {add.pool for add in (*rule.check.otherwise, *rule.take.otherwise)}
    return found - {""}


class Terms:
    """Collect flat rows. Equal moves add up, because equal rows would collapse in the engine."""

    def __init__(self, names: Names, prefix: str = ""):
        self.names, self.prefix = names, prefix
        self.rows: Bag[Term] = Bag()
        self.sizes: set[tuple[tuple[tuple[str, int], ...], str]] = set()

    def price(self, name: str, key: str) -> str | None:
        pool = self.names.pools.get(name)
        return fact(pool.live.view, pool.live.price_field, key) if pool and pool.live.price_field else None

    def limit(self, pool: Pool, key: str) -> tuple[str, int]:
        """The limit of a key as a multiple of one fact."""
        if pool.sampled_by:
            return sample(pool.name, key), 1
        if pool.live.field:
            return fact(pool.live.view, pool.live.field, key), 1
        return UNIT, pool.live.fixed if pool.HasField("live") else pool.fixed

    @staticmethod
    def units(amount: Amount) -> dict[str, int]:
        """A change is a sum of facts, because it cannot depend on a balance."""
        found = {fact(term.live.view, term.live.field, term.live.key): term.times for term in amount.terms}
        return found | {UNIT: amount.constant} if amount.constant else found

    def value(self, pool: str, key: str, units: Amount) -> dict[str, int]:
        """What a number of units counts against the limit, at the current price."""
        price = self.price(pool, key)
        return {price: units.constant} if price else self.units(units)

    def test(
        self,
        condition: int,
        amount: Amount,
        *,
        firm: bool,
        taken: str = "",
        extra: Iterable[Mapping[str, int]] = (),
    ):
        """Require that the amount, and the extra facts with it, come to at most zero."""
        facts = Bag({UNIT: amount.constant})
        balances: Bag[tuple[str, str]] = Bag()
        for part in extra:
            facts.update(part)
        for term in amount.terms:
            match term.WhichOneof("value"):
                case "live":
                    facts[fact(term.live.view, term.live.field, term.live.key)] += term.times
                case "left":
                    name, units = self.limit(self.names.pools[term.left.name], term.left.key)
                    facts[name] += units * term.times
                    balances[term.left.name, term.left.key] -= term.times
                case "used":
                    balances[term.used.name, term.used.key] += term.times
                case "count":
                    balances[term.count.name, term.count.key] += term.times
        event = REFUSE if firm else ""
        for name, n in facts.items():
            if n:
                self.rows[Term(FACT, condition, name, n, event, taken)] += 1
        for (name, key), n in balances.items():
            if n:
                if price := self.price(name, key):
                    # The balance is worth nothing without a price, even while nobody uses the pool.
                    self.size({price: 1}, taken)
                self.rows[Term(ACCOUNT, condition, self.prefix + account(name, key), n, event, taken)] += 1

    def take(self, condition: int, pool: str, key: str, group: list[Take], *, firm: bool, taken: str = ""):
        left = rules_pb2.Term(times=-1, left=rules_pb2.Balance(name=pool, key=key))
        values = [self.value(pool, key, take.units) for take in group]
        self.test(condition, Amount(terms=[left]), firm=firm, taken=taken, extra=values)
        if not self.price(pool, key):
            # A smaller allocation is welcome at any price, but not at an unknown size.
            for value in values:
                self.size(value)

    def size(self, units: Mapping[str, int], taken: str = ""):
        """Only the engine can tell whether a live amount is negative."""
        if units.keys() - {UNIT}:
            self.sizes.add((tuple(sorted(units.items())), taken))

    def add(self, add: Add, events: Iterable[str], condition: int = 0):
        if add.WhichOneof("to") == "pool":
            value = self.value(add.pool, add.key, add.units)
            self.size(value)
            units = {name: -n for name, n in value.items()}
            live = self.price(add.pool, add.key) is not None
            self.post(add.pool, add.key, units, events, live=live, condition=condition, lowers=True)
        else:
            lasts, lowers = self.names.counters[add.counter].window_ms, add.units.constant < 0
            units = self.units(add.units)
            self.post(add.counter, add.key, units, events, lasts=lasts, condition=condition, lowers=lowers)

    def post(
        self,
        name: str,
        key: str,
        units: Mapping[str, int],
        events: Iterable[str],
        *,
        lasts: int = 0,
        live: bool = False,
        condition: int = 0,
        lowers: bool = False,
    ):
        balance = self.prefix + account(name, key)
        for event in events:
            for rate, n in units.items():
                # A hold keeps the price it was granted at and lasts until the request ends.
                held = event == "held"
                part = LIVE_POST if live and not held else LOWER if lowers else POST
                self.rows[Term(part, condition, balance, n, event, rate, 0 if held else lasts)] += 1

    def finish(self, settings: RuleSettings) -> Compiled | None:
        free = max((term.condition for term in self.rows), default=0) + 1
        for condition, (units, taken) in enumerate(sorted(self.sizes), free):
            for name, n in units:
                self.rows[Term(FACT, condition, name, n, SIZE, taken)] += 1
        rows = sorted(term._replace(units=term.units * n) for term, n in self.rows.items())
        if any(abs(term.units) > (MAX_COUNTED if term.part == ACCOUNT else MAX_NUMBER) for term in rows):
            raise ContractError("a number in a rule is at most 10**15, and a balance counts at most 1000 times")
        if not rows:
            return None
        reserve_ms = settings.reserve_after_ms if settings.HasField("reserve_after_ms") else None
        return Compiled(settings.defer_ms, optional(reserve_ms), tuple(rows))


class Compiler:
    """Decide which rules suit a call, a decision or an allocation, and compile them."""

    def __init__(self, app: Application):
        self.names = Names.of(app)

    def checked(self, rules: Rules, *, sampled: bool = False):
        """Only an allocation makes the engine count a sampled pool. Others would wait for a count forever."""
        check_rules(rules, self.names)
        for name in sorted(used_pools(rules)):
            if self.names.pools[name].sampled_by and not sampled:
                raise ContractError(f"only an allocation can use a sampled pool: {name}")
        return grouped(rules)

    def call(
        self, rules: Rules, settings: RuleSettings, *, release: bool = False, firm: bool = True
    ) -> Compiled | None:
        """Compile the rules of one provider call, or return nothing if there are none.

        A call waits while a pool is short. A failed check refuses it, unless firm is unset because
        the call only reads. It holds what it takes from the moment a worker starts it until the
        provider answers. An estimated take then becomes the usage the provider reports, and any
        other take stands.

        With release, keep only the takes that come back and charge them to the balances set aside
        for undoing a hold. A pool without a window would fill up for good and block every later
        release.
        """
        checks, takes, adds = self.checked(rules)
        if penalized(rules):
            raise ContractError("a provider call counts how it ended, so use when= in place of otherwise")
        if not firm and any(check.on_failure == Check.REFUSE for check in checks):
            raise ContractError("a call that only reads waits. Use wait_for in place of require")
        pools = self.names.pools
        if release:
            checks, adds = [], []
            takes = {k: group for k, group in takes.items() if pools[k[0]].reusable or pools[k[0]].window_ms}
        terms = Terms(self.names, RELEASE if release else "")
        for i, check in enumerate(checks):
            terms.test(i, check.amount, firm=check.on_failure == Check.REFUSE)
        estimates = set()
        for i, ((name, key), group) in enumerate(takes.items(), len(checks)):
            pool, live = pools[name], terms.price(name, key) is not None
            terms.take(i, name, key, group, firm=False)
            measured = [take for take in group if take.estimate]
            if measured and pool.reusable:
                raise ContractError("a reusable pool gets its units back and needs no estimate")
            if measured and live:
                raise ContractError("an estimate is a plain number of units")
            if len(measured) > 1:
                raise ContractError("a call makes at most one estimate for each pool")
            for take in group:
                value = terms.value(name, key, take.units)
                if pool.reusable:
                    terms.post(name, key, value, ("held",))
                elif take.estimate:
                    estimates.add(n := take.units.constant)
                    terms.post(name, key, value, ("held",))
                    terms.post(name, key, {USAGE: n}, CALL, lasts=pool.window_ms)
                else:
                    terms.post(name, key, value, ("held", *CALL), lasts=pool.window_ms, live=live)
        if len(estimates) > 1:
            raise ContractError("one provider reply reports one usage, so every estimate must be the same number")
        for add in adds:
            if add.when and add.when not in CALL:
                raise ContractError("a provider call ends as done or failed")
            terms.add(add, (add.when,) if add.when else ("held", *CALL))
        return terms.finish(settings)

    def decision(
        self, rules: Rules, settings: RuleSettings, *, accept: str = "", release: Iterable[str] = ()
    ) -> Compiled | None:
        """Compile the rules of one final decision, or return nothing if there are none.

        A failed check refuses the decision or makes it wait, as it says. A pool that is short does
        the first, or the second if the settings say to wait. Without a review its moves land with
        the grant. With one it holds them until the vote. The accept label then makes them for good
        and any other label drops them. A counter can also name the label that adds to it.
        """
        checks, takes, adds = self.checked(rules)
        if settings.wait and any(take.otherwise for group in takes.values() for take in group):
            raise ContractError("a take that waits never fails, so it cannot have otherwise")
        labels = {accept, *release} if accept else set()
        if labels & set(RESERVED):
            raise ContractError("a review label cannot be " + ", ".join(RESERVED))
        lands = ("held", accept) if accept else ("grant",)
        terms = Terms(self.names)
        for i, check in enumerate(checks):
            terms.test(i, check.amount, firm=check.on_failure == Check.REFUSE)
            for add in check.otherwise:
                terms.add(add, (REFUSE,), condition=i)
        for i, ((name, key), group) in enumerate(takes.items(), len(checks)):
            pool = self.names.pools[name]
            if any(take.estimate for take in group):
                raise ContractError("only a provider call reports the usage that replaces an estimate")
            if pool.reusable and not accept:
                raise ContractError("a reusable pool needs a review, so that the units come back when it ends")
            terms.take(i, name, key, group, firm=not settings.wait)
            events, live = ("held",) if pool.reusable else lands, terms.price(name, key) is not None
            for take in group:
                value = terms.value(name, key, take.units)
                terms.post(name, key, value, events, lasts=pool.window_ms, live=live)
                for add in take.otherwise:
                    terms.add(add, (REFUSE,), condition=i)
        for add in adds:
            if add.when and add.when not in labels:
                raise ContractError(f"no review of this decision ends as {add.when}")
            terms.add(add, (add.when,) if add.when else lands)
        return terms.finish(settings)

    def allocation(self, rules: Rules, settings: RuleSettings, *, applied: bool = False) -> Compiled:
        """Compile the rules of one allocation. applied says that a provider uses up what it takes.

        An allocation keeps what it takes until the workflow changes or withdraws it, so nothing it
        uses can expire or be handed to others in the meantime. It is tried again whenever the
        numbers it reads change, so a refusal cannot carry a penalty.
        """
        checks, takes, adds = self.checked(rules, sampled=True)
        if penalized(rules):
            raise ContractError("an allocation is tried again after a refusal, so otherwise would repeat")
        terms = Terms(self.names)
        for i, check in enumerate(checks):
            terms.test(i, check.amount, firm=check.on_failure == Check.REFUSE)
        for i, ((name, key), group) in enumerate(takes.items(), len(checks)):
            pool = self.names.pools[name]
            if any(take.estimate for take in group):
                raise ContractError("only a provider call reports the usage that replaces an estimate")
            if pool.reusable or pool.window_ms:
                raise ContractError("an allocation keeps what it takes. Use a pool without a window or reusable")
            terms.take(i, name, key, group, firm=not settings.wait, taken=account(name, key))
            live = terms.price(name, key) is not None
            for take in group:
                terms.post(name, key, terms.value(name, key, take.units), ("grant",), live=live)
        for add in adds:
            if add.pool or add.units.constant < 0:
                raise ContractError("an allocation can be withdrawn, so it cannot add to a pool")
            if add.when or self.names.counters[add.counter].window_ms:
                raise ContractError(
                    "an allocation counts for as long as it exists. Use a counter without a window or when"
                )
            terms.add(add, ("grant",))
        sampled = {bool(self.names.pools[name].sampled_by) for name, _ in takes}
        if sampled and sampled != {applied}:
            raise ContractError("sampled pools require applied_by and cannot mix with other pools")
        compiled = terms.finish(settings)
        if compiled is None:
            raise ContractError("empty allocation")
        counted = {term.name for term in compiled.terms if term.part == FACT and term.name.startswith("@")}
        if counted - {sample(name, key) for name, key in takes}:
            raise ContractError("take from a sampled pool to learn its count")
        return compiled
