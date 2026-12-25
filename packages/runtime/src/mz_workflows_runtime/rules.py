"""Compile the logical rules of one request into the typed rows that the engine stores.

A worker names pools, counters and live fields. The limits, prices and windows behind those names come
from the application, so a worker cannot supply its own.
"""

from collections import Counter as Bag, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import replace
from typing import NamedTuple

from mz_workflows_contracts import ContractError, check_rules, rules_pb2
from mz_workflows_contracts.application import MAX_NUMBER, Names
from mz_workflows_contracts.application_pb2 import Application, Pool, RuleSettings
from mz_workflows_contracts.rules import MAX_COUNTED, RESERVED
from mz_workflows_contracts.rules_pb2 import Add, Amount, Check, Rules, Take

from .codec import Tagged, Variant, optional, present
from .identities import (
    Account,
    CounterKey,
    FieldKey,
    Partition,
    Rate,
    RuleFact,
    account_order,
    fact_order,
    partition_order,
    rate_order,
)


class OnFailure(Variant):
    """What a condition that fails does to its request."""

    WAIT, REFUSE = range(2)


class Operand(Variant):
    """What a term of a condition multiplies, either a RuleFact or an Account."""

    FACT_VALUE, BALANCE = range(2)


class Completion(Variant):
    """How a provider call ended."""

    DONE, FAILED = range(2)


class Ending(Variant):
    """How a request that held something ended. A review ends with a label that the application chose."""

    CALL_ENDED, REVIEW_ENDED = range(2)


class PostingEvent(Variant):
    """When a posting counts. A refusal has the number of the condition that failed."""

    ON_GRANT, WHILE_HELD, ON_REFUSAL, ON_END = range(4)


class PostingChange(Variant):
    """The first two keep the price of the moment the request went ahead."""

    RAISES, LOWERS, FOLLOWS_PRICE = range(3)


class ConditionTerm(NamedTuple):
    """One multiple in a sum that must be at most zero."""

    condition: int
    operand: Tagged
    units: int
    on_failure: Tagged
    taking: Tagged  # the Partition that an allocation takes from here


class SizeTerm(NamedTuple):
    """One multiple in an amount that must not be negative. The engine does nothing until it is not."""

    number: int
    fact: Tagged  # a RuleFact
    units: int
    taking: Tagged


class PostingRule(NamedTuple):
    event: Tagged
    account: Tagged  # an Account
    units: int
    rate: Tagged  # a Rate. The usage has the estimate as its units
    change: Tagged
    lasts: Tagged  # milliseconds, or none if the posting stays


class Rule(Variant):
    """One row of a compiled policy. functions/rules.ddp explains the variants."""

    TESTS, SIZES, POSTS = range(3)


# The names that a worker sends for the two ways a call can end.
CALL = {"done": Completion.DONE(), "failed": Completion.FAILED()}
CALL_ENDS = tuple(PostingEvent.ON_END(Ending.CALL_ENDED(how)) for how in CALL.values())


def review_end(label: str) -> Tagged:
    return PostingEvent.ON_END(Ending.REVIEW_ENDED(label))


def order(rule: Tagged) -> tuple:
    """Where a rule goes in its policy. Equal rules must give equal lists, because the engine compares them.

    Conditions come first, then sizes and then postings. Within a condition the facts precede the
    balances. Postings go by when they count: at the grant, while held, at a refusal by its
    condition, when a call is done, when it failed and when a review ends by its label. After that
    come the name, the number, the rate, the change and the duration, with no duration first.
    Numbers compare as numbers and text by its UTF-8 bytes.

    The ranks are written out here so that a new order of variants or fields does not change them.
    """
    match Rule.of(rule):
        case Rule.TESTS:
            test: ConditionTerm = rule.payload
            kind = [Operand.FACT_VALUE, Operand.BALANCE].index(Operand.of(test.operand))
            firm = OnFailure.of(test.on_failure) is OnFailure.REFUSE
            name = fact_order(test.operand.payload) if kind == 0 else account_order(test.operand.payload)
            return 0, test.condition, kind, name, test.units, firm, partition_order(present(test.taking))
        case Rule.SIZES:
            size: SizeTerm = rule.payload
            return 1, size.number, fact_order(size.fact), size.units, partition_order(present(size.taking))
    post: PostingRule = rule.payload
    changes = [PostingChange.RAISES, PostingChange.FOLLOWS_PRICE, PostingChange.LOWERS]
    change, lasts = changes.index(PostingChange.of(post.change)), present(post.lasts)
    when = event_order(post.event)
    account, rate = account_order(post.account), rate_order(post.rate)
    return 2, when, account, post.units, rate, change, -1 if lasts is None else lasts


def event_order(event: Tagged) -> tuple[int, int, bytes]:
    match PostingEvent.of(event):
        case PostingEvent.ON_GRANT:
            return 0, 0, b""
        case PostingEvent.WHILE_HELD:
            return 1, 0, b""
        case PostingEvent.ON_REFUSAL:
            return 2, event.payload, b""
    ending = event.payload
    if Ending.of(ending) is Ending.REVIEW_ENDED:
        return 4, 0, ending.payload.encode()
    return 3, [Completion.DONE, Completion.FAILED].index(Completion.of(ending.payload)), b""


class Compiled(NamedTuple):
    """The rules of one exact request. Without a reserve_ms it never holds a place, and zero holds one at once."""

    defer_ms: int
    reserve_ms: Tagged
    terms: tuple[Tagged, ...]  # each a Rule

    @property
    def conditions(self) -> list[ConditionTerm]:
        return [rule.payload for rule in self.terms if Rule.of(rule) is Rule.TESTS]

    @property
    def sizes(self) -> list[SizeTerm]:
        return [rule.payload for rule in self.terms if Rule.of(rule) is Rule.SIZES]

    @property
    def postings(self) -> list[PostingRule]:
        return [rule.payload for rule in self.terms if Rule.of(rule) is Rule.POSTS]

    @property
    def sampled(self) -> set[Partition]:
        """The partitions whose newest count the conditions and sizes read."""
        tested = {test.operand.payload for test in self.conditions if Operand.of(test.operand) is Operand.FACT_VALUE}
        read = tested | {size.fact for size in self.sizes}
        return {Partition(*fact.payload) for fact in read if RuleFact.of(fact) is RuleFact.SAMPLED_COUNT}


def live(view: str, field: str, key: str) -> Tagged:
    return RuleFact.LIVE_FIELD(FieldKey(view, field, key))


def rated(units: Mapping[Tagged, int]) -> dict[Tagged, int]:
    """The same units, each at the price that its fact gives."""
    return {Rate.PRICED_AT(fact): n for fact, n in units.items()}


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
    """Collect the rows of one policy. Equal moves add up, because equal rows would collapse in the engine.

    The checks of a request take the condition numbers from 0, in the order the worker sent them.
    Each pool key it takes from has the next one, in the order of its first take. The sizes follow.
    They sort by the names of their facts and then by the pool key they belong to, which most do not
    have, and equal sizes share a number. Text sorts by its UTF-8 bytes and numbers as numbers. A refusal
    lists its reasons in the order of these numbers.
    """

    def __init__(self, names: Names, *, release: bool = False):
        self.names, self.release = names, release
        self.rows: Bag[Tagged] = Bag()
        self.sizes: set[tuple[tuple[tuple[Tagged, int], ...], Partition | None]] = set()

    def account(self, name: str, key: str) -> Tagged:
        """The balance of one key of a pool or counter. A release changes only pools."""
        if name in self.names.pools:
            return (Account.UNDO_USE if self.release else Account.POOL_USE)(Partition(name, key))
        return Account.COUNTER_USE(CounterKey(name, key))

    def price(self, name: str, key: str) -> Tagged | None:
        pool = self.names.pools.get(name)
        return live(pool.live.view, pool.live.price_field, key) if pool and pool.live.price_field else None

    def limit(self, pool: Pool, key: str) -> tuple[Tagged, int]:
        """The limit of a key as a multiple of one fact."""
        if pool.sampled_by:
            return RuleFact.SAMPLED_COUNT(Partition(pool.name, key)), 1
        if pool.live.field:
            return live(pool.live.view, pool.live.field, key), 1
        return RuleFact.UNIT(), pool.live.fixed if pool.HasField("live") else pool.fixed

    @staticmethod
    def units(amount: Amount) -> dict[Tagged, int]:
        """A change is a sum of facts, because it cannot depend on a balance."""
        found = {live(term.live.view, term.live.field, term.live.key): term.times for term in amount.terms}
        return found | {RuleFact.UNIT(): amount.constant} if amount.constant else found

    def value(self, pool: str, key: str, units: Amount) -> dict[Tagged, int]:
        """What a number of units counts against the limit, at the current price."""
        price = self.price(pool, key)
        return {price: units.constant} if price else self.units(units)

    def test(
        self,
        condition: int,
        amount: Amount,
        *,
        firm: bool,
        taken: Partition | None = None,
        extra: Iterable[Mapping[Tagged, int]] = (),
    ):
        """Require that the amount, and the extra facts with it, come to at most zero."""
        facts = Bag({RuleFact.UNIT(): amount.constant})
        balances: Bag[tuple[str, str]] = Bag()
        for part in extra:
            facts.update(part)
        for term in amount.terms:
            match term.WhichOneof("value"):
                case "live":
                    facts[live(term.live.view, term.live.field, term.live.key)] += term.times
                case "left":
                    fact, units = self.limit(self.names.pools[term.left.name], term.left.key)
                    facts[fact] += units * term.times
                    balances[term.left.name, term.left.key] -= term.times
                case "used":
                    balances[term.used.name, term.used.key] += term.times
                case "count":
                    balances[term.count.name, term.count.key] += term.times
        on_failure = OnFailure.REFUSE() if firm else OnFailure.WAIT()

        def term(operand: Tagged, n: int):
            self.rows[Rule.TESTS(ConditionTerm(condition, operand, n, on_failure, optional(taken)))] += 1

        for fact, n in facts.items():
            if n:
                term(Operand.FACT_VALUE(fact), n)
        for (name, key), n in balances.items():
            if n:
                if price := self.price(name, key):
                    # The balance is worth nothing without a price, even while nobody uses the pool.
                    self.size({price: 1}, taken)
                term(Operand.BALANCE(self.account(name, key)), n)

    def take(
        self, condition: int, pool: str, key: str, group: list[Take], *, firm: bool, taken: Partition | None = None
    ):
        left = rules_pb2.Term(times=-1, left=rules_pb2.Balance(name=pool, key=key))
        values = [self.value(pool, key, take.units) for take in group]
        self.test(condition, Amount(terms=[left]), firm=firm, taken=taken, extra=values)
        if not self.price(pool, key):
            # A smaller allocation is welcome at any price, but not at an unknown size.
            for value in values:
                self.size(value)

    def size(self, units: Mapping[Tagged, int], taken: Partition | None = None):
        """Only the engine can tell whether a live amount is negative."""
        if units.keys() - {RuleFact.UNIT()}:
            self.sizes.add((tuple(sorted(units.items(), key=lambda term: fact_order(term[0]))), taken))

    def add(self, add: Add, events: Iterable[Tagged]):
        if add.WhichOneof("to") == "pool":
            value = self.value(add.pool, add.key, add.units)
            self.size(value)
            units = {fact: -n for fact, n in value.items()}
            priced = self.price(add.pool, add.key) is not None
            self.post(add.pool, add.key, rated(units), events, live=priced, lowers=True)
        else:
            lasts, lowers = self.names.counters[add.counter].window_ms, add.units.constant < 0
            units = rated(self.units(add.units))
            self.post(add.counter, add.key, units, events, lasts=lasts, lowers=lowers)

    def post(
        self,
        name: str,
        key: str,
        units: Mapping[Tagged, int],
        events: Iterable[Tagged],
        *,
        lasts: int = 0,
        live: bool = False,
        lowers: bool = False,
    ):
        balance = self.account(name, key)
        fixed = PostingChange.LOWERS() if lowers else PostingChange.RAISES()
        for event in events:
            # A hold keeps the price it was granted at and lasts until the request ends.
            held = PostingEvent.of(event) is PostingEvent.WHILE_HELD
            change = PostingChange.FOLLOWS_PRICE() if live and not held else fixed
            # The application writes a window of zero for a balance that never expires.
            kept = optional(None if held else lasts or None)
            for rate, n in units.items():
                self.rows[Rule.POSTS(PostingRule(event, balance, n, rate, change, kept))] += 1

    @staticmethod
    def condition(rule: Tagged) -> int:
        """The number of the condition that a rule belongs to. Most postings belong to none and count as 0."""
        if Rule.of(rule) is Rule.TESTS:
            return rule.payload.condition
        event = rule.payload.event
        return event.payload if PostingEvent.of(event) is PostingEvent.ON_REFUSAL else 0

    @staticmethod
    def size_order(size: tuple[tuple[tuple[Tagged, int], ...], Partition | None]) -> tuple:
        units, taken = size
        return tuple((fact_order(fact), n) for fact, n in units), partition_order(taken)

    @staticmethod
    def most(rule: Tagged) -> int:
        reads_balance = Rule.of(rule) is Rule.TESTS and Operand.of(rule.payload.operand) is Operand.BALANCE
        return MAX_COUNTED if reads_balance else MAX_NUMBER

    def finish(self, settings: RuleSettings) -> Compiled | None:
        free = max(map(self.condition, self.rows), default=0) + 1
        for number, (units, taken) in enumerate(sorted(self.sizes, key=self.size_order), free):
            for fact, n in units:
                self.rows[Rule.SIZES(SizeTerm(number, fact, n, optional(taken)))] += 1
        rows = [
            replace(rule, payload=rule.payload._replace(units=rule.payload.units * n)) for rule, n in self.rows.items()
        ]
        rows.sort(key=order)
        if any(abs(rule.payload.units) > self.most(rule) for rule in rows):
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
        terms = Terms(self.names, release=release)
        for i, check in enumerate(checks):
            terms.test(i, check.amount, firm=check.on_failure == Check.REFUSE)
        estimates, held = set(), PostingEvent.WHILE_HELD()
        for i, ((name, key), group) in enumerate(takes.items(), len(checks)):
            pool, priced = pools[name], terms.price(name, key) is not None
            terms.take(i, name, key, group, firm=False)
            measured = [take for take in group if take.estimate]
            if measured and pool.reusable:
                raise ContractError("a reusable pool gets its units back and needs no estimate")
            if measured and priced:
                raise ContractError("an estimate is a plain number of units")
            if len(measured) > 1:
                raise ContractError("a call makes at most one estimate for each pool")
            for take in group:
                value = rated(terms.value(name, key, take.units))
                if pool.reusable:
                    terms.post(name, key, value, (held,))
                elif take.estimate:
                    estimates.add(n := take.units.constant)
                    terms.post(name, key, value, (held,))
                    terms.post(name, key, {Rate.REPORTED_USAGE(): n}, CALL_ENDS, lasts=pool.window_ms)
                else:
                    terms.post(name, key, value, (held, *CALL_ENDS), lasts=pool.window_ms, live=priced)
        if len(estimates) > 1:
            raise ContractError("one provider reply reports one usage, so every estimate must be the same number")
        for add in adds:
            if add.when and add.when not in CALL:
                raise ContractError("a provider call ends as done or failed")
            ends = (PostingEvent.ON_END(Ending.CALL_ENDED(CALL[add.when])),) if add.when else (held, *CALL_ENDS)
            terms.add(add, ends)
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
        held = PostingEvent.WHILE_HELD()
        lands = (held, review_end(accept)) if accept else (PostingEvent.ON_GRANT(),)
        terms = Terms(self.names)
        for i, check in enumerate(checks):
            terms.test(i, check.amount, firm=check.on_failure == Check.REFUSE)
            for add in check.otherwise:
                terms.add(add, (PostingEvent.ON_REFUSAL(i),))
        for i, ((name, key), group) in enumerate(takes.items(), len(checks)):
            pool = self.names.pools[name]
            if any(take.estimate for take in group):
                raise ContractError("only a provider call reports the usage that replaces an estimate")
            if pool.reusable and not accept:
                raise ContractError("a reusable pool needs a review, so that the units come back when it ends")
            terms.take(i, name, key, group, firm=not settings.wait)
            events, priced = (held,) if pool.reusable else lands, terms.price(name, key) is not None
            for take in group:
                value = rated(terms.value(name, key, take.units))
                terms.post(name, key, value, events, lasts=pool.window_ms, live=priced)
                for add in take.otherwise:
                    terms.add(add, (PostingEvent.ON_REFUSAL(i),))
        for add in adds:
            if add.when and add.when not in labels:
                raise ContractError(f"no review of this decision ends as {add.when}")
            terms.add(add, (review_end(add.when),) if add.when else lands)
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
        terms, granted = Terms(self.names), PostingEvent.ON_GRANT()
        for i, check in enumerate(checks):
            terms.test(i, check.amount, firm=check.on_failure == Check.REFUSE)
        for i, ((name, key), group) in enumerate(takes.items(), len(checks)):
            pool = self.names.pools[name]
            if any(take.estimate for take in group):
                raise ContractError("only a provider call reports the usage that replaces an estimate")
            if pool.reusable or pool.window_ms:
                raise ContractError("an allocation keeps what it takes. Use a pool without a window or reusable")
            terms.take(i, name, key, group, firm=not settings.wait, taken=Partition(name, key))
            priced = terms.price(name, key) is not None
            for take in group:
                terms.post(name, key, rated(terms.value(name, key, take.units)), (granted,), live=priced)
        for add in adds:
            if add.pool or add.units.constant < 0:
                raise ContractError("an allocation can be withdrawn, so it cannot add to a pool")
            if add.when or self.names.counters[add.counter].window_ms:
                raise ContractError(
                    "an allocation counts for as long as it exists. Use a counter without a window or when"
                )
            terms.add(add, (granted,))
        sampled = {bool(self.names.pools[name].sampled_by) for name, _ in takes}
        if sampled and sampled != {applied}:
            raise ContractError("sampled pools require applied_by and cannot mix with other pools")
        compiled = terms.finish(settings)
        if compiled is None:
            raise ContractError("empty allocation")
        if compiled.sampled - {Partition(name, key) for name, key in takes}:
            raise ContractError("take from a sampled pool to learn its count")
        return compiled
