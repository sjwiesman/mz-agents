"""Read the private rows of the runtime as the logical facts of the fixtures.

docs/conformance.md has the format of the facts. A runtime with other rows replaces this module and keeps
the fixtures. Every field of a row is either in the fact or checked here, so a row that the format cannot
express is an error and never disappears.
"""

from collections import defaultdict
from collections.abc import Callable, Iterable
from typing import Any

from mz_workflows_contracts.application_pb2 import Application
from mz_workflows_runtime.codec import NONE, OneOf, Tagged, Update, checked, option, present, some
from mz_workflows_runtime.identities import Account, Rate, RuleFact
from mz_workflows_runtime.rules import (
    Compiled,
    Completion,
    ConditionTerm,
    Ending,
    OnFailure,
    Operand,
    PostingChange,
    PostingEvent,
    PostingRule,
    Rule,
    SizeTerm,
)

type Fact = dict[str, Any]

CHANGES = {
    PostingChange.RAISES: "raise",
    PostingChange.LOWERS: "lower",
    PostingChange.FOLLOWS_PRICE: "follow_price",
}
FAILURES = {OnFailure.WAIT: "wait", OnFailure.REFUSE: "refuse"}
ENDS = {Completion.DONE: "done", Completion.FAILED: "failed"}

# The shape of a rule, written out here so that a changed row is an error.
UNITS = ((), ())
PARTITION = (str, str)
FACT = OneOf(((), (str, str, str), PARTITION))
ACCOUNT = OneOf((PARTITION, PARTITION, (str, str)))
RATE = OneOf((FACT, ()))
TEST = (int, OneOf((FACT, ACCOUNT)), int, OneOf(UNITS), option(PARTITION))
SIZE = (int, FACT, int, option(PARTITION))
EVENT = OneOf(((), (), int, OneOf((OneOf(UNITS), str))))
POSTING = (EVENT, ACCOUNT, int, RATE, OneOf(((), (), ())), option(int))
RULE = OneOf((TEST, SIZE, POSTING))


def expect(ok: bool, row: Any):
    if not ok:
        raise ValueError(f"the fixture format has no place for {row!r}")


def delay(value: Any) -> int | None:
    """An optional number of milliseconds, where zero is a number like any other."""
    found = present(checked(option(int), value))
    expect(found is None or found >= 0, value)
    return found


def flag(value: Any) -> bool:
    expect(type(value) is int and value in (0, 1), value)
    return value == 1


class Rows:
    """Identities in a row are variants with named parts. Each part must be something the application declares."""

    def __init__(self, app: Application):
        self.pools = {pool.name for pool in app.pools}
        self.counters = {counter.name for counter in app.counters}
        self.fields = {(view.name, field) for view in app.views for field in view.live_fields}

    @staticmethod
    def named(declared: set[str], parts: tuple[str, str]) -> Fact:
        name, key = parts
        expect(name in declared and key != "", parts)
        return {"name": name, "key": key}

    def balance(self, account: Tagged) -> Fact:
        """What requests use of a pool, what undoing uses of it, or the count of a counter."""
        match Account.of(account):
            case Account.POOL_USE:
                return {"used": self.named(self.pools, account.payload)}
            case Account.UNDO_USE:
                return {"undo_used": self.named(self.pools, account.payload)}
            case Account.COUNTER_USE:
                return {"count": self.named(self.counters, account.payload)}

    def pool(self, taking: Tagged) -> Fact | None:
        """The pool key that an allocation takes from."""
        partition = present(taking)
        return None if partition is None else self.named(self.pools, partition)

    def value(self, fact: Tagged, times: int) -> Fact:
        """A number of units, or a multiple of a number that changes."""
        match RuleFact.of(fact):
            case RuleFact.UNIT:
                return {"constant": times}
            case RuleFact.SAMPLED_COUNT:
                return {"times": times, "sampled": self.named(self.pools, fact.payload)}
            case RuleFact.LIVE_FIELD:
                view, field, key = fact.payload
                expect((view, field) in self.fields and key != "", fact)
                return {"times": times, "live": {"view": view, "field": field, "key": key}}

    @staticmethod
    def amount(terms: Iterable[tuple[Tagged, int]], value: Callable[[Tagged, int], Fact]) -> list[Fact]:
        """Add up the multiples of each value. A live value stays at zero times, because it is still read."""
        totals: dict[Tagged, int] = defaultdict(int)
        for identity, times in terms:
            totals[identity] += times
        found = [value(identity, times) for identity, times in totals.items()]
        return [term for term in found if term != {"constant": 0}]

    def condition(self, number: int, group: list[ConditionTerm]) -> Fact:
        """The terms of one condition agree on everything but what they multiply."""
        first = group[0]
        expect(all((term.on_failure, term.taking) == (first.on_failure, first.taking) for term in group), group)
        named = [(Operand.of(term.operand), term.operand.payload, term.units) for term in group]
        facts = [(fact, units) for operand, fact, units in named if operand is Operand.FACT_VALUE]
        balances = [(account, units) for operand, account, units in named if operand is Operand.BALANCE]
        amount = self.amount(facts, self.value)
        amount += self.amount(balances, lambda account, times: {"times": times, **self.balance(account)})
        on_failure = FAILURES[OnFailure.of(first.on_failure)]
        return {"number": number, "amount": amount, "on_failure": on_failure, "taking": self.pool(first.taking)}

    def size(self, group: list[SizeTerm]) -> Fact:
        """An amount that must not be negative."""
        expect(all(term.taking == group[0].taking for term in group), group)
        amount = self.amount([(term.fact, term.units) for term in group], self.value)
        return {"amount": amount, "taking": self.pool(group[0].taking)}

    @staticmethod
    def when(event: Tagged) -> Fact:
        match PostingEvent.of(event):
            case PostingEvent.ON_GRANT:
                return {"granted": {}}
            case PostingEvent.WHILE_HELD:
                return {"held": {}}
            case PostingEvent.ON_REFUSAL:
                expect(event.payload >= 0, event)
                return {"refused": {"condition": event.payload}}
        ending = event.payload
        if Ending.of(ending) is Ending.CALL_ENDED:
            return {"ended": {"as": ENDS[Completion.of(ending.payload)]}}
        expect(ending.payload != "", event)
        return {"ended": {"as": ending.payload}}

    def posting(self, group: list[PostingRule]) -> Fact:
        """Rows that differ only in what they multiply are one change."""
        row = group[0]
        change = PostingChange.of(row.change)
        if any(Rate.of(term.rate) is Rate.REPORTED_USAGE for term in group):
            expect(len(group) == 1 and change is PostingChange.RAISES, group)
            amount = [{"estimate": row.units}]
        else:
            amount = self.amount([(term.rate.payload, term.units) for term in group], self.value)
        lasts = present(row.lasts)
        expect(lasts is None or lasts > 0, row)
        return {
            "when": self.when(row.event),
            "balance": self.balance(row.account),
            "change": CHANGES[change],
            "amount": amount,
            "expires_ms": lasts,
        }

    def policy(self, compiled: Compiled | None) -> Fact | None:
        if compiled is None:
            return None
        conditions: dict[int, list[ConditionTerm]] = defaultdict(list)
        sizes: dict[int, list[SizeTerm]] = defaultdict(list)
        postings: dict[tuple, list[PostingRule]] = defaultdict(list)
        for rule in compiled.terms:
            try:
                checked(RULE, rule)
            except ValueError:
                expect(False, rule)
            match Rule.of(rule):
                case Rule.TESTS:
                    test = ConditionTerm(*rule.payload)
                    conditions[test.condition].append(test)
                case Rule.SIZES:
                    size = SizeTerm(*rule.payload)
                    sizes[size.number].append(size)
                case Rule.POSTS:
                    post = PostingRule(*rule.payload)
                    postings[post.change, post.event, post.account, post.lasts].append(post)
        numbers = [*conditions, *sizes]
        expect(len(set(numbers)) == len(numbers) and all(n >= 0 for n in numbers), numbers)
        return {
            "defer_ms": compiled.defer_ms,
            "reserve_ms": delay(compiled.reserve_ms),
            "conditions": [self.condition(number, group) for number, group in sorted(conditions.items())],
            "sizes": [self.size(group) for _, group in sorted(sizes.items())],
            "postings": [self.posting(group) for group in postings.values()],
        }

    def installed(self, name: str, update: Update) -> Fact:
        """One input that an installation writes."""
        key, value = update.key, update.value
        match name, key, value:
            case "bindings", str(view), (str(function), str(handle)):
                expect(handle == f"@{function}", update)
                return {"driver": {"view": view, "function": function}}
            case "sagas", str(function), ():
                return {"saga": {"function": function}}
            case "local_names", str(action), ():
                return {"local_action": {"action": action}}
            case "inverses", str(action), (str(undoes), str(answer)):
                return {"inverse": {"action": action, "undoes": undoes, "answer": answer}}
            case "lookups", str(action), int(every):
                return {"lookup": {"action": action, "every_ms": every}}
            case "actions", str(action), update_flag:
                return {"action": {"action": action, "updates": flag(update_flag)}}
            case "observables", str(observable), Tagged() as ttl:
                expect(
                    ttl == NONE or (ttl == some(ttl.payload) and type(ttl.payload) is int and ttl.payload > 0), update
                )
                return {"observable": {"observable": observable, "ttl_ms": present(ttl)}}
            case "constants", Tagged() as fact, 1 if fact == RuleFact.UNIT():
                # The compiler writes a constant as a multiple of this row.
                return {"unit": {}}
            case "tracked", str(view), ():
                return {"tracked": {"view": view}}
            case "pools", str(view), (("limit" | "price") as measure, str(pool), str(field)):
                expect(pool in self.pools and (view, field) in self.fields, update)
                return {"pool": {"pool": pool, "measure": measure, "view": view, "field": field}}
            case "sample_sources", str(pool), str(observable):
                return {"sample": {"pool": pool, "observable": observable}}
            case "final_names", str(function), ():
                return {"decision": {"function": function}}
            case "pages", str(function), int(limit):
                return {"page": {"function": function, "limit": limit}}
            case "nonce", (), (str(nonce), str(prefix)):
                return {"deployment": {"nonce": nonce, "refusal_prefix": prefix}}
        raise ValueError(f"the fixture format has no place for {name}: {update!r}")
