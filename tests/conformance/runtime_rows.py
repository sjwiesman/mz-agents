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
TEST = (int, OneOf((str, str)), int, OneOf(UNITS), option(str))
SIZE = (int, str, int, option(str))
EVENT = OneOf(((), (), int, OneOf((OneOf(UNITS), str))))
POSTING = (EVENT, str, int, str, OneOf(((), (), ())), option(int))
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
    """Names in a row are packed text. The declarations of the application say what each one stands for."""

    def __init__(self, app: Application):
        pools = {f"{pool.name}/": ("used", pool.name) for pool in app.pools}
        counters = {f"{counter.name}/": ("count", counter.name) for counter in app.counters}
        expect(not pools.keys() & counters.keys(), "a pool and a counter with one name")
        self.balances = pools | counters
        self.fields = {f"{view.name}.{field}/": (view.name, field) for view in app.views for field in view.live_fields}

    @staticmethod
    def split(prefixes: dict[str, tuple[str, str]], name: str) -> tuple[str, str, str]:
        found = [(*parts, name.removeprefix(prefix)) for prefix, parts in prefixes.items() if name.startswith(prefix)]
        expect(len(found) == 1 and found[0][2] != "", name)
        return found[0]

    def balance(self, name: str) -> Fact:
        """What requests use of a pool, what undoing uses of it, or the count of a counter."""
        undo = name.startswith("release:")
        kind, of, key = self.split(self.balances, name.removeprefix("release:"))
        expect(kind == "used" or not undo, name)
        return {"undo_used" if undo else kind: {"name": of, "key": key}}

    def pool(self, taking: Tagged) -> Fact | None:
        """The pool key that an allocation takes from. A present name is never empty."""
        name = present(taking)
        if name is None:
            return None
        found = self.balance(name)
        expect("used" in found, name)
        return found["used"]

    def value(self, name: str, times: int) -> Fact:
        """A number of units, or a multiple of a number that changes."""
        if name == "":
            return {"constant": times}
        if name.startswith("@"):
            kind, of, key = self.split(self.balances, name[1:])
            expect(kind == "used", name)
            return {"times": times, "sampled": {"name": of, "key": key}}
        view, field, key = self.split(self.fields, name)
        return {"times": times, "live": {"view": view, "field": field, "key": key}}

    def amount(self, terms: Iterable[tuple[str, int]], value: Callable[[str, int], Fact]) -> list[Fact]:
        """Add up the multiples of each value. A live value stays at zero times, because it is still read."""
        totals: dict[str, int] = defaultdict(int)
        for name, times in terms:
            totals[name] += times
        return [value(name, times) for name, times in totals.items() if name or times]

    def condition(self, number: int, group: list[ConditionTerm]) -> Fact:
        """The terms of one condition agree on everything but what they multiply."""
        first = group[0]
        expect(all((term.on_failure, term.taking) == (first.on_failure, first.taking) for term in group), group)
        named = [(Operand.of(term.operand), term.operand.payload, term.units) for term in group]
        facts = [(name, units) for operand, name, units in named if operand is Operand.FACT_VALUE]
        balances = [(name, units) for operand, name, units in named if operand is Operand.BALANCE]
        amount = self.amount(facts, self.value)
        amount += self.amount(balances, lambda name, times: {"times": times, **self.balance(name)})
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
        if any(term.rate == "@usage" for term in group):
            expect(len(group) == 1 and change is PostingChange.RAISES, group)
            amount = [{"estimate": row.units}]
        else:
            amount = self.amount([(term.rate, term.units) for term in group], self.value)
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
            case "constants", "", 1:
                # The compiler writes a constant as a multiple of this row.
                return {"unit": {}}
            case "tracked", str(view), ():
                return {"tracked": {"view": view}}
            case "pools", str(view), (("limit" | "price") as measure, str(account), str(prefix)):
                expect(account in self.balances and prefix in self.fields, update)
                (kind, pool), (source, field) = self.balances[account], self.fields[prefix]
                expect(kind == "used" and source == view, update)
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
