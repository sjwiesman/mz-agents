"""Read the private rows of the runtime as the logical facts of the fixtures.

docs/conformance.md has the format of the facts. A runtime with other rows replaces this module and keeps
the fixtures. Every field of a row is either in the fact or checked here, so a row that the format cannot
express is an error and never disappears.
"""

from collections import defaultdict
from collections.abc import Callable, Iterable
from typing import Any

from mz_workflows_contracts.application_pb2 import Application
from mz_workflows_runtime.codec import NONE, Tagged, Update, checked, option, present, some
from mz_workflows_runtime.rules import ACCOUNT, FACT, LIVE_POST, LOWER, POST, Compiled, Term

type Fact = dict[str, Any]

CHANGES = {POST: "raise", LOWER: "lower", LIVE_POST: "follow_price"}
FAILURES = {"": "wait", "refuse": "refuse"}


def expect(ok: bool, row: Any):
    if not ok:
        raise ValueError(f"the fixture format has no place for {row!r}")


def optional(value: int, absent: int) -> int | None:
    """A number that the rows replace with a sentinel when there is none."""
    expect(type(value) is int and value >= min(absent, 0), value)
    return None if value == absent else value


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

    def pool(self, name: str) -> Fact | None:
        if not name:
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

    def tests(self, rows: list[Term]) -> tuple[list[Fact], list[Fact]]:
        """The conditions in the order of their numbers, and the amounts that must not be negative."""
        numbered: dict[int, list[Term]] = defaultdict(list)
        for row in rows:
            expect(row.lasts == 0 and row.condition >= 0, row)
            numbered[row.condition].append(row)
        conditions, sizes = [], []
        for number, group in sorted(numbered.items()):
            first = group[0]
            expect(all((row.event, row.rate) == (first.event, first.rate) for row in group), group)
            facts = [(row.name, row.units) for row in group if row.part == FACT]
            accounts = [(row.name, row.units) for row in group if row.part == ACCOUNT]
            amount = self.amount(facts, self.value)
            taking = self.pool(first.rate)
            if first.event == "size":
                expect(not accounts, group)
                sizes.append({"amount": amount, "taking": taking})
                continue
            expect(first.event in FAILURES, first)
            amount += self.amount(accounts, lambda name, times: {"times": times, **self.balance(name)})
            on_failure = FAILURES[first.event]
            conditions.append({"number": number, "amount": amount, "on_failure": on_failure, "taking": taking})
        return conditions, sizes

    def posting(self, group: list[Term]) -> Fact:
        """Rows that differ only in what they multiply are one change."""
        row = group[0]
        match row.event:
            case "grant":
                when: Fact = {"granted": {}}
            case "held":
                when = {"held": {}}
            case "refuse":
                when = {"refused": {"condition": row.condition}}
            case label:
                expect(label != "", row)
                when = {"ended": {"as": label}}
        expect(row.event == "refuse" or row.condition == 0, row)
        if any(term.rate == "@usage" for term in group):
            expect(len(group) == 1 and row.part == POST, group)
            amount = [{"estimate": row.units}]
        else:
            amount = self.amount([(term.rate, term.units) for term in group], self.value)
        return {
            "when": when,
            "balance": self.balance(row.name),
            "change": CHANGES[row.part],
            "amount": amount,
            "expires_ms": optional(row.lasts, 0),
        }

    def policy(self, compiled: Compiled | None) -> Fact | None:
        if compiled is None:
            return None
        tests: list[Term] = []
        postings: dict[tuple, list[Term]] = defaultdict(list)
        for row in compiled.terms:
            if row.part in (FACT, ACCOUNT):
                tests.append(row)
            else:
                expect(row.part in CHANGES, row)
                postings[row.part, row.condition, row.name, row.event, row.lasts].append(row)
        conditions, sizes = self.tests(tests)
        return {
            "defer_ms": compiled.defer_ms,
            "reserve_ms": delay(compiled.reserve_ms),
            "conditions": conditions,
            "sizes": sizes,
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
