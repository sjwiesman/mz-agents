"""A serial interpreter of admission rules, and a driver that compares it with DDIR at every cut.

Both count what is used. A pool shows what is left.
"""

import asyncio
from collections import Counter as Bag, defaultdict
from pathlib import Path

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.programs import source
from mz_workflows.runtime.server import pulse, server
from mz_workflows.sdk.rules import UNIT, USAGE, request

CALLERS = Path(__file__).with_name("ddp")
LEDGER = source("types", "functions/decide") + (CALLERS / "ledger.ddp").read_text()
INPUTS = ("asks", "fact_terms", "account_terms", "posts", "facts", "settled")


class Serial:
    """Interpret the same rows one request at a time with exact balances."""

    def __init__(self):
        self.facts, self.asks = {UNIT: 1}, {}
        self.booked, self.timed, self.held, self.later = Bag(), [], {}, {}
        self.places, self.ends = {}, {}
        self.decided, self.arrived, self.reserving = {}, {}, set()

    def balance(self, account, side, lasting=False):
        """The high side is 0 and the low side is 1. Lasting ignores all temporary use."""
        total = 0
        units = Bag(self.booked)
        for a, rate, n, _ in () if lasting else self.timed:
            units[a, rate] += n
        for (a, rate), n in units.items():
            if a == account and n:
                if rate not in self.facts:
                    return None
                total += n * self.facts[rate]
        if lasting:
            return total
        places = self.places.values() if side < 2 else ()
        holds = (n for legs in (*self.held.values(), *places) for a, n in legs if a == account)
        return total + sum(n for n in holds if (n < 0) == side)

    def post(self, account, rate, n, lasts, now):
        if lasts:
            self.timed.append((account, rate, n, now + lasts))
        else:
            self.booked[account, rate] += n

    def step(self, now, settled=()):
        expired = [(name, "expired", 0) for name, end in self.ends.items() if end <= now]
        late = {name for name, _, _ in expired}
        for name, event, usage in (*expired, *(row for row in settled if row[0] not in late)):
            self.ends.pop(name, None)
            self.held.pop(name, None)
            for e, account, n, rate, lasts in self.later.pop(name, ()):
                if e == event:
                    metered = rate == USAGE
                    self.post(account, UNIT if metered else rate, n * usage if metered else n, lasts, now)
        self.timed = [row for row in self.timed if row[3] > now]
        waiting, unknown = {}, set()
        self.arrived = {k: self.arrived.get(k, now) for k in self.asks if k not in self.decided}
        settled_by_waiting = {
            name: self.resting(self.asks[name][2]) for name in self.arrived if self.asks[name][4] is not None
        }
        for name in sorted(self.arrived, key=lambda k: (self.arrived[k] + self.asks[k][0], k)):
            _, deadline, terms, posts, reserve, timeout = self.asks[name]
            if deadline and now >= deadline:
                self.decided[name] = "expired", now
                continue
            totals, firm = defaultdict(int), {}
            missing = any(p[3] not in (USAGE, *self.facts) for p in posts)
            for kind, c, hard, atom, n in terms:
                value = self.facts.get(atom) if kind == "fact" else self.balance(atom, n < 0)
                missing |= value is None
                totals[c] += n * (value or 0)
                firm[c] = hard
            if missing:
                unknown.add(name)
                continue
            failed = {c: n for c, n in totals.items() if n > 0}
            if failed and not any(firm[c] for c in failed):
                waiting[name] = failed
                if reserve is not None and now >= self.arrived[name] + reserve and settled_by_waiting[name]:
                    legs = [(a, n * self.facts[rate]) for e, a, n, rate, *_ in posts if e in ("held", "grant")]
                    self.places[name] = legs
                continue
            due = {("refuse", c) for c in failed if firm[c]} or {("grant", 0)}
            self.decided[name] = "refused" if failed else "granted", now
            for e, account, n, rate, live, lasts, c in posts:
                fixed = n if live or rate == USAGE else n * self.facts[rate]
                if (e, c) in due:
                    self.post(account, rate if live else UNIT, fixed, lasts, now)
                elif not failed and e == "held":
                    self.held.setdefault(name, []).append((account, fixed))
                    if timeout:
                        self.ends[name] = now + timeout
                elif not failed and e not in ("grant", "refuse"):
                    kept = rate if live or rate == USAGE else UNIT
                    self.later.setdefault(name, []).append((e, account, fixed, kept, lasts))
        self.reserving, self.places = set(self.places), {}
        return waiting, unknown

    def resting(self, terms):
        totals = defaultdict(int)
        for kind, c, _, atom, n in terms:
            value = self.facts.get(atom) if kind == "fact" else self.balance(atom, n < 0, lasting=True)
            totals[c] += n * (value or 0)
        return all(n <= 0 for n in totals.values())


class Desk:
    """Drive the engine and the interpreter together and compare them after every cut."""

    def __init__(self, db):
        self.db, self.serial = db, Serial()
        self.facts, self.pending = {}, [("facts", Update(UNIT, 1))]
        self.rows, self.settlements = {}, []

    def fact(self, name, value):
        old = self.facts.pop(name, None)
        if old is not None:
            self.pending.append(("facts", Update(name, old, -1)))
        self.serial.facts.pop(name, None)
        if value is not None:
            self.pending.append(("facts", Update(name, value)))
            self.facts[name] = self.serial.facts[name] = value

    def row(self, view, key, **fields):
        for field, value in fields.items():
            self.fact(f"{view}.{field}/{key}", value)

    def ask(self, name, rules, **options):
        rows = request(name, rules, **options)
        self.rows[name] = rows
        self.pending.extend(rows)
        values = defaultdict(list)
        for channel, row in rows:
            assert isinstance(row.value, tuple)
            values[channel].append(row.value)
        [(defer, deadline, reserve, timeout)] = values["asks"]
        terms = [(kind, *v) for kind in ("fact", "account") for v in values[f"{kind}_terms"]]
        self.serial.asks[name] = defer, deadline, terms, values["posts"], None if reserve < 0 else reserve, timeout

    def withdraw(self, name):
        self.pending.extend((ch, Update(u.key, u.value, -1)) for ch, u in self.rows.pop(name))
        del self.serial.asks[name]

    def settle(self, name, event, usage=0):
        self.settlements.append((name, event, usage))

    def left(self, pool, key):
        """What the next request would find, with every held take counted."""
        limit = self.facts[f"{pool.over.name}.{pool.limit}/{key}"] if isinstance(pool.limit, str) else pool.limit
        return limit - self.serial.balance(pool.id(key), 0)

    async def close(self, at=None):
        t = at or self.db.epoch + 1
        batch = self.pending + [r for n, e, u in self.settlements for r in pulse("settled", n, (e, u), t)]
        await self.db.advance(batch, t)
        waiting, unknown = self.serial.step(t, self.settlements)
        self.pending, self.settlements = [], []
        decided = {r.key: r.value for r in await self.db.peek("decided", t)}
        assert decided == self.serial.decided, t
        assert {r.key for r in await self.db.peek("waiting", t)} == set(waiting), t
        assert {r.key for r in await self.db.peek("unknown", t)} == unknown, t
        assert {r.key for r in await self.db.peek("reserving", t)} == self.serial.reserving, t
        gaps = defaultdict(dict)
        for r in await self.db.peek("reasons", t):
            gaps[r.key][r.value[0]] = r.value[1]
        assert {n: gaps[n] for n in waiting} == waiting, t
        balances = {r.key: r.value for r in await self.db.peek("balances", t)}
        owed = {a for a, _ in self.serial.booked} | {row[0] for row in self.serial.timed}
        for account in owed:
            exact = self.serial.balance(account, 2)
            assert exact is None or balances.get(account, 0) == exact, (t, account)
        return {n: v for n, (v, _) in decided.items()}, waiting


def run(scenario):
    async def main():
        async with server(LEDGER, INPUTS) as db:
            await scenario(Desk(db))

    asyncio.run(main())
