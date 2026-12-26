"""A serial interpreter of admission rules, and a driver that compares it with DDIR at every cut.

Both count what is used. A pool shows what is left.
"""

import asyncio
from collections import Counter as Bag, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from mz_workflows.sdk.rules import EXPIRED, Amount, Check, Move, Pool, Row, Rule, Take
from mz_workflows_contracts.rules import RESERVED
from mz_workflows_runtime.codec import Change, Tagged, Update, optional, present
from mz_workflows_runtime.programs import source
from mz_workflows_runtime.rules import Ending, OnFailure, PostingEvent
from mz_workflows_runtime.server import pulse, server

CALLERS = Path(__file__).with_name("ddp")
LEDGER = source("types", "functions/decide", "functions/rules") + (CALLERS / "ledger.ddp").read_text()
# This harness names its facts and balances with text. The empty name is always 1. A posting without a rate
# waits for the usage that the settlement measures.
UNIT, USAGE = "", None
GRANT, HELD = PostingEvent.ON_GRANT(), PostingEvent.WHILE_HELD()


def ends(label: str) -> Tagged:
    """The event of a posting for one outcome. The harness names every outcome with a label."""
    return PostingEvent.ON_END(Ending.REVIEW_ENDED(label))


INPUTS = ("asks", "fact_terms", "account_terms", "posts", "facts", "settled")


@dataclass(frozen=True)
class View:
    """A view whose fields are all live."""

    name: str

    def live(self, key: str) -> Row:
        return Row(self, key)


def lower(amount: Amount) -> tuple[Bag[str], Bag[str]]:
    """Multiples of facts and of balances. This does not use the compiler of the runtime, so it can check it."""
    facts, accounts = Bag({UNIT: amount.constant}), Bag()
    for (kind, of, key, field), n in amount.terms.items():
        owner = amount.sources[of]
        if kind == "live":
            facts[f"{owner.name}.{field}/{key}"] += n
            continue
        accounts[f"{owner.name}/{key}"] += -n if kind == "left" else n
        if kind == "left":
            assert isinstance(owner, Pool)
            if isinstance(owner.limit, str):
                assert owner.over
                facts[f"{owner.over.name}.{owner.limit}/{key}"] += n
            else:
                facts[UNIT] += n * owner.limit
    return Bag({k: n for k, n in facts.items() if n}), Bag({k: n for k, n in accounts.items() if n})


def worth(source, key: str, units: Amount) -> Bag[str]:
    """The facts that a change adds up to. A priced pool counts the price of its units."""
    facts, accounts = lower(units)
    if accounts:
        raise ValueError("a move cannot depend on a balance")
    if isinstance(source, Pool) and source.price:
        assert source.over
        return Bag({f"{source.over.name}.{source.price}/{key}": units.constant})
    return facts


def request(
    name: str,
    rules: Iterable[Rule],
    *,
    wait: bool = False,
    deadline: int = 0,
    defer_ms: int = 0,
    reserve_after_ms: int | None = 0,
    settles_on: str | tuple[str, ...] = (),
    timeout_ms: int | None = None,
) -> list[Change]:
    """Turn the rules of one request into rows.

    If a pool is short, the request is refused, or waits if wait is set. It stops waiting at
    the deadline. It lines up as if it arrived defer_ms later, so only requests that arrive in
    that time can pass it. Once it has waited for reserve_after_ms it holds its place, and
    requests behind it cannot take the room it needs. None never reserves, so others may pass
    it indefinitely.

    By default the moves land with the grant. Otherwise the grant holds them until one of the
    outcomes in settles_on. Any other outcome drops them. A held take stays at today's price
    and a held addition gives nobody room.

    A hold lasts until it is settled. With a timeout the engine settles it as expired that long
    after the grant. That drops the moves unless settles_on includes "expired", which suits a
    call that may have run. An estimate then stands as the usage.
    """
    outcomes = (settles_on,) if isinstance(settles_on, str) else settles_on
    if timeout_ms is not None and timeout_ms < 1:
        raise ValueError("a timeout must be positive")
    if timeout_ms is not None and not outcomes:
        raise ValueError("only a held request can time out")
    if set(outcomes) & set(RESERVED):
        raise ValueError("settles_on names outcomes such as approved")

    # The facts and balances of each condition, whether it refuses, and what that costs.
    conditions: list[tuple[Bag[str], Bag[str], bool, tuple[Move, ...]]] = []
    takes: dict[tuple[Pool, str], list[Take]] = defaultdict(list)
    moves: list[Move] = []
    for rule in rules:
        match rule:
            case Check():
                conditions.append((*lower(rule.test.excess), rule.firm, rule.failure))
            case Take():
                takes[rule.pool, rule.key].append(rule)
            case Move():
                moves.append(rule)
            case _:
                raise TypeError("yield require(...), wait_for(...), or a pool or counter change")
    for (pool, key), group in takes.items():
        failure = tuple(move for take in group for move in take.failure)
        if wait and failure:
            raise ValueError("a take that waits never fails")
        if pool.reusable and not outcomes:
            raise ValueError("a reusable pool needs settles_on to know when the units come back")
        facts, accounts = lower(pool.left(key) * -1)
        for take in group:
            facts.update(worth(pool, key, take.units))
        conditions.append((facts, accounts, not wait, failure))

    line = defer_ms, deadline, optional(reserve_after_ms), timeout_ms or 0
    rows: list[Change] = [("asks", Update(name, line))]
    for c, (facts, accounts, firm, _) in enumerate(conditions):
        for channel, terms in (("fact_terms", facts), ("account_terms", accounts)):
            fails = OnFailure.REFUSE() if firm else OnFailure.WAIT()
            rows.extend((channel, Update(name, (c, fails, k, n))) for k, n in terms.items() if n)

    def post(
        balance: str, units: Mapping[str, int] | Mapping[None, int], *events: Tagged, lasts: int = 0, live: bool = False
    ):
        for event in events:
            for rate, n in units.items():
                # A hold keeps the price it was granted at and lasts until it settles.
                kept = (0, None) if event == HELD else (int(live), lasts or None)
                rows.append(("posts", Update(name, (event, balance, n, optional(rate), kept[0], optional(kept[1])))))

    def change(move: Move, *events: Tagged):
        balance, units = f"{move.source.name}/{move.key}", worth(move.source, move.key, move.units)
        if isinstance(move.source, Pool):
            units = Bag({rate: -n for rate, n in units.items()})
            post(balance, units, *events, live=move.source.price is not None)
        else:
            post(balance, units, *events, lasts=move.source.window_ms)

    for c, (_, _, _, failure) in enumerate(conditions):
        for move in failure:
            change(move, PostingEvent.ON_REFUSAL(c))
    for move in moves:
        change(move, *((ends(move.when),) if move.when else (HELD, *map(ends, outcomes)) if outcomes else (GRANT,)))
    for (pool, key), group in takes.items():
        balance, metered = f"{pool.name}/{key}", False
        for take in group:
            if not outcomes:
                events = (GRANT,)
            elif pool.reusable:
                events = (HELD,)
            elif take.estimate:
                # Nothing reports usage for a hold that timed out, so its estimate stands.
                events = (HELD, *(ends(event) for event in outcomes if event == EXPIRED))
                metered = True
            else:
                events = (HELD, *map(ends, outcomes))
            units = worth(pool, key, take.units)
            post(balance, units, *events, lasts=pool.window_ms, live=pool.price is not None)
        if metered:
            # One report covers every estimate this request made on the pool.
            settled = (ends(event) for event in outcomes if event != EXPIRED)
            post(balance, {USAGE: 1}, *settled, lasts=pool.window_ms)
    return rows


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
                if e == ends(event):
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
            missing = any(present(p[3]) not in (USAGE, *self.facts) for p in posts)
            for kind, c, hard, atom, n in terms:
                value = self.facts.get(atom) if kind == "fact" else self.balance(atom, n < 0)
                missing |= value is None
                totals[c] += n * (value or 0)
                firm[c] = hard == OnFailure.REFUSE()
            if missing:
                unknown.add(name)
                continue
            failed = {c: n for c, n in totals.items() if n > 0}
            if failed and not any(firm[c] for c in failed):
                waiting[name] = failed
                if reserve is not None and now >= self.arrived[name] + reserve and settled_by_waiting[name]:
                    legs = [(a, n * self.facts[present(rate)]) for e, a, n, rate, *_ in posts if e in (HELD, GRANT)]
                    self.places[name] = legs
                continue
            due = {PostingEvent.ON_REFUSAL(c) for c in failed if firm[c]} or {GRANT}
            self.decided[name] = "refused" if failed else "granted", now
            for e, account, n, priced, live, kept_for in posts:
                rate, lasts = present(priced), present(kept_for)
                fixed = n if live or rate == USAGE else n * self.facts[rate]
                if e in due:
                    self.post(account, rate if live else UNIT, fixed, lasts, now)
                elif not failed and e == HELD:
                    self.held.setdefault(name, []).append((account, fixed))
                    if timeout:
                        self.ends[name] = now + timeout
                elif not failed and PostingEvent.of(e) is PostingEvent.ON_END:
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
        self.serial.asks[name] = defer, deadline, terms, values["posts"], present(reserve), timeout

    def withdraw(self, name):
        self.pending.extend((ch, Update(u.key, u.value, -1)) for ch, u in self.rows.pop(name))
        del self.serial.asks[name]

    def settle(self, name, event, usage=0):
        self.settlements.append((name, event, usage))

    def left(self, pool, key):
        """What the next request would find, with every held take counted."""
        limit = self.facts[f"{pool.over.name}.{pool.limit}/{key}"] if isinstance(pool.limit, str) else pool.limit
        return limit - self.serial.balance(f"{pool.name}/{key}", 0)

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
