"""Policies the installed admission rules cannot state, and proofs that they contain the old ones.

The engine and the interpreter count what is used. A pool shows what is left.
"""

import asyncio
from collections import Counter as Bag, defaultdict
from itertools import product
from random import Random

import pytest

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.programs import source
from mz_workflows.runtime.server import pulse, server

from .ledger import INPUTS, LEDGER, UNIT, USAGE, Check, Counter, Pool, Test, View, request, require, wait_for
from .probes import ROOT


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


# The four programs in Beyond IVM.


wallet = Pool("wallet")
strikes = Counter("strikes", window_ms=10)
rates = View("rates")


def test_debits_and_deposits():
    """A debit bounces if it arrives before the deposit that covers it."""

    async def scenario(desk):
        desk.ask("early", [wallet.take("ann", 7)])
        assert (await desk.close())[0] == {"early": "refused"}
        desk.ask("deposit", [wallet.add("ann", 10)])
        desk.ask("later", [wallet.take("ann", 7)], defer_ms=1)
        assert (await desk.close())[0]["later"] == "granted"
        assert desk.left(wallet, "ann") == 3

    run(scenario)


def test_waiting_request_uses_a_deposit_from_the_same_cut():
    async def scenario(desk):
        desk.ask("deposit", [wallet.add("ann", 7)])
        desk.ask("pay", [wallet.take("ann", 7)], wait=True, defer_ms=1)
        assert (await desk.close())[0] == {"deposit": "granted", "pay": "granted"}

    run(scenario)


def transaction(currency, legs, *, cooldown=False):
    """Legs are whole units of the transaction currency. Negative legs pay."""
    if sum(units for _, _, units in legs):
        raise ValueError("a transaction must sum to zero in its own currency")
    for who, native, units in legs:
        cents = rates.live(f"{currency}/{native}").rate * abs(units)
        if units > 0:
            yield wallet.add(who, cents)
        elif cooldown:
            yield require(strikes.count(who) <= 0)
            yield wallet.take(who, cents).otherwise(strikes.add(who))
        else:
            yield wallet.take(who, cents)


def test_transaction_across_currencies():
    """Two payers and one payee at live rates. One short wallet vetoes every leg."""

    async def scenario(desk):
        for pair, rate in (("USD/USD", 100), ("USD/EUR", 90), ("USD/GBP", 80)):
            desk.row("rates", pair, rate=rate)
        desk.ask("d1", [wallet.add("ann", 1000)])
        desk.ask("d2", [wallet.add("bob", 300)])
        legs = [("ann", "USD", -5), ("bob", "EUR", -4), ("cat", "GBP", 9)]
        desk.ask("t1", transaction("USD", legs), defer_ms=1)
        assert (await desk.close())[0]["t1"] == "refused"
        assert (desk.left(wallet, "ann"), desk.left(wallet, "cat")) == (1000, 0)

        # A smaller split fits. A missing quote leaves the last transaction undecided.
        legs = [("ann", "USD", -6), ("bob", "EUR", -3), ("cat", "GBP", 9)]
        desk.ask("t2", transaction("USD", legs))
        desk.ask("t3", transaction("USD", [("dan", "JPY", -1), ("cat", "GBP", 1)]))
        decided, _ = await desk.close()
        assert decided["t2"] == "granted" and "t3" not in decided
        assert [desk.left(wallet, who) for who in ("ann", "bob", "cat")] == [400, 30, 720]

    run(scenario)


def test_cooldown_after_an_overdraft():
    """Only the wallet that was short gets a strike. Trying again does not extend it."""

    async def scenario(desk):
        desk.row("rates", "USD/USD", rate=1)
        desk.ask("d1", [wallet.add("ann", 10)])
        desk.ask("d2", [wallet.add("bob", 5)])
        await desk.close(at=1)

        def pay(name, *legs, **options):
            rows = [(who, "USD", -n) for who, n in legs]
            total = sum(n for _, n in legs)
            desk.ask(name, transaction("USD", [*rows, ("cat", "USD", total)], cooldown=True), **options)

        # Bob is short. A request behind this one in the same cut already sees his strike.
        pay("both", ("ann", 5), ("bob", 9))
        pay("bob1", ("bob", 1), defer_ms=1)
        pay("ann1", ("ann", 1), defer_ms=1)
        decided, _ = await desk.close(at=2)
        assert (decided["both"], decided["bob1"], decided["ann1"]) == ("refused", "refused", "granted")
        assert desk.serial.balance("strikes/bob", 0) == 1 and not desk.serial.balance("strikes/ann", 0)

        pay("bob2", ("bob", 1))
        assert (await desk.close(at=11))[0]["bob2"] == "refused"
        pay("bob3", ("bob", 1))
        assert (await desk.close(at=12))[0]["bob3"] == "granted"

    run(scenario)


def test_standing_instruction_catches_one_good_quote():
    """Pay Carol 100 pounds when it costs me at most 120 euros."""

    def pay_carol():
        yield from transaction("GBP", [("me", "EUR", -100), ("carol", "GBP", 100)])
        yield wait_for(rates.live("GBP/EUR").rate * 100 <= 12_000)

    async def scenario(desk):
        desk.row("rates", "GBP/GBP", rate=100)
        desk.row("rates", "GBP/EUR", rate=125)
        desk.ask("seed", [wallet.add("me", 20_000)])
        desk.ask("pay", pay_carol(), defer_ms=1, deadline=50)
        assert (await desk.close())[1] == {"pay": {0: 500}}
        desk.row("rates", "GBP/EUR", rate=119)
        assert (await desk.close())[0]["pay"] == "granted"
        desk.row("rates", "GBP/EUR", rate=130)
        await desk.close()
        # The wallet keeps the rate of the cut that paid.
        assert desk.left(wallet, "me") == 20_000 - 11_900

    run(scenario)


# Rules the engine has today, as policies over the same balances.


def test_rolling_budget():
    """The walkthrough in budgets.ddp. Reserve 60, report 35, expire 20 later."""
    tokens = Pool("tokens", limit=100, window_ms=20)

    async def scenario(desk):
        desk.ask("first", [tokens.take("A", 60, estimate=True)], wait=True, settles_on="done")
        await desk.close(at=7)
        desk.ask("second", [tokens.take("A", 50, estimate=True)], wait=True, defer_ms=1, settles_on="done")
        assert (await desk.close(at=8))[1] == {"second": {0: 10}}
        desk.settle("first", "done", 35)
        assert (await desk.close(at=12))[0]["second"] == "granted"
        # A skipped call pays nothing. The charge from 12 is still there at 31.
        desk.settle("second", "skip")
        desk.ask("third", [tokens.take("A", 70, estimate=True)], wait=True, settles_on="done")
        assert (await desk.close(at=31))[1] == {"third": {0: 5}}
        # No message arrives at 32. Closing 40 still decides at 32.
        await desk.db.advance([], 40)
        assert (await desk.db.peek("decided", 40, "third"))[0].value == ("granted", 32)

    run(scenario)


def test_limits_can_be_combined():
    """A call needs a token budget, a slot and an open circuit breaker in one decision."""
    tokens = Pool("tokens", over=View("plans"), limit="tokens", window_ms=50)
    running = Pool("running", limit=2, reusable=True)
    failures = Counter("failures", window_ms=10)

    def call(who, n):
        yield tokens.take(who, n, estimate=True)
        yield running.take(who, 1)
        yield wait_for(failures.count(who) <= 1)
        yield failures.add(who, when="failed")

    async def scenario(desk):
        desk.row("plans", "A", tokens=100)
        for i in range(3):
            desk.ask(f"c{i}", call("A", 10), wait=True, defer_ms=i, settles_on=("done", "failed"))
        assert (await desk.close(at=1))[1] == {"c2": {2: 1}}
        # A slot returns with either outcome. Two failures open the breaker.
        desk.settle("c0", "failed", 4)
        desk.settle("c1", "failed", 7)
        assert (await desk.close(at=2))[1] == {"c2": {0: 1}}
        assert (await desk.close(at=12))[0]["c2"] == "granted"
        # A successful call also returns its slot. All reported tokens stay on the bill.
        desk.settle("c2", "done", 9)
        await desk.close(at=13)
        assert (desk.left(running, "A"), desk.left(tokens, "A")) == (2, 80)

    run(scenario)


room = Pool("room", over=View("limits"), limit="ceiling", price="price")
market, desks = View("market"), View("desks")


def exposure(symbol, quantity):
    """The allocation policy in examples/workflows/trading, with the new names."""
    side, other = ("buy", "sell") if quantity > 0 else ("sell", "buy")
    yield room.take(f"{symbol}/{side}", abs(quantity))
    yield room.add(f"{symbol}/{other}", abs(quantity))


def quote(desk, symbol, price, ceiling=100):
    desk.row("market", symbol, price=price)
    for side in ("buy", "sell"):
        desk.row("limits", f"{symbol}/{side}", price=price, ceiling=ceiling)


def test_trading_desk():
    """The exposure table in the standing decisions study, with a review hold and a price move."""

    async def scenario(desk):
        def left():
            return tuple(desk.left(room, f"ABC/{side}") for side in ("buy", "sell"))

        quote(desk, "ABC", 1)
        desk.ask("A", exposure("ABC", 20))
        await desk.close()
        assert left() == (80, 120)
        desk.ask("B", exposure("ABC", 50), settles_on="approved")
        await desk.close()
        assert left() == (30, 120)
        quote(desk, "ABC", 2)
        await desk.close()
        assert left() == (10, 140)
        desk.settle("B", "approved")
        await desk.close()
        assert left() == (-40, 240)
        desk.ask("C", exposure("ABC", 1))
        assert (await desk.close())[0]["C"] == "refused"
        desk.ask("D", exposure("ABC", -25), settles_on="approved", timeout_ms=5)
        await desk.close(at=20)
        assert left() == (-40, 190)
        # Nobody answers. The review ends by itself.
        await desk.close(at=25)
        assert left() == (-40, 240)

    run(scenario)


def test_limit_order_and_desk_wide_cap():
    """Wait for a price without tying up room, and cap the value of all long positions together."""

    def limit_buy(symbol, shares, at_most):
        yield from exposure(symbol, shares)
        yield wait_for(market.live(symbol).price <= at_most)

    def capped_buy(symbol, shares):
        yield from exposure(symbol, shares)
        long = room.used("ABC/buy") + room.used("XYZ/buy")
        yield require(long + market.live(symbol).price * shares <= desks.live("main").max_long)

    async def scenario(desk):
        desk.row("desks", "main", max_long=90)
        quote(desk, "ABC", 5)
        quote(desk, "XYZ", 5)
        desk.ask("limit", limit_buy("ABC", 10, 4))
        assert (await desk.close())[1] == {"limit": {0: 1}}
        assert not desk.serial.reserving
        quote(desk, "ABC", 4)
        assert (await desk.close())[0]["limit"] == "granted"
        # 40 + 50 reaches the cap. One more share does not fit until ABC falls to 3.
        desk.ask("c1", capped_buy("XYZ", 10))
        desk.ask("c2", capped_buy("ABC", 1), defer_ms=1)
        decided, _ = await desk.close()
        assert (decided["c1"], decided["c2"]) == ("granted", "refused")
        quote(desk, "ABC", 3)
        desk.ask("c3", capped_buy("ABC", 1))
        assert (await desk.close())[0]["c3"] == "granted"

    run(scenario)


# Conditions that no single limit can state.


def test_incompatible_cargo():
    """Food and chemicals never share a trailer, even when both arrive in one cut."""
    aboard = Counter("aboard")

    def load(trailer, kind):
        other = {"food": "chemical", "chemical": "food"}[kind]
        yield require(aboard.count(f"{trailer}/{other}") <= 0)
        yield aboard.add(f"{trailer}/{kind}")

    async def scenario(desk):
        for i, kind in enumerate(("food", "chemical", "food")):
            desk.ask(f"l{i}", load("T", kind), defer_ms=i, settles_on="departed" if i == 0 else ())
        assert (await desk.close())[0] == {"l0": "granted", "l1": "refused", "l2": "granted"}

    run(scenario)


def test_quorum_counts_only_final_signatures():
    """A signature that could still be withdrawn does not authorize anyone else."""
    signed = Counter("signed")

    async def scenario(desk):
        desk.ask("s1", [signed.add("contract")])
        desk.ask("s2", [signed.add("contract")], settles_on="confirmed")
        desk.ask("pay", [wait_for(signed.count("contract") >= 2)], defer_ms=1)
        assert (await desk.close())[1] == {"pay": {0: 1}}
        desk.settle("s2", "confirmed")
        assert (await desk.close())[0]["pay"] == "granted"

    run(scenario)


def test_ratio_between_balances():
    """Lend at most ten times the reserves, and never let one borrower pass a fifth of the book."""
    loans, reserves = Counter("loans"), Counter("reserves")

    def lend(who, n):
        yield require(loans.count("all") + n <= reserves.count("all") * 10)
        yield require((loans.count(who) + n) * 5 <= loans.count("all") + n)
        yield loans.add("all", n)
        yield loans.add(who, n)

    async def scenario(desk):
        desk.ask("r", [reserves.add("all", 10), loans.add("all", 50)])
        desk.ask("big", lend("ann", 20), defer_ms=1)
        desk.ask("fits", lend("ann", 10), defer_ms=2)
        desk.ask("over", lend("bob", 45), defer_ms=3)
        decided, _ = await desk.close()
        assert (decided["big"], decided["fits"], decided["over"]) == ("refused", "granted", "refused")

    run(scenario)


def spans(start, end, size=1 << 10):
    """Cover an interval with aligned blocks, the same cover the loop ranges use."""
    while start < end:
        width = min(start & -start or size, 1 << (end - start).bit_length() - 1)
        yield start, width
        start += width


def test_calendar_without_overlap():
    """Aligned blocks turn interval overlap into a few counters."""
    own, inside = Counter("own"), Counter("inside")

    def book(room, start, end, size=1 << 10):
        for at, width in spans(start, end, size):
            block = f"{room}/{width}/{at}"
            yield require(own.count(block) + inside.count(block) <= 0)
            yield own.add(block)
            while width < size:
                width *= 2
                at -= at % width
                parent = f"{room}/{width}/{at}"
                yield require(own.count(parent) <= 0)
                yield inside.add(parent)

    async def scenario(desk):
        rng, booked = Random(5), []
        asks = [(9, 11), (10, 12), (11, 12)] + [(s := rng.randrange(200), s + rng.randint(1, 30)) for _ in range(40)]
        for cut in range(0, len(asks), 9):
            batch = list(enumerate(asks))[cut : cut + 9]
            for i, (start, end) in batch:
                desk.ask(f"m{i:03}", book("dock", start, end), defer_ms=i)
            decided, _ = await desk.close()
            for i, (start, end) in batch:
                free = all(end <= s or e <= start for s, e in booked)
                assert (decided[f"m{i:03}"] == "granted") == free
                if free:
                    booked.append((start, end))

    run(scenario)


# Waiting without starving.

pool = Pool("pool", limit=100, reusable=True)


def test_large_request_is_not_starved():
    """Calls of 10 always overlap. Eighty units only come free if the large request reserves them."""

    async def attempt(reserve_after):
        options = {"wait": True, "settles_on": "done", "reserve_after_ms": reserve_after}
        async with server(LEDGER, INPUTS) as db:
            desk = Desk(db)
            for t in range(1, 61):
                desk.ask(f"s{t}", [pool.take("A", 10)], **options)
                if t == 11:
                    desk.ask("large", [pool.take("A", 80)], **options)
                for name, (_, at) in list(desk.serial.decided.items()):
                    if at == t - 9:
                        desk.settle(name, "done")
                await desk.close()
            return desk.serial.decided.get("large", ("waiting", 0))

    assert asyncio.run(attempt(None)) == ("waiting", 0)
    # At 11 eight calls are running and one ends at each later cut. At 17 only two are left.
    assert asyncio.run(attempt(0)) == ("granted", 17)
    # Smaller calls may pass for twenty cuts first.
    assert asyncio.run(attempt(20)) == ("granted", 37)


def test_impossible_request_blocks_nobody():
    """A request over the limit waits without a place, until the limit makes it possible."""
    seats = Pool("seats", over=View("limits"), limit="units", reusable=True)

    async def scenario(desk):
        desk.row("limits", "A", units=100)
        desk.ask("first", [seats.take("A", 60)], wait=True, settles_on="done")
        await desk.close()
        desk.ask("huge", [seats.take("A", 150)], wait=True, settles_on="done")
        desk.ask("small", [seats.take("A", 10)], wait=True, settles_on="done", defer_ms=1)
        decided, _ = await desk.close()
        assert decided["small"] == "granted" and not desk.serial.reserving
        desk.row("limits", "A", units=200)
        desk.ask("next", [seats.take("A", 20)], wait=True, settles_on="done")
        _, waiting = await desk.close()
        assert set(waiting) == {"huge", "next"} and desk.serial.reserving == {"huge", "next"}
        desk.settle("first", "done")
        assert (await desk.close())[0]["huge"] == "granted"

    run(scenario)


def test_standing_order_reserves_only_at_its_price():
    """Waiting for a better price is not a reason to hold money. Waiting for money is."""

    async def scenario(desk):
        desk.ask("busy", [pool.take("me", 50)], wait=True, settles_on="done")
        await desk.close()
        order = [wait_for(market.live("x").price <= 5), pool.take("me", 80)]
        desk.row("market", "x", price=9)
        desk.ask("order", order, wait=True, settles_on="done")
        desk.ask("small", [pool.take("me", 10)], wait=True, settles_on="done", defer_ms=1)
        assert (await desk.close())[0]["small"] == "granted"
        assert not desk.serial.reserving
        desk.row("market", "x", price=5)
        desk.ask("other", [pool.take("me", 10)], wait=True, settles_on="done")
        await desk.close()
        assert desk.serial.reserving == {"order", "other"} and "other" not in desk.serial.decided

    run(scenario)


def test_opposite_reservations_do_not_deadlock():
    """Two requests want both pools. Only the later one yields."""

    async def scenario(desk):
        desk.ask("x", [pool.take("X", 100)], wait=True, settles_on="done")
        desk.ask("y", [pool.take("Y", 100)], wait=True, settles_on="done")
        await desk.close()
        for name, order in (("a", "XY"), ("b", "YX")):
            desk.ask(name, [pool.take(k, 60) for k in order], wait=True, settles_on="done")
        await desk.close()
        assert desk.serial.reserving == {"a", "b"}
        desk.settle("y", "done")
        await desk.close()
        desk.settle("x", "done")
        decided, waiting = await desk.close()
        assert decided["a"] == "granted" and set(waiting) == {"b"}
        desk.settle("a", "done")
        assert (await desk.close())[0]["b"] == "granted"

    run(scenario)


def test_large_call_waits_out_a_rolling_window():
    """Usage that will expire is a reason to reserve. The window drains and nothing new enters."""
    tokens = Pool("tokens", limit=100, window_ms=20)

    async def scenario(desk):
        for t in range(1, 40):
            desk.ask(f"s{t:02}", [tokens.take("A", 10, estimate=True)], wait=True, settles_on="done")
            if t == 10:
                desk.ask("large", [tokens.take("A", 90, estimate=True)], wait=True, settles_on="done")
            for name, (_, at) in list(desk.serial.decided.items()):
                if at == t - 1 and name != "large":
                    desk.settle(name, "done", 10)
            await desk.close()
            assert ("large" in desk.serial.reserving) == (10 <= t < desk.serial.decided.get("large", ("", 99))[1])
        # Nine calls went first. The eighth was billed at 9, so its charge expires at 29.
        assert desk.serial.decided["large"] == ("granted", 29)

    run(scenario)


def test_withdrawing_gives_up_the_place():
    """An edit keeps the arrival time. Leaving and coming back does not."""

    async def scenario(desk):
        draw = [pool.take("A", 60)]
        desk.ask("busy", draw, wait=True, settles_on="done")
        await desk.close()
        desk.ask("a", draw, wait=True, settles_on="done")
        desk.ask("b", draw, wait=True, settles_on="done")
        await desk.close()
        desk.withdraw("b")
        desk.ask("b", [pool.take("A", 70)], wait=True, settles_on="done")
        desk.withdraw("a")
        await desk.close()
        desk.ask("a", draw, wait=True, settles_on="done")
        await desk.close()
        assert desk.serial.arrived["b"] < desk.serial.arrived["a"]
        desk.settle("busy", "done")
        decided, waiting = await desk.close()
        assert decided["b"] == "granted" and set(waiting) == {"a"}

    run(scenario)


@pytest.mark.parametrize("firm", [0, 1])
def test_conflicted_request_moves_nothing(firm):
    """A request that must start over neither holds a place nor pays a penalty. One unit is free."""
    # A request that waits reserves its units. One that is refused loses them as a penalty.
    cause = "(2, 0)" if firm else "(1, 0)"
    program = f"""
    let asks = input "asks" : (int, int);
    let claims = input "claims" : (int, int);
    let needs = input "needs" : (int, int);
    let answer = call decide {{
        asks = asks, blocked = asks | filter((_, _) -> 0) | map((i, _) -> (i, ())),
        facts = asks | map((_, _) -> (0, 1)) | distinct,
        balances = asks | map((_, _) -> ((0, 0), 1)) | distinct,
        fact_terms = needs | map((i, _) -> (i, (0, {firm}, 0, -2))) + (needs | map((i, n) -> (i, (0, {firm}, 0, n)))),
        account_terms = needs | map((i, _) -> (i, (0, {firm}, 0, 1))),
        moves = (needs | map((i, n) -> (i, ((0, 0), 0, 0, n)))) + (needs | map((i, n) -> (i, ({cause}, 0, 0, n)))),
        claims = claims, absence = claims | filter((_, _) -> 0),
        reservers = asks | map((i, _) -> (i, ())), lasting = asks | filter((_, _) -> 0)
    }};
    output "granted" = answer::granted;
    output "conflicted" = answer::conflicted;
    output "reserving" = answer::reserving;
    output "failed" = answer::failed;
    """

    async def main():
        async with server((ROOT / "decide.ddp").read_text() + program, ("asks", "claims", "needs")) as db:

            async def keys(name):
                return {r.key for r in await db.peek(name, db.epoch)}

            # 1 binds key 7. 2 wants two units and the same key. 3 wants the free unit.
            rows = [("asks", Update(i, i)) for i in (1, 2, 3)] + [("needs", Update(i, n)) for i, n in ((2, 2), (3, 1))]
            await db.advance([*rows, ("claims", Update(7, 1)), ("claims", Update(7, 2))])
            assert await keys("granted") == {1, 3} and await keys("conflicted") == {2}
            assert not await keys("reserving") and not await keys("failed")
            # Without the conflict it keeps 3 out.
            await db.advance([("claims", Update(7, 2, -1))])
            assert await keys("granted") == {1}
            assert await keys("failed" if firm else "reserving") == {2, 3}

    asyncio.run(main())


def test_lost_reply_gives_the_room_back():
    """A hold with a timeout ends without any message, and the next request goes. Others stay."""

    async def scenario(desk):
        draw = [pool.take("A", 80)]
        desk.ask("lost", draw, wait=True, settles_on="done", timeout_ms=30)
        await desk.close(at=5)
        desk.ask("next", draw, wait=True, settles_on="done")
        assert set((await desk.close(at=6))[1]) == {"next"}
        await desk.db.advance([], 50)
        assert (await desk.db.peek("decided", 50, "next"))[0].value == ("granted", 35)
        # Next has no timeout, so only a reply can free its room.
        await desk.db.advance([], 10_000)
        assert await desk.db.peek("holds", 10_000, "next")

    run(scenario)


def test_timed_out_call_is_billed_its_estimate():
    """The call may have run, so its tokens stay spent. A reply at or after the timeout changes nothing."""
    tokens = Pool("tokens", limit=100, window_ms=50)
    running = Pool("running", limit=1, reusable=True)

    async def scenario(desk):
        def used():
            return tuple(desk.serial.balance(f"{k}/A", 0) for k in ("tokens", "running"))

        for name in ("tie", "late", "early"):
            start = desk.db.epoch + 1
            rules = [tokens.take("A", 20, estimate=True), running.take("A", 1)]
            desk.ask(name, rules, settles_on=("done", "expired"), timeout_ms=4)
            assert (await desk.close(at=start))[0][name] == "granted"
            before = used()[0] - 20
            assert used()[1] == 1
            if name == "early":
                desk.settle(name, "done", 3)
                await desk.close(at=start + 3)
                assert used() == (before + 3, 0)
                continue
            if name == "tie":
                desk.settle(name, "done", 3)
            await desk.close(at=start + 4)
            assert used() == (before + 20, 0)
            desk.settle(name, "done", 3)
            await desk.close(at=start + 5)
            assert used() == (before + 20, 0)

    run(scenario)


def test_timeout_needs_a_hold():
    draw = [pool.take("A", 1)]
    with pytest.raises(ValueError, match="only a held"):
        request("r", [strikes.add("A")], timeout_ms=5)
    with pytest.raises(ValueError, match="positive"):
        request("r", draw, settles_on="done", timeout_ms=0)


def test_deferral_bounds_how_many_can_pass():
    """Urgent work goes first, but only if it arrives before the time the batch job gives way to."""

    async def scenario(desk):
        for t in range(1, 41):
            for i in range(2):
                desk.ask(f"u{t}/{i}", [pool.take("A", 50)], wait=True, settles_on="done")
            if t == 5:
                desk.ask("batch", [pool.take("A", 50)], wait=True, defer_ms=10, settles_on="done")
            for name, (_, at) in list(desk.serial.decided.items()):
                if at == t - 2:
                    desk.settle(name, "done")
            await desk.close()
        batch = desk.serial.decided["batch"][1]
        # Everything that arrived before 15 went first, and nothing that arrived after it did.
        for name, (_, at) in desk.serial.decided.items():
            t = int(name[1:].split("/")[0]) if name != "batch" else 0
            assert name == "batch" or (at <= batch if t < 15 else at >= batch), name

    run(scenario)


def drive(serial, work, until):
    """Run requests of (arrival, name, takes, duration) through the interpreter alone."""
    ends = defaultdict(list)
    work = sorted(work)
    for t in range(1, until):
        while work and work[0][0] == t:
            _, name, takes, duration, options = work.pop(0)
            values = defaultdict(list)
            rules = [pool.take(k, n) for k, n in takes.items()]
            for channel, row in request(name, rules, wait=True, settles_on="done", **options):
                values[channel].append(row.value)
            defer, _, reserve, timeout = values["asks"][0]
            tests = [(kind, *v) for kind in ("fact", "account") for v in values[f"{kind}_terms"]]
            serial.asks[name] = defer, 0, tests, values["posts"], None if reserve < 0 else reserve, timeout
            ends[name] = duration
        done = [(k, "done", 0) for k, (_, at) in serial.decided.items() if at + ends[k] == t]
        serial.step(t, done)
    return {k: at for k, (_, at) in serial.decided.items()}


def test_later_requests_never_delay_an_earlier_one():
    """With immediate reservations, removing everyone behind a request leaves its grant time alone."""
    rng, delayed = Random(12), 0
    for _ in range(25):
        work = []
        for i in range(30):
            takes = {k: rng.choice([5, 10, 60, 90]) for k in rng.sample("XYZ", rng.randint(1, 2))}
            work.append((1 + i // 2, f"{i:02}", takes, rng.randint(1, 6)))
        for options, exact in (({}, True), ({"reserve_after_ms": None}, False)):
            rows = [(*w, options) for w in work]
            full = drive(Serial(), rows, 200)
            assert not exact or len(full) == 30
            for cut in (8, 15, 22):
                name = f"{cut:02}"
                alone = drive(Serial(), rows[: cut + 1], 200)
                if exact:
                    assert alone[name] == full[name]
                else:
                    delayed += alone[name] != full.get(name)
    # The same workloads without reservations do delay requests.
    assert delayed > 5


# General claims.


def test_random_policies_against_serial_execution():
    """Shared balances, holds, windows, waits, live prices and missing facts, over 150 cuts."""
    rng, view = Random(20), View("f")

    def pick(who, wait):
        """One rule. A failed test may count against somebody."""
        size, other = rng.randint(1, 4), rng.choice("xyz")
        # z is priced. A counter with the pool's name moves the same balance without a test.
        limit = rng.choice([4, "limit"])
        account = Pool("a", over=view, limit=limit, price="price" if who == "z" else None)
        match rng.randrange(5):
            case 0:
                return account.add(who, size)
            case 1:
                test = account.used(who) * rng.choice([1, 2]) >= account.used("x") + rng.randint(-5, 2)
                if rng.random() < 0.5:
                    return wait_for(test)
                rule = require(test)
            case 2 if who != "z":
                rule = account.take(who, view.live(who).size * size)
            case _:
                rule = account.take(who, size)
        if (wait and not isinstance(rule, Check)) or rng.random() < 0.5:
            return rule
        return rule.otherwise(Counter("a", window_ms=rng.randrange(4)).add(other, rng.randint(-2, 2)))

    async def scenario(desk):
        n = reserved = penalties = 0
        for t in range(1, 151):
            for field, values in (("price", (0, 1, 2, 3, 5)), ("size", (0, 1, 2, 3)), ("limit", (0, 3, 6, 9, 15))):
                for who in "xyz":
                    if rng.random() < 0.15:
                        desk.fact(f"f.{field}/{who}", rng.choice([None, *values, *values]))
            for _ in range(rng.randrange(6)):
                n += 1
                wait = rng.random() < 0.5
                rules = [pick(rng.choice("xyz"), wait) for _ in range(rng.randint(1, 3))]
                settles_on = rng.choice([(), "yes", ("yes", "no"), ("yes", "expired")])
                if settles_on and rng.random() < 0.6:
                    slots, wait = Pool("slots", limit=8, reusable=True), True
                    rules = [slots.take(k, rng.randint(1, 7)) for k in rng.sample("mn", rng.randint(1, 2))]
                desk.ask(
                    f"r{n}",
                    rules,
                    wait=wait,
                    deadline=t + rng.randint(0, 9) if rng.random() < 0.7 else 0,
                    defer_ms=rng.randrange(6),
                    reserve_after_ms=rng.choice([None, 0, 3]),
                    settles_on=settles_on,
                    timeout_ms=rng.choice([None, rng.randint(1, 12)]) if settles_on else None,
                )
            for name in [k for k in desk.serial.held if rng.random() < 0.3]:
                desk.settle(name, rng.choice(["yes", "no"]))
            for name in [k for k in desk.serial.asks if k not in desk.serial.decided and rng.random() < 0.05]:
                desk.withdraw(name)
            before = set(desk.serial.decided)
            await desk.close()
            reserved += len(desk.serial.reserving)
            penalties += sum(
                any(row.value[0] == "refuse" for channel, row in desk.rows[name] if channel == "posts")
                for name, (verdict, _) in desk.serial.decided.items()
                if verdict == "refused" and name not in before
            )
        assert reserved > 50 and penalties > 20
        kinds = Bag(v for v, _ in desk.serial.decided.values())
        assert min(kinds["granted"], kinds["refused"], kinds["expired"]) > 20, kinds

    run(scenario)


def test_every_outcome_keeps_the_promise():
    """A passing condition stays true however the outstanding holds turn out."""
    rng, checked = Random(3), 0
    for _ in range(2000):
        holds = [(rng.choice("ab"), rng.randint(-4, 4)) for _ in range(rng.randrange(6))]
        weights = {k: rng.choice([-2, -1, 0, 1, 2]) for k in "ab"}
        slack = rng.randint(-8, 8)
        worst = slack
        for account, n in holds:
            if (n < 0) == (weights[account] < 0):
                worst += weights[account] * n
        if worst > 0:
            continue
        checked += 1
        for kept in product((0, 1), repeat=len(holds)):
            assert slack + sum(k * weights[a] * n for k, (a, n) in zip(kept, holds, strict=True)) <= 0
    assert checked > 500


def test_policy_cannot_use_a_live_value():
    rate = rates.live("USD/EUR").rate
    with pytest.raises(TypeError, match="wait_for"):
        assert wallet.left("ann") >= 3
    with pytest.raises(TypeError, match="whole number"):
        rate * rate  # ty: ignore[unsupported-operator]
    assert isinstance(rate <= 3, Test)


def test_rules_that_make_no_sense():
    with pytest.raises(TypeError, match="yield require"):
        request("r", [wallet.left("ann") >= 3])  # ty: ignore[invalid-argument-type]
    with pytest.raises(ValueError, match="never fails"):
        wait_for(wallet.left("ann") >= 3).otherwise(strikes.add("ann"))
    with pytest.raises(ValueError, match="never fails"):
        request("r", [wallet.take("ann", 3).otherwise(strikes.add("ann"))], wait=True)
    with pytest.raises(ValueError, match="otherwise"):
        wallet.take("ann", 3).otherwise(wallet.take("bob", 3))  # ty: ignore[invalid-argument-type]
    with pytest.raises(ValueError, match="come back"):
        request("r", [pool.take("A", 1)])
    with pytest.raises(ValueError, match="positive"):
        wallet.add("ann", -3)
    with pytest.raises(ValueError, match="needs a view"):
        Pool("room", limit="ceiling")


# The installed functions, reproduced by the new one.

BOTH = source("types", "functions/totals", "functions/admission", "functions/budgets", "functions/competition")


def test_contains_installed_booking_order():
    """The same winners and payers as admit_ordered, including conflicting keys and reviews."""
    program = BOTH + (ROOT / "decide.ddp").read_text() + (ROOT / "parity_order.ddp").read_text()

    async def main():
        rng = Random(42)
        async with server(program, ("possible", "claims", "absence", "priced", "room")) as db:
            before = []
            for _ in range(60):
                rooms = {("seats", k): rng.randrange(-2, 10) for k in "xy"}
                prices = {k: rng.randint(1, 3) for k in rooms}
                rows = [("room", Update(k, v)) for k, v in rooms.items()]
                for ticket in range(1, 13):
                    rows.append(("possible", Update(ticket)))
                    rows.extend(("claims", Update(("book", k), ticket)) for k in rng.sample("ABCDEFGHIJKLMN", 2))
                    if rng.random() < 0.3:
                        rows.append(("absence", Update(("book", rng.choice("AB")), ticket)))
                    pending = rng.randrange(2)
                    for lane in rng.sample(list(rooms), rng.randint(1, 2)):
                        debit, credit, price = rng.randrange(4), rng.randrange(3), prices[lane]
                        row = (lane, debit * price, debit - credit, pending, price, rooms[lane])
                        rows.append(("priced", Update(ticket, row)))
                await db.advance([(c, Update(u.key, u.value, -1)) for c, u in before] + rows)
                before = rows
                for old, new in (("winners", "decided"), ("paying", "granted")):
                    a, b = await db.peek(old, db.epoch), await db.peek(new, db.epoch)
                    assert set(a) == set(b)

    asyncio.run(main())


def test_starts_every_call_the_budget_race_starts():
    """Without reservations, ordered grants include each winner of the lane race and fill the room it leaves."""
    tokens = [Pool(f"b{i}", limit=100, window_ms=20) for i in range(3)]
    # A counter with the same name fills the pool without a test, even past its limit.
    fill = [Counter(f"b{i}", window_ms=1) for i in range(3)]
    program = BOTH + (ROOT / "parity_budget.ddp").read_text()

    async def main():
        rng, extra = Random(8), 0
        async with server(program, ("requested", "charged")) as old, server(LEDGER, INPUTS) as new:
            before = []
            for t in range(1, 61):
                used = {i: rng.randrange(0, 110) for i in range(3)}
                rows_old = [("charged", Update((i, t), (i, n))) for i, n in used.items() if n]
                rows_new = [("facts", Update(UNIT, 1))]
                for i, n in used.items():
                    rows_new.extend(request(f"{t}/used{i}", [fill[i].add("k", n)]))
                for r in range(6):
                    lanes = {i: rng.randint(1, 70) for i in rng.sample(range(3), rng.randint(1, 2))}
                    rows_old.extend(("requested", Update(f"{t}/r{r}", (i, n))) for i, n in lanes.items())
                    rules = [tokens[i].take("k", n) for i, n in lanes.items()]
                    rows_new.extend(
                        request(f"{t}/r{r}", rules, wait=True, defer_ms=1, settles_on="done", reserve_after_ms=None)
                    )
                at = t * 100
                await old.advance([(c, Update(u.key, u.value, -1)) for c, u in before] + rows_old, at)
                await new.advance(rows_new, at)
                before = rows_old
                # Clear this case so the next one starts with only its own charges.
                granted = {u.key for u in await new.peek("decided", at) if str(u.key).startswith(f"{t}/r")}
                clear = [r for k in granted for r in pulse("settled", k, ("skip", 0), at + 1)]
                await new.advance(clear + [(c, Update(u.key, u.value, -1)) for c, u in rows_new], at + 1)
                started = {u.key for u in await old.peek("selected", at)}
                assert started <= granted
                extra += len(granted - started)
        assert extra > 20

    asyncio.run(main())
