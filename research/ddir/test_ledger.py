"""Policies the installed admission rules cannot state, and proofs that they contain the old ones."""

import asyncio
from collections import Counter, defaultdict
from itertools import product
from random import Random

import pytest

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.programs import source
from mz_workflows.runtime.server import pulse, server

from .ledger import INPUTS, LEDGER, UNIT, USAGE, Account, Condition, compile, fact
from .probes import ROOT


class Serial:
    """Interpret the same rows one request at a time with exact balances."""

    def __init__(self):
        self.facts, self.asks = {UNIT: 1}, {}
        self.booked, self.timed, self.held, self.later = Counter(), [], {}, {}
        self.places, self.ends = {}, {}
        self.decided, self.arrived, self.reserving = {}, {}, set()

    def balance(self, account, side, lasting=False):
        """The high side is 0 and the low side is 1. Lasting ignores all temporary use."""
        total = 0
        units = Counter(self.booked)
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
            for e, account, n, rate, _, lasts in self.later.pop(name, ()):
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
            _, until, terms, posts, reserve, timeout = self.asks[name]
            if until and now >= until:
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
                    legs = [(a, n * self.facts[rate]) for e, a, n, rate, _, _ in posts if e in ("held", "grant")]
                    self.places[name] = legs
                continue
            event = "refuse" if failed else "grant"
            self.decided[name] = "refused" if failed else "granted", now
            for e, account, n, rate, live, lasts in posts:
                fixed = n if live or rate == USAGE else n * self.facts[rate]
                if e == event:
                    self.post(account, rate if live else UNIT, fixed, lasts, now)
                elif not failed and e == "held":
                    self.held.setdefault(name, []).append((account, fixed))
                    if timeout:
                        self.ends[name] = now + timeout
                elif not failed and e not in ("grant", "refuse"):
                    kept = rate if live or rate == USAGE else UNIT
                    self.later.setdefault(name, []).append((e, account, fixed, kept, live, lasts))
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

    def ask(self, name, policy, **options):
        rows = compile(name, policy, **options)
        self.rows[name] = rows
        self.pending.extend(rows)
        values = defaultdict(list)
        for channel, row in rows:
            assert isinstance(row.value, tuple)
            values[channel].append(row.value)
        [(patience, until, reserve, timeout)] = values["asks"]
        terms = [(kind, *v) for kind in ("fact", "account") for v in values[f"{kind}_terms"]]
        self.serial.asks[name] = patience, until, terms, values["posts"], None if reserve < 0 else reserve, timeout

    def withdraw(self, name):
        self.pending.extend((ch, Update(u.key, u.value, -1)) for ch, u in self.rows.pop(name))
        del self.serial.asks[name]

    def settle(self, name, event, usage=0):
        self.settlements.append((name, event, usage))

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


def test_debits_and_deposits():
    """A debit bounces if it arrives before the deposit that covers it."""
    funds = Account("funds", limit=lambda who: fact("deposits", who))

    async def scenario(desk):
        desk.fact("deposits/ann", 5)
        desk.ask("early", [funds.draw("ann", 7)])
        assert (await desk.close())[0] == {"early": "refused"}
        desk.fact("deposits/ann", 15)
        desk.ask("later", [funds.draw("ann", 7)])
        assert (await desk.close())[0]["later"] == "granted"

    run(scenario)


def test_waiting_request_uses_a_credit_from_the_same_cut():
    funds = Account("funds", limit=lambda who: 0)

    async def scenario(desk):
        desk.ask("deposit", [funds.credit("ann", 7)])
        desk.ask("pay", [funds.draw("ann", 7, wait=True)], patience=1)
        assert (await desk.close())[0] == {"deposit": "granted", "pay": "granted"}

    run(scenario)


wallet = Account("wallet", limit=lambda who: 0)
strikes = Account("strikes")


def test_refusal_counts_for_the_next_request_in_the_same_cut():
    async def scenario(desk):
        guarded = [strikes["ann"] <= 0, strikes.post("ann", 1, on="refuse", lasts=10)]
        desk.ask("bounces", [wallet.draw("ann", 7), *guarded])
        desk.ask("next", guarded, patience=1)
        assert (await desk.close())[0] == {"bounces": "refused", "next": "refused"}

    run(scenario)


def transfer(legs, currency, *, ceiling=None, wait=False):
    """Legs are whole units of the transaction currency. Negative legs draw."""
    if sum(n for _, _, n in legs):
        raise ValueError("a transfer must sum to zero in its own currency")
    for who, native, n in legs:
        cents = fact("fx", f"{currency}/{native}") * abs(n)
        yield wallet.draw(who, cents, wait=wait) if n < 0 else wallet.credit(who, cents)
        if n < 0:
            yield strikes[who] <= 0
            yield strikes.post(who, 1, on="refuse", lasts=10)
            if ceiling is not None:
                yield (cents <= ceiling).or_wait()


def deposit(who, cents):
    yield wallet.credit(who, cents)


def test_transaction_across_currencies():
    """Two payers and one payee at live rates. One short wallet vetoes every leg."""

    async def scenario(desk):
        for pair, rate in (("USD/USD", 100), ("USD/EUR", 90), ("USD/GBP", 80)):
            desk.fact(f"fx/{pair}", rate)
        desk.ask("d1", deposit("ann", 1000), patience=0)
        desk.ask("d2", deposit("bob", 300), patience=0)
        legs = [("ann", "USD", -5), ("bob", "EUR", -4), ("cat", "GBP", 9)]
        desk.ask("t1", transfer(legs, "USD"), patience=1)
        decided, _ = await desk.close()
        assert decided["t1"] == "refused"
        assert desk.serial.balance("wallet/ann", 0) == -1000

        # A smaller split fits. A missing quote leaves the last transfer undecided.
        legs = [("ann", "USD", -6), ("cat", "GBP", 6)]
        desk.ask("t2", transfer(legs, "USD"), patience=1)
        desk.ask("t3", transfer([("dan", "JPY", -1), ("cat", "GBP", 1)], "USD"), patience=1)
        # The refusal at the previous cut gave Ann a strike, so t2 is refused too.
        decided, _ = await desk.close()
        assert decided["t2"] == "refused" and "t3" not in decided

        # The cooldown ends by itself.
        desk.ask("t4", transfer(legs, "USD"), patience=1)
        decided, _ = await desk.close(at=30)
        assert decided["t4"] == "granted"
        assert desk.serial.balance("wallet/ann", 0) == -400
        assert desk.serial.balance("wallet/cat", 0) == -480

    run(scenario)


def test_standing_instruction_catches_one_good_quote():
    """Pay Carol 100 pounds when it costs me at most 120 euros."""

    async def scenario(desk):
        desk.fact("fx/GBP/GBP", 100)
        desk.fact("fx/GBP/EUR", 125)
        desk.ask("seed", deposit("me", 20000))
        pay = transfer([("me", "EUR", -100), ("carol", "GBP", 100)], "GBP", ceiling=12000, wait=True)
        desk.ask("pay", pay, patience=1, until=50)
        _, waiting = await desk.close()
        assert list(waiting["pay"].values()) == [500]
        desk.fact("fx/GBP/EUR", 119)
        assert (await desk.close())[0]["pay"] == "granted"
        desk.fact("fx/GBP/EUR", 130)
        await desk.close()
        # The wallet keeps the rate of the cut that paid.
        assert desk.serial.balance("wallet/me", 0) == -20000 + 11900

    run(scenario)


# Rules the engine has today, as policies over the same balances.


def test_rolling_budget():
    """The walkthrough in budgets.ddp. Reserve 60, report 35, expire 20 later."""
    tokens = Account("tokens", limit=lambda who: 100, window=20, metered=True)

    async def scenario(desk):
        desk.ask("first", [tokens.draw("A", 60, wait=True)], on="done")
        await desk.close(at=7)
        desk.ask("second", [tokens.draw("A", 50, wait=True)], patience=1, on="done")
        assert (await desk.close(at=8))[1] == {"second": {0: 10}}
        desk.settle("first", "done", 35)
        assert (await desk.close(at=12))[0]["second"] == "granted"
        # A skipped call pays nothing. The charge from 12 is still there at 31.
        desk.settle("second", "skip")
        desk.ask("third", [tokens.draw("A", 70, wait=True)], on="done")
        assert (await desk.close(at=31))[1] == {"third": {0: 5}}
        # No message arrives at 32. Closing 40 still decides at 32.
        await desk.db.advance([], 40)
        assert (await desk.db.peek("decided", 40, "third"))[0].value == ("granted", 32)

    run(scenario)


def test_limits_can_be_combined():
    """A call needs a token budget, a slot and an open circuit breaker in one decision."""
    tokens = Account("tokens", limit=lambda who: fact("plan", who), window=50, metered=True)
    running = Account("running", limit=lambda who: 2, temporary=True)
    failures = Account("failures")

    def call(who, n):
        yield tokens.draw(who, n, wait=True)
        yield running.draw(who, 1, wait=True)
        yield (failures[who] <= 1).or_wait()
        yield failures.post(who, 1, on="failed", lasts=10)

    async def scenario(desk):
        desk.fact("plan/A", 100)
        for i in range(3):
            desk.ask(f"c{i}", call("A", 10), patience=i, on=("done", "failed"))
        assert (await desk.close(at=1))[1] == {"c2": {2: 1}}
        # A slot returns with either outcome. Two failures open the breaker.
        desk.settle("c0", "failed", 4)
        desk.settle("c1", "failed", 7)
        assert (await desk.close(at=2))[1] == {"c2": {0: 1}}
        assert (await desk.close(at=12))[0]["c2"] == "granted"
        # A successful call also returns its slot. All reported tokens stay on the bill.
        desk.settle("c2", "done", 9)
        await desk.close(at=13)
        assert desk.serial.balance("running/A", 0) == 0
        assert desk.serial.balance("tokens/A", 0) == 20

    run(scenario)


def test_trading_desk():
    """The exposure table in the standing decisions study, with a review hold and a price move."""
    room = Account("room", limit=lambda side: 100, price=lambda side: fact("price", "ABC"))

    def order(shares, side="buy"):
        other = "sell" if side == "buy" else "buy"
        yield room.draw(side, shares)
        yield room.credit(other, shares)

    async def scenario(desk):
        def available():
            return tuple(100 - desk.serial.balance(f"room/{side}", 0) for side in ("buy", "sell"))

        desk.fact("price/ABC", 1)
        desk.ask("A", order(20))
        await desk.close()
        assert available() == (80, 120)
        desk.ask("B", order(50), on="approved")
        await desk.close()
        assert available() == (30, 120)
        desk.fact("price/ABC", 2)
        await desk.close()
        assert available() == (10, 140)
        desk.settle("B", "approved")
        await desk.close()
        assert available() == (-40, 240)
        desk.ask("C", order(1))
        assert (await desk.close())[0]["C"] == "refused"
        desk.ask("D", order(25, "sell"), on="approved")
        await desk.close()
        assert available() == (-40, 190)
        desk.settle("D", "expired")
        await desk.close()
        assert available() == (-40, 240)

    run(scenario)


# Conditions that no single limit can state.


def test_incompatible_cargo():
    """Food and chemicals never share a trailer, even when both arrive in one cut."""
    aboard = Account("aboard")

    def load(trailer, kind):
        other = {"food": "chemical", "chemical": "food"}[kind]
        yield aboard[f"{trailer}/{other}"] <= 0
        yield aboard.post(f"{trailer}/{kind}", 1)

    async def scenario(desk):
        for i, kind in enumerate(("food", "chemical", "food")):
            desk.ask(f"l{i}", load("T", kind), patience=i, on="departed" if i == 0 else ())
        assert (await desk.close())[0] == {"l0": "granted", "l1": "refused", "l2": "granted"}

    run(scenario)


def test_quorum_counts_only_final_signatures():
    """A signature that could still be withdrawn does not authorize anyone else."""
    signed = Account("signed")

    async def scenario(desk):
        desk.ask("s1", [signed.post("contract", 1)])
        desk.ask("s2", [signed.post("contract", 1)], on="confirmed")
        desk.ask("pay", [(signed["contract"] >= 2).or_wait()], patience=1)
        assert (await desk.close())[1] == {"pay": {0: 1}}
        desk.settle("s2", "confirmed")
        assert (await desk.close())[0]["pay"] == "granted"

    run(scenario)


def test_ratio_between_accounts():
    """Lend at most ten times the reserves, and never let one borrower pass a fifth of the book."""
    loans, reserves = Account("loans"), Account("reserves")

    def lend(who, n):
        yield loans["all"] + n <= reserves["all"] * 10
        yield (loans[who] + n) * 5 <= loans["all"] + n
        yield loans.post("all", n)
        yield loans.post(who, n)

    async def scenario(desk):
        desk.ask("r", [reserves.post("all", 10), loans.post("all", 50)])
        desk.ask("big", lend("ann", 20), patience=1)
        desk.ask("fits", lend("ann", 10), patience=2)
        desk.ask("over", lend("bob", 45), patience=3)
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
    """Aligned blocks turn interval overlap into a few balances."""
    own, inside = Account("own"), Account("inside")

    def book(room, start, end, size=1 << 10):
        for at, width in spans(start, end, size):
            block = f"{room}/{width}/{at}"
            yield own[block] + inside[block] <= 0
            yield own.post(block, 1)
            while width < size:
                width *= 2
                at -= at % width
                parent = f"{room}/{width}/{at}"
                yield own[parent] <= 0
                yield inside.post(parent, 1)

    async def scenario(desk):
        rng, booked = Random(5), []
        asks = [(9, 11), (10, 12), (11, 12)] + [(s := rng.randrange(200), s + rng.randint(1, 30)) for _ in range(40)]
        for cut in range(0, len(asks), 9):
            batch = list(enumerate(asks))[cut : cut + 9]
            for i, (start, end) in batch:
                desk.ask(f"m{i:03}", book("dock", start, end), patience=i)
            decided, _ = await desk.close()
            for i, (start, end) in batch:
                free = all(end <= s or e <= start for s, e in booked)
                assert (decided[f"m{i:03}"] == "granted") == free
                if free:
                    booked.append((start, end))

    run(scenario)


# Waiting without starving.

pool = Account("pool", limit=lambda k: 100, temporary=True)


def test_large_request_is_not_starved():
    """Calls of 10 always overlap. Eighty units only come free if the large request reserves them."""

    async def attempt(reserve_after):
        async with server(LEDGER, INPUTS) as db:
            desk = Desk(db)
            for t in range(1, 61):
                desk.ask(f"s{t}", [pool.draw("A", 10, wait=True)], on="done", reserve_after=reserve_after)
                if t == 11:
                    desk.ask("large", [pool.draw("A", 80, wait=True)], on="done", reserve_after=reserve_after)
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
    account = Account("pool", limit=lambda k: fact("limit", k), temporary=True)

    async def scenario(desk):
        desk.fact("limit/A", 100)
        desk.ask("first", [account.draw("A", 60, wait=True)], on="done")
        await desk.close()
        desk.ask("huge", [account.draw("A", 150, wait=True)], on="done", reserve_after=0)
        desk.ask("small", [account.draw("A", 10, wait=True)], on="done", patience=1)
        decided, _ = await desk.close()
        assert decided["small"] == "granted" and not desk.serial.reserving
        desk.fact("limit/A", 200)
        desk.ask("next", [account.draw("A", 20, wait=True)], on="done")
        _, waiting = await desk.close()
        assert set(waiting) == {"huge", "next"} and desk.serial.reserving == {"huge", "next"}
        desk.settle("first", "done")
        assert (await desk.close())[0]["huge"] == "granted"

    run(scenario)


def test_standing_order_reserves_only_at_its_price():
    """Waiting for a better price is not a reason to hold money. Waiting for money is."""

    async def scenario(desk):
        desk.ask("busy", [pool.draw("me", 50, wait=True)], on="done")
        await desk.close()
        order = [(fact("price", "x") <= 5).or_wait(), pool.draw("me", 80, wait=True)]
        desk.fact("price/x", 9)
        desk.ask("order", order, on="done", reserve_after=0)
        desk.ask("small", [pool.draw("me", 10, wait=True)], on="done", patience=1)
        assert (await desk.close())[0]["small"] == "granted"
        assert not desk.serial.reserving
        desk.fact("price/x", 5)
        desk.ask("other", [pool.draw("me", 10, wait=True)], on="done")
        await desk.close()
        assert desk.serial.reserving == {"order", "other"} and "other" not in desk.serial.decided

    run(scenario)


def test_opposite_reservations_do_not_deadlock():
    """Two requests want both accounts. Only the later one yields."""

    async def scenario(desk):
        desk.ask("x", [pool.draw("X", 100, wait=True)], on="done")
        desk.ask("y", [pool.draw("Y", 100, wait=True)], on="done")
        await desk.close()
        for name, order in (("a", "XY"), ("b", "YX")):
            desk.ask(name, [pool.draw(k, 60, wait=True) for k in order], on="done", reserve_after=0)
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
    tokens = Account("tokens", limit=lambda k: 100, window=20, metered=True)

    async def scenario(desk):
        for t in range(1, 40):
            desk.ask(f"s{t:02}", [tokens.draw("A", 10, wait=True)], on="done", reserve_after=0)
            if t == 10:
                desk.ask("large", [tokens.draw("A", 90, wait=True)], on="done", reserve_after=0)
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
        draw = [pool.draw("A", 60, wait=True)]
        desk.ask("busy", draw, on="done")
        await desk.close()
        desk.ask("a", draw, on="done")
        desk.ask("b", draw, on="done")
        await desk.close()
        desk.withdraw("b")
        desk.ask("b", [pool.draw("A", 70, wait=True)], on="done")
        desk.withdraw("a")
        await desk.close()
        desk.ask("a", draw, on="done")
        await desk.close()
        assert desk.serial.arrived["b"] < desk.serial.arrived["a"]
        desk.settle("busy", "done")
        decided, waiting = await desk.close()
        assert decided["b"] == "granted" and set(waiting) == {"a"}

    run(scenario)


def test_conflicted_request_holds_no_place():
    """A request that must start over cannot keep others out. One unit is free and one is lent."""
    program = """
    let asks = input "asks" : (int, int);
    let claims = input "claims" : (int, int);
    let needs = input "needs" : (int, int);
    let answer = call decide {
        asks = asks, blocked = asks | filter((_, _) -> 0) | map((i, _) -> (i, ())),
        facts = asks | map((_, _) -> (0, 1)) | distinct,
        balances = asks | map((_, _) -> ((0, 0), 1)) | distinct,
        fact_terms = needs | map((i, _) -> (i, (0, 0, 0, -2))) + (needs | map((i, n) -> (i, (0, 0, 0, n)))),
        account_terms = needs | map((i, _) -> (i, (0, 0, 0, 1))),
        moves = (needs | map((i, n) -> (i, (0, 0, 0, n)))) + (needs | map((i, n) -> (i, (2, 0, 0, n)))),
        claims = claims, absence = claims | filter((_, _) -> 0),
        patient = asks | map((i, _) -> (i, ())), lasting = asks | filter((_, _) -> 0)
    };
    output "granted" = answer::granted;
    output "conflicted" = answer::conflicted;
    output "reserving" = answer::reserving;
    """

    async def main():
        async with server((ROOT / "decide.ddp").read_text() + program, ("asks", "claims", "needs")) as db:
            # 1 binds key 7. 2 wants two units and the same key. 3 wants the free unit.
            rows = [("asks", Update(i, i)) for i in (1, 2, 3)] + [("needs", Update(i, n)) for i, n in ((2, 2), (3, 1))]
            await db.advance([*rows, ("claims", Update(7, 1)), ("claims", Update(7, 2))])
            assert {r.key for r in await db.peek("granted", 1)} == {1, 3}
            assert {r.key for r in await db.peek("conflicted", 1)} == {2}
            assert not await db.peek("reserving", 1)
            # Without the conflict its reservation keeps 3 out.
            await db.advance([("claims", Update(7, 2, -1))])
            assert {r.key for r in await db.peek("granted", 2)} == {1}
            assert {r.key for r in await db.peek("reserving", 2)} == {2, 3}

    asyncio.run(main())


def test_lost_reply_gives_the_room_back():
    """A hold with a timeout ends without any message, and the next request goes. Others stay."""

    async def scenario(desk):
        draw = [pool.draw("A", 80, wait=True)]
        desk.ask("lost", draw, on="done", timeout=30)
        await desk.close(at=5)
        desk.ask("next", draw, on="done")
        assert set((await desk.close(at=6))[1]) == {"next"}
        await desk.db.advance([], 50)
        assert (await desk.db.peek("decided", 50, "next"))[0].value == ("granted", 35)
        # Next has no timeout, so only a reply can free its room.
        await desk.db.advance([], 10_000)
        assert await desk.db.peek("holds", 10_000, "next")

    run(scenario)


def test_timed_out_call_is_billed_its_estimate():
    """The call may have run, so its tokens stay spent. A reply at or after the timeout changes nothing."""
    tokens = Account("tokens", limit=lambda k: 100, window=50, metered=True)
    running = Account("running", limit=lambda k: 1, temporary=True)

    async def scenario(desk):
        def used():
            return tuple(desk.serial.balance(f"{k}/A", 0) for k in ("tokens", "running"))

        for name in ("tie", "late", "early"):
            start = desk.db.epoch + 1
            desk.ask(name, [tokens.draw("A", 20), running.draw("A", 1)], on=("done", "expired"), timeout=4)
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
    draw = [pool.draw("A", 1)]
    with pytest.raises(ValueError, match="only a hold"):
        compile("r", [Account("a").post("A", 1)], timeout=5)
    with pytest.raises(ValueError, match="positive"):
        compile("r", draw, on="done", timeout=0)


def test_patience_bounds_how_many_can_pass():
    """Urgent work goes first, but only if it arrives within the batch job's patience."""

    async def scenario(desk):
        for t in range(1, 41):
            for i in range(2):
                desk.ask(f"u{t}/{i}", [pool.draw("A", 50, wait=True)], on="done", reserve_after=0)
            if t == 5:
                desk.ask("batch", [pool.draw("A", 50, wait=True)], patience=10, on="done", reserve_after=0)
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
    """Run requests of (arrival, name, draws, duration) through the interpreter alone."""
    ends = defaultdict(list)
    work = sorted(work)
    for t in range(1, until):
        while work and work[0][0] == t:
            _, name, draws, duration, options = work.pop(0)
            values = defaultdict(list)
            terms = [pool.draw(k, n, wait=True) for k, n in draws.items()]
            for channel, row in compile(name, terms, on="done", **options):
                values[channel].append(row.value)
            patience, _, reserve, timeout = values["asks"][0]
            tests = [(kind, *v) for kind in ("fact", "account") for v in values[f"{kind}_terms"]]
            serial.asks[name] = patience, 0, tests, values["posts"], None if reserve < 0 else reserve, timeout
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
            draws = {k: rng.choice([5, 10, 60, 90]) for k in rng.sample("XYZ", rng.randint(1, 2))}
            work.append((1 + i // 2, f"{i:02}", draws, rng.randint(1, 6)))
        for options, exact in (({}, True), ({"reserve_after": None}, False)):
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
    rng = Random(20)

    async def scenario(desk):
        n = reserved = 0
        for t in range(1, 151):
            for f in ("p", "q", "r"):
                if rng.random() < 0.2:
                    desk.fact(f"f/{f}", rng.choice([None, 0, 1, 2, 3, 5]))
            for _ in range(rng.randrange(6)):
                n += 1
                terms = []
                for _ in range(rng.randint(1, 3)):
                    who = rng.choice("xyz")
                    price = (lambda k: fact("f", "p")) if who == "z" else None
                    account = Account("a", limit=lambda k: rng.choice([4, fact("f", "q") * 3]), price=price)
                    size = rng.randint(1, 4)
                    match rng.randrange(6):
                        case 0:
                            terms.append(account.credit(who, size))
                        case 1:
                            test = account[who] * rng.choice([1, 2]) >= account["x"] + rng.randint(-5, 2)
                            terms.append(rng.choice([test, test.or_wait()]))
                        case 2:
                            terms.append(account.post(who, rng.randint(-2, 2), on="refuse", lasts=rng.randrange(4)))
                        case 3 if who != "z":
                            terms.append(account.draw(who, fact("f", "r") * size, wait=rng.random() < 0.5))
                        case _:
                            terms.append(account.draw(who, size, wait=rng.random() < 0.5))
                until = t + rng.randint(0, 9) if rng.random() < 0.7 else 0
                on = rng.choice([(), "yes", ("yes", "no"), ("yes", "expired")])
                if on and rng.random() < 0.6:
                    slots = Account("slots", limit=lambda k: 8, temporary=True)
                    terms = [slots.draw(k, rng.randint(1, 7), wait=True) for k in rng.sample("mn", rng.randint(1, 2))]
                reserve = rng.choice([None, 0, 3])
                desk.ask(
                    f"r{n}",
                    terms,
                    patience=rng.randrange(6),
                    on=on,
                    until=until,
                    reserve_after=reserve,
                    timeout=rng.choice([None, rng.randint(1, 12)]) if on else None,
                )
            for name in [k for k in desk.serial.held if rng.random() < 0.3]:
                desk.settle(name, rng.choice(["yes", "no"]))
            for name in [k for k in desk.serial.asks if k not in desk.serial.decided and rng.random() < 0.05]:
                desk.withdraw(name)
            await desk.close()
            reserved += len(desk.serial.reserving)
        assert reserved > 50
        kinds = Counter(v for v, _ in desk.serial.decided.values())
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


def test_policy_cannot_branch_on_a_live_value():
    with pytest.raises(TypeError):
        assert wallet["ann"] <= 3
    with pytest.raises(TypeError):
        fact("fx", "a") * fact("fx", "b")  # ty: ignore[unsupported-operator]
    assert isinstance(fact("fx", "a") <= 3, Condition)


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
    tokens = [Account(f"b{i}", limit=lambda k: 100, window=20) for i in range(3)]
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
                    rows_new.extend(compile(f"{t}/used{i}", [tokens[i].post("k", n, lasts=1)], patience=0))
                for r in range(6):
                    lanes = {i: rng.randint(1, 70) for i in rng.sample(range(3), rng.randint(1, 2))}
                    rows_old.extend(("requested", Update(f"{t}/r{r}", (i, n))) for i, n in lanes.items())
                    draws = [tokens[i].draw("k", n, wait=True) for i, n in lanes.items()]
                    rows_new.extend(compile(f"{t}/r{r}", draws, patience=1, on="done", reserve_after=None))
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
