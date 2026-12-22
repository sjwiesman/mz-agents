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
        self.decided = {}

    def balance(self, account, side):
        total = 0
        units = Counter(self.booked)
        for a, rate, n, _ in self.timed:
            units[a, rate] += n
        for (a, rate), n in units.items():
            if a == account and n:
                if rate not in self.facts:
                    return None
                total += n * self.facts[rate]
        holds = (n for legs in self.held.values() for a, n in legs if a == account)
        return total + sum(n for n in holds if (n < 0) == side)

    def post(self, account, rate, n, lasts, now):
        if lasts:
            self.timed.append((account, rate, n, now + lasts))
        else:
            self.booked[account, rate] += n

    def step(self, now, settled=()):
        for name, event, usage in settled:
            self.held.pop(name, None)
            for e, account, n, rate, _, lasts in self.later.pop(name, ()):
                if e == event:
                    metered = rate == USAGE
                    self.post(account, UNIT if metered else rate, n * usage if metered else n, lasts, now)
        self.timed = [row for row in self.timed if row[3] > now]
        waiting, unknown = {}, set()
        for name, (_, until, terms, posts) in sorted(self.asks.items(), key=lambda kv: (kv[1][0], kv[0])):
            if name in self.decided:
                continue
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
                continue
            event = "refuse" if failed else "grant"
            self.decided[name] = "refused" if failed else "granted", now
            for e, account, n, rate, live, lasts in posts:
                fixed = n if live or rate == USAGE else n * self.facts[rate]
                if e == event:
                    self.post(account, rate if live else UNIT, fixed, lasts, now)
                elif not failed and e == "held":
                    self.held.setdefault(name, []).append((account, fixed))
                elif not failed and e not in ("grant", "refuse"):
                    kept = rate if live or rate == USAGE else UNIT
                    self.later.setdefault(name, []).append((e, account, fixed, kept, live, lasts))
        return waiting, unknown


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
        [(order, until)] = values["asks"]
        terms = [(kind, *v) for kind in ("fact", "account") for v in values[f"{kind}_terms"]]
        self.serial.asks[name] = order, until, terms, values["posts"]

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


wallet = Account("wallet", limit=lambda who: 0)
strikes = Account("strikes")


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
        desk.ask("d1", deposit("ann", 1000), priority=0)
        desk.ask("d2", deposit("bob", 300), priority=0)
        legs = [("ann", "USD", -5), ("bob", "EUR", -4), ("cat", "GBP", 9)]
        desk.ask("t1", transfer(legs, "USD"), priority=1)
        decided, _ = await desk.close()
        assert decided["t1"] == "refused"
        assert desk.serial.balance("wallet/ann", 0) == -1000

        # A smaller split fits. A missing quote leaves the last transfer undecided.
        legs = [("ann", "USD", -6), ("cat", "GBP", 6)]
        desk.ask("t2", transfer(legs, "USD"), priority=1)
        desk.ask("t3", transfer([("dan", "JPY", -1), ("cat", "GBP", 1)], "USD"), priority=1)
        # The refusal at the previous cut gave Ann a strike, so t2 is refused too.
        decided, _ = await desk.close()
        assert decided["t2"] == "refused" and "t3" not in decided

        # The cooldown ends by itself.
        desk.ask("t4", transfer(legs, "USD"), priority=1)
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
        desk.ask("pay", pay, priority=1, until=50)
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
        desk.ask("second", [tokens.draw("A", 50, wait=True)], priority=1, on="done")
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
    running = Account("running", limit=lambda who: 2)
    failures = Account("failures")

    def call(who, n):
        yield tokens.draw(who, n, wait=True)
        yield running.draw(who, 1, wait=True)
        yield (failures[who] <= 1).or_wait()
        yield failures.post(who, 1, on="failed", lasts=10)

    async def scenario(desk):
        desk.fact("plan/A", 100)
        for i in range(3):
            desk.ask(f"c{i}", call("A", 10), priority=i, on="done")
        assert (await desk.close(at=1))[1] == {"c2": {2: 1}}
        # A slot returns with either outcome. Two failures open the breaker.
        desk.settle("c0", "failed")
        desk.settle("c1", "failed")
        assert (await desk.close(at=2))[1] == {"c2": {0: 1}}
        assert (await desk.close(at=12))[0]["c2"] == "granted"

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
            desk.ask(f"l{i}", load("T", kind), priority=i, on="departed" if i == 0 else "")
        assert (await desk.close())[0] == {"l0": "granted", "l1": "refused", "l2": "granted"}

    run(scenario)


def test_quorum_counts_only_final_signatures():
    """A signature that could still be withdrawn does not authorize anyone else."""
    signed = Account("signed")

    async def scenario(desk):
        desk.ask("s1", [signed.post("contract", 1)])
        desk.ask("s2", [signed.post("contract", 1)], on="confirmed")
        desk.ask("pay", [(signed["contract"] >= 2).or_wait()], priority=1)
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
        desk.ask("big", lend("ann", 20), priority=1)
        desk.ask("fits", lend("ann", 10), priority=2)
        desk.ask("over", lend("bob", 45), priority=3)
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
                desk.ask(f"m{i:03}", book("dock", start, end), priority=i)
            decided, _ = await desk.close()
            for i, (start, end) in batch:
                free = all(end <= s or e <= start for s, e in booked)
                assert (decided[f"m{i:03}"] == "granted") == free
                if free:
                    booked.append((start, end))

    run(scenario)


# General claims.


def test_random_policies_against_serial_execution():
    """Shared balances, holds, windows, waits, live prices and missing facts, over 150 cuts."""
    rng = Random(20)

    async def scenario(desk):
        n = 0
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
                options = {"until": t + rng.randint(0, 9)} if rng.random() < 0.7 else {}
                on = rng.choice(["", "", "yes"])
                desk.ask(f"r{n}", terms, priority=rng.randrange(3), on=on, **options)
            for name in [k for k in desk.serial.held if rng.random() < 0.3]:
                desk.settle(name, rng.choice(["yes", "no"]))
            for name in [k for k in desk.serial.asks if k not in desk.serial.decided and rng.random() < 0.05]:
                desk.withdraw(name)
            await desk.close()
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
    """Ordered grants include each winner of the lane race and fill the room it leaves."""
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
                    rows_new.extend(compile(f"{t}/used{i}", [tokens[i].post("k", n, lasts=1)], priority=0))
                for r in range(6):
                    lanes = {i: rng.randint(1, 70) for i in rng.sample(range(3), rng.randint(1, 2))}
                    rows_old.extend(("requested", Update(f"{t}/r{r}", (i, n))) for i, n in lanes.items())
                    draws = [tokens[i].draw("k", n, wait=True) for i, n in lanes.items()]
                    rows_new.extend(compile(f"{t}/r{r}", draws, priority=1, on="done"))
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
