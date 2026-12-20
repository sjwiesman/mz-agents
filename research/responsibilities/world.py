"""One-hour source cuts. Effects and receipts are synthetic and local to this simulation."""

from collections import Counter, defaultdict
from dataclasses import dataclass, field

from .cases import APPS, Decision
from .judgment import INCIDENTS, TRIPS, VENDORS

type Owner = tuple[str, int]
type Key = tuple[str, int, str]
type Facts = dict[Key, int]


@dataclass
class World:
    copies: int
    facts: Facts = field(default_factory=dict)
    queue: dict[int, Facts] = field(default_factory=lambda: defaultdict(dict))
    effects: list = field(default_factory=list)
    counters: Counter = field(default_factory=Counter)
    capacity: dict = field(default_factory=dict)
    receipt_cost: dict = field(default_factory=dict)

    @property
    def owners(self):
        return [(app, i) for app in APPS for i in range(self.copies)]

    def source(self, t):
        """Update independent inputs and settle receipts before scheduling."""
        day, h = divmod(t, 24)
        updates = self.queue.pop(t, {})
        if h == 0:
            self.capacity = {1: self.copies, 2: self.copies}
        for i in range(self.copies):

            def put(app, i=i, **fields):
                updates.update({(app, i, k): v for k, v in fields.items()})

            # A heartbeat is deliberately irrelevant to the decision.
            for app in APPS:
                if (t + i) % 5 == 0:
                    put(app, heartbeat=t)
            # Three ten-day trips per month, each with a separate budget.
            cycle, hour = divmod(t, 240)
            if not hour:
                put(
                    "travel",
                    request=(i + cycle) % 6,
                    grant=1,
                    balance=420,
                    ticket=0,
                    cancelled=0,
                    arrived=0,
                    pending=0,
                    down1=0,
                    down2=0,
                    down3=0,
                )
            if hour % 4 == 0:
                put(
                    "travel",
                    fare1=195 + (i * 71 + t) % 220,
                    fare2=180 + (i * 11 + t) % 210,
                    fare3=285 + (i * 31 + t) % 170,
                )
            if hour in (1, 9) and i % 3 == 0:
                put("travel", grant=int(hour == 9))
            if hour == 60:
                ticket = self.facts["travel", i, "ticket"]
                if ticket and (i + cycle) % 3 != 1:
                    put("travel", cancelled=ticket, **{f"down{ticket}": 1})
            if hour == 61:
                put("travel", grant=0)
            if hour == 76:
                put("travel", grant=1)
            if hour == 210:
                put("travel", arrived=1)

            # Some faults recover during diagnosis. Some change generation
            # while an earlier specialist response is in flight.
            gen = day * 2 + 1
            if h == 0:
                put(
                    "service",
                    failure=int((i + day) % 3 != 0),
                    generation=gen,
                    trial=0,
                    verified=0,
                    fixed=0,
                    permit=1,
                    sample=0,
                    evidence=0,
                )
            if h == 1 and (i + day) % 4 == 0:
                put("service", generation=gen + 1)
            if h == 2:
                put("service", sample=gen, evidence=(i + day) % 6)
                if (i + day) % 5 == 0:
                    put("service", failure=0)
                if (i + day) % 7 == 0:
                    put("service", permit=0)
            if h == 3 and (i + day) % 4 == 0:
                put("service", sample=gen + 1, evidence=(i + day + 1) % 6)
            if h == 7:
                put("service", permit=1)
            if h == 18:
                put("service", failure=0)

            # Regional suppliers have common daily inventory. A rejected
            # offer can be reconsidered in a later negotiation round.
            if h == 0:
                put(
                    "buy",
                    soldout1=0,
                    soldout2=0,
                    need=1 + (day + i) % 3,
                    budget=39,
                    ceiling=13,
                    qualified1=(i + day) % 6,
                    qualified2=3,
                )
            if h % 4 == 0:
                put("buy", round=t, offer1=13 - h // 4 + (i % 3), offer2=17 - h // 4)
            if h == 12:
                put("buy", qualified1=0)

            # A complete replacement message every six hours. Each executive
            # changes their VIP preference halfway through the month.
            if h == 0:
                put("assistant", interrupt_left=2)
            if h % 6 == 0:
                put("assistant", letter=t + 1, kind=(t // 6 + i) % 12, seen=0, preference=int(day >= 15), deadline=2)
            if h % 6 in (1, 2):
                put("assistant", deadline=2 - h % 6)
            put("assistant", quiet=int(h < 7 or h >= 21 or h == 12))

            # One parent can replace or retire one subordinate. Source
            # changes include updates to fields the active child cannot see.
            if h == 0:
                put("factory", version=day + 1, spec=(day + i) % 8, access=1, installed=0, credits=2)
            if h == 10 and (day + i) % 2 == 0:
                put("factory", access=0)
            if h % 2 == 0:
                put(
                    "factory",
                    **{
                        "orders/amount": 498 + (day + i + h) % 7,
                        "orders/age": 3 + (day + i + h) % 6,
                        "returns/age": 1 + (day + i + h) % 6,
                    },
                )
        delta = {k: v for k, v in updates.items() if self.facts.get(k) != v}
        self.facts.update(delta)
        return delta

    def act(self, t, changed: dict[Owner, Decision]):
        """Admit changed commands at the same cut. Later receipts never modify the past."""
        bids = []
        for (app, i), d in sorted(changed.items()):

            def get(k, app=app, i=i):
                return self.facts[app, i, k]

            def reply(delay=1, app=app, i=i, **fields):
                self.queue[t + delay].update({(app, i, k): v for k, v in fields.items()})

            v = d.verb
            self.counters[app, "enter_" + v] += 1
            if v == "book":
                assert get("grant") and not get("ticket") and not get("pending")
                constraint = TRIPS[get("request")][1]
                assert d.revision == get("request") and constraint != "ask"
                assert constraint != "direct" or d.item in (1, 3)
                assert constraint != "accessible" or d.item in (2, 3)
                if constraint == "economy":
                    assert d.amount == min(get(f"fare{k}") for k in (1, 2, 3) if not get(f"down{k}"))
                assert not get(f"down{d.item}") and d.amount == get(f"fare{d.item}") <= get("balance")
                self.receipt_cost[i] = d.amount
                delay = 3 if i % 3 == 0 else 1
                if delay > 1:
                    reply(pending=d.item)
                reply(delay, ticket=d.item, balance=get("balance") - d.amount, pending=0)
            elif v == "refund":
                assert get("ticket") == get("cancelled") == d.item
                reply(ticket=0, pending=-d.item)
                reply(3, pending=0, balance=get("balance") + self.receipt_cost.pop(i))
            elif v.startswith("canary_"):
                assert get("permit") and get("generation") == get("sample") == d.item
                reply(trial=d.item)
                correct = v == "canary_" + INCIDENTS[get("evidence")][1]
                reply(2, verified=1 if correct and (i + d.item) % 4 else 2)
            elif v == "undo":
                assert get("trial") == d.item and get("fixed") != d.item
                reply(trial=-d.item)
            elif v == "promote":
                assert get("permit") and get("failure")
                assert get("verified") == 1 and get("trial") == get("generation") == d.item
                reply(fixed=d.item)
            elif v == "bid":
                assert VENDORS[get(f"qualified{d.item}")][1] == "eligible"
                assert get("round") == d.revision
                bids.append((d.item, (i - t // 24) % self.copies, i, d))
                continue
            elif v == "counteroffer":
                # Suppliers lower their asking price on a fixed schedule.
                # Counteroffers are observable; no bid pays above the ceiling.
                pass
            elif v in ("ignore", "digest", "interrupt", "clarify", "expired"):
                reply(seen=d.item)
                if v == "interrupt":
                    assert get("deadline") and get("interrupt_left") > 0 and not get("quiet")
                    reply(interrupt_left=get("interrupt_left") - 1)
            elif v == "install":
                assert get("access") and d.revision == get("version")
                reply(installed=d.revision)
            elif v.startswith("draft_"):
                assert get("access") and get("version") == get("installed") == d.revision and get("credits") > 0
                reply(credits=get("credits") - 1)
            else:
                continue
            self.effects.append((t, app, i, v, d.item, d.revision, d.amount))
        # A deterministic clearing rule owns capacity. Each receipt describes
        # the quantity actually filled, even when smaller than requested.
        for supplier, _, i, d in sorted(bids):

            def read(key, i=i):
                return self.facts["buy", i, key]

            count = min(d.amount, self.capacity[supplier])
            if count == 0:
                self.counters["buy", "refused"] += 1
                continue
            if count < d.amount:
                self.counters["buy", "partial"] += 1
            self.capacity[supplier] -= count
            price = read(f"offer{supplier}")
            assert price <= read("ceiling") and count * price <= read("budget") and count <= read("need")
            self.queue[t + 1]["buy", i, "need"] = read("need") - count
            self.queue[t + 1]["buy", i, "budget"] = read("budget") - count * price
            self.effects.append((t, "buy", i, "purchase", supplier, count, price))
            if not self.capacity[supplier]:
                for buyer in range(self.copies):
                    self.queue[t + 1]["buy", buyer, f"soldout{supplier}"] = 1
