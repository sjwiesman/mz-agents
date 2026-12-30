"""Where schedules come from: every short one around each fault, then random long ones."""

from collections.abc import Iterator
from dataclasses import replace
from random import Random

from .clock import execute
from .corrupt import choices
from .run import World, run
from .schedule import FRAME, Edit, Fault, Mood, Schedule, Switch, Worker


def order(key: str, kind: str, units: int = 1, sku: str = "a", at: int = 0) -> Edit:
    return Edit(at, "app.orders", key, {"kind": kind, "sku": sku, "units": units})


def price(cents: int, sku: str = "a", at: int = 0) -> Edit:
    return Edit(at, "app.prices", sku, {"cents": cents})


def stock(units: int, sku: str = "a", at: int = 0) -> Edit:
    return Edit(at, "app.stock", sku, {"units": units})


def trip(key: str, at: int = 0) -> Edit:
    return Edit(at, "app.trips", key, {})


def request(key: str, at: int = 0) -> Edit:
    return Edit(at, "app.requests", key, {})


# One small workload for each path through the engine. The second row shows whether a failure spreads.
PATHS = {
    "price": (price(3), order("x", "price"), order("y", "price", 2, at=300)),
    "fee": (price(3), order("x", "fee"), order("y", "price", at=300)),
    "ship": (order("x", "ship"), order("y", "ship", at=300)),
    "mail": (order("x", "mail"), order("y", "mail", at=300)),
    "hold": (
        stock(3),
        order("x", "hold", 2),
        order("y", "hold", 2, at=300),
        order("x", "hold", at=400),
        order("x", "hold", 2, at=600),
        Edit(800, "app.orders", "x"),
    ),
    "trip": (trip("x"), trip("y", at=300)),
    "claim": (request("x"), request("y"), request("z", at=300)),
}


def rapid_replies(at: int = 9) -> Iterator[Schedule]:
    """Edit a driver or a dependency around the first completion, with sub-millisecond workers."""
    timing = Schedule((), fast=True, tick=5, calm=26, clerk=0)
    for change in (order("x", "price", 2, at=at), price(-1, at=at)):
        yield replace(timing, edits=(price(3), order("x", "price"), change))
    page = tuple(Edit(t, "app.pages", "p", {"items": [{"id": key}]}) for t, key in ((0, "a"), (at, "b")))
    yield replace(timing, edits=page, workload="decisions")


def written(plan: Schedule) -> list[bytes]:
    """Every message of the first worker."""

    async def main():
        world = World(plan, None)
        await world.run()
        return world.network.sent[0]

    return execute(main)


def enumerate_changes(plain: Schedule, seen: set[str]) -> Iterator[Schedule]:
    """Change each field of each kind of message in every way, once in all paths and again in a later message."""
    count: dict[str, int] = {}
    for data in written(plain):
        for field in choices(data):
            count[field] = count.get(field, 0) + 1
    for field, n in count.items():
        for nth in sorted({1, n} if field not in seen else {n}):
            yield replace(plain, faults=(Fault(0, "send", nth, "corrupt", field=field),))
    seen.update(count)


def enumerate_faults(workers: int = 1) -> Iterator[Schedule]:
    """Strike once, at every event of every path, in every way."""
    for at in (8, 9, 10):
        yield from rapid_replies(at)
    seen: set[str] = set()
    for path, edits in PATHS.items():
        plain = Schedule(edits, tuple(Worker() for _ in range(workers)), slots=workers, note=path)
        yield plain
        for event, n in sorted(run(plain).events[0].items()):
            for nth in range(1, n + 1):
                # The runtime can hear of a loss at once, or after it has moved on.
                yield replace(plain, faults=(Fault(0, event, nth, "kill"),))
                yield replace(plain, faults=(Fault(0, event, nth, "kill", 400),))
                yield replace(plain, faults=(Fault(0, event, nth, "cut", 400),))
                yield replace(plain, faults=(Fault(0, event, nth, "stall", 3000),), calm=4000)
                if event == "send":
                    for action in FRAME[:-1]:
                        yield replace(plain, faults=(Fault(0, event, nth, action),))
        yield from enumerate_changes(plain, seen)
        for at in (150, 250, 299, 301):
            yield replace(plain, faults=(Fault(0, "at", at, "kill"),))
            yield replace(plain, faults=(Fault(0, "at", at, "cut", 200),))
        # Between two events of the worker, the runtime can be at any point of its own work.
        for at in range(3, 400, 9):
            yield replace(plain, faults=(Fault(0, "at", at, "kill"),), jitter=1)


# Which piece of user code can misbehave in which ways, by the kind of the row.
SITES = {
    "price": [("fulfil", "raise"), ("fulfil", "crash")],
    "fee": [("fee", how) for how in ("raise", "refuse", "retry", "hang", "invalid", "late", "crash")],
    "ship": [
        ("ship", how) for how in ("raise", "refuse", "retry", "unknown", "hang", "invalid", "late", "stray", "crash")
    ],
    "mail": [("mail", how) for how in ("raise", "retry", "hang", "late", "stray", "crash")],
    "hold": [("reserve", how) for how in ("raise", "refuse", "unknown", "hang", "late", "stray", "crash")]
    + [("update reserve", how) for how in ("raise", "refuse", "late")]
    + [("undo reserve", how) for how in ("raise", "refuse", "unknown", "hang", "late", "stray")],
    "trip": [
        ("travel", "raise"),
        ("ship", "refuse"),
        ("ship", "late"),
        *(("charge", how) for how in ("raise", "late", "stray")),
    ],
    "claim": [("claim", "raise")],
}
# What can go wrong when a saga takes back its charge, because the shipment was refused.
REFUNDS = ("raise", "refuse", "unknown", "hang", "late", "stray", "crash")


def refund(key: str, how: str, times: int = 1) -> tuple[Mood, Mood]:
    return Mood("ship", key, "refuse"), Mood("undo charge", key, how, times)


def enumerate_moods() -> Iterator[Schedule]:
    """Let each piece of user code fail once, and always."""
    for path, sites in SITES.items():
        for site, how in sites:
            key = "a" if site == "fee" else "x"
            for times in (1, 0):
                yield Schedule(PATHS[path], moods=(Mood(site, key, how, times),), note=path)
    for how in REFUNDS:
        for times in (1, 0):
            yield Schedule(PATHS["trip"], moods=refund("x", how, times), note="trip")


def enumerate_switches(step: int = 23) -> Iterator[Schedule]:
    """Activate another build at every moment of every path, with and without a way back."""
    workers = (Worker(), Worker(build=2, code=2))
    for path, edits in PATHS.items():
        plain = Schedule(edits, workers, jitter=1, tick=20, calm=2000, note=path)
        for at in range(1, 1000, step):
            yield replace(plain, switches=(Switch(at, 2, 1000),))
            for back in (1, 30, 200):
                yield replace(plain, switches=(Switch(at, 2, 1000), Switch(at + back, 1)))


def healthy(seed: int) -> Schedule:
    """The same workload and upgrades, and nothing goes wrong. What breaks here is a wrong property or a plain bug."""
    return healthy_control(scenario(seed))


def healthy_control(plan: Schedule) -> Schedule:
    """Remove crashes in source data and worker churn as well as explicit faults."""
    edits = tuple(
        replace(e, row={"cents": abs(e.row["cents"])})
        if e.table == "app.prices" and e.row and e.row["cents"] < 0
        else e
        for e in plan.edits
    )
    workers = tuple(replace(w, killed=False, code=w.build) for w in plan.workers)
    return replace(plan, edits=edits, workers=workers, faults=(), moods=())


def scenario(seed: int) -> Schedule:
    """A random workload with a random choice of faults. Few kinds at a time, so that runs get far."""
    rng = Random(seed)
    span = rng.choice([200, 600, 1500])
    skus = ["a", "b"][: rng.randint(1, 2)]
    edits: list[Edit] = [price(rng.randint(1, 5), sku) for sku in skus]
    edits += [stock(rng.randint(1, 4), sku) for sku in skus]
    paths = rng.sample(sorted(PATHS), rng.randint(1, 4))
    keys: list[tuple[str, str]] = []
    for i in range(rng.randint(2, 7)):
        path, key, at = rng.choice(paths), f"o{i}", rng.choice([0, rng.randrange(span)])
        keys.append((path, key))
        if path == "trip":
            edits.append(trip(key, at))
        elif path == "claim":
            edits.append(request(key, at))
        else:
            edits.append(order(key, path, rng.randint(1, 2), rng.choice(skus), at))
    gone: set[str] = set()
    for _ in range(rng.choice([0, 1, 3])):
        at, sku = rng.randrange(1, span), rng.choice(skus)
        path, key = rng.choice(keys)
        change = rng.choice(["price", "price", "bug", "poison", "stock", "delete", "kind", "units"])
        if change in ("delete", "kind", "units"):
            # A withdrawal says more once the order has done something.
            at += next((edit.at for edit in edits if edit.key == key), 0)
        match change:
            case "price":
                edits.append(price(rng.randint(1, 5), sku, at))
            case "bug":
                edits += [price(-1, sku, at), price(rng.randint(1, 5), sku, at + rng.randint(1, 300))]
            case "poison":
                edits += [price(-2, sku, at), price(rng.randint(1, 5), sku, at + rng.randint(1, 3000))]
            case "stock":
                edits.append(stock(rng.randint(1, 4), sku, at))
            case "delete" if path not in ("trip", "claim"):
                edits.append(Edit(at, "app.orders", key))
                gone.add(key)
            case "units" if path not in ("trip", "claim"):
                # What has been sent by then cannot change any more.
                edits.append(order(key, path, 3, sku, at))
            case "kind" if path not in ("trip", "claim"):
                kind = rng.choice(["price", "fee", "hold"])
                edits.append(order(key, kind, 1, sku, at))
                if kind != "hold":
                    gone.add(key)
    workers = rng.randint(1, 3)
    faults: list[Fault] = []
    actions = rng.sample(["kill", "cut", "stall", *FRAME], rng.randint(0, 3))
    for _ in range(rng.randint(1, 5) if actions else 0):
        action = rng.choice(actions)
        event = "send" if action in FRAME else rng.choice(["send", "recv", "act", "acted", "at", "sent"])
        # A worker makes few calls, and a fault at a call that never comes tests nothing.
        nth = rng.randint(1, 3 if event in ("act", "acted") else 12)
        if event == "at":
            # Half of them strike while a change is on its way, so both can arrive in one cut.
            nth = rng.choice([rng.randrange(1, span), rng.choice(edits).at + rng.randint(1, 25)])
        ms = rng.choice([0, 20, 400, 1500]) if action != "stall" else rng.choice([20, 400, 1500])
        if event == "sent":
            # A run that got a hold runs again before the next cut, maybe on a worker that has left by then.
            ms = rng.randint(0, 60)
        if action == "corrupt":
            ms = rng.randrange(1000)
        if action != "stall" or event not in ("at", "sent"):
            faults.append(Fault(rng.randrange(workers), event, nth, action, ms))
    moods: list[Mood] = []
    for path, key in keys:
        # Only an order that no longer needs its hold can show what a failing undo does.
        undo = path == "hold" and key in gone and rng.random() < 0.6
        if undo or (rng.random() < 0.15 and path in SITES):
            site, how = rng.choice(SITES[path])
            if undo:
                site, how = rng.choice([("undo reserve", "refuse"), *(s for s in SITES["hold"] if "undo" in s[0])])
            moods.append(Mood(site, rng.choice(skus) if site == "fee" else key, how, rng.choice([1, 1, 2, 0])))
    plan = Schedule(
        tuple(sorted(edits, key=lambda edit: edit.at)),
        tuple(Worker(rng.choice([0, rng.randrange(span)])) for _ in range(workers)),
        tuple(faults),
        tuple(moods),
        slots=rng.randint(1, workers),
        jitter=rng.randrange(1, 1 << 30),
        restart=rng.choice([10, 50, 500]),
        calm=max(span, *(edit.at for edit in edits)) + 1000,
        batch=rng.choice([128, 128, 1]),
        tick=rng.choice([20, 100, 1000]),
        # The engine repeats an idempotent action after a second. Only a slow person lets that happen.
        clerk=rng.choice([100, 100, 1000, 3000]),
        note=f"seed {seed}",
    )
    rng = Random(f"refund {seed}")
    for path, key in keys:
        if path == "trip" and rng.random() < 0.2 and key not in {mood.key for mood in moods}:
            plan = replace(plan, moods=plan.moods + refund(key, rng.choice(REFUNDS), rng.choice([1, 1, 0])))
    if seed % 5 == 1:
        plan = crowded(plan, Random(f"crowd {seed}"), span, skus)
    if seed % 2:
        plan = upgraded(plan, Random(f"upgrade {seed}"), span)
    if Random(f"scale? {seed}").randrange(3) == 0:
        plan = scaled(plan, Random(f"scale {seed}"), span)
    if Random(f"slow {seed}").randrange(3) == 0:
        # A slow connection, on which both sides have to wait for each other.
        plan = replace(plan, rate=Random(f"rate {seed}").choice([2, 10, 50]))
    if Random(f"share? {seed}").randrange(2):
        plan = shared(plan, Random(f"share {seed}"))
    # Only promise automatic recovery from a temporary user error when there
    # is a person to retry it. Other schedules can leave doubts indefinitely.
    if not plan.moods and Random(f"clerk {seed}").randrange(4) == 0:
        plan = replace(plan, clerk=0)
    return plan


def shared(plan: Schedule, rng: Random) -> Schedule:
    """Give each worker up to three others in its process. They share its build and its end."""
    workers = tuple(replace(worker, process=n) for n, worker in enumerate(plan.workers, 1))
    # Faults name a worker by its place, so the others follow at the end.
    more = tuple(worker for worker in workers for _ in range(rng.randint(0, 3)))
    plan = replace(plan, workers=workers + more, slots=rng.randint(plan.slots, len(workers + more)))
    return deadly(plan, rng) if rng.random() < 0.6 else plan


def deadly(plan: Schedule, rng: Random) -> Schedule:
    """Let one or two orders crash their process twice, a few times or always, while others run beside them."""
    orders = [edit for edit in plan.edits if edit.table == "app.orders" and edit.row]
    moods, edits = list(plan.moods), list(plan.edits)
    for edit in rng.sample(orders, min(len(orders), rng.randint(1, 2))):
        kind = (edit.row or {})["kind"]
        site = rng.choice(["fulfil", {"ship": "ship", "mail": "mail", "hold": "reserve"}.get(kind, "fulfil")])
        moods.insert(0, Mood(site, edit.key, "crash", rng.choice([2, 2, 3, 0])))
        if site == "fulfil" and rng.random() < 0.5:
            # New units are another question to the same row, and the row stays suspect.
            row = {**(edit.row or {}), "units": 3}
            edits.append(Edit(edit.at + rng.choice([500, 2000, 13_000]), "app.orders", edit.key, row))
    # Orders that arrive at the pauses of the bad ones, and find a process kept free or a job alone.
    for i in range(rng.randint(2, 8)):
        edits.append(order(f"n{i}", "price", at=rng.choice([1100, 1200, 11_200, 11_300]) + rng.randrange(200)))
    edits.sort(key=lambda edit: edit.at)
    return replace(plan, moods=tuple(moods), edits=tuple(edits), calm=max(plan.calm, edits[-1].at + 1000))


def scaled(plan: Schedule, rng: Random, span: int) -> Schedule:
    """Add workers for a while and remove others. An equal one always stays, so that the work can end."""
    workers = list(plan.workers)
    for _ in range(rng.randint(1, 5)):
        at = rng.randrange(span)
        like = rng.choice(plan.workers)
        workers.append(replace(like, at=at, until=at + rng.randint(1, span), killed=rng.random() < 0.3))
    if rng.random() < 0.5:
        # An early worker goes, and a late one takes its place.
        i = rng.randrange(len(plan.workers))
        at = rng.randrange(1, span)
        workers.append(replace(workers[i], at=max(at + rng.randint(-50, 50), 0)))
        workers[i] = replace(workers[i], until=workers[i].at + at, killed=rng.random() < 0.3)
    calm = max(plan.calm, *(worker.until + 500 for worker in workers))
    return replace(plan, workers=tuple(workers), slots=rng.randint(plan.slots, len(workers)), calm=calm)


def crowded(plan: Schedule, rng: Random, span: int, skus: list[str]) -> Schedule:
    """Add bursts of simple orders, so that a line forms. Some leave it before a worker takes them."""
    edits = list(plan.edits)
    for burst in range(rng.randint(1, 3)):
        at = rng.randrange(1, span)
        for i in range(rng.randint(4, 12)):
            key, sku = f"c{burst}-{i}", rng.choice(skus)
            edits.append(order(key, "price", 1, sku, at := at + rng.choice([0, 0, 0, 1, 15])))
            if rng.random() < 0.2:
                edits.append(Edit(at + rng.randint(1, 40), "app.orders", key))
    edits.sort(key=lambda edit: edit.at)
    return replace(plan, edits=tuple(edits), calm=max(plan.calm, edits[-1].at + 1000))


def upgraded(plan: Schedule, rng: Random, span: int) -> Schedule:
    """Add one to three activations, and workers for each build. Some workers come long before or after."""
    builds = rng.choice([2, 2, 3])
    times = sorted(rng.randrange(1, span + 600) for _ in range(rng.randint(1, 3)))
    switches = tuple(Switch(at, rng.randint(1, builds), rng.choice([0, 0, 100, at])) for at in times)
    workers = list(plan.workers)
    faults = list(plan.faults)
    for build in range(2, builds + 1):
        for _ in range(rng.randint(1, 2)):
            workers.append(Worker(rng.choice([0, rng.randrange(span + 600)]), build, build))
            # The faults hit the workers of every build.
            faults = [replace(f, worker=rng.choice([f.worker, len(workers) - 1])) for f in faults]
    if rng.random() < 0.15:
        # Somebody forgets to change the build.
        workers.append(Worker(rng.randrange(span), 4, rng.randint(1, builds)))
    # A defect can come with one version and go with another.
    moods = tuple(replace(mood, code=rng.choice([0, 0, 1, 2])) for mood in plan.moods)
    calm = max(plan.calm, times[-1] + 1000)
    return replace(plan, workers=tuple(workers), faults=tuple(faults), moods=moods, switches=switches, calm=calm)


# A rotation makes even a short search visit each family. The seed chooses the
# business history independently of the network and the placement of workers.
FAMILIES = (
    "booking",
    "lookup",
    "tour",
    "market",
    "decisions",
    "graph",
    "recovery",
    "links",
    "packets",
    "agents",
    "warehouse",
    "accounting",
    "timers",
    "isolation",
    "keys",
    "proposals",
    "builds",
    "supplies",
    "settlements",
    "copies",
    "replacements",
    "needs",
    "programs",
)


def isolation(seed: int) -> Schedule:
    """Vary the lifetime of an owner between process losses and a contested retry."""
    rng = Random(f"isolation {seed}")
    workers = [Worker(process=1, until=500)]
    # Bring several lanes back together with more work than processes.
    workers += [Worker(at=1500, process=3) for _ in range(rng.randint(2, 4))]
    edits = [price(-2), price(rng.randint(1, 9), at=550), order("quote", "price", at=rng.randint(1350, 1500))]
    moods: list[Mood] = []
    switches: list[Switch] = []
    faults: list[Fault] = []
    # Random search samples a family once per rotation of five-seed blocks.
    # Advance the case too so a fixed stride cannot keep picking the same scenario.
    case = (seed + seed // (5 * len(FAMILIES))) % 10
    if case < 4:
        # Build 1 waits on a fee. Build 2 fails while reevaluating the same owner.
        # Roll back on either side of the loss or in the cut that delivers it.
        workers.append(Worker(code=2, build=2, process=2))
        edits += [order("x", "fee"), order("other", "price", sku="b", at=350)]
        activate = rng.randint(45, 65)
        rollback = activate + (rng.randint(3, 8), 12, rng.randint(20, 40), 5)[case]
        switches = [Switch(activate, 2, activate), Switch(rollback, 1)]
        faults.append(Fault(0, "act", 1, "stall", rng.randint(90, 130)))
        moods.append(Mood("fulfil", "x", "crash", 1, 2))
        if case == 3:
            edits.append(order("x", "fee", units=2, at=800))
    else:
        edits.append(order("x", "price"))
        pause = rng.randint(100, 300)
        resume = rng.randint(600, 900)
        if case == 4:
            edits += [Edit(pause, "app.copies", "app.orders/x", {}), Edit(resume, "app.copies", "app.orders/x")]
        elif case == 5:
            edits += [
                Edit(pause, "app.coverage", "orders", {"ready": False}),
                Edit(pause, "app.orders", "x"),
                Edit(resume, "app.coverage", "orders"),
                order("x", "price", at=resume),
            ]
        elif case == 6:
            edits += [Edit(pause, "app.orders", "x"), order("x", "price", at=resume)]
        elif case == 7:
            # Withdraw and restore the owner while its first assignment is in flight.
            edits += [Edit(21, "app.orders", "x"), order("x", "price", at=24)]
        elif case == 8:
            # Three crashes, followed by an explicit retry from the clerk.
            moods.append(Mood("fulfil", "x", "crash", 3))
        else:
            # Get an answer between two crashes. Each loss starts a new count.
            edits += [price(-2, at=2000), price(5, at=2600)]
    return Schedule(
        tuple(sorted(edits, key=lambda edit: edit.at)),
        tuple(workers),
        tuple(faults),
        tuple(moods),
        tuple(switches),
        slots=len(workers),
        tick=10,
        fence_ms=10,
        clerk=100 if case == 8 else 0,
        calm=3000,
        workload="isolation",
        note=f"isolation {seed}",
    )


# Changes that leave a message valid, so that the runtime has to work with what they say.
RULES = [
    f"batch.facts.{site}.{change}"
    for site in ("end.final.rules", "declare.rules")
    for change in (
        "rules doubled",
        "rules shortened",
        "rules.take cleared",
        "rules.take.key cleared",
        "rules.take.key replaced 1",
        "rules.take.key replaced 2",
        "rules.take.key replaced 4",
        "rules.take.units cleared",
        "rules.take.units.constant replaced 0",
        "rules.take.units.constant replaced 1",
        "rules.take.units.constant replaced 2",
    )
] + [f"batch.facts.end.final.{name} replaced {n}" for name in ("result", "otherwise") for n in (0, 1)]
# Changes of what a price was computed from. Nothing in the rows tells the runtime to compute it again.
READS = ["batch.facts.fetch.key cleared", *(f"batch.facts.fetch.key replaced {n}" for n in range(5))]
# Changes that the runtime has to refuse, with everything else that the job said.
WRONG = ["assignment cleared", "batch.first replaced 1", "batch.facts doubled", "finish.count replaced 1"]


def proposals(seed: int) -> Schedule:
    """Let requests compete while faults change what some of them ask for, and let their owners try again."""
    rng = Random(f"proposals {seed}")
    edits = [price(3), order("quote", "price", at=rng.randint(100, 300))]
    edits += [stock(rng.randint(2, 5), sku) for sku in "ab"]
    edits += [request(f"c{i}", rng.choice([0, 0, rng.randrange(400)])) for i in range(rng.randint(2, 5))]
    for i in range(rng.randint(2, 4)):
        key, at = f"h{i}", rng.choice([0, 0, rng.randrange(300)])
        edits.append(order(key, "hold", rng.randint(1, 3), rng.choice("aab"), at))
        for _ in range(rng.randint(0, 2)):
            # A clean attempt after a changed one, for more, for less or for something else.
            at += rng.randint(100, 600)
            edits.append(order(key, "hold", rng.randint(1, 3), rng.choice("aab"), at))
        if rng.random() < 0.3:
            edits.append(Edit(at + rng.randint(50, 400), "app.orders", key))
    for _ in range(rng.randint(0, 2)):
        edits.append(stock(rng.randint(1, 6), rng.choice("ab"), rng.randrange(100, 900)))
    # Several orders with one price, which changes. Then a worker computes it again for each of them.
    edits += [order(f"p{i}", "price", at=rng.randrange(200)) for i in range(rng.randint(0, 3))]
    edits += [price(rng.randint(1, 9), at=rng.randrange(300, 1200)) for _ in range(rng.randint(0, 2))]
    workers = tuple(Worker(process=rng.randint(1, 2)) for _ in range(rng.randint(1, 3)))
    faults = [
        Fault(rng.randrange(len(workers)), "send", rng.randint(1, 3), "corrupt", field=rng.choice(RULES + READS))
        for _ in range(rng.randint(1, 4))
    ]
    match rng.randrange(4):
        case 0:
            field = rng.choice(WRONG)
            faults.append(Fault(rng.randrange(len(workers)), "send", rng.randint(1, 6), "corrupt", field=field))
        case 1:
            action = rng.choice(["repeat", "previous", "kill", "cut"])
            faults.append(Fault(rng.randrange(len(workers)), "send", rng.randint(2, 12), action, 50))
        case 2:
            choice = rng.randrange(1000)
            faults.append(Fault(rng.randrange(len(workers)), "send", rng.randint(2, 12), "corrupt", choice))
    return Schedule(
        tuple(sorted(edits, key=lambda edit: edit.at)),
        workers,
        tuple(faults),
        slots=len(workers),
        jitter=rng.randrange(1, 1 << 30),
        tick=rng.choice([20, 100, 500]),
        batch=rng.choice([1, 2, 128]),
        publish_ms=rng.choice([0, 10]),
        calm=max(2500, max(edit.at for edit in edits) + 1000),
        workload="proposals",
        note=f"proposals {seed}",
    )


def builds(seed: int) -> Schedule:
    """Let the first digest of a build be wrong, missing or early, and bring a worker with the same one later."""
    rng = Random(f"builds {seed}")
    kinds = ["price", "price", "fee", "ship", "hold"]
    edits = [price(3), stock(9), order("quote", "price", at=rng.randint(100, 300))]
    edits += [order(f"o{i}", rng.choice(kinds), at=rng.choice([0, rng.randrange(1500)])) for i in range(6)]
    edits += [request(f"c{i}", rng.randrange(1500)) for i in range(rng.randint(0, 3))]
    edits.append(price(rng.randint(1, 9), at=rng.randrange(400, 2500)))
    strange = rng.randint(1, 2)
    late = rng.randint(60, 400)
    # An ordinary worker of the other build keeps that one going.
    workers = [Worker(code=3 - strange, build=3 - strange)]
    faults: list[Fault] = []
    # As for isolation, a short search has to visit every case.
    case = (seed + seed // (5 * len(FAMILIES))) % 5
    match case:
        case 0:
            # A wrong digest that no worker has. The build is lost for this session.
            workers.append(Worker(code=strange, build=strange))
            hello = rng.choice([1, 2, 4])
            faults.append(Fault(1, "send", 1, "corrupt", field=f"hello.code replaced {hello}"))
        case 1:
            # Other code comes first and leaves. Only a worker with the same code can take its place.
            until = rng.randint(500, 900)
            workers.append(Worker(code=4, build=strange, until=until, killed=rng.random() < 0.5))
            workers.append(Worker(at=late, code=strange, build=strange))
            if rng.random() < 0.8:
                workers.append(Worker(at=until + rng.randint(-100, 1000), code=4, build=strange))
        case 2:
            # A worker without a digest is never compared, and does not decide for others.
            workers.append(Worker(code=rng.choice([strange, 4]), build=strange))
            workers.append(Worker(at=late, code=strange, build=strange))
            faults.append(Fault(1, "send", 1, "corrupt", field="hello.code cleared"))
        case 3:
            # The name of another language has a digest of its own.
            workers.append(Worker(code=rng.choice([strange, 4]), build=strange))
            workers.append(Worker(at=rng.choice([0, late]), code=strange, build=strange))
            faults.append(Fault(1, "send", 1, "corrupt", field=f"hello.language replaced {rng.randrange(3)}"))
        case 4:
            # More workers than places.
            workers += [Worker(at=rng.randrange(400), code=strange, build=strange) for _ in range(rng.randint(2, 4))]
    if rng.random() < 0.5:
        worker, action = rng.randrange(len(workers)), rng.choice(["kill", "cut"])
        faults.append(Fault(worker, "at", rng.randint(100, 2000), action, 50))
    # The first worker can come long before its build is deployed, or just around that time.
    # Without a digest that fits, the other build takes over and hands back.
    at = sorted(rng.sample(range(20, 2400), 1 + strange if case == 0 else rng.randint(1, 3)))
    ahead = at[0] if case < 2 else rng.choice([0, 0, 15, at[0]])
    switches = [Switch(when, 2 - i % 2, ahead if not i else 0) for i, when in enumerate(at)]
    return Schedule(
        tuple(sorted(edits, key=lambda edit: edit.at)),
        tuple(workers),
        tuple(faults),
        switches=tuple(switches),
        slots=rng.choice([1, 2, len(workers)]),
        jitter=rng.randrange(1, 1 << 30),
        tick=rng.choice([20, 100, 500]),
        fence_ms=rng.choice([0, 5, 20]),
        progress_ms=rng.choice([0, 5, 35]),
        calm=4000,
        workload="builds",
        note=f"builds {seed}",
    )


def settlements(seed: int) -> Schedule:
    """Let a person say no to letters just as they go out again, a second after their first failure."""
    rng = Random(f"settlements {seed}")
    edits = [price(3), order("quote", "price", at=rng.randint(100, 300))]
    moods: list[Mood] = []
    for i in range(3):
        key, at = f"m{i}", 40 * i + rng.randrange(30)
        edits.append(order(key, "mail", at=at))
        # Nothing has happened after the first failure. A price near the repeat closes a cut.
        moods.append(Mood("mail", key, rng.choice(["hang", "unknown", "unknown"]), 1))
        edits.append(price(rng.randint(1, 9), at=at + 1000 + rng.randrange(300)))
        # The repeat takes effect and its answer is lost, unless this letter is a control. Every mood that is asked
        # counts the call, so the second call is the third count.
        match rng.randrange(5):
            case 0:
                moods.append(Mood("mail", key, rng.choice(["raise", "unknown"]), 3))
            case 1:
                pass
            case _:
                moods.append(Mood("mail", key, "late", rng.choice([3, 3, 5])))
    workers = tuple(Worker(process=rng.randint(1, 2)) for _ in range(rng.randint(2, 4)))
    faults = [
        # The repeat arrives, and it takes a while until the provider hears of it.
        Fault(worker, "recv", nth, "stall", rng.choice([60, 150, 300]))
        for worker in range(len(workers))
        for nth in range(rng.randint(3, 4), 14)
    ]
    if rng.random() < 0.4:
        faults.append(Fault(rng.randrange(len(workers)), "acted", rng.randint(1, 2), rng.choice(["cut", "kill"]), 50))
    return Schedule(
        tuple(sorted(edits, key=lambda edit: edit.at)),
        workers,
        tuple(faults),
        tuple(moods),
        slots=len(workers),
        jitter=rng.randrange(1, 1 << 30),
        tick=rng.choice([20, 20, 100]),
        progress_ms=rng.choice([0, 5, 35]),
        fence_ms=rng.choice([0, 5, 20]),
        # Mostly around the moment of the repeat. Before that the refusal stands.
        clerk=rng.choice([300, 1000, 1100, 1125, 1150, 1175, 1200, 1250, 1300]),
        calm=6000,
        workload="settlements",
        note=f"settlements {seed}",
    )


def replacements(seed: int) -> Schedule:
    """Change what orders hold while the provider refuses, loses or delays the change. Most of the orders stay."""
    rng = Random(f"replacements {seed}")
    edits = [price(3), order("quote", "price", at=rng.randint(100, 300)), stock(rng.randint(3, 8))]
    moods: list[Mood] = []
    for i in range(rng.randint(2, 3)):
        key, at, units = f"h{i}", rng.randrange(200), rng.randint(1, 3)
        edits.append(order(key, "hold", units, at=at))
        for left in reversed(range(rng.randint(1, 3))):
            # The last change of the first order comes when the provider has something to replace.
            late = not i and not left
            at += rng.randint(1200, 2500) if late else rng.choice([rng.randint(5, 80), rng.randint(200, 900)])
            units = rng.choice([n for n in range(1, 5) if n != units])
            edits.append(order(key, "hold", units, at=at))
        # The first order never gets its change, and stays. The others take any course.
        how = "refuse" if not i else rng.choice(["refuse", "refuse", "raise", "late", None])
        if how:
            moods.append(Mood("update reserve", key, how, rng.choice([0, 1, 1, 2]) if i else 0))
        # The end of a hold can be refused too, and the order can come back for it.
        if i and rng.random() < 0.4:
            at += rng.randint(200, 900)
            edits.append(Edit(at, "app.orders", key))
            if rng.random() < 0.5:
                moods.append(Mood("undo reserve", key, rng.choice(["refuse", "late"]), rng.choice([0, 1])))
            if rng.random() < 0.5:
                edits.append(order(key, "hold", rng.randint(1, 4), at=at + rng.randint(100, 900)))
    workers = tuple(Worker(process=rng.randint(1, 2)) for _ in range(rng.randint(1, 3)))
    faults = []
    if rng.random() < 0.4:
        event, action = rng.choice(["act", "acted", "recv"]), rng.choice(["cut", "kill"])
        faults.append(Fault(rng.randrange(len(workers)), event, rng.randint(1, 5), action, 50))
    return Schedule(
        tuple(sorted(edits, key=lambda edit: edit.at)),
        workers,
        tuple(faults),
        tuple(moods),
        slots=len(workers),
        jitter=rng.randrange(1, 1 << 30),
        tick=rng.choice([20, 100]),
        progress_ms=rng.choice([0, 5, 35]),
        fence_ms=rng.choice([0, 5, 20]),
        clerk=rng.choice([100, 300, 1000]),
        calm=6000,
        workload="replacements",
        note=f"replacements {seed}",
    )


def explore(seed: int, family: str | None = None) -> Schedule:
    family = family or FAMILIES[seed % len(FAMILIES)]
    if family == "isolation":
        return isolation(seed)
    if family == "proposals":
        return proposals(seed)
    if family == "builds":
        return builds(seed)
    if family == "settlements":
        return settlements(seed)
    if family == "replacements":
        return replacements(seed)
    rng = Random(f"{family} {seed}")
    edits = [price(3), order("quote", "price", at=rng.randint(120, 500))]
    moods: list[Mood] = []
    faults: list[Fault] = []
    workers = [Worker(process=1) for _ in range(rng.randint(1, 3))]
    switches: list[Switch] = []
    clerk = rng.choice([0, 100, 300, 1000])
    rate = 0
    match family:
        case "booking" | "lookup" | "market":
            n = rng.randint(2, 5)
            edits += [stock(1, "all"), Edit(0, "app.bookings", "first", {})]
            edits += [Edit(rng.randint(200, 700), "app.bookings", f"r{i}", {}) for i in range(n - 1)]
            if family == "market":
                edits += [Edit(100, "app.holds", "h", {}), Edit(150, "app.sales", "s", {})]
                if rng.choice([True, False]):
                    edits.append(Edit(rng.randrange(200, 1500), "app.holds", "h"))
                n += 2
            # A rival needs either a correction or a capacity increase. The final
            # limit admits everybody, even if the original call stays unknown.
            edits.append(stock(n, "all", rng.randrange(1200, 3000)))
            if rng.choice([True, False]):
                moods.append(
                    Mood("book", "first", rng.choice(["unknown", "late", "stray", "hang", "refuse", "raise"]), 1)
                )
            else:
                faults.append(
                    Fault(0, rng.choice(["act", "acted"]), 1, rng.choice(["kill", "cut"]), rng.choice([0, 400]))
                )
        case "tour":
            sharing = Random(f"advance {seed}")
            for i in range(rng.randint(2, 5)):
                key = f"trip{i}"
                at = rng.randint(0, 300)
                if clerk and sharing.randrange(2):
                    # Sometimes race, sometimes allow one owner a head start.
                    step = sharing.choice(["charge", "pack"])
                    edits.append(Edit(sharing.choice([0, at, at + 500]), "app.advances", key, {"action": step}))
                    at += sharing.choice([0, 500])
                edits.append(trip(key, at))
                failure = rng.choice(["charge", "pack", "ship", "ship", "ship", ""])
                if failure:
                    moods.append(Mood(failure, key, "refuse"))
                if failure in ("ship", "pack"):
                    site = rng.choice(["undo pack", "undo charge"]) if failure == "ship" else "undo charge"
                    moods.append(Mood(site, key, rng.choice(REFUNDS), 1))
        case "decisions":
            for i in range(rng.randint(2, 5)):
                members = rng.sample("abcdefg", rng.randint(1, 4))
                edits.append(Edit(rng.randrange(100), "app.pages", str(i), {"items": [{"id": x} for x in members]}))
                edits.append(Edit(rng.randrange(100), "app.reviews", str(i), {}))
                # Vote keys are symbolic until the binding supplies its admission ID.
                if rng.randrange(4):
                    when = rng.randrange(175, 850)
                    edits.append(Edit(when, "app.votes", str(i), {"outcome": rng.choice(["yes", "no", "other"])}))
                    edits.append(Edit(when + rng.choice([1, 50, 500]), "app.votes", str(i), {"outcome": "no"}))
        case "graph":
            edits += [price(5, "b"), price(2, "c")]
            for i in range(rng.randint(1, 3)):
                for at in (0, rng.randrange(150, 750)):
                    items = rng.choices("abc", k=rng.randint(2, 5))
                    edits.append(Edit(at, "app.carts", str(i), {"items": items}))
            # Leave a quiet interval for observations to expire on their own.
            if rng.choice([True, False]):
                edits.append(price(rng.randint(1, 9), "a", rng.randrange(6000, 7000)))
            # Change two inputs together, then restore the price (A → B → A).
            edits.extend([price(9, "c", 950), price(7, "b", 950), price(2, "c", 1000)])
            for at in sorted(rng.sample(range(20, 900), 4)):
                edits.append(price(rng.randint(1, 9), rng.choice("abc"), at))
        case "recovery":
            # Repairs span the one, ten and hundred second pauses.
            clerk = 0
            for sku in "bc":
                edits += [
                    price(-2, sku),
                    order(sku, "price", sku=sku),
                    price(rng.randint(1, 8), sku, rng.choice([600, 1300, 11000, 14000]) + rng.randrange(500)),
                ]
        case "agents":
            from . import agents

            edits.extend(agents.edits(rng))
        case "warehouse":
            from . import warehouse

            edits.extend(warehouse.edits(rng))
            moods.append(
                Mood("purchase", rng.choice(["a0", "b0", "b1"]), rng.choice(["refuse", "late", "unknown", "stray"]), 1)
            )
            clerk = clerk or 300
        case "accounting":
            from . import accounting

            edits.extend(accounting.edits(rng))
            clerk = clerk or 100
        case "keys":
            from . import keys

            edits.extend(keys.edits(rng))
        case "supplies":
            from . import supplies

            edits.extend(supplies.edits(rng))
        case "copies":
            from . import copies

            edits.extend(copies.edits(rng))
        case "programs":
            from . import programs

            edits.extend(programs.edits(rng))
        case "needs":
            from . import needs

            edits.extend(needs.edits(rng))
            if rng.randrange(4) == 0:
                field = f"batch.facts.end.missing {rng.choice(['cleared', 'replaced 0'])}"
                faults.append(Fault(rng.randrange(len(workers)), "send", rng.randint(1, 3), "corrupt", field=field))
        case "timers":
            from . import timers

            edits.extend(timers.edits(rng))
        case "packets":
            # Keep large frames in flight beside a short quote on the same socket.
            rate = rng.choice([8192, 16384, 32768])
            workers = [Worker(process=1) for _ in range(rng.randint(2, 4))]
            for i, boundary in enumerate((1 << 16, 1 << 20)):
                size = boundary + rng.choice([-512, 0, 512])
                edits.append(Edit(i * 200, "app.payloads", str(i), {"size": size}))
        case "links":
            rate = rng.choice([2, 5, 10, 30])
            workers = [Worker(process=1) for _ in range(rng.randint(3, 8))]
            for i in range(rng.randint(1, len(workers) - 1)):
                workers[i] = replace(workers[i], until=rng.randint(200, 800))
            edits += [stock(16), *(order(f"h{i}", "hold", at=200) for i in range(rng.randint(4, 12)))]
        case _:
            raise ValueError(f"no workload {family}")
    noise = Random(f"network {seed}")
    if family != "recovery" and noise.randrange(3) == 0:
        workers.append(Worker(code=2, build=2, process=2))
        switches.append(Switch(noise.randrange(125, 700), 2, 1000))
        if noise.choice([True, False]):
            switches.append(Switch(noise.randrange(750, 1400), 1))
    if family != "recovery" and noise.choice([True, False]):
        worker = noise.randrange(len(workers))
        event, nth = noise.choice(["recv", "send"]), noise.randint(2, 9)
        action = noise.choice(["cut", "kill", "stall", "freeze", "repeat", "previous"])
        faults.append(Fault(worker, "send" if action in FRAME else event, nth, action, noise.choice([50, 400, 1500])))
    return Schedule(
        tuple(sorted(edits, key=lambda e: e.at)),
        tuple(workers),
        tuple(faults),
        tuple(moods),
        tuple(switches),
        slots=len(workers),
        jitter=noise.randrange(1, 1 << 30),
        clerk=clerk,
        rate=rate,
        tick=noise.choice([20, 100, 500]),
        batch=noise.choice([1, 2, 128]),
        progress_ms=noise.choice([0, 5, 35]),
        fence_ms=noise.choice([0, 5, 20]),
        publish_ms=noise.choice([0, 10]),
        calm=max(2500, max(e.at for e in edits) + 1000),
        workload=family,
        note=f"{family} {seed}",
    )


def enumerate_pairs() -> Iterator[Schedule]:
    """Strike again at the first event of each kind on each lane after a loss.

    The first schedule discovers fault positions. Its replacement has the same
    prefix, including the loss. A second fault can hit a sibling or a new life.
    """
    for name, edits in PATHS.items():
        for shared_link in (False, True):
            workers = (Worker(process=1), Worker(process=1 if shared_link else 2))
            plain = Schedule(edits, workers, slots=2, calm=3000, tick=100, note=f"pairs {name}")
            baseline = run(plain)
            firsts = {}
            for point in baseline.points:
                firsts.setdefault(point[1], point)
            for point in firsts.values():
                first = Fault(*point, "kill", 50)
                recovery = replace(plain, faults=(first,))
                yield recovery
                points = run(recovery).points
                if point not in points:
                    raise AssertionError(f"lost the first fault at {point}")
                seen = set()
                for worker, event, n in points[points.index(point) + 1 :]:
                    if (worker, event) in seen:
                        continue
                    seen.add((worker, event))
                    for action in ("cut", "freeze"):
                        second = Fault(worker, event, n, action, 1500)
                        yield replace(recovery, faults=(first, second))
