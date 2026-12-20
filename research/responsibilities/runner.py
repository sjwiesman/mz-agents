"""One workload, four execution strategies. Preserve every decision boundary for comparison."""

import argparse
import asyncio
import json
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing, nullcontext
from dataclasses import astuple, dataclass, field
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.server import pulse, server
from research.agents.model import Tape

from .cases import APPS, PROGRAMS, ROUTES, Decision
from .judgment import HERE, PATH, observe
from .world import World


def rows(mapping):
    return [(*k, v) for k, v in mapping.items()]


def facts(rows):
    return {(a, i, k): v for a, i, k, v in rows}


def snapshot(w, current):
    return json.dumps(
        dict(
            facts=rows(w.facts),
            queue=[(due, rows(f)) for due, f in w.queue.items()],
            capacity=list(w.capacity.items()),
            receipt_cost=list(w.receipt_cost.items()),
            current=[(*k, *astuple(v)) for k, v in current.items()],
        ),
        separators=(",", ":"),
    )


def restore(payload, copies):
    r = json.loads(payload)
    w = World(copies, facts(r["facts"]), defaultdict(dict, {due: facts(f) for due, f in r["queue"]}))
    w.capacity = dict(r["capacity"])
    w.receipt_cost = dict(r["receipt_cost"])
    return w, {(a, i): Decision(*v) for a, i, *v in r["current"]}


class Journal:
    """Snapshots and simulated outbox entries share the same transaction."""

    def __init__(self, path):
        self.path = path
        self.db = sqlite3.connect(path)
        self.db.execute("CREATE TABLE cuts(t INTEGER PRIMARY KEY,state TEXT,events TEXT,effects TEXT)")

    def save(self, t, w, current, delta, effects):
        with self.db:
            self.db.execute(
                "INSERT INTO cuts VALUES(?,?,?,?)",
                (t, snapshot(w, current), json.dumps(rows(delta)), json.dumps(effects)),
            )

    def reopen(self, copies):
        self.db.close()
        self.db = sqlite3.connect(self.path)
        t, payload = self.db.execute("SELECT t,state FROM cuts ORDER BY t DESC LIMIT 1").fetchone()
        return t, *restore(payload, copies)

    def close(self):
        self.db.close()


@dataclass
class Run:
    mode: str
    frames: list = field(default_factory=list)
    effects: list = field(default_factory=list)
    evals: Counter = field(default_factory=Counter)
    changes: Counter = field(default_factory=Counter)
    inputs: Counter = field(default_factory=Counter)
    reads: Counter = field(default_factory=Counter)
    peak_edges: int = 0
    restarts: int = 0
    elapsed: float = 0


class Tracking:
    def __init__(self, owners):
        self.ids = {k: i for i, k in enumerate(owners)}
        self.owners = owners
        self.keys = {}
        self.history = {}
        self.subscribers = defaultdict(set)
        self.edits = []
        self.width = 0

    def key(self, k):
        return self.keys.setdefault(k, len(self.keys))

    def replace(self, owner, used, *, local=False):
        prev = self.history.get(owner, set())
        for k in used ^ prev:
            if local:
                group = self.subscribers[(*owner, k)]
                if k in used:
                    group.add(owner)
                else:
                    group.remove(owner)
            else:
                self.edits.append(("edges", Update(self.key((*owner, k)), self.ids[owner], 1 if k in used else -1)))
        self.width += len(used) - len(prev)
        self.history[owner] = used

    async def wake(self, db, delta, t):
        if t == 0:
            return self.owners
        batch, self.edits = self.edits, []
        for k in delta:
            batch.extend(pulse("changed", self.key(k), t, t))
        await db.advance(batch)
        result = await db.peek("wake", t)
        return sorted(self.owners[r.key] for r in result)


def evaluate(owner, w, labels, programs=PROGRAMS):
    used = set()

    def get(k):
        used.add(k)
        return w.facts[(*owner, k)]

    return programs[owner[0]](get, labels), used


async def simulate(mode, labels, *, hours=720, copies=12, routes=ROUTES, change=None, programs=PROGRAMS):
    report = Run(mode)
    w = World(copies)
    owners = w.owners
    current = {}
    subscriptions = {app: set(route.split()) for app, route in routes.items()}
    tracking = Tracking(owners)
    start = perf_counter()
    with (
        TemporaryDirectory() as root,
        closing(Journal(Path(root) / "cases.db")) if mode == "events" else nullcontext() as journal,
    ):
        async with (
            server((HERE / "route.ddp").read_text(), ("edges", "changed")) if mode == "ddir" else nullcontext()
        ) as db:
            for t in range(hours):
                delta = w.source(t)
                if change:
                    change(t, w, delta)
                report.inputs.update(a for a, _, _ in delta)
                if mode == "scan":
                    active = owners
                elif mode == "events":
                    active = owners if not t else sorted({(a, i) for a, i, k in delta if k in subscriptions[a]})
                elif mode == "ddir":
                    active = await tracking.wake(db, delta, t)
                elif mode == "index":
                    active = owners if not t else sorted({o for k in delta for o in tracking.subscribers.get(k, ())})
                else:
                    raise ValueError(mode)
                changed = {}
                for owner in active:
                    decision, used = evaluate(owner, w, labels, programs)
                    app = owner[0]
                    report.evals[app] += 1
                    report.reads[app] += len(used)
                    if db or mode == "index":
                        tracking.replace(owner, used, local=mode == "index")
                    if current.get(owner) != decision:
                        changed[owner] = current[owner] = decision
                        report.changes[app] += 1
                report.peak_edges = max(report.peak_edges, tracking.width)
                w.act(t, changed)
                report.frames.append((delta, changed))
                report.effects.extend(w.effects)
                if journal:
                    journal.save(t, w, current, delta, w.effects)
                    if t % 96 == 47:
                        last, w, current = journal.reopen(copies)
                        assert last == t
                        report.restarts += 1
                w.effects.clear()
            if journal:
                persisted = [
                    tuple(r)
                    for (log,) in journal.db.execute("SELECT effects FROM cuts ORDER BY t")
                    for r in json.loads(log)
                ]
                assert persisted == report.effects
    report.elapsed = perf_counter() - start
    return report


def compare(reference, other):
    for t, (expected, actual) in enumerate(zip(reference.frames, other.frames, strict=True)):
        if expected != actual:
            raise AssertionError((other.mode, t, expected[1], actual[1]))
    assert reference.effects == other.effects


def summarize(runs):
    ref = runs[0]
    print("hours", len(ref.frames), "changes", ref.inputs.total(), "local effects", len(ref.effects))
    for app in APPS:
        print(
            app,
            ref.inputs[app],
            "evaluations",
            [r.evals[app] for r in runs],
            "field reads",
            [r.reads[app] for r in runs],
            "decisions",
            ref.changes[app],
            Counter(e[3] for e in ref.effects if e[1] == app),
        )
    for r in runs:
        print(
            r.mode,
            r.evals.total(),
            r.reads.total(),
            "peak edges",
            r.peak_edges,
            "restarts",
            r.restarts,
            round(r.elapsed, 3),
        )


async def main():
    cli = argparse.ArgumentParser()
    cli.add_argument("--hours", type=int, default=720)
    cli.add_argument("--copies", type=int, default=12)
    args = cli.parse_args()
    labels = await observe(Tape(path=PATH))
    runs = []
    for mode in ("scan", "events", "index", "ddir"):
        r = await simulate(mode, labels, hours=args.hours, copies=args.copies)
        if runs:
            compare(runs[0], r)
        runs.append(r)
    summarize(runs)


if __name__ == "__main__":
    asyncio.run(main())
