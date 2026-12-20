"""Kill a local dispatcher at the handoff between two durable SQLite databases.

The fake provider can durably queue a request whose effect is invisible at restart.
A cache miss, an authoritative negative and a pending request mean different things.
"""

import multiprocessing
import os
import sqlite3
from collections import Counter
from contextlib import closing
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory

from .dispatch import optimal, value
from .uncertain import crash, pending_plan

CUTS = ("prepared", "armed", "queued", "applied", "one_receipt", "both_receipts")
CONTRACTS = ("authoritative", "retained_key", "expired_key", "blind")
STRATEGIES = ("retry", "freeze", "contract")
JOBS = "AG"


def terminate(folder: Path, cut: str, delivered: str):
    """One worker writes each crash prefix, then exits without Python cleanup."""
    db = sqlite3.connect(folder / "actor.db", isolation_level=None)
    provider = sqlite3.connect(folder / "provider.db", isolation_level=None)
    db.execute("CREATE TABLE work(op TEXT PRIMARY KEY, phase TEXT, permitted INT)")
    provider.execute("CREATE TABLE requests(op TEXT, visible INT)")
    for job in JOBS:
        db.execute("INSERT INTO work VALUES (?, 'prepared',1)", (job,))
    if cut == "prepared":
        os._exit(71)
    db.execute("UPDATE work SET phase='armed'")
    if cut == "armed":
        os._exit(71)
    # Each operation may reach the service or get lost before acceptance.
    # Only the provider has this information after the connection drops.
    for job in delivered:
        provider.execute("INSERT INTO requests VALUES (?,0)", (job,))
    if cut == "queued":
        os._exit(71)
    provider.execute("UPDATE requests SET visible=1")
    if cut == "applied":
        os._exit(71)
    for job in JOBS:
        phase = "done" if provider.execute("SELECT 1 FROM requests WHERE op=?", (job,)).fetchone() else "absent"
        db.execute("UPDATE work SET phase=? WHERE op=?", (phase, job))
        if cut == "one_receipt":
            os._exit(71)
    os._exit(71)


class Provider:
    """Adapter contract visible to the recovering worker."""

    def __init__(self, connection, contract):
        self.db = connection
        self.contract = contract

    def lookup(self, job):
        if self.contract != "authoritative":
            return "unknown"
        row = self.db.execute("SELECT visible FROM requests WHERE op=?", (job,)).fetchone()
        if not row:
            return "absent"
        return "done" if row[0] else "queued"

    def send(self, job):
        # Retention here covers even an outstanding original request. An expired
        # key and a service without idempotency both accept a second request.
        if self.contract == "retained_key" and (
            row := self.db.execute("SELECT visible FROM requests WHERE op=?", (job,)).fetchone()
        ):
            return "done" if row[0] else "queued"
        self.db.execute("INSERT INTO requests VALUES (?,1)", (job,))
        return "done"


def resume(db, provider: Provider, strategy):
    for job, phase, permitted in db.execute("SELECT * FROM work ORDER BY op").fetchall():
        if phase in ("done", "cancelled"):
            continue
        if phase in ("armed", "queued", "unknown"):
            if strategy == "contract":
                phase = provider.lookup(job)
                if phase == "unknown" and provider.contract == "retained_key" and permitted:
                    phase = "replay"
            elif strategy == "retry" and permitted:
                phase = "replay"
            else:
                phase = "unknown"
        if phase in ("prepared", "absent", "replay"):
            if permitted:
                db.execute("UPDATE work SET phase='armed' WHERE op=?", (job,))
                phase = provider.send(job)
            else:
                phase = "cancelled"
        db.execute("UPDATE work SET phase=? WHERE op=?", (phase, job))


def trial(folder, contract, permitted, strategy):
    """Branch from identical disk images for each intervention."""
    with (
        closing(sqlite3.connect(":memory:", isolation_level=None)) as db,
        closing(sqlite3.connect(":memory:", isolation_level=None)) as service,
    ):
        for name, target in (("actor", db), ("provider", service)):
            with closing(sqlite3.connect(folder / f"{name}.db")) as source:
                source.backup(target)
        db.execute("UPDATE work SET permitted=?", (permitted,))
        provider = Provider(service, contract)
        before = service.execute("SELECT count(*) FROM requests").fetchone()[0]
        resume(db, provider, strategy)
        # A delayed first request can take effect after the recovery attempt.
        service.execute("UPDATE requests SET visible=1")
        if strategy == "contract" and contract == "authoritative":
            resume(db, provider, strategy)
        final = dict(db.execute("SELECT op,phase FROM work"))
        counts = Counter(job for (job,) in service.execute("SELECT op FROM requests"))
        assert permitted or counts.total() == before
        assert all(phase != "cancelled" or counts[k] == 0 for k, phase in final.items())
        assert all(phase != "done" or counts[k] >= 1 for k, phase in final.items())
        unresolved = sum(v not in ("done", "cancelled") for v in final.values())
        duplicates = sum(max(0, n - 1) for n in counts.values())
        if strategy == "contract":
            assert not duplicates
        return Counter(operations=2, duplicates=duplicates, unresolved=unresolved)


def recover_incidents(folder: Path, seed=4):
    """Recover from the two ambiguous starts using only the journal and later provider answers."""
    with (
        closing(sqlite3.connect(folder / "actor.db", isolation_level=None)) as db,
        closing(sqlite3.connect(folder / "provider.db", isolation_level=None)) as service,
    ):
        db.execute("UPDATE work SET permitted=0")
        # The lookup service is offline until three slots after both sends.
        resume(db, Provider(service, "blind"), "contract")
        unknown = {job for job, phase in db.execute("SELECT op,phase FROM work") if phase == "unknown"}
        assert unknown == set(JOBS)
        start, worlds = crash(seed)
        answer = start + 3
        safe = pending_plan(worlds, start, answer)
        # Starts in the common prefix are binding for the eventual plan.
        # Only A and G go through the simulated provider. Other jobs use
        # deterministic durations and a local schedule of accepted starts.
        db.execute("CREATE TABLE accepted(job TEXT PRIMARY KEY, start INT)")
        db.executemany("INSERT INTO accepted VALUES (?,?)", safe.items())
        service.execute("UPDATE requests SET visible=1")
        resume(db, Provider(service, "authoritative"), "contract")
        phases = dict(db.execute("SELECT op,phase FROM work"))
        assert set(phases.values()) <= {"done", "cancelled"}
        done = {k for k, v in phases.items() if v == "done"}
        world = next(w for w in worlds if set(w.started) == done)
        fixed = dict(db.execute("SELECT job,start FROM accepted"))
        plan = optimal(world.jobs, world.started | fixed, answer)
        return fixed, done, plan, value(world.jobs, plan)


def probe():
    totals = {(strategy, contract): Counter() for strategy in STRATEGIES for contract in CONTRACTS}
    with TemporaryDirectory() as tmp:
        for cut in CUTS:
            # Before crossing the network boundary only the empty outcome is possible.
            for delivered in ("",) if cut in ("prepared", "armed") else ("", "A", "G", "AG"):
                folder = Path(tmp) / f"{cut}-{delivered}"
                folder.mkdir()
                process = multiprocessing.get_context("spawn").Process(target=terminate, args=(folder, cut, delivered))
                process.start()
                process.join(20)
                if process.is_alive():
                    process.terminate()
                    process.join()
                    raise TimeoutError(cut)
                assert process.exitcode == 71
                process.close()
                for strategy, contract, permission in product(STRATEGIES, CONTRACTS, (True, False)):
                    totals[strategy, contract].update(trial(folder, contract, permission, strategy))
                if cut == "queued":
                    fixed, done, plan, points = recover_incidents(folder)
                    assert done == set(delivered)
                    print("waiting", fixed, "confirmed", delivered or "neither", "plan", plan, "points", points)
    return totals


if __name__ == "__main__":
    for k, v in probe().items():
        print(k, dict(v))
