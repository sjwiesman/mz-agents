"""Time pinned grouped reads on an already populated scalar receipt arrangement."""

import argparse
import asyncio
import hashlib
import json
from collections.abc import Iterable
from itertools import batched
from pathlib import Path
from random import Random
from time import perf_counter

from mz_workflows.runtime.codec import Update, term
from mz_workflows.runtime.engine import INPUTS, program
from mz_workflows.runtime.inputs import COMMIT
from mz_workflows.runtime.providers import ANSWER, Answer, receipt
from mz_workflows.runtime.server import Server, ServerError, server
from scripts.compare_runtime import resident_kib, summary

QUERY = Path(__file__).with_suffix(".ddp").read_text()
# Inject index entries directly, avoiding unrelated workflow and settlement state.
PRODUCER = (
    program(1).replace('output "receipts" =', "let actual_receipts =")
    + """
let fixtures = input "fixtures" : ((Text, Text, int, Owner), Answer);
output "receipts" = actual_receipts + fixtures;
"""
)
OWNER = ("work", "a")
SHARED = ("", "")
TARGET = '"charge"'
type Question = tuple[str, str, int, tuple[str, str]]
type Results = dict[int, Answer | None]


def key(i: int):
    return hashlib.sha256(str(i).encode()).hexdigest()


def answer(r: str, version: int = 0):
    return Answer(r, 1, f'"ok{version}"', SHARED)


def entry(r: str, version: int = 0, diff: int = 1):
    return "fixtures", Update((r, TARGET, COMMIT, SHARED), answer(r, version), diff)


def decode(rows: list[Update], size: int) -> Results:
    if not rows:
        raise ServerError("missing result")
    result: Results = {}
    for row in rows:
        if row.diff != 1 or not isinstance(row.value, tuple):
            raise ServerError("unexpected multiplicity")
        i, raw = row.value
        if not isinstance(i, int) or i in result or not 0 <= i < size:
            raise ServerError("ambiguous receipt")
        a = ANSWER.validate_python(raw, strict=True)
        result[i] = None if a.success == -1 else a
    if any(result.values()) and (len(result) != size or None in result.values()):
        raise ServerError("partial disclosure")
    return result


async def temporary(db: Server, pin: int, keys: list[str], phases: list[float], slot: int = 0) -> Results:
    return await query(db, pin, ((r, TARGET, COMMIT, OWNER) for r in keys), phases, slot)


async def query(db: Server, pin: int, questions: Iterable[Question], phases: list[float], slot: int = 0) -> Results:
    """One caller owns this slot until drop completes, including cancellation."""
    name = f"group{slot}"
    start = perf_counter()
    try:
        await db.request(f"load {name} receipts=mw::receipts begin\n{QUERY}\n{name} end-load")
    except asyncio.CancelledError:
        # Server.request writes the command before it first suspends.
        await db.request(f"drop {name}")
        raise
    try:
        loaded = perf_counter()
        feeds = [f"feed {name} members {i} val={term(question)} time={pin}" for i, question in enumerate(questions)]
        await db.request("\n".join(["open", *feeds, f"seal {name} members []", "shut"]))
        fed = perf_counter()
        result = decode(await db.request(f"peek {name}::result as-of {pin} as corgi"), len(feeds))
        read = perf_counter()
    finally:
        await db.request(f"drop {name}")
    phases.extend([loaded - start, fed - loaded, read - fed, perf_counter() - read])
    return result


async def direct(db: Server, pin: int, keys: list[str], width: int) -> Results:
    found = []
    if width == 1:
        found = [await receipt(db, pin, OWNER, r, TARGET, COMMIT) for r in keys]
    else:
        for batch in batched(keys, width, strict=False):
            found.extend(await asyncio.gather(*(receipt(db, pin, OWNER, r, TARGET, COMMIT) for r in batch)))
    missing = {i: None for i, v in enumerate(found) if v is None}
    return missing or dict(enumerate(found))


async def seed(db: Server, cardinality: int):
    for batch in batched(range(cardinality), 1024, strict=False):
        commands = db.feed((entry(key(i)) for i in batch), 10)
        await db.request("\n".join([*commands, "shut"]))
    await db.advance([], 10)
    await db.request("trim mw::receipts 10")


def report(**fields):
    print(json.dumps(fields), flush=True)


async def compare(db: Server, n: int, size: int, repeats: int, missing: bool, pin: int = 10, floor: int = 10):
    epoch = db.epoch
    rng = Random(173)
    methods = ["loop", "pipeline32", "temporary"]
    times: dict[str, list[float]] = {m: [] for m in methods}
    stages = []
    for iteration in range(repeats + 2):
        keys = [key(i) for i in rng.sample(range(n), size)]
        expected: Results = {i: answer(r, pin - 10 if r == key(0) else 0) for i, r in enumerate(keys)}
        if missing:
            keys[-1] = key(n)
            expected = {size - 1: None}
        rng.shuffle(methods)
        for method in methods:
            phases = []
            start = perf_counter()
            if method == "temporary":
                result = await temporary(db, pin, keys, phases)
            else:
                result = await direct(db, pin, keys, 1 if method == "loop" else 32)
            elapsed = perf_counter() - start
            assert result == expected and db.epoch == epoch
            if iteration >= 2:
                times[method].append(elapsed)
                if phases:
                    stages.append(phases)
    report(
        rows=n,
        members=size,
        missing=missing,
        samples=repeats,
        epoch=epoch,
        pin=pin,
        floor=floor,
        **{m: summary(durations) for m, durations in times.items()},
        phases_ms=[summary(s)["p50_ms"] for s in zip(*stages, strict=True)],
        rss_kib=resident_kib(),
    )


async def churn(db: Server, n: int, size: int, method: str, cycles: int, concurrency: int, progress: str):
    """Compare a held pin and the latest snapshot, then release the hold halfway."""
    rng = Random(121)
    floor = 10
    version = 0
    resource = key(0)
    window = min(1000, max(1, cycles // 10))
    durations = []
    start = perf_counter()

    async def read(j: int):
        pin = floor if j % 2 else db.epoch
        keys = [resource, *(key(i) for i in rng.sample(range(1, n), size - 1))]
        begin = perf_counter()
        if method in ("temporary", "fresh"):
            rows = await temporary(db, pin, keys, [], j if method == "fresh" else j % concurrency)
        else:
            rows = await direct(db, pin, keys, 32)
        durations.append(perf_counter() - begin)
        assert rows == {i: answer(r, version if not i and pin != 10 else 0) for i, r in enumerate(keys)}

    interval = 10_000 if progress == "bursts" else 100
    for batch in batched(range(cycles), concurrency, strict=False):
        if progress != "idle" and batch[0] % interval == 0:
            if progress == "changes":
                await db.advance([entry(resource, version, -1), entry(resource, version + 1)])
                version += 1
            else:
                await db.advance()
            if batch[0] >= cycles // 2:
                floor = db.epoch
                await db.request(f"trim mw::receipts {floor}")
        await asyncio.gather(*(read(j) for j in batch))
        done = batch[-1] + 1
        if len(durations) >= window or done == cycles:
            elapsed = perf_counter() - start
            report(
                rows=n,
                members=size,
                method=method,
                progress=progress,
                concurrency=concurrency,
                done=done,
                floor=floor,
                epoch=db.epoch,
                rss_kib=resident_kib(),
                **summary(durations),
                groups_s=round(len(durations) / elapsed, 1),
            )
            durations.clear()
            start = perf_counter()
    if floor > 10:
        try:
            await temporary(db, 10, [resource], [])
        except ServerError as exc:
            assert "frontier" in str(exc)
        else:
            raise AssertionError("old pin remained readable")
    assert not db.waiters and not db.rows
    await read(0)


async def history(db: Server, n: int, sizes: list[int], repeats: int):
    """Grow the retained history without growing the live set."""
    resource = key(0)
    for changes in (0, 100, 1000):
        for version in range(db.epoch - 10, changes):
            await db.advance([entry(resource, version, -1), entry(resource, version + 1)])
        for pin in sorted({10, db.epoch}):
            for size in sizes:
                await compare(db, n, size, repeats, False, pin)
    await db.request(f"trim mw::receipts {db.epoch}")
    for size in sizes:
        await compare(db, n, size, repeats, False, db.epoch, db.epoch)


async def main(args):
    for n in args.rows:
        async with server(PRODUCER, (*INPUTS, "fixtures")) as db:
            start = perf_counter()
            await seed(db, n)
            report(rows=n, seed_s=round(perf_counter() - start, 2), rss_kib=resident_kib())
            if args.history:
                await history(db, n, args.sizes, args.repeats)
                continue
            if args.churn:
                await churn(db, n, args.members, args.method, args.churn, args.concurrency, args.progress)
                continue
            for size in args.sizes:
                if size <= n:
                    await compare(db, n, size, args.repeats, False)
                    if size in (4, 64):
                        await compare(db, n, size, args.repeats, True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, nargs="+", default=[256, 10_000, 100_000])
    parser.add_argument("--sizes", type=int, nargs="+", default=[1, 4, 16, 64, 256])
    parser.add_argument("--repeats", type=int, default=31)
    parser.add_argument("--history", action="store_true")
    parser.add_argument("--churn", type=int, default=0)
    parser.add_argument("--members", type=int, default=4)
    parser.add_argument("--method", choices=["temporary", "fresh", "pipeline32"], default="temporary")
    parser.add_argument("--concurrency", type=int, choices=[1, 2, 4, 10], default=1)
    parser.add_argument("--progress", choices=["idle", "empty", "bursts", "changes"], default="idle")
    args = parser.parse_args()
    if min(*args.rows, *args.sizes, args.repeats, args.members) <= 0 or args.churn < 0:
        parser.error("sizes and repetitions must be positive")
    if args.churn and (args.history or args.members > min(args.rows)):
        parser.error("churn requires enough rows for a group and cannot combine with history")
    if args.history and max(args.sizes) > min(args.rows):
        parser.error("history requires enough rows for the largest group")
    asyncio.run(main(args))
