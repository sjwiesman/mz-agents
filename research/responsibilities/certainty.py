"""Resolve only questions that can change a decision. No model call per possible future."""

import asyncio
from collections import Counter, defaultdict
from itertools import product
from random import Random

from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.server import server

from .judgment import HERE


def bounds(ops, threshold, known):
    lower = sum(known.get(op, 0) for op in ops)
    upper = lower + sum(op not in known for op in ops)
    if lower >= threshold:
        return 1
    if upper < threshold:
        return 0
    return None


def enumerate_answers(ops, threshold, known):
    missing = set(ops) - known.keys()
    results = set()
    for bits in product((0, 1), repeat=len(missing)):
        complete = known | dict(zip(missing, bits, strict=True))
        results.add(int(sum(complete[k] for k in ops) >= threshold))
    return next(iter(results)) if len(results) == 1 else None


def generate(n=1000, m=5000):
    rng = Random(11)
    truth = {op: rng.randrange(2) for op in range(n)}
    jobs = []
    for _ in range(m):
        # The first tenth are shared infrastructure checks. Others are local.
        k = rng.randint(3, 9)
        deps = rng.sample(range(n // 10), 2) + rng.sample(range(n // 10, n), k - 2)
        jobs.append((deps, rng.randint(1, k)))
    return truth, jobs


def order(truth, jobs, policy, batch=25):
    unknown = set(truth)
    known = {}
    rng = Random(234)
    buckets = []
    while unknown:
        weights = Counter()
        if policy == "random":
            chosen = rng.sample(sorted(unknown), min(batch, len(unknown)))
        else:
            for ops, m in jobs:
                if bounds(ops, m, known) is not None:
                    continue
                remaining = [op for op in ops if op in unknown]
                missing_yes = m - sum(known.get(op, 0) for op in ops)
                # With fair independent bits a single reveal can finish the
                # decision in either direction when both tests hold.
                worth = int(missing_yes == 1) + int(missing_yes == len(remaining))
                for op in remaining:
                    weights[op] += 1 if policy == "reach" else 10_000 * worth + 1
            chosen = sorted(unknown, key=lambda op: (-weights[op], op))[:batch]
        known.update({op: truth[op] for op in chosen})
        unknown.difference_update(chosen)
        buckets.append(chosen)
    return buckets


def progress(truth, jobs, buckets):
    known = {}
    counts = []
    for chosen in buckets:
        known.update({op: truth[op] for op in chosen})
        counts.append(sum(bounds(ops, m, known) is not None for ops, m in jobs))
    return counts


async def run_ddir(truth, jobs, buckets):
    edits = []
    dependents = defaultdict(list)
    for k, (ops, m) in enumerate(jobs):
        edits.append(("limits", Update(k, (len(ops), m))))
        for op in ops:
            dependents[op].append(k)
            edits.append(("members", Update(op, k)))
    counts = []
    known = {}
    expected = {}
    async with server((HERE / "certainty.ddp").read_text(), ("limits", "members", "answers")) as db:
        for t, chosen in enumerate(buckets, 1):
            known.update({op: truth[op] for op in chosen})
            for op in chosen:
                edits.append(("answers", Update(op, truth[op])))
                for k in dependents[op]:
                    result = bounds(*jobs[k], known)
                    if result is not None:
                        expected[k] = result
            await db.advance(edits)
            edits = []
            actual = Counter(await db.peek("certain", t))
            assert actual == Counter(Update(k, v) for k, v in expected.items())
            counts.append(len(actual))
        # An ambiguous feed must invalidate previous proofs where the
        # remaining receipts are insufficient. Suppress all observations.
        await db.advance([("answers", Update(op, 1 - v)) for op, v in truth.items()])
        assert not await db.peek("certain", len(buckets) + 1)
    return counts


async def main():
    truth, jobs = generate()
    for policy in ("random", "reach", "pivotal"):
        groups = order(truth, jobs, policy)
        result = progress(truth, jobs, groups)
        if policy == "pivotal":
            assert await run_ddir(truth, jobs, groups) == result
        print(
            policy,
            [result[i] for i in (3, 9, 19, 29, 39)],
            "unresolved batch total",
            sum(len(jobs) - r for r in result),
        )


if __name__ == "__main__":
    asyncio.run(main())
