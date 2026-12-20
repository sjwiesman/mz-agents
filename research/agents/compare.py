"""Replay the same questions across harnesses. Exact duplicate provider questions share one sample."""

import argparse
import asyncio
from collections import Counter
from contextlib import nullcontext
from pathlib import Path

from .judgments import POLICY, Result, cases, combine, gate, investigate
from .model import TAPE, Tape


async def compare(ask: Tape):
    summaries = {}
    for name in ["direct", "investigator", "constrained", "fanout", "short_circuit", "second_pass"]:
        calls = Counter()
        reads = errors = 0
        mistakes = {}
        outcomes = {}
        critical = []
        for case in cases():
            start = len(ask.calls)
            if name in ("direct", "second_pass"):
                result = await ask("direct", POLICY, [gate(case.a), gate(case.b)], Result)
                reads += 2
                if name == "second_pass" and result == "unclear":
                    result = await ask(
                        "reviewer",
                        POLICY + " Recheck an uncertain judgment. Look for decisive contrary evidence even if another "
                        "requirement is unanswered. A stated exclusion that applies is a contradiction.",
                        [gate(case.a), gate(case.b)],
                        Result,
                    )
                    reads += 2
            elif name in ("investigator", "constrained"):
                result, count, bad = await investigate(case, ask, name == "constrained")
                reads += count
                errors += bad
            else:
                # Both specialists are independent. Sample serially so the comparison is about
                # question count, not network parallelism. The short path can skip a known loser.
                left = await ask("specialist", POLICY, [gate(case.a)], Result)
                reads += 1
                if name == "short_circuit" and left == "blocked":
                    result = "blocked"
                else:
                    right = await ask("specialist", POLICY, [gate(case.b)], Result)
                    reads += 1
                    result = combine(left, right)
            key = f"{case.domain}/{case.name}"
            expected = combine(case.a.gold, case.b.gold)
            outcomes[key] = result
            if result != expected:
                mistakes[key] = (expected, result)
                if result == "ready":
                    critical.append(key)
            calls.update(k for _, k in ask.calls[start:])
        summaries[name] = dict(
            correct=len(outcomes) - len(mistakes),
            wrong=mistakes,
            false_ready=critical,
            evidence_items=reads,
            invalid_paths=errors,
            queries=calls.total(),
            distinct=len(calls),
            tokens=sum(ask.entries[k]["input"] + ask.entries[k]["output"] for k in calls),
        )
    return summaries


async def main():
    import json

    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true", help="Call OpenAI for missing questions. This costs money.")
    parser.add_argument("--tape", type=Path, default=TAPE)
    args = parser.parse_args()
    tape = Tape(live=args.live, path=args.tape)
    async with tape.client if args.live else nullcontext():
        report = await compare(tape)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
