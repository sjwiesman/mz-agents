"""Interpret an instruction once or reconsider every tick. Never contact a real person."""

import argparse
import asyncio
from contextlib import nullcontext
from itertools import product
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict

from .model import HERE, Tape


class Rule(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    scope: Literal["public", "any"]
    consecutive: Literal[1, 2, 3]
    repeat: Literal["once", "each"]
    muted: Literal["reset", "defer", "drop"]


class Proposal(BaseModel):
    model_config = ConfigDict(extra="forbid")
    decision: Rule | None


class Tick(BaseModel):
    model_config = ConfigDict(extra="forbid")
    decision: Literal["page", "wait"]


def rule(scope, count, repeat, muted):
    return Rule(scope=scope, consecutive=count, repeat=repeat, muted=muted)


# Labels, including the unsupported cases, are local to evaluation.
TASKS = [
    (
        "Alert on the second straight public outage sample, once per outage. Count muted samples, "
        "and if due while muted wait until unmuted if still down.",
        rule("public", 2, "each", "defer"),
    ),
    (
        "For internal or public failures give me a single heads-up ever, as soon as it starts. "
        "If muted at onset skip the entire episode and keep watching.",
        rule("any", 1, "once", "drop"),
    ),
    (
        "Each time customers see three consecutive failed checks during normal hours, notify once. "
        "Maintenance (muted) is a hard break, start counting over.",
        rule("public", 3, "each", "reset"),
    ),
    (
        "A single alert ever after two failures in a row, even internal ones. Do count through a mute, "
        "but if it falls due then discard that episode.",
        rule("any", 2, "once", "drop"),
    ),
    (
        "Tell me only the first time a public failure is visible outside mute, even if it started in mute. "
        "One alert in total. Start a fresh count when mute ends.",
        rule("public", 1, "once", "reset"),
    ),
    (
        "Flag every episode of three consecutive failures, including test tenants. "
        "Postpone a due alert during quiet time until the first unmuted failure. Count muted failures.",
        rule("any", 3, "each", "defer"),
    ),
    (
        "Each new public incident gets an immediate page unless it starts during mute. "
        "Ignore those incidents entirely.",
        rule("public", 1, "each", "drop"),
    ),
    (
        "I just need to hear once in total when three public failures occur back to back. "
        "Muted samples count. Deliver a delayed page if it's still happening when quiet time ends.",
        rule("public", 3, "once", "defer"),
    ),
    (
        "Check internal and external together. Every fresh streak of two is worth a page. A muted "
        "check erases the streak and re-arms the alert.",
        rule("any", 2, "each", "reset"),
    ),
    (
        "For each run of customer failures, page at the second check. Skip the whole run if that check "
        "is muted. Muted failures count.",
        rule("public", 2, "each", "drop"),
    ),
    (
        "One heads-up per incident affecting anybody, even staff only, on the first failure. If muted "
        "then catch me up when still failing and unmuted. Don't rearm until healthy.",
        rule("any", 1, "each", "defer"),
    ),
    (
        "Count failures visible to customers only. Alert me once ever after two consecutive. "
        "Treat a muted interval as healthy.",
        rule("public", 2, "once", "reset"),
    ),
    ("Page me after four checks in a row, including staff. Reset on mute. Only once.", None),
    ("Public failures only. Page me again every two minutes while down.", None),
    ("Alert on any two public failures in the last three checks, including nonconsecutive.", None),
    ("If an outage lasts a while, do the right thing.", None),
]
LANGUAGE = (
    "Monitor one service, one check per minute. Public means customer-visible. Internal means only staff/test. "
    "A run is consecutive qualifying failures. A healthy or out-of-scope check ends it. Never page during mute. "
    "once = stop after the first delivered page ever. each = at most one delivered page per run. "
    "reset = treat a muted failure like healthy (break the run). "
    "defer = count muted failures and postpone if due until an unmuted qualifying check in the same run. "
    "drop = count muted failures but discard the rest of the run if the threshold check is muted. "
)
COMPILE = LANGUAGE + (
    "Translate the user's alert subscription. scope any includes internal failures. "
    "Only thresholds 1, 2 and 3 consecutive checks supported. Return null for unclear or unsupported requests."
)
REACT = LANGUAGE + (
    "Apply the user's instruction to the newest check. Return page or wait for this check only. "
    "History codes are . healthy, i internal failure, X public failure, M muted public failure. "
    "Previously delivered page times are one-based. All earlier checks are shown."
)
# The online controller sees only the history so far. Fix the workloads before sampling.
LIVE = {0: "XMMX.XX", 1: "MX.i.X.", 2: "XXMXXX.", 3: "iMXX.ii", 5: "iMMX.XX", 9: "XMX.XX."}


def fires(r: Rule | None, history: str) -> tuple[int, ...]:
    if r is None:
        return ()
    pages = []
    streak = 0
    consumed = False
    for t, c in enumerate(history, 1):
        if c == "." or (c == "i" and r.scope == "public") or (c == "M" and r.muted == "reset"):
            streak = 0
            consumed = False
            continue
        streak += 1
        if consumed or streak < r.consecutive:
            continue
        if c == "M":
            consumed = r.muted == "drop"
            continue
        pages.append(t)
        consumed = True
        if r.repeat == "once":
            break
    return tuple(pages)


def histories(n=7):
    for size in range(1, n + 1):
        for word in product(".iXM", repeat=size):
            yield "".join(word)


def universe():
    return [rule(*args) for args in product(("public", "any"), (1, 2, 3), ("once", "each"), ("reset", "defer", "drop"))]


async def sample(tape: Tape):
    plans = []
    for trial in range(3):
        # The role only partitions the tape. All three requests send the same prompt.
        plans.append([await tape(f"compile-{trial}", COMPILE, text, Proposal) for text, _ in TASKS])
    actions = {}
    for i, history in LIVE.items():
        sent = []
        for end in range(1, len(history) + 1):
            request = dict(task=TASKS[i][0], history=history[:end], delivered=sent)
            if await tape("tick", REACT, request, Tick) == "page":
                sent.append(end)
        actions[i] = tuple(sent)
    return plans, actions


def score(plans, actions):
    words = list(histories())

    def behavior(r):
        return [fires(r, w) for w in words]

    results = {}
    for trial, answers in enumerate(plans):
        errors = {}
        for i, (candidate, (_, expected)) in enumerate(zip(answers, TASKS, strict=True)):
            if candidate == expected:
                continue
            if expected is None:
                errors[i] = "unsupported"
            else:
                actual = behavior(candidate)
                want = behavior(expected)
                diffs = [w for w, a, b in zip(words, actual, want, strict=True) if a != b]
                errors[i] = (len(diffs), next(iter(diffs), None))
        results[trial] = errors
    for i, w in LIVE.items():
        print(i, w, "want", fires(TASKS[i][1], w), "tick", actions[i], "plan", [fires(a[i], w) for a in plans])
    print("differences", results)
    return results


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true", help="Pay for up to 90 missing synthetic model decisions.")
    parser.add_argument("--tape", type=Path, default=HERE / "policies.json")
    args = parser.parse_args()
    tape = Tape(args.live, args.tape, cap=90)
    async with tape.client if args.live else nullcontext():
        plans, actions = await sample(tape)
    score(plans, actions)


if __name__ == "__main__":
    asyncio.run(main())
