"""Find histories that would distinguish two alert rules before installing either."""

import asyncio
from collections import deque
from functools import cache
from itertools import combinations

from .model import HERE, Tape
from .policies import TASKS, Rule, fires, sample, universe


# Counts short of the threshold are nonnegative. -1 suppresses this episode,
# -2 means that the watch has already delivered its only page.
@cache
def advance(r: Rule | None, state: int, event: str) -> tuple[int, bool]:
    if not r or state == -2:
        return -2, False
    if event == "." or (event == "i" and r.scope == "public") or (event == "M" and r.muted == "reset"):
        return 0, False
    if state == -1:
        return -1, False
    if state + 1 < r.consecutive:
        return state + 1, False
    if event == "M":
        return (-1 if r.muted == "drop" else r.consecutive - 1), False
    return (-2 if r.repeat == "once" else -1), True


@cache
def distinguish(a: Rule | None, b: Rule | None) -> str | None:
    """Breadth-first search over pairs of states. Exhaustion proves equal page streams."""
    todo = deque([(0, 0, "")])
    seen = {(0, 0)}
    while todo:
        x, y, w = todo.popleft()
        for c in ".iXM":
            i, send_left = advance(a, x, c)
            j, send_right = advance(b, y, c)
            if send_left != send_right:
                return w + c
            if (i, j) not in seen:
                seen.add((i, j))
                todo.append((i, j, w + c))
    return None


@cache
def preview(candidate: Rule) -> tuple[str, ...]:
    """Greedily cover alternatives with short tests. The intended rule is unavailable here."""
    rivals = {other for other in universe() if distinguish(candidate, other) is not None}
    words = {w for other in rivals if (w := distinguish(candidate, other)) is not None}

    # One timeline can expose several different mistakes. Choose a small
    # deterministic suite with no claim of minimum size.
    def differences(w):
        return {r for r in rivals if fires(r, w) != fires(candidate, w)}

    tests = []
    while rivals:
        chosen = min(words, key=lambda w: (-len(differences(w)), len(w), w))
        tests.append(chosen)
        rivals -= differences(chosen)
    return tuple(tests)


def report(plans):
    rules = universe()
    words = [distinguish(a, b) for a, b in combinations(rules, 2)]
    print("equivalent pairs", words.count(None), "longest minimal example", max(len(w) for w in words if w))
    suites = [len(preview(r)) for r in rules]
    print("review lengths", min(suites), sum(suites) / len(suites), max(suites))
    for i, (_, expected) in enumerate(TASKS):
        answers = [p[i] for p in plans]
        if len(set(answers)) == 1 and answers[0] is not None and expected:
            c = answers[0]
            failing = [w for w in preview(c) if fires(c, w) != fires(expected, w)]
            if failing:
                print("unanimous error", i, c, preview(c), "caught by", failing)


if __name__ == "__main__":
    report(asyncio.run(sample(Tape(path=HERE / "policies.json")))[0])
