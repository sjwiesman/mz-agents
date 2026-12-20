"""Plan around two missing acknowledgements without guessing which jobs happened."""

from dataclasses import dataclass, replace
from itertools import combinations

from .dispatch import END, Job, Plan, World, check, incidents, optimal, value


@dataclass(frozen=True)
class Possibility:
    jobs: World
    started: Plan


def crash(seed):
    """Checkout A and billing G are dispatched together and both replies go missing.

    Subsequent permission loss prevents retries. An urgent independent job K arrives
    at the same cut. Either, neither or both requests may have been accepted.
    """
    jobs = incidents(seed)
    t = max(jobs[k].ready for k in "AG")
    jobs["K"] = Job("emergency", "N", 1, t, t + 2, "", "", 11 + seed % 9)
    worlds = []
    for accepted in ("", "A", "G", "AG"):
        current = jobs.copy()
        for k in "AG":
            if k not in accepted:
                current[k] = replace(current[k], ready=END)
        worlds.append(Possibility(current, dict.fromkeys(accepted, t)))
    return t, worlds


def common(worlds: list[Possibility], begin: int, end: int):
    """All legal common starts before the two provider replies become visible.

    At most three single-person jobs fit in one slot. This enumerator checks
    interval assignments, independently of the optimizer's transition function.
    """

    def visit(t, actions):
        if t == end:
            yield actions
            return
        candidates = [k for k in worlds[0].jobs if k not in actions and k not in "AG"]
        for size in range(4):
            for group in combinations(candidates, size):
                more = actions | dict.fromkeys(group, t)
                if all(not check(w.jobs, w.started | more) for w in worlds):
                    yield from visit(t + 1, more)

    yield from visit(begin, {})


def finish(worlds: list[Possibility], actions: Plan, end: int):
    return [optimal(w.jobs, w.started | actions, end) for w in worlds]


def rewards(worlds, plans):
    return [value(w.jobs, p) for w, p in zip(worlds, plans, strict=True)]


def pending_plan(worlds: list[Possibility], t: int, end: int):
    # Uniform weights describe this experiment, not estimates of real provider behavior.
    def score(p):
        return (sum(rewards(worlds, finish(worlds, p, end))), -len(p))

    return max(common(worlds, t, end), key=score)


def experiment(seed, delay=3):
    t, worlds = crash(seed)
    end = min(t + delay, END)
    # Immediate truth is an upper bound. At the other extreme, stop starting
    # any work until the provider answers, even on independent resources.
    known = finish(worlds, {}, t)
    optimistic = {k: s for k, s in known[-1].items() if k not in "AG" and s < end}
    unsafe = [bool(check(w.jobs, w.started | optimistic)) for w in worlds]
    paused = finish(worlds, {}, end)

    safe = pending_plan(worlds, t, end)
    plans = finish(worlds, safe, end)
    return dict(
        start=t,
        answer=end,
        common=safe,
        unsafe=unsafe,
        frozen=rewards(worlds, paused),
        continued=rewards(worlds, plans),
        known=rewards(worlds, known),
    )


def sweep(count=10):
    for delay in (1, 2, 3, 4):
        rows = [experiment(seed, delay) for seed in range(count)]
        print(delay, {k: sum(sum(row[k]) for row in rows) for k in ("unsafe", "frozen", "continued", "known")})


if __name__ == "__main__":
    print(experiment(4))
    sweep()
