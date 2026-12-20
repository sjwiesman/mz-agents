"""Refresh the self-contained schedule explorer from the reference implementations."""

import json

from .bids import auction, stress
from .dispatch import dispatch, local, optimal, value
from .menus import choose, menus
from .model import HERE
from .uncertain import crash, finish, pending_plan


def schedule(world, plan):
    return [value(world, plan), "".join(str(plan.get(k, "-")) for k in world)]


def case(seed, urgent):
    w = stress(seed, urgent)
    teams = menus(w)
    optimum = optimal(w)
    plans = [
        auction(w, True, True),
        auction(w, True, False),
        dispatch(w),
        dispatch(w, local(w)),
        *(choose(teams, n) for n in (1, 3, 8, None)),
        optimum,
    ]
    encoded = [schedule(w, p) for p in plans]
    assert encoded[-2][0] == encoded[-1][0]
    return dict(terms=[[j.ready, j.deadline, j.points] for j in w.values()], plans=encoded)


def recovery(delay):
    t, worlds = crash(4)
    end = t + delay
    common = pending_plan(worlds, t, end)
    choices = [finish(worlds, common, end), finish(worlds, {}, end), finish(worlds, {}, t)]
    return [[schedule(w.jobs, c[i]) for c in choices] for i, w in enumerate(worlds)]


def build():
    _, worlds = crash(4)
    jobs = worlds[-1].jobs
    return dict(
        jobs=[[j.team, j.uses, j.duration, j.after, j.excludes] for j in jobs.values()],
        cases=[[case(i, u) for i in range(10, 110)] for u in (False, True)],
        recovery=[recovery(d) for d in (1, 2, 3, 4)],
        terms=[[j.ready, j.deadline, j.points] for j in jobs.values()],
    )


def main():
    path = HERE / "replay.html"
    start, end = "<!-- begin results -->", "<!-- end results -->"
    prefix, rest = path.read_text().split(start)
    _, suffix = rest.split(end)
    payload = json.dumps(build(), separators=(",", ":"))
    path.write_text(
        prefix + start + '\n<script id="results" type="application/json">' + payload + "</script>\n" + end + suffix
    )


if __name__ == "__main__":
    main()
