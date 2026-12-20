"""Offline replay, independent plan checks, DDIR watches and local process failure tests."""

import asyncio
import json
from collections import Counter
from dataclasses import replace
from itertools import combinations

import pytest

from . import bids, crash, dispatch, explore, menus, policies, uncertain, watch, witness
from .model import HERE, Tape


def test_policy_recording():
    tape = Tape(path=HERE / "policies.json")
    plans, online = asyncio.run(policies.sample(tape))
    assert len(tape.calls) == len(tape.entries) == 90
    assert set(tape.entries) == {k for _, k in tape.calls}
    scores = policies.score(plans, online)
    assert [set(s) for s in scores.values()] == [{0, 10, 13}, {0, 10, 13, 14}, {0, 10, 13, 14}]
    for errors in scores.values():
        assert errors[0] == (864, "XX.XX")
        assert errors[10] == (11028, "i.i")
    correct = {i: policies.fires(policies.TASKS[i][1], w) for i, w in policies.LIVE.items()}
    assert sum(online[i] == correct[i] for i in online) == 1
    assert sum(policies.fires(plans[0][i], w) == correct[i] for i, w in policies.LIVE.items()) == 5
    assert sum(w[t - 1] == "M" for i, w in policies.LIVE.items() for t in online[i]) == 2


def test_previews_distinguish_every_different_behavior():
    rules = policies.universe()
    assert len(rules) == 36
    for candidate in rules:
        review = witness.preview(candidate)
        assert 1 <= len(review) <= 4
        for other in rules:
            actual = any(policies.fires(candidate, w) != policies.fires(other, w) for w in review)
            assert actual == (witness.distinguish(candidate, other) is not None)
    # Cross-check the pair search against the separate direct interpreter.
    pairs = list(combinations(rules, 2))
    assert sum(witness.distinguish(a, b) is None for a, b in pairs) == 2
    lengths = {}
    for word in policies.histories():
        streams = {r: policies.fires(r, word) for r in rules}
        for pair in pairs:
            if streams[pair[0]] != streams[pair[1]]:
                lengths[pair] = len(word)
        pairs = [p for p in pairs if p not in lengths]
        if len(pairs) == 2:
            break
    assert len(lengths) == 628 and max(lengths.values()) == 7
    for (a, b), length in lengths.items():
        example = witness.distinguish(a, b)
        assert example and len(example) == length
        assert policies.fires(a, example) != policies.fires(b, example)


def test_watch_machine():
    assert asyncio.run(watch.probe()) == (17, 612, 383)


@pytest.mark.parametrize(("reasoning", "valid", "points", "guided"), [(False, 1, 22, 612), (True, 8, 543, 673)])
def test_schedules(reasoning, valid, points, guided):
    path = HERE / ("deliberate.json" if reasoning else "schedules.json")
    tape = Tape(path=path, deliberate=reasoning)
    rows = asyncio.run(dispatch.compare(tape))
    assert set(tape.entries) == {k for _, k in tape.calls}
    assert sum(r["raw"] is not None for r in rows) == valid
    assert sum(r["raw"] or 0 for r in rows) == points
    assert sum(r["guided"] for r in rows) == guided
    assert sum(r["optimum"] for r in rows) == 747
    assert all(r["conflicts"] > 0 for r in rows)
    if not reasoning:
        assert sum(r["repair"] is not None for r in rows) == 3


def test_interval_and_cross_team_constraints():
    w = dispatch.incidents(4)
    assert dispatch.check(w, {"B": 3})
    assert dispatch.check(w, {"G": 0, "H": 1})
    assert dispatch.check(w, {"A": 0, "C": 2})
    assert dispatch.check(w, {"H": 6, "G": 0})
    assert dispatch.check(w, {"A": 0, "E": 0})
    assert not dispatch.check(w, {"A": 0, "B": 2})
    with pytest.raises(ValueError, match="cross-team"):
        menus.menus(w | {"B": replace(w["B"], after="AG")})


def test_snapshot_matches_two_independent_solvers():
    text = (HERE / "replay.html").read_text()
    saved = json.loads(text.split('<script id="results" type="application/json">')[1].split("</script>")[0])
    assert explore.build() == saved
    for cases, levels in zip(
        saved["cases"],
        (
            [7066, 3768, 4170, 7046, 4674, 5938, 7381, 8032, 8032],
            [16442, 9361, 6631, 16201, 15376, 17053, 18913, 19564, 19564],
        ),
        strict=True,
    ):
        assert [sum(c["plans"][i][0] for c in cases) for i in range(9)] == levels
    w = bids.stress(26, True)
    assert dispatch.value(w, bids.auction(w, True, True)) == 22
    assert dispatch.value(w, menus.choose(menus.menus(w))) == 172


def test_two_lost_replies():
    totals = []
    for delay in range(1, 5):
        rows = [uncertain.experiment(seed, delay) for seed in range(10)]
        for r in rows:
            assert sum(r["frozen"]) <= sum(r["continued"]) <= sum(r["known"])
            assert all(v <= cap for v, cap in zip(r["continued"], r["known"], strict=True))
        totals.append([sum(sum(r[k]) for r in rows) for k in ("unsafe", "frozen", "continued", "known")])
    assert totals == [[0, 2295, 2528, 2564], [0, 1562, 2398, 2564], [13, 866, 2184, 2564], [23, 572, 2040, 2564]]
    assert uncertain.experiment(4)["common"] == {"K": 0, "D": 1, "E": 2}


def test_process_crashes():
    totals = crash.probe()
    assert all(r["operations"] == 72 for r in totals.values())
    assert totals["contract", "authoritative"] == Counter(operations=72)
    assert totals["contract", "retained_key"] == Counter(operations=72, unresolved=26)
    assert totals["contract", "expired_key"] == Counter(operations=72, unresolved=44)
    assert totals["retry", "expired_key"]["duplicates"] == 10
    assert all(totals["contract", p]["duplicates"] == 0 for p in crash.CONTRACTS)
