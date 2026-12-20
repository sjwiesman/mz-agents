"""Recorded judgments, independent oracles and counterexamples. No paid requests."""

import asyncio
from collections import Counter
from itertools import product

import pytest

from research.agents.model import Tape

from . import attention, audit, certainty, delegation, inventory, journey, judgment, market
from .cases import Decision
from .runner import compare, simulate
from .world import World


@pytest.fixture(scope="module")
def labels():
    tape = Tape(path=judgment.PATH)
    result = asyncio.run(judgment.observe(tape))
    assert len(tape.calls) == len(tape.entries) == 50
    assert set(tape.entries) == {k for _, k in tape.calls}
    return result


def test_recording(labels):
    for app, cases in [
        ("travel", judgment.TRIPS),
        ("service", judgment.INCIDENTS),
        ("buy", judgment.VENDORS),
        ("mail0", judgment.MAIL),
        ("mail1", judgment.MAIL),
    ]:
        assert labels[app] == [c[-1 if app == "mail1" else 1] for c in cases]
    assert labels["factory"][5] is None


@pytest.fixture(scope="module")
def reference(labels):
    return asyncio.run(simulate("scan", labels))


def test_full_month(reference, labels):
    assert reference.inputs.total() == 56443
    assert reference.evals.total() == 43200
    assert len(reference.effects) == 3352
    for mode in ("events", "index", "ddir"):
        run = asyncio.run(simulate(mode, labels))
        compare(reference, run)
        if mode == "events":
            assert run.restarts == 8
            assert (run.evals.total(), run.reads.total()) == (16672, 65838)
        else:
            assert (run.evals.total(), run.reads.total(), run.peak_edges) == (8589, 42753, 378)


def test_month_outcomes_and_shared_limits(reference):
    transitions = Counter((app, d.verb) for _, changes in reference.frames for (app, _), d in changes.items())
    assert transitions["travel", "arrived"] == 30
    assert transitions["travel", "missed"] == 6
    assert transitions["service", "restored"] == 130
    assert transitions["service", "undo"] == 44
    assert transitions["buy", "filled"] == 360
    stock, spend, credits, pages = Counter(), Counter(), Counter(), Counter()
    for t, app, i, verb, item, count, price in reference.effects:
        day = t // 24
        if verb == "purchase":
            stock[day, item] += count
            spend[day, i] += count * price
        if verb == "interrupt":
            pages[day, i] += 1
        if verb.startswith("draft_"):
            assert app == "factory"
            credits[i, count] += 1
    assert stock.total() == 720 and max(stock.values()) <= 12
    assert max(spend.values()) <= 39
    assert pages.total() == 390 and max(pages.values()) <= 2
    assert credits.total() == 414 and max(credits.values()) <= 2


def test_replay_uses_exact_evidence(reference, labels):
    events = {t: (d.verb, facts) for t, d, facts in audit.explain(reference.frames[:211], ("travel", 0), labels)}
    assert events[1][0] == "reconcile" and events[3][0] == "en_route"
    assert events[63][0] == "await_permission"
    assert events[76][1]["balance"] == (420, 63)
    assert events[76][1]["grant"] == (1, 76)
    assert events[210][0] == "arrived"
    branch = asyncio.run(simulate("index", labels, change=audit.fork, hours=211))
    assert branch.frames[:76] == reference.frames[:76]
    assert branch.frames[210][1]["travel", 0].verb == "missed"
    assert [e[3] for e in branch.effects if e[1:3] == ("travel", 0)] == ["book", "refund"]


def test_subscription_drift(reference, labels):
    counts = audit.audit_routes(reference)
    assert tuple(map(sum, zip(*counts.values(), strict=True))) == (46, 14, 1689)
    assert asyncio.run(audit.extension(labels)) == [2, 4, 2]


def test_withdrawal_and_wrong_diagnosis(labels):
    def actions(data, change=None):
        r = asyncio.run(simulate("index", data, change=change, hours=8, copies=2))
        return [(e[0], e[3]) for e in r.effects if e[1:3] == ("service", 1)]

    assert actions(labels) == [(2, "canary_scale"), (4, "promote")]
    assert actions(labels, audit.same_cut) == [(2, "canary_scale"), (4, "undo")]
    wrong = list(labels["service"])
    wrong[1] = "bypass"
    assert actions(labels | {"service": wrong}) == [(2, "canary_bypass"), (4, "undo")]
    w = World(1)
    w.source(0)
    w.facts.update({("service", 0, k): v for k, v in dict(trial=1, verified=1, permit=0, failure=1).items()})
    with pytest.raises(AssertionError):
        w.act(4, {("service", 0): Decision("promote", 1)})
    assert not w.effects


def test_rebooking_respects_instructions(labels):
    result = journey.compare(labels)
    assert [v["arrived"] for v in result.values()] == [663, 814, 914, 950]
    assert [v.get("overrides", 0) for v in result.values()] == [0, 0, 0, 204]
    assert [v["spent"] for v in result.values()] == [196854, 233878, 310364, 340178]


def test_preference_and_attention_are_separate(labels):
    first, latest, pool, scoped = [attention.score(labels, m, "first") for m in ("first", "latest", "pool", "version")]
    assert [s["wrong_days"] for s in (first, latest, pool, scoped)] == [1000, 600, 1300, 0]
    assert pool["foreign_days"] == 2178 and latest["unwanted"] == 254
    assert attention.score(labels, "version", "all")["quiet"] == 3195
    reserve, learned = [attention.score(labels, "version", p) for p in ("reserve", "learn")]
    for s in (scoped, reserve, learned):
        assert s["quiet"] == s["unwanted"] == 0
        assert s["utility"] <= s["ceiling"] == 18260
    assert (scoped["critical"], reserve["critical"], learned["critical"]) == (3104, 3321, 3301)
    assert (scoped["utility"], reserve["utility"], learned["utility"]) == (16784, 17447, 17388)


def test_supplier_fairness():
    posted, single, value, age = [market.month(p) for p in ("posted", "one", "value", "age")]
    assert [s["orders"] for s in (posted, single, value, age)] == [19956, 10212, 20400, 20400]
    assert value["never_served"] == 259 and age["never_served"] == 0
    assert age["longest_miss"] == 1 and age["min_orders"] == 15
    assert (value["surplus"], age["surplus"]) == (927468, 835249)


def test_certainty_against_all_five_bit_completions():
    ops = range(5)
    for partial in product((None, 0, 1), repeat=len(ops)):
        known = {i: v for i, v in enumerate(partial) if v is not None}
        for m in range(1, 6):
            assert certainty.bounds(ops, m, known) == certainty.enumerate_answers(ops, m, known)


def test_shared_unknowns():
    truth, jobs = certainty.generate()
    for policy, total in (("random", 96658), ("reach", 57632), ("pivotal", 55780)):
        groups = certainty.order(truth, jobs, policy)
        counts = certainty.progress(truth, jobs, groups)
        assert counts[-1] == len(jobs)
        assert sum(len(jobs) - n for n in counts) == total
        if policy == "pivotal":
            assert asyncio.run(certainty.run_ddir(truth, jobs, groups)) == counts


def test_supervision_survives_edits_regrant_expiry_and_upgrade(labels):
    specs = labels["factory"]
    assert delegation.envelope(specs) == ([0, 1, 2, 6, 7], 4)
    assert delegation.races(specs) == {"name_only_stale": 5, "published": 1, "suppressed": 23}


def test_one_transfer_can_back_one_flexible_promise():
    cap = inventory.prove((1, 0), [(-1, 1)])
    assert cap == inventory.Capacity(0, 0, 1)
    assert inventory.admit(cap, [0, 1, 2, 2]) == (0, 0, 1)
    assert not cap.covers(inventory.admit(cap, [2, 2], independent=True))


def test_joint_promises_cover_every_possible_split():
    alternatives = ((-1, 1), (1, -1), (0, -1), (-1, 0))
    for moves in product(alternatives, repeat=3):
        cap = inventory.prove((3, 3), list(moves))
        worlds = set(inventory.outcomes((3, 3), moves))
        for demand in product(range(8), repeat=3):
            assert cap.covers(demand) == all(inventory.possible(state, demand) for state in worlds)
    stats = inventory.compare()
    assert [s["promised"] for s in stats.values()] == [5000, 2400, 3710, 3856]
    assert [s["infeasible"] for s in stats.values()] == [100, 0, 0, 0]
