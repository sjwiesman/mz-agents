"""Offline contracts for reusable judgments, nested investigations and live proposals."""

import asyncio
from dataclasses import replace

import pytest

from mz_workflows import Continue, Stop
from research.agents.model import Tape

from . import lead, oncall
from .admission import best, greedy
from .planning import Exhausted, investigate


def test_state_and_result_can_differ():
    async def step(position: int) -> Continue[int] | Stop[str]:
        return Stop("finished") if position == 2 else Continue(position + 1)

    assert asyncio.run(investigate(0, step, limit=0)) == Exhausted(0)
    assert asyncio.run(investigate(0, step, limit=2)) == Exhausted(2)
    assert asyncio.run(investigate(0, step, limit=3)) == "finished"
    with pytest.raises(ValueError, match="negative"):
        asyncio.run(investigate(0, step, limit=-1))


@pytest.mark.parametrize(
    ("scenario", "verdict", "reads"),
    [
        ("internal", "blocked", 1),
        ("unknown", "unclear", 1),
        ("page", "ready", 2),
    ],
)
def test_investigation_reads_only_until_decided(scenario, verdict, reads):
    tape = Tape()
    evidence = oncall.signals(scenario)
    result = asyncio.run(oncall.assess(oncall.RULES["incident"], evidence.__getitem__, oncall.recorded(tape)))
    assert result == oncall.Finding(verdict, (1,) * reads)
    assert len(tape.calls) == reads
    plan = oncall.recommend(oncall.DUTIES["checkout"], result)
    assert bool(plan.proposals) == (verdict == "ready")


def test_missing_and_exhausted_are_different():
    calls = []

    async def judge(question):
        calls.append(question)
        return "ready"

    args = (("a", "b"), {0: oncall.Signal(revision=7, text="text")}.get, judge)
    assert asyncio.run(oncall.assess(*args, limit=1)) == oncall.Finding("exhausted", (7,))
    assert asyncio.run(oncall.assess(*args, limit=2)) == oncall.Finding("missing", (7,))
    assert calls == [oncall.Question(rule="a", evidence="text")] * 2


def test_selection_and_authority_change_without_another_investigation():
    plans = {k: oncall.recommend(d, oncall.Finding("ready", (1, 1))) for k, d in oncall.DUTIES.items()}

    def select(strategy, people=oncall.AVAILABLE):
        result = oncall.staff(plans, oncall.DUTIES, oncall.APPROVED, people, select=strategy)
        return {b.proposal.key: b.proposal.target.engineer for b in result.accepted}

    assert select(greedy) == {"checkout": "Jo"}
    assert select(best) == {"checkout": "Sam", "release": "Jo"}
    assert select(best, ("Jo",)) == {"checkout": "Jo"}
    # A stale proposal with a fresh finding and an old approval cannot carry over.
    plans["checkout"] = replace(plans["checkout"], status=oncall.Finding("ready", (2, 1)))
    assert select(best) == {"release": "Jo"}
    plans["checkout"] = oncall.recommend(oncall.DUTIES["checkout"], plans["checkout"].status)
    assert select(best) == {"release": "Jo"}


def test_replay_and_compiled_instructions():
    tape = Tape(path=lead.PATH)
    raw, raw_questions = asyncio.run(lead.compare(tape, "direct"))
    assert len(tape.calls) == 18 and raw_questions == 17
    assert sum(row[2] for row in raw) == 1
    assert sum(row[1] == "repeated" for row in raw) == 5
    guarded, guarded_questions = asyncio.run(lead.compare(tape, "guarded"))
    assert sum(row[2] for row in guarded) == 1 and guarded_questions == 15
    assert raw[5][3] == {"release": "Jo", "checkout": "Sam"}
    assert guarded[5] == (("release",), "out of scope", False, {})
    compiled, count = asyncio.run(lead.compare(tape, "translated"))
    assert (compiled, count) == asyncio.run(lead.compare(tape, "scripted"))
    assert count == 17 and all(row[2] for row in compiled)
    assert compiled[5][3] == {"release": "Jo"}
    assert compiled[2][3] == {"checkout": "Sam", "release": "Jo"}
    assert set(tape.entries) == {k for _, k in tape.calls}
    assert len(tape.entries) == 18


def test_conditional_scope_blocks_the_child_before_reading_its_input():
    requested = []

    async def inspect(kind):
        requested.append(kind)
        return oncall.recommend(oncall.DUTIES["release"], oncall.Finding("ready", (1, 1)))

    async def choose(brief):
        return "release" if not brief.findings else "incident"

    scope = lead.SCOPES[lead.CHECK_RELEASE]
    report = asyncio.run(lead.lead(lead.CHECK_RELEASE, choose, inspect, scope=scope))
    assert report.state == "out of scope" and requested == ["release"]
    assert report.reports and not report.plans()
    partial = asyncio.run(lead.lead(lead.CHECK_RELEASE, choose, inspect, scope=scope, limit=1))
    assert partial.state == "exhausted" and not partial.plans()
