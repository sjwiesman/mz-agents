"""Compare the generated programs with business decisions on closed batches."""

from random import Random

import pytest

from ..ideas.lab import run, trace
from .cases import collections, quality, trading
from .plan import Plan


@trace
async def test_cure_wins_and_does_not_count_standing_misses_twice(workers):
    p = collections()
    async with run(p.compile(), len(p.ports), workers) as cut:
        await cut((1, 7, 10, 2), (1, 8, 10))
        assert await cut.rows("review") == set()
        await cut((1, 7, 10, -2), (1, 7, 11), (1, 8, 12))
        assert await cut.rows("review") == {(7, 2), (8, 2)}
        await cut((1, 7, 12), (2, 7, 101))
        await cut()
        assert await cut.rows("review") == {(8, 2)}
        await cut((1, 7, 13))
        assert await cut.rows("review") == {(8, 2)}
        await cut((1, 7, 14))
        assert await cut.rows("review") == {(7, 2), (8, 2)}


@trace
async def test_freeze_origins_and_follow_live_links(workers):
    p = trading()
    async with run(p.compile(), len(p.ports), workers) as cut:
        await cut((1, 1, 8), (2, 1, 70), (3, 1, 2), (3, 1, 3), (3, 2, 3), (3, 3, 2))
        assert await cut.rows("blocks") == {(1, 8), (2, 8), (3, 8)}
        await cut((1, 1, 8, -1), (3, 1, 3, -1))
        assert await cut.rows("blocks") == {(1, 8), (2, 8), (3, 8)}
        await cut((3, 1, 2, -1))
        assert await cut.rows("blocks") == {(1, 8)}
        await cut((3, 1, 3))
        assert await cut.rows("blocks") == {(1, 8), (2, 8), (3, 8)}
        await cut((2, 1, 71))
        assert await cut.rows("blocks") == set()


@trace
async def test_trading_matches_serial_graph_search(workers):
    p = trading()
    rng = Random(73)
    desks = range(8)
    inputs = [set(), set(), set()]
    held = set()
    async with run(p.compile(), len(p.ports), workers) as cut:
        for _ in range(100):
            changes = []
            previous = inputs[1].copy()
            for _ in range(rng.randrange(9)):
                port = rng.choice([1, 2, 3, 3])
                k = rng.choice(desks)
                pair = k, rng.choice(desks) if port == 3 else k + 100 * port
                bag = inputs[port - 1]
                delta = -1 if pair in bag else 1
                bag.symmetric_difference_update({pair})
                changes.append((port, *pair, delta))
            await cut(*changes)
            breaches, authorizations, edges = inputs
            released = {desk for desk, _ in authorizations - previous}
            held = {(d, i) for d, i in held if d not in released} | breaches
            blocked = held.copy()
            work = list(held)
            while work:
                desk, incident = work.pop()
                for a, b in edges:
                    if a == desk and (b, incident) not in blocked:
                        blocked.add((b, incident))
                        work.append((b, incident))
            assert await cut.rows("blocks") == blocked


@trace
async def test_first_dispatch_precedes_inspection_even_on_late_inputs(workers):
    p = quality()
    async with run(p.compile(), len(p.ports), workers) as cut:
        # One subject qualifies. The second is already inspected at dispatch.
        await cut((3, 9, 1), (4, 1, 30), (4, 2, 30), (5, 2, 52), (6, 2, 9))
        assert await cut.rows("scored") == set()
        await cut((1, 1, 5), (2, 5, 9), (4, 1, 30, -1))
        await cut((4, 1, 30), (5, 1, 51), (6, 1, 9))
        assert await cut.rows("live") == {(1, 9)}
        assert await cut.rows("forecast") == set()
        assert await cut.rows("scored") == {(1, 30)}
        assert await cut.rows("misses") == {(1, 9)}
        await cut((6, 1, 9, -1))
        assert await cut.rows("misses") == set()


def test_invalid_programs_fail_before_install():
    p = Plan()
    prior = p.state("shipment", "trait")
    edges = p.input("rules", "trait", "shipment")
    with pytest.raises(ValueError, match="expected"):
        prior.expand(edges)
    with pytest.raises(ValueError, match="expected"):
        prior.set(Plan().input("other", "shipment", "trait"))
    with pytest.raises(ValueError, match="missing"):
        p.compile()
    prior.set(edges.reverse())
    with pytest.raises(ValueError, match="multiple"):
        prior.set(edges.reverse())
    with pytest.raises(ValueError):
        p.output('invalid"', prior)


@trace
async def test_one_agent_result_drives_live_risks_and_prospective_scoring(workers):
    from mz_workflows.agents import Final, Reply

    from .demo import BULLETIN, extract

    calls = []

    async def complete(request):
        calls.append(request.prompt)
        return Reply(
            answer=Final(
                output={
                    "rules": [
                        {"premise": "line_7", "consequence": "weak_seal"},
                        {"premise": "weak_seal", "consequence": "moisture_damage"},
                    ]
                }
            )
        )

    rules = await extract(BULLETIN, complete)
    assert rules == {(1, 2), (2, 3)}
    p = quality()
    async with run(p.compile(), len(p.ports), workers) as cut:
        await cut(*((2, a, b) for a, b in rules), (3, 3, 1))
        await cut((1, 101, 1), (1, 102, 4), (4, 101, 50), (4, 102, 50))
        assert await cut.rows("forecast") == {(101, 3)}
        assert await cut.rows("false_alarms") == set()

        # A corrected notice points to the other line, before labels arrive.
        await cut((2, 1, 2, -1), (2, 4, 2))
        assert await cut.rows("live") == {(102, 3)}
        await cut((5, 101, 1), (5, 102, 2), (6, 102, 3))
        assert await cut.rows("forecast") == {(101, 3)}
        assert await cut.rows("misses") == {(102, 3)}
        assert await cut.rows("false_alarms") == {(101, 3)}
        await cut((1, 103, 4), (4, 103, 51))
        assert await cut.rows("forecast") == {(101, 3), (103, 3)}
        assert calls == [BULLETIN]


@trace
async def test_program_finds_its_own_gap_and_requests_one_revision(workers):
    from mz_workflows.agents import Final, Reply

    from .demo import review

    for supported in (True, False):
        prompts = []

        async def complete(request, supported=supported, prompts=prompts):
            prompts.append(request.prompt)
            rules = [{"premise": "weak_seal", "consequence": "moisture_damage"}]
            if len(prompts) == 2 and supported:
                rules.append({"premise": "line_7", "consequence": "weak_seal"})
            return Reply(answer=Final(output={"rules": rules}))

        p = quality()
        async with run(p.compile(), len(p.ports), workers) as cut:
            result = await review(cut, complete)
            assert len(prompts) == 2
            assert "no path from Line 7" in prompts[1]
            assert result == ({(1, 2), (2, 3)} if supported else None)
            assert await cut.rows("gaps") == (set() if supported else {(1, 55)})


@trace
async def test_rule_edit_only_publishes_changed_risks(workers):
    p = quality()
    async with run(p.compile(), len(p.ports), workers) as cut:
        risks = await cut.db.tail("live")
        forecasts = await cut.db.tail("forecast")
        # One shipment uses only line 7. The other 999 have independent
        # evidence via line 8, including a shipment on both lines.
        facts = [(1, k, 4) for k in range(1, 1000)]
        dispatch = [(4, k, 50) for k in range(1000)]
        epoch = await cut((1, 0, 1), (1, 1, 1), *facts, *dispatch, (2, 1, 2), (2, 4, 2), (2, 2, 3), (3, 3, 1))
        assert len(risks.drain(epoch)) == len(forecasts.drain(epoch)) == 1000
        epoch = await cut((2, 1, 2, -1))
        assert [(r.key, r.value, r.diff) for r in risks.drain(epoch)] == [(0, 3, -1)]
        assert forecasts.drain(epoch) == []
