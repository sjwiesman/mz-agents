"""The serial oracle sees the same tickets, never the dataflow's verdicts."""

import asyncio
from random import Random

import pytest

from mz_workflows.runtime.codec import Update, term
from mz_workflows.runtime.server import ServerError, pulse, server
from research.ddir.probes import GENERAL, GUARD_INPUTS, GUARDS


def test_resolver():
    async def check():
        rng = Random(713)
        async with server(GENERAL, ("accesses",)) as db:
            heads = {}
            for epoch in range(1, 101):
                changes = []
                retry = set()
                for ticket in range(1, rng.randrange(1, 18)):
                    keys = rng.sample(range(1, 21), rng.randint(1, 4))
                    writes = set(keys[: rng.randint(1, len(keys))])
                    checks = {k: rng.choice([0, epoch - 1, epoch - 1, epoch - 1, rng.randrange(epoch)]) for k in keys}
                    for k, seen in checks.items():
                        changes.extend(
                            pulse(
                                "accesses",
                                (ticket, ("key", str(k)), int(k in writes)),
                                (seen, epoch, str(ticket)),
                                epoch,
                            )
                        )
                    if any(heads.get(k, (0, ""))[0] > seen for k, seen in checks.items()):
                        retry.add(Update(ticket))
                    else:
                        heads.update({k: (epoch, str(ticket)) for k in writes})
                rng.shuffle(changes)
                await db.advance(changes)
                assert set(await db.peek("retry", epoch)) == retry
                assert set(await db.peek("current", epoch)) == {Update(("key", str(k)), v) for k, v in heads.items()}

    asyncio.run(check())


def test_pins():
    async def check():
        program = """
-- Keep a rate by zone. An idle second input can still change the result
-- until its frontier has passed the requested snapshot.
let a = input "rates_a" : (List(int), (int, List(int)));
let b = input "rates_b" : (List(int), (int, List(int)));
output "rates" = a + b;
"""
        async with server(program, ("rates_a", "rates_b")) as db:
            tail = await db.tail("rates")
            old = ("北\n:🌾", (-(2**63), '{"price":4}'))
            new = (old[0], (2**63 - 1, '{"price":5}'))
            with pytest.raises(ServerError, match="not closed"):
                await db.peek("rates", 1)
            await db.advance([("rates_a", Update(*old))])
            assert tail.drain(1) == [Update(*old, time=1)]
            await db.advance(
                [("rates_a", Update(*old, diff=-1)), ("rates_a", Update(*new)), ("rates_b", Update("", (0, "")))]
            )
            assert set(tail.drain(2)) == {Update(*old, -1, 2), Update(*new, 1, 2), Update("", (0, ""), 1, 2)}
            assert await db.peek("rates", 1, old[0]) == [Update(*old)]
            assert not await db.peek("rates", 1, "")
            assert await db.peek("rates", 2, "") == [Update("", (0, ""))]
            with pytest.raises(ServerError, match="cannot feed"):
                await db.request("feed mw rates_b list() val=tuple(1,list()) time=1")
            await db.request("trim mw::rates 2")
            with pytest.raises(ServerError, match="read floor"):
                await db.peek("rates", 1)

    asyncio.run(check())


def test_bounds():
    for invalid in (-(2**63) - 1, 2**63, True):
        with pytest.raises(ValueError):
            term(invalid)


def test_column_widths():
    async def check():
        program = 'output "copy" = input "rows" : (int, (int, List(int)));'
        # The server picks the narrowest offsets for each column. These batches cross every width,
        # with negative bases, a constant column and lists of equal and unequal lengths.
        batches = [
            [(5, (7, "ab")), (6, (7, "cd"))],
            [(-3, (0, "")), (250, (1, "x" * 200))],
            [(-1000, (-1, "x" * 300)), (1000, (40000, "北"))],
            [(-(2**31), (2**31, "x" * 70000)), (2**31 - 1, (0, "y"))],
            [(-(2**63), (2**63 - 1, "")), (2**63 - 1, (-(2**63), "z"))],
        ]
        async with server(program, ("rows",)) as db:
            for epoch, batch in enumerate(batches, 1):
                rows = [Update(k, v, 1, epoch) for k, v in batch]
                await db.advance(change for row in rows for change in pulse("rows", row.key, row.value, epoch))
                assert set(await db.peek("copy", epoch)) == {Update(r.key, r.value) for r in rows}

    asyncio.run(check())


def test_dependencies_and_compaction():
    async def check():
        async with server(GENERAL, ("accesses",)) as db:
            # Odd tickets win. Each even ticket loses its read, so its
            # proposed write cannot block the next ticket in this chain.
            changes = []
            for t in range(1, 33):
                changes.extend(pulse("accesses", (t, ("cell", str(t - 1)), 0), (0, 1, ""), 1))
                changes.extend(pulse("accesses", (t, ("cell", str(t)), 1), (0, 1, "same"), 1))
            await db.advance(changes)
            assert set(await db.peek("retry", 1)) == {Update(t) for t in range(2, 33, 2)}
            await db.advance()
            assert not await db.peek("retry", 2)

            key = ("cell", "1")
            for e in range(3, 13):
                batch = []
                for ticket, seen in enumerate((0, e, e - 1), 1):
                    batch.extend(pulse("accesses", (ticket, key, 1), (seen, e, "same"), e))
                await db.advance(batch)
                assert set(await db.peek("retry", e)) == {Update(1), Update(2)}
                assert await db.peek("current", e, key) == [Update(key, (e, "same"))]
                await db.request(f"trim mw::current {e}")
                await db.request(f"trim mw::retry {e}")
            await db.advance()
            assert len(await db.peek("current", 13)) == 16
            with pytest.raises(ServerError, match="read floor"):
                await db.peek("current", 11, key)

    asyncio.run(check())


def test_guarded_publication():
    async def check():
        probe = (
            GUARDS
            + """
output "winners" = owners;
output "versions" = latest | map((g, e) ->
    (g match (RowRevision ((s, k) -> (s, k, 0)), Readiness (s -> (s, "", 1))), e));
"""
        )
        async with server(probe, GUARD_INPUTS) as db:
            key = ("北:🌾", "x:y", 0)
            ready = ("北:🌾", "", 1)
            await db.advance([*pulse("edits", key, 1, 1)])
            await db.advance([*pulse("edits", key, 2, 2)])
            await db.advance([*pulse("edits", key, 3, 3)])
            await db.request("trim mw::versions 3")
            # One ABA, two failed checks in the same ticket, a read of
            # the newest version and an ordinary unguarded completion.
            rows = [*pulse("edits", ready, 4, 4)]
            for t in range(1, 6):
                rows.extend(pulse("replies", t, ("job", str(t)), 4))
            for t, k, pin in [
                (1, key, 1),
                (2, key, 2),
                (2, ready, 2),
                (3, key, 3),
                (4, ready, 3),
                (3, ("北:🌾", "", 0), 3),
            ]:
                rows.extend(pulse("checks", k, (t, pin), 4))
            await db.advance(reversed(rows))
            assert set(await db.peek("winners", 4)) == {Update(t, ("job", str(t))) for t in (3, 5)}
            await db.advance()
            assert not await db.peek("winners", 5)
            assert set(await db.peek("versions", 5)) == {Update(key, 3), Update(ready, 4)}

    asyncio.run(check())


def test_signed_source_revisions():
    """A pure deletion advances a guard, including the last readiness retraction."""
    from mz_workflows.runtime.engine import INPUTS, program

    async def check():
        probe = (
            program(1)
            + """
output "row_versions" = latest(RowRevision(k), t) |- (k, t);
output "source_versions" = latest(Readiness(s), t) |- (s, t);
"""
        )
        async with server(probe, INPUTS) as db:
            key = ("a:北", "")
            await db.advance(
                [("tracked", Update(key[0])), ("rows", Update(key, "a")), ("blocked_sources", Update(key[0]))], 10
            )
            await db.advance([("rows", Update(key, "a", -1)), ("rows", Update(key, "b"))], 12)
            assert await db.peek("row_versions", 12) == [Update(key, 12)]
            await db.advance([("rows", Update(key, "b", -1)), ("blocked_sources", Update(key[0], (), -1))], 14)
            await db.advance([], 99)
            assert await db.peek("row_versions", 99) == [Update(key, 14)]
            assert await db.peek("source_versions", 99) == [Update(key[0], 14)]

    asyncio.run(check())
