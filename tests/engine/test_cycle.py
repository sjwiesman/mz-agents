"""Control individual native cuts without bypassing the worker or SQL resolver."""

import asyncio
from contextlib import asynccontextmanager
from typing import LiteralString, cast

from psycopg.conninfo import make_conninfo

from scripts.cycle_demo import Order, Policy, application, demonstrate, event, until
from tests.engine.test_effects import connection
from tests.reference import cycle
from tests.reference.db import scratch
from tests.reference.prefix import connect, feed, maintain, publish, submit


def test_live_subscriptions(mz):
    with scratch(mz, *cycle.SCHEMA) as db:
        asyncio.run(demonstrate(db, make_conninfo(mz, dbname=db.info.dbname)))


class Lab:
    def __init__(self, db, writer, clock, stream, app, socket, calls):
        self.db, self.writer, self.clock, self.stream = db, writer, clock, stream
        self.app, self.socket, self.calls = app, socket, calls

    def rows(self, query: LiteralString, *params):
        return self.db.execute(query, params).fetchall()

    def policy(self, item, revision=1, enabled=True, expires=None):
        event(self.db, item, revision, Policy(enabled=enabled), source="demo.policy", expires=expires)

    def order(self, key, item, notice, revision=1):
        event(self.db, key, revision, Order(item=item, notice=notice))

    async def evaluate(self, key):
        p = await cycle.evaluate(self.writer, self.socket, self.app, "fulfill:" + key)
        assert p
        return p

    async def reserve(self, key):
        owner = "fulfill:" + key
        [(resource,)] = self.rows("SELECT resource FROM ready WHERE owner=%s", owner)
        p = await cycle.reserve(self.writer, owner, resource)
        assert p
        return p

    async def deliver(self, op):
        answer = await cycle.deliver(self.writer, self.socket, self.app, op.ticket)
        assert answer
        return answer

    async def close(self, *proposals):
        batch = await anext(self.stream)
        assert {ticket for ticket, _ in batch} == {p.ticket for p in proposals}
        await publish(self.clock, batch)
        return [p for p in proposals if self.rows("SELECT ticket FROM survivors WHERE ticket=%s", p.ticket)]

    async def win(self, *proposals):
        await submit(self.writer, *proposals)
        assert await self.close(*proposals) == list(proposals)

    async def start_hold(self, key):
        await self.win(await self.evaluate(key))
        op = await self.reserve(key)
        await self.win(op)
        answer = await self.deliver(op)
        await self.win(await cycle.settle(self.writer, answer))
        await self.win(await self.evaluate(key))


@asynccontextmanager
async def lab(mz, **kwargs):
    with scratch(mz, *cycle.SCHEMA) as db:
        url = make_conninfo(mz, dbname=db.info.dbname)
        calls = []
        app = application(calls, **kwargs)
        cycle.install(db, app)
        async with (
            asyncio.timeout(50),
            await connect(url) as writer,
            await connect(url) as clock,
            feed(url) as stream,
            connection(app) as socket,
        ):
            yield Lab(db, writer, clock, stream, app, socket, calls)


def test_last_unit_and_replies(mz):
    async def run():
        async with lab(mz, capacity=1) as t:
            t.policy("tea")
            for key in "ab":
                t.order(key, "tea", key)
                await t.start_hold(key)
            a, b = await t.reserve("a"), await t.reserve("b")
            assert a.seen == b.seen
            await submit(t.writer, a, b)
            assert not t.rows("SELECT * FROM delivery")
            assert not t.rows("SELECT * FROM workflow_outputs")
            assert t.rows("SELECT lane,used FROM budget_usage") == [("provider", 2)]
            assert await cycle.deliver(t.writer, t.socket, t.app, a.ticket) is None
            [winner] = await t.close(a, b)
            loser = a if winner == b else b
            assert await cycle.deliver(t.writer, t.socket, t.app, loser.ticket) is None
            assert dict(t.rows("SELECT lane,used FROM budget_usage")) == {"business": 1, "provider": 5}
            assert not t.rows("SELECT * FROM ready")
            answer = await t.deliver(winner)
            assert len(t.calls) == 3 and t.calls[-1].id == winner.ticket
            # Two independently prepared settlements must advance the receipt
            # and the provider meter exactly once.
            first = await cycle.settle(t.writer, answer)
            second = await cycle.settle(t.writer, answer)
            assert first and second
            await submit(t.writer, first, second)
            assert not t.rows("SELECT * FROM effect_results WHERE operation=%s", winner.ticket)
            assert len(await t.close(first, second)) == 1
            assert await cycle.settle(t.writer, answer) is None
            assert dict(t.rows("SELECT lane,used FROM budget_usage")) == {"business": 1, "provider": 4}
            assert not t.rows("SELECT * FROM workflow_outputs")
            key = t.calls[-1].key
            await t.win(await t.evaluate(key))
            expected = [("fulfill:" + key, "held-tea/sent-" + key)]
            assert t.rows("SELECT * FROM workflow_outputs") == expected
            while await maintain(t.writer, 1):
                assert t.rows("SELECT * FROM workflow_outputs") == expected
            assert t.rows("SELECT count(*) FROM operations") == [(3,)]
            assert not t.rows("SELECT * FROM losers")

    asyncio.run(run())


def test_settlement_conflict_and_superseded_owner(mz):
    async def run():
        async with lab(mz) as t:
            for key in "ab":
                t.policy(key)
                t.order(key, key, "shared")
            await t.win(await t.evaluate("a"), await t.evaluate("b"))
            first = await t.reserve("a")
            await t.win(first)
            answer = await t.deliver(first)
            stale = await cycle.settle(t.writer, answer)
            # An unrelated order consumes capacity from the same meter
            # after the reply was prepared. Retrying must reuse that reply.
            other = await t.reserve("b")
            await t.win(other)
            assert stale
            await submit(t.writer, stale)
            assert not await t.close(stale)
            assert not t.rows("SELECT * FROM effect_results")
            assert t.rows("SELECT used FROM budget_usage") == [(6,)]
            t.policy("a", 2, False)
            replacement = await t.evaluate("a")
            retried = await cycle.settle(t.writer, answer)
            await t.win(replacement, retried)
            assert t.rows("SELECT * FROM workflow_outputs") == [("fulfill:a", "disabled")]
            assert t.rows("SELECT used FROM budget_usage") == [(4,)]
            assert len(t.calls) == 1
            # The obsolete receipt must survive for cleanup. It must never
            # publish the obsolete workflow output or send its notification.
            clear = await t.reserve("a")
            await t.win(clear)
            assert dict(t.rows("SELECT lane,used FROM budget_usage")) == {"cleanup": 3, "provider": 4}
            cleared = await t.deliver(clear)
            assert t.calls[-1].target is None and t.calls[-1].receipt == "held-a"
            await t.win(await cycle.settle(t.writer, cleared))
            assert not t.rows("SELECT * FROM effect_results")
            assert not t.rows("SELECT * FROM ready WHERE owner='fulfill:a'")
            assert [op.target for op in t.calls] == ["a", None]

    asyncio.run(run())


def test_external_change_and_expiry(mz):
    async def run():
        async with lab(mz, capacity=1) as t:
            t.order("a", "tea", "one")
            t.policy("tea")
            pinned = await t.evaluate("a")
            t.policy("tea", 2, False)
            await t.win(pinned)
            assert not t.rows("SELECT * FROM ready")
            assert not t.rows("SELECT * FROM workflow_outputs")
            t.policy("tea", 3)
            # Restoring identical evidence permits reuse of the original proof.
            hold = await t.reserve("a")
            await t.win(hold)
            await t.win(await cycle.settle(t.writer, await t.deliver(hold)))
            await t.win(await t.evaluate("a"))
            notify = await t.reserve("a")
            await t.win(notify)
            # Replacing a row with the same value and a near expiry avoids
            # coupling test correctness to installation and evaluation time.
            [(now,)] = t.rows("SELECT mz_now()::text FROM closed_prefix")
            t.policy("tea", 4, expires=int(now) + 200)
            await until(lambda: t.rows("SELECT authorized FROM delivery") == [(False,)])
            skipped = await t.deliver(notify)
            assert skipped.status == "skipped" and len(t.calls) == 1
            await t.win(await cycle.settle(t.writer, skipped))
            assert t.rows("SELECT lane,used FROM budget_usage") == [("provider", 1)]
            assert not t.rows("SELECT * FROM resource_heads WHERE kind='commit'")
            t.policy("tea", 5)
            fresh = await t.reserve("a")
            assert fresh.ticket != notify.ticket
            await t.win(fresh)
            await t.win(await cycle.settle(t.writer, await t.deliver(fresh)))
            await t.win(await t.evaluate("a"))
            assert t.rows("SELECT value FROM workflow_outputs") == [("held-tea/sent-one",)]
            assert [op.target for op in t.calls] == ["tea", "one"]

    asyncio.run(run())


def test_concurrent_calls_shared_commit_and_withdrawal(mz):
    async def run(db, url):
        calls, waiting = [], set()
        app = application(calls)
        cycle.install(db, app)
        release = asyncio.Event()
        action = app.actions["hold"]
        hold = action.body

        async def pause(op):
            if op.target:
                waiting.add(op.owner)
                await release.wait()
            return await hold(op)

        action.body = pause
        async with cycle.running(url, app, workers=2):
            event(db, "tea", 1, Policy(enabled=True), source="demo.policy")
            for key in "ab":
                event(db, key, 1, Order(item="tea", notice="shared"))
            # Independent sends overlap even though reservation and settlement
            # advance the same meter. Both receipts can wake separate owners.
            await until(lambda: len(waiting) == 2)
            assert db.execute("SELECT lane,used FROM budget_usage").fetchall() == [("provider", 6)]
            release.set()
            await until(lambda: db.execute("SELECT count(*) FROM workflow_outputs").fetchone() == (2,))
            assert db.execute("SELECT DISTINCT value FROM workflow_outputs").fetchall() == [("held-tea/sent-shared",)]
            assert len([op for op in calls if op.target == "shared"]) == 1
            assert dict(db.execute("SELECT lane,used FROM budget_usage")) == {"business": 1, "provider": 4}
            event(db, "a", 2, None)
            await until(
                lambda: (
                    db.execute("SELECT count(*) FROM operations WHERE target IS NULL AND status='result'").fetchone()
                    == (1,)
                )
            )
            assert db.execute("SELECT owner FROM workflow_outputs").fetchall() == [("fulfill:b",)]
            assert calls[-1].owner == "fulfill:a" and calls[-1].receipt == "held-tea"
            assert db.execute("SELECT count(*) FROM operations WHERE kind='commit'").fetchone() == (1,)

    with scratch(mz, *cycle.SCHEMA) as db:
        asyncio.run(run(db, make_conninfo(mz, dbname=db.info.dbname)))


def test_rolling_window_and_refusal(mz):
    async def run():
        async with lab(mz, capacity=1, window=1600) as t:
            t.policy("tea")
            for key, notice in [("a", "refuse"), ("b", "next")]:
                t.order(key, "tea", notice)
                await t.start_hold(key)
            first = await t.reserve("a")
            await t.win(first)
            assert not t.rows("SELECT * FROM ready")
            refusal = await t.deliver(first)
            assert refusal.status == "refusal"
            await t.win(await cycle.settle(t.writer, refusal))
            assert not t.rows("SELECT * FROM ready")
            [(deadline,)] = t.rows("SELECT settled_at + 1600 FROM operations WHERE operation=%s", first.ticket)
            await t.win(await t.evaluate("a"))
            assert t.rows("SELECT value FROM workflow_outputs") == [("declined",)]
            await until(lambda: t.rows("SELECT owner FROM ready") == [("fulfill:b",)])
            [(now,)] = t.rows("SELECT mz_now()::text FROM closed_prefix")
            assert int(now) >= deadline
            second = await t.reserve("b")
            await t.win(second)
            await t.win(await cycle.settle(t.writer, await t.deliver(second)))
            await t.win(await t.evaluate("b"))
            assert t.rows("SELECT value FROM workflow_outputs ORDER BY owner") == [
                ("declined",),
                ("held-tea/sent-next",),
            ]
            assert [op.target for op in t.calls] == ["tea", "tea", "refuse", "next"]

    asyncio.run(run())


def test_cycle_indexes(mz):
    with scratch(mz, *cycle.SCHEMA) as db:
        for query, index in [
            ("SUBSCRIBE work", "work_idx"),
            ("SELECT * FROM checkpoint_image", "image_idx"),
            ("SELECT * FROM checkpoint_cut", "checkpoint_cut_primary_idx"),
            ("SELECT ticket FROM retire_tickets LIMIT 50", "retire_tickets_primary_idx"),
            ("SELECT cut FROM retire_images LIMIT 1", "retire_images_primary_idx"),
            ("SELECT ticket FROM pending_tickets WHERE ticket='a'", "pending_tickets_primary_idx"),
            ("SUBSCRIBE (SELECT operation FROM reservations)", "reservation_idx"),
            ("SELECT * FROM current_inputs WHERE source='s' AND k='x'", "current_idx"),
            ("SELECT * FROM effect_results WHERE resource='r' AND target='t'", "effect_results_idx"),
            ("SUBSCRIBE (SELECT * FROM hints WHERE mod(crc32(owner || resource)::bigint, 4) = 2)", "hints_idx"),
            ("SELECT * FROM work WHERE owner='a'", "work_idx"),
            ("SELECT * FROM reusable WHERE node_key='a'", "reuse_idx"),
            ("SELECT * FROM known_seeds WHERE seed='a'", "seeds_idx"),
            ("SELECT * FROM repair_path WHERE owner='a'", "repair_idx"),
            ("SELECT * FROM span_plan WHERE owner='a' AND eid='e'", "span_plan_idx"),
            ("SELECT * FROM step_values WHERE step_key='s'", "seals_idx"),
            ("SELECT * FROM current_answers WHERE fingerprint='q'", "answers_idx"),
            ("SELECT * FROM observations_by_node WHERE eid='e'", "observations_idx"),
            ("SELECT * FROM declarations_by_node WHERE eid='e'", "declarations_idx"),
            ("SELECT * FROM receipts_by_node WHERE eid='e'", "receipts_idx"),
            ("SELECT * FROM reads_by_node WHERE eid='e'", "reads_idx"),
            ("SELECT * FROM timers_by_node WHERE eid='e'", "timers_idx"),
            ("SELECT * FROM proposals_by_node WHERE eid='e'", "proposals_idx"),
            ("SELECT * FROM ready,closed_prefix WHERE owner='a' AND resource='r'", "ready_idx"),
            ("SELECT * FROM delivery WHERE operation='x'", "delivery_idx"),
            ("SELECT * FROM operations,closed_prefix WHERE operation='x' AND settlement IS NULL", "operations_idx"),
            ("SELECT value FROM workflow_outputs WHERE owner='a'", "outputs_idx"),
        ]:
            plan = db.execute(cast(LiteralString, "EXPLAIN PLAN FOR " + query)).fetchone()
            assert plan and index in plan[0], plan


def test_unchanged_work_after_stale_proof(mz, monkeypatch):
    async def run(db, url):
        calls = []
        app = application(calls)
        cycle.install(db, app)
        original = cycle.engine.invoke
        evaluations = []

        async def revoke_after_pin(*args):
            proofs = await original(*args)
            evaluations.append(proofs[0].result)
            if len(evaluations) == 1:
                event(db, "tea", 2, Policy(enabled=False), source="demo.policy")
            return proofs

        monkeypatch.setattr(cycle.engine, "invoke", revoke_after_pin)
        async with cycle.running(url, app):
            event(db, "tea", 1, Policy(enabled=True), source="demo.policy")
            event(db, "a", 1, Order(item="tea", notice="one"))
            # The driver and the evaluation hint stay unchanged. The proof
            # can win ordering even though its external input is obsolete.
            await until(lambda: db.execute("SELECT value FROM workflow_outputs").fetchall() == [("disabled",)])
            assert evaluations == [None, '"disabled"']
            assert not calls and not db.execute("SELECT * FROM reservations").fetchall()

    with scratch(mz, *cycle.SCHEMA) as db:
        asyncio.run(run(db, make_conninfo(mz, dbname=db.info.dbname)))


def test_superseded_reservation_never_reaches_delivery(mz):
    async def run():
        async with lab(mz) as t:
            t.policy("tea")
            t.order("a", "tea", "notice")
            await t.win(await t.evaluate("a"))
            old = await t.reserve("a")
            t.policy("tea", 2, False)
            await t.win(await t.evaluate("a"))
            # Restoring the old source value does not restore the old proof ID.
            t.policy("tea", 3)
            await t.win(await t.evaluate("a"))
            await submit(t.writer, old)
            assert not await t.close(old)
            assert not t.rows("SELECT * FROM operations")
            assert not t.rows("SELECT * FROM budget_usage")
            assert not t.calls
            assert t.rows("SELECT owner FROM ready") == [("fulfill:a",)]

    asyncio.run(run())


def test_open_reservation_outlives_meter_window(mz):
    async def run():
        async with lab(mz, meter_capacity=3, window=500) as t:
            t.policy("tea")
            for key in "ab":
                t.order(key, "tea", key)
            await t.win(await t.evaluate("a"), await t.evaluate("b"))
            # Holds have distinct resources and no business budget. Only
            # the provider meter can cause one of these proposals to lose.
            a, b = await t.reserve("a"), await t.reserve("b")
            await submit(t.writer, a, b)
            [winner] = await t.close(a, b)
            [(stamp, owner)] = t.rows("SELECT epoch,owner FROM operations")
            await until(lambda: int(t.rows("SELECT mz_now()::text FROM closed_prefix")[0][0]) >= stamp + 500)
            assert t.rows("SELECT lane,used FROM budget_usage") == [("provider", 3)]
            assert not t.rows("SELECT * FROM ready")
            await t.win(await cycle.settle(t.writer, await t.deliver(winner)))
            await until(lambda: bool(t.rows("SELECT * FROM ready")))
            [(next_owner,)] = t.rows("SELECT owner FROM ready")
            assert {owner, next_owner} == {"fulfill:a", "fulfill:b"}
            assert len(t.calls) == 1 and not t.rows("SELECT * FROM budget_usage")

    asyncio.run(run())
