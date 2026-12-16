"""Pause worker traffic on purpose to expose precise ordering boundaries."""

import asyncio
from contextlib import asynccontextmanager

import pytest

from examples.sandbox import sandbox
from mz_workflows import Ctx, Pending
from mz_workflows.ddir import engine
from tests.ddir.freight import Load, Submission, build

pytestmark = pytest.mark.usefixtures("mz")


async def wait(demo, query, expected):
    while demo.rows(query) != expected:
        await asyncio.sleep(0.04)


COST = "SELECT (value->>'cost')::int FROM workflow_outputs WHERE workflow='plan'"
RESULT = "SELECT value->>'status' FROM final_outputs"
ROOM = "SELECT available FROM capacity_usage WHERE source='credit'"
DISPATCH = "SELECT value FROM workflow_outputs WHERE workflow='dispatch'"


class Pause:
    def __init__(self, monkeypatch, name):
        self.paused = asyncio.Event()
        self.release = asyncio.Event()
        self.target = ""
        original = getattr(engine, name)

        async def delay(*args):
            job = args[-1]
            if name == "deliver" and self.target == "send":
                self.paused.set()
                await self.release.wait()
            result = await original(*args)
            if name == "invoke" and self.target and job.owner[0] == self.target:
                self.paused.set()
                await self.release.wait()
            return result

        monkeypatch.setattr(engine, name, delay)


@asynccontextmanager
async def lab(monkeypatch, *, agent=False, guard=True, send=False, recheck_send=False, checked=False, stubborn=False):
    app, setup, calls = build(guard=guard, agent=agent, recheck_send=recheck_send, checked=checked, stubborn=stubborn)
    gate = Pause(monkeypatch, "deliver" if send else "invoke")
    async with sandbox(app, setup, workers=3) as demo, asyncio.timeout(32):
        try:
            await wait(demo, COST, [(40,)])
            if checked:
                await wait(
                    demo, "SELECT (value->>'cost')::int FROM workflow_outputs WHERE workflow='eligible'", [(40,)]
                )
            calls.clear()
            yield demo, gate, calls
        finally:
            gate.release.set()


def submit(demo):
    demo.db.execute("""INSERT INTO app.requests
        SELECT 'Q', row_key, value FROM workflow_outputs WHERE workflow='plan'""")


async def held(demo):
    submit(demo)
    await wait(demo, ROOM, [(60,)])
    [(token,)] = demo.rows("SELECT admission_id FROM pending_decisions")
    return token


def both(demo, token, cents, label="approved"):
    # The proposal and the driver stay byte-identical. Only a fact
    # underneath the workflow changes in the same cut as the vote.
    with demo.db.transaction():
        demo.db.execute("INSERT INTO app.prices VALUES ('West/rail',2,%s)", (cents,))
        demo.db.execute("INSERT INTO app.votes VALUES (%s,%s)", (token, label))


@pytest.mark.parametrize("agent", [False, True])
@pytest.mark.parametrize("cents", [4050, 7000])
def test_vote_and_input_change(monkeypatch, agent, cents):
    async def run():
        async with lab(monkeypatch, agent=agent) as (demo, gate, calls):
            token = await held(demo)
            gate.target = "plan"
            both(demo, token, cents)
            await gate.paused.wait()
            await wait(demo, COST, [])
            assert demo.rows(RESULT) == []
            assert demo.rows(ROOM) == [(60,)]
            assert demo.rows("SELECT admission_id FROM pending_decisions") == [(token,)]
            assert "sent" not in calls
            gate.release.set()
            await wait(demo, COST, [(cents // 100,)])
            same = cents == 4050
            await wait(demo, DISPATCH, [("rail" if same else "superseded",)])
            assert demo.rows(ROOM) == [(60 if same else 100,)]
            assert demo.rows(RESULT) == [("accepted" if same else "superseded",)]
            assert calls.count("sent") == int(same)
            assert "rate" in calls
            if same:
                assert "plan" not in calls and not any(c.startswith("model") for c in calls)
            assert not demo.rows("SELECT admission_id FROM pending_decisions")

    asyncio.run(run())


@pytest.mark.parametrize("guard", [False, True])
def test_late_ticket(monkeypatch, guard):
    async def run():
        async with lab(monkeypatch, guard=guard) as (demo, gate, _):
            gate.target = "authorize"
            submit(demo)
            await gate.paused.wait()
            demo.db.execute("INSERT INTO app.prices VALUES ('West/rail',2,7000)")
            await wait(demo, COST, [(70,)])
            gate.release.set()
            await demo.drain.wait()
            assert demo.rows("SELECT count(*) FROM pending_decisions") == [(int(not guard),)]
            assert demo.rows("SELECT count(*) FROM final_bindings") == [(int(not guard),)]
            if guard:
                assert not demo.rows("SELECT * FROM capacity_usage WHERE used>0")
                # The original key remains available after losing authority.
                demo.db.execute("""UPDATE app.requests SET terms='{"cost":70,"service":"rail"}'::jsonb""")
                await wait(demo, ROOM, [(30,)])
            else:
                assert demo.rows(ROOM) == [(60,)]

    asyncio.run(run())


def test_frozen_terms_control(monkeypatch):
    async def run():
        async with lab(monkeypatch, agent=True, guard=False) as (demo, _, calls):
            token = await held(demo)
            both(demo, token, 7000)
            await wait(demo, COST, [(70,)])
            await wait(demo, DISPATCH, [("rail",)])
            assert calls.count("sent") == 1
            assert demo.rows(ROOM) == [(60,)]

    asyncio.run(run())


@pytest.mark.parametrize("event", ["expired", "withdrawn", "unrelated", "vote-disappears"])
def test_while_paused(monkeypatch, event):
    async def run():
        async with lab(monkeypatch, agent=True) as (demo, gate, calls):
            token = await held(demo)
            gate.target = "plan"
            if event == "withdrawn":
                demo.db.execute("DELETE FROM app.loads")
                await wait(demo, RESULT, [("superseded",)])
                assert demo.rows(ROOM) == [(100,)]
            elif event == "unrelated":
                with demo.db.transaction():
                    demo.db.execute("INSERT INTO app.prices VALUES ('West/air',2,2000)")
                    demo.db.execute("INSERT INTO app.votes VALUES (%s,'approved')", (token,))
                await wait(demo, DISPATCH, [("rail",)])
                assert calls == ["sent"] and not gate.paused.is_set()
            elif event == "expired":
                both(demo, token, 7000, "expired")
                await gate.paused.wait()
                await wait(demo, RESULT, [("expired",)])
                assert demo.rows(ROOM) == [(100,)]
            else:
                both(demo, token, 4050)
                await gate.paused.wait()
                demo.db.execute("DELETE FROM app.votes")
                gate.release.set()
                await wait(demo, COST, [(40,)])
                await demo.drain.wait()
                assert demo.rows(RESULT) == []
                assert demo.rows(ROOM) == [(60,)]
                demo.db.execute("INSERT INTO app.votes VALUES (%s,'approved')", (token,))
                await wait(demo, DISPATCH, [("rail",)])

    asyncio.run(run())


@pytest.mark.parametrize("recheck", [True, False])
def test_change_after_acceptance(monkeypatch, recheck):
    async def run():
        async with lab(monkeypatch, send=True, recheck_send=recheck) as (demo, gate, calls):
            token = await held(demo)
            gate.target = "send"
            demo.db.execute("INSERT INTO app.votes VALUES (%s,'approved')", (token,))
            await gate.paused.wait()
            demo.db.execute("INSERT INTO app.prices VALUES ('West/rail',2,7000)")
            await wait(demo, COST, [(70,)])
            gate.release.set()
            await wait(demo, DISPATCH, [("needs-reconciliation" if recheck else "rail",)])
            await demo.drain.wait()
            assert demo.rows(RESULT) == [("accepted",)]
            assert demo.rows(ROOM) == [(60,)]
            assert calls.count("sent") == int(not recheck)

    asyncio.run(run())


@pytest.mark.parametrize("checked", [False, True])
@pytest.mark.parametrize("stubborn", [False, True])
def test_policy_gap(monkeypatch, checked, stubborn):
    async def run():
        async with lab(monkeypatch, agent=True, checked=checked, stubborn=stubborn) as (demo, _, calls):
            token = await held(demo)
            if stubborn:
                both(demo, token, 7000)
            else:
                with demo.db.transaction():
                    demo.db.execute("INSERT INTO app.prices VALUES ('West/air',2,2000)")
                    demo.db.execute("INSERT INTO app.votes VALUES (%s,'approved')", (token,))
            await wait(demo, DISPATCH, [("superseded" if checked else "rail",)])
            await demo.drain.wait()
            assert demo.rows(COST) == [(40,)]
            assert demo.rows(ROOM) == [(100 if checked else 60,)]
            assert calls.count("sent") == int(not checked)
            assert calls.count("model-2") == int(stubborn)

    asyncio.run(run())


def test_change_back_while_worker_is_busy(monkeypatch):
    async def run():
        async with lab(monkeypatch) as (demo, gate, calls):
            token = await held(demo)
            gate.target = "plan"
            both(demo, token, 7000)
            await gate.paused.wait()
            await wait(demo, COST, [])
            # A repair for 70 is in flight. Its evidence will be stale on
            # arrival. No valid 70 contract ever reaches the decision.
            demo.db.execute("INSERT INTO app.prices VALUES ('West/rail',3,4000)")
            gate.release.set()
            await wait(demo, DISPATCH, [("rail",)])
            assert demo.rows(COST) == [(40,)]
            assert demo.rows(ROOM) == [(60,)]
            assert calls.count("sent") == 1

    asyncio.run(run())


def test_ambiguous_producer_blocks_instead_of_releasing(monkeypatch):
    async def run():
        async with lab(monkeypatch) as (demo, _, calls):
            token = await held(demo)
            with demo.db.transaction():
                demo.db.execute("INSERT INTO app.loads VALUES ('A','East')")
                demo.db.execute("INSERT INTO app.votes VALUES (%s,'approved')", (token,))
            await wait(demo, COST, [])
            await demo.drain.wait()
            assert demo.rows(RESULT) == [] and demo.rows(ROOM) == [(60,)]
            assert "sent" not in calls
            demo.db.execute("DELETE FROM app.loads WHERE lane='East'")
            await wait(demo, DISPATCH, [("rail",)])

    asyncio.run(run())


def test_request_cannot_move_an_open_review(monkeypatch):
    async def run():
        async with lab(monkeypatch) as (demo, _, calls):
            token = await held(demo)
            demo.db.execute("""UPDATE app.requests SET terms='{"cost":70,"service":"rail"}'::jsonb""")
            both(demo, token, 7000)
            await wait(demo, DISPATCH, [("superseded",)])
            assert demo.rows(ROOM) == [(100,)]
            assert demo.rows("SELECT value->'request'->'terms'->>'cost' FROM final_outputs") == [("40",)]
            assert "sent" not in calls

    asyncio.run(run())


def test_review_and_terminal_views_drive_workflows():
    async def run():
        app, setup, _ = build()
        authorize = app.functions["authorize"]

        @app.workflow(over=authorize.pending)
        async def inbox(ctx: Ctx, review: Pending[Submission]) -> str:
            return review.key + "/" + review.request.load

        @app.workflow(over=app.views["app.loads"], reads=[authorize])
        async def status(ctx: Ctx, load: Load) -> str:
            receipt = ctx.rows(authorize).get("Q")
            return receipt.status if receipt else "waiting"

        async with sandbox(app, setup, workers=3) as demo, asyncio.timeout(32):
            inbox_rows = "SELECT row_key, value FROM workflow_outputs WHERE workflow='inbox'"
            status_rows = "SELECT value FROM workflow_outputs WHERE workflow='status'"
            await wait(demo, COST, [(40,)])
            await wait(demo, status_rows, [("waiting",)])
            token = await held(demo)
            await wait(demo, inbox_rows, [(token, "Q/A")])
            assert demo.rows(status_rows) == [("waiting",)]
            demo.db.execute("INSERT INTO app.votes VALUES (%s,'approved')", (token,))
            await wait(demo, inbox_rows, [])
            await wait(demo, status_rows, [("accepted",)])
            await wait(demo, DISPATCH, [("rail",)])

    asyncio.run(run())


def test_unready_source_cannot_confirm_withdrawal_or_authorize_approval(monkeypatch):
    async def run():
        async with lab(monkeypatch) as (demo, _, calls):
            token = await held(demo)
            with demo.db.transaction():
                demo.db.execute("INSERT INTO app.readiness VALUES (false)")
                demo.db.execute("INSERT INTO app.votes VALUES (%s,'approved')", (token,))
            await wait(demo, COST, [])
            await demo.drain.wait()
            assert demo.rows(RESULT) == []
            assert demo.rows(ROOM) == [(60,)]
            # The producer disappears during the reload. Only completion
            # of that reload can confirm that the withdrawal is real.
            demo.db.execute("DELETE FROM app.loads")
            await demo.drain.wait()
            assert demo.rows(RESULT) == []
            assert demo.rows(ROOM) == [(60,)]
            demo.db.execute("DELETE FROM app.readiness WHERE NOT ready")
            await wait(demo, RESULT, [("superseded",)])
            assert demo.rows(ROOM) == [(100,)]
            assert "sent" not in calls

    asyncio.run(run())


def test_reviewer_cannot_choose_runtime_release(monkeypatch):
    async def run():
        async with lab(monkeypatch) as (demo, _, calls):
            token = await held(demo)
            demo.db.execute("INSERT INTO app.votes VALUES (%s,'superseded')", (token,))
            await demo.drain.wait()
            assert demo.rows(RESULT) == []
            assert demo.rows(ROOM) == [(60,)]
            demo.db.execute("UPDATE app.votes SET outcome='rejected'")
            await wait(demo, RESULT, [("rejected",)])
            assert demo.rows(ROOM) == [(100,)]
            assert "sent" not in calls

    asyncio.run(run())
