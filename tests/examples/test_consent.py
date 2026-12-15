"""Check that contact policy gates model calls as well as actions."""

import asyncio

from examples.agents import provider
from examples.agents.consent import demo
from examples.sandbox import sandbox
from tests.examples import answers


def test_unknown_preference_denies_contact(mz, monkeypatch):
    monkeypatch.setattr(provider, "complete", answers.consent)

    async def run():
        async with sandbox(demo.app, demo.setup) as sim:
            await sim.outputs()
            before = sim.rows("SELECT count(*) FROM answer_heads")
            sim.db.execute("""
                INSERT INTO app.accounts VALUES
                    ('C3', 'business', 10, 40, 5, 'Admin asked how to connect SSO.')
            """)
            sim.db.execute("INSERT INTO app.cancellation_requests VALUES ('C3', 'Too expensive for us.')")
            outputs = await sim.outputs()
            assert outputs["renew:C3"]["state"] == "suppressed"
            assert outputs["retain:C3"]["state"] == "suppressed"
            assert sim.rows("SELECT count(*) FROM answer_heads") == before
            assert not sim.rows("SELECT * FROM confirmed WHERE target::jsonb->>'customer' = 'C3'")

    asyncio.run(run())
