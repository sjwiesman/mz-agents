"""Check the refund path when no warehouse meets the customer's deadline."""

import asyncio

from examples.agents import provider
from examples.agents.support import demo
from examples.sandbox import sandbox
from tests.examples import answers


def test_tight_deadline_offers_refund(mz, monkeypatch):
    monkeypatch.setattr(provider, "complete", answers.support)

    async def run():
        async with sandbox(demo.app, demo.setup) as sim:
            sim.db.execute("INSERT INTO app.chats VALUES ('CH2', 'O-5521')")
            sim.db.execute("INSERT INTO app.chat_messages VALUES ('CH2', 1, 'Cracked screen. I need it tomorrow.')")
            offer = (await sim.outputs())["assist:CH2"]
            assert offer["state"] == "offered" and offer["terms"]["kind"] == "refund"
            assert not sim.rows("SELECT * FROM confirmed WHERE target IS NOT NULL")

            sim.db.execute("INSERT INTO app.offer_clicks VALUES ('CH2', 1, %s)", (offer["fingerprint"],))
            assert (await sim.outputs())["assist:CH2"]["state"] == "confirmed"
            assert sim.rows("SELECT action, kind FROM confirmed WHERE target IS NOT NULL") == [("refund", "commit")]

    asyncio.run(run())
