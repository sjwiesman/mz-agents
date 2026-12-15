"""Exercise the boundary between model-suggested references and ledger authority."""

import asyncio
import json

from examples.agents import provider
from examples.agents.cash_application import demo
from examples.sandbox import sandbox
from tests.examples.answers import finish


def test_invalid_allocations_stay_in_review(mz, monkeypatch):
    async def reader(request):
        memo = json.loads(request.prompt)["memo"]
        if memo == "no reference":
            return finish(documents=["INV-481"], ambiguous=False)
        if memo == "INV-481 duplicate":
            return finish(documents=["INV-481", "INV-481"], ambiguous=False)
        return finish(documents=["INV-481"], ambiguous="partial" in memo)

    monkeypatch.setattr(provider, "complete", reader)

    async def run():
        async with sandbox(demo.app, demo.setup) as sim:
            sim.db.execute("""
                INSERT INTO app.bank_feed VALUES
                    ('invented', 'AC7', 'USD', 1000000, 'no reference', 'ops'),
                    ('duplicate', 'AC7', 'USD', 2000000, 'INV-481 duplicate', 'ops'),
                    ('ambiguous', 'AC7', 'USD', 1000000, 'INV-481 partial', 'ops'),
                    ('foreign', 'AC8', 'USD', 1000000, 'INV-481', 'ops'),
                    ('currency', 'AC7', 'EUR', 1000000, 'INV-481', 'ops')
            """)
            items = await sim.outputs()
            assert {owner: item["reason"] for owner, item in items.items()} == {
                "reconcile:invented": "manual_match",
                "reconcile:duplicate": "manual_match",
                "reconcile:ambiguous": "manual_match",
                "reconcile:foreign": "account_mismatch",
                "reconcile:currency": "account_mismatch",
            }
            assert all(item["proposal"] is None for item in items.values())
            assert sim.rows("SELECT action, count(*) FROM operation_history GROUP BY action") == [("review", 5)]

    asyncio.run(run())
