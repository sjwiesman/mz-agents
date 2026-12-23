"""Exercise the boundary between model-suggested references and ledger authority."""

import asyncio

from examples.agents.cash_application import demo
from examples.sandbox import sandbox
from mz_workflows.agents import Request
from mz_workflows.agents.testing import Scripted, answer


def answering(script):
    async def turn(self, request: Request):
        return script(request)

    return turn


def test_invalid_allocations_stay_in_review(mz, monkeypatch):
    def reader(request: Request):
        if request.prompt == "no reference":
            return answer(documents=["INV-481"], ambiguous=False)
        if request.prompt == "INV-481 duplicate":
            return answer(documents=["INV-481", "INV-481"], ambiguous=False)
        return answer(documents=["INV-481"], ambiguous="partial" in request.prompt)

    monkeypatch.setattr(Scripted, "turn", answering(reader))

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
