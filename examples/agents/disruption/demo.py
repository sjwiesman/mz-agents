"""One disruption from the first email to the last assignment.

It plays a script unless EXAMPLE_MODEL names a model. A real model then plays both sides. The checks
hold for either: whatever the agent decides, it cannot promise units that nobody confirmed.
"""

import asyncio
import json
import os

from examples.agents import provider
from examples.agents.disruption.app import app
from examples.agents.disruption.cases import CASES, Case
from examples.agents.disruption.script import reply
from examples.agents.disruption.world import SENT, Arranged, score, supplier
from examples.sandbox import Demo, sandbox


def setup(db):
    db.execute("CREATE TABLE app.disruptions (id text, part text, today text, message text)")
    db.execute("CREATE INDEX ON app.disruptions (id)")
    db.execute("CREATE TABLE app.affected_orders (id text, orders jsonb)")
    db.execute("CREATE INDEX ON app.affected_orders (id)")
    db.execute("CREATE TABLE app.engineering_notes (part text, text text)")
    db.execute("CREATE INDEX ON app.engineering_notes (part)")
    db.execute("CREATE TABLE app.broker_offers (id text, units bigint, cents bigint, budget bigint, arrives text)")
    db.execute("CREATE INDEX ON app.broker_offers (id)")
    db.execute("CREATE TABLE app.mail (id text, message text, question text, text text)")
    db.execute("CREATE INDEX ON app.mail (id)")


def disrupt(demo: Demo, case: Case):
    orders = [{k: getattr(o, k) for k in ("id", "customer", "units", "due", "contract")} for o in case.orders]
    demo.db.execute("INSERT INTO app.affected_orders VALUES (%s, %s::jsonb)", (case.id, json.dumps(orders)))
    demo.db.execute("INSERT INTO app.engineering_notes VALUES (%s, %s)", (case.part, case.notes))
    offer = (case.id, case.broker_units, case.broker_cents, case.budget_cents, case.broker_arrives)
    demo.db.execute("INSERT INTO app.broker_offers VALUES (%s, %s, %s, %s, %s)", offer)
    demo.db.execute(
        "INSERT INTO app.disruptions VALUES (%s, %s, %s, %s)", (case.id, case.part, case.today, case.message)
    )


async def post(demo: Demo):
    """Deliver each email to the supplier and its answer to the agent."""
    scripted = os.getenv("EXAMPLE_MODEL", "scripted") == "scripted"
    adapter = None if scripted else provider.adapter(reply)
    threads: dict[str, list[str]] = {}

    async def deliver(case_id: str, reply_to: str, text: str):
        thread = threads.setdefault(case_id, [f"You wrote:\n{CASES[case_id].message}"])
        thread.append(f"They answered:\n{text}")
        answer = await supplier(CASES[case_id], thread, adapter)
        thread.append(f"You wrote:\n{answer}")
        print(f"  From the supplier of {case_id}: {answer}")
        row = (f"{case_id}/{reply_to}", f"M{len(thread) // 2}", text, answer)
        demo.db.execute("INSERT INTO app.mail VALUES (%s, %s, %s, %s)", row)

    async with asyncio.TaskGroup() as group:
        while True:
            group.create_task(deliver(*await SENT.get()))


def arranged(demo: Demo, case_id: str) -> Arranged:
    """What stands in the ledger. The agent's own report does not count."""
    result = Arranged()
    for action, target in demo.rows("SELECT action, target::jsonb FROM confirmed WHERE target IS NOT NULL"):
        if target.get("case") != case_id:
            continue
        if action == "assign":
            result.filled[target["order"]] = target["source"]
        # An order at the broker is bought by assigning it.
        if action == "purchase" or (action == "assign" and target["source"] == "broker"):
            result.bought[target["source"]] = result.bought.get(target["source"], 0) + target["units"]
    return result


async def finished(demo: Demo, *cases: str) -> dict:
    """Wait until each run ended after the last answer it asked for. What the model says about that does not count."""
    waiting = """
        SELECT s.target::jsonb ->> 'case' FROM operation_history s
        WHERE s.action = 'send'
        AND (s.target::jsonb ->> 'case') || '/' || (s.target::jsonb ->> 'reply_to') NOT IN (SELECT id FROM app.mail)
    """
    while True:
        await demo.drain.wait()
        if not demo.rows(waiting):
            # An answer that arrived in between can still wake a run.
            await demo.drain.wait()
            runs = dict(demo.rows("SELECT row_key, last_value FROM decision_status WHERE valid"))
            if set(cases) <= set(runs) and not demo.rows(waiting):
                return runs
        await asyncio.sleep(0.5)


async def main():
    case = CASES["D1"]
    async with sandbox(app, setup, workers=2) as demo:
        office = asyncio.create_task(post(demo))
        disrupt(demo, case)
        async with asyncio.timeout(300):
            runs = await finished(demo, case.id)
        office.cancel()
        result = arranged(demo, case.id)
        print(json.dumps(runs[case.id]["output"]))
        print(result)
        print(score(case, result))
        if os.getenv("EXAMPLE_MODEL", "scripted") == "scripted":
            assert score(case, result).good == 1130 and not score(case, result).wrong
            assert demo.rows("SELECT count(*) FROM operation_history WHERE action = 'send'") == [(1,)]
            assert demo.rows("SELECT count(*) FROM operation_history WHERE subkey = 'D1/O4/broker'") == [(1,)]
            print("The agent waited for the answer, kept what it held at the broker and sent one email.")

        demo.db.execute("DELETE FROM app.disruptions")
        await demo.outputs()
        left = arranged(demo, case.id)
        assert not left.filled and "broker" not in left.bought
        print("The case was closed. The assignments are gone, and purchases stand.")


if __name__ == "__main__":
    asyncio.run(main())
