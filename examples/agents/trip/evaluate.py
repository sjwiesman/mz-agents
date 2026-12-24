"""Compare the agent with the rules on every trip. This makes billable requests.

    EXAMPLE_MODEL=openai:gpt-5.4 uv run --extra openai --env-file .env python -m examples.agents.trip.evaluate

Pass trip ids to run some of them. A model also plays the travellers, so results vary a little.
"""

import asyncio
import os
import sys

from examples.agents.trip.app import app
from examples.agents.trip.cases import HELD_OUT, TRIPS
from examples.agents.trip.demo import finished, held, phone, setup, strand
from examples.agents.trip.rules import arrange
from examples.agents.trip.world import Score, score
from examples.sandbox import sandbox


def line(name: str, results: list[Score]) -> str:
    good, best, wrong = sum(r.good for r in results), sum(r.best for r in results), sum(len(r.wrong) for r in results)
    whole = sum(r.good == r.best and not r.wrong for r in results)
    return (
        f"{name}: {good} of {best} travellers, {wrong} on a flight that does not work, {whole} of {len(results)} trips"
    )


async def main():
    if os.getenv("EXAMPLE_MODEL", "scripted") == "scripted":
        raise SystemExit("The script knows only trip T1. Set EXAMPLE_MODEL.")
    trips = [TRIPS[name] for name in sys.argv[1:]] or HELD_OUT
    agent, rules = [], [score(trip, arrange(trip)) for trip in trips]
    async with sandbox(app, setup, workers=6) as demo:
        calls = asyncio.create_task(phone(demo))
        for trip in trips:
            strand(demo, trip)
        try:
            async with asyncio.timeout(540):
                await finished(demo, *(trip.id for trip in trips))
        except TimeoutError:
            print("Some trips did not finish.")
        calls.cancel()
        runs = dict(demo.rows("SELECT row_key, last_value FROM decision_status WHERE valid"))
        for trip, by_rules in zip(trips, rules, strict=True):
            seats = held(demo, trip.id)
            agent.append(score(trip, seats))
            print(f"\n{trip.id} agent {agent[-1]}\n   {seats}\n   {runs.get(trip.id)}\n   rules {by_rules}")
        [(turns,)] = demo.rows("SELECT count(*) FROM answer_heads")
    print(f"\n{line('Agent', agent)}, {turns} model turns\n{line('Rules', rules)}")


if __name__ == "__main__":
    asyncio.run(main())
