"""Compare the agent with the rules on every case. This makes billable requests.

    EXAMPLE_MODEL=openai:gpt-5.4-mini uv run --extra openai --env-file .env \\
        python -m examples.agents.disruption.evaluate

Pass case ids to run some of them. A model also plays the suppliers, so results vary a little.
"""

import asyncio
import os
import sys

from examples.agents.disruption.app import app
from examples.agents.disruption.cases import CASES, HELD_OUT
from examples.agents.disruption.demo import arranged, disrupt, finished, post, setup
from examples.agents.disruption.rules import arrange
from examples.agents.disruption.world import Score, score
from examples.sandbox import sandbox


def line(name: str, results: list[Score]) -> str:
    good, best = sum(r.good for r in results), sum(r.best for r in results)
    wrong, unused = sum(len(r.wrong) for r in results), sum(r.unused for r in results)
    return f"{name}: {good} of {best} units ({good / best:.0%}), {wrong} wrong orders, {unused} units unused"


async def main():
    if os.getenv("EXAMPLE_MODEL", "scripted") == "scripted":
        raise SystemExit("The script knows only case D1. Set EXAMPLE_MODEL.")
    cases = [CASES[name] for name in sys.argv[1:]] or HELD_OUT
    agent, rules = [], [score(case, arrange(case)) for case in cases]
    async with sandbox(app, setup, workers=8) as demo:
        office = asyncio.create_task(post(demo))
        for case in cases:
            disrupt(demo, case)
        try:
            async with asyncio.timeout(540):
                await finished(demo, *(case.id for case in cases))
        except TimeoutError:
            print("Some cases did not finish.")
        office.cancel()
        runs = dict(demo.rows("SELECT row_key, last_value FROM decision_status WHERE valid"))
        for case, by_rules in zip(cases, rules, strict=True):
            result = arranged(demo, case.id)
            agent.append(score(case, result))
            print(f"\n{case.id} agent {agent[-1]}\n   {result}\n   {runs.get(case.id)}\n   rules {by_rules}")
        [(turns,)] = demo.rows("SELECT count(*) FROM answer_heads")
    print(f"\n{line('Agent', agent)}, {turns} model turns\n{line('Rules', rules)}")


if __name__ == "__main__":
    asyncio.run(main())
