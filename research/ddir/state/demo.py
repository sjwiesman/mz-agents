"""Interpret a supplier bulletin once and check its implications on later shipments."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from examples.agents import provider
from mz_workflows import App
from mz_workflows.agents import Agent, Reply, Request, run_agent
from mz_workflows.ddir.server import server
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.runtime.evidence import Ledger
from mz_workflows.sdk.worker import evaluate

from ..ideas.lab import Cut
from .cases import quality

BULLETIN = """Line 7 packaging has a weak seal. A weak seal puts the shipment at risk of moisture damage."""
CODES = {"line_7": 1, "weak_seal": 2, "moisture_damage": 3, "line_8": 4}


class Bulletin(BaseModel):
    text: str


class Rule(BaseModel):
    model_config = ConfigDict(extra="forbid")
    premise: Literal["line_7", "line_8", "weak_seal"]
    consequence: Literal["weak_seal", "moisture_damage"]


class Findings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    rules: list[Rule] = Field(max_length=6)


async def extract(text: str, complete: Callable[[Request], Awaitable[Reply]]) -> set[tuple[int, int]]:
    """Run one worker locally. Only verified, typed output becomes rule data."""
    app = App("quality-study")
    bulletins = app.view("bulletins", "id", Bulletin)

    @app.observable()
    async def model(request: Request) -> Reply:
        return await complete(request)

    reader = Agent(
        "supplier",
        model,
        Bulletin,
        Findings,
        "Identify which production lines have which defects and what damage those defects can cause. "
        "Include only direct links supported by the notice.",
    )

    @app.workflow(over=bulletins, loops=[reader])
    async def read(ctx, row: Bulletin) -> Findings:
        return (await run_agent(ctx, reader, row.text, bindings=row)).output

    job = pb.Invoke(fn=read.name, owner="read:1", args=Bulletin(text=text).model_dump_json())
    ledger = Ledger(app, job)

    async def exchange(req):
        if isinstance(req, pb.Lookup):
            return pb.Frame(found=ledger.found(req, None, cold=True))
        question = ledger.question(req.fn, req.observations[0])
        reply = await model.body(*model.args.validate_json(question.args))
        value = ledger.observed(req.fn, question, ("+" + reply.model_dump_json(),))
        return pb.Frame(values=pb.Values(observations=[value]))

    proof = ledger.verify(await evaluate(app, job, exchange))
    result = Findings.model_validate_json(proof[-1].result or "")
    return {(CODES[r.premise], CODES[r.consequence]) for r in result.rules}


async def review(cut: Cut, complete: Callable[[Request], Awaitable[Reply]]) -> set[tuple[int, int]] | None:
    """One notice covers line 7 and one test. Ask for clarification at most once."""
    rules = await extract(BULLETIN, complete)
    await cut(*((2, a, b) for a, b in rules), (3, 3, 1), (7, 1, 55))
    print("First rule set", sorted(rules))
    if await cut.rows("gaps"):
        names = {v: k for k, v in CODES.items()}
        prior = sorted((names[a], names[b]) for a, b in rules)
        prompt = (
            f"{BULLETIN}\nEarlier assessment {prior} leaves no path from Line 7 to moisture damage. "
            "Reassess all the links supported by the notice. A gap may remain if evidence is missing."
        )
        print(prompt)
        revised = await extract(prompt, complete)
        await cut(*((2, a, b, -1) for a, b in rules - revised), *((2, a, b) for a, b in revised - rules))
        print("Revised rule set", sorted(revised))
        if await cut.rows("gaps"):
            return None
        rules = revised
    return rules


async def demo():
    print(BULLETIN)
    print("Trait IDs", CODES)
    p = quality()
    async with asyncio.timeout(90), server(p.compile(), len(p.ports) + 1, 1) as db:
        cut = Cut(db)
        rules = await review(cut, provider.complete)
        if rules is None:
            print("Unresolved notice. Refer to quality engineering before scoring.")
            return
        print("Implications for shadow evaluation", sorted(rules))
        await cut((1, 101, 1), (1, 102, 4), (4, 101, 50), (4, 102, 50))
        print("Forecasts at dispatch", sorted(await cut.rows("forecast")))
        await cut(*((2, a, b, -1) for a, b in rules))
        print("Live risks after bulletin withdrawal", sorted(await cut.rows("live")))
        await cut((5, 101, 1), (5, 102, 2), (6, 102, 3))
        print("Inspections found damage only on 102.")
        for output in ["forecast", "misses", "false_alarms"]:
            print(output, sorted(await cut.rows(output)))


if __name__ == "__main__":
    asyncio.run(demo())
