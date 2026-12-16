"""Collect catalog suggestions through the real worker, using scripted model replies."""

from pydantic import BaseModel

from mz_workflows import App
from mz_workflows.agents import Agent, Call, Final, Reply, Request, Tool, run_agent
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.runtime.evidence import Ledger
from mz_workflows.sdk.worker import evaluate


class Bulletin(BaseModel):
    text: str


class Suggestion(BaseModel):
    supplier: int


class Assessment(BaseModel):
    uncertain: bool


async def suggestions(text: str, offers: list[int], catalog: set[int]) -> list[int]:
    app = App("procurement")
    source = app.view("bulletins", "id", Bulletin)
    staged = []

    @app.observable()
    async def model(req: Request) -> Reply:
        if req.turn <= len(offers):
            return Reply(answer=Call(tool="suggest", arguments={"supplier": offers[req.turn - 1]}))
        return Reply(answer=Final(output={"uncertain": False}))

    reader = Agent(
        "substitution",
        model,
        Bulletin,
        Assessment,
        "Identify compatible substitutes in the bulletin. Flag unclear evidence.",
        tools=(Tool("suggest", Suggestion),),
    )

    @app.workflow(over=source, loops=[reader])
    async def review(ctx, row: Bulletin) -> Assessment:
        result = await run_agent(ctx, reader, row.text, bindings=row)
        staged[:] = [Suggestion.model_validate(p.arguments).supplier for p in result.proposals]
        return result.output

    job = pb.Invoke(fn=review.name, owner="review:1", args=Bulletin(text=text).model_dump_json())
    ledger = Ledger(app, job)

    async def exchange(req):
        if isinstance(req, pb.Lookup):
            return pb.Frame(found=ledger.found(req, None, cold=True))
        q = ledger.question(req.fn, req.observations[0])
        answer = await model.body(*model.args.validate_json(q.args))
        value = ledger.observed(req.fn, q, ("+" + answer.model_dump_json(),))
        return pb.Frame(values=pb.Values(observations=[value]))

    verified = ledger.verify(await evaluate(app, job, exchange))
    if any(p.declarations for p in verified) or len(set(staged)) != len(staged) or not set(staged) <= catalog:
        raise ValueError("invalid options")
    return staged
