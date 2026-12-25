"""Run an agent over a view on the async Python SDK and a second SDK, sharing its jobs.

This application and the `dispatch` example of the second SDK are written separately. The check compares
their artifacts and runs both workers against a real runtime. The relay switches languages after every
assignment, and a second run starts with the other language. It needs the setup of `mixed`. MZ_SECOND_SDK
chooses the second SDK as in `paired`.

    uv run --locked python -m tests.conformance.embedded.agent_workflow

With a path it writes the artifact. With an address as well it serves the application.
"""

import asyncio
import json
import sys
from pathlib import Path

from pydantic import BaseModel

from mz_workflows import App, Ctx, Measured
from mz_workflows.agents import Reply, Request, Turn
from mz_workflows.agents.testing import Scripted, answer, call
from mz_workflows.sdk.worker import serve
from tests.conformance.embedded.check import scratch
from tests.conformance.embedded.live_plans import live
from tests.conformance.embedded.live_providers import State, reach
from tests.conformance.embedded.paired import HOSTS


class Load(BaseModel):
    id: str
    account: str
    notes: str


class Slot(BaseModel):
    load: str
    dock: str


class Answer(BaseModel):
    message: str


def script(request: Request) -> Measured[Reply]:
    if not request.history:
        return Measured(call("hold_dock"), 30)
    return Measured(answer(message=str(request.history[-1].results[0].content)), 50)


app = App("dispatch-1")
loads = app.view("app.loads", "id", Load)
docks = app.pool("docks", limit=2)
tokens = app.pool("tokens", limit=100_000)


def turn_rules(turn: Turn):
    yield tokens.take(turn.account, turn.bound, estimate=True)


model = app.model("model", Scripted(script), rules=turn_rules)


@app.allocation(key=("load", "dock"))
def reserve(slot: Slot):
    yield docks.take(slot.dock, 1)


@app.tool(maintain=[reserve])
async def hold_dock(ctx: Ctx, case: Load, text: str = "north") -> str:
    """Hold the dock with this name."""
    held = await ctx.maintain(reserve, Slot(load=case.id, dock=text))
    return f"{held.load} holds {held.dock}"


dispatcher = app.agent(
    "dispatcher",
    over=loads,
    prompt=lambda load: f"Find a dock. {load.notes}",
    account=lambda load: load.account,
    model=model,
    output=Answer,
    instructions="Hold one dock and report it.",
    tools=[hold_dock],
    maintain=[reserve],
)


COMMAND = (sys.executable, "-m", "tests.conformance.embedded.agent_workflow")

OUTPUTS = "SELECT workflow, row_key, value FROM mw.workflow_outputs"
STOCK = "SELECT pool_key, pool_limit, used, held FROM mw.pool_balances WHERE pool = 'docks' AND used > 0"
TOKENS = "SELECT pool_key, used, held FROM mw.pool_balances WHERE pool = 'tokens'"
HISTORY = "SELECT action, kind, target, previous, status FROM mw.operation_history ORDER BY epoch"

SLOT = '{"dock":"north","load":"A"}'
RUN = {"detail": "", "output": {"message": "A holds north"}, "proposals": [], "stopped": None}
HELD = ("reserve", "maintain", SLOT, None, "result")
RELEASED = ("reserve", "maintain", None, SLOT, "result")

# The reported usage of both turns replaces their estimates. It stays spent when the load goes away.
SPENT = [("acme", 80, 0)]
CREATED: State = {
    OUTPUTS: [("dispatcher", "A", RUN)],
    STOCK: [("north", 2, 1, 0)],
    TOKENS: SPENT,
    HISTORY: [HELD],
}
DELETED: State = {OUTPUTS: [], STOCK: [], TOKENS: SPENT, HISTORY: [HELD, RELEASED]}


async def check(*, python_first: bool) -> set[tuple[str, str | None]]:
    """Return which kinds of job each worker had."""
    with scratch() as (db, url):
        db.execute("CREATE TABLE app.loads (id text, account text, notes text)")
        db.execute("INSERT INTO app.loads VALUES ('A', 'acme', 'Two pallets.')")
        async with live(COMMAND, "Dispatch", url, python_first=python_first) as (runtime, jobs):
            await reach(db, runtime, "answer and held dock", CREATED)
            db.execute("DELETE FROM app.loads WHERE id = 'A'")
            await reach(db, runtime, "released dock", DELETED)

    trace = [(job.host, job.work, job.outcome) for job in jobs]
    print(f"Dispatch assignments {trace}", flush=True)
    # Equal requests share an answer. A third turn would mean that the workers write a request differently.
    observed = [job.request.observe.query for job in jobs if job.request.HasField("observe")]
    assert [query.name for query in observed] == ["model", "model"], trace
    first, second = [json.loads(query.args)[0] for query in observed]
    for request in (first, second):
        asked = (request["agent"], request["account"], request["prompt"])
        assert asked == ("dispatcher", "acme", "Find a dock. Two pallets."), request
    assert first["history"] == [], first
    (exchange,) = second["history"]
    assert exchange["reply"]["calls"][0]["arguments"] == {}
    assert [(result["content"], result["error"]) for result in exchange["results"]] == [("A holds north", False)]
    # The engine carries out the allocation.
    assert not any(job.request.HasField("act") for job in jobs), trace
    return {(job.host, job.request.WhichOneof("message")) for job in jobs}


async def main() -> None:
    kinds = await check(python_first=True) | await check(python_first=False)
    assert kinds == {(host, kind) for host in HOSTS for kind in ("invoke", "observe")}, kinds
    print("Agent workflow with the model and the workflow on both workers passed")


if __name__ == "__main__":
    match sys.argv[1:]:
        case []:
            asyncio.run(main())
        case [path]:
            Path(path).write_bytes(app.build_artifact())
        case [path, address]:
            if app.build_artifact() != Path(path).read_bytes():
                sys.exit("the artifact is not the one that this application builds")
            asyncio.run(serve(app, address))
        case _:
            sys.exit("usage: agent_workflow [<artifact-path> [<websocket-address>]]")
