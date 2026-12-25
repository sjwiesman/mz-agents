"""The reminders, returns, advice and holds applications on the async Python SDK.

`paired` and `live_plans` run them against the examples of the second SDK with the same names. Those are
written separately and have to build the same artifacts.

    uv run --locked python -m tests.conformance.embedded.examples <name> <artifact-path> [<websocket-address>]

With a path it writes the artifact. With an address as well it serves the application.
"""

import asyncio
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, WithJsonSchema

from mz_workflows import (
    ActionCtx,
    App,
    Continue,
    Ctx,
    EffectFailed,
    Iteration,
    Proposal,
    ReadCtx,
    Saga,
    Stop,
)
from mz_workflows.agents import Adapter, Call, Reply, Request
from mz_workflows.sdk.worker import serve


class Row(BaseModel):
    """A row of any view here, and the target of any action."""

    id: str


def reminders() -> App:
    """A durable reminder, and a decision that reserves a truck."""
    app = App("reminders-1")
    requests = app.view("app.requests", "id", Row)
    trucks = app.pool("trucks", limit=5)

    @app.workflow(over=requests)
    async def remind(ctx: Ctx, row: Row) -> int:
        await ctx.sleep_until(datetime.fromtimestamp(2, UTC))
        return ctx.read_at

    def one_truck(row: Row):
        yield trucks.take("all", 1)

    @app.decision(over=requests, rules=one_truck)
    def approve(ctx: ReadCtx, row: Row) -> Proposal[str]:
        return Proposal("yes", otherwise="no")

    return app


def returns() -> App:
    """Count items in a loop. Reverse the pick if the carrier refuses the shipment."""
    app = App("returns-1")
    orders = app.view("app.orders", "id", Row)

    @app.loop()
    async def items(ctx: Ctx, position: int, state: int, limit: int) -> Iteration[int]:
        return Stop(state + 1) if position + 1 == limit else Continue(state + 1)

    @app.workflow(over=orders, uses=[items])
    async def count(ctx: Ctx, row: Row) -> int:
        return await ctx.loop(items, init=0, inputs=3)

    @app.action(key="id")
    async def pick(order: Row) -> str:
        return order.id

    @pick.compensate
    async def put_back(receipt: str) -> None:
        pass

    @app.action(key="id")
    async def send(order: Row) -> str:
        raise EffectFailed("closed")

    @send.compensate
    async def recall(receipt: str) -> None:
        pass

    @app.saga(over=orders, actions=[pick, send])
    async def pack(saga: Saga, order: Row) -> str:
        await saga.commit(pick, order)
        return await saga.commit(send, order)

    return app


# The second SDKs derive no titles for what a model writes, and Pydantic does. A field whose type is an
# alias gets none. Its schema is then a reference, which the annotation replaces with the text itself.
type Alias = str
Text = Annotated[Alias, WithJsonSchema({"type": "string"})]


def untitled(schema: dict[str, Any]) -> None:
    schema.pop("title")


class Answer(BaseModel):
    model_config = ConfigDict(extra="forbid", json_schema_extra=untitled)

    message: Text


class Desk(Adapter):
    """A model that plays two fixed turns."""

    @property
    def version(self) -> str:
        return "scripted-1"

    async def turn(self, request: Request) -> Reply:
        if not request.history:
            return Reply(calls=[Call(id="first", tool="suggest", arguments={"id": "A"})])
        return Reply(output={"message": "check"})


def advice() -> App:
    """Ask for a suggestion. A proposal leaves the action for a human to approve."""
    app = App("advice-1")
    cases = app.view("app.cases", "id", Row)
    desk = app.model("desk", Desk())

    @app.action(key="id")
    async def refund(target: Row) -> str:
        raise AssertionError("a proposal must never issue a refund")

    @app.tool(proposes=refund)
    def suggest(case: Row, id: Text) -> Row:
        """Suggest a refund."""
        return case

    advisor = app.agent(
        "advisor", case=Row, model=desk, output=Answer, instructions="Help the customer.", tools=[suggest]
    )

    @app.workflow(over=cases, uses=[advisor])
    async def advise(ctx: Ctx, row: Row) -> str:
        run = await ctx.call(advisor, row, "Where is my order?")
        return "unanswered" if run.stopped else run.output.message

    return app


def holds() -> App:
    """Hold a seat for each request, and release it once the request is gone."""
    app = App("holds-1")
    requests = app.view("app.requests", "id", Row)

    @app.action(key="id", timeout=timedelta(seconds=10))
    async def reserve(request: Row) -> str:
        return f"seat-{request.id}"

    @reserve.undo
    async def release(ctx: ActionCtx, receipt: str) -> None:
        if receipt != f"seat-{ctx.key}":
            raise ValueError("the receipt is for another seat")

    @app.workflow(over=requests, maintain=[reserve])
    async def hold(ctx: Ctx, request: Row) -> str:
        try:
            return await ctx.maintain(reserve, request)
        except EffectFailed:
            return "refused"

    return app


EXAMPLES = {"reminders": reminders, "returns": returns, "advice": advice, "holds": holds}


def export_or_serve(app: App, args: list[str]) -> None:
    match args:
        case [path]:
            Path(path).write_bytes(app.build_artifact())
        case [path, address]:
            if app.build_artifact() != Path(path).read_bytes():
                sys.exit("the artifact is not the one that this application builds")
            asyncio.run(serve(app, address))
        case _:
            sys.exit("expected <artifact-path> [<websocket-address>]")


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in EXAMPLES:
        sys.exit(f"usage: examples {{{','.join(EXAMPLES)}}} <artifact-path> [<websocket-address>]")
    export_or_serve(EXAMPLES[sys.argv[1]](), sys.argv[2:])
