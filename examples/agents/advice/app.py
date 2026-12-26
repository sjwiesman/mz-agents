"""Ask an agent for a suggestion. A proposal leaves the action for a human to approve."""

from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, WithJsonSchema

from mz_workflows import App, Ctx
from mz_workflows.agents import Adapter, Call, Reply, Request

# The Java and TypeScript SDKs give the schemas that a model sees no titles, and Pydantic does. A field whose
# type is an alias gets none. Its schema is then a reference, which the annotation replaces with the text
# itself. An application in one language can use str and a plain BaseModel here.
type Alias = str
Text = Annotated[Alias, WithJsonSchema({"type": "string"})]


def untitled(schema: dict[str, Any]) -> None:
    schema.pop("title")


class Case(BaseModel):
    id: str


class Answer(BaseModel):
    model_config = ConfigDict(extra="forbid", json_schema_extra=untitled)

    message: Text


class Desk(Adapter):
    """A model that plays two fixed turns, so the example needs no provider."""

    @property
    def version(self) -> str:
        return "scripted-1"

    async def turn(self, request: Request) -> Reply:
        if not request.history:
            return Reply(calls=[Call(id="first", tool="suggest", arguments={"id": "A"})])
        return Reply(output={"message": "check"})


app = App("advice-1")
cases = app.view("app.cases", "id", Case)
desk = app.model("desk", Desk())


@app.action(key="id")
async def refund(case: Case) -> str:
    raise AssertionError("a proposal must never issue a refund")


@app.tool(proposes=refund)
def suggest(case: Case, id: Text) -> Case:
    """Suggest a refund."""
    # The refund is for the case at hand, whatever ID the model writes.
    return case


advisor = app.agent("advisor", case=Case, model=desk, output=Answer, instructions="Help the customer.", tools=[suggest])


@app.workflow(over=cases, uses=[advisor])
async def advise(ctx: Ctx, case: Case) -> str:
    run = await ctx.call(advisor, case, "Where is my order?")
    return "unanswered" if run.stopped else run.output.message
