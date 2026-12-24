"""Ask for a suggestion. A proposal leaves the action for a human to approve."""

import sys
from pathlib import Path

from mz_sdk_python import Call, Context, ModelRequest, Reply, Worker
from mz_sdk_python.declarations import Action, Agent, Application, Model, Tool, View, Workflow, build
from pydantic import BaseModel


class Case(BaseModel):
    id: str


class Answer(BaseModel):
    message: str


CASES = View("app.cases", Case, "id")
REFUND = Action("refund", Case, str, key="id")
SUGGEST = Tool("suggest", "Suggest a refund.", Case, proposes=REFUND)
MODEL = Model("desk", "scripted-1")
ADVISOR = Agent("advisor", Case, Answer, model=MODEL, instructions="Help the customer.", tools=(SUGGEST,))
ADVISE = Workflow("advise", CASES, str, calls=(ADVISOR,))
APPLICATION = Application("advice-1", (ADVISE,))


def script(request: ModelRequest) -> Reply:
    if not request.history:
        return Reply(calls=[Call(id="first", tool="suggest", arguments={"id": "A"})])
    return Reply(output={"message": "check"})


def advice() -> Worker:
    worker = Worker()
    worker.model(MODEL, script)
    worker.agent(ADVISOR, tools={SUGGEST: lambda ctx, case, args: case})

    @worker.workflow
    def advise(ctx: Context, row: Case) -> str:
        answer = ctx.run(ADVISOR, row, "Where is my order?")
        if answer.output is None:
            return "unanswered"
        return answer.output.message

    return worker


if __name__ == "__main__":
    path = Path(sys.argv[1])
    if len(sys.argv) == 2:
        path.write_bytes(build(APPLICATION).data)
    else:
        advice().serve(path.read_bytes(), sys.argv[2])
