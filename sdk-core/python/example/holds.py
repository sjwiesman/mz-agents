"""Hold a seat for each request, and release it once the request is gone.

launch.sh holds <artifact-path>                       writes the artifact
launch.sh holds <artifact-path> <websocket-address>   serves it
"""

import sys
from datetime import timedelta
from pathlib import Path

from mz_sdk_python import ActionContext, Context, EffectRefused, Worker
from mz_sdk_python.declarations import Action, Application, View, Workflow, build
from pydantic import BaseModel


class Request(BaseModel, frozen=True):
    id: str


REQUESTS = View("app.requests", Request, "id")
RESERVE = Action("reserve", Request, str, key="id", timeout=timedelta(seconds=10), undo=True)
HOLD = Workflow("hold", REQUESTS, str, maintains=(RESERVE,))

APPLICATION = Application("holds-1", (HOLD,))


def holds() -> Worker:
    worker = Worker()

    @worker.workflow
    def hold(ctx: Context, request: Request) -> str:
        try:
            return ctx.maintain(RESERVE, request).await_result()
        except EffectRefused:
            return "refused"

    def reserve(operation: ActionContext, request: Request) -> str:
        return f"seat-{request.id}"

    def release(operation: ActionContext, receipt: str) -> None:
        if receipt != f"seat-{operation.key}":
            raise ValueError("the receipt is for another seat")

    worker.action(RESERVE, apply=reserve, undo=release)
    return worker


if __name__ == "__main__":
    path = Path(sys.argv[1])
    if len(sys.argv) == 2:
        path.write_bytes(build(APPLICATION).data)
    else:
        holds().serve(path.read_bytes(), sys.argv[2])
