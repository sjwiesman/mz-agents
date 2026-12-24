"""A durable reminder and a decision that reserves a truck."""

import sys
from datetime import UTC, datetime
from pathlib import Path

from mz_sdk_python import Context, Proposal, ReadContext, Worker
from mz_sdk_python.declarations import Application, Decision, Pool, View, Workflow, build
from pydantic import BaseModel


class Request(BaseModel, frozen=True):
    id: str


REQUESTS = View("app.requests", Request, "id")
TRUCKS = Pool("trucks", 5)
REMIND = Workflow("remind", REQUESTS, int)
APPROVE = Decision("approve", REQUESTS, str, limited_by=(TRUCKS,))
APPLICATION = Application("reminders-1", (REMIND, APPROVE))


def reminders() -> Worker:
    worker = Worker()

    @worker.workflow
    def remind(ctx: Context, row: Request) -> int:
        ctx.sleep_until(datetime.fromtimestamp(2, UTC))
        return int(ctx.read_at().timestamp() * 1000)

    @worker.decision(APPROVE, rules=lambda row: [TRUCKS.take("all", 1)])
    def approve(ctx: ReadContext, row: Request) -> Proposal[str]:
        return Proposal("yes", otherwise="no")

    return worker


if __name__ == "__main__":
    path = Path(sys.argv[1])
    if len(sys.argv) == 2:
        path.write_bytes(build(APPLICATION).data)
    else:
        reminders().serve(path.read_bytes(), sys.argv[2])
