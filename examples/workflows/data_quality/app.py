"""Data-quality tickets: one ticket per failing check, kept current until it passes.

    cases: failing_checks (each check is a SQL view over the data; a check fails while it counts rows)
    body:  maintain open_ticket (update= edit_ticket, undo= close_ticket)

Each failing check is a case. The checks are plain SQL in Materialize, so a
check starts failing, changes its count and passes again as the data changes,
with no scheduler.

Why the ticket is maintained. Ask of the effect: if the reason for this goes
away, should it be taken back? The reason for the ticket is the failing
check. When the check passes, the ticket should close; while it fails, the
ticket should say how many rows fail now. So the ticket is a picture of
current data:

- The failing row count changes: the body maintains the same business key (the
  check) with another body, and the engine calls `edit_ticket` in place.
- The check passes: its row leaves the cases view, and the engine calls
  `close_ticket`.
- It fails again: a new case opens a new ticket.
"""

from __future__ import annotations

from datetime import timedelta

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, Workflow, action, view


class Failing(BaseModel):
    owner: str
    description: str
    failing_rows: int


class Ticket(BaseModel):
    check_name: str
    owner: str
    title: str
    body: str


failing_checks = view("dq.failing_checks", key="check_name", row=Failing)
wf = Workflow("dq_tickets", cases=failing_checks, grace=timedelta(0))

# A stand-in issue tracker, so the demo can inspect it. One open ticket per check.
TICKETS: dict[str, dict] = {}  # ticket id -> ticket, with its state
CALLS: list[tuple[str, str]] = []  # (action, ticket id)


def open_for(check_name: str) -> str:
    return next(i for i, t in TICKETS.items() if t["check_name"] == check_name and t["state"] == "open")


@action("tracker.edit", key=("check_name",))
async def edit_ticket(args: Ticket, idempotency_key: str) -> None:
    tid = open_for(args.check_name)
    TICKETS[tid].update(args.model_dump())
    CALLS.append(("edit", tid))


@action("tracker.close", key=("check_name",))
async def close_ticket(args: Ticket, idempotency_key: str) -> None:
    tid = open_for(args.check_name)
    TICKETS[tid]["state"] = "closed"
    CALLS.append(("close", tid))


@action("tracker.open", key=("check_name",), undo=close_ticket, update=edit_ticket)
async def open_ticket(args: Ticket, idempotency_key: str) -> None:
    tid = f"DQ-{len(TICKETS) + 1}"
    TICKETS[tid] = {**args.model_dump(), "state": "open"}
    CALLS.append(("open", tid))


@wf.run
async def track(ctx: Ctx, f: Failing) -> str:
    rows = "1 row fails" if f.failing_rows == 1 else f"{f.failing_rows} rows fail"
    ctx.maintain(
        open_ticket,
        Ticket(check_name=ctx.key, owner=f.owner, title=f"Check failing: {ctx.key}", body=f"{rows}: {f.description}"),
    )
    return rows


ENDPOINT = Endpoint([wf], actions=[open_ticket, edit_ticket, close_ticket], views=[failing_checks], code_version="dq-1")
