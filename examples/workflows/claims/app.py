"""An indivisible seat is a pool of one. Each request gets a permanent answer."""

from pydantic import BaseModel

from mz_workflows import App, Ctx


class Seat(BaseModel):
    slots: int


class Request(BaseModel):
    seat: str
    customer: str


app = App("seats")
seats = app.view("app.seats", "seat", Seat, live=["slots"])
requests = app.view("app.requests", "id", Request)
inventory = app.pool("seats", over=seats, limit="slots")


def claim_one(request: Request):
    yield inventory.take(request.seat, 1)


@app.workflow(over=requests, final=True, rules=claim_one)
async def claim(ctx: Ctx, request: Request) -> str:
    # A new sale needs a new seat generation. Repeating a request ID
    # always refers to its original decision, including a loss.
    return ctx.finalize("won", otherwise="lost")
