"""An indivisible seat is a pool of one. Each request gets a permanent answer."""

from pydantic import BaseModel

from mz_workflows import App, Live, Proposal, ReadCtx


class Seat(BaseModel):
    slots: Live


class Request(BaseModel):
    seat: str
    customer: str


app = App("seats")
seats = app.view("app.seats", "seat", Seat)
requests = app.view("app.requests", "id", Request)
inventory = app.pool("seats", over=seats, limit="slots")


def claim_one(request: Request):
    yield inventory.take(request.seat, 1)


@app.decision(over=requests, rules=claim_one)
def claim(ctx: ReadCtx, request: Request) -> Proposal[str]:
    # A new sale needs a new seat generation. Repeating a request ID
    # always refers to its original decision, including a loss.
    return Proposal("won", otherwise="lost")
