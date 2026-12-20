"""Compare two tool projections using the current SDK, scripted models and a local dispatch log.

Run from the repository root with PYTHONPATH=. uv run python docs/plans/data/2026-12-20-agent-evidence.py
Repeat with --include-revision to send the coordinator the certificate revision too.
The example sandbox creates and drops one scratch database per invocation.
"""

import asyncio
import sys

from pydantic import BaseModel

from examples.sandbox import sandbox
from mz_workflows import App, Ctx
from mz_workflows.agents import Agent, Call, Final, Limits, Reply, Request, Tool, run_agent


class Order(BaseModel):
    shipment: str


class Certificate(BaseModel):
    revision: int
    body: str


class Dispatch(Order):
    revision: int


class Approved(BaseModel):
    revision: int


class Empty(BaseModel):
    pass


class Finding(BaseModel):
    ok: bool


# Changing which fields a tool discloses changes the application policy.
include_revision = "--include-revision" in sys.argv
app = App("harness-wide" if include_revision else "harness-narrow")
orders = app.view("app.orders", "id", Order)
certs = app.view("app.certificates", "id", Certificate)
reviews = app.view("app.approved", "id", Approved)
log = []
actions = []


@app.observable()
async def check(req: Request) -> Reply:
    log.append("specialist")
    return Reply(answer=Final(output={"ok": req.prompt.startswith("valid")}))


expert = Agent("expert", check, Order, Finding, "Check the certificate", limits=Limits(turns=1, calls=0))


@app.compute(reads=[certs], loops=[expert])
async def verify(ctx: Ctx, order: Order) -> Finding:
    certificate = ctx.rows(certs)[order.shipment]
    return (await run_agent(ctx, expert, certificate.body, bindings=order)).output


async def evidence(ctx: Ctx, order: Order, args: Empty) -> dict:
    answer = (await ctx.compute(verify, order)).model_dump()
    if include_revision:
        answer["revision"] = ctx.rows(certs)[order.shipment].revision
    return answer


@app.observable()
async def coordinate(req: Request) -> Reply:
    log.append(f"coordinator {req.turn}")
    if not req.history:
        return Reply(answer=Call(tool="evidence", arguments={}))
    return Reply(answer=Final(output={"ok": req.history[0].result["ok"]}))


manager = Agent(
    "manager", coordinate, Order, Finding, "Decide whether to proceed", tools=(Tool("evidence", Empty, evidence),)
)


@app.action(key=lambda o: o.shipment)
async def dispatch(o: Dispatch) -> str:
    actions.append((o.shipment, o.revision))
    return "sent"


@app.workflow(over=orders, reads=[certs, reviews], calls=[verify], loops=[manager], commit=[dispatch])
async def desk(ctx: Ctx, order: Order) -> str:
    finding = (await run_agent(ctx, manager, "evaluate", bindings=order)).output
    if not finding.ok:
        return "ineligible"
    # This fixture has one action per shipment and one immutable certificate per revision.
    # The review must cover that exact revision even if the expert returns an equal finding.
    certificate = ctx.rows(certs)[order.shipment]
    if not certificate.body.startswith("valid"):
        return "ineligible"
    revision = certificate.revision
    vote = ctx.rows(reviews).get(order.shipment)
    if vote is None or vote.revision != revision:
        return f"review {revision}"
    return await ctx.commit(dispatch, Dispatch(shipment=order.shipment, revision=revision))


def setup(db):
    db.execute("CREATE TABLE app.orders (id text,shipment text)")
    db.execute("CREATE TABLE app.history (id text,revision int,body text)")
    db.execute("CREATE VIEW app.certificates AS SELECT DISTINCT ON(id) * FROM app.history ORDER BY id, revision DESC")
    db.execute("CREATE TABLE app.approved (id text,revision int)")
    db.execute("INSERT INTO app.orders VALUES ('A','A')")
    db.execute("INSERT INTO app.history VALUES ('A',1,'valid document')")


async def main():
    async with sandbox(app, setup) as demo:

        async def snapshot(status, calls, sent=False):
            await demo.expect({"desk:A": status})
            print(status, list(log), list(actions), flush=True)
            assert log == calls
            assert actions == ([("A", 4)] if sent else [])
            log.clear()

        await snapshot("review 1", ["coordinator 1", "specialist", "coordinator 2"])
        with demo.db.transaction():
            demo.db.execute("INSERT INTO app.history VALUES ('A',2,'valid replacement')")
            demo.db.execute("INSERT INTO app.approved VALUES ('A',1)")
        extra = ["coordinator 2"] if include_revision else []
        await snapshot("review 2", ["specialist", *extra])
        demo.db.execute("INSERT INTO app.history VALUES ('A',3,'expired')")
        await snapshot("ineligible", ["specialist", "coordinator 2"])
        demo.db.execute("INSERT INTO app.history VALUES ('A',4,'valid document')")
        await snapshot("review 4", extra)
        demo.db.execute("UPDATE app.approved SET revision=4")
        await snapshot("sent", [], True)


if __name__ == "__main__":
    asyncio.run(main())
