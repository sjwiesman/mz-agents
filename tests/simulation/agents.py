"""Agents share a provider. A proposal needs approval, an acting tool spends immediately."""

from random import Random
from typing import TYPE_CHECKING

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx, EffectFailed, Measured
from mz_workflows.agents import Limits, Reply, Request
from mz_workflows.agents.testing import Scripted, answer, call

from .schedule import Edit
from .shop import Provider

if TYPE_CHECKING:
    from .run import World


class Case(BaseModel):
    id: str
    mode: str
    approved: bool


class Choice(BaseModel):
    message: str


def edits(rng: Random):
    for i, mode in enumerate(rng.sample(["direct", "delegate", "invalid", "proposal", "limit"], 5)):
        yield Edit(rng.randrange(350), "app.cases", str(i), dict(mode=mode, approved=rng.choice([True, False])))


def register(app: App, provider: Provider):
    def reply(req: Request) -> Measured[Reply]:
        if req.agent == "expert":
            return Measured(answer(message=req.prompt), 2)
        mode, _ = req.prompt.split("/")
        if mode == "limit" or (mode == "invalid" and not req.history):
            return Measured(call("issue", extra="invalid"), 3)
        if mode == "invalid" and len(req.history) == 1:
            if not req.history[0].results[0].error:
                return Measured(answer(message="bad arguments accepted"), 3)
            provider.reached("an agent recovered from invalid arguments")
        if not req.history or (mode == "invalid" and len(req.history) == 1):
            tool = {"delegate": "consult", "proposal": "suggest"}.get(mode, "issue")
            return Measured(call(tool), 4)
        last = req.history[-1].results[0]
        return Measured(answer(message="refused" if last.error else str(last.content)), 5)

    model = app.model("advisor", Scripted(reply))

    @app.action(key="self")
    async def book(ctx: ActionCtx, key: str) -> str:
        await provider.do(ctx, "book", "do")
        return f"ticket for {key}"

    expert = app.agent("expert", case=Case, model=model, output=Choice, instructions="Repeat the case key.")

    @app.tool(uses=[expert])
    async def consult(ctx: Ctx, case: Case) -> str:
        """Ask a specialist for the case key."""
        provider.reached("an agent delegated")
        result = await ctx.call(expert, case, case.id)
        return result.output.message

    @app.tool(commit=[book])
    async def issue(ctx: Ctx, case: Case) -> str:
        """Issue a ticket for this case."""
        provider.reached("an agent called a tool")
        return await ctx.commit(book, case.id)

    @app.tool(proposes=book)
    def suggest(case: Case) -> str:
        """Propose a ticket without issuing it."""
        provider.reached("an agent proposed an action")
        return case.id

    lead = app.agent(
        "lead",
        case=Case,
        model=model,
        output=Choice,
        instructions="Handle this request.",
        tools=[consult, issue, suggest],
        limits=Limits(turns=3),
    )

    @app.workflow(over=app.view("app.cases", "id", Case), uses=[lead], commit=[book])
    async def handle(ctx: Ctx, row: Case) -> str:
        result = await ctx.call(lead, row, f"{row.mode}/{row.id}")
        if result.stopped:
            return result.stopped
        if row.mode != "proposal":
            return result.output.message
        if result.proposed(book) != [row.id]:
            return "invalid proposal"
        if not row.approved:
            return "declined"
        try:
            return await ctx.commit(book, row.id)
        except EffectFailed:
            return "refused"


def check(world: "World"):
    db = world.db
    for key, row in db.tables.get("app.cases", {}).items():
        calls = [c for c in world.provider.calls if c.action == "book" and c.key == key]
        receipts = [r for r in db.log if r["action"] == "book" and r["subkey"] == key]
        if row["mode"] in ("delegate", "limit") or (row["mode"] == "proposal" and not row["approved"]):
            if calls or receipts:
                world.result.broke("tool scope", f"unauthorized booking for {key}")
            want = {"delegate": key, "limit": "limit"}.get(row["mode"], "declined")
        elif not receipts:
            world.result.broke("progress", f"missing booking for {key}")
            continue
        elif receipts[-1]["status"] == "unknown":
            want = None
        else:
            want = f"ticket for {key}" if any(c.acted is not None for c in calls) else "refused"
        if sum(c.acted is not None for c in calls) > 1:
            world.result.broke("duplicate", f"booked {key} twice")
        actual = db.outputs().get(("handle", key))
        if actual != want:
            world.result.broke("agent", f"{row} returned {actual!r}, expected {want!r}")
