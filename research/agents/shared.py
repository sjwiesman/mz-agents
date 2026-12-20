"""Compare per-team and incident-owned interpretation using the installed SDK and recorded replies."""

import asyncio

from pydantic import BaseModel

from examples.sandbox import sandbox
from mz_workflows import App, Ctx

from .judgments import POLICY, Result, cases, gate
from .model import Tape


class Report(BaseModel):
    scenario: str
    revision: int


class Team(BaseModel):
    team: str
    incident: str
    enabled: bool


def setup(db):
    db.execute("CREATE TABLE app.reports (id text, scenario text, revision int)")
    db.execute("INSERT INTO app.reports VALUES ('I','page',1)")
    db.execute("CREATE TABLE app.teams (team text, incident text, enabled bool)")
    db.execute("INSERT INTO app.teams VALUES ('A','I',true),('B','I',true),('C','I',true),('D','I',true)")


async def run(shared: bool):
    app = App("incident-shared" if shared else "incident-private")
    reports = app.view("app.reports", "id", Report)
    teams = app.view("app.teams", "team", Team)
    tape = Tape()
    scenarios = {c.name: c for c in cases() if c.domain == "incident"}
    tickets = set()

    @app.observable()
    async def interpret(scenario: str) -> str:
        c = scenarios[scenario]
        return await tape("direct", POLICY, [gate(c.a), gate(c.b)], Result)

    @app.action(key=str)
    async def ticket(team: str) -> str:
        assert team not in tickets
        tickets.add(team)
        return team

    @ticket.undo
    async def close(team: str) -> None:
        tickets.remove(team)

    if shared:

        @app.workflow(over=reports, observes=[interpret])
        async def triage(ctx: Ctx, report: Report) -> str:
            return await ctx.observe(interpret, report.scenario)

    @app.workflow(
        over=teams, reads=[triage] if shared else [reports], observes=[] if shared else [interpret], maintain=[ticket]
    )
    async def route(ctx: Ctx, team: Team) -> str:
        if not team.enabled:
            return "off"
        if shared:
            finding = ctx.rows(triage)[team.incident]
        else:
            finding = await ctx.observe(interpret, ctx.rows(reports)[team.incident].scenario)
        if finding == "ready":
            await ctx.maintain(ticket, team.team)
        return finding

    log = []
    async with sandbox(app, setup) as demo:

        async def check(finding, active="ABCD"):
            wanted = {f"route:{k}": finding if k in active else "off" for k in "ABCD"}
            if shared:
                wanted["triage:I"] = finding
            await demo.expect(wanted)
            assert tickets == (set(active) if finding == "ready" else set())
            log.append((len(tape.calls), "".join(sorted(tickets))))

        await check("ready")
        demo.db.execute("UPDATE app.reports SET revision=2")
        await check("ready")
        demo.db.execute("UPDATE app.teams SET enabled=false WHERE team='A'")
        await check("ready", "BCD")
        demo.db.execute("UPDATE app.reports SET scenario='latency',revision=3")
        await check("blocked", "BCD")
        demo.db.execute("UPDATE app.reports SET scenario='internal',revision=4")
        await check("blocked", "BCD")
        demo.db.execute("UPDATE app.reports SET scenario='page',revision=5")
        await check("ready", "BCD")
    return log


async def main():
    for shared in (True, False):
        print("shared" if shared else "private", await run(shared), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
