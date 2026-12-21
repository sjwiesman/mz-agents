"""Run the on-call desk on Materialize and DDIR. Only the simulated board has write authority."""

import asyncio

from pydantic import BaseModel

from examples.sandbox import sandbox
from mz_workflows import App, Ctx
from research.agents.judgments import Verdict
from research.agents.model import Tape

from .oncall import (
    APPROVED,
    DUTIES,
    RULES,
    Approval,
    Assignment,
    Duty,
    Finding,
    Question,
    Recommendation,
    Signal,
    assess,
    recommend,
    recorded,
    signals,
    staff,
)


class Roster(BaseModel):
    id: str
    duties: tuple[str, ...]
    available: tuple[str, ...]


class Board(BaseModel):
    pool: str
    assignments: tuple[Assignment, ...]


def build(tape: Tape, live: dict[str, Board], events: list[str]) -> App:
    app = App("oncall-research")
    duties = app.view("app.duties", "id", Duty)
    reports = app.view("app.signals", "id", Signal)
    permits = app.view("app.permits", "id", Approval)
    rosters = app.view("app.rosters", "id", Roster)

    @app.observable()
    async def interpret(q: Question) -> Verdict:
        return await recorded(tape)(q)

    @app.compute(reads=[reports], observes=[interpret])
    async def investigate_duty(ctx: Ctx, key: str, kind: str) -> Finding:
        def read(index: int) -> Signal | None:
            return ctx.rows(reports).get(f"{key}/{index}")

        async def judge(question: Question) -> Verdict:
            return await ctx.observe(interpret, question)

        return await assess(RULES[kind], read, judge)

    @app.workflow(over=duties, calls=[investigate_duty])
    async def propose(ctx: Ctx, duty: Duty) -> Recommendation:
        finding = await ctx.compute(investigate_duty, duty.id, duty.kind)
        return recommend(duty, finding)

    # Replace the whole roster together. Two separate ticket updates could
    # temporarily assign Jo twice when the jobs swap people.
    @app.action(key=lambda board: board.pool)
    async def publish(board: Board) -> Board:
        assert board.pool not in live
        events.append("publish")
        live[board.pool] = board
        return board

    @publish.update
    async def replace(old: Board, board: Board) -> Board:
        assert old.pool == board.pool and live[old.pool] == old
        events.append("replace")
        live[board.pool] = board
        return board

    @publish.undo
    async def withdraw(old: Board) -> None:
        previous = live.pop(old.pool)
        assert previous == old
        events.append("withdraw")

    @app.workflow(over=rosters, reads=[duties, propose, permits], maintain=[publish])
    async def coordinate(ctx: Ctx, roster: Roster) -> Board:
        tasks = {k: d for k in roster.duties if (d := ctx.rows(duties).get(k))}
        plans = {k: ctx.rows(propose)[k] for k in tasks}
        approvals = {k: p for k in tasks if (p := ctx.rows(permits).get(k))}
        decision = staff(plans, tasks, approvals, roster.available)
        board = Board(pool=roster.id, assignments=tuple(b.proposal.target for b in decision.accepted))
        if board.assignments:
            await ctx.maintain(publish, board)
        return board

    return app


def setup(db):
    db.execute('CREATE TABLE app.duties(id text, kind text, revision int, "primary" text, backup text)')
    db.execute("CREATE TABLE app.signals(id text, revision int, text text)")
    db.execute("CREATE TABLE app.permits(id text, revision int, versions jsonb)")
    db.execute("CREATE TABLE app.rosters(id text, duties jsonb, available jsonb)")
    db.execute("""INSERT INTO app.rosters VALUES ('ops','["checkout","release"]','["Jo","Sam"]')""")
    for key, name in (("checkout", "page"), ("release", "green")):
        d = DUTIES[key]
        db.execute("INSERT INTO app.duties VALUES (%s,%s,%s,%s,%s)", (key, d.kind, d.revision, d.primary, d.backup))
        for i, signal in enumerate(signals(name)):
            db.execute("INSERT INTO app.signals VALUES (%s,1,%s)", (f"{key}/{i}", signal.text))
        db.execute("INSERT INTO app.permits VALUES (%s,%s,'[1,1]')", (key, APPROVED[key].revision))


async def run():
    tape = Tape()
    live = {}
    events = []
    app = build(tape, live, events)
    history = []
    async with sandbox(app, setup) as demo:

        async def check(name, wanted):
            results = await demo.outputs()
            board = Board.model_validate(results["coordinate:ops"])
            assigned = {a.duty: a.engineer for a in board.assignments}
            assert len(set(assigned.values())) == len(board.assignments)
            assert assigned == wanted, (results, wanted)
            assert live == ({"ops": board} if wanted else {})
            history.append((name, assigned, len(tape.calls)))
            print(name, assigned, "judgments", len(tape.calls), flush=True)

        both = {"checkout": "Sam", "release": "Jo"}
        await check("shared", both)
        first = len(tape.calls)
        demo.db.execute("""UPDATE app.rosters SET available='["Jo"]'""")
        await check("Sam is off duty", {"checkout": "Jo"})
        demo.db.execute("""UPDATE app.rosters SET available='["Jo","Sam"]'""")
        await check("Sam returns", both)
        # Same interpretation, different revision. An old approval cannot carry over.
        demo.db.execute("UPDATE app.signals SET revision=2 WHERE id='checkout/0'")
        await check("new evidence", {"release": "Jo"})
        demo.db.execute("UPDATE app.permits SET versions='[2,1]' WHERE id='checkout'")
        await check("approved again", both)
        assert len(tape.calls) == first
        demo.db.execute(
            "UPDATE app.signals SET revision=3, text=%s WHERE id='checkout/0'", (signals("internal")[0].text,)
        )
        await check("internal only", {"release": "Jo"})
        demo.db.execute("DELETE FROM app.permits WHERE id='release'")
        await check("approval withdrawn", {})
        assert events[-1] == "withdraw"
    print("board writes", events)
    return history


if __name__ == "__main__":
    asyncio.run(run())
