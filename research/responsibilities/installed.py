"""Replay sampled complete source cuts through the installed Materialize and DDIR workflow SDK."""

import argparse
import asyncio
from contextlib import AsyncExitStack
from dataclasses import asdict

from psycopg import sql
from pydantic import BaseModel

from examples.sandbox import sandbox
from mz_workflows import App, Ctx
from research.agents.model import Tape

from .audit import same_cut
from .cases import PROGRAMS
from .judgment import PATH, observe
from .runner import simulate


class Task(BaseModel):
    kind: str
    subject: int


class Fact(BaseModel):
    v: int


SELECTED = {"travel": 0, "service": 1, "buy": 2, "assistant": 2, "factory": 1}
CUTS = (0, 2, 4, 11, 24, 60, 62, 76, 210, 360)
REPLACE_WORKER = (4, 76)


def add(db, t, changes):
    terms = sql.SQL(",").join(
        sql.SQL("({},{},{})").format(sql.Literal(f"{a}/{i}/{k}"), sql.Literal(t), sql.Literal(v))
        for (a, i, k), v in changes.items()
        if SELECTED[a] == i
    )
    db.execute(sql.SQL("INSERT INTO app.updates VALUES {}").format(terms))


async def probe(mode="steady"):
    labels = await observe(Tape(path=PATH))
    reference = await simulate("scan", labels, hours=max(CUTS) + 1, copies=3, change=same_cut)
    assert reference.frames[4][1]["service", 1].verb == "undo"
    app = App("responsibility-lab")
    tasks = app.view("app.tasks", "id", Task)
    facts = app.view("app.facts", "id", Fact)
    executions = []

    @app.workflow(over=tasks, reads=[facts])
    async def decide(ctx: Ctx, task: Task) -> dict:
        def get(key):
            return ctx.rows(facts)[f"{task.kind}/{task.subject}/{key}"].v

        executions.append(task.kind)
        return asdict(PROGRAMS[task.kind](get, labels))

    def setup(db):
        db.execute("CREATE TABLE app.tasks(id text,kind text,subject int)")
        db.execute("CREATE TABLE app.updates(id text,revision int,v int)")
        db.execute("CREATE VIEW app.facts AS SELECT DISTINCT ON(id) id,v FROM app.updates ORDER BY id,revision DESC")
        db.execute("CREATE INDEX facts_key ON app.facts(id)")
        for k, i in SELECTED.items():
            db.execute("INSERT INTO app.tasks VALUES (%s,%s,%s)", (k, k, i))
        add(db, 0, snapshot)

    expected = {}
    pending = {}
    snapshot = {}
    async with AsyncExitStack() as stack:
        for t, (delta, changes) in enumerate(reference.frames):
            pending.update(delta)
            for (a, i), d in changes.items():
                if SELECTED[a] == i:
                    expected[f"decide:{a}"] = asdict(d)
            if t not in CUTS:
                continue
            snapshot.update(pending)
            if t == 0 or (mode == "rebuild" and t in REPLACE_WORKER):
                # A new installation receives the public source snapshot alone.
                # No external operation is issued by any of these workflows.
                await stack.aclose()
                demo = await stack.enter_async_context(sandbox(app, setup))
            else:
                if mode == "disconnect" and t in REPLACE_WORKER:
                    # Negative control. The listener assigns slots for its lifetime.
                    await demo.restart(app)
                add(demo.db, t, pending)
            await demo.expect(expected)
            print(t, [v["verb"] for v in expected.values()], len(executions), flush=True)
            pending.clear()
    return len(executions)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("steady", "rebuild", "disconnect"), default="steady")
    asyncio.run(probe(parser.parse_args().mode))
