"""One body per workflow through the real engine and runtime: `ctx.end` seals the
case, and steps and iterations of `ctx.each` are sealed scopes of the case's runs.

One Simulation serves the module, and each test uses its own workflows and case
IDs.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import Ctx, Workflow, action, observable, view
from mz_workflows.runtime.invoker import Invoker
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

WAIT = timedelta(seconds=60)


class Flag(BaseModel):
    n: int


class Gate(BaseModel):
    open: bool


class Mark(BaseModel):
    id: str


class Order(BaseModel):
    total: int


class Mail(BaseModel):
    id: str
    body: str


flags = view("body.flags", key="id", row=Flag)
gates = view("body.gates", key="id", row=Gate)
orders = view("body.orders", key="id", row=Order)


@action("body.mail", key=("id",))
async def mail(args: Mail, idempotency_key: str) -> None: ...


@action("body.mark", key=("id",))
async def mark(args: Mark, idempotency_key: str) -> None: ...


@observable("body.ask")
async def ask(prompt: str) -> str:
    raise NotImplementedError


sealer = Workflow("sealer")


@sealer.run
async def seal_body(ctx: Ctx, inp: dict) -> str:
    return ctx.end(f"done {ctx.rows(flags)[inp['flag']].n}")


# A step reads a flag and asks an observable. The body then waits for its gate, so the
# case stays live while the test changes the flag.
fixed = Workflow("fixed")


@fixed.step
async def assess(ctx: Ctx, flag: str) -> str:
    n = ctx.rows(flags)[flag].n
    return await ctx.observe(ask, f"assess {n}")


@fixed.run
async def fixed_body(ctx: Ctx, inp: dict) -> str:
    verdict = await ctx.step(assess, inp["flag"])
    ctx.rows(gates)[inp["gate"]]
    return ctx.end(verdict)


# A step marks; the body calls it twice with the flag's value, and once more keyed
# when the input asks for it.
stepper = Workflow("stepper")


@stepper.step
async def pick(ctx: Ctx, n: int) -> int:
    await ctx.commit(mark, Mark(id=f"{ctx.key}/{n}"))
    return n


@stepper.run
async def stepper_body(ctx: Ctx, inp: dict) -> int:
    n = ctx.rows(flags)[inp["flag"]].n
    a = await ctx.step(pick, n)
    b = await ctx.step(pick, n)
    if inp.get("keyed"):
        await ctx.step(pick, n, key="k")
    ctx.rows(gates)[inp["gate"]]
    return ctx.end(a + b)


# A step marks unless the flag says skip.
shipper = Workflow("shipper")


@shipper.step
async def send(ctx: Ctx, order: str) -> str:
    await ctx.commit(mark, Mark(id=f"ship-{order}"))
    return "sent"


@shipper.run
async def shipper_body(ctx: Ctx, inp: dict) -> str:
    skip = ctx.rows(flags).get(inp["flag"])
    out = await ctx.step(send, inp["order"]) if skip is None or skip.n == 0 else "skipped"
    ctx.rows(gates)[inp["gate"]]
    return ctx.end(out)


# One iteration per message: it reads the order, asks an observable and mails the
# answer. The body then waits for its gate, so the case stays live.
chat = Workflow("chat")


@chat.run
async def chat_body(ctx: Ctx, inp: dict) -> int:
    turns = ctx.each("turns", ctx.events("message"), init=0)
    async for it in turns:
        order = ctx.rows(orders)[it.item["order"]]
        reply = await ctx.observe(ask, f"answer {it.item['text']} for a total of {order.total}")
        ctx.commit(mail, Mail(id=f"{ctx.key}/{it.index}", body=reply))
        it.state = it.state + 1
    ctx.rows(gates)[inp["gate"]]
    return ctx.end(turns.state)


# Waits on a row before its loop, which the test deletes while the iteration is
# still live.
outer = Workflow("outer")


@outer.run
async def outer_body(ctx: Ctx, inp: dict) -> str:
    ctx.rows(gates)[inp["outer"]]
    turns = ctx.each("turns", ["a"], init="")
    async for it in turns:
        n = ctx.rows(flags)[inp["flag"]].n
        ctx.rows(gates)[inp["gate"]]
        it.state = f"{it.item}{n}"
    return ctx.end(turns.state)


# Hands its input to a step, so a body run on a missing input would declare a
# step of None.
echo = Workflow("echo")


@echo.step
async def copy(ctx: Ctx, v: dict | None) -> dict | None:
    return v


@echo.run
async def echo_body(ctx: Ctx, inp: dict | None) -> dict | None:
    return ctx.end(await ctx.step(copy, inp))


WORKFLOWS = [sealer, fixed, stepper, shipper, chat, outer, echo]


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        *WORKFLOWS, actions=[mark, mail], observables=[ask], views=[flags, gates, orders], time_scale=1800
    ) as s:
        s.observable(ask).returns("verdict")
        yield s


def runs(sim: Simulation, workflow: str, case_id: str) -> int:
    return sim._query("SELECT count(*) FROM runs WHERE workflow = %s AND case_id = %s", [workflow, case_id])[0][0]


def test_return_seals_case(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "r1", "n": 1})
    h = sim.start(sealer, "r1", {"flag": "r1"})
    assert h.result(WAIT).output == "done 1"
    before = runs(sim, "sealer", "r1")
    sim.table(flags).update("r1", n=2)
    sim.settle()
    assert runs(sim, "sealer", "r1") == before
    res = sim.result(sealer, "r1")
    assert res is not None and res.output == "done 1"


def sealed(sim: Simulation, workflow: str, case_id: str, prefix: str) -> list[str]:
    """The sealed steps and iterations of a case whose scope starts with `prefix`."""
    return [
        r[0]
        for r in sim._query(
            "SELECT scope FROM seal_state WHERE workflow = %s AND case_id = %s "
            "AND state = 'sealed' AND scope LIKE %s ORDER BY scope",
            [workflow, case_id, prefix + "%"],
        )
    ]


def reached(sim: Simulation, workflow: str, case_id: str) -> list[str]:
    return [
        r[0]
        for r in sim._query(
            "SELECT scope FROM reached WHERE workflow = %s AND case_id = %s ORDER BY scope", [workflow, case_id]
        )
    ]


def orphaned(sim: Simulation) -> set[str]:
    return {r[0] for r in sim._query("SELECT args ->> 'id' FROM orphans WHERE action = 'body.mark'")}


def test_step_fixed_once_returned(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "x1", "n": 1})
    sim.start(fixed, "x1", {"flag": "x1", "gate": "x1"})
    sim.settle()
    assert sim.output(fixed, "x1", assess, "x1") == "verdict"
    asked = [p for (p,) in sim.observable(ask).calls() if p.startswith("assess")]
    assert len(asked) == 1 and len(sealed(sim, "fixed", "x1", "step:assess:")) == 1
    before = runs(sim, "fixed", "x1")

    sim.table(flags).update("x1", n=2)  # A read inside the step changes after it returned.
    sim.settle()
    assert [p for (p,) in sim.observable(ask).calls() if p.startswith("assess")] == asked
    assert runs(sim, "fixed", "x1") == before  # Its reads no longer count: nothing runs again.
    sim.table(gates).insert({"id": "x1", "open": True})
    assert sim.case(fixed, "x1").result(WAIT).output == "verdict"


def test_step_identity(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "i1", "n": 1})
    sim.start(stepper, "i1", {"flag": "i1", "gate": "i1"})
    sim.settle()
    (first,) = sealed(sim, "stepper", "i1", "step:pick:")  # Equal args: one scope.

    sim.table(flags).update("i1", n=2)  # No key, new args: a second scope.
    sim.settle()
    (second,) = set(sealed(sim, "stepper", "i1", "step:pick:")) - {first}
    assert reached(sim, "stepper", "i1") == sorted([first, second])  # The waiting run holds the first.
    assert "i1/1" not in orphaned(sim)
    sim.table(gates).insert({"id": "i1", "open": True})
    assert sim.case(stepper, "i1").result(WAIT).output == 4
    assert reached(sim, "stepper", "i1") == [second]  # The first is unreached.
    assert not {"i1/1", "i1/2"} & orphaned(sim)  # A step's commits are facts, reached or not.

    sim.table(flags).insert({"id": "i2", "n": 1})
    sim.start(stepper, "i2", {"flag": "i2", "gate": "i2", "keyed": True})
    sim.settle()
    sim.table(flags).update("i2", n=2)  # Key "k" with new args.
    res = sim.case(stepper, "i2").result(WAIT)
    assert res.status == "failed" and res.error.startswith("StepInputChangedError")


def test_unreached_sealed_step_keeps_its_commit(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "o1", "n": 0})
    sim.start(shipper, "o1", {"flag": "o1", "gate": "o1", "order": "o1"})
    sim.settle()
    assert sim.output(shipper, "o1", send, "o1") == "sent"
    assert len(sim.action(mark).applied()) >= 1

    sim.table(flags).update("o1", n=1)  # The body stops calling the step.
    sim.settle()
    assert "ship-o1" not in orphaned(sim)  # A pending run holds the step.
    sim.table(gates).insert({"id": "o1", "open": True})
    assert sim.case(shipper, "o1").result(WAIT).output == "skipped"
    sim.settle()
    assert "ship-o1" not in orphaned(sim)  # A step's commit is a fact once sent.


def test_two_runtimes_agree_on_each_latest_run(mz: str) -> None:
    """Two runtimes may record one version of one case twice. Every view picks the
    same newest run, so the case still has one latest run and one result."""
    with Simulation(stepper, actions=[mark], views=[flags, gates], runtimes=2, time_scale=1800) as two:
        for i in range(3):
            two.table(flags).insert({"id": f"d{i}", "n": i})
            two.table(gates).insert({"id": f"d{i}", "open": True})
            two.start(stepper, f"d{i}", {"flag": f"d{i}", "gate": f"d{i}"})
        assert [two.case(stepper, f"d{i}").result(WAIT).output for i in range(3)] == [0, 2, 4]
        assert two._query("SELECT workflow, case_id FROM latest GROUP BY workflow, case_id HAVING count(*) > 1") == []
        assert two._query("SELECT count(*) FROM finished WHERE workflow = 'stepper'") == [(3,)]
        # Each scope a runtime sealed is sealed by one run.
        assert (
            two._query(
                "SELECT case_id, scope FROM seals WHERE workflow = 'stepper' AND state = 'sealed' "
                "GROUP BY case_id, scope HAVING count(DISTINCT run_id) > 1"
            )
            == []
        )


def test_each_settles_iterations(sim: Simulation) -> None:
    sim.table(orders).insert({"id": "e1", "total": 10})
    sim.start(chat, "e1", {"gate": "e1"})
    sim.send(chat, "e1", "message", {"text": "hi", "order": "e1"})
    sim.settle()

    def asked(text: str) -> int:
        return len([p for (p,) in sim.observable(ask).calls() if p.startswith(f"answer {text}")])

    assert asked("hi") == 1 and sim.output(chat, "e1", scope="each:turns:0") == 1
    sim.table(orders).update("e1", total=20)  # Read by turn 0, which is settled.
    sim.send(chat, "e1", "message", {"text": "bye", "order": "e1"})
    sim.settle()
    assert asked("hi") == 1 and asked("bye") == 1
    sim.table(gates).insert({"id": "e1", "open": True})
    assert sim.case(chat, "e1").result(WAIT).output == 2
    sim.settle()
    assert sorted(m.id for m in sim.action(mail).applied()) == ["e1/0", "e1/1"]

    # An iteration's reads are only what its loop body read: not the events the loop runs over.
    reads = sim._query(
        "SELECT i.key FROM intents i JOIN runs r USING (run_id) "
        "WHERE r.workflow = 'chat' AND r.case_id = 'e1' AND i.kind = 'read' "
        "AND i.scope LIKE 'each:turns:%%'"
    )
    assert reads and not [k for (k,) in reads if k.startswith(("event_count:", "event_page:"))]


def test_iteration_waiting_outside_its_loop_wakes(sim: Simulation) -> None:
    sim.table(gates).insert({"id": "w-outer", "open": True})
    sim.table(flags).insert({"id": "w1", "n": 1})
    h = sim.start(outer, "w1", {"outer": "w-outer", "flag": "w1", "gate": "w-gate"})
    sim.settle()
    assert sim.result(outer, "w1") is None  # The iteration waits on its gate.

    # The iteration re-runs and now waits on the row before its loop.
    sim.table(gates).delete("w-outer")
    sim.table(flags).update("w1", n=2)
    sim.settle()
    sim.table(gates).insert({"id": "w-outer", "open": True})
    sim.settle()
    sim.table(gates).insert({"id": "w-gate", "open": True})
    assert h.result(WAIT).output == "a2"


class Tier(BaseModel):
    tier: str


tiers = view("body.tiers", key="id", row=Tier)


def versioned(code: str) -> Workflow:
    """A body that stays live and returns the code that ran it. Version 2 also
    reads a view version 1 does not declare."""
    wf = Workflow("versioned")

    @wf.run
    async def body(ctx: Ctx, inp: dict) -> str:
        if code == "v2":
            return f"v2 {ctx.rows(tiers)[ctx.key].tier}"
        return code

    return wf


def test_deploy_serves_a_second_version(mz: str) -> None:
    """Cases started while two versions serve their workflow run the version the
    rollout assigns, and move when it changes."""
    with Simulation(versioned("v1"), time_scale=1800) as two:
        two.deploy(versioned("v2"), code_version="v2", views=[tiers])
        two.table(tiers).insert({"id": "a", "tier": "gold"})
        two.table(tiers).insert({"id": "b", "tier": "basic"})
        for c in ("a", "b"):
            two.start("versioned", c)
        two.settle()
        assert [latest_output(two, "versioned", c) for c in ("a", "b")] == ["v1", "v1"]

        two.rollout("versioned", "v2")
        two.settle()
        assert [latest_output(two, "versioned", c) for c in ("a", "b")] == ["v2 gold", "v2 basic"]
        with pytest.raises(ValueError):
            two.deploy(versioned("v2"), code_version="v2")


def latest_output(sim: Simulation, workflow: str, case_id: str) -> object:
    rows = sim._query("SELECT output FROM latest WHERE workflow = %s AND case_id = %s", [workflow, case_id])
    return rows[0][0] if rows else None


def test_a_run_that_cannot_see_its_case_waits_for_its_input(sim: Simulation) -> None:
    """A run whose `read_at` precedes its case, as when the case's due row
    reaches the runtime before a read sees the case, records a pending run that
    reads the absent input and declares nothing. The case appearing re-runs it
    on its input."""
    r = sim.runtime
    invoker = Invoker(r.db, r.pool, r.registry, r.dispatcher)
    asyncio.run_coroutine_threadsafe(invoker.handle(("echo", "v1", "new case", None)), sim._loop).result(30)
    assert sim._query("SELECT status FROM runs WHERE workflow = 'echo' AND case_id = 'v1'") == [("pending",)]
    assert sim._query(
        "SELECT i.kind, i.key, i.val FROM intents i JOIN runs r USING (run_id) "
        "WHERE r.workflow = 'echo' AND r.case_id = 'v1' ORDER BY 2"
    ) == [("read", "input:echo/v1", None), ("read", "version:echo/v1", None)]

    assert sim.start(echo, "v1", {"v": 1}).result(WAIT).output == {"v": 1}
    assert sim._query(
        "SELECT DISTINCT i.val -> 'input' FROM intents i JOIN runs r USING (run_id) "
        "WHERE r.workflow = 'echo' AND r.case_id = 'v1' AND i.kind = 'scope'"
    ) == [({"args": [{"v": 1}]},)]


def test_a_case_started_without_input_runs_on_none(sim: Simulation) -> None:
    assert sim.start(echo, "v2").result(WAIT).output is None
    assert sim._query("SELECT val FROM current WHERE key = 'input:echo/v2'") == [(None,)]
