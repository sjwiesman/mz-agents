"""describe and `mz-workflows why`: where a case stands and what it, and its steps, wait for."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import Ctx, Workflow, action, view
from mz_workflows.cli import main
from mz_workflows.sdk._scopes import step_scope
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")


class Pay(BaseModel):
    order: str


class Flag(BaseModel):
    n: int


flags = view("why.flags", key="id", row=Flag)


@action("why.recall", key=("order",))
async def recall(args: Pay, idempotency_key: str) -> None: ...


@action("why.pay", key=("order",), undo=recall)
async def pay(args: Pay, idempotency_key: str) -> str:
    raise NotImplementedError


asker = Workflow("why_asker")


@asker.run
async def asker_body(ctx: Ctx, inp: dict) -> str:
    return ctx.end((await ctx.approval("refund", show={"amount_cents": 4000}, queue="refunds")).outcome)


stepped = Workflow("why_stepped")


@stepped.step
async def decide(ctx: Ctx, order: str) -> str:
    return (await ctx.approval("ok", show={"order": order})).outcome


@stepped.run
async def stepped_body(ctx: Ctx, inp: dict) -> str:
    return ctx.end(await ctx.step(decide, ctx.key))


# Pays while its flag is 1. Otherwise it asks, and the waiting run holds the payment it no longer makes.
holder = Workflow("why_holder")


@holder.run
async def holder_body(ctx: Ctx, inp: dict) -> str:
    n = ctx.rows(flags)[ctx.key].n
    if n == 1:
        await ctx.maintain(pay, Pay(order=ctx.key))
        return "paid"
    return (await ctx.approval("again", show={"n": n})).outcome


class Booking(BaseModel):
    trip: str
    hotel: str


@action("why.unbook", key=("trip", "hotel"))
async def unbook(args: Booking, idempotency_key: str) -> None: ...


@action("why.book", key=("trip",), undo=unbook)
async def book(args: Booking, idempotency_key: str) -> str:
    return f"BK-{args.hotel}"


# Books the hotel its flag names and awaits the booking: a new flag declares a replacement under the same key
# and waits for it, while the waiting run holds the booking it replaces.
rebooker = Workflow("why_rebooker")


@rebooker.run
async def rebooker_body(ctx: Ctx, inp: dict) -> str:
    return await ctx.maintain(book, Booking(trip=ctx.key, hotel=f"H{ctx.rows(flags)[ctx.key].n}"))


class Note(BaseModel):
    order: str
    text: str


@action("why.note", key=("order",))
async def note(args: Note, idempotency_key: str) -> None: ...


# Commits a note that says its flag, then waits: a later flag declares the same commit with other args.
noter = Workflow("why_noter")


@noter.run
async def noter_body(ctx: Ctx, inp: dict) -> str:
    n = ctx.rows(flags)[ctx.key].n
    await ctx.commit(note, Note(order=ctx.key, text=f"flag {n}"))
    return f"noted {n}"


# Sleeps for a month: a timed wait, accepted as the case's decision.
napper = Workflow("why_napper")


@napper.run
async def napper_body(ctx: Ctx, inp: dict) -> str:
    await ctx.sleep(timedelta(days=30), name="nap")
    return "rested"


# Peeks its flag: uses it, does not react to it.
peeker = Workflow("why_peeker")


@peeker.run
async def peeker_body(ctx: Ctx, inp: dict) -> int:
    row = ctx.rows(flags).peek(ctx.key)
    return 0 if row is None else row.n


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        asker,
        napper,
        peeker,
        stepped,
        holder,
        noter,
        rebooker,
        actions=[pay, recall, note, book, unbook],
        views=[flags],
        time_scale=1800,
    ) as s:
        s.action(pay).runs(lambda p, key: f"PAY-{p.order}")
        s.action(book).runs(lambda b, key: f"BK-{b.hotel}")
        yield s


def test_describe_waiting_on_approval(sim: Simulation) -> None:
    h = sim.start(asker, "a1")
    sim.settle()
    (req,) = [a for a in sim.approvals() if a.case_id == "a1"]
    d = h.describe()
    assert (d.status, d.sealed) == ("waiting", False)
    assert d.waiting_on == [f"result:{req.fingerprint}"]
    assert d.pending_requests == ["refund"]
    assert d.notes[d.waiting_on[0]] == "approval 'refund' in queue refunds"
    assert d.last_rerun_reason == "new case"

    sim.respond(req, "approved")
    assert h.result(timedelta(seconds=30)).output == "approved"
    d = h.describe()
    assert (d.status, d.sealed, d.output, d.waiting_on, d.pending_requests) == ("done", True, "approved", [], [])
    assert sim.describe(asker, "nobody").status == "absent"


def test_describe_summarizes_steps(sim: Simulation, capsys: pytest.CaptureFixture[str]) -> None:
    """A step runs in its case, so the case waits on what the step waits on. The
    step is described under the case, by its scope."""
    h = sim.start(stepped, "s1")
    sim.settle()
    scope = step_scope(decide, ["s1"])
    (req,) = [a for a in sim.approvals() if a.workflow == "why_stepped"]
    assert (req.case_id, req.scope) == (f"s1/{scope}", scope)
    d = h.describe()
    assert d.status == "waiting"
    assert d.waiting_on == [f"result:{req.fingerprint}"]
    assert d.notes[d.waiting_on[0]] == "approval 'ok' in queue default, in step decide"
    assert d.pending_requests == ["ok"]  # Asked inside the step, listed on the root.
    (child,) = d.children
    assert (child.workflow, child.case_id, child.status, child.pending_requests) == (
        "why_stepped",
        f"s1/{scope}",
        "waiting",
        ["ok"],
    )
    assert child.waiting_on == d.waiting_on

    main(["why", "--url", sim.url, "--schema", "agents", "why_stepped", "s1"])
    out = capsys.readouterr().out
    assert out.startswith("why_stepped/s1: waiting, run 1 on sim (new case)")
    assert "waits on approval 'ok' in queue default, in step decide" in out
    assert "asks a person: ok" in out
    assert f"  why_stepped/s1/{scope}: waiting" in out

    sim.respond(req, "approved")
    assert h.result(timedelta(seconds=30)).output == "approved"
    d = h.describe()
    assert (d.status, d.children, d.pending_requests) == ("done", [], [])


def test_describe_live_held_and_stopped(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "h1", "n": 1})
    h = sim.start(holder, "h1")
    sim.advance(timedelta(minutes=2))
    d = h.describe()
    assert (d.status, d.sealed, d.output) == ("live", False, "paid")
    assert d.waiting_on == []

    sim.table(flags).update("h1", n=2)
    sim.settle()
    ((eid, key),) = sim._query(
        "SELECT effect_id, key FROM effect_state WHERE action = 'why.pay' AND args ->> 'order' = 'h1'"
    )
    d = h.describe()
    assert d.status == "waiting" and d.pending_requests == ["again"]
    assert d.held_effects == [
        ("why.pay", key, "held by a waiting run, which waits on approval 'again' in queue default")
    ]
    assert "effect why.pay " in str(d) and ": held by a waiting run" in str(d)
    (held,) = sim.client.held_by_wait(holder)
    assert (held.case_id, held.effect_id, held.action, held.key) == ("h1", eid, "why.pay", key)
    assert held.waits_on and held.waits_on[0].startswith("result:")

    h.stop()
    sim.settle()
    d = h.describe()
    assert d.status == "stopped"
    assert d.undos == [("why.pay", eid, "confirmed")]
    assert d.pending_requests == [] and d.held_effects == []


def test_notices_name_a_commit_declared_again_with_other_args(
    sim: Simulation, capsys: pytest.CaptureFixture[str]
) -> None:
    sim.table(flags).insert({"id": "n1", "n": 1})
    h = sim.start(noter, "n1")
    sim.settle()
    assert [a.text for a in sim.action(note).applied()] == ["flag 1"]
    assert sim.client.notices() == [] and h.describe().notices == []

    sim.table(flags).update("n1", n=2)
    with pytest.raises(AssertionError, match="other args"):  # The simulation treats a notice as a failure.
        sim.settle()
    assert h.describe().output == "noted 2"
    assert [a.text for a in sim.action(note).applied()] == ["flag 1"]  # Nothing more is sent.
    (notice,) = sim.client.notices(noter)
    assert (notice.workflow, notice.case_id, notice.action) == ("why_noter", "n1", "why.note")
    assert notice.sent == {"order": "n1", "text": "flag 1"} and notice.declared == {"order": "n1", "text": "flag 2"}
    d = h.describe()
    assert d.notices == [("why.note", notice.key, notice.effect_id)]
    main(["why", "--url", sim.url, "--schema", "agents", "why_noter", "n1"])
    assert "declared with other args than it was sent with: nothing is sent" in capsys.readouterr().out
    h.stop()
    sim.settle()


def test_why_names_a_replacement_its_own_waiting_case_blocks(
    sim: Simulation, capsys: pytest.CaptureFixture[str]
) -> None:
    sim.table(flags).insert({"id": "r1", "n": 1})
    h = sim.start(rebooker, "r1")
    sim.advance(timedelta(minutes=2))
    assert h.describe().output == "BK-H1"

    sim.table(flags).update("r1", n=2)
    sim.advance(timedelta(minutes=2))
    d = h.describe()
    assert d.status == "waiting"
    ((eid, key),) = sim._query(
        "SELECT effect_id, key FROM effect_state WHERE action = 'why.book' AND args ->> 'hotel' = 'H1'"
    )
    whys = sorted(why for action, k, why in d.held_effects if (action, k) == ("why.book", key))
    assert [w.split(", which waits on ")[0] for w in whys] == [
        "held by a waiting run",
        "replaces a version its own waiting case holds",
    ]
    assert all("effect why.book" in w for w in whys)
    assert [(x.case_id, x.effect_id) for x in sim.client.held_by_wait(rebooker)] == [("r1", eid)]
    main(["why", "--url", sim.url, "--schema", "agents", "why_rebooker", "r1"])
    assert "replaces a version its own waiting case holds" in capsys.readouterr().out

    h.stop()
    sim.settle()


def test_why_says_a_timed_wait_is_the_decision_and_why_another_wait_holds(sim: Simulation) -> None:
    h = sim.start(napper, "z1")
    sim.settle()
    d = h.describe()
    assert d.status == "waiting" and d.sleeps_until is not None and d.accepted
    assert "a timed wait until" in str(d) and "accepted as the decision for now" in str(d)
    assert d.holds_because is None

    sim.table(flags).insert({"id": "z2", "n": 2})
    sim.start(holder, "z2")
    sim.settle()
    d = sim.describe(holder, "z2")
    assert d.status == "waiting" and d.sleeps_until is None
    assert d.holds_because is not None and "approval 'again'" in d.holds_because
    assert "holds what earlier runs declared: it also waits on approval" in str(d)


def test_why_lists_a_peek_and_marks_it_changed(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "k1", "n": 1})
    h = sim.start(peeker, "k1")
    sim.settle()
    assert [(k.split("/")[-1], changed) for k, changed in h.describe().peeks] == [("n", False)]
    sim.table(flags).update("k1", n=2)
    sim.settle()
    d = h.describe()
    assert (d.status, d.output) == ("live", 1)  # Not run again.
    assert [changed for _, changed in d.peeks] == [True]
    assert "depends on, does not react to" in str(d) and "(changed since the run)" in str(d)
    assert [(p[1], p[3]) for p in sim.peeked(peeker, changed=True)] == [("k1", True)]
