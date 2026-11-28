"""The rules of maintain, commit and end, on both engines.

A case is one stay of a row. `maintain` holds while declared, `commit` is a fact once sent, once for its
obligation (by default, the row across its stays), and `ctx.end` ends and keeps nothing by itself: a run that
ends while it maintains fails. A row leaving, or `stop`, undoes what is maintained and not committed, and
withdraws what is not sent.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Ctx, Workflow, action, view
from tests.scenarios.conftest import simulate

HOUR = timedelta(hours=1)


class Row(BaseModel):
    state: str


class Order(BaseModel):
    id: str


class Po(BaseModel):
    sku: str
    qty: int


class Stock(BaseModel):
    qty: int


class Note(BaseModel):
    id: str
    text: str


class Text(BaseModel):
    text: str


class Tier(BaseModel):
    id: str
    tier: str


class Level(BaseModel):
    tier: str


rows_a = view("rules.rows_a", key="id", row=Row)
rows_b = view("rules.rows_b", key="id", row=Row)
rows_c = view("rules.rows_c", key="id", row=Row)
rows_d = view("rules.rows_d", key="id", row=Row)
rows_e = view("rules.rows_e", key="id", row=Row)
rows_g = view("rules.rows_g", key="id", row=Stock)
rows_h = view("rules.rows_h", key="id", row=Text)
rows_t = view("rules.rows_t", key="id", row=Level)
rows_k = view("rules.rows_k", key="id", row=Row)
rows_p = view("rules.rows_p", key="id", row=Row)


@action("rules.release", key=("id",))
async def release(args: Order, idempotency_key: str) -> None: ...


@action("rules.hold", key=("id",), undo=release)
async def hold(args: Order, idempotency_key: str) -> None: ...


@action("rules.mail", key=("id",))
async def mail(args: Order, idempotency_key: str) -> None: ...


@action("rules.slow", key=("id",), settle=timedelta(hours=3))
async def slow(args: Order, idempotency_key: str) -> None: ...


@action("rules.po", key=("sku",))
async def po(args: Po, idempotency_key: str) -> None: ...


@action("rules.note", key=("id",))
async def note(args: Note, idempotency_key: str) -> None: ...


@action("rules.unset", key=("id",))
async def unset(args: Tier, idempotency_key: str) -> None: ...


@action("rules.edit", key=("id",))
async def edit(args: Tier, idempotency_key: str) -> None: ...


@action("rules.set", key=("id",), undo=unset, update=edit)
async def set_tier(args: Tier, idempotency_key: str) -> None: ...


# Maintains a hold and commits a mail while the row is "on" or "end", and ends on "end".
maintained = Workflow("rules.maintained", cases=rows_a, grace=timedelta(0))


@maintained.run
async def maintained_body(ctx: Ctx, row: Row) -> str:
    if row.state in ("on", "end", "bare_end"):
        ctx.maintain(hold, Order(id=ctx.key))
        ctx.commit(mail, Order(id=ctx.key))
    if row.state == "end":
        ctx.commit(hold, Order(id=ctx.key))
        return ctx.end("ended")
    if row.state == "bare_end":
        return ctx.end("ended")
    if row.state == "unwind":
        ctx.maintain(hold, Order(id=ctx.key))
        await ctx.undo()
        return ctx.end("unwound")
    return row.state


# Maintains a hold while the row is "on"; a row gone for less than an hour keeps its stay.
graced = Workflow("rules.graced", cases=rows_b, grace=HOUR)


@graced.run
async def graced_body(ctx: Ctx, row: Row) -> str:
    if row.state == "on":
        ctx.maintain(hold, Order(id=ctx.key))
    return row.state


# Commits an action with a 3 hour settle window while the row is "on".
withdrawn = Workflow("rules.withdrawn", cases=rows_c, grace=timedelta(0))


@withdrawn.run
async def withdrawn_body(ctx: Ctx, row: Row) -> str:
    if row.state == "on":
        ctx.commit(slow, Order(id=ctx.key))
    return row.state


# Maintains a hold while "flag", and commits it and ends on "confirm".
converted = Workflow("rules.converted", cases=rows_d, grace=timedelta(0))


@converted.run
async def converted_body(ctx: Ctx, row: Row) -> str:
    if row.state == "flag":
        ctx.maintain(hold, Order(id=ctx.key))
        return "flagged"
    if row.state == "confirm":
        await ctx.commit(hold, Order(id=ctx.key))
        return ctx.end("confirmed")
    return "clear"


# Maintains a hold that commits four hours after it confirmed.
after = Workflow("rules.after", cases=rows_e, grace=timedelta(0))


@after.run
async def after_body(ctx: Ctx, row: Row) -> str:
    ctx.maintain(hold, Order(id=ctx.key), commit_after=4 * HOUR)
    return row.state


# Orders stock for each dip of a SKU below its reorder point.
dips = Workflow("rules.dips", cases=rows_g, grace=timedelta(0))


@dips.run
async def dips_body(ctx: Ctx, row: Stock) -> str:
    await ctx.commit(po, Po(sku=ctx.key, qty=100 - row.qty), once_per="case")
    return "ordered"


# Commits a note with the row's text.
noted = Workflow("rules.noted", cases=rows_h, grace=timedelta(0))


@noted.run
async def noted_body(ctx: Ctx, row: Text) -> str:
    await ctx.commit(note, Note(id=ctx.key, text=row.text))
    return row.text


# Maintains the row's tier, changed in place through the action's update.
tiered = Workflow("rules.tiered", cases=rows_t, grace=timedelta(0))


@tiered.run
async def tiered_body(ctx: Ctx, row: Level) -> str:
    ctx.maintain(set_tier, Tier(id=ctx.key, tier=row.tier))
    return row.tier


# A child that maintains a hold while its row is "on", and a parent that ends without waiting for it.
kid = Workflow("rules.kid")


@kid.run
async def kid_body(ctx: Ctx, inp: dict) -> str:
    if ctx.rows(rows_k)[ctx.key].state == "on":
        ctx.maintain(hold, Order(id=ctx.key))
    return "watching"


parent = Workflow("rules.parent", children=[kid])


@parent.run
async def parent_body(ctx: Ctx, inp: dict) -> str:
    """Ends once its row in rules.rows_p says "done", whether or not its child has a result."""
    await ctx.first(
        ctx.child(kid, ctx.key, {}), ctx.rows(rows_p).until(ctx.key, lambda r: r.state == "done"), name="child_or_done"
    )
    return ctx.end("ended")


# A step that maintains, and one that commits.
stepped = Workflow("rules.stepped")


@stepped.step
async def maintain_in_step(ctx: Ctx, key: str) -> str:
    ctx.maintain(hold, Order(id=key))
    return "held"


@stepped.step
async def commit_in_step(ctx: Ctx, key: str) -> str:
    await ctx.commit(mail, Order(id=key))
    return "mailed"


@stepped.run
async def stepped_body(ctx: Ctx, inp: dict) -> str:
    fn = maintain_in_step if inp["maintain"] else commit_in_step
    return ctx.end(await ctx.step(fn, ctx.key))


class Due(BaseModel):
    at_ms: int


rows_s = view("rules.rows_s", key="id", row=Due)

# Holds once its deadline, taken from the row, has passed. It reads the timer's `fired` and never waits, so a
# deadline moved out withdraws the hold.
deadline = Workflow("rules.deadline", cases=rows_s, grace=timedelta(0))


@deadline.run
async def deadline_body(ctx: Ctx, row: Due) -> str:
    if ctx.sleep_until(datetime.fromtimestamp(row.at_ms / 1000, tz=UTC), name="due").fired:
        ctx.maintain(hold, Order(id=ctx.key))
        return "held"
    return "waiting"


class Bill(BaseModel):
    remind_ms: int
    suspend_ms: int


rows_u = view("rules.rows_u", key="id", row=Bill)
rows_f = view("rules.rows_f", key="id", row=Bill)
rows_v = view("rules.rows_v", key="id", row=Row)


def at_ms(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=UTC)


# Dunning in the awaited form: a reminder once its day comes, then a suspension once its own day comes. A run
# that waits only for time is the case's decision, so what it has not reached yet is withdrawn.
dunned = Workflow("rules.dunned", cases=rows_u, grace=timedelta(0))


@dunned.run
async def dunned_body(ctx: Ctx, bill: Bill) -> str:
    await ctx.sleep_until(at_ms(bill.remind_ms), name="remind")
    ctx.commit(mail, Order(id=ctx.key))
    await ctx.sleep_until(at_ms(bill.suspend_ms), name="suspend")
    ctx.maintain(hold, Order(id=ctx.key))
    return "suspended"


# The same schedule, reading each timer with `fired` and returning while it has not.
dunned_fired = Workflow("rules.dunned_fired", cases=rows_f, grace=timedelta(0))


@dunned_fired.run
async def dunned_fired_body(ctx: Ctx, bill: Bill) -> str:
    if not ctx.sleep_until(at_ms(bill.remind_ms), name="remind").fired:
        return "dunning"
    ctx.commit(mail, Order(id=ctx.key))
    if not ctx.sleep_until(at_ms(bill.suspend_ms), name="suspend").fired:
        return "dunning"
    ctx.maintain(hold, Order(id=ctx.key))
    return "suspended"


# Maintains a hold while its row is on, then sleeps for a month.
sleeper = Workflow("rules.sleeper", cases=rows_v, grace=timedelta(0))


@sleeper.run
async def sleeper_body(ctx: Ctx, row: Row) -> None:
    if row.state == "on":
        ctx.maintain(hold, Order(id=ctx.key))
    await ctx.sleep(timedelta(days=30), name="nap")


class Count(BaseModel):
    n: int


rows_w = view("rules.rows_w", key="id", row=Row)
counters = view("rules.counts", key="id", row=Count)


@action("rules.unbump", key=("sku",))
async def unbump(args: Po, idempotency_key: str) -> None: ...


@action("rules.bump", key=("sku",), undo=unbump)
async def bump(args: Po, idempotency_key: str) -> None: ...


# Peeks a counter and maintains one more than it: the counter is no premise, so the bump's confirmation and
# a change to the counter run nothing. Its row's state is a premise.
counter = Workflow("rules.counter", cases=rows_w, grace=timedelta(0))


@counter.run
async def counter_body(ctx: Ctx, row: Row) -> int:
    seen = ctx.rows(counters).peek(ctx.key)
    n = seen.n if seen else 0
    ctx.maintain(bump, Po(sku=ctx.key, qty=n + 1))
    return n


WORKFLOWS = [
    maintained,
    graced,
    withdrawn,
    converted,
    after,
    dips,
    noted,
    tiered,
    kid,
    parent,
    stepped,
    deadline,
    dunned,
    dunned_fired,
    sleeper,
    counter,
]
VIEWS = [
    rows_a,
    rows_b,
    rows_c,
    rows_d,
    rows_e,
    rows_g,
    rows_h,
    rows_t,
    rows_k,
    rows_p,
    rows_s,
    rows_u,
    rows_f,
    rows_v,
    rows_w,
    counters,
]
ACTIONS = [hold, release, mail, slow, po, note, set_tier, unset, edit, bump, unbump]


@pytest.fixture(scope="module")
def sim(engine: str) -> Iterator[Any]:
    with simulate(engine, *WORKFLOWS, actions=ACTIONS, views=VIEWS) as s:
        yield s


def done(sim: Any, a: Any, key: str) -> int:
    """How many times `a` succeeded for the business key `key`."""
    return len(
        [1 for args, _, ok in sim.action(a).log if ok and getattr(args, "id", getattr(args, "sku", None)) == key]
    )


def test_a_returned_value_is_the_current_outcome(sim: Any) -> None:
    """Rule 2: returning finishes nothing. The outcome is readable while the case lives."""
    sim.cases(maintained).insert({"id": "a1", "state": "off"})
    sim.settle()
    assert sim.outcome(maintained, "a1") == "off" and sim.result(maintained, "a1") is None
    sim.cases(maintained).update("a1", state="idle")
    sim.settle()
    assert sim.outcome(maintained, "a1") == "idle" and sim.result(maintained, "a1") is None


def test_departure_undoes_what_is_maintained_and_keeps_commits(sim: Any) -> None:
    """Rules 3, 4 and 7: the row leaving undoes the maintained hold. The committed mail stays."""
    sim.cases(maintained).insert({"id": "a2", "state": "on"})
    sim.settle()
    assert (done(sim, hold, "a2"), done(sim, mail, "a2")) == (1, 1)
    sim.cases(maintained).delete("a2")
    sim.settle()
    assert (done(sim, release, "a2"), done(sim, mail, "a2")) == (1, 1)


def test_maintained_again_is_done_again_and_committed_once(sim: Any) -> None:
    """Rules 3 and 4: a hold no longer declared is undone, and declared again is done again. The mail is
    sent once for the case."""
    sim.cases(maintained).insert({"id": "a3", "state": "on"})
    sim.settle()
    sim.cases(maintained).update("a3", state="off")
    sim.settle()
    assert done(sim, release, "a3") == 1
    sim.cases(maintained).update("a3", state="on")
    sim.settle()
    assert (done(sim, hold, "a3"), done(sim, release, "a3"), done(sim, mail, "a3")) == (2, 1, 1)


def test_ending_while_maintaining_fails_the_run(sim: Any) -> None:
    """Rule 6: ending keeps nothing by itself. A run that ends while it maintains the hold fails."""
    sim.cases(maintained).insert({"id": "a9", "state": "bare_end"})
    sim.settle()
    result = sim.result(maintained, "a9")
    assert result is not None and result.status == "failed" and "ending keeps nothing" in (result.error or "")
    sim.cases(maintained).delete("a9")
    sim.settle()


def test_end_keeps_what_the_ending_run_commits(sim: Any) -> None:
    """Rule 6: the hold the ending run commits stays after the row leaves."""
    sim.cases(maintained).insert({"id": "a4", "state": "end"})
    sim.settle()
    assert sim.result(maintained, "a4").output == "ended"
    sim.cases(maintained).delete("a4")
    sim.settle()
    assert (done(sim, hold, "a4"), done(sim, release, "a4")) == (1, 0)


def test_stop_ends_the_case_as_a_departure_does(sim: Any) -> None:
    """Rule 7: stop undoes the maintained hold and keeps the committed mail."""
    sim.cases(maintained).insert({"id": "a5", "state": "on"})
    sim.settle()
    sim.stop(maintained, "a5")
    sim.settle()
    assert (done(sim, release, "a5"), done(sim, mail, "a5")) == (1, 1)


def test_a_row_back_later_is_a_new_case(sim: Any) -> None:
    """Rule 1: a row that comes back after leaving starts a new case, which maintains afresh. Its commit is
    once for the row, so the mail is not sent again."""
    sim.cases(maintained).insert({"id": "a6", "state": "on"})
    sim.settle()
    sim.cases(maintained).delete("a6")
    sim.settle()
    sim.cases(maintained).insert({"id": "a6", "state": "on"})
    sim.settle()
    assert sim.stays(maintained, "a6") == ["a6", "a6~1"]
    assert (done(sim, hold, "a6"), done(sim, release, "a6"), done(sim, mail, "a6")) == (2, 1, 1)


def test_undo_undoes_what_is_maintained_and_not_committed(sim: Any) -> None:
    """Rule 9: ctx.undo undoes the case's maintained hold, newest first, and leaves the mail."""
    sim.cases(maintained).insert({"id": "a7", "state": "on"})
    sim.settle()
    sim.cases(maintained).update("a7", state="unwind")
    sim.settle()
    assert sim.result(maintained, "a7").output == "unwound"
    assert (done(sim, release, "a7"), done(sim, mail, "a7")) == (1, 1)


def test_a_row_back_within_grace_keeps_its_case(sim: Any) -> None:
    """Rule 1: a row back within grace resumes its case and nothing is undone. Gone longer, it ends."""
    sim.cases(graced).insert({"id": "b1", "state": "on"})
    sim.settle()
    sim.cases(graced).delete("b1")
    sim.settle()
    sim.cases(graced).insert({"id": "b1", "state": "on"})
    sim.settle()
    assert sim.stays(graced, "b1") == ["b1"] and done(sim, release, "b1") == 0
    sim.cases(graced).delete("b1")
    sim.advance(2 * HOUR)
    assert done(sim, release, "b1") == 1


def test_a_commit_dropped_inside_its_settle_window_is_withdrawn(sim: Any) -> None:
    """Rule 4: a commit no run declares before its settle window ends, or whose row leaves first, is never
    sent."""
    sim.cases(withdrawn).insert({"id": "c1", "state": "on"})
    sim.cases(withdrawn).insert({"id": "c2", "state": "on"})
    sim.settle()
    sim.cases(withdrawn).update("c1", state="off")
    sim.cases(withdrawn).delete("c2")
    sim.advance(timedelta(hours=4))
    assert (done(sim, slow, "c1"), done(sim, slow, "c2")) == (0, 0)


def test_commit_of_a_maintained_effect_sends_nothing(sim: Any) -> None:
    """Rule 4: committing what the case maintains converts it. It is not sent again, and stays after the
    row leaves."""
    sim.cases(converted).insert({"id": "d1", "state": "flag"})
    sim.settle()
    sim.cases(converted).update("d1", state="confirm")
    sim.settle()
    assert sim.result(converted, "d1").output == "confirmed"
    sim.cases(converted).delete("d1")
    sim.settle()
    assert (done(sim, hold, "d1"), done(sim, release, "d1")) == (1, 0)


def test_commit_after_commits_a_maintained_effect_in_time(sim: Any) -> None:
    """Rule 5: before its commit time a maintained effect is undone when its row leaves, after it stays."""
    sim.cases(after).insert({"id": "e1", "state": "on"})
    sim.cases(after).insert({"id": "e2", "state": "on"})
    sim.settle()
    sim.cases(after).delete("e1")
    sim.settle()
    sim.advance(5 * HOUR)
    sim.cases(after).delete("e2")
    sim.settle()
    assert (done(sim, release, "e1"), done(sim, release, "e2")) == (1, 0)


def test_each_dip_is_a_new_case_and_a_new_commit(sim: Any) -> None:
    """Rules 1 and 4: a SKU that dips twice orders twice, as each dip commits `once_per="case"`. The first
    order stands after its row leaves, and frees its key for the next dip."""
    sim.cases(dips).insert({"id": "sku1", "qty": 3})
    sim.settle()
    sim.cases(dips).delete("sku1")
    sim.settle()
    sim.cases(dips).insert({"id": "sku1", "qty": 3})
    sim.settle()
    assert done(sim, po, "sku1") == 2


def test_other_args_update_in_place(sim: Any) -> None:
    """Rule 3: maintaining the same key with other args goes through the action's update, and back to the
    first args updates again. The row leaving undoes the args in force."""
    sim.cases(tiered).insert({"id": "t1", "tier": "gold"})
    sim.settle()
    sim.cases(tiered).update("t1", tier="silver")
    sim.settle()
    sim.cases(tiered).update("t1", tier="gold")
    sim.settle()
    assert [a.tier for a, _, ok in sim.action(set_tier).log if ok and a.id == "t1"] == ["gold"]
    assert [a.tier for a, _, ok in sim.action(edit).log if ok and a.id == "t1"] == ["silver", "gold"]
    assert done(sim, unset, "t1") == 0
    sim.cases(tiered).delete("t1")
    sim.settle()
    assert [a.tier for a, _, ok in sim.action(unset).log if ok and a.id == "t1"] == ["gold"]


def test_a_parent_ending_keeps_only_what_its_child_still_maintains(sim: Any) -> None:
    """Rules 6 and 7: a parent that ends keeps what its child maintains, while the child maintains it. A
    stopped parent's child has its maintained effects undone."""
    sim.table(rows_k).insert({"id": "k1", "state": "on"})
    sim.table(rows_k).insert({"id": "k2", "state": "on"})
    sim.start(parent, "k1")
    sim.start(parent, "k2")
    sim.settle()
    assert (done(sim, hold, "k1"), done(sim, hold, "k2")) == (1, 1)
    sim.stop(parent, "k2")
    sim.table(rows_p).insert({"id": "k1", "state": "done"})
    sim.settle()
    assert sim.result(parent, "k1").output == "ended"
    assert done(sim, release, "k1") == 0
    sim.table(rows_k).update("k1", state="off")
    sim.settle()
    assert (done(sim, release, "k1"), done(sim, release, "k2")) == (1, 1)


def test_maintain_in_a_step_fails_the_run(sim: Any) -> None:
    """Rule 8: a step decides once. It may commit, and maintaining fails the run."""
    sim.start(stepped, "s1", {"maintain": True})
    sim.start(stepped, "s2", {"maintain": False})
    sim.settle()
    assert sim.result(stepped, "s1").status == "failed"
    assert sim.result(stepped, "s2").output == "mailed"


def test_a_commit_declared_again_with_new_args_is_a_notice(sim: Any) -> None:
    """Rule 4: a commit already sent is not sent again with new args. The engine records a notice, which the
    simulation treats as a failure."""
    sim.cases(noted).insert({"id": "h1", "text": "first"})
    sim.settle()
    sim.cases(noted).update("h1", text="second")
    with pytest.raises(AssertionError, match="other args"):
        sim.settle()
    assert done(sim, note, "h1") == 1
    sim.cases(noted).delete("h1")
    sim.settle()


def test_a_deadline_moved_out_withdraws_what_its_timer_guarded(sim: Any) -> None:
    """A body that reads a timer's `fired` finishes on every run: once the deadline passed it holds, and when
    the data moves the deadline out the next run declares no hold, which is undone."""
    now_ms = int(time.time() * 1000)
    sim.cases(deadline).insert({"id": "s1", "at_ms": now_ms - 3_600_000})
    sim.settle()
    assert (sim.outcome(deadline, "s1"), done(sim, hold, "s1")) == ("held", 1)
    sim.cases(deadline).update("s1", at_ms=now_ms + 30 * 24 * 3_600_000)
    sim.settle()
    assert sim.outcome(deadline, "s1") == "waiting"
    assert done(sim, release, "s1") == 1
    sim.cases(deadline).delete("s1")
    sim.settle()


def now_ms() -> int:
    return int(time.time() * 1000)


def until(sim: Any, ms: int) -> None:
    """Lets real time pass `ms` (epoch ms), then settles."""
    left = ms / 1000 - time.time()
    sim.advance(timedelta(seconds=max(left, 0) + 0.5) * sim.time_scale)


def counts(sim: Any, key: str) -> tuple[int, int, int]:
    """(reminders, suspensions, reinstatements) sent for `key`."""
    return done(sim, mail, key), done(sim, hold, key), done(sim, release, key)


def test_a_deadline_moved_later_lifts_what_the_wait_has_not_reached(sim: Any) -> None:
    """Finance moves the suspension from day 14 to day 45 after it was sent. The awaited body's re-run waits for
    the new day, is accepted as the decision, and the suspension is lifted. Nothing is suspended before the
    new day, it is suspended again then, and the reminder is not sent again. The body that reads `fired` and
    returns sends the same actions at each step."""
    t = now_ms()
    for wf, key in ((dunned, "u1"), (dunned_fired, "f1")):
        sim.cases(wf).insert({"id": key, "remind_ms": t - 7_200_000, "suspend_ms": t - 3_600_000})
    sim.settle()
    assert counts(sim, "u1") == counts(sim, "f1") == (1, 1, 0)
    assert sim.outcome(dunned, "u1") == "suspended"
    later = now_ms() + 30_000
    for wf, key in ((dunned, "u1"), (dunned_fired, "f1")):
        sim.cases(wf).update(key, suspend_ms=later)
    sim.settle()
    assert counts(sim, "u1") == counts(sim, "f1") == (1, 1, 1)
    assert now_ms() < later  # Nothing was suspended before the new day.
    until(sim, later)
    assert counts(sim, "u1") == counts(sim, "f1") == (1, 2, 1)
    for wf, key in ((dunned, "u1"), (dunned_fired, "f1")):
        sim.cases(wf).delete(key)
    sim.settle()


def test_a_deadline_moved_to_a_past_time_withdraws_nothing(sim: Any) -> None:
    """The re-run reads the moved timer absent and is pending on a timer already due, so it is no timed wait:
    it holds, its record makes the timer present, and the next run suspends. Nothing is withdrawn."""
    t = now_ms()
    sim.cases(dunned).insert({"id": "u2", "remind_ms": t - 3_600_000, "suspend_ms": t + 3_600_000})
    sim.settle()
    assert counts(sim, "u2") == (1, 0, 0)
    sim.cases(dunned).update("u2", suspend_ms=now_ms() - 1000)
    sim.settle()
    assert counts(sim, "u2") == (1, 1, 0)
    sim.cases(dunned).update("u2", remind_ms=now_ms() - 7_200_000)  # The reminder day moves: nothing changes.
    sim.settle()
    assert counts(sim, "u2") == (1, 1, 0)
    sim.cases(dunned).delete("u2")
    sim.settle()


def test_an_asker_asleep_on_a_timer_does_not_keep_an_undo_waiting(sim: Any) -> None:
    """A case that stops maintaining a hold and sleeps is decided by its sleeping run: the hold is undone at
    once, not when the month is up."""
    sim.cases(sleeper).insert({"id": "v1", "state": "on"})
    sim.settle()
    assert (done(sim, hold, "v1"), done(sim, release, "v1")) == (1, 0)
    sim.cases(sleeper).update("v1", state="off")
    sim.settle()
    assert (done(sim, hold, "v1"), done(sim, release, "v1")) == (1, 1)
    sim.cases(sleeper).delete("v1")
    sim.settle()


def runs_of(sim: Any, workflow: Any, case_id: str) -> int:
    if hasattr(sim, "_query"):
        return sim._query("SELECT count(*) FROM runs WHERE workflow = %s AND case_id = %s", [workflow.name, case_id])[
            0
        ][0]
    return len(sim.runtime.store.by_case.get((workflow.name, case_id), []))


def test_a_peek_of_what_the_case_writes_runs_once_per_outside_change(sim: Any) -> None:
    """The counter body: one run and one write. Neither the write's confirmation nor the counter it moves
    runs the case again; a change to a premise runs it once more, and it bumps once more."""
    sim.table(counters).insert({"id": "w1", "n": 0})
    sim.cases(counter).insert({"id": "w1", "state": "a"})
    sim.settle()
    assert [b.qty for b, _, ok in sim.action(bump).log if ok and b.sku == "w1"] == [1]
    ran = runs_of(sim, counter, "w1")
    sim.table(counters).update("w1", n=1)  # What the bump wrote.
    sim.settle()
    assert runs_of(sim, counter, "w1") == ran
    sim.cases(counter).update("w1", state="b")
    sim.settle()
    assert runs_of(sim, counter, "w1") == ran + 1
    assert [b.qty for b, _, ok in sim.action(bump).log if ok and b.sku == "w1"] == [1, 2]
    sim.cases(counter).delete("w1")
    sim.settle()
