"""ctx.standing, ctx.retracting and ctx.keep: a body reads its own last decision, in memory."""

from __future__ import annotations

from pydantic import BaseModel

from mz_agents.sdk import Ctx, Endpoint, UsageError, Workflow, action, view
from mz_agents.testing import run_step


class Account(BaseModel):
    risky: bool
    note: str = ""


class Freeze(BaseModel):
    account_id: str
    why: str


class Notice(BaseModel):
    account_id: str


accounts = view("bank.accounts", key="account_id", row=Account)


@action("bank.thaw", key=("account_id",))
async def thaw(args: Freeze, idempotency_key: str) -> None: ...


@action("bank.freeze", key=("account_id",), undo=thaw)
async def freeze(args: Freeze, idempotency_key: str) -> None: ...


@action("bank.notify", key=("account_id",))
async def notify(args: Notice, idempotency_key: str) -> None: ...


wf = Workflow("watch", cases=accounts)


@wf.step
async def nested(ctx: Ctx) -> None:
    ctx.keep()


@wf.run
async def watch(ctx: Ctx, account: Account) -> dict:
    if account.note == "keep":
        return ctx.keep().output
    if account.note == "step":
        await ctx.step(nested)
    if account.risky:
        ctx.maintain(freeze, Freeze(account_id=ctx.key, why="risky"))
        ctx.commit(notify, Notice(account_id=ctx.key))
    dropped = [e for e in ctx.retracting() if e.happened]
    if dropped:
        decision = await ctx.approval("thaw", show=[e.args.why for e in dropped], queue="risk")
        if decision.outcome != "approved":
            ctx.keep(dropped)
    return {"risky": account.risky, "standing": [e.action for e in ctx.standing().effects]}


ENDPOINT = Endpoint([wf], actions=[freeze, thaw, notify], views=[accounts], code_version="t")


def run(account: Account, **kwargs):
    return run_step(wf, account, rows={accounts: {"a-1": account}}, case_id="a-1", endpoint=ENDPOINT, **kwargs)


def test_nothing_stands_before_a_done_run() -> None:
    first = run(Account(risky=True))
    assert first.output == {"risky": True, "standing": []}
    assert [e.action for e in first.effects] == ["bank.freeze", "bank.notify"]


def test_standing_lists_what_the_last_done_run_declared() -> None:
    first = run(Account(risky=True), answers={freeze: None})
    again = run(Account(risky=True), standing=first)
    assert again.output["standing"] == ["bank.freeze", "bank.notify"]
    states = {e["action"]: (e["mode"], e["state"]) for e in first.stands["effects"]}
    assert states == {"bank.freeze": ("maintain", "confirmed"), "bank.notify": ("commit", None)}


def test_a_retraction_waits_for_a_person_and_is_kept_unless_approved() -> None:
    frozen = run(Account(risky=True), answers={freeze: None})
    waiting = run(Account(risky=False), standing=frozen)
    assert waiting.status == "pending" and waiting.effects == []
    assert [(r.name, r.detail) for r in waiting.requests] == [("thaw", ["risky"])]

    thawed = run(Account(risky=False), standing=frozen, answers={"thaw": "approved"})
    assert thawed.status == "done" and thawed.effects == []

    kept = run(Account(risky=False), standing=frozen, answers={"thaw": "rejected"})
    assert kept.output["risky"] is False
    assert [(e.action, e.effect_id) for e in kept.effects] == [("bank.freeze", frozen.effects[0].effect_id)]


def test_an_unsent_effect_is_dropped_without_asking() -> None:
    declared = run(Account(risky=True))  # The freeze was declared and never sent.
    calm = run(Account(risky=False), standing=declared)
    assert calm.status == "done" and calm.effects == [] and calm.requests == []


def test_keep_declares_what_stood_and_returns_its_output() -> None:
    frozen = run(Account(risky=True), answers={freeze: None})
    kept = run(Account(risky=False, note="keep"), standing=frozen)
    assert kept.output == frozen.output
    assert [(e.action, e.effect_id) for e in kept.effects] == [(e.action, e.effect_id) for e in frozen.effects]
    declared = [{k: v for k, v in e.items() if k != "state"} for e in frozen.stands["effects"]]
    assert [{k: v for k, v in e.items() if k != "state"} for e in kept.stands["effects"]] == declared  # Unchanged.

    nothing = run(Account(risky=False, note="keep"))
    assert nothing.output is None and nothing.effects == []


def test_keep_is_refused_in_a_step() -> None:
    failed = run(Account(risky=False, note="step"))
    assert failed.status == "failed" and UsageError.__name__ in failed.error and "ctx.keep" in failed.error
