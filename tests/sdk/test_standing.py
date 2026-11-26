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


# detail=: args fields an effect carries that are no part of its identity.


class Hold(BaseModel):
    account_id: str
    tier: str
    reason: str


@action("bank.unhold", key=("account_id",))
async def unhold(args: Hold, idempotency_key: str) -> None: ...


@action("bank.hold", key=("account_id",), undo=unhold, detail=("reason",))
async def hold(args: Hold, idempotency_key: str) -> None: ...


held = Workflow("held", cases=accounts)


@held.run
async def hold_it(ctx: Ctx, account: Account) -> None:
    ctx.maintain(hold, Hold(account_id=ctx.key, tier="gold" if account.risky else "basic", reason=account.note))


HELD = Endpoint([held], actions=[hold, unhold], views=[accounts], code_version="t")


def declared(account: Account):
    run = run_step(held, account, rows={accounts: {"a-1": account}}, case_id="a-1", endpoint=HELD)
    (effect,) = run.effects
    return effect


def test_detail_fields_are_carried_and_are_no_part_of_the_id() -> None:
    first, reworded = declared(Account(risky=True, note="late twice")), declared(Account(risky=True, note="two late"))
    assert first.effect_id == reworded.effect_id and first.key == reworded.key
    assert (first.args.reason, reworded.args.reason) == ("late twice", "two late")
    assert declared(Account(risky=False, note="late twice")).effect_id != first.effect_id  # `tier` is identity.


def test_the_manifest_carries_detail_and_a_key_field_cannot_be_detail() -> None:
    import pytest

    assert hold.decl().detail == ["reason"] and unhold.decl().detail == []
    with pytest.raises(UsageError, match="key fields and cannot be detail"):
        action("bank.bad", key=("account_id",), detail=("account_id",))(lambda args, key: None)
    with pytest.raises(UsageError, match="takes a tuple"):
        action("bank.bad", key=("account_id",), detail="reason")(lambda args, key: None)


def test_the_runtime_verifies_an_id_without_its_detail_fields() -> None:
    from mz_agents.protocol.identity import effect_id, effect_key

    effect = declared(Account(risky=True, note="late twice"))
    args = {"account_id": "a-1", "tier": "gold"}
    assert effect.effect_id == effect_id("bank.hold", effect_key(["account_id"], args), args)


def test_confirmed_says_whether_handles_stand_and_happened() -> None:
    from mz_agents.sdk import Standing, StandingEffect

    def effect(effect_id: str, state: str | None) -> StandingEffect:
        return StandingEffect("bank.freeze", '["a-1"]', {}, "maintain", state, effect_id)

    standing = Standing(None, (effect("e1", "confirmed"), effect("e2", None), effect("e3", "failed")))
    assert standing.confirmed([effect("e1", None)])  # A handle is matched by its effect ID.
    assert not standing.confirmed([effect("e1", None), effect("e2", None)])  # Not sent yet.
    assert not standing.confirmed([effect("e3", None)]) and not standing.confirmed([effect("e9", None)])
    assert standing.confirmed([])
    assert not Standing().confirmed([effect("e1", None)])  # Nothing stands before a done run.
