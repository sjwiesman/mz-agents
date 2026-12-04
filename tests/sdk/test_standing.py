"""ctx.standing, ctx.retracting and ctx.keep: a body reads its own last decision, in memory."""

from __future__ import annotations

from datetime import timedelta

from pydantic import BaseModel

from mz_workflows import Ctx, Endpoint, NoDecision, UsageError, Workflow, action, view
from mz_workflows.testing import run_step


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


wf = Workflow("watch", cases=accounts, grace=timedelta(0))


@wf.step
async def nested(ctx: Ctx) -> None:
    ctx.keep()


@wf.step
async def undecided(ctx: Ctx) -> None:
    raise NoDecision("the step could not tell")


@wf.run
async def watch(ctx: Ctx, account: Account) -> dict:
    if account.note == "keep":
        return ctx.keep().output
    if account.note == "step":
        await ctx.step(nested)
    if account.note == "undecided":
        ctx.commit(notify, Notice(account_id=ctx.key))  # Declared before giving up: left as declared.
        raise NoDecision("could not tell")
    if account.note == "undecided step":
        await ctx.step(undecided)
    if account.note.startswith("peek"):
        request = ctx.approval("peek", show="x", queue="risk")
        answered = request.answered
        if account.note == "peek and ask":
            ctx.commit(notify, Notice(account_id=ctx.key))
            await request
        return {
            "answered": answered,
            "notified": ctx.outcome(notify, Notice(account_id=ctx.key), once_per="row") is not None,
        }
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


def test_a_body_that_raises_no_decision_keeps_what_stood() -> None:
    frozen = run(Account(risky=True), answers={freeze: None})
    for note in ("undecided", "undecided step"):
        kept = run(Account(risky=False, note=note), standing=frozen)
        assert kept.status == "done" and kept.output == frozen.output, note
        assert sorted(e.effect_id for e in kept.effects) == sorted(e.effect_id for e in frozen.effects), note
        assert any("no decision" in log.msg for log in kept.logs)

    first = run(Account(risky=False, note="undecided"))  # Nothing stood: what it declared itself is all.
    assert first.status == "done" and first.output is None and [e.action for e in first.effects] == ["bank.notify"]


def test_reading_whether_an_approval_is_answered_asks_nobody() -> None:
    unasked = run(Account(risky=False, note="peek"))
    assert unasked.status == "done" and unasked.requests == []
    assert unasked.output == {"answered": False, "notified": False}
    answered = run(Account(risky=False, note="peek and ask"), answers={"peek": "approved", notify: None})
    assert answered.output == {"answered": True, "notified": True}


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


held = Workflow("held", cases=accounts, grace=timedelta(0))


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
    """`run_step` checks every response as the runtime does (`verify_invoke`), so `declared` above
    already ran the verifier on an effect with a detail field. This pins the ID itself."""
    from mz_workflows.protocol.identity import effect_id, effect_key

    effect = declared(Account(risky=True, note="late twice"))
    args = {"account_id": "a-1", "tier": "gold"}
    assert effect.effect_id == effect_id("bank.hold", effect_key(["account_id"], args), args)


peek = Workflow("peek", cases=accounts, grace=timedelta(0))


@peek.run
async def peek_at(ctx: Ctx, account: Account) -> dict:
    handle = ctx.maintain(freeze, Freeze(account_id=ctx.key, why="risky"))
    return {"state": handle.state, "confirmed": handle.confirmed, "settled": handle.settled}


PEEK = Endpoint([peek], actions=[freeze, thaw], views=[accounts], code_version="t")


def test_a_handle_says_what_happened_without_waiting() -> None:
    def run_peek(**kwargs):
        account = Account(risky=True)
        return run_step(peek, account, rows={accounts: {"a-1": account}}, case_id="a-1", endpoint=PEEK, **kwargs)

    unsent = run_peek()
    assert unsent.status == "done"  # Reading the state does not wait.
    assert unsent.output == {"state": None, "confirmed": False, "settled": False}
    assert run_peek(answers={freeze: None}).output == {"state": "confirmed", "confirmed": True, "settled": True}
    failed = run_peek(answers={freeze: RuntimeError("declined")}).output
    assert failed == {"state": "failed", "confirmed": False, "settled": True}


def test_keep_leaves_out_what_failed_or_was_undone() -> None:
    frozen = run(Account(risky=True), answers={freeze: None})
    for dead in ("failed", "compensated"):
        frozen.stands["effects"][0]["state"] = dead
        kept = run(Account(risky=False, note="keep"), standing=frozen)
        assert [e.action for e in kept.effects] == ["bank.notify"], dead


def test_a_reworded_detail_field_is_the_same_effect_within_one_run() -> None:
    both = Workflow("both", cases=accounts, grace=timedelta(0))

    @both.run
    async def hold_then_commit(ctx: Ctx, account: Account) -> None:
        ctx.maintain(hold, Hold(account_id=ctx.key, tier="gold", reason="first wording"))
        ctx.commit(hold, Hold(account_id=ctx.key, tier="gold", reason="second wording"))
        if account.note == "other tier":
            ctx.commit(hold, Hold(account_id=ctx.key, tier="basic", reason="second wording"))

    endpoint = Endpoint([both], actions=[hold, unhold], views=[accounts], code_version="t")

    def go(note: str):
        account = Account(risky=True, note=note)
        return run_step(both, account, rows={accounts: {"a-1": account}}, case_id="a-1", endpoint=endpoint)

    assert go("").status == "done"
    other = go("other tier")
    assert other.status == "failed" and "committed twice in one run with different args" in other.error


def test_detail_must_name_args_fields_and_no_budget_partition() -> None:
    from datetime import timedelta

    import pytest

    from mz_workflows import Budget, Rate

    with pytest.raises(UsageError, match="not fields of its args"):
        action("bank.bad", key=("account_id",), detail=("nope",))(hold._fn).decl()
    with pytest.raises(UsageError, match="partition a budget"):
        action(
            "bank.bad",
            key=("account_id",),
            detail=("tier",),
            budget=Budget(per=("tier",), rate=Rate(1, per=timedelta(hours=1))),
        )(hold._fn)
