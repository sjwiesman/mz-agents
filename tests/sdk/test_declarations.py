"""What declarations put in the manifest, and the virtual workflows the endpoint derives."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import Action, Budget, Ctx, Endpoint, Rate, UsageError, Workflow, action, observable, view
from mz_workflows.protocol import InvokeRequest, InvokeResponse, Snapshot
from mz_workflows.protocol.keys import input_key
from mz_workflows.sdk.invoke import handle_invoke


class Args(BaseModel):
    id: str
    amount: int = 0


wf = Workflow("w")


@action("g.ping", key=("id",), budget=Budget(rate=Rate(2, per=timedelta(seconds=4))))
def ping(args: Args, idempotency_key: str) -> None: ...


@action("g.pay", key=("id",), budget=Budget(value=lambda a: a.amount, value_limit=250, window=timedelta(hours=1)))
def pay(args: Args, idempotency_key: str) -> None: ...


@pay.hold_while
def bank_down(ctx: Ctx, args: Args) -> bool:
    return False


@wf.run
def go(ctx: Ctx, inp: dict) -> object:
    ctx.commit(ping, Args(id=ctx.key))
    return ctx.end(None)


live = Workflow("live")


@live.run
def stay(ctx: Ctx, inp: dict) -> str:
    return "watching"


ENDPOINT = Endpoint([wf, live], actions=[ping, pay], code_version="v")


def test_budgets_in_the_manifest() -> None:
    budgets = {a.name: a.budget("budget") for a in ENDPOINT.manifest().actions}
    ping_budget, pay_budget = budgets["g.ping"], budgets["g.pay"]
    assert ping_budget is not None and pay_budget is not None
    assert (ping_budget.rate_count, ping_budget.rate_ms) == (2, 4000)
    assert (pay_budget.value_limit, pay_budget.value_ms) == (250, 3_600_000)
    assert ping_budget.per == [] and ping_budget.on_exceed == "wait"


class Refund(BaseModel):
    order_id: str
    customer_id: str
    amount: int


def test_several_named_partitioned_budgets_in_the_manifest() -> None:
    @action(
        "g.refund",
        key=("order_id",),
        budget=[
            Budget(rate=Rate(100, per=timedelta(minutes=1)), name="global"),
            Budget(per=("customer_id",), rate=Rate(3, per=timedelta(days=30)), on_exceed="fail"),
            Budget(per=["customer_id"], value=lambda r: r.amount, value_limit=500, count_undone=True),
        ],
    )
    def refund(args: Refund, idempotency_key: str) -> None: ...

    (decl,) = Endpoint([], actions=[refund], code_version="v").manifest().actions
    assert [b.name for b in decl.budgets] == ["global", "budget2", "budget3"]
    per_customer, budget3 = decl.budget("budget2"), decl.budget("budget3")
    assert per_customer is not None and budget3 is not None
    assert per_customer.per == ["customer_id"] and per_customer.on_exceed == "fail"
    assert per_customer.rate_ms == 30 * 24 * 3_600_000
    assert budget3.count_undone and budget3.value_limit == 500


def test_budget_declarations_are_checked() -> None:
    with pytest.raises(UsageError, match="needs rate="):
        Budget()
    with pytest.raises(UsageError, match="on_exceed"):
        Budget(rate=Rate(1, per=timedelta(seconds=1)), on_exceed="drop")  # ty: ignore[invalid-argument-type]
    with pytest.raises(UsageError, match="tuple of args fields"):
        Budget(rate=Rate(1, per=timedelta(seconds=1)), per="customer_id")
    with pytest.raises(UsageError, match="unique"):
        action("g.x", key=("order_id",), budget=[Budget(rate=Rate(1, per=timedelta(seconds=1)), name="a")] * 2)(
            lambda args, k: None
        )


def test_a_budget_per_field_must_be_an_args_field() -> None:
    @action("g.bad", key=("order_id",), budget=Budget(per=("tenant",), rate=Rate(1, per=timedelta(seconds=1))))
    def bad(args: Refund, idempotency_key: str) -> None: ...

    with pytest.raises(ValueError, match="per 'tenant'"):
        Endpoint([], actions=[bad], code_version="v").manifest()


def test_a_manifest_with_the_single_budget_of_earlier_versions_still_parses() -> None:
    from mz_workflows.protocol import ActionDecl

    decl = ActionDecl.model_validate(
        {
            "name": "a",
            "key": ["id"],
            "args_schema": {"type": "object"},
            "idempotency": {"kind": "not_idempotent"},
            "budget": {"rate_count": 2, "rate_ms": 1000},
        }
    )
    assert [(b.name, b.rate_count, b.per) for b in decl.budgets] == [("budget", 2, [])]


def test_checks_are_virtual_workflows() -> None:
    workflows = {w.name: w for w in ENDPOINT.manifest().workflows}
    check = workflows["hold:g.pay"].check
    assert check is not None and check.kind == "hold"


def test_a_check_may_only_read() -> None:
    @action("x.do", key=("id",))
    def do(args: dict, key: str) -> None: ...

    @observable("x.judge", version="1")
    async def judge(question: str) -> bool:
        raise NotImplementedError

    @do.hold_while
    async def sneaky(ctx: Ctx, args: dict) -> bool:
        await ctx.observe(judge, "is it safe?")
        return False

    w = Workflow("w")
    w.run(lambda ctx, inp: None)
    ep = Endpoint([w], actions=[do], observables=[judge], code_version="v")
    req = InvokeRequest(
        protocol=1,
        invocation_id=str(uuid.uuid4()),
        round=1,
        code_version="v",
        workflow="hold:x.do",
        case_id="e1",
        reason="t",
        read_at=0,
        snapshot=Snapshot(values={input_key("hold:x.do", "e1"): {"effect_id": "e1", "args": {"id": 1}}}),
    )
    res = handle_invoke(ep, req)
    assert res.status == "failed" and res.error is not None and "may only read" in res.error.message


def test_a_check_may_not_wait_on_a_row() -> None:
    @action("x.do", key=("id",))
    def do(args: dict, key: str) -> None: ...

    class Health(BaseModel):
        ok: bool

    health = view("x.health", key="name", row=Health)

    @do.hold_while
    async def waits(ctx: Ctx, args: dict) -> bool:
        await ctx.rows(health).until("bank", lambda h: h.ok)
        return False

    w = Workflow("w")
    w.run(lambda ctx, inp: None)
    ep = Endpoint([w], actions=[do], views=[health], code_version="v")
    req = InvokeRequest(
        protocol=1,
        invocation_id=str(uuid.uuid4()),
        round=1,
        code_version="v",
        workflow="hold:x.do",
        case_id="e1",
        reason="t",
        read_at=0,
        snapshot=Snapshot(values={input_key("hold:x.do", "e1"): {"effect_id": "e1", "args": {"id": 1}}}),
    )
    res = handle_invoke(ep, req)
    assert res.status == "failed" and res.error is not None and "may only read" in res.error.message


def test_a_step_must_be_a_function() -> None:
    class Choose:
        async def __call__(self, ctx: Ctx) -> None: ...

    w = Workflow("w")
    with pytest.raises(UsageError, match="takes a function"):
        w.step(Choose())


def test_removed_surface() -> None:
    assert not hasattr(Action, "confirm_when") and not hasattr(Workflow, "on_effect_failed")
    assert not any(hasattr(Workflow, n) for n in ("view", "step_named", "root"))
    assert not any(hasattr(Ctx, n) for n in ("finish", "case"))


def test_two_bodies_rejected() -> None:
    w = Workflow("twice")
    w.run(lambda ctx, inp: None)
    w.run(lambda ctx, inp: None)
    with pytest.raises(UsageError, match="exactly one"):
        Endpoint([w], code_version="v")
    with pytest.raises(UsageError, match="exactly one"):
        Endpoint([Workflow("none")], code_version="v")


def test_only_end_finishes_the_case() -> None:
    def invoke(ep: Endpoint, workflow: str) -> InvokeResponse:
        absent: list[str] = []
        while True:
            req = InvokeRequest(
                protocol=1,
                invocation_id=str(uuid.uuid4()),
                round=1,
                code_version="v",
                workflow=workflow,
                case_id="c",
                reason="t",
                read_at=0,
                snapshot=Snapshot(
                    values={
                        input_key(workflow, "c"): {"effect_id": "e", "args": {"id": "c"}},
                        "outcome:" + "0" * 32: None,
                    },
                    absent=absent,
                ),
            )
            res = handle_invoke(ep, req)
            if res.status != "needs":
                return res
            absent += res.missing

    res = invoke(ENDPOINT, "w")
    assert res.status == "done" and res.finished
    returned = invoke(ENDPOINT, "live")
    assert (returned.status, returned.output, returned.finished) == ("done", "watching", False)
    assert invoke(ENDPOINT, "hold:g.pay").finished is False  # A check re-runs for as long as its case exists.


class Row(BaseModel):
    id: str


def test_grace_is_required_with_cases() -> None:
    rows = view("s.rows", key="id", row=Row)
    with pytest.raises(UsageError, match="cases= needs grace="):
        Workflow("departs", cases=rows)
    assert Workflow("departs", cases=rows, grace=timedelta(0)).grace == timedelta(0)
    assert Workflow("departs", cases=rows, grace=timedelta(minutes=5)).grace == timedelta(minutes=5)
    with pytest.raises(UsageError, match="grace= needs cases="):
        Workflow("started", grace=timedelta(minutes=5))
    with pytest.raises(UsageError, match="must not be negative"):
        Workflow("departs", cases=rows, grace=timedelta(seconds=-1))
