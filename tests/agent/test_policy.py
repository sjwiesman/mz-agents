"""Policy: grants read from a view guard what a model reads and asks for, in memory."""

from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace
from typing import Any

from pydantic import BaseModel

from mz_workflows import App, Budget, Ctx, Rate, UsageError, Workflow, action, view
from mz_workflows.agents import Commit, Policy, Read, model, run_agent, withdraw
from mz_workflows.agents._policy import WITHDRAWN, WITHDRAWN_ANSWER
from mz_workflows.agents.testing import Turn, recorded, scripted
from mz_workflows.testing import run_step


class Request(BaseModel):
    user: str
    history: list[dict] = []


class Pay(BaseModel):
    salary: int


class Grant(BaseModel):
    permission: str


class Change(BaseModel):
    by: str
    worker: str
    salary: int


requests = view("t.requests", key="request_id", row=Request)
pay = view("t.pay", key="worker", row=Pay, description="A worker's pay.")
grants = view("t.grants", key="grant_id", row=Grant)
CAN = Policy(grants)


@action(
    "t.set_salary",
    key=("worker",),
    budget=Budget(rate=Rate(5, per=timedelta(hours=1))),
    description="Set a worker's salary.",
)
async def set_salary(args: Change, idempotency_key: str) -> None: ...


CAN.guard(set_salary, lambda change: CAN.permit(change.by, "Modify", change.worker))

MOVES: list[Any] = [None]
ASKED: list[dict] = []
LLM = model("llm.t", scripted(lambda turn: MOVES[0](turn), asked=ASKED, latest=True), version="t")
wf = Workflow("ask", cases=requests, grace=timedelta(0))


@wf.run
async def ask(ctx: Ctx, request: Request) -> dict:
    result = await run_agent(
        ctx,
        LLM,
        [*request.history, {"role": "user", "content": "go"}],
        name="agent",
        tools=[
            Read(pay, fields=("salary",), permit=lambda worker: CAN.permit(request.user, "View", worker)),
            Commit(
                set_salary,
                bind={"by": request.user},
                model_chooses_key=("worker",),
                check=CAN.check(lambda c: CAN.permit(request.user, "Modify", c.worker)),
            ),
        ],
    )
    return {"output": result.output, "messages": result.history.materialize()}


APP = App([wf], actions=[set_salary], observables=[LLM], views=[requests, pay, grants], code_version="t")


def play(moves: Any, *, granted: list[str], history: list[dict] | None = None) -> Any:
    MOVES[0] = moves
    ASKED.clear()
    request = Request(user="maria", history=history or [])
    rows = {
        requests: {"r-1": request},
        pay: {"w-ana": Pay(salary=98000), "w-bo": Pay(salary=151000)},
        grants: {g: Grant(permission=g.split("|")[1]) for g in granted},
    }
    return run_step(wf, request, rows=rows, answers={LLM: recorded(LLM)}, case_id="r-1", app=APP)


def reads_pay(turn: Turn) -> Any:
    if turn.number == 0:
        return [("pay", {"worker": "w-ana"}), ("pay", {"worker": "w-bo"})]
    return f"ana={turn.seen['pay']}"


def test_a_read_needs_its_grant_and_a_denied_row_is_not_read() -> None:
    run = play(reads_pay, granted=["maria|View|w-ana"])
    ana, bo = run.output["messages"][2]["content"]
    assert ana["content"] == '{"salary":98000}' and ana["permit"] == {"view": "t.grants", "key": "maria|View|w-ana"}
    assert bo["content"] == "no such row" and "permit" not in bo
    assert any(k.startswith("row:t.pay/w-ana/") for k in run.reads)
    assert not any(k.startswith("row:t.pay/w-bo/") for k in run.reads)  # Not a dependency of the run.
    assert any("maria%7CView%7Cw-bo" in k for k in run.reads)  # The missing grant is: it may arrive.


def test_asking_for_an_effect_needs_its_grant() -> None:
    def changes(turn: Turn) -> Any:
        if turn.number == 0:
            return [("set_salary", {"worker": "w-ana", "salary": 1})]
        return "refused" if "set_salary" in turn.errors else "asked"

    denied = play(changes, granted=["maria|View|w-ana"])
    assert denied.output["output"] == "refused" and denied.effects == []
    assert "not permitted" in denied.output["messages"][2]["content"][0]["content"]
    allowed = play(changes, granted=["maria|Modify|w-ana"])
    assert allowed.output["output"] == "asked" and [e.action for e in allowed.effects] == ["t.set_salary"]


def test_what_was_read_under_a_grant_is_withdrawn_when_the_grant_goes() -> None:
    first = play(reads_pay, granted=["maria|View|w-ana"])
    history = first.output["messages"]
    assert "98000" in str(history)

    def recalls(turn: Turn) -> Any:
        return "still there" if "98000" in str(turn.request["messages"]) else "gone"

    kept = play(recalls, granted=["maria|View|w-ana"], history=history)
    assert kept.output["output"] == "still there"

    gone = play(recalls, granted=[], history=history)
    assert gone.output["output"] == "gone" and "98000" not in str(ASKED)
    shown = ASKED[0]["messages"]
    assert shown[2]["content"][0]["content"] == WITHDRAWN and shown[2]["content"][0]["withdrawn"]
    assert shown[2]["content"][1]["content"] == "no such row"  # Never under a grant: left as it was.
    assert shown[3]["content"][0]["text"] == WITHDRAWN_ANSWER  # The answer that quoted it goes too.
    assert shown[0]["content"] == "go" and shown[-1]["content"] == "go"

    back = play(recalls, granted=["maria|View|w-ana"], history=gone.output["messages"])
    assert back.output["output"] == "gone"  # Withdrawn stays withdrawn: the model reads it again if it may.


def test_withdraw_fails_closed_for_a_policy_it_does_not_know() -> None:
    tagged = {"type": "tool_result", "tool_use_id": "c", "content": "secret", "permit": {"view": "x.y", "key": "k"}}
    out = withdraw(SimpleNamespace(views=()), [{"role": "user", "content": [tagged]}])  # ty: ignore[invalid-argument-type]
    assert out[0]["content"][0]["content"] == WITHDRAWN


def test_guard_is_the_actions_gate_check_and_a_policy_takes_a_view() -> None:
    import pytest

    assert set_salary._hold_while is not None
    with pytest.raises(UsageError, match="Policy takes a view"):
        Policy("hr.worker_authorization")  # ty: ignore[invalid-argument-type]
    assert CAN.permit("maria", "View", "w-ana").key == "maria|View|w-ana"


GONE = {"view": "x.revoked", "key": "maria|View|w-ana"}  # A grant withdraw cannot find: it reads as gone.


def read_salary(call: str = "c-1") -> list[dict]:
    return [
        {"role": "user", "content": "what does ana earn?"},
        {
            "role": "assistant",
            "content": [{"type": "tool_use", "id": call, "name": "pay", "input": {"worker": "w-ana"}}],
        },
        {
            "role": "user",
            "content": [{"type": "tool_result", "tool_use_id": call, "content": '{"salary":98000}', "permit": GONE}],
        },
    ]


def shown(messages: list[dict]) -> list[dict]:
    out = withdraw(SimpleNamespace(views=()), messages)  # ty: ignore[invalid-argument-type]
    assert "98000" not in str(out)
    uses = {b["id"] for m in out if isinstance(m["content"], list) for b in m["content"] if b.get("type") == "tool_use"}
    results = {
        b["tool_use_id"]
        for m in out
        if isinstance(m["content"], list)
        for b in m["content"]
        if b.get("type") == "tool_result"
    }
    assert uses == results  # Every tool_use still has its tool_result.
    return out


def test_a_later_final_result_is_withdrawn() -> None:
    final = {"type": "tool_use", "id": "c-2", "name": "final_result", "input": {"answer": "ana earns 98000"}}
    out = shown(
        [
            *read_salary(),
            {"role": "assistant", "content": [final]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "c-2", "content": "ok"}]},
        ]
    )
    assert out[3]["content"] == [
        {"type": "tool_use", "id": "c-2", "name": "final_result", "input": {"withdrawn": True}}
    ]
    assert out[4]["content"][0]["content"] == WITHDRAWN


def test_a_later_exchange_is_withdrawn_and_a_persons_message_stays() -> None:
    out = shown(
        [
            *read_salary(),
            {"role": "assistant", "content": [{"type": "text", "text": "98000"}]},
            {"role": "user", "content": "say it again?"},
            {"role": "assistant", "content": "as I said, 98000"},
            {"role": "user", "content": [{"type": "text", "text": "thanks"}]},
            {"role": "assistant", "content": [{"type": "text", "text": "it was 98000"}]},
        ]
    )
    assert out[4]["content"] == "say it again?" and out[6]["content"] == [{"type": "text", "text": "thanks"}]
    assert out[3]["content"][0]["text"] == WITHDRAWN_ANSWER and out[5]["content"] == WITHDRAWN_ANSWER
    assert out[7]["content"][0]["text"] == WITHDRAWN_ANSWER


def test_thinking_blocks_after_a_withdrawn_result_are_dropped() -> None:
    out = shown(
        [
            *read_salary(),
            {
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "ana earns 98000", "signature": "s"},
                    {"type": "redacted_thinking", "data": "98000"},
                    {"type": "text", "text": "done"},
                ],
            },
        ]
    )
    assert out[3]["content"] == [{"type": "text", "text": WITHDRAWN_ANSWER}]


def test_an_untagged_function_result_after_a_withdrawn_read_is_withdrawn() -> None:
    lookup = {"type": "tool_use", "id": "c-2", "name": "compare", "input": {"salary": 98000}}
    out = shown(
        [
            *read_salary(),
            {"role": "assistant", "content": [lookup]},
            {
                "role": "user",
                "content": [{"type": "tool_result", "tool_use_id": "c-2", "content": "98000 is above the band"}],
            },
        ]
    )
    assert out[4]["content"][0] == {
        "type": "tool_result",
        "tool_use_id": "c-2",
        "content": WITHDRAWN,
        "withdrawn": True,
    }


def test_policy_entries_describe_so_their_turns_can_be_reused() -> None:
    """Every entry the body builds describes into the loop's seed, capturing the user its checks close
    over: another user is another seed, and the same user the same one."""
    from mz_workflows.agents import Toolbox

    def entries(user: str) -> Toolbox:
        return Toolbox(
            [
                Read(pay, fields=("salary",), permit=lambda worker: CAN.permit(user, "View", worker)),
                Commit(
                    set_salary,
                    bind={"by": user},
                    model_chooses_key=("worker",),
                    check=CAN.check(lambda c: CAN.permit(user, "Modify", c.worker)),
                ),
            ]
        )

    assert entries("maria").describe() == entries("maria").describe()
    assert entries("maria").describe() != entries("ana").describe()
