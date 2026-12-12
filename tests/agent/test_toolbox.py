"""mz_workflows.agents in memory: entries, the toolbox and run_agent, with a scripted model and no engine."""

from __future__ import annotations

from datetime import timedelta
from typing import Annotated, Any, Literal

import pytest
from pydantic import BaseModel, Field

from mz_workflows import (
    App,
    Budget,
    Ctx,
    Decision,
    Idempotent,
    PermanentError,
    Rate,
    ReplayCtx,
    UsageError,
    Workflow,
    action,
    observable,
    view,
)
from mz_workflows.agents import (
    Approval,
    Commit,
    Function,
    Maintain,
    Observe,
    Peek,
    Read,
    Refused,
    Toolbox,
    model,
    run_agent,
)
from mz_workflows.agents.testing import Turn, recorded, scripted
from mz_workflows.testing import run_step

ONCE = Idempotent(ttl=timedelta(hours=1))


class Invoice(BaseModel):
    vendor_id: str
    po_id: str
    qty: int


class PurchaseOrder(BaseModel):
    qty: int
    owner: str = "ops"
    rush: bool = False


class Receipt(BaseModel):
    received_qty: int


class Verdict(BaseModel):
    decision: Literal["approve", "hold"]
    reason: str


class Hold(BaseModel):
    invoice_id: str
    reason: str = Field(description="Why payment is held.")


class Email(BaseModel):
    invoice_id: str
    vendor_id: str
    to: str
    body: str


class Note(BaseModel):
    invoice_id: str
    topic: str
    text: str


invoices = view("ap.open_invoices", key="invoice_id", row=Invoice)
orders = view("ap.purchase_orders", key="po_id", row=PurchaseOrder, description="A purchase order.")
receipts = view("ap.receipts", key="po_id", row=Receipt, description="Goods received against a purchase order.")


@observable("vendor.directory", description="A vendor's contact address.")
async def directory(vendor_id: str, region: str = "us") -> str:
    if vendor_id == "V-bad":
        raise PermanentError("directory: secret-internal-host refused")
    return f"ar@{vendor_id.lower()}.example/{region}"


@action("payments.release", key=("invoice_id",), idempotency=ONCE)
async def release(args: Hold, idempotency_key: str) -> None: ...


@action("payments.retitle", key=("invoice_id",), idempotency=ONCE)
async def retitle(args: Hold, idempotency_key: str) -> None: ...


@action(
    "payments.hold",
    key=("invoice_id",),
    idempotency=ONCE,
    undo=release,
    update=retitle,
    description="Hold payment of this invoice.",
)
async def hold(args: Hold, idempotency_key: str) -> None: ...


@action("vendor.email", key=("invoice_id",), idempotency=ONCE, description="Email the vendor about this invoice.")
async def email(args: Email, idempotency_key: str) -> None: ...


@action(
    "notes.add",
    key=("invoice_id", "topic"),
    idempotency=ONCE,
    budget=Budget(rate=Rate(5, per=timedelta(hours=1))),
    description="Add a note to the invoice.",
)
async def note(args: Note, idempotency_key: str) -> None: ...


@action("notes.plain", key=("invoice_id", "topic"), idempotency=ONCE, description="A note with no budget.")
async def plain_note(args: Note, idempotency_key: str) -> None: ...


@action("payments.flag", key=("invoice_id",), idempotency=ONCE, undo=release, description="Flag the invoice.")
async def flag(args: Hold, idempotency_key: str) -> None: ...


class Credit(BaseModel):
    invoice_id: str
    cents: int
    reason: str = ""


@action(
    "payments.credit",
    key=("invoice_id",),
    idempotency=ONCE,
    detail=("reason",),
    description="Credit the vendor against this invoice.",
)
async def credit(args: Credit, idempotency_key: str) -> None: ...


@observable("vendor.quote", description="A quote for some units.")
async def quote(units: Annotated[int, Field(gt=0)]) -> int:
    return units * 100


ASKED: list[dict] = []
MOVES: list[Any] = [None]  # The script the model plays, set by each test.
LLM = model("llm.clerk", scripted(lambda turn: MOVES[0](turn), asked=ASKED), version="t")
ENTRIES: list[Any] = [None]  # (ctx, inv) -> the entries, set by each test.
OPTIONS: dict[str, Any] = {}

wf = Workflow("review", cases=invoices, grace=timedelta(0))


@wf.step
async def decided_once(ctx: Ctx, inv: Invoice) -> Any:
    return (await run_agent(ctx, LLM, "decide", name="agent", tools=ENTRIES[0](ctx, inv), **OPTIONS)).output


@wf.run
async def review(ctx: Ctx, inv: Invoice) -> Any:
    if OPTIONS.get("in_step"):
        OPTIONS.pop("in_step")
        try:
            return await ctx.step(decided_once, inv)
        finally:
            OPTIONS["in_step"] = True
    result = await run_agent(ctx, LLM, f"invoice={ctx.key}", name="agent", tools=ENTRIES[0](ctx, inv), **OPTIONS)
    return {"output": result.output, "completed": result.completed, "turns": result.turns, "usage": result.usage}


APP = App(
    [wf],
    actions=[hold, release, retitle, email, note, plain_note, flag, credit],
    observables=[LLM, directory, quote],
    views=[invoices, orders, receipts],
    code_version="t",
)

INVOICE = Invoice(vendor_id="V-1", po_id="PO-2", qty=10)


def default_entries(ctx: Ctx, inv: Invoice) -> list[Any]:
    return [
        Read(orders, fields=("qty", "rush")),
        Read(receipts, fields=("received_qty",), missing={"received_qty": 0}),
        directory,
        Maintain(hold, bind={"invoice_id": ctx.key}, name="hold_payment"),
        Commit(email, bind={"invoice_id": ctx.key, "vendor_id": inv.vendor_id}, approval="ap", name="email_vendor"),
    ]


@pytest.fixture(autouse=True)
def fresh() -> None:
    ASKED.clear()
    OPTIONS.clear()
    ENTRIES[0] = default_entries


def answering(run: Any, answers: dict | None) -> Any:
    """Runs `run(answers)` and answers what it asks. A key ending in `:` names the approvals whose
    name starts with it, and its value lists the answers to give them, one per distinct request in
    the order they are asked: approvals are named by their tool, key and a digest of what they ask.
    Any other key is an exact name or an answer key of `run_step`."""
    given: dict = {}
    queues: dict[str, list] = {}
    for k, v in (answers or {}).items():
        if isinstance(k, str) and k.endswith(":"):
            queues[k] = list(v)
        else:
            given[k] = v
    while True:
        result = run(given)
        new = False
        for r in result.requests:
            prefix = next((p for p in queues if r.kind == "person" and r.name.startswith(p)), None)
            if prefix is not None and r.name not in given and queues[prefix]:
                given[r.name] = queues[prefix].pop(0)
                new = True
        if not new:
            return result


def play(moves: Any, *, received: int | None = 6, answers: dict | None = None, llm: Any = None) -> Any:
    MOVES[0] = moves
    rows: dict = {
        invoices: {"INV-2": INVOICE},
        orders: {"PO-2": PurchaseOrder(qty=10)},
        receipts: {} if received is None else {"PO-2": Receipt(received_qty=received)},
    }
    base = {LLM: llm or recorded(LLM), directory: recorded(directory)}
    return answering(
        lambda given: run_step(wf, INVOICE, rows=rows, answers={**base, **given}, case_id="INV-2", app=APP),
        answers,
    )


def clerk(turn: Turn) -> Any:
    """Looks up, holds on a short delivery and emails the vendor, else approves."""
    if "receipts" not in turn.seen:
        return [("purchase_orders", {"po_id": "PO-2"}), ("receipts", {"po_id": "PO-2"})]
    ordered, got = turn.seen["purchase_orders"]["qty"], turn.seen["receipts"]["received_qty"]
    if got >= ordered:
        return "approve"
    if "hold_payment" not in turn.seen:
        return [("hold_payment", {"reason": f"received {got} of {ordered}"})]
    if "email_vendor" not in turn.seen:
        return [("email_vendor", {"to": "ar@acme.example", "body": "credit note please"})]
    return "hold"


def test_specs_hide_what_the_case_binds() -> None:
    kit = Toolbox(
        [
            Read(orders, fields=("qty", "owner", "rush")),
            Read(receipts, key="PO-2", fields=("received_qty",)),
            directory,
            Observe(directory, bind={"region": "eu"}, name="eu_directory"),
            Maintain(hold, bind={"invoice_id": "INV-2"}),
            Commit(note, bind={"invoice_id": "INV-2"}, model_chooses_key=("topic",)),
        ]
    )
    specs = {s["name"]: s for s in kit.specs()}
    assert list(specs) == [
        "purchase_orders", "receipts", "directory", "eu_directory", "hold", "note",
    ]  # fmt: skip
    assert specs["purchase_orders"]["input_schema"]["required"] == ["po_id"]
    assert specs["receipts"]["input_schema"]["properties"] == {}
    assert set(specs["directory"]["input_schema"]["properties"]) == {"vendor_id", "region"}
    assert specs["directory"]["input_schema"]["required"] == ["vendor_id"]
    assert set(specs["eu_directory"]["input_schema"]["properties"]) == {"vendor_id"}
    held = specs["hold"]
    assert set(held["input_schema"]["properties"]) == {"reason"}
    assert held["input_schema"]["properties"]["reason"]["description"] == "Why payment is held."
    assert held["description"].startswith("Hold payment of this invoice. Call once.")
    assert "not taken back" in specs["note"]["description"]
    assert set(specs["note"]["input_schema"]["properties"]) == {"topic", "text"}
    assert kit.specs() == kit.specs()


@pytest.mark.parametrize(
    ("build", "match"),
    [
        (lambda: Toolbox([orders]), "a bare view is not an entry"),
        (lambda: Toolbox([hold]), "a bare action is not an entry"),
        (lambda: Read(invoices, fields=("vendor_id",)), "no description"),
        (lambda: Read(orders, fields=("nope",)), "not fields of PurchaseOrder"),
        (lambda: Maintain(hold), "key fields \\['invoice_id'\\] are not bound"),
        (lambda: Maintain(hold, bind={"invoice": 1}), "not fields of Hold"),
        (lambda: Maintain(email, bind={"invoice_id": "i"}), "declares no undo="),
        (lambda: Commit(plain_note, bind={"invoice_id": "i"}, model_chooses_key=("topic",)), "must declare a budget="),
        (lambda: Commit(note, bind={"invoice_id": "i"}), "key fields \\['topic'\\] are not bound"),
        (lambda: Toolbox([directory, Observe(directory)]), "two entries are named"),
        (lambda: Observe(directory, bind={"zone": 1}), "not parameters of the observable"),
        (lambda: Toolbox([lambda r, bound, state: None]), "no description"),
        (lambda: Toolbox([lambda ctx: None]), "fn\\(r, bound, state"),
    ],
)
def test_author_mistakes_are_usage_errors(build: Any, match: str) -> None:
    with pytest.raises(UsageError, match=match):
        build()


def test_maintain_lets_a_model_choose_an_identity_field() -> None:
    assert Maintain(flag, bind={"invoice_id": "i"}).chosen == ["reason"]
    assert Maintain(flag, bind={"invoice_id": "i", "reason": "fixed"}).chosen == []


def test_effects_are_declared_when_the_loop_ends() -> None:
    run = play(clerk, answers={"email_vendor:INV-2:": ["approved"]})
    assert run.status == "done" and run.output["output"] == "hold"
    assert [e.action for e in run.effects] == ["payments.hold", "vendor.email"]
    assert run.effects[0].args == Hold(invoice_id="INV-2", reason="received 6 of 10")
    assert run.effects[1].args.vendor_id == "V-1"
    assert run.output["turns"] == 4 and len(ASKED) == 4


def test_a_waiting_run_declares_nothing() -> None:
    waiting = play(clerk)  # The email's approval has no answer.
    assert waiting.status == "pending" and waiting.effects == []
    (request,) = waiting.requests
    assert request.name.startswith("email_vendor:INV-2:")
    assert request.detail == {
        "tool": "email_vendor",
        "args": {"invoice_id": "INV-2", "vendor_id": "V-1", "to": "ar@acme.example", "body": "credit note please"},
        "chosen_by_model": ["body", "to"],
    }


def recorded_first_two(request: dict) -> Any:
    """Answers the model's first two turns, and the third with an error."""
    if sum(1 for m in request["messages"] if m["role"] == "assistant") >= 2:
        return PermanentError("stop")
    return recorded(LLM)(request)


def test_a_model_error_fails_the_run_without_effects() -> None:
    run = play(clerk, llm=recorded_first_two)
    assert run.status == "failed" and "ObservableError" in run.error and run.effects == []


def test_the_last_request_for_a_key_wins() -> None:
    def twice(turn: Turn) -> Any:
        if turn.number == 0:
            return [("hold_payment", {"reason": "first"}), ("email_vendor", {"to": "a@x.example", "body": "one"})]
        if turn.number == 1:
            return [("hold_payment", {"reason": "second"}), ("email_vendor", {"to": "a@x.example", "body": "two"})]
        return "done"

    run = play(twice, answers={"email_vendor:INV-2:": ["approved", "approved"]})
    assert run.status == "done", run.error
    assert [(e.action, e.args.model_dump().get("reason") or e.args.body) for e in run.effects] == [
        ("payments.hold", "second"),
        ("vendor.email", "two"),
    ]
    second = ASKED[-1]["messages"][-1]["content"]
    assert "replaces your earlier request" in second[0]["content"]


def test_a_rejection_is_told_and_a_revised_call_asks_again() -> None:
    def revises(turn: Turn) -> Any:
        mails = [args for name, args in turn.calls if name == "email_vendor"]
        if not mails:
            return [("email_vendor", {"to": "ar@acme.example", "body": "pay up"})]
        if "email_vendor" in turn.errors and len(mails) == 1:
            assert "too harsh" in turn.seen["email_vendor"]
            return [("email_vendor", {"to": "ar@acme.example", "body": "could you send a credit note?"})]
        return "sent" if "email_vendor" not in turn.errors else "gave up"

    no = Decision(outcome="rejected", note="too harsh")
    asked_again = play(revises, answers={"email_vendor:INV-2:": [no]})
    assert asked_again.status == "pending"
    (first_ask,) = play(revises).requests
    (second_ask,) = asked_again.requests
    assert second_ask.name.startswith("email_vendor:INV-2:") and second_ask.name != first_ask.name

    done = play(revises, answers={"email_vendor:INV-2:": [no, "approved"]})
    assert done.output["output"] == "sent"
    assert [e.args.body for e in done.effects] == ["could you send a credit note?"]

    refused = play(revises, answers={"email_vendor:INV-2:": [no, "rejected"]})
    assert refused.output["output"] == "gave up" and refused.effects == []


def test_an_edit_may_change_only_what_the_model_chose() -> None:
    def mails(turn: Turn) -> Any:
        if "email_vendor" not in turn.seen:
            return [("email_vendor", {"to": "ar@acme.example", "body": "pay up"})]
        return "refused" if "email_vendor" in turn.errors else "sent"

    shown = {"invoice_id": "INV-2", "vendor_id": "V-1", "to": "ar@acme.example", "body": "pay up"}
    softer = Decision(outcome="edited", edited={"tool": "email_vendor", "args": {**shown, "body": "please pay"}})
    run = play(mails, answers={"email_vendor:INV-2:": [softer]})
    assert [e.args.body for e in run.effects] == ["please pay"]
    assert "please pay" in ASKED[-1]["messages"][-1]["content"][0]["content"]

    moved = Decision(outcome="edited", edited={"args": {**shown, "invoice_id": "INV-9"}})
    run = play(mails, answers={"email_vendor:INV-2:": [moved]})
    assert run.output["output"] == "refused" and run.effects == []
    assert any("edit was refused" in log.msg for log in run.logs)

    broken = Decision(outcome="edited", edited={"args": {**shown, "to": 7}})
    assert play(mails, answers={"email_vendor:INV-2:": [broken]}).effects == []


def test_what_the_model_cannot_do_is_an_error_result() -> None:
    told: dict[str, Any] = {}

    def misbehaves(turn: Turn) -> Any:
        if turn.number == 0:
            return [
                ("hold_payment", {"reason": "mine", "invoice_id": "INV-9"}),  # A bound field.
                ("hold_payment", {}),  # A missing argument.
                ("wire_money", {"amount": 1}),  # No such tool.
                ("purchase_orders", {"po_id": ""}),  # Not a key.
                ("purchase_orders", {"po_id": None}),
                ("purchase_orders", {"id": "PO-2"}),
                ("purchase_orders", {"po_id": "PO-404"}),  # No such row: not an error.
                ("directory", {"vendor_id": "V-bad"}),  # The observable's body raises.
                ("directory", {"vendor_id": 3}),
            ]
        told.update(results=turn.request["messages"][-1]["content"])
        return "done"

    run = play(misbehaves)
    assert run.status == "done" and run.effects == []
    results = told["results"]
    assert [bool(r.get("is_error")) for r in results] == [True, True, True, True, True, True, False, True, True]
    assert "invoice_id" in results[0]["content"] and "INV-9" not in results[0]["content"]
    assert results[6]["content"] == "no such row"
    assert results[7]["content"] == "the call failed"  # The observable's own text is logged, not told.
    assert any(log.fields.get("error", "").endswith("secret-internal-host refused") for log in run.logs)


def test_show_errors_tells_the_model_the_tools_text() -> None:
    ENTRIES[0] = lambda ctx, inv: [Observe(directory, show_errors=True)]
    seen: dict[str, Any] = {}

    def asks(turn: Turn) -> Any:
        if turn.number == 0:
            return [("directory", {"vendor_id": "V-bad"})]
        seen.update(turn.seen)
        return "done"

    play(asks)
    assert "secret-internal-host" in seen["directory"]


def test_read_where_missing_and_fields() -> None:
    ENTRIES[0] = lambda ctx, inv: [
        Read(orders, where={"owner": "ops"}, fields=("qty", "rush"), name="mine"),
        Read(orders, where={"owner": "finance"}, fields=("qty", "owner", "rush"), name="theirs"),
        Read(receipts, key=inv.po_id, fields=("received_qty",), missing={"received_qty": 0}),
        Read(orders, key=inv.po_id, fields=("qty",), result=lambda row: f"ordered={row.qty}", name="ordered"),
    ]
    seen: dict[str, Any] = {}

    def reads(turn: Turn) -> Any:
        if turn.number == 0:
            return [("mine", {"po_id": "PO-2"}), ("theirs", {"po_id": "PO-2"}), ("receipts", {}), ("ordered", {})]
        seen.update(turn.seen)
        return "done"

    run = play(reads, received=None)
    assert seen == {
        "mine": {"qty": 10, "rush": False},  # A field at its default is told too.
        "theirs": "no such row",  # Refused reads as absent.
        "receipts": {"received_qty": 0},
        "ordered": "ordered=10",
    }
    read = {k.rsplit("/", 1)[-1] for k in run.reads if k.startswith("row:ap.purchase_orders")}
    assert read == {"qty", "rush", "owner"}  # `mine` reads its fields and its where, and `theirs` every field.


def test_replay_asks_only_from_the_turn_that_saw_the_change() -> None:
    llm, answers = recorded(LLM), {"email_vendor:INV-2:": ["approved"]}
    first = play(clerk, answers=answers, llm=llm)
    assert first.output["output"] == "hold" and len(ASKED) == 4
    again = play(clerk, answers=answers, llm=llm)
    assert again.output == first.output and len(ASKED) == 4
    arrived = play(clerk, received=10, answers=answers, llm=llm)
    assert arrived.output["output"] == "approve" and arrived.effects == []
    assert len(ASKED) == 5  # The lookups replayed. Only the turn after them was asked.


def holds(turn: Turn) -> Any:
    return [("hold_payment", {"reason": "short"})] if turn.number == 0 else "held"


def loops(turn: Turn) -> Any:
    return [("hold_payment", {"reason": f"again {turn.number}"})]


def play_after(first: Any, moves: Any, **kwargs: Any) -> Any:
    """A later run of the case `first` ran: what `first` returned and declared stands."""
    MOVES[0] = moves
    rows: dict = {invoices: {"INV-2": INVOICE}, orders: {"PO-2": PurchaseOrder(qty=10)}, receipts: {}}
    base = {LLM: recorded(LLM), directory: recorded(directory)}
    return answering(
        lambda given: run_step(
            wf, INVOICE, rows=rows, answers={**base, **given}, case_id="INV-2", app=APP, standing=first
        ),
        kwargs.pop("answers", {}),
    )


def test_a_model_that_does_not_finish_keeps_what_stood() -> None:
    first = play(holds)
    assert first.output["output"] == "held" and [e.args.reason for e in first.effects] == ["short"]

    OPTIONS.update(max_turns=3)
    kept = play_after(first, loops)
    assert kept.status == "done"
    assert [(e.effect_id, e.args.reason) for e in kept.effects] == [(first.effects[0].effect_id, "short")]
    assert kept.output == first.output  # The run's output is the one that stood: the body did not return.
    assert any("kept what the case last decided" in log.msg for log in kept.logs)

    nothing_stood = play(loops)  # A first run: there is no earlier decision to keep.
    assert nothing_stood.status == "done" and nothing_stood.effects == [] and nothing_stood.output is None


def test_turn_limit_returns_a_fallback_when_told_to() -> None:
    first = play(holds)
    OPTIONS.update(max_turns=3, on_limit="no decision")
    gave_up = play_after(first, loops)
    assert gave_up.status == "done" and gave_up.effects == []  # Nothing declared: the hold is taken back.
    assert gave_up.output == {"output": "no decision", "completed": False, "turns": 3, "usage": {}}


def test_a_turn_limit_in_a_step_decides_nothing_for_the_run() -> None:
    OPTIONS.update(in_step=True, max_turns=2)
    ENTRIES[0] = lambda ctx, inv: [directory]
    run = play(lambda turn: [("directory", {"vendor_id": "V-1"})])
    assert run.status == "done" and run.output is None and run.effects == []
    assert any("kept what the case last decided" in log.msg for log in run.logs)


def guarded(retract: Any) -> None:
    ENTRIES[0] = lambda ctx, inv: [Maintain(hold, bind={"invoice_id": ctx.key}, name="hold_payment", retract=retract)]


def test_a_rule_decides_whether_a_hold_is_let_go() -> None:
    guarded(lambda args: args.reason != "short")
    first = play(holds, answers={hold: None})  # The hold happened.
    assert first.stands["effects"][0]["state"] == "confirmed"
    kept = play_after(first, lambda turn: "approve")
    assert kept.output["output"] == "approve" and [e.args.reason for e in kept.effects] == ["short"]

    guarded(lambda args: True)
    released = play_after(first, lambda turn: "approve")
    assert released.effects == []

    guarded(lambda args: False)
    unsent = play_after(play(holds), lambda turn: "approve")  # Never sent: nothing to take back.
    assert unsent.effects == []


def test_a_person_decides_whether_a_hold_is_let_go() -> None:
    guarded("ap")
    first = play(holds, answers={hold: None})
    waiting = play_after(first, lambda turn: "approve")
    assert waiting.status == "pending"
    (request,) = waiting.requests
    assert request.name == "hold_payment:release:INV-2"
    assert request.detail == {"tool": "hold_payment", "release": {"invoice_id": "INV-2", "reason": "short"}}

    released = play_after(first, lambda turn: "approve", answers={request.name: "approved"})
    assert released.status == "done" and released.effects == []
    kept = play_after(first, lambda turn: "approve", answers={request.name: "rejected"})
    assert kept.output["output"] == "approve" and [e.args.reason for e in kept.effects] == ["short"]

    again = play_after(first, holds)  # The model still asks for the hold: nobody is asked anything.
    assert again.status == "done" and again.requests == [] and len(again.effects) == 1

    OPTIONS.update(max_turns=2, on_limit="no decision")
    limit = play_after(first, loops)  # A fallback declares nothing, which would take the hold back.
    assert limit.status == "pending" and [r.name for r in limit.requests] == ["hold_payment:release:INV-2"]


def test_output_is_validated_and_a_bad_answer_is_told() -> None:
    OPTIONS.update(output=Verdict)

    def answers(turn: Turn) -> Any:
        if turn.number == 0:
            return "I think we should hold."  # Text, where a final_result call is wanted.
        if turn.number == 1:
            return [("final_result", {"decision": "maybe", "reason": "?"})]
        assert "decision" in turn.seen["final_result"] and "final_result" in turn.errors
        return [("hold_payment", {"reason": "short"}), ("final_result", {"decision": "hold", "reason": "short"})]

    run = play(answers)
    assert run.output["output"] == {"decision": "hold", "reason": "short"} and run.output["turns"] == 3
    assert [e.action for e in run.effects] == ["payments.hold"]
    assert ASKED[0]["output"] == "final_result" and ASKED[0]["tools"][-1]["name"] == "final_result"


def test_a_plain_output_type_is_wrapped() -> None:
    OPTIONS.update(output=list[int])
    run = play(lambda turn: [("final_result", {"value": [1, 2]})])
    assert run.output["output"] == [1, 2]


def test_a_large_integer_from_the_model_does_not_break_the_next_request() -> None:
    def big(turn: Turn) -> Any:
        return [("directory", {"vendor_id": "V-1", "region": 2**70})] if turn.number == 0 else "done"

    run = play(big)
    assert run.status == "done", run.error
    assert ASKED[-1]["messages"][1]["content"][0]["input"]["region"] == 2**70


def test_maintain_is_refused_in_a_step_and_commit_is_not() -> None:
    OPTIONS.update(in_step=True)
    held = play(lambda turn: [("hold_payment", {"reason": "x"})] if turn.number == 0 else "done")
    assert held.status == "failed" and "inside a step" in held.error

    ENTRIES[0] = lambda ctx, inv: [Commit(note, bind={"invoice_id": ctx.key}, model_chooses_key=("topic",))]
    noted = play(lambda turn: [("note", {"topic": "qty", "text": "short"})] if turn.number == 0 else "done")
    assert noted.status == "done" and [e.action for e in noted.effects] == ["notes.add"]


def test_function_entries_and_checks_refuse() -> None:
    async def check_vendor(r: ReplayCtx, bound: dict, state: Any, *, vendor_id: str, strict: bool = False) -> Any:
        """The vendor's contact, with the goods received so far."""
        if vendor_id != "V-1":
            raise Refused("you may only check this invoice's vendor")
        got = r.rows(receipts).get("PO-2")
        return f"contact={await r.observe(directory, vendor_id)} received={got.received_qty if got else 0}", state

    ENTRIES[0] = lambda ctx, inv: [
        check_vendor,
        Maintain(
            hold, bind={"invoice_id": ctx.key}, check=lambda ctx, a: "Refused: say why." if len(a.reason) < 3 else None
        ),
    ]
    seen: list[Any] = []

    def asks(turn: Turn) -> Any:
        if turn.number == 0:
            return [("check_vendor", {"vendor_id": "V-9"}), ("check_vendor", {"vendor_id": "V-1"})]
        if turn.number == 1:
            seen.append(turn.request["messages"][-1]["content"])
            return [("hold", {"reason": "x"})]
        seen.append(turn.request["messages"][-1]["content"])
        return "done"

    run = play(asks)
    assert run.status == "done" and run.effects == []
    assert seen[0][0] == {
        "type": "tool_result",
        "tool_use_id": "call-0-0",
        "content": "you may only check this invoice's vendor",
        "is_error": True,
    }
    assert seen[0][1]["content"] == "contact=ar@v-1.example/us received=6"
    assert seen[1][0]["content"] == "Refused: say why." and seen[1][0]["is_error"]
    assert set(Toolbox([check_vendor]).specs()[0]["input_schema"]["properties"]) == {"vendor_id", "strict"}


def test_approval_only_when_asked_for() -> None:
    ENTRIES[0] = lambda ctx, inv: [
        Commit(
            email,
            bind={"invoice_id": ctx.key, "vendor_id": inv.vendor_id},
            approval=Approval("ap", when=lambda a: "refund" in a.body),
        )
    ]
    quiet = play(lambda t: [("email", {"to": "a@x.example", "body": "hello"})] if t.number == 0 else "done")
    assert quiet.status == "done" and len(quiet.effects) == 1
    loud = play(lambda t: [("email", {"to": "a@x.example", "body": "refund"})] if t.number == 0 else "done")
    assert loud.status == "pending" and [r.name.rsplit(":", 1)[0] for r in loud.requests] == ["email:INV-2"]


by_hand = Workflow("by_hand", cases=invoices, grace=timedelta(0))


@by_hand.run
async def hand_loop(ctx: Ctx, inv: Invoice) -> dict:
    """What a hand-written loop does with a toolbox, without the model."""
    kit = Toolbox(default_entries(ctx, inv))
    one = await kit.call(ctx, "hold_payment", {"reason": "short"})
    turn = await kit.call_all(ctx, [("receipts", {"po_id": "PO-2"}), ("nope", {}), ("hold_payment", {})])
    handles = await kit.declare(ctx)
    return {"one": one, "turn": turn, "declared": [h.action for h in handles], "specs": len(kit.specs())}


def test_a_hand_written_loop_uses_specs_call_all_and_declare() -> None:
    app = App(
        [by_hand],
        actions=[hold, release, retitle, email],
        observables=[directory],
        views=[invoices, orders, receipts],
        code_version="t",
    )
    rows: dict = {invoices: {"INV-2": INVOICE}, receipts: {"PO-2": Receipt(received_qty=6)}}
    run = run_step(by_hand, INVOICE, rows=rows, case_id="INV-2", app=app)
    assert run.status == "done", run.error
    assert run.output["one"] == {
        "content": {"status": "queued", "note": run.output["one"]["content"]["note"]},
        "is_error": False,
    }
    received, unknown, invalid = run.output["turn"]
    assert received == {"content": {"received_qty": 6}, "is_error": False}
    assert unknown["is_error"] and "no tool named" in unknown["content"] and invalid["is_error"]
    assert run.output["declared"] == ["payments.hold"] and run.output["specs"] == 5
    assert [e.args.reason for e in run.effects] == ["short"]


def test_an_agent_inside_another_that_does_not_finish_decides_nothing_for_the_run() -> None:
    """A turn limit is a NoDecision wherever it is raised: from another agent's function entry it
    goes through that agent's loop and out of the body, unless the inner agent names a fallback."""

    async def specialist(r: ReplayCtx, bound: dict, state: Any, *, question: str) -> Any:
        """Ask the specialist."""
        inner = await run_agent(
            r, LLM, f"specialist: {question}", name="specialist", tools=[directory], max_turns=1, **bound
        )
        return str(inner.output), state

    def both(turn: Turn) -> Any:
        if str(turn.brief).startswith("specialist"):
            return [("directory", {"vendor_id": "V-1"})]  # Never answers.
        return [("specialist", {"question": "why?"})] if turn.number == 0 else f"told: {turn.seen['specialist']}"

    ENTRIES[0] = lambda ctx, inv: [Function(specialist)]
    undecided = play(both)
    assert undecided.status == "done" and undecided.output is None and undecided.effects == []
    ENTRIES[0] = lambda ctx, inv: [Function(specialist, bind={"on_limit": "no finding"})]
    assert play(both).output["output"] == "told: no finding"


def test_model_versions_and_error_answers() -> None:
    def ask(request: dict) -> dict:
        return {"content": [{"type": "text", "text": "cut"}], "stop_reason": request["instructions"]}

    ask.__dict__["digest"] = "abc123"
    llm = model("llm.x", ask, version="2")
    assert llm.version == "2+abc123" and llm.retry.max_attempts == 3
    import asyncio

    for stop in ("max_tokens", "refusal"):
        with pytest.raises(PermanentError):
            asyncio.run(llm({"instructions": stop}))
    assert asyncio.run(llm({"instructions": None}))["stop_reason"] == "end_turn"


def test_anthropic_adapter_maps_the_request() -> None:
    import asyncio
    from types import SimpleNamespace

    from mz_workflows.agents.anthropic import FALLBACK_BETA, anthropic

    sent: dict = {}

    class Block:
        def to_dict(self) -> dict:
            return {"type": "tool_use", "id": "tu_1", "name": "final_result", "input": {"decision": "hold"}}

    class Messages:
        async def create(self, **params: Any) -> Any:
            sent.update(params)
            usage = SimpleNamespace(input_tokens=11, output_tokens=7)
            return SimpleNamespace(content=[Block()], stop_reason="tool_use", usage=usage)

    client = SimpleNamespace(beta=SimpleNamespace(messages=Messages()), messages=Messages())
    ask = anthropic("claude-opus-5-5", effort="low", client=client)
    assert ask.digest != anthropic("claude-opus-5-5", client=client).digest
    spec = {"name": "final_result", "description": "d", "input_schema": {"type": "object"}}
    request = {
        "instructions": "Be a clerk.",
        "messages": [{"role": "user", "content": "hi"}],
        "tools": [spec],
        "output": "final_result",
    }
    answer = asyncio.run(ask(request))
    assert answer["content"][0]["name"] == "final_result" and answer["usage"] == {
        "input_tokens": 11,
        "output_tokens": 7,
    }
    assert sent["model"] == "claude-opus-5-5" and sent["tools"] == [spec] and sent["max_tokens"] == 16000
    assert sent["system"].startswith("Be a clerk.") and "final_result" in sent["system"]
    assert sent["output_config"] == {"effort": "low"}
    assert sent["betas"] == [FALLBACK_BETA] and sent["fallbacks"] == "default"
    assert "tool_choice" not in sent and "thinking" not in sent


def test_entries_are_named_after_their_functions() -> None:
    names = [
        s["name"]
        for s in Toolbox([Read(orders, fields=("qty",)), directory, Maintain(hold, bind={"invoice_id": "i"})]).specs()
    ]
    assert names == ["purchase_orders", "directory", "hold"]
    with pytest.raises(UsageError, match="not a tool name"):
        Read(orders, fields=("qty",), name="purchase orders")


def test_an_unsent_commit_with_other_args_asks_again() -> None:
    """Until an email is sent, a model asked again that words it differently waits for a person
    again. That nobody is asked once it is sent needs the engine, which this in-memory run cannot
    stand in for."""
    wording = ["first wording"]

    def mails(turn: Turn) -> Any:
        if "email_vendor" not in turn.seen:
            return [("email_vendor", {"to": "ar@acme.example", "body": wording[0]})]
        return "sent"

    first = play(mails, answers={"email_vendor:INV-2:": ["approved"]})
    assert first.status == "done" and [e.args.body for e in first.effects] == ["first wording"]
    wording[0] = "second wording"
    unsent = play(mails)
    assert unsent.status == "pending" and [r.name for r in unsent.requests] != [r.name for r in first.requests]
    assert unsent.requests[0].name.startswith("email_vendor:INV-2:")
    assert unsent.requests[0].detail["args"]["body"] == "second wording"


def test_scripted_latest_covers_the_newest_user_message() -> None:
    seen: list[Turn] = []
    ask = scripted(lambda turn: seen.append(turn) or "ok", latest=True)
    earlier = [
        {"role": "user", "content": "first"},
        {"role": "assistant", "content": [{"type": "tool_use", "id": "call-0-0", "name": "directory", "input": {}}]},
        {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "call-0-0", "content": '"a@x"'}]},
        {"role": "assistant", "content": [{"type": "text", "text": "done"}]},
    ]
    ask({"messages": [*earlier, {"role": "user", "content": "second"}]})
    assert seen[-1].brief == "second" and seen[-1].seen == {} and seen[-1].number == 0
    scripted(lambda turn: seen.append(turn) or "ok")({"messages": earlier})
    assert seen[-1].brief == "first" and seen[-1].ok == {"directory": "a@x"} and seen[-1].number == 2


def test_a_model_may_word_a_detail_field_freely() -> None:
    @action("payments.unmark", key=("invoice_id",), idempotency=ONCE)
    async def unmark(args: Hold, idempotency_key: str) -> None: ...

    @action("payments.mark", key=("invoice_id",), undo=unmark, detail=("reason",), description="Mark the invoice.")
    async def mark(args: Hold, idempotency_key: str) -> None: ...

    assert Maintain(mark, bind={"invoice_id": "i"}).chosen == ["reason"]


def test_openai_adapter_maps_the_request_and_the_answer() -> None:
    import asyncio
    from types import SimpleNamespace

    from mz_workflows.agents.openai import openai

    sent: dict = {}

    class Completions:
        async def create(self, **params: Any) -> Any:
            sent.update(params)
            call = SimpleNamespace(id="call_9", function=SimpleNamespace(name="hold", arguments='{"reason": "short"}'))
            message = SimpleNamespace(content="Holding.", tool_calls=[call], refusal=None)
            usage = SimpleNamespace(prompt_tokens=20, completion_tokens=5)
            return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason="tool_calls")], usage=usage)

    client = SimpleNamespace(chat=SimpleNamespace(completions=Completions()))
    spec = {"name": "hold", "description": "Hold it.", "input_schema": {"type": "object", "properties": {}}}
    earlier = [
        {"role": "user", "content": "invoice=INV-2"},
        {"role": "assistant", "content": [{"type": "tool_use", "id": "call_1", "name": "receipts", "input": {}}]},
        {
            "role": "user",
            "content": [
                {"type": "tool_result", "tool_use_id": "call_1", "content": '{"received_qty": 6}'},
                {"type": "tool_result", "tool_use_id": "call_2", "content": "no such tool", "is_error": True},
            ],
        },
    ]
    request = {"instructions": "Be a clerk.", "messages": earlier, "tools": [spec], "output": "final_result"}
    answer = asyncio.run(openai("gpt-test", client=client)(request))
    assert answer == {
        "content": [
            {"type": "text", "text": "Holding."},
            {"type": "tool_use", "id": "call_9", "name": "hold", "input": {"reason": "short"}},
        ],
        "stop_reason": "tool_use",
        "usage": {"input_tokens": 20, "output_tokens": 5},
    }
    roles = [m["role"] for m in sent["messages"]]
    assert roles == ["system", "user", "assistant", "tool", "tool"] and "final_result" in sent["messages"][0]["content"]
    assert sent["messages"][2]["tool_calls"][0]["function"] == {"name": "receipts", "arguments": "{}"}
    assert sent["messages"][4] == {"role": "tool", "tool_call_id": "call_2", "content": "Error: no such tool"}
    assert sent["tools"][0]["function"]["parameters"] == spec["input_schema"] and sent["tool_choice"] == "required"


def test_an_exact_number_in_a_tool_result_stays_a_number() -> None:
    """The engine holds 0.4 exactly, as a Decimal. The model must be shown 0.4, not "0.4"."""
    from decimal import Decimal

    from mz_workflows.agents import tool_result

    block = tool_result("c1", {"content": {"service": "checkout", "errors_pct": Decimal("0.4")}, "is_error": False})
    assert block == {"type": "tool_result", "tool_use_id": "c1", "content": '{"errors_pct":0.4,"service":"checkout"}'}
    refused = tool_result("c2", {"content": "no such row", "is_error": True, "permit": {"view": "v", "key": "k"}})
    assert (
        refused["content"] == "no such row" and refused["is_error"] and refused["permit"] == {"view": "v", "key": "k"}
    )


def at_most_100(ctx: Ctx, args: Credit) -> str | None:
    return None if args.cents <= 100 else "a credit is at most 100 cents"


def credits(cents: int, reason: str = "short delivery") -> Any:
    """A model that asks for one credit, then finishes."""

    def moves(turn: Turn) -> Any:
        if "credit" not in turn.seen:
            return [("credit", {"cents": cents, "reason": reason})]
        return "refused" if "credit" in turn.errors else "credited"

    return moves


def credit_entries(ctx: Ctx, inv: Invoice) -> list[Any]:
    return [Commit(credit, bind={"invoice_id": ctx.key}, approval="ap", check=at_most_100)]


def test_a_reviewers_edit_is_checked_like_the_models_request() -> None:
    ENTRIES[0] = credit_entries
    shown = {"invoice_id": "INV-2", "cents": 50}
    bigger = Decision(outcome="edited", edited={"tool": "credit", "args": {**shown, "cents": 10_000}})
    run = play(credits(50), answers={"credit:INV-2:": [bigger]})
    assert run.output["output"] == "refused" and run.effects == []
    assert any("edit was refused" in log.msg for log in run.logs)
    smaller = Decision(outcome="edited", edited={"tool": "credit", "args": {**shown, "cents": 40}})
    run = play(credits(50), answers={"credit:INV-2:": [smaller]})
    assert [e.args.cents for e in run.effects] == [40]


def test_an_edit_to_a_key_the_model_chose_records_under_the_new_key() -> None:
    ENTRIES[0] = lambda ctx, inv: [
        Commit(note, bind={"invoice_id": ctx.key}, model_chooses_key=("topic",), approval="ap")
    ]
    moved = Decision(
        outcome="edited", edited={"args": {"invoice_id": "INV-2", "topic": "price", "text": "wrong price"}}
    )
    run = play(
        lambda t: [("note", {"topic": "qty", "text": "short"})] if t.number == 0 else "done",
        answers={"note:INV-2/qty:": [moved]},
    )
    assert run.status == "done", run.error
    assert [(e.args.topic, e.args.text) for e in run.effects] == [("price", "wrong price")]
    assert "price" in run.effects[0].key and "qty" not in run.effects[0].key


def test_annotated_constraints_reach_the_schema_and_the_validation() -> None:
    async def refund_some(r: ReplayCtx, bound: dict, state: Any, *, cents: Annotated[int, Field(gt=0)]) -> Any:
        """Refund some cents."""
        return f"refunded {cents}", state

    specs = {s["name"]: s for s in Toolbox([refund_some, quote]).specs()}
    assert specs["refund_some"]["input_schema"]["properties"]["cents"]["exclusiveMinimum"] == 0
    assert specs["quote"]["input_schema"]["properties"]["units"]["exclusiveMinimum"] == 0
    ENTRIES[0] = lambda ctx, inv: [refund_some, quote]
    seen: list[Any] = []

    def moves(turn: Turn) -> Any:
        if turn.number == 0:
            return [("refund_some", {"cents": -2}), ("quote", {"units": -2})]
        seen.extend(turn.results)
        return "done"

    run = play(moves)
    assert run.status == "done", run.error
    assert [(name, is_error) for name, _, _, is_error in seen] == [("refund_some", True), ("quote", True)]
    assert all("greater than 0" in str(content) for _, _, content, _ in seen)


def test_a_reworded_detail_field_reuses_the_answer() -> None:
    ENTRIES[0] = credit_entries
    first = play(credits(50, "short delivery"), answers={"credit:INV-2:": ["approved"]})
    assert first.status == "done" and [e.args.reason for e in first.effects] == ["short delivery"]
    reworded = play(
        credits(50, "six of ten units arrived"),
        answers={name: "approved" for name in approved_names(credits(50, "short delivery"))},
    )
    assert reworded.status == "done" and reworded.requests == []
    assert [e.args.reason for e in reworded.effects] == ["six of ten units arrived"]
    assert play(credits(60, "short delivery")).status == "pending"  # Other material asks again.


def approved_names(moves: Any) -> list[str]:
    """The names of the approvals `moves` asks, from a run that waits for them."""
    return [r.name for r in play(moves).requests]


def test_a_repeated_identical_call_asks_once() -> None:
    ENTRIES[0] = credit_entries

    def twice(turn: Turn) -> Any:
        if turn.number < 2:
            return [("credit", {"cents": 50, "reason": "short"})]
        return "credited"

    waiting = play(twice)
    assert waiting.status == "pending" and len(waiting.requests) == 1
    done = play(twice, answers={"credit:INV-2:": ["approved"]})
    assert done.status == "done", done.error
    assert done.output["output"] == "credited" and [e.args.cents for e in done.effects] == [50]


def test_a_rejected_wording_asks_again_when_revised() -> None:
    """The answer binds to the args without `detail=`, so a revision of the wording alone after a
    rejection is still a new request: a person reads it."""
    ENTRIES[0] = credit_entries

    def rewords(turn: Turn) -> Any:
        if "credit" not in turn.seen:
            return [("credit", {"cents": 50, "reason": "you shorted us"})]
        if "credit" in turn.errors and len(turn.calls) == 1:
            return [("credit", {"cents": 50, "reason": "six of ten units arrived"})]
        return "gave up" if "credit" in turn.errors else "credited"

    no = Decision(outcome="rejected", note="too blunt")
    asked_again = play(rewords, answers={"credit:INV-2:": [no]})
    assert asked_again.status == "pending" and len(asked_again.requests) == 1
    done = play(rewords, answers={"credit:INV-2:": [no, "approved"]})
    assert done.output["output"] == "credited"
    assert [e.args.reason for e in done.effects] == ["six of ten units arrived"]


def test_peek_takes_reads_arguments_and_says_the_row_may_be_out_of_date() -> None:
    read, peek = Read(orders, fields=("qty",), name="r"), Peek(orders, fields=("qty",), name="p")
    specs = {s["name"]: s for s in Toolbox([read, peek]).specs()}
    assert specs["r"]["input_schema"] == specs["p"]["input_schema"]
    assert specs["p"]["description"].startswith(specs["r"]["description"])
    assert "may be out of date" in specs["p"]["description"]
    for make in (Read, Peek):
        with pytest.raises(UsageError, match="not fields of PurchaseOrder"):
            make(orders, fields=("nope",))
        with pytest.raises(UsageError, match="fields="):
            make(orders, fields=())


def test_one_view_as_a_read_and_a_peek_follows_the_read_fields_only() -> None:
    ENTRIES[0] = lambda ctx, inv: [
        Read(orders, key=inv.po_id, fields=("qty",), name="ordered"),
        Peek(orders, key=inv.po_id, fields=("rush",), name="rush"),
    ]
    seen: dict[str, Any] = {}

    def reads(turn: Turn) -> Any:
        if turn.number == 0:
            return [("ordered", {}), ("rush", {})]
        seen.update(turn.seen)
        return "done"

    llm = recorded(LLM)
    run = play(reads, llm=llm)
    assert seen == {"ordered": {"qty": 10}, "rush": {"rush": False}}
    premises = {k.rsplit("/", 1)[-1] for k in run.reads if k.startswith("row:ap.purchase_orders")}
    peeked = {k.rsplit("/", 1)[-1] for k in run.peeks if k.startswith("row:ap.purchase_orders")}
    assert (premises, peeked) == ({"qty"}, {"rush"})  # A change to `rush` alone runs nothing.
    asked = len(ASKED)
    again = play(reads, llm=llm)  # A later run with the same rows: replayed, nothing asked again.
    assert again.output == run.output and len(ASKED) == asked


async def learn(r: ReplayCtx, bound: dict, state: list[str], *, topic: str) -> Any:
    """Look a topic up, so a note about it may be written."""
    return f"learned {topic}", [*state, topic]


def learned_only(r: Any, n: Note, states: dict[str, Any]) -> str | None:
    return None if n.topic in states.get("learn", []) else "Refused: learn the topic first."


def test_a_check_reads_a_function_entrys_state_on_every_run() -> None:
    """The note check allows only a topic `learn` returned in its state. A note asked before learning is
    refused, one asked after is recorded, and a later run that reuses those turns decides the same."""
    ENTRIES[0] = lambda ctx, inv: [
        Function(learn, state=[]),
        Commit(note, bind={"invoice_id": ctx.key}, model_chooses_key=("topic",), check=learned_only),
    ]
    told: list[Any] = []

    def moves(turn: Turn) -> Any:
        if turn.number == 0:
            return [("note", {"topic": "qty", "text": "too early"})]
        if turn.number == 1:
            told.append(turn.request["messages"][-1]["content"][0])
            return [("learn", {"topic": "qty"})]
        if turn.number == 2:
            return [("note", {"topic": "qty", "text": "short"})]
        return "done"

    run = play(moves)
    assert run.status == "done", run.error
    assert told[0]["is_error"] and told[0]["content"] == "Refused: learn the topic first."
    assert [(e.args.topic, e.args.text) for e in run.effects] == [("qty", "short")]
