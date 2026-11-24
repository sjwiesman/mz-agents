"""Accounts payable: an OpenAI Agents SDK agent that pays, holds or escalates vendor invoices.

    clerk (Agent)  --reads-->   purchase order, goods receipts, vendor (views), vendor registry (tool)
          |        --effects->  hold_payment (maintained), schedule_payment (maintained, may need approval),
          |                     email_vendor (committed)
          +-- handoff: fraud_desk (Agent) --effects-> request_callback (committed), hold_payment (maintained)

Each open invoice row is a case. The body runs the clerk with `Runner.run` through
`mz_agents.integrations.openai_agents.run_agent`. Every model turn is a recorded call of the
`llm.payables` tool, so a re-run of the body replays the agent from recorded answers and asks the
model only from the first turn whose transcript changed.

The function tools are the agent's reads and effects, and what each calls on the ctx says which:

- `get_purchase_order`, `get_receipts` and `check_vendor` read views with `ctx.read`. When the
  warehouse posts a receipt or treasury verifies a bank change, the body re-runs, the tool returns
  the new row, and the model decides again from that turn.
- `check_vendor` also asks an outside registry through `ctx.tool`, recorded like the model.
- `hold_payment` and `schedule_payment` are maintained: if the reason goes away, they should be
  taken back. A hold lifts when the agent stops asking for it, and a scheduled payment is
  cancelled if the agent later holds the invoice instead.
- `email_vendor` and `request_callback` are committed: a sent email and a phone call stay done.

An effect tool returns that the effect is requested, since the gate sends it after its settle
window. Effect tools act on the case's own invoice, never on an ID the model names.

A payment over the policy limit needs approval (`needs_approval`), which `run_agent` asks as
`ctx.approval` in the `ap-approvals` queue.

Serve it with `mz-agents serve examples.payables.app:ENDPOINT`. The model is a deterministic
stand-in. Set `PAYABLES_MODEL` (for example `gpt-5.1`) and `OPENAI_API_KEY` to ask OpenAI instead.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal

from agents import (
    Agent,
    Model,
    ModelProvider,
    ModelResponse,
    ModelSettings,
    ModelTracing,
    OpenAIProvider,
    RunContextWrapper,
    Usage,
    function_tool,
    handoff,
    set_tracing_disabled,
)
from openai.types.responses import ResponseFunctionToolCall, ResponseOutputMessage, ResponseOutputText
from pydantic import BaseModel

from mz_agents.integrations.openai_agents import model_tool, run_agent
from mz_agents.sdk import Ctx, Endpoint, Idempotent, NotIdempotent, Workflow, action, tool, view

set_tracing_disabled(True)  # A trace per run of the body would repeat every replayed turn.

SETTLE = timedelta(seconds=1)  # Production values would be minutes.
ONCE = Idempotent(ttl=timedelta(hours=24))


class Invoice(BaseModel):
    vendor_id: str
    po_id: str
    qty: int
    amount_cents: int


class PurchaseOrder(BaseModel):
    qty: int
    unit_price_cents: int


class Receipt(BaseModel):
    received_qty: int


class Vendor(BaseModel):
    name: str
    bank_changed_days_ago: int | None
    bank_verified: bool


class Policy(BaseModel):
    approval_over_cents: int


class Resolution(BaseModel):
    decision: Literal["pay", "hold", "fraud_review", "escalate"]
    reason: str


class Outcome(BaseModel):
    decision: str
    reason: str
    agent: str


class Hold(BaseModel):
    invoice_id: str
    reason: str


class Payment(BaseModel):
    invoice_id: str
    vendor_id: str
    amount_cents: int


class Email(BaseModel):
    invoice_id: str
    vendor_id: str
    body: str


class Callback(BaseModel):
    invoice_id: str
    vendor_id: str


invoices = view("ap.open_invoices", key="invoice_id", row=Invoice)
purchase_orders = view("ap.purchase_orders", key="po_id", row=PurchaseOrder)
receipts = view("ap.receipts", key="po_id", row=Receipt)
vendors = view("ap.vendors", key="vendor_id", row=Vendor)
policy = view("ap.policy", key=None, row=Policy)

wf = Workflow("payables", cases=invoices)

# Stand-ins for the outside world, so the demo can steer and inspect them.
REGISTRY: dict[str, str] = {}  # vendor_id -> registration status
SENT: list[tuple[str, dict]] = []  # (action, args) in the order the gate sent them
PROMPTS: list[tuple[str, str]] = []  # (invoice, agent) of every model turn paid for


@action("ap.release_hold", key=("invoice_id",), idempotency=ONCE)
async def release_hold(args: Hold, idempotency_key: str) -> None:
    SENT.append(("ap.release_hold", args.model_dump()))


@action("ap.hold", key=("invoice_id",), settle=SETTLE, idempotency=ONCE, undo=release_hold)
async def hold(args: Hold, idempotency_key: str) -> None:
    SENT.append(("ap.hold", args.model_dump()))


@action("ap.cancel_payment", key=("invoice_id",), idempotency=ONCE)
async def cancel_payment(args: Payment, idempotency_key: str) -> None:
    SENT.append(("ap.cancel_payment", args.model_dump()))


@action("ap.schedule_payment", key=("invoice_id",), settle=SETTLE, idempotency=ONCE, undo=cancel_payment)
async def pay(args: Payment, idempotency_key: str) -> None:
    SENT.append(("ap.schedule_payment", args.model_dump()))


@action("email.vendor", key=("invoice_id",), settle=SETTLE, idempotency=NotIdempotent())
async def send_email(args: Email, idempotency_key: str) -> None:
    SENT.append(("email.vendor", args.model_dump()))


@action("treasury.callback", key=("invoice_id",), settle=SETTLE, idempotency=ONCE)
async def callback(args: Callback, idempotency_key: str) -> None:
    SENT.append(("treasury.callback", args.model_dump()))


@tool("registry.vendor", version="1")
async def registry_status(vendor_id: str) -> str:
    return REGISTRY.get(vendor_id, "unknown")


@dataclass
class Desk:
    """The run context every function tool receives: the case's ctx and its invoice."""

    ctx: Ctx
    invoice_id: str
    invoice: Invoice


@function_tool
async def get_purchase_order(w: RunContextWrapper[Desk], po_id: str) -> str:
    """The purchase order: the quantity ordered and the agreed unit price."""
    po = w.context.ctx.read(purchase_orders, po_id)
    return po.model_dump_json() if po else "no such purchase order"


@function_tool
async def get_receipts(w: RunContextWrapper[Desk], po_id: str) -> str:
    """How many units of the purchase order the warehouse has received."""
    r = w.context.ctx.read(receipts, po_id)
    return json.dumps({"received_qty": r.received_qty if r else 0})


@function_tool
async def check_vendor(w: RunContextWrapper[Desk], vendor_id: str) -> str:
    """The vendor's registration and when its bank details last changed."""
    v = w.context.ctx.read(vendors, vendor_id)
    if v is None:
        return "no such vendor"
    status = await w.context.ctx.tool(registry_status, vendor_id)
    return json.dumps({**v.model_dump(), "registry": status})


@function_tool
async def hold_payment(w: RunContextWrapper[Desk], reason: str) -> str:
    """Hold this invoice out of payment runs. The hold lasts while this decision stands."""
    w.context.ctx.maintain(hold, Hold(invoice_id=w.context.invoice_id, reason=reason))
    return "Hold requested. It takes effect after a short review window."


async def over_limit(w: RunContextWrapper[Desk], params: dict[str, Any], call_id: str) -> bool:
    return params["amount_cents"] > w.context.ctx.get(policy).approval_over_cents


@function_tool(needs_approval=over_limit)
async def schedule_payment(w: RunContextWrapper[Desk], amount_cents: int) -> str:
    """Schedule this invoice for the next payment run. Payments over the policy limit need approval."""
    inv = w.context.invoice
    if amount_cents != inv.amount_cents:
        return f"Refused: the payment must be the invoiced amount, {inv.amount_cents} cents."
    w.context.ctx.maintain(
        pay, Payment(invoice_id=w.context.invoice_id, vendor_id=inv.vendor_id, amount_cents=amount_cents)
    )
    return "Payment requested for the next payment run. It is sent after a short review window."


@function_tool
async def email_vendor(w: RunContextWrapper[Desk], body: str) -> str:
    """Email the vendor about this invoice. Sent once: later decisions do not unsend it."""
    w.context.ctx.commit(
        send_email, Email(invoice_id=w.context.invoice_id, vendor_id=w.context.invoice.vendor_id, body=body)
    )
    return "Email queued. It is sent once, after a short review window."


@function_tool
async def request_callback(w: RunContextWrapper[Desk]) -> str:
    """Ask treasury to phone the vendor at the number on file to confirm its new bank details."""
    w.context.ctx.commit(callback, Callback(invoice_id=w.context.invoice_id, vendor_id=w.context.invoice.vendor_id))
    return "Callback requested from treasury."


MODEL = os.environ.get("PAYABLES_MODEL", "stand-in")

fraud_desk = Agent[Desk](
    name="fraud_desk",
    instructions=(
        "You are the fraud desk. The vendor's bank details changed recently. Hold the payment and ask "
        "treasury for a callback, then answer with decision fraud_review."
    ),
    tools=[request_callback, hold_payment],
    output_type=Resolution,
    model=MODEL,
)

clerk = Agent[Desk](
    name="clerk",
    instructions=(
        "You are an accounts payable clerk. Check the purchase order, the goods receipts and the vendor. "
        "Hand off to the fraud desk if the vendor's bank details changed in the last 30 days and are not "
        "verified. If fewer units were received than billed, hold the payment and email the vendor. "
        "Otherwise schedule the invoiced amount for payment. Answer with your decision."
    ),
    tools=[get_purchase_order, get_receipts, check_vendor, hold_payment, schedule_payment, email_vendor],
    handoffs=[handoff(fraud_desk)],
    output_type=Resolution,
    model=MODEL,
)


def call(name: str, n: int, i: int, **args: Any) -> ResponseFunctionToolCall:
    """A tool call with an ID derived from the transcript, so the stand-in is deterministic."""
    return ResponseFunctionToolCall(
        type="function_call", id=f"fc_{n}_{i}", call_id=f"call_{n}_{i}", name=name, arguments=json.dumps(args)
    )


def answer(n: int, decision: str, reason: str) -> ResponseOutputMessage:
    text = Resolution(decision=decision, reason=reason).model_dump_json()  # type: ignore[arg-type]
    return ResponseOutputMessage(
        type="message",
        id=f"msg_{n}",
        role="assistant",
        status="completed",
        content=[ResponseOutputText(type="output_text", text=text, annotations=[])],
    )


class StandInModel(Model):
    """A stand-in model: reads its instructions and transcript the way a real one would, deterministically."""

    async def get_response(
        self,
        system_instructions: str | None,
        input: Any,
        model_settings: ModelSettings,
        tools: list[Any],
        output_schema: Any,
        handoffs: list[Any],
        tracing: ModelTracing,
        **_: Any,
    ) -> ModelResponse:
        agent = "fraud_desk" if (system_instructions or "").startswith("You are the fraud desk") else "clerk"
        n = len(input)
        PROMPTS.append((input[0]["content"].split()[1], agent))
        names = {i["call_id"]: i["name"] for i in input if i.get("type") == "function_call"}
        seen = {names.get(i["call_id"], ""): i["output"] for i in input if i.get("type") == "function_call_output"}
        out = self.fraud_desk(n, seen) if agent == "fraud_desk" else self.clerk(n, input[0]["content"], seen)
        return ModelResponse(output=out, usage=Usage(requests=1), response_id=None)

    def clerk(self, n: int, ask: str, seen: dict[str, str]) -> list[Any]:
        if "schedule_payment" in seen:
            if seen["schedule_payment"].startswith("Payment requested"):
                return [answer(n, "pay", "matched the purchase order and the receipts")]
            return [answer(n, "escalate", seen["schedule_payment"])]
        if "hold_payment" in seen:
            return [answer(n, "hold", "short receipt")]
        if "get_receipts" not in seen:
            m = re.search(r"vendor (\S+) against purchase order (\S+)", ask)
            assert m, ask
            vendor, po = m.groups()
            return [
                call("get_purchase_order", n, 0, po_id=po),
                call("get_receipts", n, 1, po_id=po),
                call("check_vendor", n, 2, vendor_id=vendor),
            ]
        vendor = json.loads(seen["check_vendor"])
        changed = vendor["bank_changed_days_ago"]
        if changed is not None and changed <= 30 and not vendor["bank_verified"]:
            return [call("transfer_to_fraud_desk", n, 0)]
        billed = int(re.search(r"bills (\d+) units", ask).group(1))  # type: ignore[union-attr]
        received = json.loads(seen["get_receipts"])["received_qty"]
        if received < billed:
            short = f"received {received} of {billed} units"
            return [
                call("hold_payment", n, 0, reason=short),
                call("email_vendor", n, 1, body=f"We {short}. We will pay once the rest arrives."),
            ]
        cents = int(re.search(r"for (\d+) cents", ask).group(1))  # type: ignore[union-attr]
        return [call("schedule_payment", n, 0, amount_cents=cents)]

    def fraud_desk(self, n: int, seen: dict[str, str]) -> list[Any]:
        if "request_callback" in seen:
            return [answer(n, "fraud_review", "bank details changed recently; callback requested")]
        return [call("request_callback", n, 0), call("hold_payment", n, 1, reason="bank details changed")]

    def stream_response(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError


class StandInProvider(ModelProvider):
    def get_model(self, model_name: str | None) -> Model:
        return StandInModel()


# The model, called through a tool: each turn's answer is recorded per case by its request.
# Bump `version` when the model or its settings change, so recorded answers are asked again.
llm = model_tool(
    "llm.payables",
    version="stand-in-1" if MODEL == "stand-in" else f"{MODEL}-1",
    provider=StandInProvider() if MODEL == "stand-in" else OpenAIProvider(),
)


def prompt_for(invoice_id: str, inv: Invoice) -> str:
    return (
        f"Invoice {invoice_id} from vendor {inv.vendor_id} against purchase order {inv.po_id} "
        f"bills {inv.qty} units for {inv.amount_cents} cents."
    )


@wf.run
async def handle(ctx: Ctx, inv: Invoice) -> Outcome:
    desk = Desk(ctx=ctx, invoice_id=ctx.key, invoice=inv)
    result = await run_agent(
        ctx, llm, clerk, prompt_for(ctx.key, inv), context=desk, max_turns=8, approval_queue="ap-approvals"
    )
    out: Resolution = result.final_output
    return Outcome(decision=out.decision, reason=out.reason, agent=result.last_agent.name)


ENDPOINT = Endpoint(
    [wf],
    actions=[hold, release_hold, pay, cancel_payment, send_email, callback],
    tools=[llm, registry_status],
    views=[invoices, purchase_orders, receipts, vendors, policy],
    code_version="payables-1",
)
