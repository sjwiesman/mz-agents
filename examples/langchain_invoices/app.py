"""Invoice exceptions with a LangChain agent: hold what does not match, release what comes right.

    agent (create_agent)  --reads-->   purchase order, receipts (views), vendor directory (tool)
                          --effects->  hold_payment (maintained), email_vendor (approval, then committed)

Each open invoice is a case. A LangChain agent checks the invoice against its
purchase order and the goods received, and holds payment of an invoice that
bills for more than arrived, emailing the vendor for a credit note. The body
builds the agent and runs it through `mz_agents.integrations.langchain`:

- Each model turn is a recorded call of the `llm.clerk` tool. A run replays the
  agent from the top and asks the model only from the first turn whose
  transcript changed.
- The agent's tools are written in the body and say what they are by what they
  call on the ctx. `get_purchase_order` and `get_receipts` read views, so a
  receipt arriving re-runs the body. `vendor_profile` asks the vendor
  directory through `ctx.tool`, recorded like the model.
- `hold_payment` and `email_vendor` declare effects on the case's own invoice
  and return that the effect is requested.
- `HumanInTheLoopMiddleware` gates the vendor email. Its interrupt is an
  approval request in the `ap` queue, and the answer resumes the agent.

Why not run the whole agent inside one `@tool`? It would be shorter, and its
answer would be recorded by its arguments, but any change to them asks the
model every turn again, its effects skip the gate, a hold it placed is never
released, and nobody can be asked to approve the email.

For each effect, ask: if the reason for this goes away, should it be taken back?

- The payment hold: yes. When the missing goods arrive, payment should go
  ahead. Maintained, with `undo=` releasing it.
- The email to the vendor: no. Once read, it is a fact. Committed, once.

The model is a deterministic stand-in, `ClerkModel`. For a real one, pass
`init_chat_model("anthropic:claude-opus-5-5")` to `model_tool` instead.

Settle windows are a second so the demo runs quickly.
"""

from __future__ import annotations

import re
from datetime import timedelta
from typing import Any, Literal

from langchain.agents import create_agent
from langchain.agents.middleware import HumanInTheLoopMiddleware
from langchain.agents.structured_output import ToolStrategy
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import BaseTool, tool as lc_tool
from langgraph.checkpoint.memory import InMemorySaver
from pydantic import BaseModel

from mz_agents.integrations.langchain import chat_model, model_tool, run_agent
from mz_agents.sdk import Ctx, Endpoint, Idempotent, Workflow, action, tool, view

SYSTEM = (
    "You are an accounts payable clerk. Check the invoice against its purchase order and the goods "
    "received. If it bills for more than was received, hold payment and email the vendor for a credit "
    "note. Finish by calling Verdict."
)


class Invoice(BaseModel):
    vendor_id: str
    po_id: str
    qty: int
    amount_cents: int
    clerk: str | None  # Who works the invoice. The agent never sees it.


class PurchaseOrder(BaseModel):
    qty: int
    unit_price_cents: int


class Receipt(BaseModel):
    received_qty: int


class Verdict(BaseModel):
    """The clerk's decision on the invoice."""

    decision: Literal["approve", "hold"]
    reason: str


class Hold(BaseModel):
    invoice_id: str
    reason: str


class VendorEmail(BaseModel):
    invoice_id: str
    vendor_id: str
    to: str
    body: str


invoices = view("ap.open_invoices", key="invoice_id", row=Invoice)
purchase_orders = view("ap.purchase_orders", key="po_id", row=PurchaseOrder)
receipts = view("ap.receipts", key="po_id", row=Receipt)

wf = Workflow("invoice_review", cases=invoices)

# Stand-ins for the outside world, so the demo can steer and inspect them.
VENDORS = {"V-1": {"name": "Acme Fasteners", "contact": "ar@acme.example"}}
HOLDS: dict[str, str] = {}  # invoice_id -> reason, as the payments system sees it
EMAILS: list[dict] = []
PROMPTS: list[list[dict]] = []  # Every transcript the model was asked, so the demo can count what was paid for.


class ClerkModel(BaseChatModel):
    """A stand-in model: looks up the facts, then holds and emails, or approves. It reads the
    `key=value` pairs in the transcript the way a real model would read the tool results."""

    @property
    def _llm_type(self) -> str:
        return "clerk-stand-in"

    def bind_tools(self, tools: Any, **kwargs: Any) -> ClerkModel:
        return self

    def _generate(self, messages: list[BaseMessage], stop: Any = None, run_manager: Any = None, **_: Any):
        PROMPTS.append([{"role": m.type, "content": m.content} for m in messages])
        turn = sum(1 for m in messages if isinstance(m, AIMessage))
        calls = [{"name": n, "args": a, "id": f"call-{turn}-{i}"} for i, (n, a) in enumerate(self._next(messages))]
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content="", tool_calls=calls))])

    def _next(self, messages: list[BaseMessage]) -> list[tuple[str, dict]]:
        facts = dict(re.findall(r"(\w+)=(\S+)", " ".join(str(m.content) for m in messages)))
        if "ordered_qty" not in facts:
            return [
                ("get_purchase_order", {"po_id": facts["po"]}),
                ("get_receipts", {"po_id": facts["po"]}),
                ("vendor_profile", {"vendor_id": facts["vendor"]}),
            ]
        billed, received = int(facts["billed_qty"]), int(facts["received_qty"])
        if billed <= received and billed <= int(facts["ordered_qty"]):
            return [("Verdict", {"decision": "approve", "reason": f"all {billed} billed units received"})]
        why = f"billed {billed} units, received {received}"
        called = {c["name"] for m in messages if isinstance(m, AIMessage) for c in m.tool_calls}
        if "hold_payment" not in called:
            return [("hold_payment", {"reason": why})]
        if "email_vendor" not in called:
            body = f"Invoice {facts['invoice']}: {why}. Please send a credit note for {billed - received}."
            return [("email_vendor", {"to": facts["contact"], "body": body})]
        return [("Verdict", {"decision": "hold", "reason": why})]


# The model, called through a tool: each turn's answer is recorded per case by its request.
# Bump `version` when the model or its settings change, so recorded answers are asked again.
LLM = model_tool("llm.clerk", ClerkModel(), version="clerk-stand-in-1")


@tool("vendor.directory", version="1")
async def vendor_directory(vendor_id: str) -> str:
    v = VENDORS.get(vendor_id)
    return f"vendor={vendor_id} name={v['name'].replace(' ', '_')} contact={v['contact']}" if v else "no such vendor"


SETTLE = timedelta(seconds=1)
ONCE = Idempotent(ttl=timedelta(hours=24))


@action("payments.release", key=("invoice_id",), idempotency=ONCE)
async def release(args: Hold, idempotency_key: str) -> None:
    HOLDS.pop(args.invoice_id, None)


@action("payments.hold", key=("invoice_id",), settle=SETTLE, idempotency=ONCE, undo=release)
async def hold(args: Hold, idempotency_key: str) -> None:
    HOLDS[args.invoice_id] = args.reason


@action("vendor.email", key=("invoice_id",), settle=SETTLE, idempotency=ONCE)
async def email(args: VendorEmail, idempotency_key: str) -> None:
    EMAILS.append(args.model_dump())


def tools_for(ctx: Ctx, inv: Invoice) -> list[BaseTool]:
    """The agent's tools, over this run's ctx. Effects act on the case's own invoice."""

    @lc_tool
    async def get_purchase_order(po_id: str) -> str:
        """The purchase order: quantity ordered and unit price."""
        po = ctx.read(purchase_orders, po_id)
        return f"po={po_id} ordered_qty={po.qty} unit_price_cents={po.unit_price_cents}" if po else "no such PO"

    @lc_tool
    async def get_receipts(po_id: str) -> str:
        """The goods received so far against a purchase order."""
        r = ctx.read(receipts, po_id)
        return f"po={po_id} received_qty={r.received_qty if r else 0}"

    @lc_tool
    async def vendor_profile(vendor_id: str) -> str:
        """The vendor's name and accounts receivable contact, from the vendor directory."""
        return await ctx.tool(vendor_directory, vendor_id)

    @lc_tool
    async def hold_payment(reason: str) -> str:
        """Hold payment of this invoice. The hold lasts while this decision stands."""
        ctx.maintain(hold, Hold(invoice_id=ctx.key, reason=reason))
        return "Hold requested."

    @lc_tool
    async def email_vendor(to: str, body: str) -> str:
        """Email the vendor about this invoice. Sent once: later decisions do not unsend it."""
        ctx.commit(email, VendorEmail(invoice_id=ctx.key, vendor_id=inv.vendor_id, to=to, body=body))
        return "Email requested."

    return [get_purchase_order, get_receipts, vendor_profile, hold_payment, email_vendor]


def brief(invoice_id: str, inv: Invoice) -> str:
    """What the agent is asked. Only what the decision depends on: the clerk is left out."""
    return f"Review invoice={invoice_id} po={inv.po_id} vendor={inv.vendor_id} billed_qty={inv.qty}"


@wf.run
async def review(ctx: Ctx, inv: Invoice) -> Verdict:
    agent = create_agent(
        chat_model(ctx, LLM),
        tools=tools_for(ctx, inv),
        system_prompt=SYSTEM,
        response_format=ToolStrategy(Verdict),
        middleware=[HumanInTheLoopMiddleware(interrupt_on={"email_vendor": True}, interrupt_mode="per_call")],
        checkpointer=InMemorySaver(),  # Lives for this run only. The engine's record is what lasts.
    )
    messages = [{"role": "user", "content": brief(ctx.key, inv)}]
    state = await run_agent(ctx, agent, {"messages": messages}, approval_queue="ap")
    return state["structured_response"]


ENDPOINT = Endpoint(
    [wf],
    actions=[hold, release, email],
    tools=[LLM, vendor_directory],
    views=[invoices, purchase_orders, receipts],
    code_version="langchain-invoices-1",
)
