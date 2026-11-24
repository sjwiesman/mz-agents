"""Invoice exceptions with a LangChain agent: hold what does not match, release what comes right.

    body:  build the agent (Bridge)  ->  model turn  ->  read PO, receipts, vendor  ->  model turn
           ->  hold_payment (maintain)  ->  email_vendor (approval, then commit)  ->  Verdict

Each open invoice is a case. A LangChain agent (`create_agent`) checks the
invoice against its purchase order and the goods received, and holds payment
of an invoice that bills for more than arrived, asking the vendor for a credit
note. The same agent is wired two ways, one workflow each.

`invoice_review` runs the agent in the body and routes everything it does
outside the process through mz-agents with `mz_agents.integrations.langchain`:

- Each model turn is a `model_tool` call, recorded per case by its transcript.
  A run replays the agent from the top and asks the model only from the first
  turn whose input changed.
- The purchase order and the receipts are views, read by LangChain tools that
  call `ctx.read`. Their reads are premises: a receipt arriving re-runs the body.
- The vendor directory is an existing LangChain tool, adapted by `remote_tool`,
  so its answers are recorded too.
- `hold_payment` and `email_vendor` are actions the model calls as tools. The
  body pins the invoice they act on, so the model can only act on its own case.
- LangChain's `HumanInTheLoopMiddleware` gates the vendor email. Its interrupt
  becomes an approval request in the `ap` queue, and the answer resumes the
  agent.

`invoice_review_coarse` runs the whole agent inside one `@tool` body instead.
The body passes it the invoice, purchase order and receipts, and its tools act
on the world directly. It is simpler, and it shows what is lost: any change to
those facts asks the model every turn again, the hold it placed is never
released, and nobody can be asked to approve the email.

For each effect, ask: if the reason for this goes away, should it be taken back?

- The payment hold: yes. When the missing goods arrive, payment should go
  ahead. Maintained, with `undo=` releasing it.
- The email to the vendor: no. Once read, it is a fact. Committed, once.

Set MZ_LANGCHAIN_MODEL (an `init_chat_model` name such as
"anthropic:claude-opus-5-5") to ask a real model. The demo's assertions are
written for the deterministic stand-in, `ClerkModel`.

Settle windows are a second so the demo runs quickly.
"""

from __future__ import annotations

import os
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
from pydantic import BaseModel, Field

from mz_agents.integrations.langchain import Bridge, model_tool, remote_tool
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
    reason: str = Field(description="Why payment is held, for the payments team")


class VendorEmail(BaseModel):
    invoice_id: str
    vendor_id: str
    to: str = Field(description="The vendor's accounts receivable address")
    body: str = Field(description="What to ask the vendor")


invoices = view("ap.open_invoices", key="invoice_id", row=Invoice)
invoices_coarse = view("ap.open_invoices_coarse", key="invoice_id", row=Invoice)
purchase_orders = view("ap.purchase_orders", key="po_id", row=PurchaseOrder)
receipts = view("ap.receipts", key="po_id", row=Receipt)

wf = Workflow("invoice_review", cases=invoices)
coarse = Workflow("invoice_review_coarse", cases=invoices_coarse)

# Stand-ins for the outside world, so the demo can steer and inspect them.
VENDORS = {"V-1": {"name": "Acme Fasteners", "contact": "ar@acme.example"}}
HOLDS: dict[str, str] = {}  # invoice_id -> reason, as the payments system sees it
EMAILS: list[dict] = []
PROMPTS: list[list[dict]] = []  # Every transcript the model was asked, so the demo can count what was paid for.

LOOKUPS = ("get_purchase_order", "get_receipts", "vendor_profile")


class ClerkModel(BaseChatModel):
    """A stand-in model: looks up what it can, then holds and emails, or approves. It reads the
    facts (`key=value` pairs) from the whole transcript, so it works whether the facts come from
    tool results or from the prompt."""

    tool_names: list[str] = Field(default_factory=list)

    @property
    def _llm_type(self) -> str:
        return "clerk-stand-in"

    def bind_tools(self, tools: Any, **kwargs: Any) -> ClerkModel:
        names = [t["function"]["name"] if isinstance(t, dict) else t.name for t in tools]
        return self.model_copy(update={"tool_names": names})

    def _generate(self, messages: list[BaseMessage], stop: Any = None, run_manager: Any = None, **_: Any):
        PROMPTS.append([{"role": m.type, "content": m.content} for m in messages])
        turn = sum(1 for m in messages if isinstance(m, AIMessage))
        calls = self._next(messages)
        tool_calls = [{"name": n, "args": a, "id": f"call-{turn}-{i}"} for i, (n, a) in enumerate(calls)]
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content="", tool_calls=tool_calls))])

    def _next(self, messages: list[BaseMessage]) -> list[tuple[str, dict]]:
        text = " ".join(str(m.content) for m in messages)
        facts = dict(re.findall(r"(\w+)=(\S+)", text))
        called = {c["name"] for m in messages if isinstance(m, AIMessage) for c in m.tool_calls}
        args = {
            "get_purchase_order": {"po_id": facts.get("po")},
            "get_receipts": {"po_id": facts.get("po")},
            "vendor_profile": {"vendor_id": facts.get("vendor")},
        }
        lookups = [(n, args[n]) for n in LOOKUPS if n in self.tool_names and n not in called]
        if lookups:
            return lookups
        billed, received = int(facts["billed_qty"]), int(facts.get("received_qty", 0))
        if billed <= received and billed <= int(facts["ordered_qty"]):
            return [("Verdict", {"decision": "approve", "reason": f"all {billed} billed units received"})]
        why = f"billed {billed} units, received {received}"
        if "hold_payment" not in called:
            return [("hold_payment", {"reason": why})]
        if "email_vendor" not in called:
            body = f"Invoice {facts['invoice']}: {why}. Please send a credit note for {billed - received}."
            return [("email_vendor", {"to": facts["contact"], "body": body})]
        return [("Verdict", {"decision": "hold", "reason": why})]


def make_model() -> BaseChatModel:
    name = os.environ.get("MZ_LANGCHAIN_MODEL")
    if name is None:
        return ClerkModel()
    from langchain.chat_models import init_chat_model

    return init_chat_model(name)


MODEL_VERSION = os.environ.get("MZ_LANGCHAIN_MODEL", "clerk-fake") + ".1"


@lc_tool
def vendor_profile(vendor_id: str) -> str:
    """The vendor's name and accounts receivable contact, from the vendor directory."""
    v = VENDORS.get(vendor_id)
    return f"vendor={vendor_id} name={v['name'].replace(' ', '_')} contact={v['contact']}" if v else "no such vendor"


# The model and the vendor directory as mz-agents tools: answers recorded per case by their arguments.
LLM = model_tool("llm.clerk", make_model, version=MODEL_VERSION)
VENDOR = remote_tool(vendor_profile, version="1")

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


def brief(invoice_id: str, inv: Invoice) -> str:
    """What the agent is asked. Only what the decision depends on: the clerk is left out."""
    return f"Review invoice={invoice_id} po={inv.po_id} vendor={inv.vendor_id} billed_qty={inv.qty}"


def ledger(ctx: Ctx) -> list[BaseTool]:
    """LangChain tools over views. Async, so they run on the agent's loop with the rest of the run."""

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

    return [get_purchase_order, get_receipts]


@wf.run
async def review(ctx: Ctx, inv: Invoice) -> Verdict:
    lc = Bridge(ctx)
    agent = create_agent(
        lc.model(LLM),
        tools=[
            *ledger(ctx),
            lc.tool(VENDOR),
            lc.maintain(
                hold,
                name="hold_payment",
                description="Hold payment of this invoice. Released if a later review no longer holds it.",
                fixed={"invoice_id": ctx.key},
            ),
            lc.commit(
                email,
                name="email_vendor",
                description="Email the vendor about this invoice. Sent once.",
                fixed={"invoice_id": ctx.key, "vendor_id": inv.vendor_id},
            ),
        ],
        system_prompt=SYSTEM,
        response_format=ToolStrategy(Verdict),
        middleware=[HumanInTheLoopMiddleware(interrupt_on={"email_vendor": True})],
        checkpointer=InMemorySaver(),  # Lives for this run only. The engine's record is what lasts.
    )
    state = await lc.run(agent, {"messages": [{"role": "user", "content": brief(ctx.key, inv)}]}, queue="ap")
    return state["structured_response"]


@lc_tool
def hold_now(invoice: str, reason: str) -> str:
    """Hold payment of an invoice."""
    HOLDS[invoice] = reason
    return f"held {invoice}"


@lc_tool
def email_now(invoice: str, to: str, body: str) -> str:
    """Email a vendor."""
    EMAILS.append({"invoice_id": invoice, "to": to, "body": body})
    return f"emailed {to}"


@tool("agent.review_invoice", version=MODEL_VERSION)
async def review_whole(invoice_id: str, facts: str) -> Verdict:
    """The whole agent as one tool: its answer is recorded by the facts it was given, and everything
    inside it, model turns and effects alike, runs again when they change."""

    @lc_tool
    def hold_payment(reason: str) -> str:
        """Hold payment of this invoice."""
        return hold_now.invoke({"invoice": invoice_id, "reason": reason})

    @lc_tool
    def email_vendor(to: str, body: str) -> str:
        """Email the vendor about this invoice."""
        return email_now.invoke({"invoice": invoice_id, "to": to, "body": body})

    agent = create_agent(
        make_model(),
        tools=[vendor_profile, hold_payment, email_vendor],
        system_prompt=SYSTEM,
        response_format=ToolStrategy(Verdict),
    )
    state = await agent.ainvoke({"messages": [{"role": "user", "content": facts}]})
    return state["structured_response"]


@coarse.run
async def review_coarse(ctx: Ctx, inv: Invoice) -> Verdict:
    po = ctx.get(purchase_orders, inv.po_id)
    r = ctx.read(receipts, inv.po_id)
    facts = f"{brief(ctx.key, inv)} ordered_qty={po.qty} received_qty={r.received_qty if r else 0}"
    return await ctx.tool(review_whole, ctx.key, facts)


ENDPOINT = Endpoint(
    [wf, coarse],
    actions=[hold, release, email],
    tools=[LLM, VENDOR, review_whole],
    views=[invoices, invoices_coarse, purchase_orders, receipts],
    code_version="langchain-invoices-1",
)
