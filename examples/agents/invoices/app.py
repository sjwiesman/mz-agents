"""Invoice exceptions with `mz_workflows.agents`: a model holds what does not match, with no framework.

    model (run_agent)  --reads-->   purchase order, receipts (views, their keys bound to the invoice)
                       --effects->  hold_payment (maintained), email_vendor (approval, then committed)

The same clerk as `langchain_invoices`, written on `mz_workflows.agents`. Each open
invoice is a case. The body offers the model four entries and runs it:

- `Read(purchase_orders, key=inv.po_id, fields=...)` and `Read(receipts, key=inv.po_id, fields=...)`.
  The case binds the key, so the model can read this invoice's purchase order
  and no other. A receipt arriving re-runs the body, and the model is asked
  again from the turn that saw it.
- `Maintain(hold, bind={"invoice_id": ctx.key})`. The model writes only the
  reason. It cannot hold another invoice: `invoice_id` is not in the schema it
  sees, and an `invoice_id` it sends anyway is refused.
- `Commit(email, bind={...}, approval="ap")`. The body reads the vendor's
  contact and binds it as the recipient, so the model writes the body of the
  email and nothing else. A person approves each email before it is requested.

What the entries do that the hand-written tools of `langchain_invoices` do not:

- Nothing is declared while the model is deciding. Its hold and email requests
  are recorded, and declared when it gives its verdict. So the hold is not
  placed while the email waits for a person, where `langchain_invoices` places
  it at once. See "Decide before you maintain" in the guide.
- A rejected email goes back to the model with the reviewer's note. Its revised
  email is a new request, `email_vendor:<invoice>:2`.
- When more goods arrive but still not all, the model is asked again and words
  its reason differently. The hold's `reason` is `detail=`: it is carried with
  the hold and is no part of what the hold is. So this is the same hold, and
  nothing reaches the payments system. Without `detail=` a reworded reason
  would be another version of the hold, which the engine would release and
  place again.
- The email it writes on that later run is worded differently too. Its `body`
  is detail as well, and an email is committed: it was sent once, and nothing
  is sent again. Nobody is asked to approve it.
- `retract="ap"` on the hold. When the model stops asking for the hold, the
  hold is not released at once: a person is asked first, and it stands while
  they decide. Releasing a hold lets money move, and a model can be talked out
  of one by what it reads. Without `retract=` the engine releases it as soon as
  the model's verdict is accepted.

For each effect, ask: if the reason for this goes away, should it be taken back?

- The payment hold: yes. Maintained, with `undo=` releasing it.
- The email to the vendor: no. Once read, it is a fact. Committed, once.

The model is a deterministic stand-in, `clerk_moves`. `examples.models.model`
swaps in a real one when `MZ_WORKFLOWS_MODEL` names it, and `examples.real_models`
plays these scenarios against it.

Settle windows are a second so the demo runs quickly.
"""

from __future__ import annotations

import re
from datetime import timedelta
from typing import Any, Literal

from pydantic import BaseModel, Field

from examples.models import model
from mz_workflows import Ctx, Endpoint, Idempotent, Workflow, action, observable, view
from mz_workflows.agents import Commit, Maintain, Read, run_agent
from mz_workflows.agents.testing import Turn

SYSTEM = (
    "You are an accounts payable clerk. Check the invoice against its purchase order and the goods "
    "received. If it bills for more than was received, hold payment and email the vendor for a credit "
    "note. Then give your verdict."
)


class Invoice(BaseModel):
    vendor_id: str
    po_id: str
    qty: int
    amount_cents: int
    clerk: str | None  # Who works the invoice. The model never sees it.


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
    reason: str = Field(description="Why payment is held, in a few words.")


class VendorEmail(BaseModel):
    invoice_id: str
    vendor_id: str
    to: str
    body: str = Field(description="The text of the email.")


invoices = view("ap.open_invoices", key="invoice_id", row=Invoice)
purchase_orders = view("ap.purchase_orders", key="po_id", row=PurchaseOrder)
receipts = view("ap.receipts", key="po_id", row=Receipt)

wf = Workflow("invoice_review", cases=invoices, grace=timedelta(0))

# Stand-ins for the outside world, so the demo can steer and inspect them.
VENDORS = {"V-1": "ar@acme.example"}
HOLDS: dict[str, str] = {}  # invoice_id -> reason, as the payments system sees it
LOG: list[str] = []  # Every action body that ran, in order.
EMAILS: list[dict] = []
PROMPTS: list[dict] = []  # Every request the model was asked, so the demo can count what was paid for.


def clerk_moves(turn: Turn) -> list[tuple[str, Any]] | str:
    """A stand-in model: looks up the facts, then holds and emails, or approves. A rejected email
    is written again, more politely."""
    facts = dict(re.findall(r"(\w+)=(\S+)", turn.brief))
    if "get_receipts" not in turn.seen:
        return [("get_purchase_order", {}), ("get_receipts", {})]
    billed, received = int(facts["billed_qty"]), turn.seen["get_receipts"]["received_qty"]
    if billed <= received and billed <= turn.seen["get_purchase_order"]["qty"]:
        return [("final_result", {"decision": "approve", "reason": f"all {billed} billed units received"})]
    why = f"billed {billed} units, received {received}"
    if "hold_payment" not in turn.seen:
        return [("hold_payment", {"reason": why})]
    mails = [args for name, args in turn.calls if name == "email_vendor"]
    ask = f"Please send a credit note for {billed - received} units on invoice {facts['invoice']}."
    if not mails:
        return [("email_vendor", {"body": f"You overbilled us. {ask}"})]
    if "email_vendor" in turn.errors and len(mails) == 1:
        return [("email_vendor", {"body": f"We received {received} of the {billed} units billed. {ask}"})]
    return [("final_result", {"decision": "hold", "reason": why})]


# The model, called through an observable: each turn's answer is recorded per case by its request.
LLM = model("llm.clerk", clerk_moves, version="clerk-stand-in-1", asked=PROMPTS)


@observable("vendor.directory", version="1")
async def vendor_directory(vendor_id: str) -> str:
    return VENDORS[vendor_id]


SETTLE = timedelta(seconds=1)
ONCE = Idempotent(ttl=timedelta(hours=24))


@action("payments.release", key=("invoice_id",), idempotency=ONCE)
async def release(args: Hold, idempotency_key: str) -> None:
    LOG.append(f"release {args.invoice_id}")
    HOLDS.pop(args.invoice_id, None)


@action(
    "payments.hold",
    key=("invoice_id",),
    settle=SETTLE,
    idempotency=ONCE,
    undo=release,
    detail=("reason",),  # Wording: a hold with another reason is the same hold.
    description="Hold payment of this invoice.",
)
async def hold(args: Hold, idempotency_key: str) -> None:
    LOG.append(f"hold {args.invoice_id}")
    HOLDS[args.invoice_id] = args.reason


@action(
    "vendor.email",
    key=("invoice_id",),
    settle=SETTLE,
    idempotency=ONCE,
    detail=("body",),
    description="Email the vendor's accounts receivable contact about this invoice.",
)
async def email(args: VendorEmail, idempotency_key: str) -> None:
    EMAILS.append(args.model_dump())


def brief(invoice_id: str, inv: Invoice) -> str:
    """What the model is asked. Only what the decision depends on: the clerk is left out."""
    return f"Review invoice={invoice_id} billed_qty={inv.qty}"


@wf.run
async def review(ctx: Ctx, inv: Invoice) -> Verdict:
    contact = await ctx.observe(vendor_directory, inv.vendor_id)
    result = await run_agent(
        ctx,
        LLM,
        brief(ctx.key, inv),
        instructions=SYSTEM,
        output=Verdict,
        tools=[
            Read(
                purchase_orders,
                key=inv.po_id,
                fields=("qty", "unit_price_cents"),
                name="get_purchase_order",
                description="This invoice's purchase order: quantity ordered and unit price.",
            ),
            Read(
                receipts,
                key=inv.po_id,
                fields=("received_qty",),
                missing={"received_qty": 0},
                name="get_receipts",
                description="The goods received so far against this invoice's purchase order.",
            ),
            Maintain(hold, bind={"invoice_id": ctx.key}, name="hold_payment", retract="ap"),
            Commit(
                email,
                bind={"invoice_id": ctx.key, "vendor_id": inv.vendor_id, "to": contact},
                approval="ap",
                name="email_vendor",
            ),
        ],
    )
    return result.output


ENDPOINT = Endpoint(
    [wf],
    actions=[hold, release, email],
    observables=[LLM, vendor_directory],
    views=[invoices, purchase_orders, receipts],
    code_version="agent-invoices-1",
)
