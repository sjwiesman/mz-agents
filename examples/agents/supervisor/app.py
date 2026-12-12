"""A support supervisor that hands questions to specialist agents: LangGraph's supervisor pattern.

    supervisor (run_agent)  --hand_off-->  billing specialist   (run_agent: statement)            -> BillingFinding
                            --hand_off-->  technical specialist (run_agent: region_status, error_log) -> TechFinding
                            --effects->    refund (commit), link_incident (maintain), reply_to_customer (commit)

Each open ticket is a case. The supervisor reads the ticket and decides who
should look into it. It does not read billing or service data itself: it hands
a question to a specialist, and acts on the structured finding it gets back.
This is LangChain's "subagents as tools" shape of a supervisor
(docs.langchain.com/oss/python/langchain/multi-agent), built on
`mz_workflows.agents` with no framework:

- `hand_off(specialist, question)` is a function entry. The specialist is a
  `Literal`, so the schema the supervisor sees lists the specialists there are,
  and a hand-off to one that does not exist is refused like any argument that
  does not validate. The function runs the specialist's own `run_agent`, with
  its own model observable, instructions, narrower tool list and `output=` model, and
  returns the validated finding as the tool result.
- Each specialist sees only its own entries. The billing specialist reads the
  customer's statement, its key bound to the ticket's customer. The technical
  specialist reads the status of the customer's region and calls the error log
  tool, its customer bound. Neither can act: they report, and the supervisor
  holds the effect entries.
- `Commit(refund, check=...)`. The supervisor chooses the invoice and amount,
  and the check refuses any refund a billing finding of this run did not name. The
  findings are `hand_off`'s state, which the check is given, so a turn the run
  reuses brings the findings it made with it.
  A supervisor cannot be talked into a refund its specialist did not find.
- `Maintain(link_incident)`. A ticket stays linked to an incident while the
  technical finding names one. The model chooses the incident, which is part
  of what the link is, so if it ever names another the engine unlinks the old
  one and links the new.

Why the specialists run in the body, not in steps or child cases: every model
turn is a recorded observation, so a run replays all three loops from the record
and asks a model only from its first turn whose request changed. When the
status page changes, only the technical specialist read it, so only it is asked
again. When its finding comes back the same, the supervisor's request is the
same too, and the supervisor is not asked at all. In a step the finding would
be sealed and never follow the incident. A child case ends with its result
and is fixed too.

A specialist that never finishes returns a fallback finding (`on_limit=`) the
supervisor reads like any other: it escalates to a person. Without it the
specialist's loop would raise AgentTurnLimitError, a NoDecision, through the
supervisor's loop and out of the body, and the whole case would decide nothing.

For each effect, ask: if the reason for this goes away, should it be taken back?

- The refund and the reply: no. Committed, once per ticket.
- The incident link: yes. Maintained, and unlinked when the incident clears.

Settle windows are a second.
"""

from __future__ import annotations

import hashlib
from datetime import timedelta
from typing import Any, Literal

from pydantic import BaseModel, Field

from examples.models import model
from mz_workflows import App, Ctx, Idempotent, ReplayCtx, Workflow, action, observable, view
from mz_workflows.agents import Commit, Function, Maintain, Observe, Read, run_agent

SPECIALIST_TURNS = 4

SUPERVISOR = (
    "You are the first line of customer support. Read the ticket and hand questions to the specialists who "
    "can answer them: billing for charges, invoices and refunds; technical for errors and outages. You may "
    "consult both. Act only on what they find: refund an overcharge the billing specialist found, link the "
    "ticket to an incident the technical specialist found, and reply to the customer once. If no specialist "
    "can help, or a specialist could not reach a finding, tell the customer a person will follow up and "
    "answer needs_human."
)
BILLING = (
    "You are a billing specialist. Answer the question you are given from the customer's statement. A "
    "double charge is two paid invoices for the same period and amount: report the later one and its "
    "amount as the refund. Report what you found; you cannot act."
)
TECHNICAL = (
    "You are a technical specialist. Answer the question you are given from the status of the customer's "
    "region and their recent errors. Report an open incident that explains the errors by its ID. Report "
    "what you found; you cannot act."
)

Specialist = Literal["billing", "technical"]


class Ticket(BaseModel):
    customer_id: str
    subject: str
    body: str


class Account(BaseModel):
    region: str


class Statement(BaseModel):
    invoices: list[dict[str, Any]]


class RegionStatus(BaseModel):
    status: str
    incident_id: str | None
    title: str | None


class BillingFinding(BaseModel):
    """What the billing specialist found."""

    kind: Literal["double_charge", "no_issue", "unresolved"]
    invoice_id: str | None = None
    refund_cents: int | None = Field(default=None, ge=0)
    summary: str


class TechFinding(BaseModel):
    """What the technical specialist found."""

    cause: Literal["incident", "none", "unresolved"]
    incident_id: str | None = None
    summary: str


class Resolution(BaseModel):
    """Where the ticket stands."""

    status: Literal["resolved", "waiting_on_incident", "needs_human"]
    consulted: list[Specialist]
    summary: str


class Refund(BaseModel):
    ticket_id: str
    customer_id: str
    invoice_id: str = Field(description="The invoice the billing specialist found overcharged.")
    amount_cents: int = Field(description="The amount the billing specialist found, in cents.")


class IncidentLink(BaseModel):
    ticket_id: str
    incident_id: str = Field(description="The incident the technical specialist found.")


class Reply(BaseModel):
    ticket_id: str
    customer_id: str
    text: str = Field(description="What to tell the customer.")


tickets = view("support.open_tickets", key="ticket_id", row=Ticket)
accounts = view("support.accounts", key="customer_id", row=Account)
statements = view("billing.statements", key="customer_id", row=Statement)
region_status = view("ops.region_status", key="region", row=RegionStatus)

wf = Workflow("ticket", cases=tickets, grace=timedelta(0))

# Stand-ins for the outside world, so the demo can steer and inspect them.
ERRORS: dict[str, list[str]] = {}  # customer_id -> recent API errors
REFUNDS: list[dict] = []
LINKS: dict[str, str] = {}  # ticket_id -> incident_id, as the helpdesk sees it
REPLIES: list[dict] = []
LOG: list[str] = []  # Every action body that ran, in order.
# Every request each model was asked, so the demo can count what was paid for, and by whom.
PROMPTS: dict[str, list[dict]] = {"supervisor": [], "billing": [], "technical": []}

BILLING_GAVE_UP = BillingFinding(kind="unresolved", summary="The billing specialist did not reach a finding.")
TECH_GAVE_UP = TechFinding(cause="unresolved", summary="The technical specialist did not reach a finding.")


@observable("ops.error_log", version="1", description="This customer's most recent API errors, newest first.")
async def error_log(customer_id: str) -> list[str]:
    return ERRORS.get(customer_id, [])


SUPERVISOR_LLM = model("llm.supervisor", version="supervisor-1", asked=PROMPTS["supervisor"])
BILLING_LLM = model("llm.billing", version="billing-1", asked=PROMPTS["billing"])
TECHNICAL_LLM = model("llm.technical", version="technical-1", asked=PROMPTS["technical"])

SETTLE = timedelta(seconds=1)
ONCE = Idempotent(ttl=timedelta(hours=24))


@action(
    "payments.refund",
    key=("ticket_id",),
    settle=SETTLE,
    idempotency=ONCE,
    description="Refund an overcharge on one of this customer's invoices.",
)
async def refund(args: Refund, idempotency_key: str) -> None:
    LOG.append(f"refund {args.invoice_id}")
    REFUNDS.append(args.model_dump())


@action("helpdesk.unlink_incident", key=("ticket_id",), idempotency=ONCE)
async def unlink_incident(args: IncidentLink, idempotency_key: str) -> None:
    LOG.append(f"unlink {args.ticket_id}")
    LINKS.pop(args.ticket_id, None)


@action(
    "helpdesk.link_incident",
    key=("ticket_id",),
    settle=SETTLE,
    idempotency=ONCE,
    undo=unlink_incident,
    description="Link this ticket to an open incident, so the customer hears when it is fixed.",
)
async def link_incident(args: IncidentLink, idempotency_key: str) -> None:
    LOG.append(f"link {args.ticket_id} {args.incident_id}")
    LINKS[args.ticket_id] = args.incident_id


@action(
    "helpdesk.reply",
    key=("ticket_id",),
    settle=SETTLE,
    idempotency=ONCE,
    detail=("text",),
    description="Reply to the customer on this ticket.",
)
async def reply(args: Reply, idempotency_key: str) -> None:
    REPLIES.append(args.model_dump())


def brief(ticket_id: str, t: Ticket) -> str:
    """What the supervisor is asked: the ticket's words. The customer ID is bound, not told."""
    return f"ticket={ticket_id}\nsubject: {t.subject}\n\n{t.body}"


async def hand_off(
    r: ReplayCtx, bound: dict[str, Any], found: list[Any], *, specialist: Specialist, question: str
) -> Any:
    """Hand a question about this ticket's customer to a specialist and get their finding back.
    billing: charges, invoices, refunds. technical: errors and outages."""
    finding: BillingFinding | TechFinding
    asked = hashlib.sha256(question.encode()).hexdigest()[:12]  # Two hand-offs in one turn are two loops.
    if specialist == "billing":
        result = await run_agent(
            r,
            BILLING_LLM,
            question,
            name=f"billing:{asked}",
            instructions=BILLING,
            output=BillingFinding,
            max_turns=SPECIALIST_TURNS,
            on_limit=BILLING_GAVE_UP,  # Without it the whole case would decide nothing.
            tools=[
                Read(
                    statements,
                    key=bound["customer_id"],
                    fields=("invoices",),
                    missing={"invoices": []},
                    name="statement",
                    description="This customer's invoices: period, amount in cents and status.",
                )
            ],
        )
        finding = result.output
        if finding.kind == "double_charge":
            # What the refund check reads: the state is the findings so far, kept with the turn.
            found = [*found, [finding.invoice_id, finding.refund_cents]]
    else:
        result = await run_agent(
            r,
            TECHNICAL_LLM,
            question,
            name=f"technical:{asked}",
            instructions=TECHNICAL,
            output=TechFinding,
            max_turns=SPECIALIST_TURNS,
            on_limit=TECH_GAVE_UP,
            tools=[
                Read(
                    region_status,
                    key=bound["region"],
                    fields=("status", "incident_id", "title"),
                    description="The service status of this customer's region, with any open incident.",
                ),
                Observe(error_log, bind={"customer_id": bound["customer_id"]}),
            ],
        )
        finding = result.output
    return {"specialist": specialist, **finding.model_dump()}, found


def only_found(ctx: Any, r: Refund, states: dict[str, Any]) -> str | None:
    """Refuses a refund no billing finding of this run named, for that amount."""
    if [r.invoice_id, r.amount_cents] in (states.get("hand_off") or []):
        return None
    return "Refused: refund only an overcharge the billing specialist found, for the amount it found."


@wf.run
async def handle(ctx: Ctx, t: Ticket) -> Resolution:
    region = ctx.rows(accounts, fields=("region",))[t.customer_id].region
    result = await run_agent(
        ctx,
        SUPERVISOR_LLM,
        brief(ctx.key, t),
        name="supervisor",
        instructions=SUPERVISOR,
        output=Resolution,
        tools=[
            Function(hand_off, bind={"customer_id": t.customer_id, "region": region}, state=[]),
            Commit(refund, bind={"ticket_id": ctx.key, "customer_id": t.customer_id}, check=only_found),
            Maintain(link_incident, bind={"ticket_id": ctx.key}),
            Commit(reply, bind={"ticket_id": ctx.key, "customer_id": t.customer_id}, name="reply_to_customer"),
        ],
    )
    return result.output


APP = App(
    [wf],
    actions=[refund, link_incident, unlink_incident, reply],
    observables=[SUPERVISOR_LLM, BILLING_LLM, TECHNICAL_LLM, error_log],
    views=[tickets, accounts, statements, region_status],
    code_version="agent-supervisor-1",
)
