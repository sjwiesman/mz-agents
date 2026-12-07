# Examples

Each example is an SDK endpoint (`app.py`) and a demo (`demo.py`). A demo
creates a scratch database with the example's tables, deploys the engine from the
app's manifest, runs the runtime against the app in-process, and plays scenarios.
It narrates what happens and asserts it as it goes. The demos double as tests (`tests/examples`).

The workflow examples ask their model through observables (`@observable`) whose bodies are
deterministic stand-ins that read their prompts, so they need no credentials. The agent examples
ask a real model, so they need one and its API key.

Start Materialize, then run a demo from the repository root:

```
docker run -d --name mz-workflows-dev -p 16875:6875 materialize/materialized:v26.47.0
uv run python -m examples.workflows.refunds.demo
uv run python -m examples.workflows.dunning.demo --keep   # keep the database to inspect it
```

Set `MZ_URL` to use another Materialize. The default is
`postgresql://materialize@localhost:16875/materialize`.

Every example answers the same question for each effect: if the reason for it
goes away, should it be taken back? An effect that should is maintained
(`ctx.maintain`), and the engine undoes or edits it as the data changes. One
that should not is committed (`ctx.commit`), and is sent once. Each app's
docstring walks through that question for its own effects, and the sections
below list what each example shows.

To run an example as real processes instead (the runtime, and a worker that
serves the example's endpoint and connects to it over a WebSocket), create its
tables, deploy it, run the runtime, and connect a worker:

```
export MZ_URL=postgresql://materialize@localhost:16875/materialize
uv run python -m examples.setup workflows/refunds
uv run mz-workflows deploy examples.workflows.refunds.app:ENDPOINT
uv run mz-workflows run &
uv run mz-workflows serve examples.workflows.refunds.app:ENDPOINT --runtime ws://127.0.0.1:8766
```

The runtime listens on `127.0.0.1:8766` unless `--listen` says otherwise. The
worker may start before the runtime: it keeps connecting until it is admitted.

For development, `mz-workflows dev` does the same in one process: it deploys the
engine, runs the runtime on a free local port, connects a worker to it, and
prints the runtime's `ws://` URL. The worker and the runtime still talk over a
WebSocket.

```
uv run mz-workflows dev examples.workflows.refunds.app:ENDPOINT
```

Then add a ticket from any SQL client and watch it resolve:

```sql
INSERT INTO support.orders VALUES ('o-9', 9000, NULL);
INSERT INTO payments.payment_state VALUES ('o-9', 0, false);
INSERT INTO support.open_tickets VALUES ('case-9', 'o-9', 'cust-1', 'email', 'Cracked lid, refund $40');
SELECT * FROM agents.case_results;
```

The examples in `agents/` take their model from the environment:
`MZ_WORKFLOWS_MODEL=anthropic:<model>`, `openai:<model>` or `openai:auto` (the newest
`gpt-<n>` the key can use), with the provider's API key:

```
MZ_WORKFLOWS_MODEL=anthropic:claude-opus-5-5 ANTHROPIC_API_KEY=... uv run python -m examples.agents.trip.demo
```

A real model words things its own way and takes its own path, so an agent demo
does not assert each turn. It checks what must hold whatever the model decides:
what the entries bind, what waits for a person, what is sent once, what the model
must not be able to read. It prints what the model did, and fails when a check
does. Each run costs a few dozen model calls. Without `MZ_WORKFLOWS_MODEL`,
`tests/examples` skips the agent demos.

For the workflow examples, to ask a real model, replace a model observable's body with a call to it, for example
through the Anthropic Python SDK, bump the observable's `version`, and set the model's
credentials, such as `ANTHROPIC_API_KEY`, where the endpoint runs. The examples'
prompts were written for the stand-ins, so expect different decisions. See
[Observables](../docs/guide/programming/observables.md#call-a-model).

## Workflows

In `examples/workflows/`. A workflow's body decides; where it asks a model, the model answers through an observable.

### refunds

A support agent for order problems. It classifies each ticket, checks the
carrier and the payment, and refunds, reships or replies. A refund over the
automatic limit waits for a person to approve it.

#### What it shows

- Two steps in one body (`triage`, `choose`).
- A carrier observable called in parallel with a model observable.
- An approval request withdrawn when a chargeback arrives.
- A fraud-review child case shared by one customer's tickets, with
  best-of-three model votes told apart by an extra observable argument.

### rebooking

A container whose sailing slips past its delivery date is rebooked onto a
sailing that still arrives in time.

#### What it shows

- A long-running decision under a moving world: space on the chosen sailing is
  taken while an approval waits, and the body decides again with fewer options.
- A recovered ETA that withdraws everything the case did.

### assistant

A chat assistant. Each user message gets one reply, and the conversation stays
open until the user says goodbye.

#### What it shows

- An agent loop over events with `ctx.each`, one iteration per message.
- An iteration is fixed once it ends, so each message costs only its own model
  turns and each reply is sent once.

### langchain_invoices

An accounts payable agent built with LangChain's `create_agent`. It checks each
open invoice against its purchase order and the goods received, holds payment
of an invoice that bills for more than arrived, and asks the vendor for a credit
note. Needs the `langchain` extra (`uv sync --extra langchain`).

#### What it shows

- Every model turn as a recorded observation (`model`): a re-run replays
  the agent and asks the model only from the first turn whose transcript
  changed. A clerk assigned to the invoice costs no model call, and the
  missing goods arriving cost one.
- LangChain tools written in the body that read views (`ctx.rows`), call a
  recorded outside service (`ctx.observe`), or declare effects (`ctx.maintain`,
  `ctx.commit`), and return that a declared effect is requested, not done.
- The agent stops calling `hold_payment`, so the maintained hold is released by
  its `undo=`. The committed email stays sent.
- `HumanInTheLoopMiddleware` asked as `ctx.approval`. The agent is built with no
  checkpointer: `run_agent` gives it one that lasts for a single run.

### late_orders

A carrier delay puts an order past its promised date. The model tracks the
parcel, finds stock and quotes shipping, then the case reserves a unit, books a
replacement shipment, emails the customer and notes the plan on the order page.

#### What it shows

- A model choosing tools in a loop inside a step keyed by its arguments: a
  parcel reclassified from a weather delay to damaged is a new investigation,
  and the old one stays sealed.
- `fields=` on a read, so the carrier's constant ETA revisions wake nothing.
- Maintained effects with `undo=` (release the unit, cancel the booking) and
  `update=` (edit the note in place), next to a committed email that is never
  sent twice.
- On dispatch the body commits the reservation and booking, so they stay, and returns `ctx.end`.
- A parcel that recovers on its own, which undoes the whole reship.

### account_health

An account's weekly usage drops. The model reads usage by feature, recent
tickets and the week's release notes, explains the drop, and the case opens a
task for the account manager, links the bug behind the drop and drafts outreach
to the customer.

#### What it shows

- Three observables asked at once inside a step keyed by account and week.
- Usage ticking in during the week re-runs the body but not the model, and
  edits nothing.
- Every effect maintained: when usage recovers, the task closes, the bug link
  goes and the draft is withdrawn.
- A drop in a later week, with no bug behind it, as a new investigation with
  no bug link.

### incident_triage

An incident opens. The model queries the telemetry until it names the cause,
the owning team and the severity. The case posts a status update and pages the
owning team's on-call, and ends when the incident is resolved.

#### What it shows

- `ctx.loop` as sealed checkpoints: once the conclusion is sealed, an on-call
  handoff re-routes the page without asking the model or querying again.
- A read-only query observable whose answers are recorded, so new telemetry wakes
  nothing.
- A committed status update next to a maintained page, and a resolution that
  ends the case and resolves the page.

### product_copy

A model writes each listed product's headline and copy in the brand's voice,
and the case publishes it to the storefront.

#### What it shows

- A model's answer recorded per (observable, version, prompt): a spec change edits the
  copy in place, and a spec changed back reuses the earlier answer.
- `fields=` on a read, so a price change re-runs nothing and costs nothing.
- `undo=` and `update=` on one action: discontinuing a product unpublishes it.
- How to move to a new model by bumping the observable's `version` and rolling cases
  over with `Client.rollout`.

### cloud_environments

A cloud environment from trial to paid or wiped: limits set by its plan, a
warning before the trial ends, a suspension after it, and a wipe of a trial that
lapses. No model is involved.

#### What it shows

- Deadlines computed by temporal filters in the cases view, so the body never
  waits and a moved trial end moves every deadline.
- Limits maintained and changed in place with `update=` when sales upgrades a
  trial or the customer pays.
- A suspension lifted by `undo=` when the trial is extended.
- Committed emails, and `ctx.end` on a wipe, which cannot be taken back.

### dunning

An unpaid invoice gets reminders on days 1, 3 and 7 after it is due and a
suspension on day 14, until it is paid. No model is involved.

#### What it shows

- `ctx.sleep_until` over a schedule held in a policy table finance can edit.
- Committed reminders that stay sent when the invoice is paid.
- Paying ends the case: the suspension is lifted by `undo=`, and reminders not
  yet sent are withdrawn.
- When sleeping suits a body, compared with `cloud_environments`, which never
  waits.

### entitlements

Two workflows in one endpoint. `subscription` keeps a customer's access in step
with their subscription through plan changes, pauses and resumes.
`recall_hold` holds the open orders of a recalled SKU in the warehouse until
the recall is lifted. No model is involved.

#### What it shows

- A grant revoked by `undo=` on a pause, granted again on a resume, and changed
  in place by `update=` on a plan change.
- A welcome email committed once per subscription, however often the body runs.
- A one-line body: the cases view says when the reason for a hold is gone, and
  the engine releases it.

### reorder

A SKU that dips below its reorder point gets a purchase order sized from the
last 28 days of sales. A buyer reviews large orders. No model is involved.

#### What it shows

- Why a purchase order is committed, not maintained: placing it is what ends
  the dip.
- The settle window: stock that wobbles across the reorder point orders nothing.
- A sealed planning step, so later sales do not change an order being placed.
- A buyer request that leaves the queue when stock recovers before the answer.
- A supplier cancellation as plain data, which starts a new case.

### trip_booking

A trip's flight, hotel and car are booked in order, and the itinerary is
mailed. No model is involved.

#### What it shows

- A saga: each booking maintained, with its cancellation built from the
  confirmation number by `undo_args=`. Cancelling the trip cancels every booking,
  newest first.
- A hotel change books the new hotel and cancels the old one, leaving the
  flight and car alone.
- A temporal view that ends the case at departure, so the bookings are
  committed from then on.
- A sold-out car (a `permanent=` error) unwinding the rest with `ctx.undo()`.

### data_quality

Each failing SQL check gets a ticket that shows how many rows fail now, and
closes when the check passes. No model is involved.

#### What it shows

- The smallest maintained effect: one `ctx.maintain` with `update=` and
  `undo=`, driven entirely by a cases view.
- A check that fails again after passing opens a new ticket.

### mcp_helpdesk

A late order gets a helpdesk ticket and a message to the customer. The model
works the order with tools served by the helpdesk's MCP server, written with
the official MCP Python SDK (`server.py`). Needs `mz-workflows[mcp]`.

#### What it shows

- MCP read-only tools declared as `@observable`s from the server's tool listing with
  `McpServer.observables` (`mz_workflows.agents.mcp`), versioned by a digest
  of their schemas.
- A body that classifies what the model asks for: MCP reads go through
  `ctx.observe`, and effects are intents the body turns into actions, supplying
  the business key and the idempotency key itself.
- A maintained ticket created, escalated (`update=`) and closed (`undo=`)
  through MCP tools, with a lost answer retried under the same idempotency key.
- A committed message through an MCP tool that takes no idempotency key.
- A restart, then a change that asks the model again: the MCP server hears
  nothing.

### payables

An accounts payable clerk built with the OpenAI Agents SDK (`Agent`,
`Runner`, `@function_tool`, a handoff and `needs_approval`) runs in the body
through `mz_workflows.agents.openai_agents`. It pays, holds or escalates
each open invoice. Install the extra with `uv sync --extra openai-agents`.

#### What it shows

- Every model turn as a recorded observation (`model`): a re-run replays
  the agent and asks the model only from the first turn whose transcript
  changed.
- Function tools that read views (`ctx.rows`), call a recorded outside
  service (`ctx.observe`), or declare effects (`ctx.maintain`, `ctx.commit`), and
  return that a declared effect is requested, not done.
- A receipt posted under a held invoice: the model is asked again from the
  turn that read it, the hold is released by `undo=`, and the vendor email
  stays sent once.
- `needs_approval` asked as `ctx.approval`: approving re-runs the body, which
  asks the model nothing it already answered.
- A handoff to a fraud desk, taken back when treasury verifies the vendor's
  bank details.

### ar_sync

Every posted AR payment in the operating system is mirrored into the
accounting system, with its invoice applications, until its period closes. No
model is involved.

#### What it shows

- A replacement for notify-then-fetch. There is no change message for a
  consumer to read and then query back. The payment's row is the case, and
  the body reads it at the timestamp that woke it, so the posting is never
  empty and never half applied.
- A payment and its applications written in one transaction, read as one
  object through a `jsonb_agg` view.
- A correction edited in place with `update=`, and a reversal voided with
  `undo=`.
- The settle window: a payment keyed in and reversed within it is never sent.
- Period close as data: the body reads the period and returns `ctx.end`, which
  commits the posting, so later corrections leave the accounting system alone.

## Agents

In `examples/agents/`. A model is offered views, observables and actions through `mz_workflows.agents`, and decides which to use.

### invoices

The accounts payable clerk of `langchain_invoices`, on `mz_workflows.agents`: no
framework, and no hand-written tools. The body offers the model two reads, a
maintained hold and a committed email.

#### What it shows

- `Read`, `Maintain` and `Commit` entries built from the declared views and
  actions, with the invoice, the vendor and the recipient bound by the case.
  The model is shown `hold_payment(reason)` and `email_vendor(body)`.
- Effects declared when the model gives its verdict, not as it asks for them:
  the hold is not placed while the email waits for a person.
- A rejected email told to the model, and its revised email asked as a second
  approval request.
- A model asked again that words its reason and its email differently. Both
  fields are `detail=` on their actions, so these are the effects that already
  happened: nothing is sent, and nobody is asked.
- `retract="ap"` on the hold: when the model stops asking for it, a person
  agrees before it is released, and it stands while they decide.

### helpdesk

The late-order support agent of `mcp_helpdesk`, with its tool menu and its
dispatch replaced by a `Toolbox`. The body keeps its own model loop. Needs
`mz-workflows[mcp]`.

#### What it shows

- MCP read tools as entries, with an argument bound: the model can look up the
  order's customer and no other.
- A model that opens a ticket and raises its priority in one conversation. The
  toolbox keeps its last request, so the helpdesk gets one update.
- `model_chooses_key`: the model writes each message's subject, so a budget on
  the action limits how many messages a customer gets.
- A customer profile that carries an instruction for the model. Whether or not
  the model follows it, the bindings keep it to this customer's record and the
  budget to two messages. What the model writes is its own.
- A model that does not finish returns `ctx.keep().output`: the ticket an
  earlier run opened stays open, and the case's outcome is unchanged.

### late_orders

A late-order rescue with the model in a step. It investigates and returns a
plan, and the body reserves stock and books the shipment from the plan.

#### What it shows

- `run_agent(..., output=Plan)` in a step: a finished investigation is fixed,
  and another delay is another investigation.
- Maintained effects declared by the body from the plan, so no model decision
  can take them back.
- `Read(orders, where={...}, fields=...)`: the parcel's scan mentions another
  customer's order, and a model that asks for it is told there is no such row.
- A function over `ctx` as an entry, refusing a warehouse that is not ours.
- `on_limit=`: an investigation that does not finish returns a fallback plan
  and declares nothing.

### assistant

The chat assistant, on `mz_workflows.agents`: one `run_agent` call per message,
with the conversation carried from turn to turn.

#### What it shows

- `run_agent` in an iteration of `ctx.each`, continuing from the messages the
  previous turn returned.
- A `Commit` entry in an iteration, with the turn bound: a hand-off to a
  person, once per turn.
- A per-customer `where=` on a read the model keys itself.

### hr

An HR assistant under contextual security, in the shape Workday gives the
term: what a person may see follows from where they sit in an organization and
which roles they hold. The policy is SQL in `demo.py`: a `WITH MUTUALLY
RECURSIVE` view closes the organization tree, and an access list joins it with
role assignments, security groups and domain policies.

#### What it shows

- `Policy(grants)`: the access list, read as a view, decides what the model may
  read (`permit=` on a `Read`) and ask for (`check=` on a `Commit`).
- A manager is told the pay of a worker two organizations down, and "no such
  row" for a worker elsewhere. The refused row is never read.
- One `UPDATE` moves an organization. The pay the model read earlier in the
  conversation is withdrawn from what it is shown, with everything the model
  wrote and every tool result after it, so it cannot repeat it. A person's own
  messages stay. What the model already said, and what was already sent, is
  not taken back.
- A request waiting for approval is withdrawn when its grant goes.
- `Policy.guard`: a change approved and waiting at the gate is held when its
  grant goes, and sent when the grant returns.

### trip

A trip planner as a saga driven by a model: it books a fare and a hotel, and
the engine cancels the legs it drops when it plans again.

#### What it shows

- Bookings as `Maintain` entries with `undo=`: a hotel that sells out is
  cancelled and another booked, and the flight is left alone.
- `handle.confirmed`: the itinerary is mailed once both bookings happened,
  without the body waiting for them.
- An over-cap fare waits for the travel desk, `Approval(when=...)`, and the
  earlier bookings stand while the desk decides.
- `check=` refusing a fare the trip does not list, or a price that is not the fare's.

### supervisor

A supervisor that hands a support ticket to a billing or a technical
specialist, each an agent of its own with a narrower tool list.

#### What it shows

- One agent run from another's function entry, returning a structured finding.
- Only the agent whose data changed is asked again.
- A hand-off to a specialist that does not exist, and a finding that does not
  validate, both told to the model that made them.

### oncall

On-call triage over slow and flaky services.

#### What it shows

- Several `@observable` calls in one model turn.
- `Observe(expire_after=...)`: a refreshed answer that is unchanged asks no model.
- `Observe(timeout=...)` and an observable that fails for good, both told to the model,
  which works around them.
- A page raised in place by `update=` and resolved by `undo=`, driven by
  refreshed observations alone.

### goodwill

Support tickets drawing store credit from one daily pool.

#### What it shows

- A value `Budget` across cases that makes a credit wait, and a rate budget
  per customer that refuses one.
- A credit taken back in one case freeing the pool for a case that waits.
- `handle.settled`: the body reports "waiting", "credited" or "refused"
  without waiting on the credit.
- `retract=Approval(when=...)`: a person agrees before a large credit is
  revoked.

## Testing without the engine

`run_step` and `check_stable` (from `mz_workflows.testing`) run workflow code in
memory, exactly as the endpoint runs it, with no Materialize. Rows come from a
mapping of views to rows, and observables (a model's among them), approvals and
awaited effects from `answers`, by their name or object. Steps, iterations and children run in memory too.

```python
from examples.workflows.refunds.app import Evidence, Intent, Payment, Policy, Remedy, choose, decide, payments, policy
from mz_workflows.testing import run_step

ev = Evidence(
    order_id="o-1", customer_id="cust-1", total_cents=60000, intent=Intent(kind="damaged", claims=[]), tracking=None
)
run = run_step(
    choose,
    ev,
    rows={
        payments: {"o-1": Payment(open_chargeback=False)},
        policy: {"default": Policy(auto_limit_cents=20000, fraud_review_over_cents=100000)},
    },
    answers={decide: Remedy(kind="refund", amount_cents=50000, rationale="damaged")},
)
assert run.status == "pending"  # it waits for a person
assert [r.name for r in run.requests] == ["refund"]
```

Pass a whole workflow to run its body on one input: `run_step(wf, ticket, ...)`.
The run reports `status`, `output`, `effects` (with decoded args), the
`requests` nothing answered, and the keys it `reads`.

`check_stable` checks the rule a body must keep: an effect that happens must not
change what the body declares. It runs the body, lets every declared effect
happen through `apply` (which changes the in-memory world as the action would),
runs again, and fails naming the first declaration that went away and the reads
that changed. A decision that reads a field its own effect changes belongs in a
step, which is fixed once it returns.

```python
from mz_workflows.testing import check_stable


def refunded(world, r):
    world.table(payments).update(r.order_id, refunded_cents=r.amount_cents)


check_stable(
    wf,
    ticket,
    world={orders: {...}, payments: {...}, policy: ...},
    answers={classify: ..., decide: ..., "refund": "approved", write_reply: "..."},
    apply={refund: refunded},
)
```

`tests/examples/test_stable.py` runs it on every example. It also shows a real
instability: the rebooking body offers only sailings with free space, so when
its own rebooking takes the last slot, the next run no longer offers that
sailing and withdraws the rebooking it already made.

## Asking why a case waits

`mz-workflows why <workflow> <case>` (or `print(client.case(wf, case).describe())`)
says where a case stands and what it waits for, including the steps,
iterations and children under it, so you need not know their case IDs. With
the refunds endpoint running under `mz-workflows dev`, a $500 refund waits for a
person inside the `choose` step:

```
$ uv run mz-workflows why --url $MZ_URL order_exception case-7
order_exception/case-7: waiting, run 2 on refunds-1 (read result:case:order_exception.triage/case-7%2Ftriage%2F3b598f0f083534c1)
  waits on step choose (order_exception.choose/case-7/choose/e2a09a7d8c9444b7)
  asks a person: refund
  order_exception.choose/case-7/choose/e2a09a7d8c9444b7: waiting, run 2 on refunds-1 (read result:9da2e5c337cc8d860d424d9919d1ba6e)
    waits on approval 'refund' in queue refunds, until 2026-11-10T22:39:42+00:00
  finished under it: 1
```

It also shows effects held at the gate or held by a run that waits, the undos
running for a stopped case, and steps an undo voided. `CaseHandle.describe()` returns the same
as a `CaseDescription`.

## Exporting an audit trail

`mz-workflows export --since <time>` writes the runs, intents, outbox rows and
seals stamped at or after `<time>` as JSON lines, from the engine's tables and
from the archive tables that maintenance moves finished cases to. `<time>` is
epoch milliseconds or an ISO 8601 time, UTC when it names no zone:

```
$ uv run mz-workflows export --url $MZ_URL --since 2026-11-01 --out audit.jsonl
exported 5120 rows
$ head -1 audit.jsonl
{"table":"runs","archived_at":1762981200000,"row":{"run_id":"5f29...","workflow":"order_exception",...}}
```

`archived_at` is null for a row maintenance has not moved. A row is written
once even when two maintenance passes both archived it. Calls, approvals,
logs and events are deleted after the retention period, not archived, so the
export does not hold them, and a finished case keeps only the effects,
children and steps of its latest run, not its reads.
