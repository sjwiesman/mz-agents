# Which decisions should stay live?

Start with [inspection](workflows/inspection/app.py) for a workflow or [freight recovery](agents/freight/app.py) for an agent. Both change an input **after the result is already visible**. Watch which work disappears and which work must run again.

The demos use real Materialize, a WebSocket worker and synthetic business data. Each demo creates a fresh database and drops it on exit. The agents play a script unless you choose a model. Carrier reservations, ledger submissions, dispatch blocks and other actions use local stand-ins. The demos never move money or cargo.

See the [coordination guide](../docs/coordination.md) for the guarantees, installation requirements and failure policies behind each pattern.

To try a single application without a demo, [build and serve a worker](#build-and-serve-a-worker) with the SDK command line.

## Trade in the browser

After [local setup](../README.md#try-it-locally), run `uv run python -m examples.workflows.trading.server` and open [the desk](http://127.0.0.1:8088). You can play both trader and reviewer. The [walkthrough](workflows/trading/README.md) shows how two orders compete while the first awaits approval.

## Run a workflow

From the repository root, follow the [local setup](../README.md#try-it-locally) once. Run one example at a time. Each command checks its results and prints the changes.

```sh
uv run python -m examples.workflows.inspection.demo
uv run python -m examples.workflows.checkout.demo
uv run python -m examples.workflows.trading.demo
uv run python -m examples.workflows.warehouse.demo
uv run python -m examples.workflows.studios.demo
uv run python -m examples.workflows.workspaces.demo
uv run python -m examples.workflows.parcels.demo
uv run python -m examples.workflows.invoices.demo
uv run python -m examples.workflows.dunning.demo
uv run python -m examples.workflows.claims.demo
uv run python -m examples.workflows.payments.demo
uv run python -m examples.workflows.renders.demo
uv run python -m examples.workflows.trailers.demo
uv run python -m examples.workflows.ordered.demo
uv run python -m examples.workflows.batch.demo
uv run python -m examples.workflows.saga.demo
uv run python -m examples.workflows.reviews.demo
```

| Example | What changes | What the demo checks |
| --- | --- | --- |
| [Trading](workflows/trading/app.py) · [scenario](workflows/trading/demo.py) | A price doubles during review. A second review goes unanswered. | The hold keeps its original price, approval converts it once, and expiration restores the other hold. |
| [Warehouse](workflows/warehouse/app.py) · [scenario](workflows/warehouse/demo.py) | A warehouse deducts purchases directly from remaining stock. | Buy two of ten, then all eight remaining. Each debit leaves the outstanding balance exactly once. |
| [Checkout](workflows/checkout/app.py) · [scenario](workflows/checkout/demo.py) | A warehouse restocks a backorder. Payment arrives. A second order exceeds credit. | All items and credit move together. Promotion charges once and refusal leaves the balances intact. |
| [Inspection](workflows/inspection/app.py) · [scenario](workflows/inspection/demo.py) | Eight samples arrive with a gap. A late sample fills it, then gets corrected. | The correction replaces exactly two leaves. The flag at position 7 keeps its original operation. |
| [Studios](workflows/studios/app.py) · [scenario](workflows/studios/demo.py) | A schedule refresh is temporarily empty, two teams change priority, then a complete snapshot is empty. | A stale output keeps the booking. One replacement changes the winner. Only authoritative absence releases the studio. |
| [Workspaces](workflows/workspaces/app.py) · [scenario](workflows/workspaces/demo.py) | A trial becomes paid before its 90-day deadline. Another trial is closed. | Promotion keeps the original receipt. Only the unpromoted workspace is removed. |
| [Parcels](workflows/parcels/app.py) · [scenario](workflows/parcels/demo.py) | Two scans arrive together, followed by a late scan and a duplicate. | One display update and three distinct archive requests. The archive has no ordering guarantee. |
| [Invoices](workflows/invoices/app.py) · [scenario](workflows/invoices/demo.py) | Quantities, deadlines and permission change. | Reuse an equal finding, withdraw a hold and reuse a permanent receipt. |
| [Dunning](workflows/dunning/app.py) · [scenario](workflows/dunning/demo.py) | One customer pays early. Finance moves a reminder and extends the grace period on an overdue invoice. | Each reminder goes out once. A longer grace period or a payment lifts an active hold. |
| [Claims](workflows/claims/app.py) · [scenario](workflows/claims/demo.py) | Two requests compete for one seat, which is a pool of one. | Each caller gets a durable result. Retrying the winning ID recovers the original win. |
| [Payments](workflows/payments/app.py) · [scenario](workflows/payments/demo.py) | The exchange rate improves. An account overdraws and tries again too soon. | A payment waits for its rate without tying up money. Only the overdraft adds a strike, and a missed deadline ends the wait. |
| [Render farm](workflows/renders/app.py) · [scenario](workflows/renders/demo.py) | A job needs all four GPUs while small ones run. Two jobs crash. | The large job keeps its place in line. New work pauses after two crashes and resumes by itself. |
| [Trailers](workflows/trailers/app.py) · [scenario](workflows/trailers/demo.py) | Food and chemicals arrive for one trailer at once. | Exactly one goes aboard. The same cargo can still join it. |
| [Ordered archive](workflows/ordered/app.py) · [scenario](workflows/ordered/demo.py) | The locker scan arrives before the van scan. The van scan arrives twice. | Each export waits for the preceding position and its receipt. The duplicate has no effect. |
| [Batch](workflows/batch/app.py) · [scenario](workflows/batch/demo.py) | Two workers inspect four document pages. One page changes and another is withdrawn. | Five checks. Even a late edit to the withdrawn page leaves three valid reports. |
| [Reviews](workflows/reviews/app.py) · [scenario](workflows/reviews/demo.py) | A task moves to another reviewer. Each reviewer votes. | Only the current reviewer gets a reminder. Only the first authorized vote on the active assignment closes the task. |
| [Saga](workflows/saga/app.py) · [scenario](workflows/saga/demo.py) | Each row in the orders view requests one trip. The car rental fails on two trips and one hotel refuses cancellation. | Inverses run in reverse order and stop at the first blocked compensation. |

Claims gives the seat to the first valid proposal in resolver order. The order of checkout submissions alone does not determine the winner. Ordered Archive consumes positions assigned by the scanner. The review service publishes assignments and votes in ticket order. The saga reads one immutable order per trip. Its Python code sets the booking order within each trip.

### Workflow definitions

These examples run with the [SDK command line](#build-and-serve-a-worker).

| Workflow | What to look for |
| --- | --- |
| [Pricing](workflows/pricing/app.py) | Read a rate, then ask the same nested question twice |
| [Shipping](workflows/shipping/app.py) | Quote an order and book capacity with a carrier that supports lookups |
| [Reminders](workflows/reminders/app.py) | Wait for a deadline and decide whether to reserve a truck |
| [Holds](workflows/holds/app.py) | Maintain a seat reservation and release it when the request disappears |
| [Returns](workflows/returns/app.py) | Count items in a loop and compensate a pick when shipping fails |
| [Trips](workflows/trips/app.py) | Sum fares across legs and cancel a flight if the hotel declines the booking |

## Run an agent

The agents consume structured records from Materialize. The examples separate decisions that depend on operational facts from judgments that require reading text. Each run checks the resulting actions as well as the workflow outputs.

Follow the [local setup](../README.md#try-it-locally), then run one at a time. **No key is needed.** Each demo below has a `script.py` that answers for the model. The agent, its tools, the ledger, SQL and the actions are real.

```sh
uv run python -m examples.agents.dispatch.demo
uv run python -m examples.agents.oncall.demo
uv run python -m examples.agents.rescue.demo
uv run python -m examples.agents.restock.demo
uv run python -m examples.agents.support.demo
uv run python -m examples.agents.disruption.demo
uv run python -m examples.agents.trip.demo
uv run python -m examples.agents.freight.demo
uv run python -m examples.agents.cash_application.demo
uv run python -m examples.agents.quality.demo
```

| Agent | What happens | What the demo checks |
| --- | --- | --- |
| [Dispatch](agents/dispatch/app.py) · [scenario](agents/dispatch/demo.py) | A dock is full and a carrier refuses. The dock opens later. Another carrier never answers. | The agent takes the next option. A load that got nothing resumes from its refusal. An edit the model cannot see asks nothing. While nobody knows about a booking, no other carrier gets the load. |
| [On call](agents/oncall/app.py) · [scenario](agents/oncall/demo.py) | Two hosts fail in a cluster that can spare one. The first recovers. | One host is drained and a person is paged about the other. The recovery puts the first back and drains the second. |
| [Rescue](agents/rescue/app.py) · [scenario](agents/rescue/demo.py) | A lead agent delegates to two others. One traces a late parcel and the other holds a replacement. A lost parcel turns up. | A new scan with the same finding asks only the tracer. When the parcel moves, the hold goes back and the replacer of another order resumes and takes it. |
| [Restock](agents/restock/app.py) · [scenario](agents/restock/demo.py) | The model proposes a part at a top price. The price is too high and then the budget is too small. | The purchase waits for both without another model call. An unapproved part goes to a person. |
| [Support](agents/support/app.py) · [scenario](agents/support/demo.py) | One agent sorts tickets and another pays. A model asks for too much, a card is closed and a team is out of tokens. | The tool caps the refund, credit replaces the closed card, each order is paid once and the ticket over budget waits. |
| [Supply disruption](agents/disruption/app.py) · [scenario](agents/disruption/demo.py) | A supplier cannot deliver. The agent reads contracts and engineering notes, asks the supplier by email and splits what there is among the orders. | It sends one email, resumes when the answer arrives and keeps what it held at the broker. Closing the case releases the assignments. |
| [Group trip](agents/trip/app.py) · [scenario](agents/trip/demo.py) | Six travellers are stranded and left notes. The agent asks one of them a question. A flight sells out and another is cancelled. | All seats are held together or none are. The agent plans again without repeating its question. Calling off the trip returns every seat. |

To ask a real model, set `EXAMPLE_MODEL` to `claude` or `openai`. **Each run then makes billable requests.** The checks follow the scripted story, so a model that takes another valid path can fail one.

```sh
EXAMPLE_MODEL=claude uv run --extra anthropic python -m examples.agents.dispatch.demo
EXAMPLE_MODEL=openai uv run --extra openai --env-file .env python -m examples.agents.dispatch.demo
```

Name a model and an effort with `EXAMPLE_MODEL=openai:gpt-5.4:medium`.

### Agent definitions

Two smaller examples use a built-in script and the [SDK command line](#build-and-serve-a-worker). [Advice](agents/advice/app.py) asks an agent to propose a refund. [Tickets](agents/tickets/app.py) looks up an order, issues a refund and proposes a discount in separate turns.

### Do these agents need a model?

Supply disruption and Group trip each come with a baseline: `rules.py` does the same job with keywords and code. `evaluate.py` scores both on cases that were not used to tune either one. **It calls a real model and makes billable requests.**

```sh
EXAMPLE_MODEL=openai:gpt-5.4 uv run --extra openai --env-file .env python -m examples.agents.disruption.evaluate
EXAMPLE_MODEL=openai:gpt-5.4 uv run --extra openai --env-file .env python -m examples.agents.trip.evaluate
```

| Supply disruption, 10 cases, one run each | Units delivered, of 6,275 possible | Orders that break a contract | Units bought and unused |
| --- | ---: | ---: | ---: |
| `gpt-5.4` | 5,375 (86%) | 0 | 0 |
| `gpt-5.4-mini` | 4,650 (74%) | 1 | 255 |
| Rules | 2,690 (43%) | 0 | 0 |

| Group trip, 5 trips, two runs each | Travellers served, of 24 | On a flight that does not work | Trips fully solved, of 5 |
| --- | ---: | ---: | ---: |
| `gpt-5.4:medium` | 24 and 24 | 0 and 0 | 5 and 5 |
| `gpt-5.4` | 24 and 22 | 0 and 2 | 5 and 4 |
| `gpt-5.4-mini` | 21 and 20 | 3 and 4 | 3 and 2 |
| Rules | 14 | 8 | 1 |

Read these as a check on the examples and not as a benchmark. The sets are small, and one author wrote the cases, the answer keys and the rules. A model also plays the suppliers and travellers, so results vary between runs. The ledger caps stock, seats and money whatever the model says. It cannot tell that a model misread a contract or a note, and the wrong orders and flights above are such mistakes.

### Freight recovery

[Workflow](agents/freight/app.py) · [SQL and scenario](agents/freight/demo.py) · Limit of 8 requests

One standby trailer serves the Chicago to Memphis lane. Rail closes at minute 120 of the shift. The truck departs at minute 180, has an 18,000 kg limit and costs an extra $800. Materialize selects the latest tracking and carrier records, eliminates infeasible loads and ranks the rest by net avoided penalty. The model sees only the shipping instructions and the carrier’s service description.

| Load | First ETA | Net avoided penalty | Initial disposition |
| --- | ---: | ---: | --- |
| HX | 130 | $9,100 | Overweight at 22,000 kg. Excluded by SQL. |
| A1 | 128 | $4,200 | The carrier requires a transfer that breaks the original seal. |
| B2 | 145 | $2,300 | Compatible. Receives the standby reservation. |
| C3 | 110 | $3,300 | Still on time for rail. |

C3 slips to minute 150. The loop reuses A1’s assessment and checks C3. It transfers the reservation from B2 to C3. When B2 misses the truck cutoff, the evaluation ID stays unchanged because B2 was below the selected rank. Further updates return the trailer to B2 and eventually release it. Three model assessments cover the whole run.

The demo assumes one dedicated recovery slot per lane and one lane per load. Conflicting or uncertain terms never receive the slot. The indexed workflow output retains the first exception and its reason for the dispatcher. The action represents a tentative reservation. Carrier acceptance and physical dispatch remain outside the example.

### Cash application

[Workflow](agents/cash_application/app.py) · [SQL and scenario](agents/cash_application/demo.py) · Limit of 5 requests

Payment P91 arrives for $14,500. Its bank memo identifies two invoices, a credit note and a third invoice deferred to the next run. The agent extracts just the references in scope. The workflow checks that they appear in the memo, belong to the correct account and currency, and have the expected debit or credit sign.

| Source update | Exception queue or ledger effect |
| --- | --- |
| INV-481 is $10,000 and INV-482 is $5,000. CR-19 has yet to arrive. | Open one missing-document exception. |
| CR-19 arrives for −$400. | The payment is $100 short. Update the same exception. |
| CR-19 changes to −$500. | The balance matches. Present the exact allocation for review. |
| Approval arrives while the invoice split changes to $9,900 and $5,100. | Keep the exception open. The approval covers the old revisions. |
| The preparer signs the replacement. | Retain the independent review requirement. |
| A second operator signs the replacement, then repeats the signoff. | Queue one simulated posting request and close the exception. |

The bank memo is interpreted once. [Negative tests](../tests/examples/test_cash_application.py) keep invented, duplicate and ambiguous references, account mismatches and currency mismatches in review. The model never supplies amounts or chooses ledger accounts. The [approval contract](../docs/coordination.md#independent-approval-of-cash-allocations) describes the trusted inputs and the checks a real ledger would need to perform.

### Manufacturing quality containment

[Workflow](agents/quality/app.py) · [SQL and scenario](agents/quality/demo.py) · Limit of 10 requests shared across agents

A liner defect on roll R1 affects material that split into lots A and B. Both lots went into PACK1, and B also went into PACK2. Materialize follows the production records recursively with `WITH MUTUALLY RECURSIVE`. The dispatch workflow maintains one block per exposed shipment. It needs no model response.

The intake agent extracts the observed defect from a report that also speculates about a worn roller. A routing agent has access to the signed lab findings for that lot. Draft edits leave the published result unchanged. Signed evidence identifies a defect in the incoming liner and transfers corrective work from inspection to supplier quality. Only the routing agent’s final model turn runs again.

| Event | Blocked shipments | Reason |
| --- | --- | --- |
| Open Q1 on R1 | S1, S2 | Two paths to S1 yield one hold. |
| A late consumption record links A to PACK3 | S1, S2, S3 | The production graph expands without model work. |
| Open Q2 on R2 | S1, S2, S3 | R2 also contributed to PACK2. |
| Release Q1 | S2 | Q2 preserves the original hold and operation ID. |
| Release Q2 | None | No open case still reaches a shipment. |

The source supplies immutable production edges and authorized case releases. The model can route an investigation among three teams. It has no release capability. This demo assumes complete production records for dispatch decisions. A missing edge can hide exposure until the source supplies it.

### Test an agent

The [gallery tests](../tests/examples/test_gallery.py) run every demo with its script. In your own tests, register `Scripted([...])` from `mz_workflows.agents.testing` as the model.

```sh
MZ_REQUIRED=1 uv run pytest -q tests/examples/test_gallery.py::test_agent tests/examples/test_cash_application.py
```

## Build and serve a worker

From the repository root, use the module path of any workflow or agent definition. Building an artifact needs no database.

```sh
uv run --locked mz-workflows-sdk build examples.workflows.trips.app --out trips.pb
uv run --locked mz-workflows-sdk build examples.agents.tickets.app --out tickets.pb
```

Install the artifact on a runtime with the application's input views. Use the WebSocket address printed by the runtime to serve it.

```sh
uv run --locked mz-workflows-sdk serve examples.workflows.trips.app --connect "$WORKER_URL"
```

[Shipping](workflows/shipping/worker.py) can also take a shared carrier log so another worker can look up a booking by operation ID. The [pricing benchmark](workflows/pricing/sessions.py) opens one connection per session. Both launchers check the artifact before connecting.

```sh
uv run --locked mz-workflows-sdk build examples.workflows.shipping.app --out shipping.pb
uv run --locked python -m examples.workflows.shipping.worker shipping.pb "$WORKER_URL" carrier.log

uv run --locked mz-workflows-sdk build examples.workflows.pricing.app --out pricing.pb
uv run --locked python -m examples.workflows.pricing.sessions pricing.pb "$BENCHMARK_URL" 2
```

Run the trips, tickets and shipping tests without a database. The [cross-language checks](../tests/conformance/embedded/README.md) also compare artifacts and hand work between SDKs.

```sh
uv run --locked pytest -q tests/sdk/test_trips_and_tickets.py tests/sdk/test_shipping.py
```

## How the examples compare

These are comparisons of application contracts. The linked projects supply the reference examples. Only the examples in this checkout were executed. All measurements here exclude the cost of getting source data into Materialize. If a system of record cannot expose the inputs, building and maintaining that feed is part of the solution.

### Do you need every message or the latest state?

[Temporal's signal example](https://github.com/temporalio/samples-python/blob/main/hello/hello_signal.py) sends several names to a running workflow and then tells it to exit. [Restate's event processor](https://github.com/restatedev/examples/blob/main/python/patterns-use-cases/eventtransactions/app.py) routes events by key and processes a key's events sequentially.

**Parcels** drives two workflows from the same append-only scan table. The display picks the highest ordinal. It goes directly from unknown to the locker. The archive gives each event its own stable driver key. Keeping those rows makes all three events independently actionable, even if the worker was offline. If the third export must wait for the second acknowledgment, use [Ordered archive](workflows/ordered/app.py). The absence of a receipt blocks the next commit, even after worker replacement. The scanner numbers each parcel’s scans starting at one. A missing number pauses only that parcel.

### Who owns a scarce resource?

[Restate's virtual object](https://github.com/restatedev/examples/blob/main/python/basics/app/2_virtual_objects.py) serializes handlers for one object ID. **Studios** solves a different version of contention. SQL chooses the winner by priority with a stable tie breaker. The studio owns the reservation. Changing team changes the target under that same owner.

A workflow per team with the same maintain key would create **two independent resources** because maintain keys include the owner. Use the studio pattern for a continuously revised allocation. Readiness requires a real completeness signal from the source. For a permanent sale to the first valid proposal use [Claims](workflows/claims/demo.py) when the local database owns inventory. An external system of record must arbitrate its own claims.

### Is the expensive part dispatching jobs or repairing a result?

[Temporal's sliding window](https://github.com/temporalio/samples-python/tree/main/batch_sliding_window) keeps a bounded number of child workflows active and replaces each child as it finishes. **Inspection** has a sequential dependency. The previous sample decides whether the current failure deserves a flag. The first missing key stops the loop. Inserting it makes the suffix reachable.

Change sample 2 from failing to passing. Both flags at 2 and 3 disappear. After sample 3 the incoming state for sample 4 matches again, so the remaining proofs survive. The demo checks their IDs. If the state were a running sum, one correction could change every later state. Prefer SQL for a simple aggregate. [Batch](workflows/batch/demo.py) runs independent jobs on two workers under a single runtime. Separate runtimes can evaluate the same owner speculatively. Only one can publish a given successor. Admissions on disjoint keys can overlap. Withdrawing the map removes just its result. The source keeps the withdrawal so later edits cannot restart the job. Stopping a call already running at a provider needs provider cooperation.

### When should a search run again?

[DBOS’s Hacker News research agent](https://docs.dbos.dev/typescript/examples/hacker-news-agent) follows related queries until it can synthesize a report. [Freight recovery](agents/freight/app.py) searches a continuously ranked queue until it finds a compatible load. The workflow needs a current feed of carrier terms and terminal ETAs. A remote website needs a feed or an observation with an explicit freshness policy.

### Where does human review belong?

[LittleHorse’s user task](https://github.com/littlehorse-enterprises/lh-developer-hub/tree/main/examples/lh-server/python/16-user-tasks) creates a task a user can find and complete. [DBOS’s agent inbox](https://docs.dbos.dev/python/examples/agent-inbox) waits for an approval message with a timeout. [Reviews](workflows/reviews/demo.py) uses an indexed inbox, assignment generations and reminder deadlines. A trusted application must authenticate voters and authorize routing. A dedicated task product has an advantage when you need a ready-made UI and identity integration.

### Should partial success stay in place?

[Restate’s booking saga](https://github.com/restatedev/examples/blob/main/python/patterns-use-cases/sagas/app.py) and [Temporal’s saga](https://github.com/temporalio/samples-java/blob/main/core/src/main/java/io/temporal/samples/hello/HelloSaga.java) register explicit compensation. [Saga](workflows/saga/app.py) attaches compensation to the booking action. The room cancellation must succeed before the rail cancellation starts. A nonrefundable purchase can still require manual resolution. The [standby trailer](agents/freight/app.py) uses `maintain` because the reservation must track the current winner.

### Which findings can other agents reuse?

[LittleHorse’s orchestrator and workers](https://github.com/littlehorse-enterprises/lh-examples/tree/main/agentic-patterns/orchestrator-workers) generate content with parallel workers. [Quality containment](agents/quality/app.py) separates a private defect assessment from a signed lab result published by a workflow. Multiple investigations can read the same result. The [engine test](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_agents.py) checks exactly which model calls run after a correction and verifies that closing a case cancels a pending request.
