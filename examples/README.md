# Which decisions should stay live?

Start with [inspection](workflows/inspection/app.py) for a workflow or [freight recovery](agents/freight/app.py) for an agent. Both change an input **after the result is already visible**. Watch which work disappears and which work must run again.

These examples use real Materialize, a WebSocket worker and synthetic business data. Each command creates a fresh database and drops it on exit. The agents use OpenAI. Carrier reservations, ledger submissions, dispatch blocks and other actions use local stand-ins. The demos send synthetic model inputs to OpenAI. They never move money or cargo.

See the [coordination guide](../docs/coordination.md) for the guarantees, installation requirements and failure policies behind each pattern.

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
| [Claims](workflows/claims/app.py) · [scenario](workflows/claims/demo.py) | Two requests compete for one seat using a capacity of one. | Each caller gets a durable result. Retrying the winning ID recovers the original win. |
| [Ordered archive](workflows/ordered/app.py) · [scenario](workflows/ordered/demo.py) | The locker scan arrives before the van scan. The van scan arrives twice. | Each export waits for the preceding position and its receipt. The duplicate has no effect. |
| [Batch](workflows/batch/app.py) · [scenario](workflows/batch/demo.py) | Two workers inspect four document pages. One page changes and another is withdrawn. | Five checks. Even a late edit to the withdrawn page leaves three valid reports. |
| [Reviews](workflows/reviews/app.py) · [scenario](workflows/reviews/demo.py) | A task moves to another reviewer. Each reviewer votes. | Only the current reviewer gets a reminder. Only the first authorized vote on the active assignment closes the task. |
| [Saga](workflows/saga/app.py) · [scenario](workflows/saga/demo.py) | Each row in the orders view requests one trip. The car rental fails on two trips and one hotel refuses cancellation. | Inverses run in reverse order and stop at the first blocked compensation. |

Claims gives the seat to the first valid proposal in resolver order. The order of checkout submissions alone does not determine the winner. Ordered Archive consumes positions assigned by the scanner. The review service publishes assignments and votes in ticket order. The saga reads one immutable order per trip. Its Python code sets the booking order within each trip.

## Run an agent with an OpenAI API token

The agents consume structured records from Materialize. The examples separate decisions that depend on operational facts from judgments that require reading carrier terms, remittance text or lab reports. Each run checks the resulting actions as well as the workflow outputs.

Follow the [local setup](../README.md#try-it-locally) and put an [OpenAI API key](https://platform.openai.com/api-keys) with access to `gpt-4.1-mini` in the repository’s ignored `.env` file.

```dotenv
OPENAI_API_KEY=your_api_key_here
```

Run one scenario at a time. Omit `--env-file .env` if the key is already exported.

```sh
uv run --extra openai --env-file .env python -m examples.agents.freight.demo
uv run --extra openai --env-file .env python -m examples.agents.cash_application.demo
uv run --extra openai --env-file .env python -m examples.agents.quality.demo
```

**Each run makes billable requests.** Each [provider request](agents/provider.py) allows 256 output tokens. The budgets below limit request attempts per ten minutes in each scratch database. Starting a new demo creates a fresh budget and cache. The demos print actual token usage and check results against synthetic data. A different model decision can fail a scenario check.

### Freight recovery

[Workflow](agents/freight/app.py) · [SQL and scenario](agents/freight/demo.py) · Budget of 8 requests

One standby trailer serves the Chicago to Memphis lane. Rail closes at minute 120 of the shift. The truck departs at minute 180, has an 18,000 kg limit and costs an extra $800. Materialize selects the latest tracking and capacity records, eliminates infeasible loads and ranks the rest by net avoided penalty. The model sees only the shipping instructions and the carrier’s service description.

| Load | First ETA | Net avoided penalty | Initial disposition |
| --- | ---: | ---: | --- |
| HX | 130 | $9,100 | Overweight at 22,000 kg. Excluded by SQL. |
| A1 | 128 | $4,200 | The carrier requires a transfer that breaks the original seal. |
| B2 | 145 | $2,300 | Compatible. Receives the standby reservation. |
| C3 | 110 | $3,300 | Still on time for rail. |

C3 slips to minute 150. The loop reuses A1’s assessment and checks C3. It transfers the reservation from B2 to C3. When B2 misses the truck cutoff, the evaluation ID stays unchanged because B2 was below the selected rank. Further updates return the trailer to B2 and eventually release it. Three model assessments cover the whole run.

The demo assumes one dedicated recovery slot per lane and one lane per load. Conflicting or uncertain terms never receive the slot. The indexed workflow output retains the first exception and its reason for the dispatcher. The action represents a tentative reservation. Carrier acceptance and physical dispatch remain outside the example.

### Cash application

[Workflow](agents/cash_application/app.py) · [SQL and scenario](agents/cash_application/demo.py) · Budget of 5 requests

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

[Workflow](agents/quality/app.py) · [SQL and scenario](agents/quality/demo.py) · Budget of 10 requests shared across agents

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

### Test locally without provider calls

The [gallery tests](../tests/examples/test_gallery.py) substitute [model answers](../tests/examples/answers.py) and still run the workflows, tools, SQL, timers and actions on Materialize.

```sh
MZ_REQUIRED=1 uv run pytest -q tests/examples/test_gallery.py::test_agent tests/examples/test_cash_application.py
```

## Ambient agent experiments

These three examples try an [experimental agent interface](agents/ambient.py) against cases chosen to break it. The model reads through lookups and answers with a typed value. It has no action grants. A malformed answer, an unknown lookup or a turn limit comes back as `Undecided`, and the workflow chooses what that means. The [findings](../docs/ambient-agent-findings.md) list what the current engine cannot express.

The scenarios include unusable and late model answers, so they run on [scripted replies](../tests/examples/answers.py).

```sh
MZ_REQUIRED=1 uv run pytest -q tests/examples/test_gallery.py -k "fraud_ring or drug_safety or storm"
```

### Fraud ring

[Workflow](agents/fraud_ring/app.py) · [SQL and scenario](agents/fraud_ring/demo.py)

No input says which claims belong together. An agent judges one pair of claims at a time. Recursive SQL joins related pairs into rings, and a second agent profiles each ring by asking for a statement it chooses. Any claim in a ring of three or more is held.

| Event | Held claims | Cases |
| --- | --- | --- |
| Two separate groups of claims arrive | C1 to C6 | C1, C4 |
| C8 shares contacts with both groups | C1 to C6, C8 | C1 |
| The phone linking C8 to C4 changed hands | C1 to C6, C8 | C1, C4 |
| The model cannot judge a revised link | C1 to C6, C8 | C1, C4 |
| That phone also changed hands | C4 to C6 | C4 |

Holds follow the last known finding, so reconsidering a link never releases them. Payments use a stricter rule. A pair blocks payment until a valid finding on its current evidence rules it out.

### Drug safety filing

[Workflow](agents/drug_safety/app.py) · [SQL and scenario](agents/drug_safety/demo.py)

A filing cannot be undone. Each data lock freezes one version of the narrative. A final workflow binds one conclusion to the lock, and a loop over the locks submits a numbered correction when a conclusion differs from what the regulator holds.

| Case | Events | Submissions |
| --- | --- | --- |
| A | Reportable, then more detail, then another cause | Initial, nullification |
| B | Unusable answer at the deadline, then a better narrative | Initial, amendment |
| C | Reportable, then found to duplicate A | Initial, nullification |
| D | The model answers after the deadline | Initial, amendment |

### Storm rebooking

[Workflow](agents/storm/app.py) · [SQL and scenario](agents/storm/demo.py)

The agent turns a stranded party's note into what the party can accept. It never sees seats or rivals. The workflow walks the feasible itineraries in order and reserves every seat on every leg together. A refused option stays requested, so a party moves up when seats return. Five model calls cover five notes, and every later seat change needs none.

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

[LittleHorse’s orchestrator and workers](https://github.com/littlehorse-enterprises/lh-examples/tree/main/agentic-patterns/orchestrator-workers) generate content with parallel workers. [Quality containment](agents/quality/app.py) separates a private defect assessment from a signed lab result published by a workflow. Multiple investigations can read the same result. The [engine test](../tests/engine/test_agents.py) checks exactly which model calls run after a correction and verifies that closing a case cancels a pending request.
