# Which decisions should stay live?

Start with [inspection](workflows/inspection/app.py) for a workflow or [the catalog](agents/catalog/app.py) for an agent. Both change an input **after the result is already visible**. Watch which work disappears and which work must run again.

These examples use real Materialize, a WebSocket worker and synthetic business data. Each command creates a fresh database and drops it on exit. The agents use OpenAI. Calendar, archive, travel and publishing operations are local stand-ins. No example buys a ticket, sends a message or publishes anything externally.

See the [coordination guide](../docs/coordination.md) for the guarantees, installation requirements and failure policies behind each pattern.

## Run a workflow

From the repository root, follow the [local setup](../README.md#try-it-locally) once. Run one example at a time. Each command checks its results and prints the changes.

```sh
uv run python -m examples.workflows.inspection.demo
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
| [Inspection](workflows/inspection/app.py) · [scenario](workflows/inspection/demo.py) | Eight samples arrive with a gap. A late sample fills it, then gets corrected. | The correction replaces exactly two leaves. The flag at position 7 keeps its original operation. |
| [Studios](workflows/studios/app.py) · [scenario](workflows/studios/demo.py) | A schedule refresh is temporarily empty, two teams change priority, then a complete snapshot is empty. | A stale output keeps the booking. One replacement changes the winner. Only authoritative absence releases the studio. |
| [Workspaces](workflows/workspaces/app.py) · [scenario](workflows/workspaces/demo.py) | A trial becomes paid before its 90-day deadline. Another trial is closed. | Promotion keeps the original receipt. Only the unpromoted workspace is removed. |
| [Parcels](workflows/parcels/app.py) · [scenario](workflows/parcels/demo.py) | Two scans arrive together, followed by a late scan and a duplicate. | One display update and three distinct archive requests. The archive has no ordering guarantee. |
| [Invoices](workflows/invoices/app.py) · [scenario](workflows/invoices/demo.py) | Quantities, deadlines and permission change. | Reuse an equal finding, withdraw a hold and reuse a permanent receipt. |
| [Dunning](workflows/dunning/app.py) · [scenario](workflows/dunning/demo.py) | One customer pays early. Finance moves a reminder and extends the grace period on an overdue invoice. | Each reminder goes out once. A longer grace period or a payment lifts an active hold. |
| [Claims](workflows/claims/app.py) · [scenario](workflows/claims/demo.py) | Two requests compete for a seat on the live journal. | Each caller gets a durable result. Retrying the winning ID recovers the original win. |
| [Ordered archive](workflows/ordered/app.py) · [scenario](workflows/ordered/demo.py) | The locker scan arrives before the van scan. The van scan arrives twice. | Each export waits for the preceding position and its receipt. The duplicate has no effect. |
| [Batch](workflows/batch/app.py) · [scenario](workflows/batch/demo.py) | Two workers inspect four document pages. One page changes and another is withdrawn. | Five checks. Even a late edit to the withdrawn page leaves three valid reports. |
| [Reviews](workflows/reviews/app.py) · [scenario](workflows/reviews/demo.py) | A task moves to another reviewer. Each reviewer votes. | Only the current reviewer gets a reminder. Only the first authorized vote on the active assignment closes the task. |
| [Saga](workflows/saga/app.py) · [scenario](workflows/saga/demo.py) | Each row in the orders view requests one trip. The car rental fails on two trips and one hotel refuses cancellation. | Inverses run in reverse order and stop at the first blocked compensation. |

Only Claims uses the optional journal to choose the first accepted request. Ordered Archive and Mailbox consume positions assigned by the source. The review service publishes assignments and votes in ticket order. The saga reads one immutable order per trip. Its Python code sets the booking order within each trip.

## Run an agent with an OpenAI API token

Use an [OpenAI API key](https://platform.openai.com/api-keys) with access to `gpt-4.1-mini`. Put the following line in the repository's local `.env`, replacing the placeholder. Git and Docker ignore this file. The examples also accept `OPEN_AI`. Set only one key.

```dotenv
OPENAI_API_KEY=your_api_key_here
```

Run any one of these commands from the repository root. If the variable is already exported in your shell, omit `--env-file .env`.

```sh
uv run --extra openai --env-file .env python -m examples.agents.live.demo
uv run --extra openai --env-file .env python -m examples.agents.catalog.demo
uv run --extra openai --env-file .env python -m examples.agents.editor.demo
uv run --extra openai --env-file .env python -m examples.agents.booking.demo
uv run --extra openai --env-file .env python -m examples.agents.supervisor.demo
uv run --extra openai --env-file .env python -m examples.agents.mailbox.demo
```

**Each run makes billable requests.** The [shared provider](agents/provider.py) prints the tool choice or final answer and token count per call. Each request allows 256 output tokens. The table lists the rolling ten-minute request budgets in each scratch database. Rerunning a demo creates a fresh budget and cache. A request budget limits attempts. Token charges depend on the input and output of each call.

| Example | Budget | What to watch |
| --- | ---: | --- |
| [Shipment](agents/live/demo.py) | 2 | One bound lookup. The workflow returns the database status and the model's customer update separately. |
| [Catalog](agents/catalog/app.py) · [scenario](agents/catalog/demo.py) | 6 | A changing link redirects the model's next lookup. The old branch stops triggering work. |
| [Editor](agents/editor/app.py) · [scenario](agents/editor/demo.py) | 2 | A source correction races approval of a frozen headline. Publication requires a new edition and a matching review. |
| [Booking](agents/booking/app.py) · [scenario](agents/booking/demo.py) | 4 | A tool awaits two tentative holds. A refused room leaves the train held. Withdrawing permission releases it. |
| [Supervisor](agents/supervisor/app.py) · [scenario](agents/supervisor/demo.py) | 8 shared | A specialist and supervisor share one budget. A regional change reuses billing. Revocation clears the hold without asking either model. |
| [Mailbox](agents/mailbox/app.py) · [scenario](agents/mailbox/demo.py) | 3 | A new worker answers a follow-up with the previous reply. Each thread starts at position one. Replaying a message leaves exactly three replies in the transcript. |

The prompts describe what the user wants. The model chooses which tools to use, and the application controls permissions and budgets. For example, the supervisor can ask about billing or service first.

Each demo checks for the key at startup. Only the model provider uses it. The [adapter](../src/mz_workflows/agents/openai.py) sends selected prompts, instructions, schemas and tool exchanges. Keep credentials out of bindings, tool results and input rows. Outputs and provider answers are stored in the scratch database. Model responses can vary, so a run can fail a scenario check. The tests substitute [model answers](../tests/examples/answers.py) at the provider boundary and exercise the same tools and runtime without spending tokens.

```sh
MZ_REQUIRED=1 uv run pytest -q tests/examples
```

### What the live runs exposed

- **A recommendation can leave the ticket untouched.** In one run the supervisor recommended a review in its answer without staging a request. The supervisor now returns one recommendation and a staff note. The workflow checks the recommendation against live records before it changes the hold.
- **A valid string can still be the wrong value.** The shipment model wrapped the requested status in a sentence. Both strings satisfied the schema. The workflow reads the status directly and gives the generated message its own field. Use deterministic checks for business invariants.
- **A turn limit can end a conversation without a decision.** One live catalog run reached its third turn with lookup still available and failed to produce an accepted answer. The provider now removes lookup once a room is known. The booking agent also removes its write tool after the first result. The SDK still checks limits before executing any further tool.
- **A drained queue can be misleading.** A reservation can leave dispatch while a response is outstanding. The [scenario runner](sandbox.py) checks unresolved writes and pending observations along with dispatch, then reads both outputs and validity in the same transaction. This is a check for these finite demos. A sleeping or budget-blocked workflow may legitimately remain unfinished.

## How the examples compare

These are comparisons of application contracts. The linked projects supply the reference examples. Only the examples in this checkout were executed. All measurements here exclude the cost of getting source data into Materialize. If a system of record cannot expose the inputs, building and maintaining that feed is part of the solution.

### Do you need every message or the latest state?

[Temporal's signal example](https://github.com/temporalio/samples-python/blob/main/hello/hello_signal.py) sends several names to a running workflow and then tells it to exit. [Restate's event processor](https://github.com/restatedev/examples/blob/main/python/patterns-use-cases/eventtransactions/app.py) routes events by key and processes a key's events sequentially.

**Parcels** drives two workflows from the same append-only scan table. The display picks the highest ordinal. It goes directly from unknown to the locker. The archive gives each event its own stable driver key. Keeping those rows makes all three events independently actionable, even if the worker was offline. If the third export must wait for the second acknowledgment, use [Ordered archive](workflows/ordered/app.py). The absence of a receipt blocks the next commit, even after worker replacement. The scanner numbers each parcel’s scans starting at one. A missing number pauses only that parcel.

### Who owns a scarce resource?

[Restate's virtual object](https://github.com/restatedev/examples/blob/main/python/basics/app/2_virtual_objects.py) serializes handlers for one object ID. **Studios** solves a different version of contention. SQL chooses the winner by priority with a stable tie breaker. The studio owns the reservation. Changing team changes the target under that same owner.

A workflow per team with the same maintain key would create **two independent resources** because maintain keys include the owner. Use the studio pattern for a continuously revised allocation. Readiness requires a real completeness signal from the source. For an immediate first-accepted sale use [Claims](workflows/claims/demo.py) when the local database owns inventory. An external system of record must arbitrate its own claims.

### Is the expensive part dispatching jobs or repairing a result?

[Temporal's sliding window](https://github.com/temporalio/samples-python/tree/main/batch_sliding_window) keeps a bounded number of child workflows active and replaces each child as it finishes. **Inspection** has a sequential dependency. The previous sample decides whether the current failure deserves a flag. The first missing key stops the loop. Inserting it makes the suffix reachable.

Change sample 2 from failing to passing. Both flags at 2 and 3 disappear. After sample 3 the incoming state for sample 4 matches again, so the remaining proofs survive. The demo checks their IDs. If the state were a running sum, one correction could change every later state. Prefer SQL for a simple aggregate. [Batch](workflows/batch/demo.py) runs independent jobs on two workers under a single runtime. Separate runtimes can evaluate the same owner speculatively. Only one can publish a given successor. Admissions on disjoint keys can overlap. Withdrawing the map removes just its result. The source keeps the withdrawal so later edits cannot restart the job. Stopping a call already running at a provider needs provider cooperation.

### Should a recommendation be continuously researched?

[DBOS's Hacker News research agent](https://docs.dbos.dev/typescript/examples/hacker-news-agent) follows related queries until it can synthesize a report. **Catalog** narrows the search to a public collection whose records are already in Materialize. Each hop needs just the previous tool result. The guide can forget an exchange in the prompt while retaining the read as a dependency.

| Change | Additional model answers | Why |
| --- | ---: | --- |
| Ask for the featured exhibit | 3 | Look up the feature, follow the link, return the room |
| Move that exhibit | 1 | Only the room-dependent answer changes |
| Feature another collection | 2 | Choose a different lookup and answer from its result |
| Move the old exhibit | 0 | The current decision no longer reads it |

The [scenario](agents/catalog/demo.py) checks the persisted answer count and the final evaluation ID. A remote website cannot invalidate a lookup by itself. Ingest its changes or use an observation with an explicit freshness policy. One-exchange history works here because each result is self-contained. For synthesis, increase `Limits.history` to cover all needed calls or pass a bounded collection of selected evidence into a final agent.

### What exactly did the reviewer approve?

[LittleHorse's user task](https://github.com/littlehorse-enterprises/lh-developer-hub/tree/main/examples/lh-server/python/16-user-tasks) creates a task a user can find and complete. [DBOS's agent inbox](https://docs.dbos.dev/python/examples/agent-inbox) waits for an approval message with a timeout. **Editor** makes review a join between current facts. A sealed step fixes what a reviewer saw. The live source revision, edition, approved title and vote must still agree before the workflow can commit.

The editor inserts votes to simulate a reviewer. [Reviews](workflows/reviews/demo.py) adds an indexed inbox, assignment generations, reminder deadlines and escalation to another reviewer. A trusted application must authenticate votes and authorize routing. A dedicated user-task product still has an advantage if you need a ready-made UI and identity integration. A correction after admission cannot retract a published edition.

### Should partial success stay in place?

[Restate's booking saga](https://github.com/restatedev/examples/blob/main/python/patterns-use-cases/sagas/app.py) registers compensation functions and runs them in reverse on terminal failure. [Temporal's Saga example](https://github.com/temporalio/samples-java/blob/main/core/src/main/java/io/temporal/samples/hello/HelloSaga.java) also registers explicit compensation.

**Booking** deliberately keeps a useful rail reservation when the room fails. The model can request only the two authorized holds. The workflow catches a definitive refusal, and a later decision omits both holds when the traveler withdraws. The scenario checks provider receipts separately from model advice. `ctx.all` waits for outcomes and provides no atomicity or ordered rollback. [Saga](workflows/saga/app.py) uses a custom compensation registered on the booking action. The room cancellation must succeed before the rail cancellation starts. A lost acknowledgment suspends progress. A nonrefundable purchase can still require manual resolution.

### Is the specialist a live finding or a conversation?

[LittleHorse's orchestrator and workers](https://github.com/littlehorse-enterprises/lh-examples/tree/main/agentic-patterns/orchestrator-workers) generate content with parallel workers. [Temporal's customer service agent](https://github.com/temporalio/samples-python/tree/main/openai_agents/customer_service) resumes conversations by ID. **Supervisor** makes a different promise. Each ticket depends on a private billing finding and a shared regional result. Equal findings can stop recomputation. Access revocation is a live input to the outer decision.

Use a nested `compute` when only this decision needs the finding. Give an independent specialist its own keyed workflow when multiple consumers need it. For durable conversations, [Mailbox](agents/mailbox/app.py) preserves every message with an indexed transcript and carries one prior answer as model context. It assumes an authorized source. Routing, retention and user authentication remain application concerns. The [engine test](../tests/engine/test_agents.py) checks exactly which specialist calls run after a correction.
