# Which decisions should stay live?

Start with [inspection](workflows/inspection/app.py) for a workflow or [school pickup](agents/pickup/app.py) for an agent. Both change an input **after the result is already visible**. Watch which work disappears and which work must run again.

These examples use real Materialize, a WebSocket worker and synthetic business data. Each command creates a fresh database and drops it on exit. The agents use OpenAI. The calendar, task list, incident board, notification service and other action providers are local stand-ins. No example buys a ticket, sends a message or publishes anything externally.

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

Only Claims uses the optional journal to choose the first accepted request. Ordered Archive consumes positions assigned by the scanner. The review service publishes assignments and votes in ticket order. The saga reads one immutable order per trip. Its Python code sets the booking order within each trip.

## Run an agent with an OpenAI API token

Each demo inserts records that a business or household already receives. An agent interprets the parts that need judgment. Materialize tracks the facts that could change the decision, including changes that need no model call.

Follow the [local setup](../README.md#try-it-locally) and put an [OpenAI API key](https://platform.openai.com/api-keys) with access to `gpt-4.1-mini` in the repository’s ignored `.env` file.

```dotenv
OPENAI_API_KEY=your_api_key_here
```

Run one scenario at a time. Omit `--env-file .env` if the key is already exported.

```sh
uv run --extra openai --env-file .env python -m examples.agents.pickup.demo
uv run --extra openai --env-file .env python -m examples.agents.incidents.demo
uv run --extra openai --env-file .env python -m examples.agents.bookshop.demo
```

**Each run makes billable requests.** Each [provider request](agents/provider.py) allows 256 output tokens. The budgets below limit request attempts per ten minutes in each scratch database. Starting a new demo creates a fresh budget and cache. The demos print actual token usage and check results against synthetic data. A different model decision can fail a scenario check.

### School pickup

[Workflow](agents/pickup/app.py) · [Scenario](agents/pickup/demo.py) · Budget of 3 requests

> Choir rehearsal is running late. Instead of 4 pm, collect singers at 5 pm by the gym doors.

The model extracts the entrance and the new time. The workflow reads only the selected route, adds five minutes for parking and checks for meetings that overlap the trip. All times use the school’s local clock. The only writes are a private calendar block and a task to arrange coverage.

| Incoming change | Calendar and tasks | New model calls in the live run |
| --- | --- | ---: |
| School notice | Block 4:40 to 5:00 | 1 |
| Gym drive rises from 15 to 35 minutes | Move departure to 4:20. Flag the overlap with a meeting ending at 4:30. | 0 |
| Pickup moves to the library at 5:15 | Move departure to 5:00. Clear the coverage task. | 1 |
| Gym traffic worsens again | The workflow no longer reads that route. | 0 |
| Rehearsal is cancelled | Remove the calendar block. | 0 |

The demo checks that even the evaluation ID stays unchanged on the last gym traffic update. The calendar feed excludes the agent’s own blocks. Otherwise the agent could mistake its reservation for a conflict.

### Incident desk

[Workflow](agents/incidents/app.py) · [Scenario](agents/incidents/demo.py) · Budget of 10 requests shared across agents

> Every PDF export hangs at 99%. The slides look fine in the browser.

An intake agent extracts a symptom from the report. The incident desk can look up the public impact in the affected region. The ticket stays independent while engineers investigate. Once they confirm stalled PDF exports, the desk attaches the report to `INC-42`. An unrelated sign-in failure remains separate.

A severity correction that leaves the public advisory unchanged costs no new model calls. When the advisory changes, the desk can reuse the extracted symptom and its earlier lookup choice. The application checks access before sending any report and constrains each link to the ticket’s region and current incident. Revoking permission removes the link and clears the findings. It cannot recall text already sent to a model.

### Secondhand bookshop

[Workflow](agents/bookshop/app.py) · [Scenario](agents/bookshop/demo.py) · Budget of 4 requests

> Must include the original foldout map. Worn covers are fine.

The collector wants *Walking the Coast* for up to $40. SQL screens inventory by title, price and availability. The model reads the condition notes only for eligible copies. A fine binding with an empty map pocket fails. A scuffed copy with its folding map intact qualifies.

The bookseller sees the match on a shortlist during quiet hours. A sale removes it before the alert can fire. When the sale falls through, the same copy qualifies again. The shop sends one listing alert. Further price changes move the listing on and off the shortlist without another message. The demo simulates morning by moving the notification deadline into the past.

The model receives the preference and condition notes. Subscriber identity and delivery timing stay in application code. See the [quiet hours contract](../docs/coordination.md#quiet-hours-and-standing-requests) for the difference between a reversible shortlist and an admitted notification.

### Test locally without provider calls

The [gallery tests](../tests/examples/test_gallery.py) substitute [model answers](../tests/examples/answers.py) and still run the workflows, tools, SQL, timers and actions on Materialize.

```sh
MZ_REQUIRED=1 uv run pytest -q tests/examples/test_gallery.py::test_agent
```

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

### When should a search run again?

[DBOS’s Hacker News research agent](https://docs.dbos.dev/typescript/examples/hacker-news-agent) follows related queries until it can synthesize a report. [Bookshop](agents/bookshop/app.py) has a standing search. Each arriving listing can qualify independently, and earlier matches can disappear. That works when inventory changes reach Materialize. A remote website needs a feed or an observation with an explicit freshness policy.

### Where does human review belong?

[LittleHorse’s user task](https://github.com/littlehorse-enterprises/lh-developer-hub/tree/main/examples/lh-server/python/16-user-tasks) creates a task a user can find and complete. [DBOS’s agent inbox](https://docs.dbos.dev/python/examples/agent-inbox) waits for an approval message with a timeout. [Reviews](workflows/reviews/demo.py) uses an indexed inbox, assignment generations and reminder deadlines. A trusted application must authenticate voters and authorize routing. A dedicated task product has an advantage when you need a ready-made UI and identity integration.

### Should partial success stay in place?

[Restate’s booking saga](https://github.com/restatedev/examples/blob/main/python/patterns-use-cases/sagas/app.py) and [Temporal’s saga](https://github.com/temporalio/samples-java/blob/main/core/src/main/java/io/temporal/samples/hello/HelloSaga.java) register explicit compensation. [Saga](workflows/saga/app.py) attaches compensation to the booking action. The room cancellation must succeed before the rail cancellation starts. A nonrefundable purchase can still require manual resolution. For reversible resources that should follow the latest state, use `maintain` as in [Pickup](agents/pickup/app.py).

### Which findings can other agents reuse?

[LittleHorse’s orchestrator and workers](https://github.com/littlehorse-enterprises/lh-examples/tree/main/agentic-patterns/orchestrator-workers) generate content with parallel workers. [Incident desk](agents/incidents/app.py) separates a private symptom extracted by `ctx.compute` from a regional finding published by an independent workflow. One advisory can inform many tickets. The [engine test](../tests/engine/test_agents.py) checks exactly which model calls run after a correction and verifies that revocation cancels a pending model request.
