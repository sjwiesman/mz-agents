# Materialized workflows

> **DDIR research branch.** Keep `ddir-runtime` separate from [`main`](https://github.com/sjwiesman/mz-agents/tree/main). Never merge this branch into `main`. DDIR is the only engine here. Materialize supplies indexed inputs and serves the public output views.

Build the [vendored DDIR server](vendor/README.md) with Rust and Cargo. Run `scripts/build_ddir.sh --release` for an optimized build or `scripts/build_ddir.sh` for a debug build, then paste the printed export into your shell. The server builds from this checkout.

[What can a workflow remember?](docs/ddir-research.md) explores capturing a fleeting offer, waiting for stable prices and booking shared room before a worker is free. It also measures the ranked matcher and source guards used here. The capture examples remain standalone experiments.

[Standing decisions and shared resources](docs/plans/2026-12-15-standing-decisions.md) proposes a simpler trading desk, [priority for waiting orders](docs/plans/2026-12-15-standing-decisions.md#prioritizing-waiting-orders), competing alternatives and [agents that can act on changing offers](docs/plans/2026-12-15-standing-decisions.md#agents-that-leave-useful-decisions-behind).

[Awaiting admission in a workflow](docs/plans/2026-12-15-awaitable-admission.md) explores `ctx.admit`, external trade execution and reservations for time intervals, distinct members and compatible cargo.

## Where DDIR differs from SQL

Compare against the [SQL reference at a63416b](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30). See the [implementation plan](docs/plans/2026-12-15-ddir-runtime.md) and [side-by-side measurements](docs/ddir-evaluation.md). Keep this list current whenever a runtime change affects the comparison.

| Decision | SQL runtime | DDIR runtime |
| --- | --- | --- |
| Who chooses work | A subscription hints at a job. Python opens a new transaction and reads the work again. | [Assignment](packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp) pairs a free slot with a current driver. Its output time is the snapshot pin. Queued demand has no pin yet. |
| What `read_at` means | A Materialize read timestamp pins the worker's transaction. | The Materialize timestamp of the assignment is both `ctx.read_at` and the DDIR `as-of` pin. |
| Who goes first | Dispatch follows the subscription queue. | DDIR finds the oldest waiting owners in an index of counts, without reading the rest of the line. An immediate retry goes to the back. Tickets within a reply batch follow arrival order. |
| How results commit | A relay writes timestamps back to tables. SQL resolves the surviving prefix and maintenance copies checkpoints. | Only one assignment can write an owner. DDIR joins each finish to its original assignment and checks the [ordered facts](packages/runtime/src/mz_workflows_runtime/ddp/program/validation.ddp). [Source guards](packages/runtime/src/mz_workflows_runtime/ddp/program/resolver.ddp) reject permanent proposals that read an input changed after assignment, including in the closing cut. [Admission](packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp) settles competing business keys and claims. |
| How a caller follows a repair | A repair writes new parent proofs with new child IDs. | An edge holds the scoped question and the exact answer consumed. When a child returns the same answer, DDIR revalidates the edge directly. |
| How state expires | Maintenance deletes obsolete engine records in Materialize. | [Proofs and witnesses](packages/runtime/src/mz_workflows_runtime/ddp/program/nodes.ddp) are replaced in the dataflow. The runtime trims lookup history through the oldest outstanding pin. |
| What survives suspension | A prior complete graph can keep a disconnected loop suffix available for reuse. | DDIR keeps reachable nodes and the last complete value. A detached suffix may need to run again. The [SDK](src/mz_workflows/sdk/loops.py) builds a loop from calls, and the engine sees only those. |
| What reserves an operation | A winning proposal creates an open operation in SQL. | A [worker assignment](packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp) holds the resource and what the call takes from each pool. [DDIR](packages/runtime/src/mz_workflows_runtime/ddp/program/delivery.ddp) rechecks the exact offer at a fresh source cut. Only the original slot and epoch can settle it. A skipped offer leaves no delivery log entry. |
| When a step seals | A separate dispatch checks authority and copies the step result. | The [graph](packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp) seals a valid step in the cut that accepts its proof. There is no additional dispatch window for cancellation. |
| How local receipts arrive | A reservation and settlement pass through the SQL prefix. | An allocation changes balances and publishes history at the closing cut. Its receipt becomes visible one millisecond later, alongside any source changes at that time. |
| How many calls can start | Multiple calls can win against the same limit in one batch. | [The ledger](packages/runtime/src/mz_workflows_runtime/ddp/program/calls.ddp) starts every call whose rules pass, in order of arrival. A call that must wait keeps its place against later requests of every kind. A promotion occupies a slot without contacting a provider. |
| How admission is ordered | One SQL prefix orders protected inputs, settlements and limit checks. | A cut first applies source revisions, prior review outcomes and settled calls. [Decisions](packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp), [allocations](packages/runtime/src/mz_workflows_runtime/ddp/program/allocations.ddp) and [calls](packages/runtime/src/mz_workflows_runtime/ddp/program/calls.ddp) then stand in one line in the [ledger](packages/runtime/src/mz_workflows_runtime/ddp/program/ledger.ddp). Requests go in order of arrival, and every request that fits can win in the same cut. A workflow that reads a final result sees it one cut later. |
| When a decision can retry | Missing supply installs a witness on that partition. | A decision that must wait keeps its proposal and its place in line. The engine tests it again as balances and prices change, and the worker runs again only if something it read changes. A declined hold is tested again until it fits. A declined commit stays final. |
| How a stock sample retires purchases | A sample may retire a covered prefix and stay unavailable until a later clean read. | [Sampling](packages/runtime/src/mz_workflows_runtime/ddp/program/samples.ddp) discards the entire count if a purchase overlaps. A new count must start after every settlement it retires. The balance disappears while a purchase is in flight. |
| What numbers fit | SQL uses numeric arithmetic for aggregate balances. | DDIR uses signed 64-bit integers. Keep all intermediate products, sums and time arithmetic in range. |
| What maintenance removes | The maintainer checkpoints the prefix and retires historical engine rows. | `maintain` removes superseded mirror rows and prunes scheduler history. DDIR retains business bindings and guarded source revisions in memory. Ordinary owner versions need no separate index. The delivery log grows separately. |
| How workers disconnect | A slot can be reused after a disconnect. | A slot lasts for one worker. Workers can come and go, and [a lost job runs again](#when-code-or-a-worker-fails). Run one uninterrupted runtime. |
| What SQL readers see | Input and output views share one Materialize timeline. | A [bridge](packages/runtime/src/mz_workflows_runtime/bridge.py) publishes each epoch's changed answers atomically. A SQL query can see newer inputs alongside older workflow answers. |

**Installing the typed runtime.** Upgrade workers and the listener together for [protocol v7](docs/protocol.md). `mz-workflows-sdk build` turns an app into an artifact, a file with every declaration and no code. The engine in `mz_workflows_runtime` works from that artifact and never imports the SDK or your modules. From Python, call `install(db, app.build_artifact())` from `mz_workflows_runtime.deployment`. Use a fresh scratch database for the [typed projections and mirror](docs/plans/2026-12-17-ddir-runtime-boundary.md#implementation-boundary). Earlier schemas have different columns. Application values stay JSON. The same DDP program handles every deployment.

**How time advances.** The [bridge](packages/runtime/src/mz_workflows_runtime/bridge.py) sends application changes at their Materialize timestamps. `SUBSCRIBE WITH (PROGRESS)` advances the DDIR frontier even on idle inputs. A single advance can close many milliseconds. For example, when progress jumps from 1000 to 2001, a [timer](packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp) due at 1500 can assign an available worker at 1500. The worker keeps that pin even if its first fetch arrives after 2000. A reply must wait for a fresh closed cut. This can add latency when subscription progress is infrequent. See [the timing rules](formal/MODEL.md#native-source-time).

**Example.** A quote waits for a worker at epoch 10. West costs $4 when a worker takes it at 12. West rises to $5 at 13. Even a fetch sent after that change reads $4 at 12. The $12 quote for three boxes can win its write but fails the live evidence check. The next invocation publishes $15. [Run this scenario](tests/ddir/test_quote.py) with `MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_quote.py`.

**Current coverage.** The DDIR path supports live roots, application views, delayed reads, duplicate and missing keys, readiness, withdrawal, timers, computes, frozen answers, incremental loops and workflow output dependencies. It also runs observables, TTLs, call rules, `maintain`, `commit`, promotion, undo and SDK sagas. It supports final decisions, atomic pages, review outcomes, shared pools, waiting requests and sampled stock. These [admission tests](tests/ddir/test_admission.py) cover competing tickets, a one-epoch vote, a withdrawn order and an input that changes and changes back. The examples run with scripted model replies in CI. Use a fresh installation for each run. The public projections cover these examples. Internal SQL tables and diagnostic columns from the reference engine are unavailable.

## Run the first workflow

Start a local Materialize on port 16875 or set `MZ_URL`. The following test creates a fresh database, runs the CLI in separate processes, exercises output maintenance and drops the database.

```sh
uv sync --locked
scripts/build_ddir.sh
MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_cli.py
```

For your own workflow, create the application views first. Use a new database. Replace `my_app:app` with your Python module and App. Run the last two commands in separate terminals.

```sh
uv run mz-workflows-sdk build my_app:app --out app.pb
uv run mz-workflows install app.pb
uv run mz-workflows run
uv run mz-workflows-sdk serve my_app:app
```

Only `mz-workflows-sdk` imports your code. `mz-workflows` needs the artifact and the database. They come from different packages, so the two sides can be installed apart. `uv sync` installs all of them in this checkout.

| Package | What it has | Depends on |
| --- | --- | --- |
| [`mz-workflows`](src/mz_workflows/) | The Python SDK, its worker and `mz-workflows-sdk` | Contracts, mz-workflows-host |
| [`mz-workflows-runtime`](packages/runtime/) | The engine and `mz-workflows` | Contracts |
| [`mz-workflows-host`](sdk-core/python/) | PyO3 extension with the shared Rust core, used by `mz-workflows` | Contracts |
| [`com.materialize:workflows`](sdk-java/) | Java 27 SDK with a platform jar | Shared core via FFM |
| [`@materialize/workflows`](sdk-typescript/) | TypeScript SDK for Node 24.2 or later | Shared core as a Wasm module |
| [`mz-workflows-contracts`](packages/contracts/) | The [artifact](docs/contracts.md) and the [worker protocol](docs/protocol.md) | |

Java applications start with the [Java guide](sdk-java/README.md), and TypeScript applications with the [TypeScript guide](sdk-typescript/README.md). [SDK parity](docs/sdk-parity.md) compares them with Python. Each SDK owns the network connection and executes user code, and the shared [Rust core](sdk-core/README.md) accepts and returns bytes. To write an SDK in another language, follow the [binding guide](docs/sdk-core.md#write-a-binding).

The runtime also needs a DDIR server. Outside a checkout, set `MZ_WORKFLOWS_DDIR_SERVER` to its path. Run `scripts/check_wheels.sh` to build every package and check each one in an environment of its own.

The [Materialize introspection reference](docs/introspection.md) covers every table and view in `mw`, what writes it and what each row means. Query `mw.workflow_outputs` for live results and `mw.decision_status` for the last completed result and its validity. Read permanent results from `mw.final_outputs`, open reviews from `mw.pending_decisions`, current limits from `mw.pool_balances` and reasons for admission and service waits from `mw.waiting_requests`. Run `uv run mz-workflows maintain` to reclaim superseded mirror rows.

For monitoring and autoscaling, start with [worker capacity and progress](docs/introspection.md#worker-capacity-and-progress). Install in a fresh database. Check freshness and session identity before acting. A missing row is unknown capacity. The [design](docs/plans/2026-12-27-introspection.md) gives a scaling policy and describes further diagnostics.

```sql
SELECT session, fingerprint, published_through, admitted, busy, free,
       queued, oldest_wait_ms, isolated_queue
FROM mw_introspection.capacity;
```

To learn the SDK, start with `help(mz_workflows)` and `help(mz_workflows.agents)`. The doc comments say when to use each part, what it needs and how it fails. [Tests](tests/sdk/test_docs.py) register and type-check every example in them.

## Read the dataflow

Start with the [shared types](packages/runtime/src/mz_workflows_runtime/ddp/types.ddp). An `Owner` identifies a workflow and its driver key. A `NodeKey` adds the question that the owner asked. A worker receives an `AssignmentId` that pairs its slot with the epoch when it took the job. The [runtime](packages/runtime/src/mz_workflows_runtime/engine.py) keeps the rules below installed as one program. For a wait with multiple members, a [temporary query](docs/ddir-ephemeral-queries.md) joins those positions to the same receipt index at the assignment timestamp.

1. [Check source revisions](packages/runtime/src/mz_workflows_runtime/ddp/program/resolver.ddp) and [identify ready rows](packages/runtime/src/mz_workflows_runtime/ddp/program/inputs.ddp).
2. [Reconcile stock](packages/runtime/src/mz_workflows_runtime/ddp/program/samples.ddp) and [bind permanent decisions](packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp).
3. [Attach nodes](packages/runtime/src/mz_workflows_runtime/ddp/program/nodes.ddp), [compare receipts](packages/runtime/src/mz_workflows_runtime/ddp/program/receipts.ddp) and [find the first stale read](packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp).
4. [Find authorized operations](packages/runtime/src/mz_workflows_runtime/ddp/program/providers.ddp), [apply local changes](packages/runtime/src/mz_workflows_runtime/ddp/program/allocations.ddp), [decide which calls can start](packages/runtime/src/mz_workflows_runtime/ddp/program/calls.ddp) and [say why the rest wait](packages/runtime/src/mz_workflows_runtime/ddp/program/waiting.ddp). All of them read [one set of balances](packages/runtime/src/mz_workflows_runtime/ddp/program/ledger.ddp).
5. [Assign free workers](packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp). The [intake](packages/runtime/src/mz_workflows_runtime/ddp/program/intake.ddp) stages facts until a fenced finish. [Dispatch](packages/runtime/src/mz_workflows_runtime/ddp/program/dispatch.ddp) emits evaluation, service and delivery commands.

To trace a read, follow the `read` input from [the worker relay](packages/runtime/src/mz_workflows_runtime/stream.py) through `intake.ddp`. The relay sends a tuple in `ReadInput` field order. Once [validation](packages/runtime/src/mz_workflows_runtime/ddp/program/validation.ddp) accepts the reply, `wire_evidence` carries the read into `nodes.ddp`. The dataflow turns it into `Present`, `Missing` or `Blocked`. In `graph.ddp`, `same_absence` matches only a saved `Missing` read whose key remains unoccupied. A JSON `null` is a present value.

A [collection function](packages/runtime/src/mz_workflows_runtime/ddp/functions/) names a calculation inside this program. For example, [`decide`](packages/runtime/src/mz_workflows_runtime/ddp/functions/decide.ddp) works out who goes ahead when several requests share the same balances. A [small caller](tests/ddir/functions/ddp/ledger.ddp) gives it a ledger of its own, so [the test](tests/ddir/functions/test_ledger.py) can compare every cut with a serial interpreter without running a workflow.

When changing these types, preserve field order at the Python boundary and check variant order wherever `min` chooses a winner. To check the [Python field order and planner round trips](tests/ddir/test_program.py), build the planner alongside the debug server and run the tests.

```sh
cargo build --locked --manifest-path vendor/differential-dataflow/Cargo.toml -p interactive --bin ddir-plan
uv run pytest -q tests/ddir/functions tests/ddir/test_program.py
```

## SQL reference guide

The [SQL guide and examples](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30#readme) cover the full SDK. The [interactive guide](docs/workflows.html) explains that engine. The application examples here serve as parity scenarios while each capability moves to DDIR.

<details>
<summary>Full SDK reference for the SQL checkout</summary>

A row in a Materialize view drives an async Python function. Its return is published in an indexed materialized view. Other workflows can read that output, and SQL tracks when the evidence behind it changes.

The SDK supports keyed reads, reactive computes, incremental loops, frozen answers, external observations, absolute timers and actions with two lifecycles. Use `maintain` for a state that should last while declared. Use `commit` for a permanent business obligation. Both return awaitable handles. The [runtime](docs/protocol.md#worker-concurrency) streams each invocation under a pinned assignment. DDIR decides which proofs remain valid and which effects may run.

**Research scope.** Start one uninterrupted runtime per installation and connect as many stateless workers as needed. Workers may fail and [new code can take over](#deploy-new-code) while it runs. Restarting the runtime and resuming its subscription are outside the model.

| Use | Meaning | Available in |
| --- | --- | --- |
| `ctx.read(source, key)` | A row of a view, or another workflow's result, at the current pin. `None` if absent. | Everything |
| `await ctx.call(fn, *args)` | The current answer of a compute, observable or agent | Workflows, computes, loops |
| `await ctx.loop(fn, init=, inputs=)` | The final state of a loop | Workflows, computes, loops |
| `await ctx.all(...)` | Several answers or receipts at once | Workflows, computes, loops |
| `await ctx.freeze(fn, *args)` | The first valid answer, kept from then on | Workflows, computes, loops |
| `await ctx.maintain(action, target)` | True for as long as the workflow says so | Workflows, computes, loops |
| `await ctx.commit(action, target)` | Done once, for good | Workflows, computes, loops |
| `await ctx.sleep_until(when)` | Publish the reached declarations and wake at a deadline | Workflows, computes, loops |

**A workflow is a compute that starts from a row of a view.** The runtime assigns each row to a worker, and the worker runs the function. So a compute can do whatever a workflow can: read, call, hold, commit, sleep and freeze. The engine tracks its evidence separately. A change reruns the compute, and its caller only if the answer differs. What a compute asks for belongs to the row of the workflow. A hold ends when the compute no longer asks for it, or when nothing calls the compute. Everything takes `Ctx` except a decision, which only reads and takes `ReadCtx`.

**`uses=` lists everything a function reads**, including views, computes, observables, loops, agents and other workflows. A compute brings what it uses itself. `maintain=` and `commit=` list actions. Whoever uses a compute, loop or agent that acts lists its actions too, so the header of a workflow names everything it can change. Registration checks this.

## Explore the examples

The [example guide](examples/README.md) includes workflows and ten agents. It [compares the scenarios](examples/README.md#how-the-examples-compare) with published examples from LittleHorse, Restate, Temporal and DBOS.

| Question | Start here |
| --- | --- |
| Can I hold exposure while a trade awaits approval? | [Trade booking](examples/workflows/trading/app.py) · [Interactive desk](examples/workflows/trading/README.md) |
| Can I reserve inventory and credit atomically? | [Checkout](examples/workflows/checkout/app.py) |
| Can I correct one sample without replaying the batch? | [Inspection](examples/workflows/inspection/app.py) |
| Can a payment wait for a better rate, and an overdraft start a cooldown? | [Payments](examples/workflows/payments/app.py) |
| Can a large job get its turn while small ones keep arriving? | [Render farm](examples/workflows/renders/app.py) |
| Can food and chemicals stay off the same trailer? | [Trailers](examples/workflows/trailers/app.py) |
| Can two teams share one reservation? | [Studios](examples/workflows/studios/app.py) |
| What happens when an invoice is paid or its grace period changes? | [Dunning](examples/workflows/dunning/app.py) |
| Can a trial become permanent without another provider call? | [Workspaces](examples/workflows/workspaces/app.py) |
| How do I preserve every event when the latest state changes? | [Parcels](examples/workflows/parcels/app.py) |
| Which load gets the last trailer when a train connection fails? | [Freight recovery](examples/agents/freight/app.py) |
| Does an approval survive a change to the invoice split? | [Cash application](examples/agents/cash_application/app.py) |
| Can an agent try another dock when one is full? | [Dispatch](examples/agents/dispatch/app.py) |
| Can an agent drain hosts without taking down the cluster? | [On call](examples/agents/oncall/app.py) |
| Can a purchase wait for its price without asking the model again? | [Restock](examples/agents/restock/app.py) |
| Can an agent pay refunds within limits it never sees? | [Support](examples/agents/support/app.py) |
| Can an agent negotiate by email and still keep every contract? | [Supply disruption](examples/agents/disruption/app.py) |
| Can an agent rebook a group from the notes they left? | [Group trip](examples/agents/trip/app.py) |
| Which outbound shipments contain material from a defective lot? | [Quality containment](examples/agents/quality/app.py) |

## Coordinate durable work

The [coordination plan](docs/plans/2026-12-13-materialize-coordination.md) separates information the application must supply from work the runtime can perform.

| Requirement | Implementation |
| --- | --- |
| Choose the first claim | [Claim](examples/workflows/claims/demo.py) one seat per generation from a pool of one, with a permanent result per request. |
| Wait for every preceding acknowledgment | [Read scans in source order](examples/workflows/ordered/app.py) with `ctx.loop` and await each commit. |
| Require independent signoff | [Bind approval to each allocation line](examples/agents/cash_application/app.py) before committing a posting request. |
| Reverse a partial itinerary | [Run an immutable saga](examples/workflows/saga/app.py) with a typed inverse for each forward receipt. |
| Route a human review | [Query the review inbox](examples/workflows/reviews/demo.py) by reviewer, escalate it and accept the first eligible vote. |
| Distribute independent jobs | [Run two workers](examples/workflows/batch/demo.py) and aggregate current results in SQL. |

Read the [usage contracts](docs/coordination.md) before choosing a pattern. Claims awards the seat to the first valid proposal in resolver order. If source order matters, supply it through an indexed view.

## Try it locally

Use Python 3.13, uv and a local Materialize. The demo uses `MZ_URL`, defaulting to `postgresql://materialize@localhost:16875/materialize`. It creates a fresh database, runs a worker in another process and drops that database on exit.

```sh
docker run -d --name mz-workflows-dev -p 16875:6875 materialize/materialized:v26.47.0
scripts/enable_repeat_row.sh mz-workflows-dev
uv sync --locked
uv run python -m examples.workflows.invoices.demo
```

The [invoice app](examples/workflows/invoices/app.py) reads totals per purchase order. The following functions work with its registered projections.

```python
@app.compute(uses=[receipts])
async def fully_received(ctx: Ctx, po: str, qty: int) -> bool:
    receipt = ctx.read(receipts, po)
    return receipt is not None and receipt.qty >= qty


@app.workflow(over=invoices, uses=[fully_received, terms], maintain=[hold], commit=[remind])
async def review(ctx: Ctx, invoice: Invoice) -> str:
    if await ctx.call(fully_received, invoice.po, invoice.qty):
        return "matched"
    ctx.maintain(hold, invoice.id)
    await ctx.sleep_until(invoice.remind_at)
    permission = ctx.read(terms, invoice.id)
    if permission and permission.allowed:
        return await ctx.commit(remind, invoice.id)
    return "short"
```

At four units out of ten the invoice is short. Sleeping publishes the hold. Deliver one more unit and only the compute runs. At ten the decision returns `"matched"` and releases the hold. If the invoice stays short until the deadline, the workflow checks permission and awaits a reminder receipt. The demo uses scripted providers and verifies their request log across withdrawal and reappearance.

## Reuse a loop across changes

Suppose `jobs` drives one workflow per import and `pages` maps each page key to a row with a count. A loop body gets the position, incoming state and explicit inputs. Each call to it is one step.

```python
from mz_workflows import Continue, Ctx, Iteration, ReadCtx, Stop


@app.loop(uses=[pages])
async def count_page(ctx: Ctx, i: int, total: int, job_id: str) -> Iteration[int]:
    page = ctx.read(pages, f"{job_id}/{i}")
    if page is None:
        return Stop(total)
    return Continue(total + page.count)


@app.workflow(over=jobs, uses=[count_page])
async def count(ctx: Ctx, job: Job) -> int:
    return await ctx.loop(count_page, init=0, inputs=job.id)
```

The missing page is a tracked read. When it appears, the loop resumes there. A correction to an earlier page reruns its step. Once the state matches again, the engine reuses whole ranges of later pages. A driver change unrelated to `job.id` can reuse every step.

- Identical steps of one workflow row share a result, even when they come from different loop runs. Use a named async function with typed state and inputs, without captured variables. Pass every value that affects later steps explicitly, including pending proposals. Keep state bounded when possible. A growing transcript costs its full size at each boundary.
- Use the same state type for `init`, `Continue` and `Stop`. The first `Stop` returns its state. A loop can list other loops in `uses=`.
- Only the step reads what the loop lists in `uses=`. A workflow that reads the same view lists it too.
- A loop that lists actions in `maintain=` or `commit=` can act. Whoever runs it lists them too. A reused step keeps its declarations. A complete decision that stops earlier releases omitted holds. Give each declaration a unique business key across the decision.
- Keep workflow code deterministic. Use only SDK operations to suspend. A fetched row resumes the current Python call at the same snapshot. A wait for an external answer ends the invocation and the affected code runs again when ready.

See the [nested receipt example](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_loop_waits.py) and [work budget](docs/protocol.md#loops-and-the-work-budget).

## Choose which evidence stays live

Use `await ctx.call(fn, *args)` to track a compute independently. Use `await ctx.freeze(fn, *args)` to keep its first validated answer for the workflow key and exact compute call. Both use the same compute registered with `@app.compute`. One that lists actions cannot be frozen, because its holds have to keep following its answer. A frozen answer survives withdrawal and reappearance. Put a business revision in its arguments for a new decision. Always read live authorization and eligibility outside the frozen call.

Register a read-only provider with `@app.observable`. The worker calls it separately from the pure workflow. A miss suspends the caller. For example, an app with a registered `invoices` view and an async `lookup_rate` provider can use the same compute for a current quote and a frozen quote.

```python
rates = app.pool("rates", limit=100, window=timedelta(minutes=1))


def one_call(po: str):
    yield rates.take("all", 1)


@app.observable(version="1", ttl=timedelta(minutes=1), rules=one_call, timeout=timedelta(seconds=5))
async def rate(po: str) -> int:
    return await lookup_rate(po)


@app.compute(uses=[rate])
async def quote(ctx: Ctx, po: str) -> int:
    return await ctx.call(rate, po)


@app.workflow(over=invoices, uses=[quote])
async def compare(ctx: Ctx, invoice: Invoice) -> tuple[int, int]:
    initial = await ctx.freeze(quote, invoice.po)
    current = await ctx.call(quote, invoice.po)
    return initial, current
```

A workflow may also list `rate` in `uses=` and call it directly. Observations share answers within the same owner, version and exact arguments. Include tenant and effective access scope in those keys. To share across owners, publish a keyed workflow output. By default answers have no expiry. A finite TTL blocks dependent admissions on expiry. Only demanded reads refresh. Equal answers restore validity without replay. A permanent provider error raised as `ObservationFailed` remains a typed error for that fingerprint.

## Publish a final decision

Use a workflow when a change should revise the result. Use a decision when the first valid result must stand. For example, an accepted quote keeps the rate that applied when the decision won, even if the rate changes or the request disappears.

```python
@app.decision(over=requests, uses=[rates])
def quote(ctx: ReadCtx, request: Request) -> int | None:
    rate = ctx.read(rates, request.region)
    return rate.cents * request.units if rate else None
```

The driver key identifies the decision within `quote`. Give a new request a new key. A list, a rejection and JSON null are all legitimate single results. A decision has nothing to wait for, so it is a plain function. Publication happens later, when DDIR validates the driver, fetched keys and source readiness together. A withdrawal before that cutoff cancels the attempt. A changed rate causes another attempt if the request is still eligible.

Another workflow lists `quote` in `uses=` and calls `ctx.read(quote, request_id)`. This also works inside another decision or a workflow that uses allocations. Missing and pending results both appear absent. A downstream decision can permanently publish a fallback on that absence. To require a published result, join the driver to `mw.final_outputs` in SQL before running the workflow. SQL readers use the indexed materialized view directly.

```sql
SELECT row_key, value, epoch, ticket
FROM mw.final_outputs
WHERE workflow = 'quote';
```

For a bounded group, give the driver an ordered list of typed records with distinct, nonempty text keys. Return one value per record in the same order. The runtime takes each identity from the pinned driver. A single conflict rejects the entire group.

```python
from mz_workflows import Page

batch = Page(items="orders", key="id", limit=32)


@app.decision(over=pages, uses=[rules], page=batch)
def screen(ctx: ReadCtx, orders: OrderPage) -> list[bool]:
    rule = ctx.read(rules, orders.region)
    return [rule is not None and order.qty <= rule.maximum for order in orders.orders]
```

Here `ctx.read(screen, order_id)` returns one boolean. A region can drive many pages. Exclude completed keys in SQL **before** applying the ordered limit. The engine waits while any member has already been published. The [two-worker example](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_finalize.py) defines such a page view over `mw.final_outputs`. Call `prepare(db)` to create the `mw` schema, then create the view, then call `install(db, app.build_artifact())`. Both functions are in `mz_workflows_runtime.deployment`.

Keep decisions pure. They can use the driver, direct view reads, other final results and ordinary deterministic Python. Put timers, computes, incremental loops, observations and actions in other workflows. A plain decision uses nothing shared. Give it [rules](#decide-against-shared-balances) when the decision and what it takes must win together.

## Declare actions

Define the provider operation once. Give each workflow the lifecycle permissions it needs. In the [workspace example](examples/workflows/workspaces/app.py), trials can be cancelled. A paying customer keeps the workspace they already have.

```python
from datetime import timedelta
from mz_workflows import ActionCtx, Ctx


@app.action(key="self")
async def provision(ctx: ActionCtx, workspace: str) -> str:
    return await provider.create(workspace, idempotency_key=ctx.id)


@provision.undo
async def remove(receipt: str) -> None:
    await provider.remove(receipt)


@app.workflow(over=subscriptions, maintain=[provision], commit=[provision])
async def access(ctx: Ctx, row: Subscription) -> str | None:
    if row.plan == "closed":
        return None
    if row.plan == "paid":
        return await ctx.commit(provision, row.workspace)
    return await ctx.maintain(provision, row.workspace, promote_after=timedelta(days=90))
```

The action name and its key identify one resource across all workflows. The key comes from the target alone. Name one field, or several as in `key=("load", "dock")`. Use `"self"` if the target is text or an integer. Each field is always text or always an integer, and never empty text. Several fields are joined with `/`, and inside each of them `~` becomes `~0` and `/` becomes `~1`. Include tenant and business generation when they distinguish resources. The full target determines whether a receipt matches. Declare a key once per decision, including across loop iterations.

| Current state | `maintain` | `commit` |
| --- | --- | --- |
| Absent | Create a reversible hold. | Create a permanent commitment. |
| Held by this owner | Reuse the receipt or update a changed target. | Promote an exact match. A changed target waits. |
| Held by another owner | Wait. | Wait. |
| Permanent | Reuse an exact match. | Reuse an exact match. |

A permanent resource cannot be demoted, automatically released or changed. A mismatched request stays unresolved, and `mw.failures` lists it as `stuck` until the row or the code asks for something else. So does a request for a key that was refused for good with another target. If a changed order deserves another action, put the revision into the key. Use the result of an awaited call when the workflow output must depend on confirmation.

- Commit-only actions need only the create handler. Maintenance requires `@action.undo` taking the latest receipt and returning `None`. Implement `@action.update` taking that receipt and the new target, returning a replacement receipt. Without it, a changed target waits, also as `stuck`, and the hold stays intact. See [Studios](examples/workflows/studios/app.py).
- Every handler may take a leading `ctx: ActionCtx`. Its `id` identifies this provider operation, `owner` identifies the declaring workflow row and `key` is the resource key. Use `ctx.id` for deduplication. Raise `EffectFailed` only for a definitive refusal. Any other exception or a timeout makes the outcome [unknown](#when-nobody-knows-whether-it-happened).
- `promote_after` needs both permissions and a positive duration. The await returns the hold receipt immediately upon confirmation. Materialize measures elapsed time from the first successful hold settlement. Updates preserve that start. Successful cleanup resets it. At the deadline the same owner must still authorize the exact held target. Promotion copies the receipt locally and takes nothing more from any pool. If the provider itself must finalize a purchase, model that as a separate commit.
- A [saga](docs/coordination.md#reverse-compensation) can register `@action.compensate` for business-specific reversal. Regular maintenance always uses `undo`.

**Await when you need the receipt.** Only explicitly awaited requests can start before a return or future timer. A later accepted decision omitting an awaited maintain still requests cleanup. An admitted commit survives omission. Failure during a replacement preserves applied resources, including any acquired by earlier awaits.

Use `await ctx.all(a, b, a)` for independent observation and action handles. The SDK fetches each distinct answer once at the same timestamp and preserves argument order. It returns a tuple or raises the first definitive refusal in argument order after all answers arrive. A refusal leaves successful siblings in place. Use sequential awaits when a result determines whether another action may proceed. Computes can only read.

Pass an absolute timezone-aware datetime to `sleep_until`. Materialize wakes the workflow at the deadline or when its evidence changes. A future timer publishes declarations without producing a return value. A previous return stays visible for reporting with `valid = false`.

## Share what can run out

A **pool** is something that can run out, such as seats, credit or tokens. A **counter** adds up events. A policy is a function that yields rules about them. It never sees a live value. The engine fills those in at the moment it decides, tests all the rules together and then makes all the changes together.

```python
class Hall(BaseModel):
    hall: str
    seats: Live


halls = app.view("app.halls", "hall", Hall)
seats = app.pool("seats", over=halls, limit="seats")
strikes = app.counter("strikes", window=timedelta(minutes=1))
```

| Rule | What it does |
| --- | --- |
| `seats.take("west", 3)` | Takes three units. They must fit under the limit. |
| `seats.add("west", 3)` | Puts units back, or tops the pool up. A pool with a window refuses it, because its units come back on their own. |
| `strikes.add("ann")` | Counts something. `when="failed"` counts it only if the request ends that way. |
| `require(strikes.count("ann") <= 2)` | Refuses the request if the test fails. |
| `wait_for(rates.live("EUR").ask <= 120)` | Makes the request wait until the test passes. |
| `.otherwise(strikes.add("ann"))` | Added to a `take` or a `require`. Counts something if that rule is the one that fails. |

Tests can use `pool.left(key)`, `pool.used(key)`, `counter.count(key)` and `view.live(key).field`. The limit of a pool is a number, or a field that the model of a view marks as `Live`. The engine subtracts what workflows use, so publish the gross supply. An amount can be a live field too. While a live amount or price is negative, the request waits. `window=` gives units back after a while, and `reusable=True` gives them back when the request ends.

No number may exceed 10^15 in size, including limits, live fields and durations. A live field outside that range counts as missing. Units times their price stop short of 2 × 10^15, so they still exceed every limit.

| Who has rules | How to attach them | If a pool is short |
| --- | --- | --- |
| [A decision](#decide-against-shared-balances) | `rules=` on the decision | Refused, or waits with `wait=True` |
| [An allocation](#set-something-aside) | The allocation is the policy | Refused, or waits with `wait=True` |
| [A provider call](#limit-provider-calls) | `rules=` on the action or observable | Waits. A failed `require` refuses an action. |

### Set something aside

Use an allocation to hold several resources together. In [checkout](examples/workflows/checkout/app.py), two orders can compete for the same item, the same buyer's credit, or both. The workflow awaits it like any action, and the engine carries it out itself.

```python
inventory = app.view("app.inventory", "sku", Inventory)  # units: Live
stock = app.pool("stock", over=inventory, limit="units")


@app.allocation(key="id")
def reserve(cart: Cart):
    for sku, units in cart.lines.items():
        yield stock.take(sku, units)


@app.workflow(over=orders, maintain=[reserve], commit=[reserve])
async def fulfill(ctx: Ctx, order: Order) -> str:
    try:
        if order.paid:
            await ctx.commit(reserve, order.cart)
            return "confirmed"
        await ctx.maintain(reserve, order.cart)
        return "reserved"
    except EffectFailed:
        return "declined" if order.paid else "backordered"
```

The allocation key identifies a cart. A successful await returns the typed target as its receipt.

| What happened | What the workflow sees |
| --- | --- |
| A hold cannot fit | `EffectFailed`, which says why, as in `a rule failed: room/A is 1 short`. Keep declaring the hold, and it is tried again whenever the numbers change. |
| A replacement cannot fit | The previous amounts remain held. The refusal describes the proposed replacement. |
| A commit cannot fit | A permanent refusal for this identity. A new attempt requires a new business key. |
| The allocation has `wait=True` | The await stays open until it fits. It keeps its place in line, which a refused hold does not. |
| Payment arrives | An exact target held by this owner becomes permanent without taking anything more. Confirm any resize before changing to commit. |
| A hold is withdrawn | Everything it held comes back. A committed allocation stays charged. |

If several workflows want the same key, one of them gets it. A request that cannot fit does not keep the others from trying.

A lower limit can leave a pool overdrawn. Existing holds remain valid, and a hold can still shrink or end. An allocation keeps what it takes, so it cannot use `pool.add`, `otherwise`, `estimate`, a window or a reusable pool.

Allocation workflows can use direct view reads, loops, computes, ordinary provider actions and nonexpiring observations. They can read the results of decisions. Registration rejects dependencies on revisable workflow outputs or expiring observations, including through computes.

Use one allocation for an atomic group. Independent `ctx.all` siblings can succeed separately. If shipping depends on a reservation, await it first. In a saga an owned allocation has automatic compensation. Give each reversible stage its own immutable business key. A reused receipt confers no right to release another command's stock.

Run `uv run python -m examples.workflows.checkout.demo` to try a restock, a promotion and a credit refusal.

### Decide against shared balances

A warehouse transfer needs its entire source quantity before it credits the destination. A decision takes a policy over its typed driver. It returns a `Proposal`, because the ledger has a say.

```python
def transfer(move: Transfer):
    yield stock.take(move.source, move.units)
    yield stock.add(move.destination, move.units)


@app.decision(over=moves, rules=transfer)
def relocate(ctx: ReadCtx, move: Transfer) -> Proposal[str]:
    return Proposal("moved", otherwise="insufficient")
```

The result and all its changes land together. A shortage permanently publishes `"insufficient"` and moves nothing. A stale input causes a retry. Even a move from A to A must fit before it can return `"moved"`. Use a new driver key to try a declined request again.

### Wait instead of refusing

Set `wait=True` on the decorator, and a short pool makes the decision wait. A failed `wait_for`, or a price or limit with no value, makes any decision wait.

```python
from datetime import datetime


class Payment(BaseModel):
    pence: int
    pay_by: datetime


rates = app.view("app.rates", "pair", Rate)  # ask: Live
wallet = app.pool("wallet", over=accounts, limit="pence")


def affordable(payment: Payment):
    yield wait_for(rates.live("GBP/EUR").ask <= 120)
    yield wallet.take("treasury", payment.pence)


@app.decision(over=payments, rules=affordable, wait=True)
def pay(ctx: ReadCtx, payment: Payment) -> Proposal[str]:
    return Proposal("paid", otherwise="late", deadline=payment.pay_by)
```

- **The worker runs once.** The engine keeps the result and tests it again as balances and prices change. If a row that the worker read changes, the worker runs again.
- **At the deadline** the workflow publishes `otherwise`. Without one it can wait forever.
- **Requests line up in order of arrival**, and decisions, allocations and calls share the line. A waiting request holds its place, so later ones cannot take the units it needs. A decision keeps its place when its worker runs again. A request too large for its pool holds nothing up. A waiting request leaves the line as soon as a later one takes the resource or the decision key it needs. A decision that is short is refused even if only a waiting request ahead of it wants the units.
- **A call that only lacks a worker keeps its place too**, so a later request may find the pool short before the call has started. If the call holds no place, because of `reserve_after`, nobody is refused because of it. A request that would be is tested again until the call starts or steps aside.
- **`place=Place(defer=...)`** lines a request up as if it arrived that much later. Use it to let urgent work pass. **`Place(reserve_after=...)`** lets others pass for that long first, and `None` never holds a place.

To see what holds a request up, query `mw.waiting_requests`. It has one row per reason.

```sql
SELECT workflow, row_key, action, undo, reason, name, needs, available, place
FROM mw.waiting_requests
ORDER BY place;
```

| `reason` | What `name` is |
| --- | --- |
| `balance` | A pool that is short or a counter that is too high. `needs` is what the request would take, or 0 if it only reads the balance. If `available` covers a positive `needs`, an earlier request holds the difference. |
| `field` | A live field of a view that fails a test, or that makes an amount or a price negative. |
| `missing` | A price or limit with no value. |
| `worker` | Empty. The call only needs a free worker. |
| `never` | Empty. The rule compares nothing but constants, such as a pool with itself, and can never pass. |

`needs` is `NULL` for every reason but `balance`. `place` is a time in milliseconds, and a lower one goes first. A refused hold has its answer, so it is not listed. `undo` marks a row about the [separate balance for undoing](#limit-provider-calls), and `available` then says what is left there. `mw.pool_balances` gives the limit, use and availability of each pool key, with `undo_used` for that separate balance, and `mw.counter_values` gives each counter.

### Value each unit at its current price

Every unit costs **1** by default. To value units at a changing rate, name the price field once on the pool.

```python
room = app.pool("room", over=limits, limit="ceiling", price="price")
```

Now `room.take("ABC/buy", 5)` asks for five shares at their current price. With a ceiling of 1,000 cents and a price of 150 cents, six shares fit. Buying five leaves 250 cents available. If the price rises to 180 cents, the engine revalues those shares and leaves 100 cents available. The workflow does not need to run again.

Allocations and booked decisions follow the current price. A pending review holds its original value until answered. When the price is missing or negative, the balance is unknown. New requests wait and `mw.pool_balances` has no row for that key, while releasing an allocation can still proceed.

### Wait for a view before publishing a decision

The [trading workflow](examples/workflows/trading/app.py) reserves exposure when an order fits and waits for review on larger orders. The same pattern works for a delivery confirmation or a cancellation. Without rules, omit `otherwise`.

```python
from mz_workflows import Proposal, ReadCtx, Review


class Resolution(BaseModel):
    outcome: str
    reviewer: str | None
    vote_id: str | None


resolutions = app.view("app.trade_resolutions", "admission_id", Resolution)


@app.decision(over=requests, uses=[resolutions], rules=exposure)
def book(ctx: ReadCtx, trade: Trade) -> Proposal[Receipt]:
    review = None
    if trade.review_ms:
        review = Review(
            resolutions,
            accept="approved",
            release={"rejected": trade.receipt("rejected"), "expired": trade.receipt("expired")},
        )
    return Proposal(trade.receipt("booked"), otherwise=trade.receipt("insufficient"), review=review)
```

A shortage immediately publishes `insufficient`. Successful admission freezes the request, the proposed result and what it takes. Units it would add give nobody room until the review accepts. The driver can disappear and the decision stays pending. Use the indexed inbox to see which admission an upstream service should act on.

```sql
SELECT admission_id, row_key, request, proposed, admitted_at
FROM mw.pending_decisions
WHERE workflow = 'book';
```

The view in `Review` must be listed in `uses=`, keyed by the admission ID, and expose a text field named `outcome`. Include any other fields you want to preserve with the winning row. A unique, ready row with the acceptance label publishes the proposed result. A release label publishes the associated alternative. Missing, ambiguous or unrecognized rows leave the decision pending. Only the terminal result appears in `mw.final_outputs` and `ctx.read(book, key)`.

The first eligible row in Materialize time wins permanently, even if it disappears before the subscription catches up. [Trading SQL](examples/workflows/trading/inputs.sql) selects authorized votes before the deadline and emits an `expired` row at the deadline. The review service writes to its own database. A vote that reaches Materialize late cannot win on the strength of an earlier timestamp supplied by the reviewer. Without a matching row the hold can remain indefinitely.

To let the engine end the review, pass `timeout=` to `Review` and add a result for `"expired"` to `release`. The time counts from admission, and a vote at that same moment comes too late.

A timely approval replaces the hold with the booked position at the current price. Rejection or expiration releases it. This policy checks risk at admission. A subsequent price change can take approved exposure over its limit. The [demo](examples/workflows/trading/demo.py) shows how that blocks an additional buy while permitting a sell. Run `uv run python -m examples.workflows.trading.demo`.

For the [interactive trading desk](examples/workflows/trading/README.md), run `uv run python -m examples.workflows.trading.server` and open [127.0.0.1:8088](http://127.0.0.1:8088). It runs the same workflow with simulated quotes, a review queue and live portfolio P&L.

### When the warehouse reports remaining stock

Use a fresh quantity observable if the warehouse already deducts purchases from the number it returns. **A successful purchase must mean the debit is visible to any read started afterwards.** An order acknowledgement that only queues shipment cannot provide that guarantee. An `EffectFailed` response must mean nothing was deducted.

```python
@app.observable(ttl=timedelta(seconds=30))
async def available(sku: str) -> int:
    return await warehouse.available(sku)


inventory = app.pool("stock", over=available)


@app.action(key="id")
async def purchase(order: Order) -> str:
    return await warehouse.purchase(order)


@app.allocation(applied_by=purchase)
def stock(order: Order):
    yield inventory.take(order.sku, order.units)


@app.workflow(over=orders, commit=[stock, purchase])
async def fulfill(ctx: Ctx, order: Order) -> str:
    await ctx.commit(stock, order)
    return await ctx.commit(purchase, order)
```

`applied_by` gives the allocation the purchase's key and target type. It never calls the provider on its own. Await the allocation before the purchase. Keep the command available through both awaits. Withdrawing it between commitments can strand a charge because there is no definitive purchase outcome. Use a stable, unique business key. Use `maintain(stock, order)` for a reversible hold before committing the identical target.

For ten items and a purchase of two, the resolver first records ten reported, two outstanding and eight available. A fresh read after the purchase reports eight and clears the two outstanding units in one ticket. Availability stays at eight. The permanent receipts survive. If another purchase crosses the read, the affected limit is unavailable until a clean sample arrives. A busy key can wait through several reads. Other keys continue.

The observable takes one text key and returns a nonnegative integer. Its TTL schedules refresh for active demand, including backorders. A settled purchase triggers reconciliation even if the driver disappears. An invalid or unavailable response leaves the charge in place and the affected key waits for another read. Quantity observables require a TTL and cannot have `rules=`. One paired allocation may cover several sampled keys. Keep other pools and local saga inverses out of that allocation. The warehouse must enforce its own stock limits if other channels can sell between reads.

Run `uv run python -m examples.workflows.warehouse.demo` to buy two items, then the remaining eight. The [example](examples/workflows/warehouse/app.py) uses an in-process warehouse for the demo. The [stock study](docs/plans/2026-12-15-stock-only.md) explains why a passive feed of numbers is insufficient.

## Bound provider work

### Limit provider calls

Give an action or observation `rules=` to say what must be true before a call starts and what it uses. The function takes the same arguments as the call. It yields rules and never sees a live value, because the engine fills those in when it decides.

```python
plans = app.view("app.plans", "team", Plan)  # tokens: Live
tokens = app.pool("tokens", over=plans, limit="tokens", window=timedelta(minutes=1))
sessions = app.pool("sessions", limit=8, reusable=True)
failures = app.counter("failures", window=timedelta(seconds=10))


def call_rules(team: str, prompt: str):
    yield tokens.take(team, 2_000, estimate=True)
    yield sessions.take("model", 1)
    yield wait_for(failures.count("model") <= 3)
    yield failures.add("model", when="failed")
```

- All rules must pass together, and then the call takes everything at once. It holds that amount from the moment a worker starts it.
- `estimate=True` reserves an upper bound. The usage the provider reports with `Measured` replaces it, and a missing report bills the whole estimate. All estimates of one call must be equal, because a reply reports one number. Any other take stands even if the call fails.
- Calls line up in order of arrival. A waiting call keeps its place, so later calls cannot starve it. A call that could never fit holds no place. If several owners want the same thing, the first whose rules pass gets it. [`place=`](#wait-instead-of-refusing) works here too.
- A provider call waits while a pool is short or a `wait_for` fails. **A failed `require` refuses an action before anything is sent.** That is final for a commit, and a hold is tried again when the numbers change. An observable only waits, so `require` is an error there. `otherwise` is an error on both. Use `when=` to count how a call ended.
- Raising a limit starts waiting calls without running the workflow again. A missing or malformed limit makes calls wait.
- Releasing a hold must work even if the pool is used up. An undo draws on a separate balance with the same limit and window. It takes nothing from a pool that never gives anything back. It is a call like any other, so it waits while a price or limit is missing, or while the hold is worth more than the limit.

Cache hits and skipped deliveries cost nothing. Return `Measured(value, units)` with annotation `Measured[T]` to settle actual usage. A provider must stay within its reservation. The window of a completed call starts when it settles.

Set `timeout=timedelta(seconds=2)` on an action or observable to limit each call to two seconds. The default is ten seconds, and two minutes for a model. An observable without an answer is [asked again](#when-code-or-a-worker-fails). An action is not, because it may have happened.

### When nobody knows whether it happened

A carrier takes too long to answer. It may have the booking, so asking again could book two trucks. The outcome of an action is **unknown** if its handler times out, raises anything but `EffectFailed`, or returns something that is not a receipt.

- **Nothing more is sent for that key**, not even an undo.
- **The ledger counts it as done.** With `require(booked.count(load) <= 0)` and `booked.add(load, when="done")`, no other carrier gets the load meanwhile.
- **The workflow stops at that call.** `EffectUnknown` is not an `EffectFailed`, so a fallback does not run by accident. Catch it to publish something in the meantime. A saga neither continues nor compensates.
- **Settling it runs the workflow again from that call**, with the receipt or the failure. A failure also corrects the balances, dated from the time the call ended.

A lookup settles it without a person. It gets the `ctx.id` that the request was sent with.

```python
@tender.lookup(every=timedelta(seconds=30))
async def find_booking(ctx: ActionCtx, t: Tender) -> str:
    if booking := await carrier.find(reference=ctx.id):
        return booking.number
    raise EffectUnknown("not listed yet")  # ask again later
```

Raise `EffectFailed` in a lookup only if the request did not happen and never will. A request that is still under way can arrive after you looked. The engine waits `every` before each attempt.

Otherwise a person finds out and writes it down. `mw.unknown_outcomes` lists what is open.

```sql
INSERT INTO mw.settlements (operation, receipt) VALUES ('4f0c...', '"R-77"');
INSERT INTO mw.settlements (operation, refusal) VALUES ('4f0c...', 'they never got it');
```

The receipt must fit what the action returns. One that does not is logged and changes nothing. An undo has no lookup, and its receipt is the JSON value `null`.

### Send it again

Some services recognize a request that they have seen. Stripe does with an idempotency key. Tell the engine, and it finds out by itself.

```python
@app.action(key="order", idempotent=True)
async def charge(ctx: ActionCtx, bill: Bill) -> str:
    return (await stripe.charges.create(bill.cents, idempotency_key=ctx.id)).id
```

After a timeout or a lost worker the engine calls the handler again with the **same `ctx.id`**, first after a second and then less and less often, until there is a receipt or an `EffectFailed`. An undo works the same way. Pass `ctx.id` on, and set this only if the service gives **its first answer** whenever it sees that ID again. That includes a refusal. A service that refuses a repeat and then accepts the delayed original would leave you with a charge that the workflow believes was refused. Such an action needs no lookup.

A person can still settle it. A `refusal` that you write while the engine is sending the request again does not count, because that request may succeed. If the operation is still in `mw.unknown_outcomes`, look and write again.

### When code or a worker fails

One bad row does not stop the others.

- **An error in workflow code** ends that call. The same rows would raise it again, so the engine waits until one of them changes.
- **A worker that you stop** [finishes its job first](#stop-a-worker), so nothing runs twice and no outcome is unknown.
- **A lost worker** costs nothing but time. Its row runs again on another worker after a second. After three timeouts or broken replies in a row it is left alone until its input changes.
- **A crash takes the whole worker process along**, with every job that runs in it. The runtime cannot see which job caused it. A row that was in two crashes in a row makes its next attempt alone in a process. If that one dies too, the row is left alone until its input changes. No row is given up because of a neighbor.
- **An observable that raises, times out or returns a wrong value** is asked three times in about eleven seconds. Raise `Retryable` in an action for the same treatment, but only if nothing has happened yet.
- **An undo that is refused** leaves the hold where it is. The row can still finish and have a valid answer.
- **Holds stay while a row fails**, even if the row has changed and no longer needs them. Only a run that finishes says what to keep. Delete the row to release them at once.

```sql
SELECT workflow, row_key, kind, name, reason FROM mw.failures;
```

`reason` has the type and place of an error. The message may be private, so it is only in the log of the worker. The last good answer stays in `mw.decision_status` and is marked as not valid.

When you have repaired whatever it was, ask for another try. A row in `mw.retries` counts once, for the failures up to then.

```sql
INSERT INTO mw.retries SELECT workflow, row_key FROM mw.failures;
```

## Agents

**An agent is a workflow whose steps a model chooses.** Rows in a view start it, nobody is watching, and it acts. It hears when an action fails, tries something else, and picks the work up again when the situation changes.

[Dispatch](examples/agents/dispatch/app.py) finds a dock and a carrier for each load. Docks fill up and carriers say no.

```python
from mz_workflows.agents.anthropic import Claude

claude = app.model("claude", Claude("claude-opus-5-6"))


@app.allocation(key=("load", "dock"))
def reserve(slot: Slot):
    yield room.take(slot.dock, 1)
    yield placed.take(slot.load, 1)  # one dock for each load


@app.tool(maintain=[reserve])
async def hold_dock(ctx: Ctx, case: Load, dock: str) -> Slot:
    """Hold a dock for this load. It is released if the load is withdrawn."""
    return await ctx.maintain(reserve, Slot(load=case.id, dock=dock))


dispatcher = app.agent(
    "dispatcher",
    over=loads,
    prompt=lambda load: load.notes,
    model=claude,
    output=Plan,
    instructions="Hold one dock. If one is refused, try the next.",
    tools=[hold_dock],
    maintain=[reserve],
)
```

If dock A is full, the model hears that and holds B. A load that finds nothing reports so. **When A opens, its run resumes from the refusal**, and the model sees that it now has the dock. The turns before that are not asked again.

Run the agents without a key. A script plays the model, and everything else is real.

```sh
uv run python -m examples.agents.dispatch.demo
```

### Tools

A tool is a function. Its first parameters can be `ctx` and `case`, and **the model never sees either**, so it cannot choose anything taken from the case. It fills in the rest from their annotations. The docstring tells it when to call.

| Tool | What a call does | What the model is told |
| --- | --- | --- |
| `@app.tool(maintain=[...], commit=[...])` | Acts during the run, with `Ctx` | The receipt or the failure |
| `@app.tool(uses=[...])` | Reads and calls | The result |
| `@app.tool(proposes=action)` | Returns a target for the workflow to decide on | "Proposed. Not carried out." |

An acting tool is ordinary workflow code. It can check the case, take several steps, or catch a failure itself. [On call](examples/agents/oncall/app.py) drains a host only after the ledger permits it.

- **The model's mistakes go back to the model.** An unknown tool, wrong arguments, a `ToolError` or an uncaught `EffectFailed` becomes an error result. So does any other exception, by its type name. The worker logs the rest.
- **Give each alternative its own key**, as in `load/dock`. A run can ask for each key once. Repeating the same request returns the first answer, and different terms for a used key are an error to the model.
- **A hold must not rely on another hold of the same run.** Rules are tested once. If a refused hold fits later, the run resumes from it, and holds it made after that are released unless the model asks again. Put everything one step needs into one allocation. A `commit` is safe to rely on, because it stays.
- **Let the ledger allow only one of them**, as `placed` does. Do not rely on the instructions for this.
- **A run can add to what it did but not take it back.** A hold goes away when a later run no longer asks for it. A commit stays.
- **Choose between refusing and waiting for each action.** An agent can react to a refusal, and it hears which rule failed. While a request waits, the run waits too and asks the model nothing.
- **An [unknown outcome](#when-nobody-knows-whether-it-happened) does not stop the agent.** The model hears that nobody knows, and can report it. Until it is settled the run cannot commit the same action under another key, because models try that whatever the instructions say. Settling it resumes the run from that call.
- **A model can call several tools in one turn**, before it knows how the first one went. If a commit depends on a hold, ask for the hold again inside the committing tool, as [`book_carrier`](examples/agents/dispatch/app.py) does. The run gets the first answer again, and a refused hold commits nothing.

### Results

An agent publishes a `Run`. It has `output`, `stopped` and `proposed(action)`.

`stopped` says why a run has no answer. It is `limit`, `refused`, `truncated`, `schema` or `failed`, and `detail` says more. Reading `output` then raises `AgentStopped`. What the run held or committed stands, so a view over stopped runs is a work queue for people. `Limits` bounds turns, calls, proposals and the size of a request.

**A change the model cannot see never asks it again.** The question is what the model sees, the model's settings and the account.

### Run an agent from your own code

Pass `case=` instead of `over=`, and run it with `ctx.call(agent, case, prompt)` from a workflow that lists it in `uses=`. If its tools act, that workflow lists their actions too. An agent that only reads or proposes also works with `ctx.freeze`.

### Let an agent delegate to another

A tool can run an agent. Register the specialist with `case=`, list it in the tool's `uses=`, and call it. If the specialist acts, the tool and the lead list its actions too. [Rescue](examples/agents/rescue/app.py) has one specialist that reads and one that acts.

```python
@app.tool(uses=[tracer])
async def trace_parcel(ctx: Ctx, case: Order) -> Trace:
    """Ask the tracer what happened to this parcel."""
    run = await ctx.call(tracer, case, f"Parcel {case.tracking}")
    if run.stopped:
        raise ToolError(f"The tracer gave no answer: {run.stopped}")
    return run.output
```

- **The lead sees the conclusion and none of the turns.** New evidence asks the specialist again. The lead hears about it only if the conclusion changes, so give a specialist a small typed output without free text.
- **What a specialist holds belongs to the lead's row.** If a later run of the lead no longer delegates to it, its holds are released.
- **Each agent has its own `Limits`.** Specialists run one at a time.

### Decide before anything happens

Use `proposes` if code must see the whole answer before anything happens. In [Restock](examples/agents/restock/app.py) the model picks a substitute part and a top price once. The purchase then waits for the price, the stock and the budget.

```python
@app.workflow(over=shortages, uses=[buyer], commit=[purchase])
async def restock(ctx: Ctx, case: Shortage) -> str:
    run = await ctx.freeze(buyer, case, case.bulletin)
    for proposal in run.proposed(purchase)[:1]:
        if proposal.part in case.approved:
            await ctx.commit(purchase, proposal)
            return proposal.part
    return "needs a person"
```

### Models and their limits

```sh
uv add "mz-workflows[anthropic]"    # or [openai]
```

```python
from mz_workflows.agents import Turn
from mz_workflows.agents.anthropic import Claude


def turn_rules(turn: Turn):
    yield tokens.take(turn.account, turn.bound, estimate=True)
    yield running.take("claude", 1)


claude = app.model("claude", Claude("claude-opus-5-6", effort="medium", max_tokens=16_000), rules=turn_rules)
```

`rules` gets the `account`, the `agent` and `bound`, the most tokens the turn can use. `account=` on the agent says who pays. `bound` counts a token for every byte of the request, so **a pool needs room for several times the real usage** until the reply arrives and replaces it.

- **Settings are the version.** Changing the model, effort or token cap asks again.
- **Only the worker needs credentials.** It builds the provider's client with no arguments, so `Claude` reads `ANTHROPIC_API_KEY`, an `ant auth login` profile or workload identity, and `OpenAI` reads `OPENAI_API_KEY`. Pass `client=lambda: ...` for anything else, such as a second key, a proxy or Bedrock. Credentials are not part of the version and never reach the database.
- **Swapping providers changes one line.** `OpenAI` is in `mz_workflows.agents.openai`. For another provider, implement `Adapter`.
- **Test with `Scripted`** from `mz_workflows.agents.testing`. It plays fixed answers.
- A rate limit or lost connection that outlasts the client's own retries is [asked again](#when-code-or-a-worker-fails) after a second and after ten. Then the run waits in `mw.failures`.

## Run an application

Create an `App` with a unique build ID. Change it whenever code or configuration changes, and [switch to the new build](#deploy-new-code) while the runtime goes on. Register each input with a schema-qualified name, a stable non-null text key and a Pydantic model describing the projected columns. Register computes and upstream workflows before their callers, and list them in `uses=`. Give every function typed positional arguments and a return annotation.

Install in a fresh database containing the application views. Installation owns new `mw`, `mw_introspection` and `mw_internal` schemas. Run one runtime and one worker for that database in separate terminals. Replace `my_app:app` with an importable module and attribute.

```sh
uv run mz-workflows-sdk build my_app:app --out app.pb
uv run mz-workflows install app.pb
uv run mz-workflows run
uv run mz-workflows-sdk serve my_app:app
```

Start more worker processes to overlap work for different owners, or [more workers in each](#run-several-workers-in-one-process). Workers can come and go at any time, and a new one gets the oldest waiting job. Up to 256 workers of each build can be connected at once. `mz-workflows run --workers N` changes that limit. [Stop a worker](#stop-a-worker) with SIGTERM or Ctrl+C. One database serves [one session](docs/protocol.md#sessions). A second `run` refuses to start, because it would repeat completed actions. With `--journal FILE` the runtime records its input, and `mz-workflows replay FILE` [repeats the session](docs/protocol.md#one-ordered-input) without a database. All workers share [one ordering stream and one dispatch stream](docs/protocol.md#worker-concurrency). Application input views may already contain rows.

Workers never connect to Materialize. The installer, runtime and any trusted application writer need database access. The worker dials `ws://127.0.0.1:8888/connect` and must have the fingerprint of an installed or deployed artifact, which `build` prints. Doc comments are not part of the artifact, except the text an agent's model reads: tool docstrings and the output schema. Use a trusted local worker. The protocol verifies references to supplied values. It cannot prove arbitrary Python is deterministic. Row fetches resume the current stack. New snapshots can run a function again. Keep workflow bodies and computes free of I/O, ambient state and side effects. Only action and observation handlers contact providers. Bind all compute inputs explicitly.

```sql
SELECT workflow, row_key, value FROM mw.workflow_outputs;
```

Invalidation immediately retracts the current return. For reporting during repair, query `mw.decision_status(workflow, row_key, last_value, valid)`. Workflow code reads a producer with `ctx.read(producer, key)` and inherits its validity dependency. A successful null reads like an absent row. Return a value that says so if the difference matters. An authoritative driver removal withdraws the output.

Duplicate keys block the affected key. A null key blocks the projection. Supply `readiness="schema.coverage"` when empty data could indicate a backfill or outage. That view must contain exactly one row with `ready = true` before the engine can rely on presence or absence. Without this optional check the projection is assumed complete.

To reclaim superseded output mirror rows, run `uv run mz-workflows maintain --limit 128`. Run **one maintainer per installation**. It retires mirror rows and [scheduler history](docs/introspection.md#worker-capacity-and-progress) in bounded pages until none are eligible. With `enable_repeat_row` enabled, the command writes exact negative copies of retired mirror rows. Otherwise it deletes them by key and epoch. Scheduler history always uses keyed deletes. Only the local setup script changes this system flag. Keep the database for the lifetime of its commitments and seals.

### Run several workers in one process

`mz-workflows-sdk serve my_app:app --workers 8` runs eight workers in one worker process. They share its memory, its modules and one connection to the runtime. Each has its own thread and event loop, so a handler that blocks or takes long holds up only its own worker. The default is one worker, which runs in the main thread. The `serve` commands of a [Java](sdk-java/README.md#run-a-worker) and a [TypeScript](sdk-typescript/README.md#run-or-test-a-worker) application have the same option.

| Several workers in a process | Several processes |
| --- | --- |
| Save memory and suit handlers that wait for a service | Suit handlers that compute in Python, because only one thread of a process runs Python code at a time |
| Hold each other up while Python code computes. `sys.setswitchinterval(0.0005)` in your module makes that [much shorter](docs/sdk-measurements.md#one-bad-worker-in-a-process) and computing a little slower | Compute in parallel |
| A crash ends the jobs of all of them, and each action that was under way has [an unknown outcome](#when-nobody-knows-whether-it-happened) | A crash ends one job |

An async client belongs to the event loop that first used it. With several workers, make one for each:

```python
from mz_workflows import per_worker

client = per_worker(lambda: httpx.AsyncClient(timeout=30))


@app.observable(start=client)
async def rate(zone: str) -> int:
    return (await client().get(f"/rates/{zone}")).json()
```

`client()` gives the one of the current worker, and `start=` makes it before the first job. The clients of the built-in agents work this way already. Other global state is shared between the threads.

A worker that fails is replaced after a second. If workers keep failing and no job ends, the process finishes the other jobs and exits with status 1. The runtime spreads jobs over the processes, so it gives a second one to a process only when every other process with a free worker has one too.

### Stop a worker

Send SIGTERM to a `serve` process, or press Ctrl+C. Every worker in it tells the runtime that it wants no more jobs. It finishes the one it has, and that counts as always. Then the process exits with status 0. A second signal stops it at once, like a crash.

You can remove workers at any time this way, for example to scale down or to replace a container. Give the process longer to stop than its longest job. An action has 5 seconds more than its declared timeout, and an evaluation has the `--timeout` of the runtime. If the process is killed first, the row runs again, and an action that was under way can have an unknown outcome.

In your own entry file call `serve_until_stopped(app, url)` from `mz_workflows.sdk.worker` in Python, `worker.runUntilStopped()` in Java or `serveUntilStopped(app, artifact, address)` in TypeScript. If your program handles signals itself, set the event `stop` of `serve`, call `worker.stop()` or abort the signal `stop` in the options of `serve`.

### Deploy new code

Leave the runtime running. It keeps receipts and holds in memory, and new code takes over in place.

```sh
uv run mz-workflows-sdk build my_app:app --out app-2.pb
uv run mz-workflows deploy app-2.pb          # prints the fingerprint, and changes nothing yet
uv run mz-workflows-sdk serve my_app:app     # a worker with the new code, beside the old one
uv run mz-workflows activate <fingerprint>   # waits for that worker, then switches
```

Then [stop the old workers](#stop-a-worker). To go back, activate the old fingerprint while one of its workers runs. `SELECT * FROM mw.builds` lists every build, whether it is active and how many workers it has.

The switch happens for all rows at one moment. From then on only workers of the active build get jobs.

| At that moment | What happens |
| --- | --- |
| A live output | It runs again on the new code. If a step gives the same answer, the steps that use it do not run |
| A final decision, a completed commit, a frozen answer | It stands |
| A decision that the old code is still computing | It does not count, and the new code decides |
| An action or observation that is on its way | It finishes under its operation ID and is not sent again |
| A hold | It stays if the new code asks for the same target. Otherwise it is updated or undone |
| A row that has failed | It runs again, because the new code may have the fix |

**The code can change freely. What the old code left behind must keep its meaning.** `deploy` refuses a build that changes the target, receipt or key of an action, the result type of a compute or a decision, the types of an observable with the same `version=`, or a view. It names each problem, and usually another name for the action or function is the answer. Making an action idempotent also needs another name, because calls from before may not have had an ID. A new view needs a new installation.

`activate` refuses if the build has no worker. It also refuses if an open hold or an unknown outcome belongs to an action that the new build cannot undo or look up. `--force` skips both checks. The runtime then lists operations that nobody can end in `mw.failures` or `mw.unknown_outcomes`.

You can go back to any earlier build, with one exception. If a later build stopped declaring an action idempotent, `activate` refuses the earlier one even with `--force`, because it could send a call again that had no ID.

**Change the build with every change of the code.** Each worker sends a hash of the files that define its handlers. The runtime turns away a worker with the build of another one and other code. The hash misses other modules that your handlers import. To cover those pass your commit or image ID with `serve --code`.

Every live output runs again after an activation, so activate when the providers and workers can take that load. Observations keep their answers.

The [protocol](docs/protocol.md) explains the transaction boundaries and current limits. See [PLAN.md](PLAN.md) for tests and measurements.

</details>
