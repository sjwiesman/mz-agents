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
| Who chooses work | A subscription hints at a job. Python opens a new transaction and reads the work again. | [Assignment](src/mz_workflows/runtime/ddp/program/assignment.ddp) pairs a free slot with a current driver. Its output time is the snapshot pin. Queued demand has no pin yet. |
| What `read_at` means | A Materialize read timestamp pins the worker's transaction. | The Materialize timestamp of the assignment is both `ctx.read_at` and the DDIR `as-of` pin. |
| Who goes first | Dispatch follows the subscription queue. | DDIR pairs the oldest waiting owners with free slots by rank. The listener’s worker limit bounds both sorted lists. An immediate retry goes to the back. Tickets within a reply batch follow arrival order. |
| How results commit | A relay writes timestamps back to tables. SQL resolves the surviving prefix and maintenance copies checkpoints. | Only one assignment can write an owner. DDIR joins each finish to its original assignment and checks the [ordered facts](src/mz_workflows/runtime/ddp/program/validation.ddp). [Source guards](src/mz_workflows/runtime/ddp/program/resolver.ddp) reject permanent proposals that read an input changed after assignment, including in the closing cut. [Admission](src/mz_workflows/runtime/ddp/program/admission.ddp) settles competing business keys and claims. |
| How a caller follows a repair | A repair writes new parent proofs with new child IDs. | An edge holds the scoped question and the exact answer consumed. When a child returns the same answer, DDIR revalidates the edge directly. |
| How state expires | Maintenance deletes obsolete engine records in Materialize. | [Proofs and witnesses](src/mz_workflows/runtime/ddp/program/nodes.ddp) are replaced in the dataflow. The runtime trims lookup history through the oldest outstanding pin. |
| What survives suspension | A prior complete graph can keep a disconnected loop suffix available for reuse. | DDIR keeps reachable nodes and the last complete value. A detached suffix may need to run again. The SDK discovers the children of a changed range. [DDIR](src/mz_workflows/runtime/ddp/program/nodes.ddp) composes their verified boundaries. |
| What reserves an operation | A winning proposal creates an open operation in SQL. | A [worker assignment](src/mz_workflows/runtime/ddp/program/assignment.ddp) holds the resource and what the call takes from each pool. [DDIR](src/mz_workflows/runtime/ddp/program/delivery.ddp) rechecks the exact offer at a fresh source cut. Only the original slot and epoch can settle it. A skipped offer leaves no delivery log entry. |
| When a step seals | A separate dispatch checks authority and copies the step result. | The [graph](src/mz_workflows/runtime/ddp/program/graph.ddp) seals a valid step in the cut that accepts its proof. There is no additional dispatch window for cancellation. |
| How local receipts arrive | A reservation and settlement pass through the SQL prefix. | An allocation changes balances and publishes history at the closing cut. Its receipt becomes visible one millisecond later, alongside any source changes at that time. |
| How many calls can start | Multiple calls can win against the same limit in one batch. | [The ledger](src/mz_workflows/runtime/ddp/program/calls.ddp) starts every call whose rules pass, in order of arrival. A call that must wait keeps its place against later requests of every kind. A promotion occupies a slot without contacting a provider. |
| How admission is ordered | One SQL prefix orders protected inputs, settlements and limit checks. | A cut first applies source revisions, prior review outcomes and settled calls. [Decisions](src/mz_workflows/runtime/ddp/program/admission.ddp), [allocations](src/mz_workflows/runtime/ddp/program/allocations.ddp) and [calls](src/mz_workflows/runtime/ddp/program/calls.ddp) then stand in one line in the [ledger](src/mz_workflows/runtime/ddp/program/ledger.ddp). Requests go in order of arrival, and every request that fits can win in the same cut. A workflow that reads a final result sees it one cut later. |
| When a decision can retry | Missing supply installs a witness on that partition. | A decision that must wait keeps its proposal and its place in line. The engine tests it again as balances and prices change, and the worker runs again only if something it read changes. A declined hold is tested again until it fits. A declined commit stays final. |
| How a stock sample retires purchases | A sample may retire a covered prefix and stay unavailable until a later clean read. | [Sampling](src/mz_workflows/runtime/ddp/program/samples.ddp) discards the entire count if a purchase overlaps. A new count must start after every settlement it retires. The balance disappears while a purchase is in flight. |
| What numbers fit | SQL uses numeric arithmetic for aggregate balances. | DDIR uses signed 64-bit integers. Keep all intermediate products, sums and time arithmetic in range. |
| What maintenance removes | The maintainer checkpoints the prefix and retires historical engine rows. | `maintain` only removes superseded output mirror rows. DDIR retains business bindings and guarded source revisions in memory. Ordinary owner versions need no separate index. The delivery log grows separately. |
| How workers disconnect | A slot can be reused after a disconnect. | A slot lasts for one connection. Run one uninterrupted installation with a fixed pool. |
| What SQL readers see | Input and output views share one Materialize timeline. | A [bridge](src/mz_workflows/runtime/bridge.py) publishes each epoch's changed answers atomically. A SQL query can see newer inputs alongside older workflow answers. |

**Installing the typed runtime.** Upgrade workers and the listener together for [protocol v2](docs/protocol.md). The engine and transport now live in `mz_workflows.runtime`. Import `install` from `mz_workflows.runtime.deployment`. Use a fresh scratch database for the [typed projections and mirror](docs/plans/2026-12-17-ddir-runtime-boundary.md#implementation-boundary). Earlier schemas have different columns. Application values stay JSON. The same DDP program handles every deployment.

**How time advances.** The [bridge](src/mz_workflows/runtime/bridge.py) sends application changes at their Materialize timestamps. `SUBSCRIBE WITH (PROGRESS)` advances the DDIR frontier even on idle inputs. A single advance can close many milliseconds. For example, when progress jumps from 1000 to 2001, a [timer](src/mz_workflows/runtime/ddp/program/graph.ddp) due at 1500 can assign an available worker at 1500. The worker keeps that pin even if its first fetch arrives after 2000. A reply must wait for a fresh closed cut. This can add latency when subscription progress is infrequent. See [the timing rules](formal/MODEL.md#native-source-time).

**Example.** A quote waits for a worker at epoch 10. West costs $4 when a worker takes it at 12. West rises to $5 at 13. Even a fetch sent after that change reads $4 at 12. The $12 quote for three boxes can win its write but fails the live evidence check. The next invocation publishes $15. [Run this scenario](tests/ddir/test_quote.py) with `MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_quote.py`.

**Current coverage.** The DDIR path supports live roots, application views, delayed reads, duplicate and missing keys, readiness, withdrawal, timers, `compute`, `step`, incremental loops and workflow output dependencies. It also runs `observe`, TTLs, call rules, `maintain`, `commit`, promotion, undo and SDK sagas. It supports final decisions, atomic pages, review outcomes, shared pools, waiting requests and sampled stock. These [admission tests](tests/ddir/test_admission.py) cover competing tickets, a one-epoch vote, a withdrawn order and an input that changes and changes back. The examples run with scripted model replies in CI. Use a fresh installation for each run. The public projections cover these examples. Internal SQL tables and diagnostic columns from the reference engine are unavailable.

## Run the first workflow

Start a local Materialize on port 16875 or set `MZ_URL`. The following test creates a fresh database, runs the CLI in separate processes, exercises output maintenance and drops the database.

```sh
uv sync --locked
scripts/build_ddir.sh
MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_cli.py
```

For your own workflow, create the application views first. Use a new database. Replace `my_app:app` with your Python module and App. Run the last two commands in separate terminals.

```sh
uv run mz-workflows install my_app:app
uv run mz-workflows run my_app:app
uv run mz-workflows serve my_app:app
```

Query `mw.workflow_outputs` for live results and `mw.decision_status` for the last completed result and its validity. Read permanent results from `mw.final_outputs`, open reviews from `mw.pending_decisions`, current limits from `mw.pool_balances` and the reason each request waits from `mw.waiting_requests`. Run `uv run mz-workflows maintain` to reclaim superseded mirror rows.

## Read the dataflow

Start with the [shared types](src/mz_workflows/runtime/ddp/types.ddp). An `Owner` identifies a workflow and its driver key. A `NodeKey` adds the question that the owner asked. A worker receives an `AssignmentId` that pairs its slot with the epoch when it took the job. The [runtime](src/mz_workflows/runtime/engine.py) keeps the rules below installed as one program. For a wait with multiple members, a [temporary query](docs/ddir-ephemeral-queries.md) joins those positions to the same receipt index at the assignment timestamp.

1. [Check source revisions](src/mz_workflows/runtime/ddp/program/resolver.ddp) and [identify ready rows](src/mz_workflows/runtime/ddp/program/inputs.ddp).
2. [Reconcile stock](src/mz_workflows/runtime/ddp/program/samples.ddp) and [bind permanent decisions](src/mz_workflows/runtime/ddp/program/admission.ddp).
3. [Attach nodes](src/mz_workflows/runtime/ddp/program/nodes.ddp), [compare receipts](src/mz_workflows/runtime/ddp/program/receipts.ddp) and [find the first stale read](src/mz_workflows/runtime/ddp/program/graph.ddp).
4. [Find authorized operations](src/mz_workflows/runtime/ddp/program/providers.ddp), [apply local changes](src/mz_workflows/runtime/ddp/program/allocations.ddp), [decide which calls can start](src/mz_workflows/runtime/ddp/program/calls.ddp) and [say why the rest wait](src/mz_workflows/runtime/ddp/program/waiting.ddp). All of them read [one set of balances](src/mz_workflows/runtime/ddp/program/ledger.ddp).
5. [Assign free workers](src/mz_workflows/runtime/ddp/program/assignment.ddp). The [intake](src/mz_workflows/runtime/ddp/program/intake.ddp) stages facts until a fenced finish. [Dispatch](src/mz_workflows/runtime/ddp/program/dispatch.ddp) emits evaluation, service and delivery commands.

To trace a read, follow the `read` input from [the worker relay](src/mz_workflows/runtime/stream.py) through `intake.ddp`. The relay sends a tuple in `ReadInput` field order. Once [validation](src/mz_workflows/runtime/ddp/program/validation.ddp) accepts the reply, `wire_evidence` carries the read into `nodes.ddp`. The dataflow turns it into `Present`, `Missing` or `Blocked`. In `graph.ddp`, `same_absence` matches only a saved `Missing` read whose key remains unoccupied. A JSON `null` is a present value.

A [collection function](src/mz_workflows/runtime/ddp/functions/) names a calculation inside this program. For example, [`decide`](src/mz_workflows/runtime/ddp/functions/decide.ddp) works out who goes ahead when several requests share the same balances. A [small caller](tests/ddir/functions/ddp/ledger.ddp) gives it a ledger of its own, so [the test](tests/ddir/functions/test_ledger.py) can compare every cut with a serial interpreter without running a workflow.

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

The SDK supports keyed reads, reactive helpers, incremental loops, sealed steps, external observations, absolute timers and actions with two lifecycles. Use `maintain` for a state that should last while declared. Use `commit` for a permanent business obligation. Both return awaitable handles. The [runtime](docs/protocol.md#worker-concurrency) streams each invocation under a pinned assignment. DDIR decides which proofs remain valid and which effects may run.

**Research scope.** Start one uninterrupted runtime per installation and connect as many stateless workers as needed. Providers must give definitive answers. Runtime failure, replaying a subscription and upgrading a running installation are outside the model.

| Primitive | Use it to |
| --- | --- |
| `ctx.rows` | Read a keyed projection or workflow output at the current pin, including absence. |
| `ctx.compute` | Track a live, read-only helper whose result can cut off downstream recomputation. |
| `ctx.step` | Seal a validated answer under this owner and these arguments. |
| `ctx.finalize` | Publish a permanent workflow result for one business key or an atomic page. |
| `ctx.observe` | Obtain a memoized external answer, including a model turn. |
| `ctx.sleep_until` | Publish the reached declarations and wake at an absolute deadline. |
| `ctx.maintain` | Keep a resource aligned with a decision while it is declared. |
| `ctx.commit` | Admit an irreversible operation under a business key. |

`ctx.loop`, `ctx.all` and [`run_agent`](#run-a-materialized-agent) compose these operations.

## Explore the examples

The [example guide](examples/README.md) includes workflows and three OpenAI agent demos. It [compares the scenarios](examples/README.md#how-the-examples-compare) with published examples from LittleHorse, Restate, Temporal and DBOS.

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
@app.compute(reads=[receipts])
async def fully_received(ctx: Ctx, po: str, qty: int) -> bool:
    receipt = ctx.rows(receipts).get(po)
    return receipt is not None and receipt.qty >= qty


@app.workflow(over=invoices, calls=[fully_received], reads=[terms], maintain=[hold], commit=[remind])
async def review(ctx: Ctx, invoice: Invoice) -> str:
    if await ctx.compute(fully_received, invoice.po, invoice.qty):
        return "matched"
    ctx.maintain(hold, invoice.id)
    await ctx.sleep_until(invoice.remind_at)
    permission = ctx.rows(terms).get(invoice.id)
    if permission and permission.allowed:
        return await ctx.commit(remind, invoice.id)
    return "short"
```

At four units out of ten the invoice is short. Sleeping publishes the hold. Deliver one more unit and only the helper runs. At ten the decision returns `"matched"` and releases the hold. If the invoice stays short until the deadline, the workflow checks permission and awaits a reminder receipt. The demo uses scripted providers and verifies their request log across withdrawal and reappearance.

## Reuse a loop across changes

Suppose `jobs` drives one workflow per import and `pages` maps each page key to a row with a count. A transition gets the position, incoming state and explicit inputs. Register it on the function that runs it.

```python
from mz_workflows import Continue, Ctx, Stop


async def count_page(ctx: Ctx, i: int, total: int, job_id: str) -> Continue[int] | Stop[int]:
    page = ctx.rows(pages).get(f"{job_id}/{i}")
    if page is None:
        return Stop(total)
    return Continue(total + page.count)


@app.workflow(over=jobs, reads=[pages], loops=[count_page])
async def count(ctx: Ctx, job: Job) -> int:
    return await ctx.loop("pages", init=0, inputs=job.id, transition=count_page)
```

The missing page is a tracked read. When it appears, the loop resumes there. A correction to an earlier page reruns its transition. Once the state matches again, Materialize can reuse whole ranges of later pages. A driver change unrelated to `job.id` can reuse every transition.

- Give each loop a unique name within its caller. Use a named async function with typed state and inputs, without captured variables. Pass every value that affects future transitions explicitly, including pending proposals. Keep state bounded when possible. A growing transcript costs its full size at each boundary.
- Use the same state type for `init`, `Continue` and `Stop`. The first `Stop` returns its state. Nest loops by registering each transition on the same enclosing function. Depth is limited to 16 and positions to 0 through 2³⁰ − 1.
- Transitions inherit the caller's permissions. A workflow transition can read rows, observe, compute, seal a step, sleep, maintain or commit. A loop in a helper stays read-only even when the workflow uses `step`. A skipped leaf keeps its declarations. A complete decision that stops earlier releases omitted holds. Give each declaration a unique business key across the decision.
- Keep workflow code deterministic. Use only SDK operations to suspend. A fetched row resumes the current Python call at the same snapshot. A wait for an external answer ends the invocation and the affected code runs again when ready.

See the [nested receipt example](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_loop_waits.py) and [range protocol](docs/protocol.md#incremental-ranges).

## Choose which evidence stays live

Use `await ctx.compute(fn, *args)` to track a helper independently. Use `await ctx.step(fn, *args)` to keep its first validated answer for the workflow key and exact helper call. Both use the same read-only helper registered with `@app.compute`. A step survives withdrawal and reappearance. Put a business revision in its arguments for a new decision. Always read live authorization and eligibility outside a sealed step.

Register a read-only provider with `@app.observable`. The worker calls it separately from the pure workflow. A miss suspends the caller. For example, an app with a registered `invoices` view and an async `lookup_rate` provider can use the same helper for a current quote and a frozen quote.

```python
rates = app.pool("rates", limit=100, window_ms=60_000)


def one_call(po: str):
    yield rates.take("all", 1)


@app.observable(version="1", ttl_ms=60_000, rules=one_call, timeout_ms=5000)
async def rate(po: str) -> int:
    return await lookup_rate(po)


@app.compute(observes=[rate])
async def quote(ctx: Ctx, po: str) -> int:
    return await ctx.observe(rate, po)


@app.workflow(over=invoices, calls=[quote])
async def compare(ctx: Ctx, invoice: Invoice) -> tuple[int, int]:
    initial = await ctx.step(quote, invoice.po)
    current = await ctx.compute(quote, invoice.po)
    return initial, current
```

A workflow may also declare `observes=[rate]` directly. Observations share answers within the same owner, version and exact arguments. Include tenant and effective access scope in those keys. To share across owners, publish a keyed workflow output. By default answers have no expiry. A finite TTL blocks dependent admissions on expiry. Only demanded reads refresh. Equal answers restore validity without replay. A permanent provider error raised as `ObservationFailed` remains a typed error for that fingerprint.

## Publish a final decision

Use a normal return when a change should revise the decision. Use `return ctx.finalize(value)` when the first valid decision must stand. For example, an accepted quote keeps the rate that applied when the decision won, even if the rate changes or the request disappears.

```python
@app.workflow(over=requests, reads=[rates], final=True)
async def quote(ctx: Ctx, request: Request) -> int:
    rate = ctx.rows(rates)[request.region]
    return ctx.finalize(rate.cents * request.units)
```

The driver key identifies the decision within `quote`. Give a new request a new key. A list, a rejection and JSON null are all legitimate single results. The worker proposes a value synchronously. Publication happens later, when Materialize validates the driver, fetched keys and source readiness together. A withdrawal before that cutoff cancels the attempt. A changed rate causes another attempt if the request is still eligible.

A downstream workflow declares `reads=[quote]` and uses `ctx.rows(quote).get(request_id)`. This also works inside another final workflow or one that uses allocations. Missing and pending results both appear absent. A downstream workflow can permanently finalize a fallback on that absence. To require a published result, join the driver to `mw.final_outputs` in SQL before running the workflow. SQL readers use the indexed materialized view directly.

```sql
SELECT row_key, value, epoch, ticket
FROM mw.final_outputs
WHERE workflow = 'quote';
```

For a bounded group, give the driver an ordered list of typed records with distinct, nonempty text keys. Return one value per record in the same order. The runtime takes each identity from the pinned driver. A single conflict rejects the entire group.

```python
from mz_workflows import FinalPage

batch = FinalPage(items="orders", key="id", limit=32)


@app.workflow(over=pages, reads=[rules], final=batch)
async def screen(ctx: Ctx, page: Page) -> list[bool]:
    maximum = ctx.rows(rules)[page.region].maximum
    return ctx.finalize([order.qty <= maximum for order in page.orders])
```

Here `ctx.rows(screen)[order_id]` returns one boolean. A region can drive many pages. Exclude completed keys in SQL **before** applying the ordered limit. The engine waits while any member has already been published. The [two-worker example](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_finalize.py) passes its page view definition to `install(db, app, setup=setup)`. The installer runs it after creating `mw.final_outputs` and before binding workflow inputs.

Keep final workflows pure. They can use the driver, direct view reads, other final results and ordinary deterministic Python. Put timers, helpers, incremental loops, observations and actions in other workflows. A plain final decision uses nothing shared. Give the workflow [rules](#decide-against-shared-balances) when the decision and what it takes must win together.

## Declare actions

Define the provider operation once. Give each workflow the lifecycle permissions it needs. In the [workspace example](examples/workflows/workspaces/app.py), trials can be cancelled. A paying customer keeps the workspace they already have.

```python
from datetime import timedelta
from mz_workflows import ActionCtx, Ctx


@app.action(key=str)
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

The action name and the nonempty text returned by `key(target)` identify one resource across all workflows. Include tenant and business generation when they distinguish resources. The full target determines whether a receipt matches. Declare a key once per decision, including across loop iterations.

| Current state | `maintain` | `commit` |
| --- | --- | --- |
| Absent | Create a reversible hold. | Create a permanent commitment. |
| Held by this owner | Reuse the receipt or update a changed target. | Promote an exact match. A changed target waits. |
| Held by another owner | Wait. | Wait. |
| Permanent | Reuse an exact match. | Reuse an exact match. |

A permanent resource cannot be demoted, automatically released or changed. A mismatched request stays unresolved. Use the result of an awaited call when the workflow output must depend on confirmation.

- Commit-only actions need only the create handler. Maintenance requires `@action.undo` taking the latest receipt and returning `None`. Implement `@action.update` taking that receipt and the new target, returning a replacement receipt. Without it, a changed target waits and the hold stays intact. See [Studios](examples/workflows/studios/app.py).
- Every handler may take a leading `ctx: ActionCtx`. Its `id` identifies this provider operation, `owner` identifies the declaring workflow row and `key` is the resource key. Use `ctx.id` for deduplication. Raise `EffectFailed` only for a definitive refusal. An indeterminate response stops the experiment. See [settlement](docs/protocol.md#provider-requests-and-settlement).
- `promote_after` needs both permissions and a positive duration. The await returns the hold receipt immediately upon confirmation. Materialize measures elapsed time from the first successful hold settlement. Updates preserve that start. Successful cleanup resets it. At the deadline the same owner must still authorize the exact held target. Promotion copies the receipt locally and takes nothing more from any pool. If the provider itself must finalize a purchase, model that as a separate commit.
- A [saga](docs/coordination.md#reverse-compensation) can register `@action.compensate` for business-specific reversal. Regular maintenance always uses `undo`.

**Await when you need the receipt.** Only explicitly awaited requests can start before a return or future timer. A later accepted decision omitting an awaited maintain still requests cleanup. An admitted commit survives omission. Failure during a replacement preserves applied resources, including any acquired by earlier awaits.

Use `await ctx.all(a, b, a)` for independent observation and action handles. The SDK fetches each distinct answer once at the same timestamp and preserves argument order. It returns a tuple or raises the first definitive refusal in argument order after all answers arrive. A refusal leaves successful siblings in place. Use sequential awaits when a result determines whether another action may proceed. Compute helpers can only read.

Pass an absolute timezone-aware datetime to `sleep_until`. Materialize wakes the workflow at the deadline or when its evidence changes. A future timer publishes declarations without producing a return value. A previous return stays visible for reporting with `valid = false`.

## Share what can run out

A **pool** is something that can run out, such as seats, credit or tokens. A **counter** adds up events. A policy is a function that yields rules about them. It never sees a live value. The engine fills those in at the moment it decides, tests all the rules together and then makes all the changes together.

```python
halls = app.view("app.halls", "hall", Hall, live=["seats"])
seats = app.pool("seats", over=halls, limit="seats")
strikes = app.counter("strikes", window_ms=60_000)
```

| Rule | What it does |
| --- | --- |
| `seats.take("west", 3)` | Takes three units. They must fit under the limit. |
| `seats.add("west", 3)` | Puts units back, or tops the pool up. A pool with a window refuses it, because its units come back on their own. |
| `strikes.add("ann")` | Counts something. `when="failed"` counts it only if the request ends that way. |
| `require(strikes.count("ann") <= 2)` | Refuses the request if the test fails. |
| `wait_for(rates.live("EUR").ask <= 120)` | Makes the request wait until the test passes. |
| `.otherwise(strikes.add("ann"))` | Added to a `take` or a `require`. Counts something if that rule is the one that fails. |

Tests can use `pool.left(key)`, `pool.used(key)`, `counter.count(key)` and `view.live(key).field`. The limit of a pool is a number, or a field of a view listed in `live=`. The engine subtracts what workflows use, so publish the gross supply. An amount can be a live field too. While a live amount or price is negative, the request waits. `window_ms` gives units back after a while, and `reusable=True` gives them back when the request ends.

No number may exceed 10^15 in size, including limits, live fields and durations. A live field outside that range counts as missing. Units times their price stop short of 2 × 10^15, so they still exceed every limit.

| Who has rules | How to attach them | If a pool is short |
| --- | --- | --- |
| [A final decision](#decide-against-shared-balances) | `rules=` on the workflow | Refused, or waits with `wait=True` |
| [An allocation](#set-something-aside) | The allocation is the policy | Refused, or waits with `wait=True` |
| [A provider call](#limit-provider-calls) | `rules=` on the action or observable | Waits |

### Set something aside

Use an allocation to hold several resources together. In [checkout](examples/workflows/checkout/app.py), two orders can compete for the same item, the same buyer's credit, or both. The workflow awaits it like any action, and the engine carries it out itself.

```python
inventory = app.view("app.inventory", "sku", Inventory, live=["units"])
stock = app.pool("stock", over=inventory, limit="units")


@app.allocation(key=lambda cart: cart.id)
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
| A hold cannot fit | `EffectFailed`. Keep declaring the hold, and it is tried again whenever the numbers change. |
| A replacement cannot fit | The previous amounts remain held. The refusal describes the proposed replacement. |
| A commit cannot fit | A permanent refusal for this identity. A new attempt requires a new business key. |
| The allocation has `wait=True` | The await stays open until it fits. It keeps its place in line, which a refused hold does not. |
| Payment arrives | An exact target held by this owner becomes permanent without taking anything more. Confirm any resize before changing to commit. |
| A hold is withdrawn | Everything it held comes back. A committed allocation stays charged. |

If several workflows want the same key, one of them gets it. A request that cannot fit does not keep the others from trying.

A lower limit can leave a pool overdrawn. Existing holds remain valid, and a hold can still shrink or end. An allocation keeps what it takes, so it cannot use `pool.add`, `otherwise`, `estimate`, a window or a reusable pool.

Allocation workflows can use direct view reads, loops, helpers, ordinary provider actions and nonexpiring observations. They can read final workflow results. Registration rejects dependencies on revisable workflow outputs or expiring observations, including through helpers.

Use one allocation for an atomic group. Independent `ctx.all` siblings can succeed separately. If shipping depends on a reservation, await it first. In a saga an owned allocation has automatic compensation. Give each reversible stage its own immutable business key. A reused receipt confers no right to release another command's stock.

Run `uv run python -m examples.workflows.checkout.demo` to try a restock, a promotion and a credit refusal.

### Decide against shared balances

A warehouse transfer needs its entire source quantity before it credits the destination. A single final workflow takes a policy over its typed driver.

```python
def transfer(move: Transfer):
    yield stock.take(move.source, move.units)
    yield stock.add(move.destination, move.units)


@app.workflow(over=moves, final=True, rules=transfer)
async def relocate(ctx: Ctx, move: Transfer) -> str:
    return ctx.finalize("moved", otherwise="insufficient")
```

The result and all its changes land together. A shortage permanently publishes `"insufficient"` and moves nothing. A stale input causes a retry. Even a move from A to A must fit before it can return `"moved"`. Use a new driver key to try a declined request again.

### Wait instead of refusing

Set `wait=True` on the workflow, and a short pool makes the decision wait. A failed `wait_for`, or a price or limit with no value, makes any decision wait.

```python
from datetime import datetime


class Payment(BaseModel):
    pence: int
    pay_by: datetime


rates = app.view("app.rates", "pair", Rate, live=["ask"])
wallet = app.pool("wallet", over=accounts, limit="pence")


def affordable(payment: Payment):
    yield wait_for(rates.live("GBP/EUR").ask <= 120)
    yield wallet.take("treasury", payment.pence)


@app.workflow(over=payments, final=True, rules=affordable, wait=True)
async def pay(ctx: Ctx, payment: Payment) -> str:
    return ctx.finalize("paid", otherwise="late", deadline=payment.pay_by)
```

- **The worker runs once.** The engine keeps the result and tests it again as balances and prices change. If a row that the worker read changes, the worker runs again.
- **At the deadline** the workflow publishes `otherwise`. Without one it can wait forever.
- **Requests line up in order of arrival**, and decisions, allocations and calls share the line. A waiting request holds its place, so later ones cannot take the units it needs. A decision keeps its place when its worker runs again. A request too large for its pool holds nothing up. A waiting request leaves the line as soon as a later one takes the resource or the decision key it needs. A decision that is short is refused even if only a waiting request ahead of it wants the units.
- **A call that only lacks a worker keeps its place too**, so a later request may find the pool short before the call has started. If the call holds no place, because of `reserve_after_ms`, nobody is refused because of it. A request that would be is tested again until the call starts or steps aside.
- **`defer_ms`** lines a request up as if it arrived that much later. Use it to let urgent work pass. **`reserve_after_ms`** lets others pass for that long first, and `None` never holds a place.

To see what holds a request up, query `mw.waiting_requests`. It has one row per reason.

```sql
SELECT workflow, row_key, action, undo, reason, name, needs, available, place
FROM mw.waiting_requests
ORDER BY place;
```

| `reason` | What `name` is |
| --- | --- |
| `balance` | A pool that is short or a counter that is too high. `needs` is what the request would take. If `available` covers it, an earlier request holds the difference. |
| `field` | A live field of a view that fails a test, or that makes an amount or a price negative. |
| `missing` | A price or limit with no value. |
| `worker` | Empty. The call only needs a free worker. |
| `never` | Empty. The rule compares nothing but constants, such as a pool with itself, and can never pass. |

`place` is a time in milliseconds, and a lower one goes first. A refused hold has its answer, so it is not listed. `undo` marks a row about the [separate balance for undoing](#limit-provider-calls), and `available` then says what is left there. `mw.pool_balances` gives the limit, use and availability of each pool key, with `undo_used` for that separate balance, and `mw.counter_values` gives each counter.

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
from mz_workflows import Until


class Resolution(BaseModel):
    outcome: str
    reviewer: str | None
    vote_id: str | None


resolutions = app.view("app.trade_resolutions", "admission_id", Resolution)


@app.workflow(over=requests, reads=[resolutions], final=True, rules=exposure)
async def book(ctx: Ctx, trade: Trade) -> Receipt:
    review = None
    if trade.review_ms:
        review = Until(
            resolutions,
            accept="approved",
            release={"rejected": trade.receipt("rejected"), "expired": trade.receipt("expired")},
        )
    return ctx.finalize(trade.receipt("booked"), otherwise=trade.receipt("insufficient"), pending=review)
```

A shortage immediately publishes `insufficient`. Successful admission freezes the request, the proposed result and what it takes. Units it would add give nobody room until the review accepts. The driver can disappear and the decision stays pending. Use the indexed inbox to see which admission an upstream service should act on.

```sql
SELECT admission_id, row_key, request, proposed, admitted_at
FROM mw.pending_decisions
WHERE workflow = 'book';
```

The view in `Until` must be declared in `reads`, keyed by the admission ID, and expose a text field named `outcome`. Include any other fields you want to preserve with the winning row. A unique, ready row with the acceptance label publishes the proposed result. A release label publishes the associated alternative. Missing, ambiguous or unrecognized rows leave the decision pending. Only the terminal result appears in `mw.final_outputs` and `ctx.rows(book)`.

The first eligible row in Materialize time wins permanently, even if it disappears before the subscription catches up. [Trading SQL](examples/workflows/trading/inputs.sql) selects authorized votes before the deadline and emits an `expired` row at the deadline. The review service writes to its own database. A vote that reaches Materialize late cannot win on the strength of an earlier timestamp supplied by the reviewer. Without a matching row the hold can remain indefinitely.

To let the engine end the review, pass `timeout_ms` to `Until` and add a result for `"expired"` to `release`. The time counts from admission, and a vote at that same moment comes too late.

A timely approval replaces the hold with the booked position at the current price. Rejection or expiration releases it. This policy checks risk at admission. A subsequent price change can take approved exposure over its limit. The [demo](examples/workflows/trading/demo.py) shows how that blocks an additional buy while permitting a sell. Run `uv run python -m examples.workflows.trading.demo`.

For the [interactive trading desk](examples/workflows/trading/README.md), run `uv run python -m examples.workflows.trading.server` and open [127.0.0.1:8088](http://127.0.0.1:8088). It runs the same workflow with simulated quotes, a review queue and live portfolio P&L.

### When the warehouse reports remaining stock

Use a fresh quantity observable if the warehouse already deducts purchases from the number it returns. **A successful purchase must mean the debit is visible to any read started afterwards.** An order acknowledgement that only queues shipment cannot provide that guarantee. An `EffectFailed` response must mean nothing was deducted.

```python
@app.observable(ttl_ms=30_000)
async def available(sku: str) -> int:
    return await warehouse.available(sku)


inventory = app.pool("stock", over=available)


@app.action(key=lambda order: order.id)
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
plans = app.view("app.plans", "team", Plan, live=["tokens"])
tokens = app.pool("tokens", over=plans, limit="tokens", window_ms=60_000)
sessions = app.pool("sessions", limit=8, reusable=True)
failures = app.counter("failures", window_ms=10_000)


def call_rules(team: str, prompt: str):
    yield tokens.take(team, 2_000, estimate=True)
    yield sessions.take("model", 1)
    yield wait_for(failures.count("model") <= 3)
    yield failures.add("model", when="failed")
```

- All rules must pass together, and then the call takes everything at once. It holds that amount from the moment a worker starts it.
- `estimate=True` reserves an upper bound. The usage the provider reports with `Measured` replaces it, and a missing report bills the whole estimate. All estimates of one call must be equal, because a reply reports one number. Any other take stands even if the call fails.
- Calls line up in order of arrival. A waiting call keeps its place, so later calls cannot starve it. A call that could never fit holds no place. If several owners want the same thing, the first whose rules pass gets it. [`defer_ms` and `reserve_after_ms`](#wait-instead-of-refusing) work here too.
- A provider call waits until its rules pass. It cannot be refused, so `require` and `otherwise` are errors here. Use `wait_for`.
- Raising a limit starts waiting calls without running the workflow again. A missing or malformed limit makes calls wait.
- Releasing a hold must work even if the pool is used up. An undo draws on a separate balance with the same limit and window. It takes nothing from a pool that never gives anything back. It is a call like any other, so it waits while a price or limit is missing, or while the hold is worth more than the limit.

Cache hits and skipped deliveries cost nothing. Return `Measured(value, units)` with annotation `Measured[T]` to settle actual usage. A provider must stay within its reservation. The window of a completed call starts when it settles.

Set `timeout_ms=2000` on an action or observable to limit each call to two seconds. Keep it below the runtime’s work-item timeout, which defaults to 30 seconds. The runtime makes one attempt. A nondefinitive answer stops the experiment.

## Run a materialized agent

The Chicago to Memphis lane has one standby trailer. Four loads are approaching the rail cutoff. The [freight desk](examples/agents/freight/demo.py) combines terminal ETAs, load weights, delivery deadlines, carrier capacity and late penalties. A tracking update can change which loads qualify for recovery.

After [local setup](#try-it-locally), put `OPENAI_API_KEY=your_api_key_here` in the ignored `.env` file and run the dispatcher. Model calls are billable. All operational records are synthetic and the carrier adapter simulates reservations locally.

```sh
uv run --extra openai --env-file .env python -m examples.agents.freight.demo
```

Materialize ranks feasible loads by the penalty avoided after paying the trucking premium. The highest-ranked shipment requires the original seal to remain intact. The backup carrier unloads and reloads every pallet. The model flags that conflict, so the loop advances to the next load.

```python
@app.compute(loops=[screen])
async def assess(ctx: Ctx, terms: Terms) -> Clearance:
    return (await run_agent(ctx, screen, terms.model_dump_json(), bindings=terms)).output


async def select_load(ctx: Ctx, i: int, state: Selection, lane: str) -> Continue[Selection] | Stop[Selection]:
    candidate = ctx.rows(queue).get(f"{lane}/{i + 1}")
    if candidate is None:
        return Stop(state)

    # Time, weight and cost affect rank. Only changes to handling terms need a new assessment.
    terms = Terms(shipping_instructions=candidate.instructions, carrier_service=candidate.service)
    result = await ctx.compute(assess, terms)
    if result.disposition != "compatible":
        # Retain the highest-value exception without growing the loop state with the queue.
        exception = state.first_exception or ExceptionDetail(load_id=candidate.load_id, reason=result.reason)
        return Continue(Selection(first_exception=exception))
    return Stop(
        Selection(
            first_exception=state.first_exception,
            load_id=candidate.load_id,
            net_savings_cents=candidate.net_savings_cents,
        )
    )


@app.workflow(over=lanes, reads=[queue], loops=[select_load], calls=[assess], maintain=[standby])
async def recover(ctx: Ctx, row: Lane) -> Selection:
    winner = await ctx.loop("ranked", init=Selection(), inputs=row.lane, transition=select_load)
    if winner.load_id is not None:
        await ctx.maintain(standby, Reservation(lane=row.lane, load_id=winner.load_id))
    return winner
```

One lane owns one reservation. The decision also records the highest-ranked exception and the reason it was skipped. A newly delayed shipment with higher exposure can displace the current load. Once the loop selects a load, changes strictly below its rank leave that decision intact. The [agent guide](examples/README.md#run-an-agent-with-an-openai-api-token) includes the dispatch trace, a treasury approval race and a production lot investigation.

### Model calls, tools and authorization

An `Agent` is a named loop transition. Registering `loops=[screen]` includes its model observable in the enclosing function. Each request yields a tool call or a typed final result. Declare the views, helpers and actions used by tools on the enclosing function. [Quality containment](examples/agents/quality/app.py) uses an intake agent inside `ctx.compute` and a lab lookup in the routing agent. A signed result can change the investigation team without reinterpreting the original defect report.

Check access before calling a model. Bindings stay in the workflow. The [OpenAI adapter](src/mz_workflows/agents/openai.py) sends selected input, instructions, schemas and tool exchanges. It disables client retries and response storage. The application validates each returned object against its local Pydantic schema. Keep credentials out of inputs and tool results. A provider call that has already passed its last authorization check can still finish.

A tool without a handler stages a proposal. Validate the decision and proposal set before declaring actions. A tool with a handler can read data or, with the right grants, await an action. An admitted commit survives a later failure. The [agent tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_agents.py) exercise these boundaries.

`Limits` bounds turns, calls, proposals and the serialized request size. A final answer on the last turn succeeds. A tool request there fails before the tool runs. History defaults to all exchanges. Choose `history=4` for just the four most recent completed tool exchanges, or zero for none. Omitted exchanges remain dependencies of the reached prefix. Full history increases both prompt and storage costs. See the [scaling results](docs/plans/2026-12-13-scaling.md) for the measured costs and remaining SQL overhead.

`decision.units` sums the usage in the selected answers. Enforce spending across runs and specialists with a shared pool in the `rules=` of the model observables. For token accounting, take an upper bound with `estimate=True` and return `Measured(reply, reply.units)` from a provider annotated `Measured[Reply]`. A cache hit adds no provider charge. A per-run turn limit alone cannot bound repeated decisions.

## Run an application

Create an `App` with a unique build ID. Change it whenever code or configuration changes. Register each input with a schema-qualified name, a stable non-null text key and a Pydantic model describing the projected columns. Register helpers and upstream workflows before their callers. Declare `reads` and `calls` explicitly. Give every function typed positional arguments and a return annotation.

Install in a fresh database containing the application views. Installation owns a new `mw` schema. Run one runtime and one worker for that database in separate terminals. Replace `my_app:app` with an importable module and attribute.

```sh
uv run python -m mz_workflows.cli install my_app:app
uv run python -m mz_workflows.cli run my_app:app
uv run python -m mz_workflows.cli serve my_app:app
```

Use `run my_app:app --workers 4` and start four `serve` processes to overlap work for different owners. The default limit is one. All workers share [one ordering stream and one dispatch stream](docs/protocol.md#worker-concurrency). Application input views may already contain rows.

Workers never connect to Materialize. The installer, runtime and any trusted application writer need database access. The worker dials `ws://127.0.0.1:8888/connect` and must match the installed manifest. Use a trusted local worker. The protocol verifies references to supplied values. It cannot prove arbitrary Python is deterministic. Row fetches resume the current stack. New snapshots can run a function again. Keep workflow bodies and helpers free of I/O, ambient state and side effects. Only action and observation handlers contact providers. Bind all helper inputs explicitly.

```sql
SELECT workflow, row_key, value FROM mw.workflow_outputs;
```

Invalidation immediately retracts the current return. For reporting during repair, query `mw.decision_status(workflow, row_key, last_value, valid)`. Workflow code reads a producer with `ctx.rows(producer).get(key)` and inherits its validity dependency. A successful null is a present row. Use indexing or supply a distinct default to distinguish absence. An authoritative driver removal withdraws the output.

Duplicate keys block the affected key. A null key blocks the projection. Supply `readiness="schema.coverage"` when empty data could indicate a backfill or outage. That view must contain exactly one row with `ready = true` before the engine can rely on presence or absence. Without this optional check the projection is assumed complete.

To reclaim unreachable history, run `uv run mz-workflows maintain --limit 128`. Run **one maintainer per installation**. It checkpoints the retained graph and drains obsolete rows in batches of whole tickets, progress markers and old images. With `enable_repeat_row` enabled, the command writes exact negative copies of the retired rows. Otherwise it deletes by ID. Only the local setup script changes this system flag. Keep the database for the lifetime of its commitments and seals.

The [protocol](docs/protocol.md) explains the transaction boundaries and current limits. See [PLAN.md](PLAN.md) for tests and measurements.

</details>
