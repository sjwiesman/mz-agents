# Materialized workflows

> **DDIR research branch.** Keep `ddir-runtime` separate from [`main`](https://github.com/sjwiesman/mz-agents/tree/main). Never merge this branch into `main`. DDIR is the only engine here. Materialize supplies indexed inputs and serves the public output views.

Build the [vendored DDIR server](vendor/README.md) with Rust and Cargo. Run `scripts/build_ddir.sh --release` for an optimized build or `scripts/build_ddir.sh` for a debug build, then paste the printed export into your shell. The server builds from this checkout.

## Where DDIR differs from SQL

Compare against the [SQL reference at a63416b](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30). See the [implementation plan](docs/plans/2026-12-15-ddir-runtime.md) and [side-by-side measurements](docs/ddir-evaluation.md). Keep this list current whenever a runtime change affects the comparison.

| Decision | SQL runtime | DDIR runtime |
| --- | --- | --- |
| Who chooses work | A subscription hints at a job. Python opens a new transaction and reads the work again. | [Assignment](src/mz_workflows/ddir/assignment.ddp) pairs a free slot with a current driver. Its output time is the snapshot pin. Queued demand has no pin yet. |
| What `read_at` means | A Materialize read timestamp pins the worker's transaction. | `ctx.read_at` still counts source milliseconds for deadlines. The runtime privately pins DDIR epoch E. Every dynamic lookup uses `as-of E`. Several epochs can share one source time. |
| Who goes first | Dispatch follows the subscription queue. | Free slots go to the oldest waiting owners. An owner that immediately needs another attempt goes to the back. Tickets within a reply batch follow arrival order. |
| How results commit | A relay writes timestamps back to tables. SQL resolves the surviving prefix and maintenance copies checkpoints. | The [resolver](src/mz_workflows/ddir/resolver.ddp) checks one closed batch against the prior heads. Successful writes feed the next epoch. A worker reply always enters a later epoch. |
| How a caller follows a repair | A repair writes new parent proofs with new child IDs. | An edge holds the scoped question and the exact answer consumed. When a child returns the same answer, DDIR revalidates the edge directly. |
| How state expires | Maintenance deletes obsolete engine records in Materialize. | [Proofs and witnesses](src/mz_workflows/ddir/nodes.ddp) are replaced in the dataflow. The runtime trims lookup history through the oldest outstanding pin. |
| What survives suspension | A prior complete graph can keep a disconnected loop suffix available for reuse. | DDIR keeps reachable nodes and the last complete value. A detached suffix may need to run again. The SDK still composes changed ranges. |
| What reserves an operation | A winning proposal creates an open operation in SQL. | A [worker assignment](src/mz_workflows/ddir/assignment.ddp) holds the resource and its claims. Delivery checks the offer at a fresh source cut. Only the original slot and epoch can settle it. A skipped offer leaves no delivery log entry. |
| When a step seals | A separate dispatch checks authority and copies the step result. | The [graph](src/mz_workflows/ddir/graph.ddp) seals a valid step in the cut that accepts its proof. There is no additional dispatch window for cancellation. |
| How local receipts arrive | A reservation and settlement pass through the SQL prefix. | An allocation changes balances and publishes history at the closing cut. Its receipt feeds the next epoch before more source changes enter. |
| How many calls can start | Separate limits cover business value and provider attempts. | [Claims](src/mz_workflows/ddir/fit.ddp) share a balance across final decisions, local actions and providers. Several calls to one pool can start in a cut. Only assigned calls reserve units. |
| How admission is ordered | One SQL prefix orders protected inputs, settlements and capacity tickets. | DDIR applies settlements, expirations and review outcomes first. [Final tickets](src/mz_workflows/ddir/finals.ddp) bind after checking live evidence and before ordinary downstream reads. [Local claims](src/mz_workflows/ddir/operations.ddp) and then [provider calls](src/mz_workflows/ddir/dispatch.ddp) compete in stable key order. |
| What authorizes a review | A pending decision keeps the submitted terms. | A [decision](#publish-a-final-decision) can also require a current workflow result. [DDIR](src/mz_workflows/ddir/authority.ddp) checks the producer graph before binding and again before converting a hold. |
| Who sets the review deadline | A source view emits an expiry row. | [Review](#ask-for-approval) declares an absolute instant or a duration in Python. DDIR uses source time to expire holds before processing votes. |
| When a decision can retry | Missing supply installs a witness on that partition. | An unpriced final request parks until a guarded source changes. An unrelated edit can cause an extra evaluation. A declined hold watches its quoted partitions. A declined commit stays final. |
| How a stock sample retires purchases | A sample may retire a covered prefix and stay unavailable until a later clean read. | [Sampling](src/mz_workflows/ddir/samples.ddp) discards the entire count if a purchase overlaps. A new count must start after every settlement it retires. The balance disappears while a purchase is in flight. |
| What numbers fit | SQL uses numeric arithmetic for aggregate balances. | DDIR uses signed 64-bit integers. Keep all intermediate products, sums and time arithmetic in range. |
| What maintenance removes | The maintainer checkpoints the prefix and retires historical engine rows. | `maintain` only removes superseded output mirror rows. DDIR retains business bindings and version heads in memory. The delivery log grows separately. |
| How workers disconnect | A slot can be reused after a disconnect. | A slot lasts for one connection. Run one uninterrupted installation with a fixed pool. |
| What SQL readers see | Input and output views share one Materialize timeline. | A [bridge](src/mz_workflows/ddir/bridge.py) publishes each epoch's changed answers atomically. A SQL query can see newer inputs alongside older workflow answers. |

**Example.** A quote waits for a worker at epoch 10. West costs $4 when a worker takes it at 12. West rises to $5 at 13. Even a fetch sent after that change reads $4 at 12. The $12 quote for three boxes can win its write but fails the live evidence check. The next invocation publishes $15. [Run this scenario](tests/ddir/test_quote.py) with `MZ_REQUIRED=1 uv run pytest -q tests/ddir/test_quote.py`.

**Current coverage.** The DDIR path supports live roots, application views, delayed reads, duplicate and missing keys, readiness, withdrawal, timers, `compute`, `step`, incremental loops and workflow output dependencies. It also runs `observe`, TTLs, rolling limits, `maintain`, `commit`, promotion, undo and SDK sagas. It supports final decisions, atomic pages, review outcomes, capacity and sampled stock. These [admission tests](tests/ddir/test_admission.py) cover competing tickets, a one-epoch vote, a withdrawn order and an input that changes and changes back. The examples run with scripted model replies in CI. Use a fresh installation for each run. The public projections cover these examples. Internal SQL tables and diagnostic columns from the reference engine are unavailable.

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

Query `mw.workflow_outputs` for live results and `mw.decision_status` for the last completed result and its validity. Read permanent results from `mw.final_outputs`, open reviews from `mw.pending_decisions` and current limits from `mw.capacity_usage`. Run `uv run mz-workflows maintain` to reclaim superseded mirror rows.

## Read the dataflow

Start with the [shared types](src/mz_workflows/ddir/types.ddp). An `Owner` identifies a workflow and its driver key. A `NodeKey` adds the question that the owner asked. A worker receives an `AssignmentId` that pairs its slot with the epoch when it took the job. The [runtime](src/mz_workflows/ddir/engine.py) loads the rules below as one program.

1. [Resolve tickets](src/mz_workflows/ddir/resolver.ddp) and [identify ready rows](src/mz_workflows/ddir/inputs.ddp).
2. [Attach nodes](src/mz_workflows/ddir/nodes.ddp), [compare receipts](src/mz_workflows/ddir/receipts.ddp) and [check the live evidence](src/mz_workflows/ddir/authority.ddp) behind submitted terms.
3. [Reconcile stock](src/mz_workflows/ddir/samples.ddp) and [bind decisions](src/mz_workflows/ddir/finals.ddp). Feed newly published results into the [graph](src/mz_workflows/ddir/graph.ddp) so readers of missing keys wake in the same epoch.
4. [Find authorized operations](src/mz_workflows/ddir/providers.ddp), [apply local changes](src/mz_workflows/ddir/operations.ddp) and [check rolling limits](src/mz_workflows/ddir/dispatch.ddp).
5. [Assign free workers](src/mz_workflows/ddir/assignment.ddp). The next closed epoch incorporates their replies.

To trace a read, follow the named `evidence` input from `Completion.changes` into `nodes.ddp`. The bridge sends a tuple in `ReadInput` field order. The dataflow turns it into `Present`, `Missing` or `Blocked`. In `graph.ddp`, `same_absence` matches only a saved `Missing` read whose key remains unoccupied. A JSON `null` is a present value.

When changing these types, preserve field order at the Python boundary and check variant order wherever `min` chooses a winner. To check the [Python field order and planner round trips](tests/ddir/test_program.py), build the planner alongside the debug server and run the tests.

```sh
cargo build --locked --manifest-path vendor/differential-dataflow/Cargo.toml -p interactive --bin ddir-plan
uv run pytest -q tests/ddir/test_program.py
```

## SQL reference guide

The [SQL guide and examples](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30#readme) cover the full SDK. The [interactive guide](docs/workflows.html) explains that engine. The application examples here serve as parity scenarios while each capability moves to DDIR.

<details>
<summary>Full SDK reference for the SQL checkout</summary>

A row in a Materialize view drives an async Python function. Its return is published in an indexed materialized view. Other workflows can read that output, and SQL tracks when the evidence behind it changes.

The SDK supports keyed reads, reactive helpers, incremental loops, sealed steps, external observations, absolute timers and actions with two lifecycles. Use `maintain` for a state that should last while declared. Use `commit` for a permanent business obligation. Both return awaitable handles. The [engine](docs/protocol.md#worker-concurrency) appends proposals blindly. Materialize decides which survive, which proofs remain valid and which effects may run.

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

The [example guide](examples/README.md) includes workflows and four OpenAI agent demos. It [compares the scenarios](examples/README.md#how-the-examples-compare) with published examples from LittleHorse, Restate, Temporal and DBOS.

| Question | Start here |
| --- | --- |
| What if a depot closes while a dispatcher approves a booking? | [Dispatch desk](examples/agents/dispatch/README.md) · [Interactive replay](examples/agents/dispatch/replay.html) |
| Can I hold exposure while a trade awaits approval? | [Trade booking](examples/workflows/trading/app.py) · [Interactive desk](examples/workflows/trading/README.md) |
| Can I reserve inventory and credit atomically? | [Checkout](examples/workflows/checkout/app.py) |
| Can I correct one sample without replaying the batch? | [Inspection](examples/workflows/inspection/app.py) |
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
| Choose the first claim | [Claim](examples/workflows/claims/demo.py) one seat per generation with a capacity of one and a permanent result per request. |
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
from datetime import timedelta

rates = app.resource("rates", limit=100, window=timedelta(minutes=1))


@app.observable(version="1", ttl_ms=60_000, admission=lambda po: rates.consume(), timeout_ms=5000)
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

A workflow answers “What should we do now?” Its output can change. A decision answers “Which outcome stands for this request?” Use a synchronous `@app.decision` and return `ctx.finalize(value)` to bind the first valid answer. For example, an accepted quote keeps the rate that applied when the decision won, even if the rate changes or the request disappears.

```python
from mz_workflows import DecisionCtx


@app.decision(over=requests, reads=[rates])
def quote(ctx: DecisionCtx, request: Request) -> int:
    rate = ctx.rows(rates)[request.region]
    return ctx.finalize(rate.cents * request.units)
```

The driver key identifies the decision within `quote`. Give a new request a new key. A list, a rejection and JSON null are all legitimate single results. The worker proposes a value synchronously. Publication happens later, when DDIR validates the driver, fetched keys and source readiness together. A withdrawal before that cutoff cancels the attempt. A changed rate causes another attempt if the request is still eligible.

A downstream workflow declares `reads=[quote]` and uses `ctx.rows(quote).get(request_id)`. This also works inside another decision or a workflow that allocates capacity. Missing and pending results both appear absent. A downstream decision can permanently bind a fallback on that absence. To run once a result exists, drive a workflow from `quote.results`. SQL readers use the indexed materialized view directly.

```sql
SELECT row_key, value, epoch, ticket
FROM mw.final_outputs
WHERE workflow = 'quote';
```

For a bounded group, give the driver an ordered list of typed records with distinct, nonempty text keys. Return one value per record in the same order. The runtime takes each identity from the pinned driver. A single conflict rejects the entire group.

```python
from mz_workflows import FinalPage

batch = FinalPage(items="orders", key="id", limit=32)


@app.decision(over=pages, reads=[rules], page=batch)
def screen(ctx: DecisionCtx, page: Page) -> list[bool]:
    maximum = ctx.rows(rules)[page.region].maximum
    return ctx.finalize([order.qty <= maximum for order in page.orders])
```

Here `ctx.rows(screen)[order_id]` returns one boolean. A region can drive many pages. Exclude completed keys in SQL **before** applying the ordered limit. The engine waits while any member has already been published. The [two-worker example](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_finalize.py) passes its page view definition to `install(db, app, setup=setup)`. The installer runs it after creating `mw.final_outputs` and before binding workflow inputs.

Keep decisions pure. They can use the driver, direct view reads, other final results and ordinary deterministic Python. Put timers, helpers, incremental loops, observations and actions in other workflows. A plain final decision consumes no capacity. Attach a [capacity policy](#bind-capacity-to-a-final-result) when the decision and its charges must win together.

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
- `promote_after` needs both permissions and a positive duration. The await returns the hold receipt immediately upon confirmation. Materialize measures elapsed time from the first successful hold settlement. Updates preserve that start. Successful cleanup resets it. At the deadline the same owner must still authorize the exact held target. Promotion copies the receipt locally and spends no additional quota. If the provider itself must finalize a purchase, model that as a separate commit.
- A [saga](docs/coordination.md#reverse-compensation) can register `@action.compensate` for business-specific reversal. Regular maintenance always uses `undo`.

**Await when you need the receipt.** Only explicitly awaited requests can start before a return or future timer. A later accepted decision omitting an awaited maintain still requests cleanup. An admitted commit survives omission. Failure during a replacement preserves applied resources, including any acquired by earlier awaits.

Use `await ctx.all(a, b, a)` for independent observation and action handles. The SDK fetches each distinct answer once at the same timestamp and preserves argument order. It returns a tuple or raises the first definitive refusal in argument order after all answers arrive. A refusal leaves successful siblings in place. Use sequential awaits when a result determines whether another action may proceed. Compute helpers can only read.

Pass an absolute timezone-aware datetime to `sleep_until`. Materialize wakes the workflow at the deadline or when its evidence changes. A future timer publishes declarations without producing a return value. A previous return stays visible for reporting with `valid = false`.

## Allocate shared capacity

Use an allocation to take several resources together. In [checkout](examples/workflows/checkout/app.py), two orders can compete for the same item, the same buyer's credit, or both. The workflow awaits an ordinary action. DDIR executes it locally.

```python
inventory = app.view("app.inventory", "sku", Inventory)
stock = app.resource(over=inventory, limit="units")


@app.claim(key=lambda cart: cart.id)
def reserve(cart: Cart):
    for sku, units in cart.lines.items():
        yield stock.consume(units, key=sku)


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

The capacity view supplies a nonnegative integer limit per text key. Supply excludes deductions made by this allocation system. For example, publish total receipts from a warehouse. The engine subtracts the units held and committed by workflows. A missing, invalid or ambiguous limit blocks increases until authoritative data arrives. A known zero can return a refusal.

The allocation key identifies a cart. Each consumption key identifies a partition such as a SKU. The deterministic policy takes one typed target and yields one or more positive integer demands. Repeated keys add together. The runtime evaluates the policy from the target. DDIR applies every adjustment atomically. A successful await returns that typed target as its receipt.

| What happened | What the workflow sees |
| --- | --- |
| A hold cannot fit | `EffectFailed`. Keep declaring the hold to retry automatically when capacity returns. |
| A replacement cannot fit | The previous quantities remain held. The refusal describes the proposed replacement. |
| A commit cannot fit | A permanent refusal for this identity. A new attempt requires a new business key. |
| Payment arrives | An exact target held by this owner promotes without consuming again. Confirm any resize before changing to commit. |
| A hold is withdrawn | DDIR releases the last confirmed quantities. A committed allocation stays charged. |

A lower supply can leave availability negative. Existing holdings remain valid. Reductions and releases can still proceed. To inspect balances, query the indexed view `mw.capacity_usage` by `source`, `field` and `partition_key`. It returns `supply`, `used` and `available` at the published prefix.

Allocation workflows can use direct view reads, loops, helpers, ordinary provider actions and nonexpiring observations. They can read final workflow results. Registration rejects dependencies on revisable workflow outputs or expiring observations, including through helpers. The [ordering protocol](docs/protocol.md#allocation-actions) needs complete input coverage. Competing local requests resolve in stable operation key order within each cut. There is no FIFO or starvation guarantee.

Use one allocation for an atomic group. Independent `ctx.all` siblings can succeed separately. If shipping depends on a reservation, await it first. In a saga an owned allocation against a gross limit has automatic compensation. Give each reversible stage its own immutable business key. A reused receipt confers no right to release another command's stock.

Run `uv run python -m examples.workflows.checkout.demo` to try a restock, a promotion and a credit refusal.

### Bind capacity to a final result

A warehouse transfer needs its entire source quantity available before it credits the destination. A single decision already has a business key, so its policy is a synchronous function of the typed driver. The runtime computes the required amounts from the pinned request.

```python
def transfer(move: Transfer):
    yield stock.consume(move.units, key=move.source)
    yield stock.credit(move.units, key=move.destination)


@app.decision(over=moves, admission=transfer)
def relocate(ctx: DecisionCtx, move: Transfer) -> str:
    return ctx.finalize("moved", otherwise="insufficient")
```

DDIR binds the result and all charges together. A known shortage permanently binds `"insufficient"` and changes no balance. A missing source or destination limit suspends the decision. A stale input causes a retry. Even a move from A to A must fit before it can return `"moved"`. Each capacity can credit at most as many units as it consumes across its partitions. Use a new driver key to try a declined request again.

### Value each unit at its current price

Every allocation counts units. Each unit costs **1** by default. To value those units at a changing rate, specify the price column once on the capacity.

```python
stock = app.resource(over=inventory, limit="units")
room = app.resource(over=limits, limit="ceiling", price="price")
```

Inside an allocation policy, `yield stock.consume(5, key="sku-42")` requests five items. In the trading policy, `yield room.consume(5, key="ABC/buy")` requests five shares at their current price. Each capacity has one valuation rule for all its allocations.

With a ceiling of 1,000 cents and a price of 150 cents, six shares fit. Buying five leaves 250 cents available. If the price rises to 180 cents, Materialize revalues those shares and leaves 100 cents available. The workflow does not need to run again.

Both maintained and committed allocations follow the current price, as do booked final decisions. A pending review holds its original value until answered. A configured price must be a positive integer. When the price is unavailable, new consumption waits, while a release can still proceed. Quantity observables always use a unit price of 1.

### Ask for approval

The [trading desk](examples/workflows/trading/app.py) holds exposure while a large order waits for review. The approval comes from an upstream service. It writes to its own database, and Materialize exposes the authorized replies as a keyed view.

```python
from datetime import timedelta
from mz_workflows import DecisionCtx, Review


class Approval(BaseModel):
    approved: bool
    reviewer: str
    vote_id: str


approvals = app.view("app.trade_approvals", key="review_id", model=Approval)


@app.decision(over=requests, reads=[approvals], admission=exposure)
def book(ctx: DecisionCtx, trade: Trade) -> Receipt:
    review = None
    if abs(trade.quantity) * trade.price > trade.threshold:
        review = Review(
            from_view=approvals,
            on_rejected=trade.receipt("rejected"),
            expires_after=timedelta(milliseconds=trade.review_ms),
            on_expired=trade.receipt("expired"),
        )
    return ctx.finalize(
        trade.receipt("booked"),
        otherwise=trade.receipt("insufficient"),
        review=review,
    )
```

A shortage publishes `insufficient` immediately. When an order fits and needs review, DDIR reserves the full debit, freezes the terms and generates a unique `review_id`. The hold grants no credit. Removing the submitted order leaves its review open. Review also works without resource claims. In that case omit `admission` and `otherwise`.

A reviewer can find the exact proposal in the indexed inbox. Both times are Unix milliseconds.

```sql
SELECT review_id, row_key, request, proposed, admitted_at, expires_at_ms
FROM mw.pending_decisions
WHERE workflow = 'book';
```

The review service uses that ID as the key of its response. The [approval view](examples/workflows/trading/inputs.sql) filters unauthorized votes and breaks ties. Declare it in `reads` and point `from_view` at it. A single ready row with `approved = true` selects the proposed result. A false value selects `on_rejected` and frees the hold. Missing, ambiguous or nonboolean responses cannot decide the review. DDIR records the winning response, including any reviewer details, in `mw.final_bindings.resolution`.

Choose one deadline or omit both to wait indefinitely.

| Python option | When a review expires |
| --- | --- |
| `expires_after=timedelta(minutes=5)` | Five minutes after DDIR reserves the order. |
| `expires_at=trade.valid_until` | At the given timezone-aware datetime, even if the worker returns late. |

Supply `on_expired` exactly when there is a deadline. DDIR closes the review as source time reaches that instant. Expiry wins a tie with approval and frees all held resources. No application SQL timer or worker poll is needed. Once final, the result appears in `mw.final_outputs` and `ctx.rows(book)`. Later votes have no effect.

A timely approval replaces the hold with the booked position at the current price. Rejection or expiration releases it. This policy checks risk at admission. A subsequent price change can take approved exposure over its limit. The [demo](examples/workflows/trading/demo.py) shows how that blocks an additional buy while permitting a sell. Run `uv run python -m examples.workflows.trading.demo`.

For the [interactive trading desk](examples/workflows/trading/README.md), run `uv run python -m examples.workflows.trading.server` and open [127.0.0.1:8088](http://127.0.0.1:8088). It runs the same workflow with simulated quotes, a review queue and live portfolio P&L.

### Require a current recommendation

A carrier offers a van for $100. The dispatcher submits those exact terms for review. If the depot closes as the dispatcher approves the booking, the van must stay put. In the [dispatch example](examples/agents/dispatch/app.py), the workflow `eligible` reads the gate and an agent's assessment of the carrier. A separate upstream row submits one attempt with a load ID and its terms.

```python
from mz_workflows import Current, DecisionCtx, Pending, Result, Review


@app.decision(
    over=requests,
    reads=[votes],
    admission=cost,
    requires=Current(eligible, key="load", value="terms"),
)
def book(ctx: DecisionCtx, req: RequestTrip) -> Receipt:
    def result(status):
        return Receipt(status=status, terms=req.terms)

    return ctx.finalize(
        result("booked"),
        otherwise=result("over_limit"),
        review=Review(
            from_view=votes,
            on_rejected=result("rejected"),
            on_superseded=result("superseded"),
        ),
    )


@app.workflow(over=book.pending)
async def inbox(ctx: Ctx, review: Pending[RequestTrip]) -> str:
    return review.request.load


@app.workflow(over=book.results, commit=[courier])
async def dispatch(ctx: Ctx, result: Result[Receipt]) -> str:
    if result.value.status != "booked":
        return result.value.status
    return await ctx.commit(courier, result.value.terms)
```

1. DDIR looks up `eligible[req.load]`. The entire typed result must equal `req.terms` before the request can bind. An unmatched request waits without taking any units. The cost policy claims both the load's one booking right and the depot's rolling allowance.
2. A winning review remembers the original lookup key and value. Editing the request cannot redirect a vote. A change anywhere in the producer's live reads pauses approval immediately, even while Python is still computing the new answer. The hold stays in place.
3. An equal answer restores authority. An approval must still be present when the proof is valid. A different answer, including a completed `None`, or a confirmed withdrawal of the producer's driver frees the hold and publishes `on_superseded`. Supply that result for every review guarded by `Current`. Only the runtime can select it. An explicit rejection or expiry can release during a pause.
4. A final answer stands through later changes. Dispatch uses the booked terms. A subsequent problem needs its own business response.

`Current` accepts a read-only live workflow, including helpers, loops and observations. Its dependency graph cannot declare actions or read decisions. A guard checks the evidence the workflow used. Business rules such as which load is eligible belong in that workflow. A model recommendation alone cannot establish a rule it never checked.

The SDK installs indexed projections for the consumers you register. `book.pending` is keyed by `review_id`. `book.results` is keyed by the original decision key. Both arrive through Materialize and can lag the internal decision. A short review can end before the inbox runs. Use `ctx.rows(book)` for a direct lookup of a terminal answer in the DDIR snapshot. Use `Current` for authorization at settlement.

### When the warehouse reports remaining stock

Use a fresh quantity observable if the warehouse already deducts purchases from the number it returns. **A successful purchase must mean the debit is visible to any read started afterwards.** An order acknowledgement that only queues shipment cannot provide that guarantee. An `EffectFailed` response must mean nothing was deducted.

```python
@app.observable(ttl_ms=30_000)
async def available(sku: str) -> int:
    return await warehouse.available(sku)


inventory = app.resource(over=available)


@app.action(key=lambda order: order.id)
async def purchase(order: Order) -> str:
    return await warehouse.purchase(order)


@app.claim(applied_by=purchase)
def stock(order: Order):
    yield inventory.consume(order.units, key=order.sku)


@app.workflow(over=orders, commit=[stock, purchase])
async def fulfill(ctx: Ctx, order: Order) -> str:
    await ctx.commit(stock, order)
    return await ctx.commit(purchase, order)
```

`applied_by` gives the allocation the purchase's key and target type. It never calls the provider on its own. Await the allocation before the purchase. Keep the command available through both awaits. Withdrawing it between commitments can strand a charge because there is no definitive purchase outcome. Use a stable, unique business key. Use `maintain(stock, order)` for a reversible hold before committing the identical target.

For ten items and a purchase of two, the resolver first records ten reported, two outstanding and eight available. A fresh read after the purchase reports eight and clears the two outstanding units in one ticket. Availability stays at eight. The permanent receipts survive. If another purchase crosses the read, the affected limit is unavailable until a clean sample arrives. A busy partition can wait through several reads. Other partitions continue.

The observable takes one text key and returns a nonnegative integer. Its TTL schedules refresh for active demand, including backorders. A settled purchase triggers reconciliation even if the driver disappears. An invalid or unavailable response leaves the charge in place and the affected key waits for another read. Quantity observables require a TTL and cannot themselves require admission. One paired allocation may cover several sampled keys. Keep gross view limits and local saga inverses out of that allocation. The warehouse must enforce its own stock limits if other channels can sell between reads.

Run `uv run python -m examples.workflows.warehouse.demo` to buy two items, then the remaining eight. The [example](examples/workflows/warehouse/app.py) uses an in-process warehouse for the demo. The [stock study](docs/plans/2026-12-15-stock-only.md) explains why a passive feed of numbers is insufficient.

## Share a resource across workflows

The [satellite imagery example](examples/workflows/imagery/app.py) has two GPUs. A live wildfire alert keeps one ready for a response team. Routine imagery jobs can still use the other. The two workflows refer to the same `devices` resource.

```sh
uv run python -m examples.workflows.imagery.demo
```

| Event | Free GPUs | Project seconds left | Why |
| --- | ---: | ---: | --- |
| Alert arrives | 1 | 600 | A local action holds one device while the alert is present. |
| Two jobs arrive | 1 | 550 | Shore finishes using 50 seconds. Delta needs two GPUs and waits without spending. |
| Alert clears and Delta starts | 0 | 150 | Delta reserves two devices and at most 400 seconds together. |
| Delta finishes | 2 | 350 | The worker reports 200 seconds. The remaining 200 return immediately. |
| A label changes | 2 | 350 | Only the catalog entry changes. The render arguments still match. |

The demo uses a simulated renderer. The engine does not preempt a running call. An alert that arrives while both GPUs are busy has to wait. A job that needs more than the entire pool can wait forever. Validate the maximum job size at intake.

The same pattern has other uses.

* **Specialist agents** can share a model's concurrency slots while reserving tokens against different customers. A task with no remaining tokens leaves a slot free for a different customer. A token ceiling must cover the prompt as well as the reply.
* **Freight dispatch** can reserve dock doors for a live recall and lend the remainder to routine loading. Hold a door until a departure row arrives with `ctx.maintain` if sending the truck request finishes before loading does.
* **Manual and automatic review** can share a daily allowance. A final manual decision consumes a fixed amount, while an automated inspection reserves a maximum and reports actual usage. A rolling 24-hour window ages each charge separately. Use a date in the resource key for a calendar day.

## Bound provider work

An admission policy receives the same arguments as an observation or the target of an action. Return one claim or yield several. The runtime evaluates this policy from verified arguments. The worker cannot choose a larger allowance.

```python
from datetime import timedelta
from mz_workflows import Measured

requests = app.resource("requests", limit=60, window=timedelta(minutes=1))
slots = app.resource("workers", limit=4)
pages = app.resource("pages", limit=500, window=timedelta(hours=1))


def cost(document: Document):
    yield requests.consume()
    yield slots.hold()
    yield pages.reserve(document.page_count, key=document.tenant)


@app.observable(admission=cost)
async def extract(document: Document) -> Measured[str]:
    result = await scanner.read(document)
    return Measured(result.text, result.pages_read)
```

If a tenant has 12 pages left and asks for 15, the call waits and takes no slot. A call for 10 can start. Reading six leaves six available. A cache hit or skipped dispatch spends nothing. The [integration test](tests/ddir/test_claims.py) shows a decision competing with a call in flight.

| Claim | What happens after dispatch |
| --- | --- |
| `consume(n)` | An attempted call charges all n, including a definitive refusal. |
| `hold(n)` | The worker holds n until it returns. |
| `reserve(n)` | The worker holds n and settles to measured usage. Missing usage costs n. Exceeding n is a protocol error. |

Use one claim per resource and key on a call, with at most one measured claim. The default is one unit on key `"all"`. A static limit is shared across workflows in the deployment. A window starts at settlement. Without a window, consumption lasts for the installation. Undo and saga compensation use a separate cleanup pool with the same limits. Promotions reuse the original receipt for free.

[Supply](src/mz_workflows/ddir/resources.ddp) can also come from a view or a fresh quantity observation. Provider dispatch accepts static resources. Local actions consume nonexpiring resources and derive any releases from the prior receipt. Final decisions can mix view limits and static resources, including rolling limits. Only final decisions can issue backed credits, and only on nonexpiring resources. A pending decision holds room until resolution. Acceptance starts its window. Release returns the room immediately.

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

`decision.units` sums the usage in selected answers. A shared resource on the model observables can cap attempts across repeated runs and specialists. To count tokens, reserve an upper bound covering both input and output and return `Measured(reply, reply.units)` from a provider annotated `Measured[Reply]`. Cache hits cost nothing.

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
