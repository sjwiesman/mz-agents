# Materialized workflows

A row in a Materialize view drives an async Python function. Its return is published in an indexed materialized view. Other workflows can read that output, and SQL tracks when the evidence behind it changes.

The SDK supports keyed reads, reactive helpers, incremental loops, sealed steps, external observations, absolute timers and actions with two lifecycles. Use `maintain` for a state that should last while declared. Use `commit` for a permanent business obligation. Both return awaitable handles. The [engine](docs/protocol.md#worker-concurrency) appends proposals blindly. Materialize decides which survive, which proofs remain valid and which effects may run.

**Research scope.** Start one uninterrupted runtime per installation and connect as many stateless workers as needed. Providers must give definitive answers. Runtime failure, replaying a subscription and upgrading a running installation are outside the model.

| Primitive | Use it to |
| --- | --- |
| `ctx.rows` | Read a keyed projection or workflow output at the current pin, including absence. |
| `ctx.compute` | Track a live, read-only helper whose result can cut off downstream recomputation. |
| `ctx.step` | Seal a validated answer under this owner and these arguments. |
| `ctx.observe` | Obtain a memoized external answer, including a model turn. |
| `ctx.sleep_until` | Publish the reached declarations and wake at an absolute deadline. |
| `ctx.maintain` | Keep a resource aligned with a decision while it is declared. |
| `ctx.commit` | Admit an irreversible operation under a business key. |

`ctx.loop`, `ctx.all` and [`run_agent`](#run-a-materialized-agent) compose these operations.

## Explore the examples

The [example guide](examples/README.md) has ten workflows and six OpenAI agents. It [compares the scenarios](examples/README.md#how-the-examples-compare) with published examples from LittleHorse, Restate, Temporal and DBOS.

| Question | Start here |
| --- | --- |
| Can I correct one sample without replaying the batch? | [Inspection](examples/workflows/inspection/app.py) |
| Can two teams share one reservation? | [Studios](examples/workflows/studios/app.py) |
| What happens when an invoice is paid or its grace period changes? | [Dunning](examples/workflows/dunning/app.py) |
| Can a trial become permanent without another provider call? | [Workspaces](examples/workflows/workspaces/app.py) |
| How do I preserve every event when the latest state changes? | [Parcels](examples/workflows/parcels/app.py) |
| Does an agent stop reading an abandoned branch? | [Catalog](examples/agents/catalog/app.py) |
| What happens if the source changes during human review? | [Editor](examples/agents/editor/app.py) |
| What happens when only one of two holds succeeds? | [Booking](examples/agents/booking/app.py) |

## Coordinate durable work

The [coordination plan](docs/plans/2026-12-13-materialize-coordination.md) separates information the application must supply from work the runtime can perform.

| Requirement | Implementation |
| --- | --- |
| Choose the first claim | [Claim](examples/workflows/claims/demo.py) a fresh resource generation through the shared ordering feed. |
| Wait for every preceding acknowledgment | [Read scans in source order](examples/workflows/ordered/app.py) with `ctx.loop` and await each commit. |
| Resume a conversation | [Seal each answer](examples/agents/mailbox/app.py), acknowledge delivery, then advance. |
| Reverse a partial itinerary | [Run an immutable saga](examples/workflows/saga/app.py) with a typed inverse for each forward receipt. |
| Route a human review | [Query the review inbox](examples/workflows/reviews/demo.py) by reviewer, escalate it and accept the first eligible vote. |
| Distribute independent jobs | [Run two workers](examples/workflows/batch/demo.py) and aggregate current results in SQL. |

Read the [usage contracts](docs/coordination.md) before choosing a pattern. Only Claims uses the optional journal to arbitrate competing writes. The other examples read application views directly.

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

See the [nested receipt example](tests/engine/test_loop_waits.py) and [range protocol](docs/protocol.md#incremental-ranges).

## Choose which evidence stays live

Use `await ctx.compute(fn, *args)` to track a helper independently. Use `await ctx.step(fn, *args)` to keep its first validated answer for the workflow key and exact helper call. Both use the same read-only helper registered with `@app.compute`. A step survives withdrawal and reappearance. Put a business revision in its arguments for a new decision. Always read live authorization and eligibility outside a sealed step.

Register a read-only provider with `@app.observable`. The worker calls it separately from the pure workflow. A miss suspends the caller. For example, an app with a registered `invoices` view and an async `lookup_rate` provider can use the same helper for a current quote and a frozen quote.

```python
from mz_workflows import Budget

rates = Budget("rates", limit=100, window_ms=60_000)


@app.observable(version="1", ttl_ms=60_000, calls=rates, timeout_ms=5000)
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

## Bound provider work

Use `budget=` on an action for a rolling business limit and `calls=` on an action or observation to meter provider attempts. The same budget name shares capacity within its lane. By default one request costs one unit in a common partition. Supply `partition=lambda owner, request: request.vendor` and `units=lambda request: request.cents` to limit business value per vendor. For observations the functions receive the observation arguments, with the owner prepended only for partitioning. Use exact nonnegative integers.

Same-pin requests can share the remaining capacity. A winning reservation charges all applicable lanes at once. Cache hits and skipped deliveries cost nothing. Return `Measured(value, units)` with annotation `Measured[T]` to settle actual usage. A provider must stay within its reservation. Completed charges expire from settlement time. Clearing a maintained resource uses separate provider capacity.

Set `timeout_ms=2000` on an action or observable to limit each call to two seconds. Keep it below the runtime’s work-item timeout, which defaults to 30 seconds. The runtime makes one attempt. A nondefinitive answer stops the experiment.

## Run a materialized agent

Every agent demo makes billable requests to OpenAI using synthetic inputs. Put `OPENAI_API_KEY=your_api_key_here` in the repository's ignored `.env` file. Then run the [support supervisor](examples/agents/supervisor/app.py) against the same local Materialize instance. The [agent guide](examples/README.md#run-an-agent-with-an-openai-api-token) lists the commands and budgets for all six agents.

```sh
uv run --extra openai --env-file .env python -m examples.agents.supervisor.demo
```

The ticket starts clear. A regional incident causes a review hold. Revoking permission releases it. A billing specialist runs through `ctx.compute` and its own `run_agent`. A separate workflow publishes a regional finding for all tickets in that region. Changing severity without changing the finding skips the supervisor. Changing the finding reuses the earlier billing result.

An `Agent` is a named loop transition. Give it a registered observable that accepts a `Request` and returns a `Reply` containing one `Call` or `Final`. Registering `loops=[supervisor]` includes its model in the enclosing function’s observations. Declare any additional reads, observations, helper calls and actions used by its tools explicitly. The following excerpt uses the supervisor's models and tools.

```python
from mz_workflows.agents import Agent, Limits, Tool, run_agent

supervisor = Agent(
    "supervisor",
    supervisor_model,
    Ticket,
    Recommendation,
    "You're a support lead. An urgent billing issue or regional service incident warrants human review. "
    "Otherwise the ticket can stay in the normal queue.",
    tools=(
        Tool("balance", NoArgs, check_balance, "Ask the billing team about the customer's payment status."),
        Tool("region", NoArgs, check_region, "Find active service issues in the customer's region."),
    ),
    limits=Limits(turns=3, calls=2, proposals=0),
)

# Inside the workflow, after checking the ticket's permission
prompt = (
    "Could you check this customer's billing and local service issues? "
    "Does this ticket need human review? Let me know why."
)
decision = await run_agent(ctx, supervisor, prompt, bindings=ticket)
```

**Keep authorization in the workflow.** The supervisor can ask for either finding first. It returns a recommendation and a short explanation. The workflow checks that recommendation against the current billing and service records before changing the hold. The ticket determines the account, region and hold key. The model cannot redirect the hold.

A tool without a handler stages a proposal and returns an acknowledgment to the model. Validate the final output and the entire proposal set before declaring an action. Bindings are stored with the workflow. The OpenAI adapter sends only the selected prompt, schemas, instructions and exchanges. Never put credentials into workflow inputs.

A handler receives `(ctx, bindings, validated_arguments)`. It can read or compute a finding. In a workflow it can also explicitly await a maintain or commit and return the receipt to the next model turn. Check authority before granting this access. A later failure preserves admitted commits and does not automatically undo a hold. [The agent scenarios](tests/examples/test_gallery.py) exercise both paths.

Check live access before calling the agent. A denied or missing grant should return a safe decision. A changed grant invalidates the dependent path, including a pending model request. A provider call that already passed its final check can still finish. Use an access revision in the bindings when an authorization change should start a distinct conversation.

`Limits` bounds turns, calls, proposals and the serialized request size. A final answer on the last turn succeeds. A tool request there fails before the tool runs. History defaults to all exchanges. Choose `history=4` for just the four most recent completed tool exchanges, or zero for none. Omitted exchanges remain dependencies of the reached prefix. Full history increases both prompt and storage costs. See the [scaling results](docs/plans/2026-12-13-scaling.md) for the measured costs and remaining SQL overhead.

`decision.units` sums the usage in the selected answers. Enforce spending across runs and specialists with a shared `Budget` on the model observables. The default charge counts attempts. For token accounting, reserve an upper bound with `units=` on the budget and return `Measured(reply, reply.units)` from a provider annotated `Measured[Reply]`. A cache hit adds no provider charge. A per-run turn limit alone cannot bound repeated decisions.

### Inspect one model call and its tool result

The [shipment demo](examples/agents/live/demo.py) uses the [OpenAI Responses API](https://developers.openai.com/api/docs/guides/structured-outputs) and a synthetic lookup. A first model turn asks for the shipment. A second writes a customer update. The authoritative status comes directly from the indexed view. Each request allows 256 output tokens.

```sh
uv run --extra openai --env-file .env python -m examples.agents.live.demo
```

The adapter disables client retries and response storage. The application validates each returned object against its local Pydantic schema. CI runs [the example scenarios](tests/examples/test_gallery.py) with test answers substituted at the model boundary.

## Run an application

Create an `App` with a unique build ID. Change it whenever code or configuration changes. Register each input with a schema-qualified name, a stable non-null text key and a Pydantic model describing the projected columns. Register helpers and upstream workflows before their callers. Declare `reads` and `calls` explicitly. Give every function typed positional arguments and a return annotation.

Install in a fresh database containing the application views. Installation owns a new `mw` schema. Run one runtime and one worker for that database in separate terminals. Replace `my_app:app` with an importable module and attribute.

```sh
uv run python -m mz_workflows.cli install my_app:app
uv run python -m mz_workflows.cli run my_app:app
uv run python -m mz_workflows.cli serve my_app:app
```

Use `run my_app:app --workers 4` and start four `serve` processes to overlap work for different owners. The default limit is one. All workers share [one ordering stream and one dispatch stream](docs/protocol.md#worker-concurrency). Wait for the runtime to print its socket address before submitting journal entries. Application input views may already contain rows.

Workers never connect to Materialize. The installer, runtime and any trusted application writer need database access. The worker dials `ws://127.0.0.1:8888/connect` and must match the installed manifest. Use a trusted local worker. The protocol verifies references to supplied values. It cannot prove arbitrary Python is deterministic. Row fetches resume the current stack. New snapshots can run a function again. Keep workflow bodies and helpers free of I/O, ambient state and side effects. Only action and observation handlers contact providers. Bind all helper inputs explicitly.

```sql
SELECT workflow, row_key, value FROM mw.workflow_outputs;
```

Invalidation immediately retracts the current return. For reporting during repair, query `mw.decision_status(workflow, row_key, last_value, valid)`. Workflow code reads a producer with `ctx.rows(producer).get(key)` and inherits its validity dependency. A successful null is a present row. Use indexing or supply a distinct default to distinguish absence. An authoritative driver removal withdraws the output.

Duplicate keys block the affected key. A null key blocks the projection. Supply `readiness="schema.coverage"` when empty data could indicate a backfill or outage. That view must contain exactly one row with `ready = true` before the engine can rely on presence or absence. Without this optional check the projection is assumed complete.

To reclaim unreachable history, run `uv run mz-workflows maintain --limit 128`. Run **one maintainer per installation**. It checkpoints the retained graph and drains obsolete rows in batches of whole tickets, progress markers and old images. With `enable_repeat_row` enabled, the command writes exact negative copies of the retired rows. Otherwise it deletes by ID. Only the local setup script changes this system flag. Keep the database for the lifetime of its commitments and seals.

The [protocol](docs/protocol.md) explains the transaction boundaries and current limits. See [PLAN.md](PLAN.md) for tests and measurements.
