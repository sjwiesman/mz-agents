# Materialized workflows

A row in a Materialize view drives an async Python function. Its return is published in an indexed materialized view. Other workflows can read that output, and SQL tracks when the evidence behind it changes.

The SDK supports keyed reads, reactive helpers, incremental loops, sealed steps, external observations, absolute timers and two kinds of actions. Use `maintain` for a state that should last while declared. Use `commit` for a permanent business obligation. Both return awaitable handles. See the [implementation checklist](docs/plans/2026-12-13-materialize-implementation.md) for implementation status and cost measurements.

## Try it locally

Use Python 3.13, uv and a local Materialize. The demo uses `MZ_URL`, defaulting to `postgresql://materialize@localhost:16875/materialize`. It creates a fresh database, runs a worker in another process and drops that database on exit.

```sh
docker run -d --name mz-workflows-dev -p 16875:6875 materialize/materialized:v26.47.0
uv sync --locked
uv run python -m examples.workflows.invoices.demo
```

The [invoice app](examples/workflows/invoices/app.py) reads totals per purchase order. The following functions work with its registered projections.

```python
@app.compute(reads=[receipts])
async def fully_received(ctx: Ctx, po: str, qty: int) -> bool:
    receipt = ctx.rows(receipts).get(po)
    return receipt is not None and receipt.qty >= qty


@app.workflow(over=invoices, calls=[fully_received], reads=[terms], actions=[hold, remind])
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

At four units out of ten the invoice is short. Sleeping publishes the hold. Deliver one more unit and only the helper runs. At ten the decision returns `"matched"` and releases the hold. If the invoice stays short until the deadline, the workflow checks permission and awaits a reminder receipt. The demo uses scripted providers and verifies their request log across withdrawal and restart.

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
from mz_workflows import Budget, Retry

rates = Budget("rates", limit=100, window_ms=60_000)


@app.observable(version="1", ttl_ms=60_000, calls=rates, retry=Retry(max_attempts=2))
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

Register an async handler with `@app.action("maintain", key=...)` or `@app.action("commit", key=...)` and give the workflow permission through `actions=[...]`. The handler takes one `Operation[Target, Receipt]` and returns a typed receipt. See [hold and remind](examples/workflows/invoices/app.py). The key function must deterministically produce nonempty text. Include tenant and business generation in the key whenever they distinguish obligations.

- A maintained resource belongs to one workflow, driver key and action subkey. The handler receives the previous confirmed value and receipt, the requested target, a sequence and an operation ID. Support setting, replacing and clearing in that handler. A clear has `op.target is None`. Use the owner and subkey to address the resource and protect against older sequences.
- A commit belongs to the action and business key across all drivers. Admission fixes its payload. Reusing that key with a different payload blocks the request and exposes it in `mw.conflicts`.
- Use `op.id` as the provider idempotency key. Raise `EffectFailed` only for a definitive refusal. A timeout or lost reply leaves an attempt in `mw.unresolved` and prevents competing operations. The default is one attempt. See [recovery](docs/protocol.md#provider-requests-and-recovery).

**Await when you need the receipt.** Only explicitly awaited requests can start before a return or future timer. A later accepted decision omitting an awaited maintain still requests cleanup. An admitted commit survives omission. Failure during a replacement preserves applied resources, including any acquired by earlier awaits.

Use `await ctx.all(a, b, a)` for independent observation and action handles. The SDK fetches each distinct answer once at the same timestamp and preserves argument order. It returns a tuple or raises the first definitive refusal in argument order after all answers arrive. A refusal leaves successful siblings in place. Use sequential awaits when a result determines whether another action may proceed. Compute helpers can only read.

Pass an absolute timezone-aware datetime to `sleep_until`. Materialize wakes the workflow at the deadline or when its evidence changes. A future timer publishes declarations without producing a return value. A previous return stays visible for reporting with `valid = false`.

## Bound provider work

Use `budget=` on an action for a rolling business limit and `calls=` on an action or observation to meter provider attempts. The same budget name shares capacity within its lane. By default one request costs one unit in a common partition. Supply `partition=lambda owner, request: request.vendor` and `units=lambda request: request.cents` to limit business value per vendor. For observations the functions receive the observation arguments, with the owner prepended only for partitioning. Use exact nonnegative integers.

An admission consumes its business charge once. Each attempt reserves provider capacity, including a retry. Cache hits consume neither. A handler can return `Measured(value, units)` with return annotation `Measured[T]` to settle actual usage. Reserve an upper bound for a hard limit. Estimates provide approximate limits. A lost report consumes the full reservation. Clearing a maintained resource uses separate provider capacity.

`Retry(max_attempts=3, backoff_ms=500, timeout_ms=2000)` allows up to three tries with increasing delays. Raise `Retryable` only for a definite transient refusal. An uncertain write stays parked unless you set `dedup_ms` to a real provider guarantee covering deduplication **and return of the original result** for the same ID. The full timeout must fit inside the remaining window. Keep the handler timeout below the runtime’s work-item timeout, which defaults to 30 seconds. Observation failures after retry exhaustion use a bounded cooldown, configurable with `cooldown_ms`.

## Run an application

Create an `App` with a unique build ID. Change it whenever code or configuration changes. Register each input with a schema-qualified name, a stable non-null text key and a Pydantic model describing the projected columns. Register helpers and upstream workflows before their callers. Declare `reads` and `calls` explicitly. Give every function typed positional arguments and a return annotation.

Install in a fresh database containing the application views. Installation owns a new `mw` schema. Run one runtime and one worker for that database in separate terminals. Replace `my_app:app` with an importable module and attribute.

```sh
uv run python -m mz_workflows.cli install my_app:app
uv run python -m mz_workflows.cli run my_app:app
uv run python -m mz_workflows.cli serve my_app:app
```

Only the runtime and installer use `MZ_URL`. The worker dials `ws://127.0.0.1:8888/connect` and must match the installed manifest. Use a trusted local worker. The protocol verifies references to supplied values. It cannot prove arbitrary Python is deterministic. Code may run more than once as new inputs are fetched. Keep workflow bodies and helpers free of I/O, ambient state and side effects. Only action and observation handlers contact providers. Bind all helper inputs explicitly.

```sql
SELECT workflow, row_key, value, valid
FROM mw.workflow_outputs
JOIN mw.decision_status USING (workflow, row_key);
```

The last accepted value stays visible during repair. Consumers needing current data must check `valid`. Workflow code reads a producer with `ctx.rows(producer).get(key)` and inherits its validity dependency. A successful null is a present row. Use indexing or supply a distinct default to distinguish absence. An authoritative driver removal withdraws the output.

Duplicate keys block the affected key. A null key blocks the projection. Supply `readiness="schema.coverage"` when empty data could indicate a backfill or outage. That view must contain exactly one row with `ready = true` before the engine can rely on presence or absence. Without this optional check the projection is assumed complete.

To reclaim unreachable history, stop the runtime and run `uv run mz-workflows maintain --limit 128`. The command drains bounded batches against `MZ_URL`. It can be interrupted and restarted. Keep the database for the lifetime of its commitments and seals.

The [protocol](docs/protocol.md) explains the transaction boundaries and current limits. See [PLAN.md](PLAN.md) for tests and remaining stages.
