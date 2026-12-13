# Materialized workflows

A row in a Materialize view drives an async Python function. Its return is published in an indexed materialized view. Other workflows can read that output, and SQL tracks when the evidence behind it changes.

The SDK supports keyed reads, reactive helpers, absolute timers and two kinds of actions. Use `maintain` for a state that should last while declared. Use `commit` for a permanent business obligation. Both return awaitable handles. See the [implementation checklist](docs/plans/2026-12-13-materialize-implementation.md) for the remaining primitives.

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

## Declare actions

Register an async handler with `@app.action("maintain", key=...)` or `@app.action("commit", key=...)` and give the workflow permission through `actions=[...]`. The handler takes one `Operation[Target, Receipt]` and returns a typed receipt. See [hold and remind](examples/workflows/invoices/app.py). The key function must deterministically produce nonempty text. Include tenant and business generation in the key whenever they distinguish obligations.

- A maintained resource belongs to one workflow, driver key and action subkey. The handler receives the previous confirmed value and receipt, the requested target, a sequence and an operation ID. Support setting, replacing and clearing in that handler. A clear has `op.target is None`. Use the owner and subkey to address the resource and protect against older sequences.
- A commit belongs to the action and business key across all drivers. Admission fixes its payload. Reusing that key with a different payload blocks the request and exposes it in `mw.conflicts`.
- Use `op.id` as the provider idempotency key. Raise `EffectFailed` only for a definitive refusal. A timeout or lost reply leaves an attempt in `mw.unresolved` and prevents competing operations. There is no automatic retry. See [recovery](docs/protocol.md#provider-requests-and-recovery).

**Await when you need the receipt.** Only explicitly awaited requests can start before a return or future timer. A later accepted decision omitting an awaited maintain still requests cleanup. An admitted commit survives omission. Failure during a replacement preserves applied resources, including any acquired by earlier awaits.

Use `await ctx.all(a, b, a)` for independent handles. The SDK fetches each distinct answer once at the same timestamp and preserves argument order. It returns a tuple or raises the first definitive refusal in argument order after all answers arrive. A refusal leaves successful siblings in place. Use sequential awaits when a result determines whether another action may proceed. Compute helpers can only read.

Pass an absolute timezone-aware datetime to `sleep_until`. Materialize wakes the workflow at the deadline or when its evidence changes. A future timer publishes declarations without producing a return value. A previous return stays visible for reporting with `valid = false`.

## Run an application

Create an `App` with a unique build ID. Change it whenever code or configuration changes. Register each input with a schema-qualified name, a stable non-null text key and a Pydantic model describing the projected columns. Register helpers and upstream workflows before their callers. Declare `reads` and `calls` explicitly. Give every function typed positional arguments and a return annotation.

Install in a fresh database containing the application views. Installation owns a new `mw` schema. Run one runtime and one worker for that database in separate terminals. Replace `my_app:app` with an importable module and attribute.

```sh
uv run python -m mz_workflows.cli install my_app:app
uv run python -m mz_workflows.cli run my_app:app
uv run python -m mz_workflows.cli serve my_app:app
```

Only the runtime and installer use `MZ_URL`. The worker dials `ws://127.0.0.1:8888/connect` and must match the installed manifest. Use a trusted local worker. The protocol verifies references to supplied values. It cannot prove arbitrary Python is deterministic. Code may run more than once as new inputs are fetched. Keep workflow bodies and helpers free of I/O, ambient state and side effects. Only action handlers contact providers. Bind all helper inputs explicitly.

```sql
SELECT workflow, row_key, value, valid
FROM mw.workflow_outputs
JOIN mw.decision_status USING (workflow, row_key);
```

The last accepted value stays visible during repair. Consumers needing current data must check `valid`. Workflow code reads a producer with `ctx.rows(producer).get(key)` and inherits its validity dependency. A successful null is a present row. Use indexing or supply a distinct default to distinguish absence. An authoritative driver removal withdraws the output.

Duplicate keys block the affected key. A null key blocks the projection. Supply `readiness="schema.coverage"` when empty data could indicate a backfill or outage. That view must contain exactly one row with `ready = true` before the engine can rely on presence or absence. Without this optional check the projection is assumed complete.

The [protocol](docs/protocol.md) explains the transaction boundaries and current limits. See [PLAN.md](PLAN.md) for tests and remaining stages.
