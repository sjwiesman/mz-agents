# Coordination with immutable facts

A workflow still has one owner per driver key. Changing how you key the inputs changes what can progress independently. For example, a parcel display has one owner per parcel, an ordered archive has one cursor per parcel, and a parallel exporter can give each event its own owner. Choose the boundary before writing Python.

## Record only what the application needs

If the source already supplies stable ordered events, project those events directly. If the application needs to establish a local acceptance order, install the optional [journal schema](../src/mz_workflows/runtime/journal.sql) once in a fresh database **before** installing the workflow. It bootstraps the shared `mw` log and exposes indexed projections in `journal`. The application writer must use a trusted connection. The SDK worker never opens one.

```python
import psycopg
from mz_workflows.runtime import journal

with psycopg.connect(url, autocommit=True) as db:
    journal.install(db)  # once for this database


# After workflow installation and runtime startup
async def claim_seat(url):
    with psycopg.connect(url, autocommit=True) as db:
        return await journal.claim(db, "show-19/seat-42", "checkout-a", "customer-7")
```

The underlying `journal.append` returns a position starting at 1. A fresh request advances just that stream. The body is exact text. For structured requests, choose a stable encoding. Reusing an ID and identical text recovers the same position even after a lost response. Reusing it with different text raises `ValueError`. A transport error leaves the outcome uncertain until the same request is retried. Do not generate a new ID on retry.

[Submit](../src/mz_workflows/runtime/journal.py) with `journal.submit(db, stream, request_id, body)` for a blind write. It returns a fresh proposal ticket immediately after insertion. `await journal.append(...)` also waits for the indexed permanent binding on that connection. Use separate idle autocommit connections for concurrent callers. The ordering subscription must already be live. The application needs no connected SDK worker to establish positions.

Each request writes its stream and request ID against the initial prefix. The first survivor binds the body. SQL ranks bindings per stream by native timestamp and ticket. New requests append to the order. A checkpoint preserves the original ordering pair and body. Journal history grows indefinitely and ranking can be expensive for long streams. Keep the log private to trusted writers.

The [SDK projections](../src/mz_workflows/journal.py) expose all local streams in this database. Use one journal per trust boundary, with appropriate application authorization. A workflow over `Journal.entries` receives every entry, including any written for other uses. Use dedicated databases or explicitly filtered application views to separate workloads. Only the [claims example](../examples/workflows/claims/demo.py) uses the journal.

## First claim

In `claim_seat`, the seat ID identifies the resource and `checkout-a` identifies the request. Dedicate the stream to this resource and generation. The request at position one is the permanent winner. Every caller gets a stable result for its ID once its binding becomes visible. Two concurrent requests may finish in a different order from their acceptance order. A retry of the winner returns true. Admission of later requests records their losses. To sell a released seat again, the application must authorize a **new generation** and retire the old one from use.

This decides ownership only where this database is the authority. A sale at a second box office that does not consult the journal is outside the guarantee. Use an external conditional transaction if that box office is authoritative. For a continuously revisable ranking, use [Studios](../examples/workflows/studios/app.py) instead.

## Ordered processing

The [scanner](../examples/workflows/ordered/demo.py) assigns consecutive positions starting at one per parcel. Each position identifies one immutable scan. Repeated deliveries must include the original position and payload. The indexed scans view collapses identical copies and the parcels view exposes one stable driver per parcel.

```python
parcels = app.view("app.parcels", "parcel", Parcel)
scans = app.view("app.scans", "scan_id", Scan)


async def archive(ctx: Ctx, i: int, acknowledged: int, parcel: str) -> Continue[int] | Stop[int]:
    scan = ctx.rows(scans).get(f"{parcel}/{i + 1}")
    if scan is None:
        return Stop(acknowledged)
    receipt = await ctx.commit(deliver, scan)
    if receipt != i + 1:
        raise ValueError("archive receipt does not match its position")
    return Continue(receipt)


@app.workflow(over=parcels, reads=[scans], loops=[archive], commit=[deliver])
async def progress(ctx: Ctx, row: Parcel) -> int:
    return await ctx.loop("archive", init=0, inputs=row.parcel, transition=archive)
```

The [archive action](../examples/workflows/ordered/app.py) uses the parcel and position as its commit key. If scans 1 and 3 arrive together, the loop commits 1 and records the absence of 2. When 2 arrives, it resumes there and awaits the receipt before exporting 3. An opaque event ID alone cannot reveal a missing predecessor.

The workflow returns the length of the confirmed prefix. During repair the previous prefix is available in `decision_status.last_value`. A terminal refusal stops this archive. Continuing past it would require an explicit rejection policy. Long streams retain evidence and are subject to the [loop position and frame limits](../README.md#reuse-a-loop-across-changes).

## Independent approval of cash allocations

The [cash application workflow](../examples/agents/cash_application/app.py) uses an immutable payment ID as the driver key. `ctx.step` retains the model’s interpretation of the remittance. Every referenced ledger row remains a live keyed read. The model has no access to balances, signoffs or the posting action.

The workflow maintains one exception item per payment. A missing credit can turn into a residual balance and then a balanced allocation awaiting approval. The reviewer sees the document IDs, revisions and signed amounts in cents. The approval feed binds a reviewer to a SHA-256 fingerprint of that exact allocation, including account, currency and payment amount. The source authenticates reviewers and supplies one ordered signoff history per payment. The workflow rejects self-approval by the preparer.

The [scenario](../examples/agents/cash_application/demo.py) changes the split across two invoices in the same transaction as a reviewer approves the old split. The total still matches. The revised fingerprint keeps the item in review. An independent signoff on the replacement admits one posting request keyed by payment ID. A posting acknowledgment removes the driver.

This example assumes unique document IDs, immutable bank receipts and trusted signoff records. An approval fingerprint identifies the reviewed data and provides no authentication. The simulated ledger accepts a request locally. An external ledger must deduplicate payment IDs and atomically validate document revisions and balances, especially when two payments target the same invoice. A change after admission cannot recall an earlier request.

## Reverse compensation

Use [`@app.saga`](../examples/workflows/saga/app.py) for an immutable command whose earlier commits must be compensated when a later provider definitively refuses. Write sequential Python and use the actual returned receipts to choose later requests.

```python
from mz_workflows import Saga

@reserve.compensate
async def cancel(voucher: Voucher) -> None:
    await provider.cancel_booking(voucher.reference)


orders = app.view("app.orders", "trip", Order)


@app.saga(over=orders, actions=[reserve])
async def book(saga: Saga, order: Order) -> list[str]:
    booked = []
    for leg, item in (("rail", order.rail), ("room", order.room), ("car", order.car)):
        voucher = await saga.commit(reserve, Booking(trip=order.trip, leg=leg, item=item))
        booked.append(voucher.key)
    return booked
```

The [orders view](../examples/workflows/saga/demo.py) exposes one immutable row per trip. The application must keep it present and unchanged through resolution and use a fresh trip ID for each new command. Scope each action key by command and stage, especially when another consumer would be harmed by cancellation. The saga context exposes only sequential `commit`. Use ordinary workflows for mutable reads, parallel awaits and reversible state.

An action must supply `compensate(receipt)` or `undo(receipt)`. A custom compensation takes precedence during saga reversal. For example, cancelling a purchase can require a refund even when releasing a temporary hold is free. The inverse receives the original receipt and may take an `ActionCtx` with a fresh operation ID and the original business key. It uses the provider call budget for the original target and incurs no second business charge.

| Typed output | Meaning |
| --- | --- |
| `Succeeded(value)` | All requested commits succeeded. The workflow output contains the typed return under `value`. |
| `Compensated(failed_action, reason)` | A forward provider refused. All earlier acquisitions owned by this command have confirmed inverses. |
| `Blocked(failed_action, compensation, reason)` | An inverse refused. The named compensation needs intervention. Earlier acquisitions stay in place. |
| No current output | The saga may be waiting for a receipt, capacity or another owner's hold. |

Each replay reconstructs the prefix from permanent receipts. A matching commit acquired elsewhere is reusable but gives the saga no right to reverse it. Sagas cannot promote holds. The first definitive refusal starts compensation in reverse order, one awaited commit per original operation. A suspension, an application exception or an uncertain provider response never starts reversal. Compensation is a new business operation. It cannot change history or isolate other consumers from intermediate results. A permanent receipt proves what was committed, even after a separate compensation.

## Concurrent jobs

```sh
# Start one runtime for an installed application.
uv run mz-workflows run my_app:app --workers 4

# Run this in four separate worker processes.
uv run mz-workflows serve my_app:app
```

The limit admits connections. It does not spawn processes. Each active connection handles one step at a time. Another worker can take the next step for the same owner after that step finishes. Worker-local memory is never a continuation. Each pin has one timestamp. Different workers need not be at the same timestamp. A dependent workflow can read multiple results at a common pin or an indexed view can aggregate the valid outputs.

Use one driver per independent job. The [batch demo](../examples/workflows/batch/demo.py) uses two local WebSocket workers and an indexed aggregate. An edit to one page requires just one new provider answer. An individual loop's dependent transitions remain ordered. `ctx.all` still describes a wait set within one owner. It gives no guarantee of simultaneous dispatch.

One runtime consumes the ordering feed and dispatches each authorized operation once. Independent owners and provider calls can overlap. Materialize selects a compatible set of reservations across all their resources and quotas. See [the protocol](protocol.md#worker-concurrency).

## Human review inbox

The [review demo](../examples/workflows/reviews/demo.py) uses a ticket per immutable edition. The review service publishes assignments and votes in a shared order per ticket. Each assignment’s position is its generation. A vote carries both its own position and the generation the voter saw. Escalation inserts another assignment with a new generation and deadline. The [reminder workflow](../examples/workflows/reviews/app.py) sleeps until the current deadline and commits once for that generation. Reassignment or closure can suppress a pending notification. A message already admitted may still arrive.

Keep the reminder deadline in the driver as RFC 3339 text with a complete offset, such as `2030-01-01T00:00:00Z`. The worker decodes it to a timezone-aware Python datetime for `sleep_until`. The action payload contains only the ticket, generation and reviewer. The [wire codec](../src/mz_workflows/protocol/framed.py) requires JSON-compatible values here, so encode any timestamp needed by an external provider as text.

```sql
SELECT ticket, generation, remind_at
FROM app.inbox
WHERE reviewer = 'Bo';

SELECT request_id, reviewer, generation, verdict
FROM app.decisions
WHERE ticket = 'museum/2';
```

For each vote, SQL checks the reviewer and assignment in effect at the vote's position. A vote from a previous assignment is stale even if that reviewer returns. The first eligible approval or rejection closes the ticket permanently. Compare the winning request ID to the caller's ID. The source must deliver a complete prefix in order across both tables. A missing earlier assignment could otherwise let a stale vote close the ticket. Retries must repeat the same position and content.

A real application must validate each event before insertion, derive reviewer identity from the authenticated session, restrict routing to authorized principals and filter inbox access. Bind the ticket to immutable content and recheck publication conditions before any commit. A workflow engine cannot identify the person behind an unauthenticated vote.
