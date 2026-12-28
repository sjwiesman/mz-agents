# Coordination with immutable facts

A workflow still has one owner per driver key. Changing how you key the inputs changes what can progress independently. For example, a parcel display has one owner per parcel, an ordered archive has one cursor per parcel, and a parallel exporter can give each event its own owner. Choose the boundary before writing Python.

## First claim

The [seat example](../examples/workflows/claims/app.py) reads two indexed views. Each checkout has an immutable request ID and names a seat generation. Each seat generation has one available slot. The [demo](../examples/workflows/claims/demo.py) collapses identical retries in its input view. The source must prevent reuse of an ID for a different request.

```python
seats = app.view("app.seats", "seat", Seat)  # slots: Live
inventory = app.pool("seats", over=seats, limit="slots")


def claim_one(request: Request):
    yield inventory.take(request.seat, 1)


@app.decision(over=requests, rules=claim_one)
def claim(ctx: ReadCtx, request: Request) -> Proposal[str]:
    return Proposal("won", otherwise="lost")
```

The first valid proposal in resolver order takes the slot. Every later eligible request gets its own permanent loss. Both answers survive a retry and remain queryable in `mw.final_outputs` by workflow and request ID. To sell a released seat again, authorize a new generation and retire the old one. To keep a waiting list instead, set [`wait=True`](../README.md#wait-instead-of-refusing).

Concurrent workers may finish in any order. If checkout order matters, the source must assign stable positions and the driver must expose only the next eligible request. If an external box office owns inventory, it must arbitrate the sale. For a continuously revisable ranking, use [Studios](../examples/workflows/studios/app.py).

## Ordered processing

The [scanner](../examples/workflows/ordered/demo.py) assigns consecutive positions starting at one per parcel. Each position identifies one immutable scan. Repeated deliveries must include the original position and payload. The indexed scans view collapses identical copies and the parcels view exposes one stable driver per parcel.

```python
parcels = app.view("app.parcels", "parcel", Parcel)
scans = app.view("app.scans", "scan_id", Scan)


@app.loop(uses=[scans], commit=[deliver])
async def archive(ctx: Ctx, i: int, acknowledged: int, parcel: str) -> Iteration[int]:
    scan = ctx.rows(scans).get(f"{parcel}/{i + 1}")
    if scan is None:
        return Stop(acknowledged)
    receipt = await ctx.commit(deliver, scan)
    if receipt != i + 1:
        raise ValueError("archive receipt does not match its position")
    return Continue(receipt)


@app.workflow(over=parcels, uses=[archive], commit=[deliver])
async def progress(ctx: Ctx, row: Parcel) -> int:
    return await ctx.loop(archive, init=0, inputs=row.parcel)
```

The [archive action](../examples/workflows/ordered/app.py) uses the parcel and position as its commit key. If scans 1 and 3 arrive together, the loop commits 1 and records the absence of 2. When 2 arrives, it resumes there and awaits the receipt before exporting 3. An opaque event ID alone cannot reveal a missing predecessor.

The workflow returns the length of the confirmed prefix. During repair the previous prefix is available in `decision_status.last_value`. A terminal refusal stops this archive. Continuing past it would require an explicit rejection policy. Long streams retain evidence and are subject to the [loop position and frame limits](../README.md#reuse-a-loop-across-changes).

## Independent approval of cash allocations

The [cash application workflow](../examples/agents/cash_application/app.py) uses an immutable payment ID as the driver key. `ctx.freeze` retains the model’s interpretation of the remittance. Every referenced ledger row remains a live keyed read. The model has no access to balances, signoffs or the posting action.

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

An action must supply `compensate(receipt)` or `undo(receipt)`. A custom compensation takes precedence during saga reversal. For example, cancelling a purchase can require a refund even when releasing a temporary hold is free. The inverse receives the original receipt and may take an `ActionCtx` with a fresh operation ID and the original business key. It follows the `rules=` of the original target, but draws on a separate balance so that a used-up pool cannot block it.

| Typed output | Meaning |
| --- | --- |
| `Succeeded(value)` | All requested commits succeeded. The workflow output contains the typed return under `value`. |
| `Compensated(failed_action, reason)` | A forward provider refused. All earlier acquisitions owned by this command have confirmed inverses. |
| `Blocked(failed_action, compensation, reason)` | An inverse refused. The named compensation needs intervention. Earlier acquisitions stay in place. |
| No current output | The saga may be waiting for a receipt, a pool, another owner's hold or an [unknown outcome](../README.md#when-nobody-knows-whether-it-happened) that `mw.unknown_outcomes` lists. `mw.waiting_requests` lists what its calls wait for. |

Each replay reconstructs the prefix from permanent receipts. A matching commit acquired elsewhere is reusable but gives the saga no right to reverse it. Sagas cannot promote holds. The first definitive refusal starts compensation in reverse order, one awaited commit per original operation. A suspension, an application exception or an uncertain provider response never starts reversal. Compensation is a new business operation. It cannot change history or isolate other consumers from intermediate results. A permanent receipt proves what was committed, even after a separate compensation.

## Concurrent jobs

```sh
# Start one runtime for an installed application.
uv run mz-workflows run

# Run this in four separate worker processes.
uv run mz-workflows-sdk serve my_app:app
```

The runtime does not spawn processes. It admits up to 256 workers for each build, or the number after `--workers`. A worker process can run [several of them](../README.md#run-several-workers-in-one-process) with `serve --workers N`. Each worker handles one step at a time. Another worker can take the next step for the same owner after that step finishes. Worker-local memory is never a continuation. Each pin has one timestamp. Different workers need not be at the same timestamp. A dependent workflow can read multiple results at a common pin or an indexed view can aggregate the valid outputs.

Use one driver per independent job. The [batch demo](../examples/workflows/batch/demo.py) uses two local WebSocket workers and an indexed aggregate. An edit to one page requires just one new provider answer. An individual loop's dependent transitions remain ordered. `ctx.all` still describes a wait set within one owner. It gives no guarantee of simultaneous dispatch.

One runtime consumes the ordering feed and dispatches each authorized operation once. Independent owners and provider calls can overlap. The engine starts every call whose rules pass, across all the pools they share. See [the protocol](protocol.md#worker-concurrency).

## Human review inbox

The [review demo](../examples/workflows/reviews/demo.py) uses a ticket per immutable edition. The review service publishes assignments and votes in a shared order per ticket. Each assignment’s position is its generation. A vote carries both its own position and the generation the voter saw. Escalation inserts another assignment with a new generation and deadline. The [reminder workflow](../examples/workflows/reviews/app.py) sleeps until the current deadline and commits once for that generation. Reassignment or closure can suppress a pending notification. A message already admitted may still arrive.

Keep the reminder deadline in the driver as RFC 3339 text with a complete offset, such as `2030-01-01T00:00:00Z`. The worker decodes it to a timezone-aware Python datetime. `sleep_until` rejects a datetime without an offset and sends the deadline as whole milliseconds since 1970, rounded up. The action payload contains only the ticket, generation and reviewer. A payload that needs a timestamp can declare a `datetime` field, with its value in UTC. Its [canonical JSON](contracts.md#values) is text such as `"2030-01-01T00:00:00Z"`.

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
