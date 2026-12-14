# Coordination with immutable facts

A workflow still has one owner per driver key. Changing how you key the inputs changes what can progress independently. For example, a parcel display has one owner per parcel, an ordered archive has one cursor per parcel, and a parallel exporter can give each event its own owner. Choose the boundary before writing Python.

## Record only what the application needs

If the source already supplies stable ordered events, project those events directly. If the application needs to establish a local acceptance order, install the optional [journal schema](../src/mz_workflows/runtime/journal.sql) once in a fresh database **before** installing the workflow. It lives outside `mw`. The application writer must use a trusted connection. The SDK worker never opens one.

```python
import psycopg
from mz_workflows.runtime import journal

with psycopg.connect(url, autocommit=True) as db:
    journal.install(db)  # once for this database
    position = journal.append(db, "parcel/P", "scan-7", "locker")
```

The first position is 1. A fresh request advances just that stream. The body is exact text. For structured requests, choose a stable encoding. Reusing an ID and identical text returns its position even after a lost response. Reusing it with different text raises `ValueError`. A transport error leaves the outcome uncertain until the same request is retried. Do not generate a new ID on retry.

The [append statement](../src/mz_workflows/runtime/journal.py) reads an indexed head and an indexed ID binding in one local conditional insert. It requires an idle autocommit connection. [Materialize documents restrictions on INSERT from SELECT](https://materialize.com/docs/sql/insert/), including interference with other writes. Do not use this helper as a general high-volume ingestion path. No direct inserts, updates or deletes may bypass the helper. A separate writer with arbitrary table permissions could break uniqueness. Keep the data for as long as positions or retries matter. Runtime maintenance never prunes the journal.

The [SDK projections](../src/mz_workflows/journal.py) expose all local streams in this database. Use one journal per trust boundary, with appropriate application authorization. A workflow over `Journal.entries` receives every entry, including any written for other uses. Use dedicated databases or explicitly filtered application views to separate workloads. The examples use separate databases.

## First claim

```python
won = journal.claim(db, "show-19/seat-42", "checkout-a", "customer-7")
```

Dedicate the stream to this resource and generation. The request at position one is the permanent winner. Every caller gets a stable result for its ID in one database round trip on a fresh request, even without a running worker. Two concurrent requests may finish in a different order from their acceptance order. A retry of the winner returns true. Admission of later requests records their losses. To sell a released seat again, the application must authorize a **new generation** and retire the old one from use.

This decides ownership only where this database is the authority. A sale at a second box office that does not consult the journal is outside the guarantee. Use an external conditional transaction if that box office is authoritative. For a continuously revisable ranking, use [Studios](../examples/workflows/studios/app.py) instead.

## Ordered processing

```python
from mz_workflows import Continue, Stop
from mz_workflows.journal import Journal

log = Journal(app)


async def apply(ctx, i: int, count: int, stream: str) -> Continue[int] | Stop[int]:
    entry = log.get(ctx, stream, i + 1)
    if entry is None:
        return Stop(count)
    await ctx.commit(deliver, entry)
    return Continue(count + 1)
```

Register the transition on a workflow over `log.streams`, grant reads of `log.entries` and give `deliver` a commit key containing the stream and position. See the [complete example](../examples/workflows/ordered/app.py). The driver projects only the stream name. Its payload stays equal on append. The loop wakes on the absent tail and reuses earlier receipts. The workflow output is the last published prefix. During repair check `decision_status.valid` before treating it as current.

The order is local acceptance order. For a producer-defined order use the producer's sequence numbers and read the next exact number. A gap then stops the loop until that row arrives. A stable opaque event ID alone cannot reveal a missing predecessor. Unknown outcomes wait for [reconciliation](protocol.md#provider-requests-and-recovery). A terminal refusal requires an explicit policy such as recording a rejection and continuing. The ordered example deliberately fails closed. Long streams require retained evidence and are subject to the [loop position and frame limits](../README.md#reuse-a-loop-across-changes).

## Conversation mailbox

The [mailbox](../examples/agents/mailbox/app.py) uses one ordered cursor per thread. The previous reply is the bounded context for the next turn. The read-only agent is sealed with the message and previous reply as arguments. The workflow awaits delivery of that exact answer before continuing. The [demo](../examples/agents/mailbox/demo.py) projects the immutable confirmed messages and replies into an indexed transcript. This is independent of how many turns are included in a prompt.

A stable turn ID prevents the completion of one request from becoming two published posts. A lost model reply can still consume paid provider capacity. A real messaging service must support idempotency and receipt recovery. The example assumes trusted, authorized, synthetic inputs. Check current permission before using any protected context, outside a seal. If permission is lost, exclude the affected history or stop. Never assume that sealing an answer keeps its contents authorized. One previous reply is insufficient when a question needs older evidence.

## Reverse compensation

Use [`run_saga`](../src/mz_workflows/saga.py) over a fixed sequence of `Stage(forward, target, inverse)`. Both actions must be commits. A successful forward returns the exact argument needed by its inverse. Scope keys by business command and stage. Keep the plan, key functions, driver and action versions stable until resolution. Model any change of plan as a different command. A live, removable driver can disappear before the rollback completes.

| Result | Meaning |
| --- | --- |
| `succeeded` | All forward actions succeeded. |
| `compensated` | A forward action definitively refused. Every earlier success has a confirmed inverse. |
| `blocked` | An inverse definitively refused. The zero-based outstanding index is `completed - undone - 1`. Escalate before taking any further action. |
| No new result | A required outcome may still be missing. Inspect unresolved operations and admission capacity. |

On replay the function rebuilds its stack from receipts. It waits for each inverse before starting the next. A crash or timeout is never treated as proof that a request failed. Compensation is a new business operation. It cannot unpublish a message or provide isolation from other readers. For independently reversible desired state use [maintain](../README.md#declare-actions).

## Concurrent jobs

```sh
# Start one runtime for an installed application.
uv run mz-workflows run my_app:app --workers 4

# Run this in four separate worker processes.
uv run mz-workflows serve my_app:app
```

The limit admits connections. It does not spawn processes. Each active connection handles one step at a time. Another worker can take the next step for the same owner after that step finishes. Worker-local memory is never a continuation. Each pin has one timestamp. Different workers need not be at the same timestamp. A dependent workflow can read multiple results at a common pin or an indexed view can aggregate the valid outputs.

Use one driver per independent job. The [batch demo](../examples/workflows/batch/demo.py) uses two local WebSocket workers and an indexed aggregate. An edit to one page requires just one new provider answer. An individual loop's dependent transitions remain ordered. `ctx.all` still describes a wait set within one owner. It gives no guarantee of simultaneous dispatch.

Separate runtime processes can subscribe to the same installation. Each rechecks SQL after announcing the exact keys it needs. Independent owners and provider calls can overlap. Competing writes to one owner, resource or budget bucket must pass certification. A database session loss can leave an [abandoned ticket](protocol.md#abandoned-writers). More runtimes increase speculative work as well as execution capacity. See [the protocol](protocol.md#worker-concurrency) for wakeups, disconnects and capacity.

## Human review inbox

The [review demo](../examples/workflows/reviews/demo.py) gives each immutable edition a separate stream. An authorized router appends an assignment with a reviewer and a reminder deadline. The journal position becomes the assignment generation. Escalation appends a new assignment. The [reminder workflow](../examples/workflows/reviews/app.py) sleeps until the current deadline and commits once for that generation. Reassignment or closure can suppress a pending notification. A message already admitted may still arrive.

Keep the reminder deadline in the driver as RFC 3339 text with a complete offset, such as `2030-01-01T00:00:00Z`. The worker decodes it to a timezone-aware Python datetime for `sleep_until`. The action payload contains only the ticket, generation and reviewer. The [wire codec](../src/mz_workflows/protocol/framed.py) requires JSON-compatible values here, so encode any timestamp needed by an external provider as text.

```sql
SELECT ticket, generation, remind_at
FROM app.inbox
WHERE reviewer = 'Bo';

SELECT request_id, reviewer, generation, verdict
FROM app.decisions
WHERE ticket = 'museum/2';
```

For each vote, SQL checks the reviewer and assignment in effect at the vote's position. A vote from a previous assignment is stale even if that reviewer returns. The first eligible approval or rejection closes the ticket permanently. Compare the winning request ID to the caller's ID. A successful append only confirms receipt. Inspect the journal for late or rejected attempts.

The example uses a dedicated journal with synthetic, well-formed events. A real application must validate each event before append, derive reviewer identity from the authenticated session, restrict routing to authorized principals and filter inbox access. Bind the ticket to immutable content and recheck publication conditions as in the [editor](../examples/agents/editor/app.py). A workflow engine cannot identify the person behind an unauthenticated vote.
