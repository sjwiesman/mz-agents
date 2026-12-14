# Pinned function evaluation

The [protobuf contract](../proto/mz_workflows/protocol/runtime.proto) runs over binary WebSocket frames at `/connect`. Run one runtime per installation. Each active connection has one invocation in flight. The runtime caps frames at 8 MiB and defaults to a 30 second timeout per work item. The runtime assumes uninterrupted subscriptions and definitive provider replies.

1. The worker sends a manifest digest in `Hello`. It covers the explicit build ID, schemas, inputs, capabilities and codec version. It does not authenticate the worker.
2. The runtime subscribes to the indexed `mw.dispatch` view combining graph work, seal proposals and provider work. Every positive diff is a hint. A fresh strict serializable read-only transaction reads that owner's current work and timestamp together. Repairs, departures and publication require no Python function.
3. `Invoke` contains the owner, function and serialized arguments. Every subsequent frame must repeat its invocation ID and `read_at`. Each unknown read asks for `Fetch`. `Values` distinguishes a missing key, a typed JSON payload (including `null`) and a blocked input. A worker parks the current invocation in a greenlet during each exchange. The answer resumes the same Python stack, even inside a synchronous keyed read. The runtime uses the same open transaction throughout.
4. `Lookup` requests the exact scoped helper call. A `Found` hit supplies an opaque invocation-local reference and value. A miss permits inline evaluation and an ordered child trace. The worker can retain those private traces during retries at this pin.
5. `RoundResult` supplies child traces before parents. Slots name a supplied read, cached child, preceding local trace, action declaration, consumed receipt, sealed value or observation. The runtime checks callable permissions, argument and result encodings, reachability, ordering and suspension. It reconstructs witness bytes from its own ledger. The driver is a mandatory witness. An unavailable input records an incomplete path, including any enclosing callers, and SQL wakes it when ready.
6. Closing the pin releases the read transaction. The runtime submits one blind proposal with the evidence, child references and any new root. The SQL resolver decides which proposals survive. The graph continuously checks external witnesses, including changed values, readiness and absences. A winning proof can already be stale. Only a current, unambiguous proof produces a row in the indexed materialized view `mw.workflow_outputs`.

Functions use Pydantic schemas and strict JSON decoding. Only deterministic, round-trippable typed values are supported. Input projection columns are named by model field. Use exact representations for money and keep keys in one text domain. A build owns its database. There is no migration or protocol negotiation.

## Worker concurrency

Start [one ordering feed](../src/mz_workflows/runtime/prefix.py) before admitting writers. It subscribes to indexed `mw.submitted` with progress and no snapshot. When progress reaches *t*, all updates strictly below *t* are complete. The relay appends the original timestamps and a closed-prefix marker atomically. It ignores deletions and makes no admission decisions. Starting another feed, introducing a gap, or writing before startup violates the contract.

The [resolver](../src/mz_workflows/runtime/sql/prefix.sql) orders closed proposals by native timestamp and then ticket. Each proposal carries its read prefix. A surviving predecessor on an ordinary key invalidates later readers and writers pinned before that predecessor. Losing proposals have no effects on any key. Quotas use a separate additive test described below. The [runtime](../src/mz_workflows/runtime/engine.py) streams indexed `mw.dispatch` to a common queue. Up to `--workers` sockets process items concurrently. There are no owner locks, announcement tickets, acquisition reads or per-proposal waits.

* Evaluation and reservation hints include the latest closed attempt for that kind, owner and resource. A closure changes this token even when the same work is still due. A loser, a detached repair and a stale winner can all require such a wakeup. A redundant notification can cause extra speculation.
* Delivery hints project a stable open operation ID. Their identity excludes the current authorization and attempt token. One subscriber hands each positive update to one socket. A second consumer could duplicate a provider call.

The queue holds notifications only. It has no fairness or memory bound. One worker can take the next step for any owner. The number of workers limits concurrent exchanges, including slow providers.

## Incremental ranges

The manifest includes the transition name and the state and input schemas for each registered callable. Change the build ID when its behavior changes. A `$span` lookup uses the ordinary scoped node key. Its canonical arguments encode the enclosing callable, transition, path, loop name, initial state, inputs, nesting depth, start, nominal width and incoming state. The path of a nested loop includes its parent seed and position. The driver contributes only the explicit values passed to the loop. A helper scope includes its arguments.

A successful answer contains a stop bit, actual exclusive end and typed outgoing state. Top-level ranges have widths 1, 1, 2, 4 and so on. A parent divides evenly. The right half starts at the left end with exactly the outgoing state, and exists only after a full left continuation. A stop can shorten the range. A suspended trace has no boundary. The runtime verifies these rules on the ordered child references, including the binding to each caller, before recording any part of a batch.

A hit returns a handle and the boundary. No skipped trace travels to the worker. On a miss, `Found.cold` grants discovery across that seed only when the indexed seed set proves it absent at this pin. Otherwise every new question checks for an exact hit. The worker returns local nodes in postorder. `Trace.gap` records the first unfinished question when the transition budget runs out. It has no slots, result or authority to publish.

`serve(app, url, batch_size=128)` allows up to 1,024 transitions per batch. Choose zero to drive misses individually. A directly requested leaf always runs. This limit counts transitions, not bytes. Keep individual facts below the statement limit and each frame under 8 MiB. The writer splits large batches across statements in one transaction. Losing the pin discards the private batch.

The indexed `witnesses` view gives each affected slot a position, a local validity check and an optional dependency. Both invalidation and repair follow those dependencies. Materialize selects the first affected slot and uses `span_plan` to find matching halves. For equal answers, one indexed read of `repair_path` supplies the affected ancestors with their local evidence. When a child suspends, each ancestor retains only its prefix through that call. No later guard, receipt, deadline or pending request carries over.

The recursive `reachability` view follows exact child identities from the current root, the last completed root and detached repairs at the current version. Only the current root gives descendants active membership. The union of both roles supplies reusable nodes, known loop seeds and checkpoint retention. A suspended decision preserves earlier holdings. Passive declarations alone cannot authorize new work.

## Suspensions

A workflow and its transitions can declare actions or sleep. A future `deadline_ms` ends the trace and allows publication. A temporal filter marks that trace stale when Materialize time reaches the deadline. An expired deadline returns immediately on replay. Equal-answer repairs carry the root's declarations, receipt bindings and deadline forward.

For an await, `Fetch.effects` carries the exact declaration including action, payload, lifecycle and optional `promote_after_ms`. The manifest grants maintain and commit separately. Timed promotion requires both grants. The runtime recomputes the resource keys from the registered capabilities. It reads indexed `effect_results` at the invocation pin. `Values.answers` supplies a handle for each request in order, with a typed result, a refusal, or neither for a missing outcome. An encoded JSON null counts as success.

The runtime checks each receipt slot against its supplying operation and an earlier matching declaration. A suspended trace lists only handles with missing outcomes in `waits`. SQL admits pending requests while all earlier evidence holds. A partial completion retracts its own demand. The last completion wakes the caller at a new timestamp. `ctx.all` uses these same messages. A changed guard can discard the entire wait.

A refused maintain is scoped to its owner and target until a successful resource change. A checkpoint preserves those refusals so waiting competitors cannot trigger one another's retries. A temporary receipt is visible only to a matching maintain by its owner. A permanent receipt satisfies either lifecycle for any owner with the same target. The indexed fetch and pending-node join use the same reader and lifecycle constraints. A receipt handle binds the full declaration, so a hold handle cannot certify a commit.

For a saga's own forward commit, `Answer.acquired_operation` identifies the confirmed operation. The SDK builds a reverse stack from the original target and exact encoded receipt. Compensation grants identify the functions that require sequential verification. A compensation is an internal commit keyed by the forward ID. The runtime validates the order, target, receipt and refusal against the invocation's answers before admitting the proof. Ordinary workflows have no compensation capability.

## Observations and seals

`Fetch.observations` carries the callable name and canonical arguments. The runtime checks the caller's capabilities and derives a fingerprint over build, owner, callable, version and arguments. Tenant, access scope and provider configuration that affect the answer belong in that identity. Bind them through the owner and arguments and change the build or version when code or settings change.

`Values.observations` supplies invocation-local handles. A consumed answer becomes an ordered dependency on its exact value or failure. A cold handle enters `Trace.missing`. The same trace can have missing action receipts. The last available answer in the combined wait set wakes the caller. An expired consumed answer immediately blocks downstream work. Only the first affected point on an active path can request a refresh.

An authorized reservation sends `Observe` outside the pin. Its native epoch identifies the generation. A definitive answer is cached under its exact fingerprint even if the caller has moved on. Equal refresh restores validity without changing the witnessed value. A definitive observation failure remains cached for that fingerprint.

`Lookup.step` is available to a workflow and its transitions. A hit supplies an immutable answer. A miss gives the worker a proposal handle. The ordinary read-only evaluator supplies a matching completed helper as the last child. The trace suspends and the runtime checks the exact binding and fresh indexed `sealable` row before appending the seal. Once the seal settles, its terminal call no longer depends on the helper. Re-entry can consume the frozen answer while that helper is stale. An earlier guard or a separate live call to the same helper still takes precedence.

## Provider requests and settlement

[SQL](../src/mz_workflows/runtime/sql/requests.sql) computes the difference between live declarations and settled resources. A reservation freezes the target, prior value and receipt, owner proof and a map of charges. Each entry names a lane and contains a budget, partition and maximum units. SQL expands the map into rows and computes all spending ceilings together. A charge without a matching limit blocks admission. It reads the owner version, writes the resource and spends from each applicable lane. A losing reservation has no outbox entry. An open operation excludes another attempt on the same resource.

Immediately before sending, the runtime reads indexed `delivery` at a fresh timestamp. A superseded proof or expired guard produces a skipped reply with no charge. An authorized step copies its local value. Other authorized requests send `Act` or `Observe`. That authorization read is the last check. Later input changes can trigger reconciliation and cannot revoke an already dispatched effect.

The worker returns a typed receipt or definitive refusal. The runtime blindly appends the reply against the reservation's resource and original epoch. No owner or budget is acquired again. The first settlement advances the resource, so even a duplicate after compaction loses. A late successful hold can be cleared using its exact receipt. A skipped commit leaves the business identity available. A definitive answer binds it permanently. A different payload under the same key cannot obtain that receipt.

Step seals and promotions use the same `delivery.local_value` path. Delivery first checks current authority. A successful local copy settles the exact encoded value with zero usage and no provider frame. SQL NULL requests external execution. The text `null` is a successful JSON value. Reservation and settlement remain separate resolver proposals.

The action and business key determine the shared resource. A live matching commit by its holder or a due `promote_after_ms` can produce a local promotion reservation. The latter uses a temporal filter on the continuous holding start carried across updates and checkpoints. The proof and resource keys serialize it with replacement and cleanup. During the reservation the held receipt stays visible to its owner. Delivery rechecks the exact proof, lifecycle, owner and target before copying that receipt locally at zero charge. A stale reservation settles as skipped. A successful one becomes permanent. The provider operation ID stays unchanged, so existing readers of the hold keep valid evidence while waiting commits wake up. Deadlines establish eligibility, so a changed decision can still win before promotion is authorized.

A provider may report fewer units than reserved. Pending operations keep their whole quote, completed charges expire from settlement time, and cleanup has its own provider lane. A refund or expiry can only decrease usage. Each proposal therefore carries a ceiling equal to cumulative successful reservations at its pin plus the room then available. SQL checks earlier successful reservations plus this request against that ceiling **in every lane**. The cumulative counter never decreases. A quote predating a refund can lose conservatively and a fresh hint can take advantage of the refund. Several same-pin requests can win together.

An invalid frame, provider overrun or nondefinitive reply is an experiment failure. The runtime has no retry, failover, migration or subscription recovery protocol. The worker wire format still distinguishes unknown and retryable replies. Do not use them to authorize another delivery.

## Maintenance

Run one `mz-workflows maintain` at a time. The [indexed image](../src/mz_workflows/runtime/sql/history.sql) and its closed marker are read at one pin, then appended atomically. Concurrent arrivals remain in the tail. The image preserves original conflict epochs, cumulative quota totals, journal bindings, selected proofs and retained descendants, open operations, live charges, commitments, holdings and seals. It costs a copy of that retained state. Permanent keys are unbounded.

Only maintenance deletes. Indexed retire sets identify obsolete proposals, assignments, markers and images. Batch limits count whole tickets or cuts. Deleting only part of a losing transaction could resurrect its other writes.
