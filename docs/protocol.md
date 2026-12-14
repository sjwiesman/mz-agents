# Pinned function evaluation

The [protobuf contract](../proto/mz_workflows/protocol/runtime.proto) runs over binary WebSocket frames at `/connect`. One runtime serializes all admissions for an installed build. Each active connection has one invocation in flight. The runtime caps frames at 8 MiB and defaults to a 30 second timeout per work item. A replacement worker resumes from the runtime's queue. Restarting the runtime takes a new subscription snapshot.

1. The worker sends a manifest digest in `Hello`. It covers the explicit build ID, schemas, inputs, capabilities and codec version. It does not authenticate the worker.
2. The runtime subscribes to the indexed `mw.dispatch` view combining graph work, seal proposals and provider work. Every positive diff is a hint. A fresh strict serializable read-only transaction reads that owner's current work and timestamp together. Repairs, departures and publication require no Python function.
3. `Invoke` contains the owner, function and serialized arguments. Every subsequent frame must repeat its invocation ID and `read_at`. Each unknown read asks for `Fetch`. `Values` distinguishes a missing key, a typed JSON payload (including `null`) and a blocked input. A worker parks the current invocation in a greenlet during each exchange. The answer resumes the same Python stack, even inside a synchronous keyed read. The runtime uses the same open transaction throughout.
4. `Lookup` requests the exact scoped helper call. A `Found` hit supplies an opaque invocation-local reference and value. A miss permits inline evaluation and an ordered child trace. The worker can retain those private traces during retries at this pin.
5. `RoundResult` supplies child traces before parents. Slots name a supplied read, cached child, preceding local trace, action declaration, consumed receipt, sealed value or observation. The runtime checks callable permissions, argument and result encodings, reachability, ordering and suspension. It reconstructs witness bytes from its own ledger. The driver is a mandatory witness. An unavailable input records an incomplete path, including any enclosing callers, and SQL wakes it when ready.
6. After closing the read transaction, the runtime appends immutable facts in a separate transaction. A child result can trigger a proof repair or a caller invocation. Acceptance requires a fresh indexed eligibility check. Its logical decision point is that read, conditional on the append succeeding. An input change after that point can make the output immediately stale. A separate status relation propagates invalidity through producers without a circular definition of the published values.
7. On pin loss the worker discards private state. The runtime returns the owner to the queue for a fresh SQL check. A runtime restart subscribes to outstanding work. An invalid frame or failed function ends the worker session. Provider attempts have durable retry state. A failed workflow function requires another healthy worker. Repeated deterministic failures can exhaust the connected workers. Run only one writer per schema.

Functions use Pydantic schemas and strict JSON decoding. Only deterministic, round-trippable typed values are supported. Input projection columns are named by model field. Use exact representations for money and keep keys in one text domain. A build owns its database. There is no migration or protocol negotiation.

## Worker concurrency

One runtime subscribes to `mw.dispatch` for the entire installation. `listen(app, url, workers=n)` allows up to n active matching connections. Extra connections wait for a slot. Each active connection has its own database session and at most one exchange in progress. Multiple sockets from separate worker processes allow CPU work to overlap. There is no shared in-memory workflow state.

The [dispatcher](../src/mz_workflows/runtime/dispatch.py) buffers owner names. It stops consuming new hints at twice the configured concurrency. Active workers can always return their keys, for a maximum of three times the configured concurrency in the local ready queue. This bound excludes driver and server buffers. Repeated hints for a queued owner coalesce. A hint during execution sets one dirty bit. Successful work, a racing hint or a lost worker requeues the owner, even if the SQL row is unchanged. A fresh lookup determines the next action. An idle lookup with no racing hint releases the key.

The writer excludes overlapping work on the same owner from pin through response. Different owners can evaluate their own pinned snapshots simultaneously. The final provider eligibility read and reservation append are serialized across owners, as is settlement. No provider network wait holds that lock. Shared commit identities and budgets stay in SQL. A disconnect does not itself imply failure of a reserved operation. A worker failure can leave an unacknowledged external operation in progress. Worker count bounds local exchanges, not the lifetime of remote work.

Maintenance closes entry to new steps and waits for the current steps to exit. Connections must use the same database address and event loop. Multiple runtime processes would bypass exclusion. The [parallel tests](../tests/engine/test_parallel.py) cover provider overlap, pin replacement, recovery, shared admission and cleanup.

## Incremental ranges

The manifest includes the transition name and the state and input schemas for each registered callable. Change the build ID when its behavior changes. A `$span` lookup uses the ordinary scoped node key. Its canonical arguments encode the enclosing callable, transition, path, loop name, initial state, inputs, nesting depth, start, nominal width and incoming state. The path of a nested loop includes its parent seed and position. The driver contributes only the explicit values passed to the loop. A helper scope includes its arguments.

A successful answer contains a stop bit, actual exclusive end and typed outgoing state. Top-level ranges have widths 1, 1, 2, 4 and so on. A parent divides evenly. The right half starts at the left end with exactly the outgoing state, and exists only after a full left continuation. A stop can shorten the range. A suspended trace has no boundary. The runtime verifies these rules on the ordered child references, including the binding to each caller, before recording any part of a batch.

A hit returns a handle and the boundary. No skipped trace travels to the worker. On a miss, `Found.cold` grants discovery across that seed only when the indexed seed set proves it absent at this pin. Otherwise every new question checks for an exact hit. The worker returns local nodes in postorder. `Trace.gap` records the first unfinished question when the transition budget runs out. It has no slots, result or authority to publish.

`serve(app, url, batch_size=128)` allows up to 1,024 transitions per batch. Choose zero to drive misses individually. A directly requested leaf always runs. This limit counts transitions, not bytes. Keep individual facts below the statement limit and each frame under 8 MiB. The writer splits large batches across statements in one transaction. Losing the pin discards the private batch.

Materialize follows the first invalid slot, selects matching halves through `span_plan` and repairs equal boundaries with new evidence. The writer copies references along the changed path. Only the active path may request missing provider answers. A suspension retains the previous standing declarations until a complete decision replaces them. Reuse includes the latest and standing graphs and fresh work recorded against the current attempt. Maintenance retires unreferenced headers with their proofs.

## Suspensions

A workflow and its transitions can declare actions or sleep. A future `deadline_ms` ends the trace and allows publication. A temporal filter marks that trace stale when Materialize time reaches the deadline. An expired deadline returns immediately on replay. Equal-answer repairs carry the root's declarations, receipt bindings and deadline forward.

For an await, `Fetch.effects` names exact action and payload pairs. The runtime recomputes the resource keys from the registered capabilities. It reads indexed `effect_results` at the invocation pin. `Values.answers` supplies a handle for each request in order, with a typed result, a refusal, or neither for a missing outcome. An encoded JSON null counts as success.

The runtime checks each receipt slot against its supplying operation and an earlier matching declaration. A suspended trace lists only handles with missing outcomes in `waits`. SQL admits pending requests while all earlier evidence holds. A partial completion retracts its own demand. The last completion wakes the caller at a new timestamp. `ctx.all` uses these same messages. A changed guard can discard the entire wait.

## Observations and seals

`Fetch.observations` carries the callable name and canonical arguments. The runtime checks the caller's capabilities and derives a fingerprint over build, owner, callable, version and arguments. Tenant, access scope and provider configuration that affect the answer belong in that identity. Bind them through the owner and arguments and change the build or version when code or settings change.

`Values.observations` supplies invocation-local handles. A consumed answer becomes an ordered dependency on its exact value or failure. A cold handle enters `Trace.missing`. The same trace can have missing action receipts. The last available answer in the combined wait set wakes the caller. An expired consumed answer immediately blocks downstream work. Only the first affected point on an active path can request a refresh.

The runtime sends `Observe` outside the pin. The frame identifies the attempt, query, fingerprint and generation. The worker responds with `Outcome`. Before recording an answer the runtime checks indexed `needed_calls` again. A discarded answer still incurs the provider charge. A definitive observation failure remains cached for that fingerprint. Transient exhaustion uses a finite cooldown. Equal refresh restores validity without changing the witnessed value.

`Lookup.step` is available to a workflow and its transitions. A hit supplies an immutable answer. A miss gives the worker a proposal handle. The ordinary read-only evaluator supplies a matching completed helper as the last child. The trace suspends and the runtime checks the exact binding and fresh indexed `sealable` row before appending the seal. Re-entry reads just the seal. Its private edges and refresh demand can then disappear.

## Provider requests and recovery

The single writer checks indexed `provider_work` after closing the evaluation pin. Its final check authorizes the request conditional on the operation insert succeeding. An input change after that check can race delivery. The runtime sends `Act` only after a successful insert. The frame ID identifies one attempt. Every retry carries the same durable `Act.operation` ID and frozen payload. Provider frames carry no snapshot. Only a matching `Outcome` can close that operation. A response with an invalid schema cannot confirm a write.

`mw.operation_history` exposes the frozen request and any definitive answer. An operation without a definitive outcome stays in `mw.unresolved`, including when an insert acknowledgment is lost before sending. On reconnect, SQL excludes that resource from new admissions. A missing response cannot establish whether the provider acted. By default the runtime makes one attempt. A clean `retryable` refusal permits another attempt within the configured bound. After uncertainty, a retry also requires a provider guarantee that the same ID yields the original result. The window starts at the first reservation. SQL excludes retries at or beyond the last safe start time. A subsequent refusal cannot erase earlier uncertainty.

The first operation row reserves both the business charge and the first provider attempt. Further attempts and observations reserve only provider capacity. `Outcome.usage` settles the actual units. Without a report the full reservation stands through the window. `mw.capacity` exposes temporary blocks and impossible requests. A request larger than the entire limit gets a terminal error without dispatch. Cleanup has independent capacity. Changes to rolling use wake eligible requests via temporal filters.

To reconcile, stop the runtime, obtain an authoritative answer from the provider for that exact ID and use exclusive writer access. With a connection from `runtime.engine.connect`, call `await engine.resolve(db, app, operation_id, pb.Outcome(result=receipt_json), evidence=reference)`. Use `pb.Outcome(refusal=reason)` only when the provider definitively rules out the write. The runtime verifies the deployment, unresolved ID and result schema. The evidence reference is recorded with the answer. Restart to resume from the subscription snapshot.

## Maintenance

Use `runtime.maintenance.maintain(db, limit=128)` between work items in the single writer's event loop, or stop the writer before using the CLI. Each call acquires exclusive access against all active work items. A zero count ends a pass. The lock is local to the event loop. It cannot exclude a second process.

SQL keeps accepted and published heads separately when a timer owns declarations but has no new return. The latest attempt, remaining heads and demanded replacements retain their child closures. Before removing a proof, maintenance marks it unavailable for reuse. It deletes outgoing references before payloads and resumes interrupted batches from those markers. It also keeps live charges, pending retries, seals, permanent commitments and current answer generations. There is no audit TTL for these identities.

Regenerate the bindings and fixtures with `scripts/gen_proto.sh`, `uv run python -m tests.protocol.vectors` and `uv run python -m tests.protocol.fixtures`. The [previous wire protocol](https://github.com/sjwiesman/mz-agents/blob/9372e89/docs/protocol.md) is historical.
