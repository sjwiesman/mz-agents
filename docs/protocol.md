# Pinned function evaluation

The [protobuf contract](../proto/mz_workflows/protocol/runtime.proto) runs over binary WebSocket frames at `/connect`. One runtime serializes all admissions for an installed build. One active connection has one invocation in flight. The runtime caps frames at 8 MiB and defaults to a 30 second timeout per work item. Reconnect a matching worker to resume from the subscription snapshot.

1. The worker sends a manifest digest in `Hello`. It covers the explicit build ID, schemas, inputs, capabilities and codec version. It does not authenticate the worker.
2. The runtime subscribes to the indexed `mw.dispatch` view combining graph work and eligible operations. Every positive diff is a hint. A fresh strict serializable read-only transaction reads that owner's current work and timestamp together. Repairs, departures and publication require no Python function.
3. `Invoke` contains the owner, function and serialized arguments. Every subsequent frame must repeat its invocation ID and `read_at`. Each unknown read asks for `Fetch`. `Values` distinguishes a missing key, a typed JSON payload (including `null`) and a blocked input. The worker re-enters the function as its map grows. The runtime uses the same open transaction throughout.
4. `Lookup` requests the exact scoped helper call. A `Found` hit supplies an opaque invocation-local reference and value. A miss permits inline evaluation and an ordered child trace. The worker can retain those private traces during retries at this pin.
5. `RoundResult` supplies child traces before parents. Slots name a supplied read, cached child, preceding local trace, action declaration or consumed receipt. The runtime checks callable permissions, argument and result encodings, reachability, ordering and suspension. It reconstructs witness bytes from its own ledger. The driver is a mandatory witness. An unavailable input records an incomplete path, including any enclosing callers, and SQL wakes it when ready.
6. After closing the read transaction, the runtime appends immutable facts in a separate transaction. A child result can trigger a proof repair or a caller invocation. Acceptance requires a fresh indexed eligibility check. Its logical decision point is that read, conditional on the append succeeding. An input change after that point can make the output immediately stale. A separate status relation propagates invalidity through producers without a circular definition of the published values.
7. On pin loss the worker discards private state. A fresh connection subscribes to outstanding work. An invalid frame or failed function ends the worker session. There is no durable failure policy, retry scheduler, concurrent writer fencing or garbage collection in this stage.

Functions use Pydantic schemas and strict JSON decoding. Only deterministic, round-trippable typed values are supported. Input projection columns are named by model field. Use exact representations for money and keep keys in one text domain. A build owns its database. There is no migration or protocol negotiation.

## Suspensions

Only workflow roots can declare actions or sleep. A future `deadline_ms` ends the trace and allows publication. A temporal filter marks that trace stale when Materialize time reaches the deadline. An expired deadline returns immediately on replay. Equal-answer repairs carry the root's declarations, receipt bindings and deadline forward.

For an await, `Fetch.effects` names exact action and payload pairs. The runtime recomputes the resource keys from the registered capabilities. It reads indexed `effect_results` at the invocation pin. `Values.answers` supplies a handle for each request in order, with a typed result, a refusal, or neither for a missing outcome. An encoded JSON null counts as success.

The runtime checks each receipt slot against its supplying operation and an earlier matching declaration. A suspended trace lists only handles with missing outcomes in `waits`. SQL admits pending requests while all earlier evidence holds. A partial completion retracts its own demand. The last completion wakes the caller at a new timestamp. `ctx.all` uses these same messages. A changed guard can discard the entire wait.

## Provider requests and recovery

The single writer checks indexed `eligible` after closing the evaluation pin. Its final check authorizes the request conditional on the operation insert succeeding. An input change after that check can race delivery. The runtime sends `Act` only after a successful insert. The frame ID is the durable operation ID and the frame carries no snapshot. Only a matching `Outcome` can close that operation. A response with an invalid schema cannot confirm a write.

`mw.operation_history` exposes the frozen request and any definitive answer. An operation without a definitive outcome stays in `mw.unresolved`, including when an insert acknowledgment is lost before sending. On reconnect, SQL excludes that resource from new admissions. A missing response cannot establish whether the provider acted. There is no automatic resend.

To reconcile, stop the runtime, obtain an authoritative answer from the provider for that exact ID and use exclusive writer access. With a connection from `runtime.engine.connect`, call `await engine.resolve(db, app, operation_id, pb.Outcome(result=receipt_json), evidence=reference)`. Use `pb.Outcome(refusal=reason)` only when the provider definitively rules out the write. The runtime verifies the deployment, unresolved ID and result schema. The evidence reference is recorded with the answer. Restart to resume from the subscription snapshot.

Regenerate the bindings and fixtures with `scripts/gen_proto.sh`, `uv run python -m tests.protocol.vectors` and `uv run python -m tests.protocol.fixtures`. The [previous wire protocol](https://github.com/sjwiesman/mz-agents/blob/9372e89/docs/protocol.md) is historical.
