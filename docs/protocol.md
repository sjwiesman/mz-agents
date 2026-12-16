# Pinned function evaluation

The [protobuf contract](../proto/mz_workflows/protocol/runtime.proto) runs over binary WebSocket frames at `/connect`. Run one runtime per installation. Each active connection has one invocation in flight. The runtime caps frames at 8 MiB and defaults to a 30 second timeout per work item. The runtime assumes uninterrupted subscriptions and definitive provider replies.

1. The worker sends a manifest digest in `Hello`. It covers the explicit build ID, schemas, inputs, capabilities and codec version. It does not authenticate the worker.
2. The [bridge](../src/mz_workflows/ddir/bridge.py) subscribes to indexed `mw.input_rows` with a snapshot. A progress message closes the source timestamps below its frontier. DDIR assigns each available slot to one task at a closed epoch.
3. `Invoke` contains the owner, function and serialized arguments. Every subsequent frame must repeat its invocation ID and `read_at`. Each unknown read asks for `Fetch`. `Values` distinguishes a missing key, a typed JSON payload (including `null`) and a blocked input. A worker parks the current invocation in a greenlet during each exchange. The answer resumes the same Python stack, even inside a synchronous keyed read. The assignment epoch pins every lookup. The worker sees the corresponding Materialize time in milliseconds.
4. `Lookup` requests the exact scoped helper call. A `Found` hit supplies an opaque invocation-local reference and value. A miss permits inline evaluation and an ordered child trace. The worker can retain those private traces during retries at this pin.
5. `RoundResult` supplies child traces before parents. Slots name a supplied read, cached child, preceding local trace, action declaration, consumed receipt, sealed value or observation. The runtime checks callable permissions, argument and result encodings, reachability, ordering and suspension. It reconstructs witness bytes from its own ledger. The driver is a mandatory witness. An unavailable input records an incomplete path, including any enclosing callers, and DDIR wakes it when ready.
6. The runtime submits one blind proposal with the evidence, child references and any new root. The DDIR resolver decides which proposals survive. The graph continuously checks external witnesses, including changed values, readiness and absences. A winning proof can already be stale. Only a current, unambiguous proof produces a row in the indexed materialized view `mw.workflow_outputs`.

Functions use Pydantic schemas and strict JSON decoding. Only deterministic, round-trippable typed values are supported. Input projection columns are named by model field. Use exact representations for money and keep keys in one text domain. A build owns its database. There is no migration or protocol negotiation.

## Worker concurrency

The [pump](../src/mz_workflows/ddir/engine.py) accepts concurrent worker replies and waits for source progress through their arrival barrier. Lookup history stays available through the oldest outstanding assignment. Workers have no database connection. A later epoch incorporates their replies.

In each batch, ticket zero advances guarded source revisions. Positive tickets follow reply order. The [resolver](../src/mz_workflows/ddir/resolver.ddp) checks the version bounds on every access against the prior heads and earlier winning tickets. A losing proposal writes nothing. A surviving proof still needs valid live evidence. The scheduler can run independent owners and provider calls in parallel.

## Final returns

The manifest records each synchronous decision, its output cardinality and any `Current` requirement. The only completed decision trace is one root with `Trace.finalized`, a present typed result and read slots covering every supplied handle. A blocked fetch can instead suspend a root without the marker. The same graph machinery wakes that root on readiness. Other workflows cannot send the marker. Worker code remains trusted for the actual computation, including positional correspondence between each input and its result.

The [writer](../src/mz_workflows/runtime/cycle.py) takes identities from the pinned driver. Each page must have 1 through the declared limit of distinct keyed records and one result for each. The writer emits a single blind ticket for all `final` writes. It includes read conflicts for the driver and every fetched key, including absence, plus source readiness. The input guard key is the character length of the source, a colon, the source and the row key. The [source projection](../src/mz_workflows/ddir/admission.py) advances revisions for every relevant change, including deletions. Direct reads of a decision use a separate terminal namespace. A negative read conflicts with a publication earlier in the same batch.

Each proposed key must be free. [Finals](../src/mz_workflows/ddir/finals.ddp) checks overlaps between tickets before pricing the winners. Pages bind all their keys together. A held or permanent key suppresses new work. Only terminal results appear in `mw.final_outputs`. A direct `ctx.rows(decision)` read sees terminal values at the assignment epoch. The SDK registers indexed `.pending` and `.results` projections for declared consumers. These flow back through the source subscription, so they may arrive later.

## Resource claims and conditional results

A single decision can register a synchronous policy over its typed driver. The [runtime](../src/mz_workflows/runtime/accounting.py) derives each partition's gross requirements and signed change from the pinned request. All three stages use the [same fit rule](../src/mz_workflows/ddir/fit.ddp). Decisions bind first, local operations follow, then provider jobs compete for remaining room. A shortage binds the fallback without charges. A missing limit parks the request.

A `Trace.review` supplies the registered response source and encoded `on_rejected` result. An optional deadline carries either `expires_at_ms` (absolute UTC) or `expires_after_ms` (a positive duration) paired with `on_expired`. The SDK rounds up to milliseconds. The runtime checks all alternatives against the decision's output schema, including JSON null. A review guarded by `Current` must also supply `on_superseded`.

The [dataflow](../src/mz_workflows/ddir/finals.ddp) fixes a relative deadline when the request first wins. The inbox exposes `review_id` and nullable `expires_at_ms`. At each closed source timestamp DDIR resolves due reviews first. An absolute deadline already reached binds the expiry result without reserving anything. A unique, ready response keyed by review ID and source selects approval or rejection through the boolean `approved` field. A response at the deadline loses. The winning response is retained as evidence. Acceptance converts the gross hold to net units and starts any rolling window. Rejection, expiry and supersession return the units immediately.

For `Current`, the runtime derives the producer owner and encoded value from the driver. [Authority](../src/mz_workflows/ddir/authority.ddp) checks the live graph at dispatch, binding and review. A pending review retains its original basis. An approval during repair must still be present when the exact answer becomes current again. An explicit release works during repair. A changed answer or confirmed producer withdrawal selects the reserved `superseded` branch. The same resolution closes the watch and the hold. A terminal result never reopens.

## Incremental ranges

The manifest includes the transition name and the state and input schemas for each registered callable. Change the build ID when its behavior changes. A `$span` lookup uses the ordinary scoped node key. Its canonical arguments encode the enclosing callable, transition, path, loop name, initial state, inputs, nesting depth, start, nominal width and incoming state. The path of a nested loop includes its parent seed and position. The driver contributes only the explicit values passed to the loop. A helper scope includes its arguments.

A successful answer contains a stop bit, actual exclusive end and typed outgoing state. Top-level ranges have widths 1, 1, 2, 4 and so on. A parent divides evenly. The right half starts at the left end with exactly the outgoing state, and exists only after a full left continuation. A stop can shorten the range. A suspended trace has no boundary. The runtime verifies these rules on the ordered child references, including the binding to each caller, before recording any part of a batch.

A hit returns a handle and the boundary. No skipped trace travels to the worker. On a miss, `Found.cold` grants discovery across that seed only when the indexed seed set proves it absent at this pin. Otherwise every new question checks for an exact hit. The worker returns local nodes in postorder. `Trace.gap` records the first unfinished question when the transition batch is full. It has no slots, result or authority to publish.

`serve(app, url, batch_size=128)` allows up to 1,024 transitions per batch. Choose zero to drive misses individually. A directly requested leaf always runs. This limit counts transitions, not bytes. Keep individual facts below the statement limit and each frame under 8 MiB. The writer splits large batches across statements in one transaction. Losing the pin discards the private batch.

[Nodes](../src/mz_workflows/ddir/nodes.ddp) retains the reachable proof graph. Each ordered call edge records the child question and the exact answer consumed. A changed leaf blocks dependent work. If the repaired leaf gives the same answer, [graph validation](../src/mz_workflows/ddir/graph.ddp) restores its callers without asking the worker to repeat them. Detached suffixes may need to run again.

## Suspensions

A workflow and its transitions can declare actions or sleep. A future `deadline_ms` ends the trace and allows publication. A temporal filter marks that trace stale when Materialize time reaches the deadline. An expired deadline returns immediately on replay. Equal-answer repairs carry the root's declarations, receipt bindings and deadline forward.

For an await, `Fetch.effects` carries the exact declaration including action, payload, lifecycle and optional `promote_after_ms`. The manifest grants maintain and commit separately. Timed promotion requires both grants. The runtime recomputes the resource keys from the registered capabilities. It reads indexed `effect_results` at the invocation pin. `Values.answers` supplies a handle for each request in order, with a typed result, a refusal, or neither for a missing outcome. An encoded JSON null counts as success.

The runtime checks each receipt slot against its supplying operation and an earlier matching declaration. A suspended trace lists only handles with missing outcomes in `waits`. DDIR admits pending requests while all earlier evidence holds. A partial completion retracts its own demand. The last completion wakes the caller at a new timestamp. `ctx.all` uses these same messages. A changed guard can discard the entire wait.

A refused maintain is scoped to its owner and target until a successful resource change. A temporary receipt is visible only to a matching maintain by its owner. A permanent receipt satisfies either lifecycle for any owner with the same target. The indexed fetch and pending-node join use the same reader and lifecycle constraints. A receipt handle binds the full declaration, so a hold handle cannot certify a commit.

For a saga's own forward commit, `Answer.acquired_operation` identifies the confirmed operation. The SDK builds a reverse stack from the original target and exact encoded receipt. Compensation grants identify the functions that require sequential verification. A compensation is an internal commit keyed by the forward ID. The runtime validates the order, target, receipt and refusal against the invocation's answers before admitting the proof. Ordinary workflows have no compensation capability.

## Observations and seals

`Fetch.observations` carries the callable name and canonical arguments. The runtime checks the caller's capabilities and derives a fingerprint over build, owner, callable, version and arguments. Tenant, access scope and provider configuration that affect the answer belong in that identity. Bind them through the owner and arguments and change the build or version when code or settings change.

`Values.observations` supplies invocation-local handles. A consumed answer becomes an ordered dependency on its exact value or failure. A cold handle enters `Trace.missing`. The same trace can have missing action receipts. The last available answer in the combined wait set wakes the caller. An expired consumed answer immediately blocks downstream work. Only the first affected point on an active path can request a refresh.

An authorized reservation sends `Observe` outside the pin. Its native epoch identifies the generation. A definitive answer is cached under its exact fingerprint even if the caller has moved on. Equal refresh restores validity without changing the witnessed value. A definitive observation failure remains cached for that fingerprint.

`Lookup.step` is available to a workflow and its transitions. A hit supplies an immutable answer. A miss gives the worker a proposal handle. The ordinary read-only evaluator supplies a matching completed helper as the last child. The trace suspends and the graph checks the binding and seals the valid answer in the same cut. Once the seal settles, its terminal call no longer depends on the helper. Re-entry can consume the frozen answer while that helper is stale. An earlier guard or a separate live call to the same helper still takes precedence.

## Allocation actions

The manifest identifies local actions and capacity fields. A limit revision carries the supply and its positive integer unit price together. An omitted price field and a sampled quantity both use price 1. An invalid configured price makes the limit unavailable. An allocation uses ordinary action declarations and receipt handles. Its arguments cross the WebSocket in the same typed payload as a provider target. The runtime verifies the grant, applies the registered allocation function, and combines positive quantities by capacity and partition. The worker supplies no adjustment or refund. A quantity observable returns only the current balance requested by the runtime.

A [local operation](../src/mz_workflows/ddir/operations.ddp) settles inside the dataflow. The accepted proof and prior receipt identify the replacement or release. Only a positive increase needs headroom. The receipt enters the next epoch before another source update. A promotion preserves the original receipt and units. An undo derives the released units from the prior placement.

### Sampling remaining capacity

A sampled capacity registers a quantity observable and an explicit allocation to provider binding in the manifest. The binding authorizes matching by action, business key and exact encoded target. Only a permanent local acquisition or promotion enables the corresponding provider commit. The workflow must declare both. A held target alone grants no permission to deliver.

[Sampling](../src/mz_workflows/ddir/samples.ddp) hides supply while a purchase is in flight. A usable count must start after every purchase it retires. Overlap invalidates the entire count. A fresh sample replaces the limit and removes the covered charges together. The permanent purchase keys survive.

## Provider requests and settlement

[Offers](../src/mz_workflows/ddir/providers.ddp) compare live declarations with settled resources. [Dispatch](../src/mz_workflows/ddir/dispatch.ddp) prices the exact owner, resource and target. Only an assignment reserves the entire claim vector. The slot and epoch identify that reservation until the worker returns.

Immediately before sending, the runtime checks the offer at a fresh source cut. If authority has changed, the skipped call releases all claims. The provider receives an `Act` or `Observe` frame only after authorization. Later input changes can trigger reconciliation.

A definitive receipt or refusal settles the original assignment. A single optional usage value settles the measured claim. Other consumption settles in full and temporary holds disappear. A late placement can be cleared using its exact receipt. A skipped commit leaves the business identity available. A definitive answer binds it permanently.

Steps seal during graph evaluation. An exact promotion copies the existing receipt without contacting a worker provider or incurring another charge.

The action and business key identify a shared effect. Its holder can promote it through an explicit commit or a due `promote_after_ms` deadline. A changed decision can still win before promotion is authorized.

[Resource accounting](../src/mz_workflows/ddir/resources.ddp) retains open reservations until their assignment settles. Timed consumption leaves the balance at settlement time plus the window. An idle timer advances expiry even without new orders. Cleanup has an independent pool. There is no cumulative spending counter.

An invalid frame, provider overrun or nondefinitive reply is an experiment failure. The runtime has no retry, failover, migration or subscription recovery protocol. The worker wire format still distinguishes unknown and retryable replies. Do not use them to authorize another delivery.

## Maintenance

Run one `mz-workflows maintain` at a time. [Maintenance](../src/mz_workflows/runtime/maintenance.py) reads obsolete mirror versions from an indexed view. It retracts full rows with `mz_catalog.repeat_row(-1)` when enabled and otherwise deletes by mirror identity. Never replay a blind retraction. Permanent decision keys and active resource balances live in DDIR for the duration of the installation.
