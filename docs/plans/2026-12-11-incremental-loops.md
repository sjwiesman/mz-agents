# Incremental loops and agent replay

Design proposal for mz-workflows · 11 December 2026 · baseline `6cd281e`

> A loop pays for the information it adds, the state it changes, and the history it explicitly consumes. Previously completed iterations should impose no recurring processing cost unless a dependency changes.

**Build the native agent harness on the public loop primitive.** Keep the existing sealed iterator and add an awaitable form with an explicit transition function. Both use the same state, scope, snapshot and persistence machinery. A completed reactive transition can be reused, invalidated or replaced. Only a seal makes a decision permanent. Incremental agent replay is a release requirement, including for long decisions.

This document specifies the proposed behavior, storage, algorithms, migration, test fixtures and release gates. All paths are relative to the repository root. All new names, thresholds and wire fields below are design choices. The snippets illustrate the target API and algorithms. They are not standalone applications.

### Reading guide

| Task | Sections |
| --- | --- |
| Understand the expected behavior | [Worked example and cost contract](#1-what-success-looks-like) · [SDK contract](#2-execution-contract) |
| Implement replay | [Reuse algorithm](#3-reuse-algorithm) · [Storage and transport](#4-storage-and-transport) |
| Build an agent | [State, history and prompts](#5-state-history-and-prompts) · [Native agent implementation](#6-native-agent-implementation) |
| Optimize the engines safely | [Seals and events](#7-remove-history-scans-from-the-sealed-path) · [Recovery and rollout](#8-publication-retention-and-operations) |
| Split the work and verify it | [Implementation sequence](#9-implementation-sequence) · [Validation](#10-validation-specification) · [Commands](#reproduction-commands) · [Definition of done](#11-definition-of-done) |

**First executable milestone.** Implement the 13-transition fixture in section 10 with a local cold evaluator and an in-memory forest. Require the exact dirty-index sets before touching SQL. Next, pause after callback 5, mutate its input before recording and demonstrate a failed recheck. These two traces distinguish reuse from permanent sealing and exercise the race that could otherwise admit a stale effect.

## 1. What success looks like

A conversation has one sealed outer iteration per incoming message. The model and its tools form a reactive loop inside the open iteration. Number iterations from zero. Suppose the third user message is being processed.

```text
each:messages:0      sealed, reply committed
each:messages:1      sealed, reply committed
each:messages:2      open
    0  ask model for next action       reusable
    1  look up purchase order          reusable
    2  ask model for next action       reusable
    3  read vendor status              depends on vendor/7/status
    4  ask model for final decision    waiting for an answer
    finalize                           declare selected effects in the outer scope
```

When the answer arrives, resume at 4. Do not execute 0 through 3, fetch their row values into the worker or hash their prompts. If the vendor status changes first, resume at 3. If 3 produces exactly the same continuation state, reuse the clean suffix, including an answered 4. If the prompt changes, ask only the new question. A late answer to the old question stays under its old fingerprint. It cannot authorize the new decision.

After the outer seal, changing the vendor cannot rewrite that reply. The next turn must still respect current permissions on historical content. In a standing agent without an outer seal the dependency on the vendor stays live after the decision returns.

### Cost contract

Use these symbols when profiling. N counts sealed outer iterations, H completed transitions of one open decision, W newly executed transitions, A bytes newly appended or replaced and R bytes explicitly read. Bound item size, work per transition and active concurrency when comparing lengths.

| Workload | Target |
| --- | --- |
| Append one fixed-size sealed iteration | Constant payload and history-independent result row counts, plus indexed lookup cost |
| Append to exact history | O(A) payload, bounded-size handles and amortized constant new sequence nodes per appended entry |
| Resume a clean reactive prefix | No work proportional to H. Allow O(log H) index metadata, one boundary state and the unfinished work |
| Dirty prefix with convergence | Visit affected dependency edges, O(log H) boundary metadata per changed region and W transitions. Never walk a clean suffix one transition at a time |
| N turns with bounded prompt, state, backlog and tools | Linear payload storage and transfer, apart from index metadata and identifiers. No historical array per turn |
| Full prompt or explicit full history | Charge O(R) per consumption. Sending every prefix to a model still costs quadratic total input |
| Finish, abandon, archive, undo, global permission revocation | Charge for the records actually retired, invalidated or changed. Measure separately from steady-state append |

A large ordinary JSON value assigned afresh is a whole replacement. Arbitrary Python lists lack an append-only guarantee. Keep their validation behavior. A run that actually enumerates every previous message or redeclares every proposed action pays for that work. Never silently truncate history to meet a budget.

### Baseline and regression evidence

In `src/mz_workflows/`, both close methods in `sdk/_loops.py` serialize the whole state. `runtime/invoker.py` records the scope output and the preceding checkpoint by value. `runtime/sealer.py` writes the output again. `runtime/sql/views/06_operations.sql` pins sealing runs, and `runtime/sql/maintenance.sql` moves history to archive tables. Recorded model requests contain whole prompts. A transcript growing by B bytes per iteration therefore costs B × N(N+1)/2 bytes **per stream of complete prefixes**. Batching changes the number of checkpoint reads but still produces every completed scope output.

These are diagnostic measurements on the baseline SDK and Python store with scripted answers, no running database or provider. Use them to reproduce the shape, never as latency requirements.

| Probe | Smaller | Larger |
| --- | ---: | ---: |
| 256 then 512 iterations in one invocation, fixed 128-byte string, total serialized loop outputs | 39,167 B | 78,335 B |
| Same loop, append one 128-byte string each time | 4,315,519 B | 17,216,255 B |
| 128 then 256 single-answer messages, 256 characters each way, total iteration outputs | 4,953,728 B | 19,737,856 B |
| Same chat, total request message arrays | 4,913,408 B | 19,657,216 B |
| 64 then 128 distinct six-character events, offset advances per event, ddir interned wire text | 413,921 B | 3,228,097 B |
| 16 then 32 model calls to reach structured output, SDK fingerprints including snapshot misses | 288 | 1,088 |

`tests/examples/test_cost.py` counts intent rows per message and per page. Its resident-byte check covers finished cases. Keep those checks and add live-case bytes, engine state and replay work. Counts alone miss growing values.

## 2. Execution contract

### Existing rules to preserve

- One runtime owns the engine. Serialize recording per case. A worker is stateless across invocations. A body runs from the top against one pinned snapshot. Missing keys end an attempt, the runtime fetches them at the same instant and the worker tries again. A fresh snapshot discards every previous authorization to reuse work.
- A **premise** is a key and its observed value, including absence. The engine invalidates a current run when a live premise changes. A **peek** alone never invalidates. While pending, peeks hold at their previous values unless a premise in their scope or a descendant moves. Progress on a waited key, sealing a completed scope and reads inside subsequently sealed scopes are excluded. A peek promoted to a premise must be reconciled with the snapshot.
- A done run or accepted timed wait advances the case's base. Pending and failed runs preserve earlier ownership back to that base. Only the latest eligible decision can admit new work. A sealed scope owns the declarations made by its sealing run while reached. A commit remains committed. Automatic compensation can void scope generations. An explicit undo follows existing rules.
- A seal is final for its identity. Keep its run and logical output. Validate reads before acceptance, sealing, exposing approvals and sending effects. Retain existing gate, settle, idempotency, conflict, budget and retry semantics. Engine writes are inserts. Only maintenance deletes durable records selected by eligibility views.
- The numerical identity of an observation, approval, action, obligation or effect must be exactly what a full execution of the same workflow produces. The comparison oracle is always a fresh execution against the **same** snapshot, timers, held peeks, recorded answers, code and external inputs.

### Public Python API

Keep these calls source compatible. Their behavior remains sealed.

```python
async def iterate(ctx):
    pages = ctx.loop("pages", init=Cursor())
    async for page in pages:
        page.state = await next_page(ctx, page.state)
        if page.state.finished:
            page.stop()

    messages = ctx.each("messages", ctx.events("message"), init=Chat())
```

Add a keyword-only overload. The presence of a transition supplies the computation that can be skipped. Plain iterator bodies cannot safely be skipped because they can mutate surrounding Python variables.

```python
# Proposed signatures. Export Continue, Stop, ReplayCtx and History from mz_workflows.
def loop(self, name: str, *, init: S, inputs: I,
         transition: Callable[[ReplayCtx, int, S, I],
                              Awaitable[Continue[S] | Stop[S]]]) -> Pending[S]: ...

@dataclass(frozen=True)
class Continue(Generic[S]):
    state: S

@dataclass(frozen=True)
class Stop(Generic[S]):
    state: S
```

`await ctx.loop(..., transition=...)` returns the state in the first `Stop`. The callback receives a zero-based index, an isolated decoded state, and isolated immutable-by-contract inputs. It must return exactly one of the two results. Use the existing dataclass or Pydantic decoding rules for typed states and a tagged codec for persistent values in section 5. A wrong type, duplicated name in one parent, or unawaited loop is a `UsageError`. No automatic limit on arbitrary workflows. Agent `max_turns` continues to count model calls.

```python
@dataclass(frozen=True)
class Review:
    cents: int = 0
    eligible: bool = False
    pay: bool = False

async def review(r, i, state, invoice_id):
    if i == 0:
        amount = r.rows(invoices, fields=("cents",))[invoice_id].cents
        return Continue(Review(cents=amount))
    if i == 1:
        active = r.rows(vendors, fields=("active",))["v7"].active
        return Continue(Review(state.cents, active))
    return Stop(Review(state.cents, state.eligible, state.eligible and state.cents < 5000))

async def decide(ctx, invoice_id):
    decision = await ctx.loop("review", init=Review(), inputs=invoice_id, transition=review)
    if decision.pay:
        ctx.commit(pay, Payment(invoice_id=invoice_id, cents=decision.cents))
```

**Purity boundary.** A transition is a deterministic function of its arguments, versioned code and recorded reads. Pass dynamic bindings explicitly, including row-derived configuration. No mutable captures, process state, network, random numbers, direct clock, mutation of inputs, or effects through a captured outer context. Use registered module functions or static methods with a stable module-qualified identity. Reject bound instances, lambdas and closures in the public overload. The manifest build must cover callback code and dependencies. Python cannot prove purity. Provide a debug double-execution check and document the contract as for workflow bodies.

`ReplayCtx` exposes case identity, `rows`, `observe`, `approval`, `all`, nested reactive `loop` and structured logging. Expose `peek` through rows. Reads use the same underlying round. Enforce restrictions on the round itself so using the outer `Ctx` cannot bypass them. Reject direct declarations, child creation, explicit undo, keep, timers outside supported timeouts, first, end, sealed children and reads of untracked time inside a public transition. Use state to return proposals and declare in the caller. Keep checks and handlers ineligible. Section 6 specifies the compatibility path for existing arbitrary agent tools.

### Identity and nesting

Separate **where a decision is owned** from **where computation was reused**.

| Identifier | Definition |
| --- | --- |
| Owner | Existing sealing scope path or the body, represented by null. Keep the full generation-qualified path |
| Path | Typed list of parent replay names and transition indexes, followed by this loop name. Never concatenate raw user strings |
| Loop instance | Workflow, actual case ID including stay, case incarnation, owner, path |
| Seed | Exact encoding of loop instance, code version, build, transition identity, state schema version, initial state and explicit inputs |
| Transition position | Seed and zero-based index. The incoming state must also match before reuse |

Allocate a fresh case incarnation on creation or reuse of an archived ID. Store it with the start or first case record. For derived cases assign once under the per-case writer lock before the first replay record. Keep it stable across restarts. Do not put it in existing external fingerprints.

Allow reactive loops inside a body, step, sealed iterator or reactive transition. Scope uniqueness for reactive calls is per owner and parent path. Preserve the existing top-level restriction for sealed iterators. A child in a reactive parent contributes a dependency on the child's completed computation. A sealing parent freezes all descendant work through the normal scope rules. Never add a reactive transition to `scopes_done`, `loop_seals`, `reached` or the set of independently sealable scopes. Never change `rnd.scope` or increment the automatic-undo generation solely to record a reactive frame. Keep observation and approval scopes exactly as before.

Implement an additional replay stack on `sdk/_round.py`, independent of the scope stack. Add a `Pending` subclass in `sdk/_pending.py` that calls the synchronous coroutine driver `drive` for each transition. Preserve `NeedKeys`, `Suspend`, `Unhold`, `NoDecision` and error propagation. Always pop the stack in `finally`. A fresh attempt starts with no Python objects shared with any earlier attempt.

## 3. Reuse algorithm

The unit of reuse is a completed transition. Save its **complete continuation**, including pending proposals, permission provenance, usage and control state. Equality of visible text alone never proves convergence.

### Immutable blocks and active roots

Store a sequence as a forest of adjacent power-of-two blocks. A leaf covers [i, i+1). A parent combines adjacent equal-size, aligned blocks. Store interval, first input reference, last output reference and last stop bit on every block. Combine only when the left output equals the right input and the left does not stop. A forest covering [0, n) has at most one root per set bit of n. Append a leaf and combine equal-size rightmost roots as in binary addition. For n straight appends there are fewer than 2n distinct blocks. Prefix/suffix splits descend only the boundary paths. Use the same append algorithm for a reused aligned subtree, sharing its children. Coalesce adjacent siblings after splitting.

Maintain two disjoint sets of ranges per loop in the latest recorded execution.

1. **Used** covers exactly the completed prefix this execution consumed. A stopped loop ends with its sole stop. A waiting loop has no stop in this prefix.
2. **Candidate** covers old continuation ranges after the boundary, retained only to attempt convergence. They may be discontinuous. They have no effect on the current decision. Keep at most the most recent old branch per position. Split at overwritten boundaries and drop candidates beyond a new stop.

For example, a saved 13-step loop has roots [0,8), [8,12), [12,13). If leaf 5 is dirty, reuse [0,4) and [4,5). Execute 5. With equal output and clean remaining reads, splice [6,8), [8,12), [12,13) without opening their leaves. If 5 waits, save [0,5) as used, the old 5 and suffix as candidates, and its ordinary open reads. On the next attempt, 5 must pass the same input and validity checks as any candidate.

### Finding invalid ranges

- Each reusable leaf owns the exact values of its direct premises. Capture them at each read **before** round-wide key deduplication. Record an absent bit separately from JSON null. A row read of one field depends on that field. An absent lookup must invalidate when it appears. An observation depends on its result key, including error status. Include every child execution as an edge. A leaf with no reads is valid for matching inputs.
- Maintain `bad_leaf` by joining indexed dependencies to current values and comparing with the same equality as ordinary rollback. Missing cached data is corruption. An absent value that still matches an absent premise is valid. A changed value that returns to its previous value can become valid again.
- Propagate a mismatch up child-to-parent edges with set semantics. The result `bad_block(block_id, first_bad_index)` names the least invalid position within a block. For a dirty nested loop use the containing transition's index. A clean subtree has no row. Compute with an incremental recursive union or per-level reductions on the balanced tree. Index by child and by block. No chronological traversal from a leaf to every later iteration.
- Use a separate `must_execute` bit on a block containing a transition whose behavior must be re-emitted each run. Descend through it when attempting reuse. It never makes a recorded run invalid by itself.
- Keep checks for candidate-only blocks passive. They may watch values for cache validation but can never drive `due`, expiry refresh, approvals, ownership, settlement or effects. When passive values are unavailable, treat the block as a cache miss. Never infer absence from a missing demand-driven row.
- Keep root membership separate from the DAG edges. Replacing a run ID for the same prefix must not duplicate its leaves. Keep the set of watched blocks keyed by block ID, independent of run ID, and reduce before joining downstream. Incremental propagation on append touches new blocks and changed roots. Measure actual arrangement deltas to catch a plan that expands each run across every leaf.

### Reference algorithm

```text
evaluate(seed, init, owner, path):
    old = load latest compatible forest and its validation at read_at
    i, state, used = 0, init, empty
    while true:
        b = largest clean, skippable aligned old block beginning at i
            with this seed, owner, path and input equal to state
        if b exists:
            attach b to used with its snapshot authorization
            i, state = b.end, resolve_boundary(b.output)
            if b.stopped: finish(used, no candidates) and return state
            continue

        begin a fresh capture at i with isolated state and inputs
        try:
            result = drive(transition(replay_ctx, i, state, inputs))
        except NeedKeys or Unhold:
            discard the attempt and propagate
        except Suspend or error:
            preserve completed used roots and remaining old candidates
            emit all unfinished reads, waits and allowed requests as usual
            propagate with the normal status rules
        leaf = finish_capture(i, state, result, reads, child_roots)
        append leaf to used and supersede old position i
        i, state = i + 1, result.state
        if result is Stop: finish(used, no candidates) and return state
```

Implement `largest clean` by walking the ordered root cover once, descending a mismatching, dirty or forced block only along the next needed boundary. A block with a different input may contain a reusable suffix. Recheck following boundaries after each recomputation. Skip a maximal clean range using only its end state. Keep intermediate boundary references opaque. Fetch the actual value only before a callback or return. A new seed starts empty. Never splice at a different index, across owner generations or across code builds. Never reuse past a stop.

A fresh snapshot after a canceled invocation must reauthorize all reused ranges. Within a single pinned invocation, completed pure attempts may be memoized by the same rules in worker memory. Cache immutable encoded values only. Drop them on unhold, cancellation, restart or a new invocation ID. Miss retries must neither append twice nor lose reads.

### State machine at the durable boundary

| Input | Durable result | Next invocation |
| --- | --- | --- |
| Fetch miss or unhold | Nothing from this attempt | Retry under the same pin with more keys or revised holds |
| Wait after a completed prefix | Used roots, passive old suffix, open ordinary intents, unresolved requests and deadlines in one pending run | Revalidate prefix and execute the first unfinished transition |
| Callback fails | Failed-run evidence including consumed premises. Keep completed prefix evidence for invalidation. No new outward declaration | Resume only from proven clean completed leaves. Execute the failing position again |
| Stop | Used roots with stop and normal caller emissions. No independent seal | Reuse through stop if valid, then run the caller again |
| Callback omitted by caller | No current use for that path | Old roots do not affect validity. The ordinary accepted-run omission rule controls withdrawals |
| Owner sealed or voided | Normal scope seal or void facts. Dependency ownership follows ordinary rules | Skip the sealed owner or enter its next eligible generation |
| Worker loss before record | Nothing new | Recover only previously committed roots and recorded answers |

A partial transition can itself depend on a stopped child. Capture a child root even if its parent has no completed leaf yet. On parent completion replace the partial reference with an edge to the same child root, without changing the child's logical reads. A child that failed and was caught makes the containing leaf forced. When an error becomes a model-visible answer, preserve its result dependency.

### What can be skipped

| Behavior in the transition | Required handling |
| --- | --- |
| Tracked row reads, absent reads, answered untimed observations | Persist direct dependencies and allow reuse. The runtime already stores the request for an answered call |
| Missing result, pending approval or missing key | The transition is unfinished. Emit ordinary reads and wait metadata. Do not make a completed leaf |
| Peek, approval, timeout race, explicit log or other operation with a per-run emission | Force this leaf on each invocation. Keep its inputs, outputs and ordinary intents. Skip clean neighbors when the full continuation matches |
| Nested reactive loop | A completed parent links to used child roots. Propagate both dirty and forced bits. A partial child is still used by the unfinished frame |
| Exception caught by the caller | Preserve the reads made up to the exception. Do not cache the exceptional transition. Keep ordinary caller control flow |
| Uncaught error | Persist only the normal failed-run reads and diagnostics plus references needed for those reads. Publish no new actions, calls, approvals, scope completions or successful stop |
| Limit with no decision | Use existing `NoDecision` and `ctx.keep()` behavior. Keep the real dependency set and discard provisional proposals |

A forced leaf is a hole in a reusable range. It always runs, even if a previous forced leaf returned equal state. Its dependencies go through the ordinary run, so its lack of cache validity must never trigger an infinite rollback. Propagate the force bit to enclosing blocks. For a complex callback with a fresh clock or mutable external state that cannot satisfy the contract, use the ordinary uncached path from the start.

### Preserving dependency semantics

For each **current** run, logical reads are the union of ordinary intents, completed used leaves, and partially completed child prefixes reached in unfinished frames. Candidate reads are excluded. Group repeated premises by key using the existing innermost common ownership scope. Do not copy this union into every run. Use the following implementation.

1. Store roots with their physical owner. An invalid used root contributes a mismatch at that owner, unless already sealed. Add mismatches to `rollback`, the changed-key reason in `due`, the per-scope mismatch check in `sealable`, held-peek movement and both engines' equivalent admission checks. A child mismatch is also a mismatch under every unsealed ancestor. A completed outer seal removes those live watches. A failed current run still has premises.
2. For stable membership derive a distinct set of active root IDs by owner from latest live runs, then traverse immutable edges with distinct block IDs, **without joining each descendant to the changing run ID**. Project active dependency demands by key and owner. Keep a separate relation for passive validation. Feed both sets of row keys into the `world` demand in `03_current.sql` before comparing. Feed only active result keys into `open_calls` so expiration refreshes an answer even when the worker skips the model transition. An expired recorded result follows the engine's existing refresh rule. A changed answer invalidates the leaf even when no new call was emitted.
3. A key used in multiple physical scopes, or both as a peek and a cached premise, needs the same promotion as `Round._note`. Maintain indexed membership by (case, key, owner) for used leaves. Combine with direct reads for the current attempt. For multi-owner keys compute the common scope from distinct owners, suppress the separate invalidations for that key and apply its mismatch at the common scope. Keep this projection until the common scope seals. Include sources under sealed children of the latest run when computing promotion. For these keys use leaf-level mismatch causes, not a blanket owner veto from a cached summary. A sealing recheck must see exactly the same promoted premises as cold execution.
4. On a peek overlapping a reused premise, or a held peek conflicting with a later skipped read, restart the attempt with reuse disabled for the involved loop tree. Resolve promotion and `Unhold` through ordinary code. Detect overlap before exposing an answer by checking the attempt's peek keys against its selected roots. An indexed reverse lookup plus reachability up the tree suffices. Guard against repeating this restart. Keep old holds only under the normal movement rule.
5. Compute held movement before invoking the worker. Compare the previous pending run's actual reads and active dependency mismatches, excluding waited progress, completed checkpoint moves and sealed subtrees. Use exact stored text for held comparisons. Timer and race reads stay ordinary. Reuse never creates synthetic semantic keys that can spuriously release a hold.
6. The saved run is immutable. If a dependency changes between the pinned read and recording, publish the run with the old witnessed values. Current mismatch must immediately invalidate it, just as for an ordinary read. Recheck scope validity strictly after recording. No cached answer authorizes a binding write without the existing gate and current decision.

**Important distinction.** For reuse, a transition is dirty if any of its own inputs changed, even if another transition also read the key. For the validity of an already recorded run, apply the common-scope and sealing rules above. The slow test oracle expands every dependency, folds duplicates, then applies baseline rules. Compare both optimized paths against it.

## 4. Storage and transport

### Logical schema

All records are immutable. Use text IDs, signed 64-bit indexes and counts with nonnegative checks, booleans, JSONB for ordinary SQL values, and bytes encoded as hex or base64 for exact binary content. Use separate columns or tagged records for optional fields. The first column group in parentheses is the logical key. Index it. Do not rely on a unique constraint in Materialize. A single case writer inserts absent records once, deduplicates within its transaction and verifies equal existing content. Use a per-incarnation namespace for all IDs below.

```text
case_instances   (workflow, case_id, incarnation)   created_at, start_identity
objects          (incarnation, oid)                codec, exact_bytes, byte_count
object_edges     (incarnation, oid, slot)          child_oid
replay_blocks    (incarnation, bid)                seed, lo, hi, input_oid, output_oid,
                                                   stop, force, kind
replay_edges     (incarnation, bid, slot)          child_bid, relation, parent_position
replay_deps      (incarnation, leaf_bid, key)      present, value_oid, comparison_value, owner
replay_roots     (run_id, path, role, lo)          incarnation, owner, seed, hi, bid
scope_values     (run_id, scope)                   output_oid, input, stop, index, prev
request_parts    (fingerprint, request_at)         incarnation, envelope_oid, history_oid,
                                                   range_start, range_end, transform
event_inbox      (stream, event_id)                payload, submitted_at, producer, producer_seq
event_positions  (stream, ordinal)                 event_id, visible_at
```

A stream is the full (workflow, case ID, incarnation, event name) tuple. `role` is used or candidate. Reference partial nested executions from the run until their enclosing leaf completes. Then reference them only from that leaf. Preserve a path index for locating a child on re-entry. A child path under an old candidate can be found by descending that parent's old leaf. Internal block edges are left and right. Child-loop edges belong to transitions and are acyclic. Store dependency values once per distinct object. Use type-correct equality for comparison, never Python's `True == 1`. Maintain reverse indexes on child block, dependency key, event ID, owner/path, and scope reference. Keep large outputs out of ordering, reachability and latest-index projections.

**Equality and integrity.** For new internal IDs use SHA-256 of a length-framed typed encoding. Prefix a format version and namespace. Encode each field as a type byte, uint64 big-endian byte length and payload. Use distinct tags for absent, null, bool, integer, decimal, string, ordered array, ordered object and typed reference. Encode strings as UTF-8, booleans as 0 or 1, integers in minimal decimal text, finite decimals with sign, coefficient and exponent, and objects in their observable field order. Frame keys and values separately. Normalize SDK values through the actual round-trip codec before assigning an ID. Reject nonfinite values. A finer-than-logical distinction can cause an extra execution. It must never conflate distinguishable states. Recompute IDs, validate schemas and compare bytes on a duplicate. Mismatched content, unknown codecs, missing authoritative values, cycles and cross-case references fail closed. Never use a shortened ddir hash as proof of content equality.

A leaf ID covers its seed, bounds, inputs, output, stop bit, force bit, sorted direct dependencies and ordered child roots. An internal ID covers both child IDs and its checked header. Object references use a typed field outside user JSON. A JSON object spelling the same fields is ordinary data. Maintain separate representations for internal storage equality, engine comparison, and public identity. The exact-decimal wire codec and existing canonical identity hash have different numeric domains.

### Dataflow implementation

**Materialize.** Add tables and indexes in `runtime/sql/tables.sql`. Define structural views before `world`, mismatch views after `current`, then combine with `rollback` before agenda and gate views. Keep demand independent of mismatch to avoid circular validity. A starting relational formulation is:

```text
watched     = distinct reachable blocks from retained latest roots and candidates
bad_leaf    = watched deps LEFT JOIN current ON key
              WHERE presence differs OR present values differ
bad_block   = least fixed point of bad_leaf union parents of bad children
active      = distinct reachable blocks from latest used roots, with owner
bad_read    = active leaf mismatch at effective common scope
dirty_run   = latest live run with at least one unsealed bad_read
dirty_scope = (latest run, scope) with a bad_read inside scope or a descendant
rollback    = ordinary rollback UNION dirty_run
```

Build paths as parsed segments or escape and check a slash boundary. Never prefix-match index 1 against 10. Expose one deterministic offending key for `due` and `why`. A mismatch on a disjoint sibling alone cannot veto a scope. Preserve latest-run ordering by (version, run_id). Avoid an all-pairs run join by maintaining per-case newest, newest done and base maxima, and per-(case, kind, key) maximum supplying version for `stale_runs`. Retain the existing strictly-newer tests, ties, acceptance and pinned-seal exceptions. Compare optimized views with the original on generated histories before switching.

**ddir.** Add corresponding block, edge, dependency and root inputs in `ddir/engine.ddp`. Compute watch membership, backwards mismatch propagation, earliest invalid position, live result demand, rollback, scope veto and work reasons in the program at the same logical epoch. Use presence-tagged integer IDs backed by collision-checked exact records. Publish indexed block validity at the pinned frontier for `ddir/runtime.py`. Keep typed payloads in `ddir/store.py`. Include the new records and roots in the same write-ahead-log record as a run, feed them as one write and restore objects before dependent rows during replay. Never answer a pinned invocation from the latest mutable Python head. Keep old versions until all pins pass them. A durable restart test must enable the WAL.

**Local execution and rollout.** Implement the same interfaces in `testing_local.py`, initially using full expansion as the reference. In `runtime/rollout.py` load the logical reads, current seals, timers, held values and recorded answers for the preview. Use fresh execution on build change. Preview may resolve existing handles but has a private write overlay and never publishes blocks or makes calls. Update audit, `why`, simulation seal lookup and export to resolve values and expose invalidation reasons.

### Protocol v2 extension

Use explicit feature negotiation, retaining `mz-workflows.v2` and identity version 1. In `proto/mz_workflows/runtime/v2/runtime.proto` add repeated string `features` to Hello field 6 and Welcome field 6. Both sides must advertise `incremental_loops_v1` before sending the new data. Include the required feature in the deployed build manifest for code using the new overload. Reject a lease requiring it on an incapable connection. An older runtime that omits the acknowledgment must not run a feature-required build. Keep old workers on old builds and render ordinary checkpoint JSON for them.

Use existing snapshot Fetch/Values with reserved **internal** key families. Add a separate parser in the v2 codec. Reserve a leading `@loop/` on the internal keys in the table below. Route these entries into a private invocation map before ordinary Snapshot validation. The public protocol key grammar stays unchanged. Exclude internal entries from user premises and from ordinary key APIs. Encode components with the existing escaping rules. The runtime binds each fetch to the invocation, actual case and pinned snapshot.

| Key | Answer |
| --- | --- |
| `replay/<path-id>/<seed>` | Ordered used and candidate root descriptors, including dirty/forced flags, or absent for cold execution |
| `block/<bid>` | Child descriptors and interval metadata, including nested roots when inspecting an old leaf |
| `object/<oid>` | Typed immutable boundary, history chunk or map node |
| `prompt/<descriptor-id>` | Verified old fingerprint for the exact logical request descriptor, if known |
| `timer/<escaped-key>` | Stored absolute deadline as integer milliseconds, or absent |
| `events/<stream-id>/<start>/<end>` | Contiguous payloads in [start, end) within the witnessed head, at most one page |
| `slice/<oid>/<start>/<end>` | Ordered history records within an authorized immutable sequence, at most one page |

Issue descendants only from roots or objects authorized to this invocation, including caller-owned state handles. Bind descriptors to `read_at` in the runtime's sent-value ledger. Treat a missing replay entry as a miss only when there is no root. A missing child of a referenced root is corruption. Use the existing request ID, cancellation, total key budget, fetch budget and maximum hold rules. Never mix roots from two snapshots. A fetch learned during a restart is only a hint. Resolve the new authorized root before following any old child hint.

For each negotiated Invoke add `bytes loop_context = 13` containing the incarnation, manifest build and typed handle metadata for warm values. For fetched values use new `bytes loop_context = 5` on Values. Preserve field 4 for the existing `more` flag. Use a list of (snapshot key, typed path, object ID, codec) tuples for the metadata. Include each tuple in the same frame as its value. Encode a path as an array of keys or array indexes. Each typed path points at a null placeholder and cannot overlap another path. Old connections never receive placeholders. For ScopeDone referenced in `scope_outputs` omit the inline output, and reject collisions between inline and referenced outputs. A committed empty JSON value is still a value.

The runtime tracks accessible object IDs, seed/owner namespaces and which immutable edges it has returned. Validate every use without traversing the entire authorized prefix. Persist child headers for newly verified blocks and trust only previously verified descendants of a pinned authorized root. Require explicit per-attempt entries for all newly executed reads. Verify claims that depend on the response structurally. As in the current protocol, correctness of the workflow function itself assumes a trusted deployed build.

Add `bytes replay = 17` to RoundResult, an optional versioned JSON envelope using `protocol.wire`. Add `bytes prompt_descriptor = 7` to Call. Set `args` to the compact envelope only when this field is present and negotiated. Keep Observe unchanged. Include an explicit field mask for typed output references in the replay envelope so existing JSON outputs stay unambiguous.

```text
replay = {version: 1, objects: [{id, codec, data, edges}],
          loops: [{owner, path, seed, init, inputs, transition, parent,
                   segments: [reuse | executed], candidates, status}],
          scope_outputs: [{scope, oid}], prompt_bindings: [{descriptor, fingerprint}]}
reuse = {kind: "reuse", bid}
executed = {kind: "leaf", index, input, output, stop, force,
            deps: [key], children: [path]}
status = waiting | stopped | interrupted
```

A dependency key on a new leaf is a read witnessed in the sent snapshot. The runtime derives its value and presence itself. The worker may omit those keys from ordinary `reads` only for fully captured reusable transitions. Keep all other reads, including waits, in the original response. Forbid a suspended key hidden in a completed leaf. Derive candidate ranges by cutting the authorized previous forest, ignoring untrusted candidate claims. The runtime constructs the internal blocks itself.

Extend `protocol/models.py`, `protocol/v2/codec.py`, `protocol/verify.py`, both invokers, `runtime/dispatch.py`, `sdk/invoke.py` and `sdk/worker.py`. Recompute seeds and verify ownership, positions, state continuity, child containment, stop placement, snapshot membership, absence, force bits, authorization and reachability. No worker assertion can mark a dirty block clean. Validate all ordinary effects and calls as before. A malformed answer is a protocol violation. Record nothing. A response over negotiated size follows the existing too-large refusal path. Bound new chunks and replay batches below that limit. An unbounded pure CPU loop still has to fit one response or be split by the workflow. Never insert an artificial acceptance to split a response.

## 5. State, history and prompts

### One authoritative scope output

Use `scope_values` as a logical projection of the existing scope intent. For a new-format run write `{input, output_oid}` in that intent. Store an ordinary output once as an object. A history-bearing state stores its scalar fields and typed handles. The projection derives index, stop and prev from the scope and value header. A sealed step or iteration names (run_id, scope). Keep the existing case seal, timer, reserved-case and old inline formats. Never write a second copy of a new iteration's output to `seals.output`.

1. Keep only scope metadata and the output reference in `seal_state` and `loop_seals` indexes. Pick the newest valid iteration per loop before resolving payloads. Use an indexed head for the previous run rather than sorting its history in the invoker.
2. Use a compact comparison value for new checkpoint and seal reads. Store status, generation-qualified scope, index, input identity, output identity and stop. Do not use run ID alone as logical equality. A void or changed input must invalidate even with equal output. Make a compatibility adapter for by-value older reads. The current and recorded sides must compare in the same representation.
3. In `runtime/sealer.py` and `04_agenda.sql`, keep the recheck after record and equality of both input and output, including replacement by a newer matching run. A reference match is a fast positive. On a representation difference compare resolved logical values with the old SQL equality. Keep predecessor order and batch sealing. Do not join wide values into every candidate index.
4. Resolve direct `sealed:` reads only on demand, including first reads that have no live demand yet. Use the same fallback strategy as `world_rows`. Preserve explicit top-level stopped-loop reads in the body and non-stopped checkpoint reads in the next iteration's scope. Keep the checkpoint key for reachability even when the worker does not inspect the state.
5. Pin the sealing run and its scope objects for as long as the seal is retained. Historical undo, direct lookup, dry runs and archive export must still work. Avoid treating the newest head as the only live value.

### Persistent sequences

Expose `History.empty()`, `h.append(value) -> History`, `h.extend(values)`, `len(h)`, `h.tail(n) -> list` and `h.materialize() -> list`. Both append and extend return a new immutable version. Reads return isolated copies. Restrict handles to their case incarnation. Explicitly materialize to put data in an ordinary effect, child input or public outcome. Reject accidental implicit expansion in identity encoding. No new syntax for arbitrary JSON lists.

Use an immutable binary forest like section 3 for indexed range access, with one bounded leaf per appended item. Store the forest as a persistent stack of peaks, smallest rightmost subtree first, so appending shares the remaining stack. A handle holds the stack ID and count. Combine two equal-size peaks on carry. Each merge consumes an earlier peak, so N straight appends allocate O(N) nodes. Store counts on each subtree. Locate a tail or slice by skipping disjoint subtrees and expanding only intersecting leaves. Batch all known sibling fetches. A runtime range fetch may return verified chunks with their address and position for a large slice. Do not fetch the entire chain to locate its end. Preserve empty sequences, tool call IDs, tool result ordering, permission tags, usage and exact numbers.

For proposal and refusal maps use a persistent keyed trie over the SHA-256 of the exact encoded key. Branch by four bits, copy only changed nodes, check full keys at leaves and use a collision bucket at depth 64. Store a sequence number on each proposal so final order is the order of its last replacement. Enumerate and order current proposals only when finalizing. Small fixed-size state can remain inline inside the boundary object. The same immutable ID used twice needs one stored payload. Ordinary fields containing a fresh large list remain proportional to that list.

### Recording model requests without changing fingerprints

An unanswered model call currently stores an observation envelope containing its entire message array. Split **storage** of that envelope from **identity**. Keep the original identity function, including the SDK's conversion of identity arguments. Existing calls use the workflow, row key for a derived case across stays or actual root case ID, physical scope if present, observable, version and complete normalized request. Exclude `expire_after_ms` as today. Keep approval identity based on the actual case, name, material and scope.

For the native model wrapper, support a compact descriptor of the sole request argument. Include the exact non-message fields in order, normalized history handle, selected half-open interval, transformation version and any immutable replacements. Keep the complete message sequence the model actually saw reconstructible. Represent withdrawal and context selection by versioned derived histories or explicit immutable edits. Never run current permissions or a new summarizer to reconstruct an old prompt. Legacy and arbitrary observable arguments still use normal full encoding.

1. Build a descriptor ID covering the identity namespace, physical scope, model and version, envelope and exact selected history. Look up a verified descriptor-to-fingerprint binding at the pinned instant. An existing binding saves the worker from expanding a pending prompt on every retry. A binding never means the result is present.
2. If unknown, compute the existing `call_fingerprint` once over the fully normalized request. This is explicit prompt consumption. Use the normal `result:<fingerprint>` read even if a legacy writer or another stay produced the answer. Cache the fingerprint within the pinned invocation. Emit a binding with the descriptor, including for a previously answered request first reached through the new representation.
3. The runtime independently expands and verifies each new binding and checks existing authorized bindings by indexed lookup. Never accept a worker-supplied hash alone. For a new request atomically record the descriptor, required objects, `request_parts` and a small request row retaining case, scope, version, kind, fingerprint, expiry policy and a typed storage marker. Use a dedicated format column. Preserve the full old representation for person approvals. Do not deduplicate or delete a shared result just because a single stay sealed.
4. Make `open_calls`, eager inline calls, expiry refresh, the ddir caller and audit/export resolve both formats. Expand only at the caller, when verifying a new binding or on explicit inspection. Send the original full Observe arguments to the worker. The provider and its adapters see identical requests. Check negotiated size **after** expansion. A context that is too large must give a visible refusal, never a shortened request.
5. An identical logical prompt reached through different histories may have two descriptor IDs. Both must yield the same public fingerprint. Do not use an incremental Merkle root as a replacement for the existing canonical hash. New requests cost the full selected prompt to hash. Replayed completed hops do not rebuild their requests.

**Avoid repeated expansion on a miss.** Maintain a pinned, attempt-independent cache of descriptor hashes and decoded immutable pages on the worker. Acquire the root descriptors and known siblings in batches. On a prompt binding miss, fetch the selected pages in one batched request where possible. Compute the new fingerprint only once the selected range is complete. Resolve the result key after that. The attempt following a result-key miss reuses the verified fingerprint computation. Keep earlier attempts’ new objects private and publish only the reachable closure of the final attempt. If a changed branch or unhold changes its descriptor, drop the speculative binding. This keeps the fingerprint count independent of page fetch retries.

### Working context and permissions

Keep exact history by default. Also provide a public agent context selector `RecentTurns(n)`, where n is the number of previous complete user exchanges, plus the current exchange. Keep instructions and system messages. Track exchange start positions separately from message roles. User-role tool results do not start exchanges. Never split a tool call from its result. Provide a pure selection interface for token budgets and retrieval, returning ordered whole ranges plus their dependency reads. Summaries are optional recorded observations made inside the decision. Their identity covers the exact covered range, model, instructions and previous summary. Persist range and permission provenance with each summary. A summary changes what the model sees and requires an explicit policy choice.

Reproduce `agents/_policy.withdraw` before showing a continuation. A revoked or unknown grant withdraws protected results and taints subsequent model and tool content, even across human messages. Keep human text and the existing call/result pairing and redaction rules. A truncated window cannot hide the fact that an earlier grant was revoked. Maintain a persistent index of grant tags to their earliest contributing position. Register the corresponding row dependencies in reusable validation blocks. A change to any relevant grant invalidates the projection from its earliest affected position. An existing withdrawn marker remains withdrawn. Derive the visible version with structural sharing, preserving the original private version for authorized audit only. Invalidate summaries and retrieved text when any contributing grant no longer holds. Exclude unsafe text before any new provider request. When provenance is incomplete, omit the derived content or fail closed. A previous provider call cannot be unsent.

For an append, extend the permission index by new tags only. Reuse its validated prefix via the same block mismatch algorithm, including after an outer seal. A new decision must establish live authorization for the reused tag set at its own snapshot. Keep the tag tree in the history, separate from the retired decision's ordinary dependencies. Use passive grant watches for retained history roots, and activate them only when making a current projection. An invalid old grant is a redaction input. After redaction, record the **current** grant evidence or drop a permanently withdrawn dependency. Never leave a permanently dirty permission root attached as a premise. Test bounded context with a revoked grant outside the selected window.

## 6. Native agent implementation

Refactor `agents/_loop.py` so public `run_agent` calls the same awaitable `ctx.loop` a handwritten agent uses. Keep existing parameters and add optional `name=` for multiple calls in one owner and `context=` for selection. Default to a deterministic slot per agent call in source execution order under its parent. Include slot and normalized inputs in the seed. Recommend explicit names for conditional or repeated calls. Do not add the slot to existing observation or approval fingerprints.

Register the native agent driver as one module-level transition. Construct the per-invocation tool registry in the caller and expose it through a read-only lookup on the replay context keyed by the exact binding description. Resolve every entry against the active manifest and the supplied input values. The registry contains executable code, never the mutable proposal map. Refuse a missing or incompatible binding before a transition is skipped. Keep the model's actual callable in the registered observable. No function object crosses the wire.

Use two kinds of transition so waiting on a tool never requires repeating the model phase. A model request that waits is an unfinished transition. It uses the descriptor binding when re-entered. Tool calls within one answer remain batched.

```text
AgentState = (
    phase, history, exchange_boundaries, visibility, turns, usage,
    pending_answer, proposals, refusal_counts, next_sequence,
    completed, output, limit_disposition
)
inputs = (
    model name and version, instructions, ordered specs, normalized tool bindings,
    output schema and wrapping, max_turns, on_limit variant and value,
    context policy, input history, agent implementation version
)

ask(state):
    if turns == max_turns: stop with limit_disposition
    answer = await observe(model, selected_visible_request(state))
    append safe assistant blocks, accumulate usage once, increment turns once
    if no calls and text output: stop with final text
    if no calls and structured output:
        append the existing final_result reminder and continue at ask
    otherwise save pending answer and continue at tools

tools(state):
    restore proposal and refusal maps
    await the non-final tool calls as one call_all batch
    walk all calls in original order, validating final_result with the existing adapter
    append paired tool results including error text, IDs and permits
    persist proposal edits, refusal counts, history and usage
    if a valid structured answer exists: stop with that answer
    otherwise continue at ask

finalize(state, caller_ctx):
    restore the toolbox from durable state
    if limited and no on_limit: raise AgentTurnLimitError before declaration
    if limited with on_limit: discard proposals, run normal retraction guards
    otherwise: declare once through the existing Toolbox.declare in the owner
    return the ordinary result with reconstructed usage and effect handles
```

Retain the existing handling of mixed final and ordinary calls, multiple finals, invalid outputs, retries, refusals and limits. At the limit, run the tools of the last permitted model turn before applying the existing limit behavior. No speculative transition may send an action. A valid finalization can still suspend on an approval or guard. The finished computation remains reactive. Re-run finalization from its saved state under the existing ownership and gate rules. Do not serialize Python handles, clients, functions, Pydantic adapters or live `Toolbox` objects.

**Toolbox state.** In `agents/_entries.py` and `agents/_toolbox.py`, encode each proposal as (entry name, action name, business key, full typed args including detail, last sequence). On restore resolve the current entry, revalidate schema and bindings and recompute the key. Fail on mismatch. Replace by (action, key), moving the last request to the end. Keep the refusal counter by the existing approval base name. Keep edits that passed validation, rejection numbering, and the current approval material and check rules. Restore caller-provided toolbox state and write back the final state so its public requests agree. An answered approval is still emitted on a cold pass, so force its transition unless an equivalent emission is explicitly restored. A partial batch must replay from its input maps with the same refusals and request ordering. Count usage from accepted transitions once, independent of the number of worker attempts.

**Safe tools.** Compute a canonical binding description including hidden bound values, filters, key selection, choices, model-visible fields, versions, approval and policy configuration, and values used by checks. Tool specs alone omit security-relevant inputs. Built-in entries with data-only bindings are eligible. Unverifiable callbacks, arbitrary `Function` entries or mutable closures require conservative execution. Select this before starting the loop. Run the same transition driver with skipping disabled for the affected agent and nested calls, preserving ordinary original `Ctx` behavior for legacy functions. This path may execute arbitrary existing tool code, so do not promise deferred effects for direct user calls to `ctx.commit`. New pure transitions must never acquire this escape hatch. Count and report fallback reasons.

For example, `examples/agents/supervisor/app.py` mutates a captured `found` set in a specialist tool and reads it in a refund check. Skipping that tool without restoring the set would change authorization. Keep this example on the conservative path until the finding is typed state and the check takes that state explicitly. To enable callbacks safely, add a replayable tool form taking `(ReplayCtx, bound_inputs, tool_state, args)` and returning `(result, new_tool_state)`. Include the state in continuation equality and bind checks to it. Update the supervisor to demonstrate a nested read-only specialist with explicit findings. Include a negative test in which a changed finding denies the refund.

**Returning history.** Add an immutable `AgentResult.history` handle. Keep `result.messages` as a lazily materialized list on first access, isolated from stored values. Preserve legacy list inputs and existing result construction, equality and serialization behavior with compatibility tests. Support passing a history as the next input. A caller who edits a list must pass the edited list to use the edits. Do not silently turn a list into a handle with different mutation semantics.

Migrate the assistant and HR examples and the S5 comparison to store a small record with history, turn count and last user text. Append the fallback reply on cutoff as today. Replace rescanning messages to count replies with the counter. Keep a legacy-state decoder for existing sealed iterations, preserving the original `init` seed on old loops or deploy under a new workflow version with old cases draining on their original code. An example of **new** code follows.

```python
@dataclass(frozen=True)
class Chat:
    history: History
    replies: int
    last: str

async def converse(ctx, tools):
    turns = ctx.each("messages", ctx.events("message"), init=Chat(History.empty(), 0, ""))
    async for turn in turns:
        text = turn.item["text"]
        prior = turn.state.history.append({"role": "user", "content": text})
        result = await run_agent(ctx, assistant, prior, tools=tools, name="respond")
        ctx.commit(send, Message(conversation=ctx.key, turn=turn.index, text=result.output))
        history = result.history
        if not result.completed:
            history = history.append({"role": "assistant", "content": result.output})
        turn.state = Chat(history, turn.state.replies + 1, text)
    return {"replies": turns.state.replies}
```

LangChain and OpenAI Agents adapters keep their existing behavior for arbitrary foreign graphs. They benefit from engine and descriptor storage changes where applicable. Only claim incremental execution for an adapter that supplies explicit deterministic transitions, complete restart state and the same dependency tests. Do not persist framework sessions as a second source of truth.

## 7. Remove history scans from the sealed path

These changes can land before the replay protocol. Keep result equivalence tests around the old queries until both engines pass.

| Location | Implementation |
| --- | --- |
| `runtime/invoker.py` previous run | Index a narrow newest-run view by case. Load only previous read keys, relevant peek and pending premise values, effect ready times and ended scope names. Do not fetch scope or effect JSON just to discard it |
| `Invoker._record` | Deduplicate the current response's (kind, ref) pairs. Skip lookup if empty. Use literal indexed IN lookups narrowed to workflow, case, kind and candidate refs. Add a composite index when a shared ref otherwise returns unrelated cases. Keep append-only `declared` for undo |
| `Invoker.run` | Skip membership work when no pending peeks. Otherwise enumerate only candidate premise scopes and their slash ancestors. Batch exact lookups on an index over (workflow, case_id, scope). Do not materialize a case's seal set |
| Timers | Separate timer heads from scope membership. For feature workers, fetch a missing deadline by exact timer key on first use at the same snapshot. Record absence as learned. Send only previously used timers as warm hints. Retain original absolute deadlines on re-entry. Older workers still receive all timers |
| `runtime/sealer.py` | Look up the requested scope and successor chain by predecessor. Recheck and batch only the chain that may seal. Avoid pulling independent scopes' outputs for each recheck |
| `ddir/store.py` and `testing_local.py` | Maintain newest run by case with the exact existing tie-break, a (run, scope) output map, indexed generations and per-loop heads. Replace global seal scans, linear scope searches and a scan of the case's run list |
| `ddir/engine.ddp` | Maintain newest index and void status from seal facts in the program. Publish the scope identity and status at the epoch that grants the seal. Resolve payload by scope at the pinned frontier. Rebuild all indexes on WAL restore |
| SQL and ddir ownership | Keep the direct checkpoint reach optimization. Deduplicate owning checkpoint keys before joining iterations. Keep stable reached membership separate from a changing held flag. Use explicit ancestor edges for nested scopes rather than case-wide prefix self-joins. Never remove historical reach merely to reduce rows |

Use the existing behavior as oracle for `owning_runs`, `reached`, `voided`, `stale_runs`, `declarations` and `live_intents`. A held flip can change eligibility of many real declarations. Count affected declarations separately from avoidable re-enumeration of every seal. Measure SQL plans and arrangements before attributing physical complexity to a relational join. A narrow index on a case still returns all rows matching that case.

### Stable event order before count-based reads

At baseline `Client.send` obtains logical time and performs a separate insert. SQL orders events by that timestamp alone. Equal timestamps and a delayed writer can shift a prefix another run has already consumed. A unique tie breaker alone cannot fix an append inserted before a consumed item.

**Required invariant.** Once a snapshot contains ordinals [0, n), every subsequent snapshot of the same stream has those exact payloads at those ordinals. Visible prefixes are contiguous. One accepted event ID gets one position. Identical payloads sent intentionally with different IDs get different positions. Preserve per-producer order. Concurrent producers racing each other may be linearized in either order. Persist that choice.

Use a durable SQL inbox and the existing single runtime writer as sequencer for new-format streams. This introduces a visibility boundary. A successful `send` acknowledges durable enqueue. Workflow visibility begins with publication. Document this behavior, including while the runtime is offline, and include publication in simulation settlement. Never let case closure, archive, or an event timeout overtake an already eligible pending event on its stream. The following defines how to implement that boundary.

1. Update `client.py` and `testing.py` together. Supply a random event ID per intentional send and reuse it across an ambiguous retry. Preserve the current public call shape. Expose a caller-supplied optional event ID for idempotent producer retries. Use a monotonically increasing per-client sequence under a send lock and a unique producer ID. A repeated ID must match stream and bytes. Reject a conflict. Deduplicate identical logical inbox rows in a view before ordering. Under concurrent conflicting submissions quarantine the stream and surface an error rather than silently picking a payload.
2. Add `unpublished_events` as the inbox anti-joined with positions by stream and event ID. Subscribe in `runtime/runtime.py`. Under a per-stream lock, reread outstanding rows in a consistent snapshot. Preserve producer order by first grouping per producer in sequence order and merging heads by (submitted_at, producer, producer_seq, event_id). Pick a bounded batch and assign consecutive ordinals after the indexed published maximum. Insert the whole batch in one transaction. A delayed submission always goes **after** the visible prefix. On uncertain commit, reconnect, read the actual published head and unresolved IDs, then retry only missing IDs. Never allocate from the clock or from concurrent client-side max reads.
3. Define `publishing_cases` from unpublished rows of live streams. While present, withhold new invocations, successful rechecks, timeout decisions, externally visible approvals and admissions for that case. Include this check wherever settlement is used, including parents depending on the case. Revalidate at the normal binding boundary. Exclude the case from archive and have `settle` wait for pending publication. Publication itself never waits on settlement. Apply the ordinary ordering rule for a case that ended before a send. Do not recreate a finished case. Unrelated cases keep running.
4. Use the first accepted submission time for the stream's original `since` comparison against a deadline, fixed when ordinal zero is assigned. Preserve strict `since < fire_at` and the original late-answer behavior. Do not backdate a publication into an already settled timeout. Coordinate race closure and publication by the same serialized case handler. For an inbox entry first visible after timeout finalization, classify it as late even if stamped earlier. Record the race outcome once if needed so publishing cannot reverse it. Verify clock ties, restart while queued and delayed delivery. If the deployment requires synchronous event visibility, keep its existing stream format until a serialized synchronous publisher is available.
5. In ddir, allocate ordinals under its existing sole writer, persist them in the event WAL entry and restore exactly. Do not insert an inbox delay where the writer already serializes delivery. Match published event traces across engines.

**Reading events.** Index payloads by (stream, ordinal) and maintain `stream_head = (count, first_since)`. Make the `events_since` comparison value a typed stream incarnation plus remaining count or absent when zero. Supply actual values only when the worker asks. The runtime computes the witness from the pinned head, never from a subsequent head. Eliminate the unconditional full-array aggregate and expansion in `03_current.sql` and the missing-tail full fetch in `current_text` for new streams. Keep first reads, `ctx.signal`, race answers, and explicit whole-sequence iteration working by hydrating at the pinned head. Do not allow count witnesses to collide with ordinary value IDs or timeout markers.

For the fast `Each` path acquire the head once in the owning scope of `ctx.events`. Fetch bounded pages starting at the resume position, only as traversed. Use literal point lookups for known ordinals in a page and sort by ordinal. Start with 32 items per page and respect message limits. Split by bytes if necessary. A one-message wait with a large backlog must not fetch the entire backlog. The head is the live premise. Page reads witness immutable payloads under it. Keep the worker's public event sequence behavior including lazy loading, explicit indexing, slicing and empty tails. When the sequence was already forced, its full read was explicit.

For ddir replace `_tail_values` entirely. Feed one event increment to the program, maintain live tail counts from live demand, and slice `events[stream][start:pinned_count]` directly in the runtime. Never intern every prefix or suffix in `Names`. Drop inactive tail demand. Reference-count remaining interned payloads against live rows, WAL recovery state and frontier pins. Do not just remove new starts from `_tails` while old wire values remain interned. Historical implementations `6446b5d` and `0c3f8c5` illustrate counts and derived checkpoint identities. The algorithms above are sufficient without those commits.

### Resume after automatic undo

Preserve the difference between the two sealed iterators.

- For `ctx.loop`, a void in any iteration retires the whole generation. Maintain the first nonvoided generation and its head, including a stopped head. Restart an empty new generation from init. Keep prior generations available for ownership and audit. Do not probe one key for every old generation.
- For event-backed `ctx.each`, index the first nonvoided generation per item, treating a missing seal at that generation as unsealed. Maintain the greatest index with an eligible nonvoided seal, exactly the winner of the existing descending search. Its predecessor path can cross generations. Resume after that winner with its actual scope as prev. An older void alone does not imply replaying an unaffected newer winner. Determine generations of newly visited items by indexed lookup.
- Store stream identity and immutable ordinal prefix identity with the event loop seed. Maintain a separate `resume` witness for the selected winning scope, generation, chain and current head. Check input, init and stream identity. Use the stored item chain for the exact witnessed immutable prefix, then extend the chain only for new items. Keep the public `each_seed` and `each_chain` identities. If stream or prefix stability cannot be established, run the original full validation and raise the original input-change error on mismatch.
- Reach the exact nonvoided predecessor chain the existing fallback would reach. At publication of each new winner derive membership from its prev, adding only that winner. Use persistent predecessor membership or an incremental relation with changed-path differences. Stop at voids as the existing recursion does. Keep the observed voided generation markers and the selected seal live under the original scope rules. A witness must change if the fallback would select a different generation or reach a different chain. Compare `held`, `via`, owned effects and children with explicit fallback on every generated undo trace. Never join all generations to one checkpoint.
- Keep ordinary list loops on their existing full hash-chain and shrinking semantics. A shorter list can reach an earlier state. Never infer append-only behavior from Python type or observed growth.

## 8. Publication, retention and operations

### Write transaction and failure boundaries

1. Obtain the case lease and pin the snapshot. Read the assigned manifest, previous run, narrow warm keys and authorized cache roots. Any runtime change of version restarts the invocation.
2. Execute attempts. Nothing on the worker is durable. Release a canceled attempt's unused objects. An invocation that exceeds its budget restarts at a fresh snapshot with no inherited block authorizations.
3. Verify the response against the immutable sent-value ledger. On SQL, finish the read transaction before writing. Keep a runtime pin on referenced objects until recording or abandonment. Use the existing one-writer case lock through publication. A recheck for a newer competing run must discard a stale response. Do not overwrite a newer head.
4. In one SQL transaction insert missing objects, edges, blocks, dependencies, request parts, the run, its roots, ordinary intents and requests. Preserve existing ordering of logging, timers and declarations. In ddir commit the equivalent single recoverable write before externally observable work. A retry after an ambiguous commit checks run identity before inserting again. No partial reference graph may become visible.
5. Only the existing sealer accepts a scope. Only the existing effects path executes declarations. A replay record never counts as an acceptance or an effect. When a parent seals, retire its reactive demand, retain the output and historical declarations, and make later execution use the seal.
6. On corruption of an unreferenced optional cache, discard the cache and recompute. On corruption of a used premise, historical payload, approval, seal or request, park the case with a diagnostic. Never fall back to an empty value, forget an existing effect or issue a second observation because its data is missing.

### Maintenance

Implement eligibility views and a corresponding ddir mark and sweep. Serialize the deletion snapshot with publication. Use a shared runtime maintenance barrier covering all writers, the read-to-record gap, recording, caller expansion, WAL snapshotting, archive and exports. Independent CLI maintenance must acquire the same exclusion or operate with the runtime stopped. No guessed grace period. A safe first implementation drains pins and pauses new work for each bounded maintenance pass. Record pause duration separately. Never run a full history sweep on each turn.

Roots include all non-stale runs and their referenced prefixes, active and candidate roots of the newest invocation, every retained scope or case seal and its run, all held or standing decisions, deadlines, reachable history handles, outstanding observations and approvals, shared requests and results across stays, audit exports and archive objects. Preserve reads used by reachability, and all owner, commitment, claim, undo and declaration facts required by existing rules. A run sharing objects with another run can be removed without deleting the shared objects.

Compute transitive reachability from roots through block and object edges. Archive the closure of retained archive references before deleting live copies, or retain a shared immutable backing store with explicit archive roots. Verify referential closure before and after. Delete only unreachable blocks, dependencies, edges and payloads via maintenance. Never drop an answer merely because the requesting turn sealed. Release memory maps after the corresponding frontier. On WAL compaction, create and verify a complete checkpoint before retiring its old log. Restore the same logical graph after a crash at each boundary.

### Rollout and rollback

| Stage | Reader and writer behavior |
| --- | --- |
| Baseline | Record scaling and behavior traces with the existing build and fresh scratch databases |
| Read compatibility | Deploy new tables, feature-aware runtime, schema generator, workers and dual readers. Keep old writes. Accept legacy inline values and full prompt records. Check old fixtures and manifest negotiation |
| Shadow | Compute proposed reuse and compare with cold execution using the same recorded answers. Publish only legacy decisions. Never send shadow calls or actions |
| Canary | Enable new writes by compatible build and case incarnation. Start with new cases. Compare counts, output, read sets, request identities and effect keys. Roll back on any semantic discrepancy |
| General availability | Migrate native agents, allow versioned opt-in for existing workflows, keep the cold execution path and all old readers until legacy cases drain |

Add runtime settings `loop_replay = off | shadow | on` and `loop_storage = legacy | shared`. Off executes every reactive callback and still reads both formats. Shadow compares completed results and pending emissions, ignoring internal roots, wall timings and diagnostic IDs. In legacy storage mode render full values and use ordinary by-value reads. Support cold execution on a feature-capable worker even when reuse is disabled. Reject incompatible settings before starting a case.

Run schema changes in `runtime/deploy.py` before recreating views. Use new side tables for additions when an existing table cannot be altered safely. Existing `CREATE TABLE IF NOT EXISTS` does not add columns to old installations. Introduce an engine format record and explicit checks in deploy, run, maintain and export. Use a separate WAL format marker and dual decoder. Never permit an old binary that ignores new-format premises to serve shared-format cases.

Do not reorder an old event stream during rollout. Record stream mode by incarnation. Pin existing streams to legacy behavior until drained, or quiesce all producers and replay their stored order against every existing seal chain. Import only when all prefixes match. On ambiguous ties or mismatch leave the stream on legacy mode. Upgrade all event producers for a new stream together. Refuse mixed direct-fact and inbox writers on it. Gate old client credentials or use a distinct schema for the cutover.

To recover from a replay regression, stop assigning new feature cases, disable reuse, keep dual readers and the stable stream publisher, then run cold and compare the same trace. Do not roll back the durable format by deleting new tables. A downgrade to a pre-feature binary requires a quiesced logical export and conversion of every referenced value, read, request, pending event and timer to a supported format, or draining all affected cases. If equivalence cannot be proven keep the compatible runtime.

Instrument existing tracing spans with counts for new/reused/forced transitions, skipped ranges, dirty reasons by key family, dependency changes, new/shared object bytes, warm and fetched bytes, timer lookups, prompt expansions, observable calls, raw event rows sliced, oldest pin, unreachable bytes and maintenance duration. Emit a per-run replay summary in `why` with owner, first invalid index, reuse ranges and fallback reason. Never emit prompt contents, row values, permission text or model answers into metric labels.

## 9. Implementation sequence

Treat these as separately reviewable changes. The full feature ships only after the native replay and parity gates. Where one engine lands first, advertise the feature only on the complete engine. All source paths in this table are under `src/mz_workflows` unless otherwise marked.

| Change | Implement | Exit condition |
| --- | --- | --- |
| 1. Baseline and model | Add the cold trace oracle, counters, benchmark and formal changes below. Preserve failing baseline samples as fixtures, with revision and configuration | Reproduce growing payloads, replay counts and ddir tails. The model detects invalid reuse |
| 2. Narrow reads | `runtime/invoker.py`, SQL indexes and views, `runtime/sealer.py`, `ddir/store.py`, `ddir/engine.ddp` and local heads | Indexed lookups return equivalent rows. Fixed-state scans pass with unrelated cases present |
| 3. Event stream | `client.py`, `testing.py`, `runtime/runtime.py`, `runtime/sql/`, `ddir/{store,runtime,engine}.py`, `ddir/engine.ddp`, `sdk/_loops.py` | Stable publication, count witnesses, bounded suffix reads, recovery and void parity |
| 4. Objects and history | Add `protocol/objects.py` and `sdk/history.py`, dual storage readers, scope projection, request parts, GC and archive readers | Exact equality, closure, linear retained history, no request identity changes |
| 5. Protocol and reference SDK | Protobuf extension, verification, `sdk/{ctx,_round,_loops,_pending,invoke}.py`, exports and `testing_local.py`. Build transition execution cold, then reusable forests | Protocol vectors, negative tests, nested scopes and cold differential traces pass |
| 6. Engine replay | Add `runtime/replay.py` for pinned proof lookup and record verification. Implement demand, active membership, dirty ranges, scope checks, SQL and ddir invalidation and recovery. Add to runtime, local, rollout and audit paths | Arbitrary dependency changes, suspension, concurrent invalidation and early cutoff pass on both engines |
| 7. Agent harness | `agents/{_loop,_entries,_toolbox,_policy}.py`, model adapters, public exports, assistant, HR, supervisor and S5 examples | Long native decisions, nested specialists, changed permissions, approval edits and exact effects pass |
| 8. Rollout | Implement settings, migration guardrails, metrics, versioned fixtures and upgrade tests. Update programming, agent-loop, protocol, maintenance and comparison documentation | Shadow parity, safety suite and numerical gates pass on the exact release build |

Keep legacy readers available while developing shared storage. Steps 2 and 3 can introduce their internal indexes with the old worker interface. Lazy timer, paged event, typed history and replay wire features go live together after negotiation. Keep deployment dependencies explicit in tests.

### Suggested code boundaries

Use one interface for the hot path so local tests exercise the same decisions. A `ReplayReader` pinned to an invocation supplies `roots(path, seed)`, `children(bid)`, `value(oid)`, `page(oid, lo, hi)` and `binding(descriptor_id)`. A `Capture` owns new objects, executions, used ranges and the ordinary emissions of one attempt. A `ReplayWriter` verifies the capture against the sent snapshot, builds immutable parents and produces rows for the existing record transaction. Keep all three independent of model providers. SQL, ddir and local adapters implement storage and snapshot operations. Use the same pure forest builder, codec, segment verifier and binding expansion everywhere.

### Formal obligations

Update `formal/MODEL.md`, `formal/spec/Model.tla` and `formal/lean/Model.lean` with the first semantics change. Extend the small model with two ordinary input keys, at least three transitions, two possible values plus absence, one nested owner, a pending result, one proposed effect, mutable current values, a seal, and a maintenance action. Use bounded instance sizes and separate configurations for publication and replay if the cross product is too large.

Represent a cached leaf as (seed, input, reads, continuation, stop) and a used root as a list of such leaves. The specification may expand lists. Define `Valid` by induction over exact inputs, direct witnesses and valid children. Define `Expand` as the ordered read union folded by common scope. Model a snapshot taken before record with an intervening write. Model sequences of appends, equal timestamps, late publication, invalidation, a fresh attempt, parent sealing, dropping a loop, automatic undo and reclamation.

Prove the following statements. Make each mutation violate a named property with an actual trace.

| Property | Required statement | Mutation |
| --- | --- | --- |
| ReplayEquivalence | Valid reused prefix followed by evaluation equals cold evaluation in continuation, dependencies and proposals | Omit an absent read |
| CutoffSound | Reuse after recompute requires equal complete state, seed, position, compatible stop and valid remaining dependencies | Compare final text only |
| NoStaleGate | A changed live witness before the binding recheck prevents acceptance, approval visibility and admission | Ignore a used child edge |
| ProposalsArePrivate | No transition alone owns, sends or withdraws an effect | Publish one proposal early |
| SealFinal and SealedEffectsKept | A sealing run retains its exact output and ownership through maintenance | Delete an object while a seal reaches it |
| PrefixStable | Published ordinals never change and restart never publishes an ID twice | Order published events again by submit time |
| PruneInvisible | Removing unreachable cache data cannot change any live read, response or decision | Remove the last shared request root |
| Progress | With finite changes, terminating transitions and eventual answers, a fair runtime finishes or settles at a real wait | Mark forced leaves dirty forever |

In Lean prove the empty prefix, one-step reuse, concatenation, nested expansion, equal-state cutoff and unreachable deletion lemmas. Derive observational equivalence by induction assuming deterministic transitions. Keep existing acceptance, seal and ownership theorems. In TLC add `Replay.cfg`, `Publication.cfg` and `Mut_Replay*.cfg` and `Mut_Publication*.cfg` with bounded traces. Run all existing configurations as well. A mutation is successful only when its intended invariant fails.

## 10. Validation specification

### Build a cold reference and compare every boundary

Create `tests/scenarios/test_incremental_loops.py` with the existing `engine` and `simulate` fixtures. Add a pure SDK oracle in `tests/sdk/test_replay.py`. For a generated case, clone the snapshot, timer map, held list and recorded-answer dictionary. Execute the old loop or an explicit Python transition loop without reuse. Independently execute the optimized path. Supply missing keys from the same snapshot and record scripted responses once by fingerprint. Never issue real model calls in the comparison. Normalize random run IDs, connection IDs and implementation-only object handles. Compare:

- Status including no-decision, finished, errors, waits, suspended keys, deadlines, output, state and stop.
- Expanded premise and peek keys, presence, values, scope promotion, origins of holds and movement. Include pending and failed attempts.
- Observation request bytes after expansion, fingerprints, answer reuse, approvals, visible queue, rejection counts, edited material, tool output ordering, usage and log entries.
- Declarations including order, key, args, detail, scope, commitments, ownership, held state, child references, retractions, seal generation and action invocations. A reused observation must not increment the external call count.
- Engine-derived due and rollback membership at quiescence, sealability, committed IDs, active dependency set and values reachable through archive/export.

For the randomized suite use Hypothesis with at least 200 deterministic examples per small-model property. Generate streams of up to 30 actions including append, suspend, answer, approval, timeout, expire, change, revoke, undo, fail, abandon, advance clock, restart and maintain. Retain minimal failing examples and a printable ordered operation trace. For expensive cross-engine runs replay at least 20 fixed seeds selected before testing, including minimized failures. Run at every supported interruption point, including worker loss after Fetch and runtime loss after an observation result but before the next run.

### Deterministic acceptance cases

Use explicit counters per callback and per external request. Count successful semantic executions separately from in-invocation misses. For exact callback counts prefill every required snapshot value or measure the final attempt. For cumulative work count all attempts. These are new tests to implement.

| Test | Stimulus and expected result |
| --- | --- |
| Clean resume | 13 transitions use distinct row keys and finish. Run again with only an unrelated body key changed. Zero transition callbacks, identical result, unchanged live premises |
| Earliest dirty | Transition 5 reads a value and returns its parity. Change 2 to 4. Execute only 5, replace its read, reuse 6 through 12. Set 4 back to 2 and verify the new dependency still triggers |
| Divergence then convergence | Change 2 to 3 at 5. Let 6 consume the parity and reset it to zero. Execute 5 and 6 only. Dirty 10 independently and require 10 too. Reject suffix reuse when stop or proposals differ |
| Unfinished recomputation | Make 5 wait after invalidation. Change a dependency of old 9 while waiting. No new approval or call from candidate 9. On convergence recheck 9 before use |
| Nested reads | Parent 3 calls a three-step child. Invalidate child 1. Re-enter parent 3, skip child 0, run child 1 and reuse the rest if equal. Seal the outer iteration. Later changes cannot rerun it |
| Changed inputs | Change an unexposed tool binding without changing its JSON schema, or switch manifest build. Re-evaluate from zero. Equal logical requests still reuse recorded answers |
| Scope promotion | Same key in two siblings, then in a body and child. Seal one sibling, change the key and compare promoted scope and admission with cold evaluation. Include absent, null, false, zero and exact decimals |
| Held peeks | Change a peek while waiting for a model. Preserve the held value on answer progress. Change a same-scope premise to release it. Test a new outer message, promoted peek and timeout race |
| Freshness | Expire an observed answer used only by a skipped leaf. Exactly one refresh while demanded. Equal new value allows reuse. A changed value recomputes its dependents. A sealed owner stops refresh |
| Race before record | Pause after the worker reads, change an input, then record. Dirty run cannot pass the gate or seal. Advance snapshot and converge. Repeat after cancellation and reassignment |
| Effects | Two proposals for the same key, approval refusal, edit and retry. Last valid request wins in last-write order. No speculative send. Pending or failed replacement preserves the standing decision. Reissue and compensation IDs match cold execution |
| Agent limits | Test final answer on last allowed call, no valid final, explicit fallback and no-decision. Verify usage, requests, retraction guards and earlier effects. Retry after a recorded answer without another provider call |
| Policy | Revoke a permit from a turn older than the context window. No protected result, derived tool input, assistant text, thinking, summary or retrieved paraphrase reaches the next prompt. Keep user messages and paired IDs. Restore the grant and verify prior withdrawn history stays withdrawn |
| Exact history | Fork one history into two successors. Fetch old and new slices after restart. Edit a materialized list. All stored versions stay unchanged. Confirm identical legacy and compact fingerprints for Unicode, details, defaulted fields and exact numeric cases |
| Events | Publish two equal timestamps and a delayed earlier timestamp after sealing the first. Include duplicate IDs and equal payloads with different IDs. Each accepted ID is consumed exactly once. Crash between position commit and acknowledgment. Append while a page is pinned |
| Undo | Void a middle item, the latest item and a nested child. Compare actual fallback winners, chains, held flags, effects and next generations. Ordinary list shrinks then grows. A voided `ctx.loop` restarts from init. A stopped generation runs no callback |
| Protocol integrity | Forge a root from another case, change a stop flag, claim a dirty block, omit a child, invent a dependency value, exceed size, corrupt an object or use an expired pin. Fail closed without publishing an unverifiable decision |
| GC and restart | Share nodes across runs and across archived references. Maintain during an invocation, after a lost response, after undo and after archive. Reopen from WAL or SQL. Remaining values, effects, memo answers and decision traces match |
| Rollout | Legacy worker with new runtime, feature worker with old runtime, preview, shadow, canary, cold rollback, mixed stream writers and ID reuse. Never interpret a handle as JSON or reuse another case's authorization |

### Scaling experiment

Create `scripts/loop_bench.py` and `tests/examples/test_loop_cost.py`. The script accepts `--engine local|materialize|ddir`, `--mode cold|incremental`, `--sizes` as comma-separated integers, `--repeat` and `--output` for JSON Lines. Include the revision, Python version, backend version, settings, seed and scenario in each row. Cold uses the same worker with skipping disabled and legacy by-value state where supported. Also capture an unmodified baseline before landing changes. Run each series in an isolated case with fresh tables or store. No provider keys are required.

| Series | Construction |
| --- | --- |
| Cursor | N pages, each with a distinct scripted answer and fixed-size cursor. Request the next page only after its predecessor. Repeat with a distinct commit per page |
| Events | N unique zero-padded six-digit strings. Deliver one at a time, settle after each. Then run a backlog variant with all N queued and the first item blocked. Repeat one series with an automatic undo at the midpoint |
| Conversation | N messages of 256 ASCII characters, one 256-character assistant answer per message. One version stores full JSON lists, one persistent history with full prompt and one persistent history with four previous complete exchanges |
| Agent | One decision with H in 4, 8, 16, 32, 64. Script a tool request then a constant-size deterministic tool response per hop, and a valid final result at H. Use one new model result per resume. Repeat with bounded context, and invalidate first, middle and last tool reads independently |
| Fanout | Hold one fixed-size case constant. Seed 1,000 unrelated cases with ten seals and ten declarations apiece. Repeat a lookup with a shared action ref. Fail the current run to force a held transition |
| Lifecycle | Run maintenance every 32 turns and once after the last turn. Capture live usage before and after it, after restart and after archive. Also run with maintenance disabled |

Collect per invocation and cumulative totals. At the worker count attempts, callback entries, skipped leaves, fingerprints, canonicalized bytes, expanded prompts and CPU time. At the runtime count result rows and UTF-8 bytes by query family, serialized protobuf bytes in both directions, fetched keys, timer lookups, wait reasons, bindings and action sends. Keep provider-bound prompt bytes separate from workflow replay. Include observed latency p50 and p95 without provider wall time. Attribute costs to the operation that incurred them.

In SQL use `COPY (SELECT ... ) TO STDOUT` per table on the isolated database and sum chunk lengths. Split intents by kind and requests by format. Report archive bytes separately. Inspect execution plans for actual indexed lookups. Measure maintained arrangement sizes for `current`, seal indexes, replay views, dependencies and reachability on a dedicated idle instance. Record allocation deltas from an empty deployed schema, separate allocated capacity from live records, and include all workers. Discover the installed arrangement-size relation and columns in the catalog, join operator IDs to dataflow names and sum the byte columns per dataflow and worker. If unavailable, explicitly flag memory as unverified and block a memory claim. Never equate table COPY bytes with RAM. For ddir report `sum(len(v.encode()) for v in names._values.values())`, object bytes, number of stored suffixes, process peak memory and WAL bytes separately. Run process-memory measurements in fresh processes.

**Release gates.** Use 32, 64, 128, 256 and 512 for N. Warm up once and collect three measured repetitions. Compare medians at each size. Exclude initial fixed setup from cumulative counters, report maintenance separately, and compare last-quarter means for per-turn metrics. Skip a ratio with zero baseline only if both counts are zero. An unavailable metric is an incomplete run.

- For bounded cursor and event cases at 256 and 512, mean historical seal and declaration rows fetched per turn must remain within 10% plus one row. Require zero fetches of unrelated historical payloads. Adding unrelated cases cannot increase these result counts. Include an index-plan check for hidden full scans.
- For the last two doublings, added live payload bytes, cumulative workflow wire bytes and live ddir interned text grow at most 2.2× for bounded cases. For block metadata allow 2.5× and record the number of roots and edges. For a straight append to a forest require fewer than 2N distinct sequence blocks excluding empty sentinel and stack nodes. No retained historical suffix arrays.
- Require at most 2.2× live payload bytes for exact shared-history chat after maintenance, including durable prompt parts, seals and reads. For full-history calls report expanded input separately and expect approximately 4× cumulative provider input. For the four-turn window require at most 2.2× expanded input. If a single open exchange grows without bound, use an explicit per-hop byte budget for that benchmark or report it as full context.
- A clean stopped loop executes zero reusable callbacks on re-entry. No completed clean hop is re-fingerprinted. Across H sequential answers, ask exactly H distinct model questions. For H of 16, 32 and 64, callback entries and fingerprint counts including bounded misses must grow at most 2.2× per doubling, excluding deliberately forced leaves reported separately. Check dirty-region execution against the exact callback sets above.
- On a changed single dependency with identical output, observe no work proportional to the entire suffix. Instrument distinct block visits and require at most `8 * ceil(log2(H + 1)) + 8` for one isolated change, excluding payload decoding and the changed callback. Profile arrangement churn as well as endpoint reads. Investigate any persistent quadratic engine CPU or maintained bytes even when table and worker gates pass.
- Compare engine memory deltas over at least two doublings beyond the allocator's first fixed-size allocation. Target at most 2.5× for bounded workloads. If too small to resolve, increase N or use a fixed number of independent copies of the same series. Publish raw measurements, including negative results. Wall time alone is not a correctness gate.

### Reproduction commands

Use a disposable development instance and Python 3.13 with uv. Docker, Git, a Rust toolchain for ddir, Java with TLC and Lean via elan are required for the full matrix. The baseline targets Materialize v26.47.0 and Lean v4.31.0. The ddir build script checks out its pinned differential-dataflow revision in a separate cache. The formal runner expects `formal/.tools/tla2tools.jar`. Supply a compatible TLC tools jar there. The paths below assume a shell at repository root. The new tests, script and configurations named here must be created as part of the implementation.

```sh
uv sync
docker run -d --name mz-loop-test -p 127.0.0.1:16875:6875 materialize/materialized:v26.47.0
export MZ_URL='postgresql://materialize@localhost:16875/materialize'
export MZ_REQUIRED=1
uv run python -c 'import os, psycopg; psycopg.connect(os.environ["MZ_URL"]).close()'
scripts/build_ddir.sh
export MZ_WORKFLOWS_DDIR_SERVER="$HOME/.cache/mz-workflows/differential-dataflow/target/release/ddir_server"
test -x "$MZ_WORKFLOWS_DDIR_SERVER"

scripts/gen_proto.sh
uv run python -m tests.protocol.vectors
uv run python -m tests.protocol.fixtures
uv run pytest -q -rs tests/sdk tests/protocol tests/agent tests/runtime
uv run pytest -q -rs tests/scenarios/test_incremental_loops.py
uv run pytest -q -rs tests/scenarios/test_held_peeks.py tests/sim/test_undo.py
uv run pytest -q -rs tests/ddir
uv run pytest -q -rs tests/examples/test_cost.py
uv run pytest -q -rs tests/examples/test_loop_cost.py
for suite in tests/engine/test_*.py; do uv run pytest -q -rs "$suite" || exit 1; done
uv run pytest -q -rs tests/scenarios tests/sim tests/e2e tests/integrations
uv run ruff check .
uv run ruff format --check .
uv run ty check
git diff --check
```

If the container has not accepted connections yet, repeat the connection check before proceeding. Run engine files serially. Confirm the scenario output includes both engines and no skipped required case. Inspect regenerated fixtures. Existing identity vectors and old negotiated messages must remain compatible. A pre-existing strict xfail on timing in `test_cost.py` may become an XPASS. Verify the improvement and update the expectation deliberately.

```sh
mkdir -p /tmp/mz-loop-results
for engine in local materialize ddir; do
  for mode in cold incremental; do
    uv run python scripts/loop_bench.py --engine "$engine" --mode "$mode" \
      --sizes 32,64,128,256,512 --repeat 3 \
      --output "/tmp/mz-loop-results/$engine-$mode.jsonl" || exit 1
  done
done
export JAVA="$(command -v java)"
test -r formal/.tools/tla2tools.jar
JOBS=1 WORKERS=2 formal/spec/check.sh Replay Publication
JOBS=1 WORKERS=2 formal/spec/check.sh
formal/lean/check.sh
formal/lean/check.sh axioms
```

Inspect the TLC verdict column for every configuration. The script can exit successfully even when it prints `UNEXPECTED`. No unexpected verdict, tool error, new axiom or admitted proof is allowed. Keep the JSONL, seeds, query plans and failure traces with the review. Stop only the disposable service created for this validation when finished.

## 11. Definition of done

A handwritten reactive loop and the native agent use the same public transition and history machinery. In both engines a clean prefix resumes without walking or rehashing its history. A changed dependency is visible to the next binding recheck, and a recomputation can converge before the end. Completed outer turns remain fixed. Exact historical state, request identity, audit and undo survive maintenance and restart. Legacy behavior has an explicit compatibility test and an operational rollback path.

Ship only with cold-versus-incremental parity, verified cross-engine traces, the formal checks, the scaling report and a successful canary. Keep a failing workload visible if it explicitly consumes unbounded history. The report must separate the cost of that consumption from the cost the engine imposes on every loop.
