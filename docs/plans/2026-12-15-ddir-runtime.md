# Add a DDIR runtime for materialized workflows

**Status** · Original implementation plan, 2026-12-15. The [native source time rules](../../formal/MODEL.md#native-source-time) supersede the separate clocks and Python timer scheduling described below. Since 2026-12-28 this engine is on `main` and the SQL engine is on `sql-runtime`. The branch rules below are historical.

Build DDIR as the sole workflow engine on `ddir-runtime`. Never merge this branch into `main`. Keep the Python SDK and WebSocket protocol. Use a separate checkout of the [SQL baseline](https://github.com/sjwiesman/mz-agents/tree/a63416b7f4b2678349b2f11915764d234c78bd30) for comparisons.

Keep the SQL engine on this branch until the first DDIR workflow runs end to end. The first useful milestone is a working Python quote that reads two Materialize views at one pin, publishes a live result back to Materialize, and repairs it when a price changes.

The research question is whether DDIR can keep the state needed for the **next** decision and handle internal transitions itself. Measure how much history, Python work and coordination this removes. A translation of every SQL view would miss the main experiment.

## What goes where

| Component | Owns |
| --- | --- |
| Materialize | Application SQL, indexed input projections, readiness, a source clock and indexed public output views |
| DDIR | Versioned state, conflict resolution, workflow graphs, work selection, local decisions, reservations and receipts |
| Python runtime | Move closed batches, manage worker connections and pins, check messages, serve reads and publish output changes |
| Python worker | Run workflow code, loop turns, provider handlers and model calls through the existing SDK |

Use one uninterrupted bridge and one DDIR program per installation. Start with a fresh database and empty engine state. Assume definitive provider replies. A broken connection, malformed batch or lost frontier ends the experiment. Rebuild from fresh fixtures. Recovery, replay, upgrades, rolling deployments, distributed ownership of the bridge and cross-system transactions are out of scope. Preserve correctness during normal concurrency, including slow workers.

## The execution model

A **workflow instance** is a workflow and row key. Its current root points into a graph of saved calls. An **invocation** is one request for Python work. It can propose a whole graph, one new helper, or several loop nodes. OCC checks which writes can enter the state. The live graph checks which saved reads still match. A write can win while its result is already stale. Keep both checks.

Use [root feedback](https://github.com/TimelyDataflow/differential-dataflow/pull/1094) to carry state from one logical time to the next. Use recursion inside a named scope to settle dependencies within one time. This combines [Beyond IVM](https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-20.md) with the [ordered resolver](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/prefix.sql).

```text
opening state ───┐
                 ├─ resolve this batch ──► closing state ──► live views and work
new inputs ──────┘                               │                   │
                                                 │                   └─► Python
                      next opening state ◄───────┘                         │
                      later input batch  ◄─────────────────────────────────┘
```

For each scalar DDIR epoch E, starting at 1, use this order.

1. Apply a complete group of input changes. Advance guarded versions for changed values, absence, readiness and limits. Preserve distinct source times, including A → B → A.
2. Resolve eligible replacements of existing pending decisions and ordinary proposals against the opening state. Keep the existing tie order of input revisions, then resolutions, then tickets. Apply each ticket atomically. Use the closing state for reads and outputs at E.
3. Compute validity, demand, desired actions and eligible internal transitions. Carry selected internal work to a later epoch with its expected versions. Never form a same-time cycle through a decision that removes its own cause.
4. Match available worker slots to executable work. Emit timestamped invocations. Keep unmatched demand live. Consume replies at a later open epoch, even when they arrive immediately.

Send worker proposals, completions and free-slot notifications once. When represented as one-tick DDIR inputs, supply +1 at E and −1 at E+1 together. Persistent facts such as prices follow their actual updates. Use stable IDs and consolidated changes. A retraction of a proposal must never reverse a committed answer. Drive another tick when feedback needs it, including on an idle source. Stop advancing for internal work once only external input, a deadline or a worker can make progress.

### What survives an epoch

| Feedback state | Key | Retain |
| --- | --- | --- |
| Committed heads | Scope and key | Winner, value and original version, including versions needed to reject stale reads |
| Graph | Owner and evaluation ID | Nodes reachable from current or retained roots, plus eligible detached repairs |
| Dispatch | Slot and invocation ID | Outstanding assignment, pinned epoch and target until completion |
| Effects | Resource and operation ID | Open calls, current receipts, applicable refusals, seals and unexpired charges |
| Capacity | Lane | Net units and fixed holds, with pending changes on the decision that owns them |
| Decisions | Workflow and business key | Pending or terminal binding, original identity and time |

These are logical records. Store each fact once and derive indexes and projections from it. For example, the proof head selects the current root. Keep graph nodes out of the generic permanent key map so a fresh batch ID cannot pin every node forever. Derive stale calls, demand and available capacity as views. The DDIR path should have no assignment relay that writes timestamps back to the database, no proposal checkpoint copier and no client-side winner selection.

### Pins, time and retention

Use the [vendored DDIR server](../../vendor/differential-dataflow/interactive/server/README.md) built from [this checkout](../../vendor/README.md). Keep three values distinct.

| Value | Use |
| --- | --- |
| DDIR epoch E | Order engine transitions, identify versions, and read every worker-facing arrangement as of E |
| Materialize time M | Latest closed source time represented in E, in milliseconds. Drives deadlines, TTLs, windows, promotion and public admission times |
| Invocation ID | Bind one worker exchange to its private context, E, M and the expected root version |

Several engine epochs may share M. Never use E as a date. Preserve the wire field `read_at=M` because [the worker](../../src/mz_workflows/sdk/worker.py) and [the evidence checker](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/evidence.py) compare it with absolute deadlines. Resolve the invocation ID to E inside the runtime. Use E as the ordinary version bound only for state known through E. Bind-once keys still use zero. Settlement and pending replacement still use the exact predecessor version.

Pin at **assignment**. A job might first be needed at 10, change destination at 11 and get a worker at 12. Run it with the destination at 12. A rate change at 13 cannot slip into a delayed fetch for that invocation. A requirement to capture a fleeting condition at 10 belongs in a standing dataflow rule, such as resolution of a pending decision. A delayed Python invocation cannot provide that guarantee.

- Advance every contributing input past E, including idle reply inputs. Consume `tail ... as corgi` progress and consolidate by time before dispatch. A positive row by itself is insufficient. Use keyed `peek ... as-of E` for driver, rows, cached children, missing keys, receipts and budgets. No per-fetch global `spin`.
- Register pins before advancing the trim floor. Bound it by the minimum of the first undrained assignment time and every queued or active pin. Respect each output's own progress and any export readers. With a dynamic read set, protect all possible lookup traces. Release a pin after the last lookup and verification. Protect referenced state separately until the proposal resolves.
- Continue feeding and sealing while workers run. Release old snapshots with `trim`. Logical graph retention, business facts and physical trace compaction are separate obligations. A slow worker can delay compaction. It must never stop unrelated writes.
- A denied, failed or stale attempt can leave identical demand. Consume the matching completion, return its slot and reconsider that demand even without a new input diff. An old completion cannot clear a newer assignment. Permit independent owners to proceed in parallel.

### Minimal Materialize bridge

Reuse the [input adapter](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/install.py). Install the public result relations before running the application's setup hook, then bind the input views. This order matters for [trade booking](../../examples/workflows/trading/inputs.sql), whose driver reads final bindings and whose outcome view reads pending decisions.

**In.** Subscribe once to an indexed union of tagged application inputs and readiness markers with snapshot and progress. Buffer signed rows until progress passes their timestamp. Apply each timestamp as a unit, preserving multiplicity. An empty ready view, a blocked source and a duplicate key have different meanings. Wait for a closed initial snapshot before granting work. Drive clock advances from closed Materialize progress, including when no business rows change. Coalesce empty intervals up to the next due deadline.

**Ordering.** A single pump assigns E and seals complete inputs. For a batch of returned work that needs a fresh source cut, read a Materialize timestamp from an indexed clock anchor after collecting the replies. Drain subscription progress strictly past that time before resolving them. Never move M backwards. Buffer later source times or use a newer complete cut. Use the same barrier for a fresh external delivery check. Validate this under idle inputs in stage 1. If progress stalls, append a batched fence marker to the subscribed union and use its closed native time. Workers continue submitting blindly. No worker waits for its own verdict to submit another result.

**Out.** Start with one append-only Materialize table of typed relation tags, logical keys, epoch, payload and tombstone. Buffer output tails to a common complete epoch. Collapse replacements to one value or tombstone per key and publish all changed relations for that epoch in one transaction. Ignore empty batches. Indexed latest-by-key views hide tombstones after choosing the latest row. Preserve the existing public materialized output views. Maintain an indexed list of superseded mirror rows for optional deletion through maintenance. Measure mirror growth separately from DDIR state.

**Feedback.** A worker reading another workflow uses DDIR directly at E. Application SQL over mirrored outputs returns through the input subscription at a later M. Suppress unchanged projections. Guard permanent decisions against their actual binding keys even if a mirrored driver is behind. A pending reply must name the original admission. External SQL readers see an asynchronously published prefix and can observe newer upstream facts alongside it. Do not promise a synchronous cut across engines. If a use case requires that cut, keep it on the Materialize runtime.

## Implementation sequence

Each stage should land separately with its tests. Make unsupported features fail at install time. Never route part of an application to the other resolver.

### 0. Make the experiments reproducible

- Build the vendored server with [scripts/build_ddir.sh](../../scripts/build_ddir.sh). Add a temporary-server fixture and a small client in `tests/ddir/`. Use the resulting `MZ_WORKFLOWS_DDIR_SERVER` path. Require the server for DDIR integration tests. Keep SDK and protocol tests independent of it.
- Check in the root-feedback resolver and timestamp tests. Exercise explicit times, signed inputs, progress, keyed peeks, empty answers, trim and rejected late writes. Test a root variable with nested recursion on one and four dataflow workers.
- Define a typed representation for keys, JSON values, IDs and optional fields. Start with reversible UTF-8 bytes and fixed tuples. Check round trips, key order, negative quantities and arithmetic bounds. Preserve exact identity and avoid an unbounded Python dictionary of historical values.

**Exit.** The same seeded trace matches a serial oracle on every closed epoch. A delayed fetch sees an old value and an absent key after later writes. A peek before closure or below the retained floor fails. A reply cannot write into a closed time.

### 1. Build a vertical slice

- Add `src/mz_workflows/runtime/` with an engine entry point, server transport, bridge and static DDIR program. Invoke it directly from the integration test. Keep the SQL CLI working until the quote passes. Keep `serve`, `App` and worker frames unchanged. Check the manifest at startup.
- Extract the small pinned lookup boundary from [graph.py](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/graph.py). Share frame validation, ledger and codecs. Keep engine-specific scheduling and storage separate. Start with a single worker and a single live root, including driver and dynamic read witnesses. Use the stage 0 resolver for the proposal's node batch and root writes.
- Implement both bridge directions. Publish `mw.workflow_outputs` and `mw.decision_status`. Add a quote fixture with order A17, three boxes and a West rate of $4. Pause Python after it starts, change West to $5 and resume it.

**First workflow.** Run the quote through the real bridge, DDIR resolver and Python worker with no SQL engine objects installed in the test database. Verify that the worker sees $4 at its pin. A stale $12 result cannot appear as current at the newer engine cut. The output converges to $15. Changing East causes no invocation. Confirm withdrawal, duplicate keys, missing values, idle clock progress and clean shutdown. Trace the exact epochs through Materialize, DDIR, the socket and the output mirror.

**Switch engines.** Once the quote passes, make a separate commit on `ddir-runtime` that wires [the CLI](../../src/mz_workflows/cli.py) directly to DDIR. Remove the SQL resolver, engine views, relays and engine-specific maintenance from this branch. Keep the input adapters, application SQL, indexed output views and bridge maintenance. Reject unsupported features at install time. Keep shared test fixtures and port scenarios as each feature lands.

**Exit.** Run the same quote again through the CLI in a fresh database. Check that it still converges to $15 with the SQL engine removed. Run the SDK and protocol suites. All subsequent SQL comparisons use the separate baseline checkout.

### 2. Generalize OCC and assignment

- Carry committed values and original versions across epochs. Resolve only this epoch's contenders, checking read-only accesses as well as writes. Losing a key loses the ticket. Include bind-once, guarded revisions and multiple writes. Keep versions for relevant absences even after payload reclamation.
- Add timestamped worker slots and deterministic matching. Start with one active evaluation per owner and parallel work across owners. Deliberately inject duplicate proposals to verify OCC independently of assignment. Compare bounded matching against a simple baseline and check for starvation on hot owners.
- Reuse the same operation order in a serial reference and the installed SQL resolver. Include a losing middle ticket that otherwise blocks a later winner, long conflict chains, empty epochs, delayed old reads and same-time ties.

**Exit.** All verdicts, winning values and versions match for identical input and proposal schedules. Overlapping jobs make progress without an owner lock, a Python winner selection loop or a retained proposal log. Under a fixed live key set, verify that old ticket state shrinks after trim.

### 3. Move graph maintenance and loops inside DDIR

- Project winning batches into typed nodes, ordered reads and child edges. Track current roots, previous complete roots, detached repairs and active membership following [nodes.sql](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/nodes.sql). Only active members contribute declarations. Reuse requires a valid proof and the exact scoped question.
- Implement [invalidation, first issue and demand](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/graph.sql). Propagate invalidity through child calls and workflow output reads. Follow demand only down the first broken path. An unavailable producer blocks its consumer.
- Let DDIR repair equal children and join matching loop halves. A changed answer can require a new Python call. Keep the SDK's range construction, stop bit, actual end, state matching and transition budget. A delayed child cannot attach past a root change. Retain any node referenced by an outstanding invocation or prove the reference will lose its version check.

**Exit.** Port the native graph, ownership, repair, loop cost, wait and recovery cases. A $4 to $3 rate change inside a low band repairs the parent without Python. For the seven-box example, changing box 5 from 3 to 4 kg runs only turn 5. Changing it to 9 kg runs turns 5–8. No Python repair writer, no full subtree transfer on a hit, and no obsolete graph growth after pins drain.

### 4. Add reservations, effects and time

- Derive desired actions, ownership, collision checks and open operations from current proofs. A winning reservation occupies its resource and budget. Keep an open operation until a matching settlement. Recheck the exact operation and live target at a fresh cut immediately before sending. Record a skip if permission has gone. After send, settle the actual answer even if the owner changed. Deduplicate by operation ID.
- Handle observations, TTLs, budgets, timers, commit, maintain, undo, shared identities and promotion. Seal steps and transfer local receipts within DDIR using a separate authorization phase. Preserve the cancellation window documented in the [freeze experiment](2026-12-14-freezes.md). Keep SDK sagas and compensation on the existing primitives.
- Use trusted, versioned transitions for internal changes. Keep everything that competes for the same resource or quota in one arbitration order. Exercise the feedback path when no new application data arrives.

**Exit.** Pass the behavior covered by effects, freezes, lifecycle, reconciliation and worker concurrency tests. Verify cancellation before and after delivery, duplicate outcomes, refusal, cleanup budget and expiry at equality. Only external calls and real user computations require a worker.

### 5. Add capacity and final decisions

- Extend the same resolver with signed units, fixed holds, current prices and per-lane ceilings. Check gross requirements across all lanes. Earlier winners count and a ticket cannot fund itself. Preserve `retry`, `wait`, `deny` and `accept`, including selective fallback writes. Keep [policy evaluation](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/accounting.py) in trusted Python and arbitration in DDIR.
- Add local allocations, sampled remaining stock and application reconciliation. Keep the sample start bound, overlapping purchases and permanent acquisition identity. Prove cleanup cannot charge twice or free capacity too early.
- Bind final results by business key, including atomic pages. Validate driver, dynamic reads, absent keys, readiness, price and limit versions. Complete final results bypass the live graph. Pending admission freezes the proposal and holds. Resolve the first eligible upstream outcome and its adjustments together. Keep reviewer policy and deadline selection in application SQL.
- Mirror final bindings, pending decisions, final outputs, capacity balances, usage, operation history and required registration metadata. Keep milliseconds in public time columns and separate them from conflict versions.

**Exit.** Run checkout, warehouse and trading end to end. Check the desk's SQL dependencies, simultaneous votes, expiry at equality, driver withdrawal, price changes during review, stale mirror feedback and multi-resource contention. Prove a one-source-timestamp eligible outcome is captured even if no Python worker is free.

### 6. Evaluate the experiment

Run the same application fixtures against separate installations. Include a scripted agent using the existing WebSocket harness so model randomness does not hide a runtime difference. Compare outputs, effects and safety at common logical cuts. For free-running races check permitted outcomes, then replay identical ticket schedules to isolate semantic differences.

Measure cold start, steady throughput, p50/p95 latency to visible output, Python calls, peeks and bytes, per-epoch work, memory before and after trim, and mirror lag. Vary independent owners, hot keys, loop length, slow workers and idle periods. Keyed peeks create temporary dataflows on this server. If that dominates, test persistent request/answer arrangements with explicit pin semantics before changing the worker protocol.

**Exit.** Publish a side-by-side report. Report whether DDIR delivers equivalent observable behavior, bounded growth for bounded live state, and less coordination or a measured performance gain. Keep both branches independent regardless of the result. Permanent business facts, retained snapshots and application history must be accounted for separately. If exposure to stale cross-system inputs changes a decision, narrow the supported topology or retain that workload on Materialize.

## Evidence and first checkpoint

Local scratch tests on `717586b1` exercised ordinary version checks across 100 batches and 767 tickets. Both one and four DDIR workers matched a serial reference with 540 retries. Separate server probes confirmed timestamped tails, reads at an older retained epoch, absence, rejected writes into closed time and refused reads after trim. These probes do not cover the complete engine. Stage 0 makes them repeatable in the repository.

The first review is after stage 1. Demonstrate one end-to-end invocation and a delayed read before investing in the larger graph. Keep the [protocol contract](../protocol.md) and [formal model](../../formal/MODEL.md) as references throughout. Any change in engine semantics must update the Markdown, TLA+ and Lean models together and pass both formal check scripts.
