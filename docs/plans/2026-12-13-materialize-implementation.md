# Implementing materialized workflows on Materialize

13 December 2026 · [Design](2026-12-12-materialize-rewrite.md) · [First change](#0a-turn-the-repair-example-into-an-executable-contract) · [First milestone](#first-milestone-the-invoice-demo)

**Start by proving that Materialize can select the next function to invoke.** Feed it recorded traces without a worker. A changed receipt should run one helper. If the answer stays equal, the parent should stay idle. If an earlier guard changed, the helper may no longer be needed. Prove both cases and measure what happens to a long, untouched loop suffix before committing to a storage layout.

The first runnable milestone is an invoice workflow over real Materialize and a real WebSocket with scripted providers. The final milestone adds measured incremental loops and a supervisor with read-only specialists. The [one-edge SQL example](data/2026-12-13-node-repair.sql) demonstrates the starting point. Checkboxes track progress on the implementation branch.

## Delivery order

Treat each checkbox as a reviewable change. Commit it with its tests and evidence. The numbers match the [design stages](2026-12-12-materialize-rewrite.md#7-build-order-and-acceptance-gates). Work in order within a stage unless the diagram shows independent work.

```text
0A Trace tests ─┬─ 0B SQL graph → 0C Span costs ─┐
                └─ 0D Ownership and publication ─┘
    ↓ both paths pass
1A Inputs and outputs → 1B Worker contract → 1C Pinned invocation
    ↓
2A Decisions and timers → 2B Admission → 2C Receipts and waits
    ↓ invoice demo
3A Observations and seals → 3B Budgets and retries → 3C Maintenance
    ↓
4A SQL spans → 4B Batched execution → 4C Replay equivalence
    ↓
5A Agents and specialists → 5B Scaling and final checks
```

### Repository strategy

Use a dedicated implementation branch based on this plan. Keep the prototype available through Git at `5bb11a5`. Start with isolated tests and draft SQL. Once stage 0 passes, replace the package on the implementation branch with a minimal working package and add one feature at a time. Keep the project name and Python 3.13 toolchain. Avoid a second installable engine, compatibility modes, data migration or protocol negotiation.

| Target area | What to build or carry over |
| --- | --- |
| `src/mz_workflows/runtime/sql/` | Ordered static SQL for facts, outputs, inputs, evidence, demand, publication, effects and retention. Generate only the input adapter. |
| `src/mz_workflows/runtime/` | Installation, indexed transactions, subscriptions, WebSocket routing, verification and serialized appends. Every work item must be reproducible from SQL after process loss. |
| `proto/`, `src/mz_workflows/protocol/` | One new protobuf contract. Keep useful canonical encoding tests and adapt [typed framing](../../src/mz_workflows/protocol/framed.py). Rebuild identities and proof validation. |
| `src/mz_workflows/sdk/`, `src/mz_workflows/agents/` | Stateless registry and invocation, the seven primitives, loop and wait helpers, then the native agent library. Keep provider dependencies optional. |
| `tests/`, `formal/`, `scripts/` | Port invariants, counterexamples and measurement techniques. Preserve the original measurements separately from rewrite results. |

Inventory old suites by invariant before replacing them. Move retained cases into the new test tree as their stages land. Remove the client, events, approvals, DDIR, old protocol, generated per-workflow engine, lifecycle machinery and unused integrations with their dependent examples, scripts and dependencies. Update package exports, entry points, lockfile, contributor instructions and CI together. A minimal installer, runtime launcher and worker launcher suffice. Operations, rollout tooling and multiple concurrent runtime writers remain out of scope.

## Stage 0. Prove the data model

### 0A. Turn the repair example into an executable contract

- [x] Add `tests/engine/test_node_repair.py` and an isolated Materialize fixture. Start from the [SQL example](data/2026-12-13-node-repair.sql). Separate DDL and stimuli. Follow the scratch database lifecycle of the [engine harness](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/tests/engine/harness.py) without importing the prototype dispatcher. Make every expected result an assertion. Drop only this test's database in `finally`. [Trace tests](../../tests/engine/test_node_repair.py) and [cold reference](../../tests/reference/trace.py).

Use one trace format for the rest of the project. Each case names the input change or inserted fact, the expected indexed work sets, the standing decision and the observable result. Assert empty sets too. First reproduce these rows in order.

| Change | Next work | Standing hold |
| --- | --- | --- |
| Accept parent p1 using child c1 over A | None | Present |
| Disable the guard and route to B together | Invoke parent only | Present |
| Restore guard before executing the parent | Invoke child only | Present |
| Record c2 over B with the same value and no hold | Rebind parent to c2 | Present |
| Change B before accepting the repair | Withdraw repair, invoke child | Present |
| Restore B, record and accept the repaired parent | None | Absent |
| Change A | None | Absent |
| Change B, then record a different child value | Invoke child, then parent | Absent |

This child models an effectful transition. Repeat with a read-only `compute` child and a parent-owned hold. Build a small cold reference in `tests/reference/` that executes from scratch against scripted values and receipts. Compare results, read sets, waits and declarations. Count actual invocations separately because the cold path deliberately repeats work.

Run this check once the new test exists.

```sh
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_node_repair.py
```

### 0B. Generalize from one edge to a graph

- [x] Replace the fixture's hard-coded guard and single child with immutable nodes, ordered witnesses, child edges, declarations, waits, attempts and acceptances. Implement the [indexed interfaces](2026-12-12-materialize-rewrite.md#durable-facts-and-indexed-interfaces) for `direct_mismatches`, `invalid_evaluations`, `reusable`, `demanded`, `due_nodes`, `repairable` and `publishable`. Use ordinary joins and reductions first and WMR for recursive closure. The harness may append the binding selected by a view. It must never choose which child to repair. [Graph SQL](../../tests/reference/graph.sql) and [verified batches](../../tests/reference/graph.py).

Test two invalid siblings, a shared grandchild, a changed parent read before and after a child, expired evidence, a suspended path and a stale reply for a superseded attempt. Reject cycles and unknown references. Verify a new binding changes which future inputs wake the root. Use a negative control that compares only return values and demonstrate the lost dependency.

### 0C. Measure the failure mode before fixing the schema

- [x] Build exact, balanced spans from synthetic traces of 64, 256 and 1,024 transitions in `tests/engine/test_span_cost.py`. Keep the prior accepted root, suspend at position zero, mutate a passive leaf, resume, converge and stop early. Record changes in recursive membership, demand, validity, declaration selection and retirement separately. Save query plans and counts alongside the [old baseline](2026-12-12-materialize-rewrite.md#the-loop-cost-contract). [Experiment](../../tests/engine/test_span_cost.py) and [logical changes](data/stage0/README.md).

**Block the layout if** moving a root between roles still relabels its descendants, a dormant suffix issues work, or one equal-output leaf forces a full walk. Compare shared child IDs before descending through changes. Isolate real differences such as removing many holds. If costs still grow with the untouched suffix, revise the SQL and rerun this experiment before wiring the SDK.

### 0D. Settle decisions that affect storage

- [x] Drive publication, absence, waits, admission and retention with hand-written traces and a minimal formal model. Use the [recommendations](2026-12-12-rewrite-recommendations.md) as hypotheses. Record the selected rule and counterexample with each test. These choices require evidence before the corresponding production path ships. [Ownership traces](../../tests/engine/test_node_ownership.py) and [formal checks](../../formal/MODEL.md#graph).

| Design question | First rule to test | Counterexample that must pass |
| --- | --- | --- |
| 1, 8. Output validity and readiness | Keep accepted values and current status separate. Require positive readiness for absence. | Suppress inputs during a backfill. Restore with one genuine removal. Only that resource can clear. |
| 3. Feedback | Start with acyclic declared workflow dependencies. Review actions that can remove their own driver. | Reject a declared cycle. Demonstrate that a reversible action on a self-removing driver can oscillate and exclude that example from supported patterns. |
| 2, 5. Ownership | Track standing intent, confirmed provider state and pending awaits independently. Reconcile against confirmations. | Hotel succeeds, flight refuses. Catching the refusal retains the declared hotel. A later complete omission clears it. A delayed provider echo cannot cause a duplicate. |
| 4, 9, 12. SQL and scaling | Maintain demand independently of validity and retention. | Discard all process state and derive the same work sets. Suspending a prefix leaves the retained suffix untouched. |

### Stage 0 findings

The eleven Materialize cases passed on v26.47.0. The [span measurements and plans](data/stage0/README.md) support the proposed logical layout. At 1,024 transitions, suspension changed zero accepted members and added two retained proofs. An equal-output repair changed 22 membership rows and zero declarations. These are logical deltas. Actual recursive dataflow churn remains an open measurement.

**A repair must advance the whole active path.** Replacing one edge can leave another read in the same parent stale. Waiting for that parent to become fully reusable before binding it into the root can repeat the same repair forever. SQL selects the path to copy. The writer appends replacement proofs and a new attempt. SQL then selects the next invalid slot. The standing decision stays unchanged until full validation and acceptance.

**Positive readiness is required for cleanup.** During backfill, keep the last accepted return visible and block both sends and clears. A confirmed departure removes it. An awaited hotel can remain applied when the flight is refused. Only an accepted omission permits release. The [feedback trace](../../tests/engine/test_node_ownership.py) also reproduced set → clear → set → clear when applying a grant removes its own driver. Reject declared cycles at installation and exclude self-reversing drivers from supported patterns. Acyclic declared dependencies alone cannot guarantee convergence through external services.

| Inserted facts | Indexed reads and proposed subscription keys |
| --- | --- |
| Facts, evaluations, witnesses and children | Read current inputs by key, invalid proofs by ID and reusable evaluations by scoped node key. Subscribe to due nodes and repair paths by owner. |
| Attempts, declarations, waits and receipts | Read latest proof, demand and pending keys. Subscribe to requests by owner and request, subject to current evidence and authorization. |
| Coverage, departures and acceptances | Subscribe to acceptable proposals by owner and sequence. Read accepted returns separately from current decisions by owner. |
| Operation outcomes | Subscribe to eligible operations by owner and resource. Recheck before admission. |
| Current and standing references | Read retained identities and retirement candidates by evaluation ID. Extend retention to pins, outstanding operations and durable receipts before enabling deletion. |

The [graph](../../tests/reference/graph.sql), [ownership](../../tests/reference/ownership.sql) and [retention](../../tests/reference/retention.sql) fixtures use manually supplied, scoped text IDs and completed insert batches. The tests read indexed work sets directly. Stage 1 must install the actual adapter and indexes, exercise subscriptions and the WebSocket, and recheck pinned evidence. Observation freshness, deadlines, provider costs and specialists remain in later stages.

## Stage 1. Run one reactive function end to end

After all four stage 0 checks pass, build the complete read path before introducing a provider.

- [x] **1A. Install the relational core.** Move the proven SQL into the package. Install durable facts and the indexed `workflow_outputs` materialized view first, then the application adapter, current inputs, status and work views. Compare two apps byte for byte outside the generated union. Test duplicate, missing, present-null and unready keys. Run parameterized `EXPLAIN PLAN` checks for each point query and inspect subscription plans. Exercise a real source-backed projection and a cross-schema input.
- [x] **1B. Define the smallest worker exchange.** Register builds, callable IDs, schemas, codecs and capabilities. Define `Invoke`, `Fetch/Values`, `Lookup/Found` and `RoundResult` with invocation ID and snapshot binding. Implement `rows` and read-only `compute` using the same evaluator. Add fixtures for unknown versus absent keys, exact typed equality, build mismatch, forged reads, unauthorized child handles and an attempt to declare an effect through a nested helper.
- [x] **1C. Connect one worker.** Subscribe to due nodes, repairs and publishable roots. Pin a strict serializable read-only transaction, fetch unknown values as discovered, verify traces against supplied evidence, close the pin and insert facts atomically. Recheck the latest valid proposal under the root lock before appending acceptance. On pin loss discard private work. Restart with a different worker and reconstruct pending work from indexed views.

**Exit** with a read-only version of [the invoice example](2026-12-12-materialize-rewrite.md#1-what-an-author-writes). Change a receipt between two fetches and again before publication. Both fetches see one timestamp and the stale answer never publishes. For a stable invoice requiring ten units, 4 → 5 invokes only `fully_received`, 5 → 10 also invokes `review`. Add a direct parent witness and confirm that it independently wakes the parent. Read the accepted result from SQL and another workflow. Invalidate the first result in a three-workflow chain and verify the last consumer loses eligibility until the chain is current.

### Stage 1 evidence

- [Installer tests](../../tests/engine/test_install.py) compare static SQL across apps, check parameterized point reads and subscription plans, and publish from a cross-schema [load generator source](https://materialize.com/docs/sql/create-source/load-generator/).
- [Protocol tests](../../tests/protocol/test_contract.py) check the generated fixtures, null and absence, scoped references, read-only helpers, schema round trips and snapshot identities.
- [Live read tests](../../tests/engine/test_read_path.py) cover early cutoff, direct parent reads, three dependent workflows, worker replacement, unavailable child reads, confirmed withdrawal and reappearance. In the snapshot race the worker recorded totals of 4, 5 and 10. Only 10 was published. See also [the pin model](../../formal/MODEL.md#graph).
- The [live read tests](../../tests/engine/test_read_path.py) preserve the read-only invoice scenario. The [invoice demo](../../examples/workflows/invoices/demo.py) also exercises action ownership and timers.

This implementation serializes one active worker across roots. The SDK supports registered keyed input projections and directly declared output lookups. It cannot infer the readiness of arbitrary application joins over workflow outputs. Use explicit coverage for derived inputs. See the [wire contract](../protocol.md) for the failure and trust boundaries.

## Stage 2. Complete the invoice workflow

- [x] **2A. Publish decisions.** Add `sleep_until` with absolute temporal filters, a latest attempt and a separate standing decision. Derive declarations from the exact accepted graph. A future timer publishes the prefix. A failed replacement freezes confirmed state. Recheck authoritative absence before accepting a departure. Test changing deadlines, backfill, duplicate keys and reappearance.
- [x] **2B. Admit actions.** Add `maintain` and `commit`, static reconciliation views and a scripted `Act` worker. Serialize conflicting root and resource admissions. Recheck current evidence before recording the frozen request and attempt, then send. Preserve a durable obligation for each commit. Use a fresh operation sequence for each maintained transition. Park uncertain outcomes until resolution. Inject failure before and after each append, send and receipt. Test lost acknowledgments, conflicting payloads and late confirmation after departure.
- [x] **2C. Return receipts.** Implement awaitable handles, `effect_results`, `pending` and `await_demand`. Only requested pending operations may proceed before a complete decision. Use a fresh snapshot to consume a terminal answer. Add SDK-only `ctx.all`. Exercise reversed completion, repeated handles, null, refusal, partial success, A → absent → A and stale evidence mid-wait. A receipt must let the caller construct a subsequent commit. No partial completion should rerun an otherwise unchanged caller while other results remain pending.

### First milestone. The invoice demo

Provide one deterministic command, proposed as `uv run python -m examples.workflows.invoices.demo`, plus an automated test of the same scenario. Use real Materialize, separate runtime and worker processes, deadlines supplied by the invoice view and checked by real temporal filters, and fake providers recording every request. No credentials required.

| Scenario | Evidence to capture |
| --- | --- |
| Start short, adjust 4 → 5, then reach 10 before reminder | One set, helper-only repair, one clear, no reminder and an indexed matched result |
| Remain short until the deadline | Hold persists and one reminder is admitted. Verify the recorded receipt in an awaited variant. |
| Change eligibility after evaluation but before first admission | Neither a stale send nor a stale clear |
| Restart after admission with unknown outcome | Original operation identity survives. No competing operation starts. |
| Remove and restore the driver | Cleanup on confirmed departure. A returning short invoice can reacquire the hold without repeating an admitted reminder. |

Keep providers scripted through this milestone. It proves the decision and recovery paths. Stage 3 extends these tests with external reads, retries and maintenance.

### Stage 2 evidence

- The [invoice command](../../examples/workflows/invoices/demo.py) checks every scenario above. It pauses the writer at the final gate for the two stale requests and runs subscription-driven dispatch for the other scenarios. The worker runs in a separate process and records provider requests in a temporary file.
- [Effect facts](../../src/mz_workflows/runtime/sql/02_effects.sql) and [admission views](../../src/mz_workflows/runtime/sql/03_admission.sql) implement the current receipt, temporal wakeup, narrow await authority, ownership and serialization rules. [Installer tests](../../tests/engine/test_install.py) check the indexed lookups and subscription plan.
- [Live tests](../../tests/engine/test_effects.py) cover failed replacements, withdrawal during uncertainty, backfill, duplicate drivers, refusal, receipt reuse, ordered batches and lost acknowledgments. [Wire tests](../../tests/protocol/test_contract.py) reject invalid declarations, unauthorized helpers, unbound waits and forged receipts. See the [admission model](../../formal/MODEL.md#effects).
- The single worker processes provider calls serially. Independent requests can all become eligible together. A missing response parks its resource until [exclusive resolution](../protocol.md#provider-requests-and-recovery). No retry window or budget is assumed.

## Stage 3. Finish the primitive contracts

- [x] **3A. Observations and seals.** Implement `Observe` demand, scoped fingerprints, answer generations, TTL and `step` using the read-only evaluator. Validate the prefix before sealing. Compare the same helper under `compute` and `step` before and after a private input changes. Test equal refresh, stale generations, revoked permissions and cross-tenant isolation. A sealed or abandoned read cannot request a refresh. Resolve question 6 here.
- [x] **3B. Progress and budgets.** Add rolling partitions, reservation and settlement facts, bounded retries, provider deduplication windows and separate cleanup capacity. Charge an action once per admission, meter actual provider calls separately and never charge a cache hit. Race two keys for one remaining unit. Distinguish over-limit, impossible requests, expired evidence, refusal and uncertainty. A timeout cannot prove that an action failed. Test answers before, at and after a deadline. Repeat the three-workflow stale-input test with the final action waiting for budget. Cover questions 7 and 11.
- [x] **3C. Safe deletion.** Derive indexed `retire_*` IDs from retained references. Drain covering pins under writer exclusion and delete references before payloads in bounded batches. Preserve outstanding attempts, seals, live waits, charged windows, latest heads and commitment identities. Interrupt every batch boundary. Compare public results, work sets, eligibility and the next cold decision before and after cleanup.

**Exit** when all seven primitives work through the same WebSocket and a cold restart preserves decisions, receipts, charge identities and seals. Only maintenance may delete engine facts. All other changes append.

### Stage 3 evidence

- **3A and question 6.** [Observation evidence](../../src/mz_workflows/runtime/sql/01_observations.sql) is scoped by build, workflow owner, provider version and exact arguments. Bind tenant and effective access explicitly. Share across owners through keyed workflow outputs. Expiry blocks use until a fresh answer arrives. A sealed step retains just the answer. The [provider tests](../../tests/engine/test_providers.py) compare live and sealed calls, revoke demand, reject an obsolete generation and restore validity on equal refresh.
- **3B and questions 7 and 11.** [Provider SQL](../../src/mz_workflows/runtime/sql/04_providers.sql) derives ready requests, bounded retry times and rolling usage. The action admission pays once. Each provider attempt reserves its own capacity and can settle measured usage. Cleanup has independent capacity. The tests race two owners, invalidate a three-workflow chain, distinguish impossible requests and preserve uncertainty after a later refusal. The [bounded model](../../formal/MODEL.md#effects) checks equality at the exclusive time boundary. Applications express decision deadlines as live inputs. Provider timeouts cannot establish non-delivery.
- **3C.** [Retirement views](../../src/mz_workflows/runtime/sql/05_retention.sql) retain the live closure and select immutable IDs. [Interruption tests](../../tests/engine/test_maintenance.py) compare output, seals, work, eligibility, charges, unresolved attempts, waits and receipts across deletion boundaries. They then reconnect a worker, reconcile the outstanding operation and consume the original commitment.
- The [cold restart test](../../tests/engine/test_restart.py) connects all seven primitives through one WebSocket, closes the runtime and worker, then verifies the same seal, receipts and charge IDs after a driver change.
- The [public API](../../README.md) and [wire contract](../protocol.md) describe the single-writer boundary. One active worker serializes provider calls. Hard spending limits require a known upper bound. Offline maintenance requires exclusive access. Automatic retry of an uncertain write requires a provider that deduplicates and returns the original result.

## Stage 4. Make loops incremental across SQL, wire and Python

- [x] **4A. Compose spans.** Promote the stage 0 experiment to the shared node views. Key each range by seed, start, nominal width and incoming state. Demand the right half only after the left continues. Record the actual stop and leave suspensions incomplete. Compare accepted spans by shared ID to maintain declaration differences. Verify that passive candidates cannot request an observation or authorize a write.
- [x] **4B. Lower `ctx.loop` in the SDK.** First drive every recorded miss from SQL. Then batch newly discovered pure calls at the same pin, return compact reused references and verify composition on record. Compare enabled and disabled batching. Force worker loss and pin expiry. Preserve read-only capabilities through nested loops. Exercise awaited maintains and commits in workflow transitions and reject the same operations under `compute` or `step`.
- [x] **4C. Prove equivalence.** Port the [13-transition fixture](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/tests/sdk/test_forest_fixture.py) and [cold replay oracle](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/tests/sdk/replay_oracle.py) through the real wire. Require callback sets `[]`, `[5]`, `[5, 6]` and `[5, 6, 10]` for the four [reference cases](2026-12-12-materialize-rewrite.md#verification). Randomize pending answers, stops, nested edits, early convergence and reconnects. Change a witness between reuse and record. Check results, waits, declarations, receipts and actual external requests after every change.

**Exit** when the stage 0 cost test still passes end to end. A clean prefix has logarithmic boundary metadata and zero historical payload reads. A single immediately convergent change runs one callback. An unchanged continuation can carry a changed declaration through acceptance without replaying the suffix.

### Stage 4 evidence

- **4A.** The [graph views](../../src/mz_workflows/runtime/sql/graph.sql) use the same evidence and repair path for roots, helpers and ranges. `span_plan` joins the left and right answers on exact state and position. The [admission views](../../src/mz_workflows/runtime/sql/03_admission.sql) distinguish standing ownership from current demand. [Installation tests](../../tests/engine/test_install.py) verify the indexed lookup plans.
- **4B.** The [SDK](../../src/mz_workflows/sdk/worker.py) discovers new calls at one pin. The [verifier](../../src/mz_workflows/runtime/spans.py) checks the ordered range proof. [Protocol tests](../../tests/protocol/test_loops.py) reject disconnected halves, invented stops, answers on gaps and writes through nested read-only helpers. [Recovery tests](../../tests/engine/test_loop_recovery.py) lose a private batch to timeout or disconnect and race a new witness against a reused subtree and a newly executed leaf.
- **4C.** The [13-transition test](../../tests/engine/test_loops.py) compares the result, declarations, confirmed targets and actual provider calls with a sequential evaluator. It counts entries before the first row read. Both batching settings require `[]`, `[5]`, `[5, 6]` and `[5, 6, 10]`. The [nested workflow](../../tests/engine/test_loop_waits.py) mixes an observation, a maintained replacement, a step and a receipt-dependent commit across worker replacements. The [formal model](../../formal/MODEL.md#loops) covers boundary composition and cold equivalence.

Run `MZ_REQUIRED=1 uv run pytest -qs tests/engine/test_loop_cost.py` on Materialize v26.47.0 (bed23494d). The [transport meter](../../tests/engine/test_loop_cost.py) counts serialized protobuf bytes in both directions after the handshake. A clean run changes only the driver revision. An edit changes a witness in the largest span without changing its outgoing state.

| Transitions | Clean lookups | Clean bytes | Edit bytes | Replaced evaluation IDs |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 7 | 3,379 | 809 | 7 |
| 256 | 9 | 4,306 | 818 | 9 |
| 1,024 | 11 | 5,244 | 820 | 11 |

Clean runs fetched zero rows and ran zero transitions. Each edit fetched one row and ran one transition. The replacement count includes the changed leaf, its ancestors and the root. The same number of old IDs left standing membership. Suspending at position zero preserves the standing tree and adds two candidate IDs. These counts measure logical membership and wire traffic. Arrangement memory, CPU and cumulative growth with agent histories remain unverified.

## Stage 5. Agents and measured completion

- [x] **5A. Implement `run_agent` as a client of the public API.** Script model turns through observations. Validate staged proposals before the workflow declares actions. Test explicit awaited tools separately. Bind a read-only specialist through `compute` and nested `run_agent`. Use a separate keyed workflow output for independently refreshed findings. Reuse billing after an incident change, skip the supervisor on equal findings and block revoked context. Race specialists for the final budget unit. Add one optional provider adapter after scripted parity. Resolve questions 11 and 13 without introducing an agent scheduler.
- [x] **5B. Measure the complete system.** Adapt [the benchmark](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/scripts/loop_bench.py) to record subscription changes as well as point reads, callback counts, hashes, wire bytes, retained payloads, arrangement memory and CPU. Run 16/32/64 model calls, 32 through 512 cursor steps, 1,000 unrelated keys and one change among 10,000 entitlements. Separate actual fanout, full-history prompts, startup and maintenance costs. Save version, commands, raw results and plans in `docs/plans/data/`.

Apply the [design's scaling thresholds](2026-12-12-materialize-rewrite.md#verification), including at most 2.2× cumulative work and bytes per doubling for bounded workloads and 2.5× block metadata and arrangement memory. Report missing measurements as unverified. A fast indexed lookup alone cannot establish incremental maintenance.

**Finish** with passing semantic checks, recorded cost evidence, a runnable invoice and supervisor, and a guide covering the seven primitives, composition, provider guarantees and limitations. Check the wheel and examples in a clean environment. Remove leftover prototype commands, dependencies and documentation that imply support for deleted features.

### Stage 5A evidence

- [Agent transitions](../../src/mz_workflows/agents/__init__.py) alternate one model observation and one selected tool. [Protocol tests](../../tests/protocol/test_agents.py) cover final-turn success, limits, invalid fields, history selection, staged proposals and the optional adapter. The [support supervisor](https://github.com/sjwiesman/mz-agents/blob/33e15c09282f44501316065d3291c115d9d99881/examples/agents/supervisor/app.py) owns the review hold. The [live shipment example](https://github.com/sjwiesman/mz-agents/blob/33e15c09282f44501316065d3291c115d9d99881/examples/agents/live/demo.py) uses synthetic data and an optional OpenAI client. A live run returned the keyed status in two model calls using 332 tokens.
- **Question 11.** Per-decision limits cover turns, calls, proposals and request bytes. Shared, partitioned rolling budgets cover provider attempts across decisions. Use a hard upper bound and measured settlement for tokens. A decision's usage includes selected cached answers. Only real attempts enter the provider budget. The [engine tests](../../tests/engine/test_agents.py) contend for one remaining unit, check explicit receipt delivery and compare staged and early writes on exhaustion.
- **Question 13.** Billing is a nested read-only agent inside `compute`. The regional workflow has independent demand and a shared keyed output. An equal finding skips support. A changed finding reuses billing, and a revoked grant cancels pending model demand. The same engine tests replace the worker and writer between changes. A late model reply for a previous binding cannot select a tool after the target changes under the same owner. The current binding receives the awaited maintain receipt. No child lifecycle or agent-specific SQL is needed. Concurrency within one writer remains serial.

### Stage 5B evidence

- The [measurements](2026-12-13-scaling.md) include [15 raw runs with plans](data/2026-12-13-scaling.jsonl), the [benchmark](../../scripts/loop_bench.py), two repair comparisons and [two paused loops](data/2026-12-13-scaling-retention.jsonl). The paused loops reran only the edited position after the first input was restored. Both the bounded agent and cursor met the 2.2× callback, hash, live payload and WebSocket byte targets and the 2.5× metadata and arrangement targets. A single change among 10,000 independent owners invoked one workflow and sent one update.
- **Remaining limit.** The indexed [repair path](../../src/mz_workflows/runtime/sql/graph.sql) returned 1,316 rows at 64 model calls, down from 2,204. Serialized SQL results and rows written still exceeded 2.2× per doubling. Full histories also exceeded the bounded workload targets. This is a measured limit on the current implementation. Use bounded context and separate owners for independently changing resources. The report records single samples, with repeated-run variability and peak memory unverified.
- The full check passed 43 Materialize tests and 30 protocol tests. The six active TLA+ models held, all 26 mutations exposed their expected violations, and the Lean checks passed. Both demos ran from an isolated wheel installation with no model client installed. The [guide](../../README.md) covers the seven operations, loop composition, staged proposals, early actions, admission, recovery and budgets. The [CI workflow](../../.github/workflows/ci.yml) runs the invoice and [example scenarios](../../tests/examples/test_gallery.py) without credentials. All [agent demo commands](../../examples/README.md#run-an-agent-with-an-openai-api-token) use OpenAI.

## Checks for each change

- Add the failing trace first. Compare the SQL decision with the cold reference and repeat through transport once available. Run engine test files individually with `MZ_REQUIRED=1`. A skipped Materialize test is no evidence. Each scratch database must be dropped even on failure.
- For engine semantics update [MODEL.md](../../formal/MODEL.md), [TLA+](../../formal/spec/Model.tla) and [Lean](../../formal/lean/Model.lean) in the same change. Extend [Replay.tla](../../formal/spec/Replay.tla) for reuse. Run `formal/spec/check.sh` and `formal/lean/check.sh`. Check expected mutation counterexamples as well as successful configurations.
- For wire changes update [the generator](../../scripts/gen_proto.sh) to target the new contract, regenerate bindings and run `uv run python -m tests.protocol.vectors` and `uv run python -m tests.protocol.fixtures`. Review the resulting golden diffs and reject incompatible builds.
- Before each commit run `uv run ruff format .`, `uv run ty check`, `uv run ruff check .` and `git diff --check`. Mark a change complete only with a commit and a link to its tests or measurements. Keep design decisions in the design document and progress in this checklist.
