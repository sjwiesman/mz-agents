# Materialized workflow model

On this branch [DDIR](../src/mz_workflows/runtime/ddp/program/resolver.ddp) uses Materialize milliseconds as its scalar root timestamps. A closed timestamp is called an epoch. A subscription frontier F permits sealing all DDIR inputs to F, which closes exactly the times t < F. An idle advance can close many times in one step. No worker starts until the initial snapshot is complete.

[Assignments](../src/mz_workflows/runtime/ddp/program/assignment.ddp) pin the closing state at their own time t. The SDK sees the same t as `ctx.read_at`. Each lookup stays at t while later writes continue. The runtime drains all outputs in timestamp order, registers every assignment, then trims lookup history through the oldest active pin. Mirror publication is atomic per timestamp and asynchronous with respect to application inputs.

## Worker facts

[Stream](spec/Stream.tla) models a helper and its root arriving in one or more batches for successive assignments on one slot. Staging alone cannot change the last decision. At finish the [intake](../src/mz_workflows/runtime/ddp/program/intake.ddp) combines earlier and current facts, recovers the assigned owner and pin, and [checks the graph](../src/mz_workflows/runtime/ddp/program/validation.ddp). Only complete, valid tickets reach the resolver. A late finish has no effect on a successor. Aborting a session discards its private dataflow. The TLC mutations exercise foreign finishes, partial decisions and retained staging. [Lean](lean/Model.lean) checks the sequence gate under a split batch, stale identity and incomplete evidence. Neither model assumes that arbitrary worker code implements the user's intended function.

[Waits](spec/Waits.tla) separates the positions selected at the assignment pin from later changes. A complete group selects every answer, including refusals. A partial group selects only missing positions and discloses nothing. The complement consists of withheld positions. They carry no operation, observation, cost or grant and count only toward coverage. [Lean](lean/Model.lean) checks that selected and withheld members account for the original group size.

A service assignment authorizes at a fresh fence. DDIR emits one send, skip or ownership transfer. Only send contacts a provider. Every disposition still occupies the slot until a later fenced settlement.

## Native source time

[Runtime](../src/mz_workflows/runtime/engine.py) · [TLC](spec/Timeline.tla) · [Lean](lean/Model.lean) · [Tests](../tests/ddir/test_timeline.py)

- The bridge relays each complete set of signed source edits at its own time. It also relays the last closed millisecond of a progress message. Duplicate closure cannot reopen a timestamp. A worker slot joins at the next new cut.
- After a reply, delivery check or drain request arrives, read a strict-serializable Materialize timestamp B. With U the first open time, use the first subsequent cut t ≥ max(U, B). Edits at t participate before guarded replies. A later request does not move an earlier request's bound. For example, with U = 101 and B = 105, a stream closed only through 104 still lacks information needed to validate a proposal. If the next cut closes through 120, the reply settles at 120. Its original read pin stays fixed.
- Delaying both signed changes of a timer active on [a,b) to deadline d gives [max(a,d), max(b,d)). Withdrawal at d cancels the wake. Sleep and promotion start at equality. Observations, sampled counts and rolling charges expire at equality. DDIR preserves each transition time even when one frontier passes several deadlines.
- Root feedback carries a local settlement at t into t + 1. The balance and history change at t. The graph reads the receipt alongside edits at t + 1. A restock then can immediately invalidate a refusal and permit a new attempt. A drain waits until the last such receipt is visible and there are no active jobs. Future timers can still create work.

The timeline model checks closure, guarded replies, cancellation and simultaneous receipt and source visibility. The resolver model admits jumps across multiple ticket times. Lean proves the interval identity, preservation of event times under splitting an advance, and that an intervening edit through the fence is visible to the guarded reply. These results assume continued subscription progress for eventual execution. A stalled source can delay work indefinitely.

The remaining sections describe the SQL reference and the obligations for each feature as it moves to DDIR. A worker proposes immutable facts. Materialize orders proposals, derives which survive, and decides which surviving facts are current enough to use. **Winning a write and having authority to act are separate conditions.** A winning proof can go stale while an operation waits for delivery.

Start with the [resolver theorem](lean/Model.lean) and the [bounded resolver](spec/Model.tla). The remaining models isolate the obligations of the graph, loops, effects, capacity and history. Each section links to the implementation and to tests of the actual SQL. Lean checks mathematical statements about the definitions here. TLC explores finite instances and interleavings. The correspondence to the implementation is reviewed by hand.

## Assumptions

- One live runtime relays complete native timestamps from `SUBSCRIBE`. Progress strictly past a timestamp closes it. Every ticket at that timestamp becomes visible together. Ticket order breaks ties. No earlier ticket can arrive after closure.
- Trusted writers use fresh tickets, one snapshot per evaluation, one atomic insert per proposal, one access per key and at least one write. A pin is nonnegative. Provider charges are nonnegative with an absolute ceiling. Local allocations have one signed adjustment per key. Only the verified lifecycle or a backed credit from a registered policy can reduce usage. Application views are trusted to project authorized outcomes for the immutable admission.
- Worker code is deterministic given explicit inputs, recorded reads and children. A read includes absence. Calls with effects are represented by declarations and receipts. The runtime checks provider authorization at delivery. A local allocation validates its covered evidence during resolution.
- A provider's actual charge is bounded by its quote. An unresolved call can stay unresolved. The finite `Cycle` progress check assumes fair execution and eventual replies. The `Hold` check assumes weak fairness for continuously enabled holds.
- Failure recovery, resuming subscriptions, mixed code versions and provider internals are outside the model. The [earlier models](https://github.com/sjwiesman/mz-agents/tree/78c90ebb25b1fda406d5b9c1105fc1f590215cb7/formal) are available in Git history.

## DDIR assignment and guarded publication

[Lean](lean/Model.lean) · [TLC](spec/Guard.tla) · [Exact replies](spec/Dispatch.tla)

Start with a closed epoch E. A free slot is either idle or has received its exact completion in this batch. An owner is the pair of workflow and row key, or the separate service identity of a provider job. No two active slots may serve the same owner. Only a completion matching the active slot, pin and owner can supply a proposal. A second completion for the same assignment has no authority. A driver edit or withdrawal leaves the busy slot intact until its worker returns.

**Matching.** Remove held owners from demand. Preserve arrival epochs for continuous waiters. Newly ready owners start at E, including a returning owner that needs to run again. Order owners by arrival epoch then identity, and free slots by number. Join their zero-based ranks. The listener admits at most K slots for its lifetime. The Lean theorem `ranked` shows that taking K from each ordered list and matching by position equals recursively pairing and removing the two heads. Bounding only by currently connected slots at program load would be unsafe when another worker connects.

**Publication.** Apply every source revision first, including withdrawals, readiness changes and changes in E itself. A revision records E even when a later edit restores the earlier value. A returning workflow at pin P writes exactly its owner. It may guard source reads. The guard passes exactly when every source revision it read is at most P. An empty read set passes. A failed guard suppresses the entire ticket. Selections for business identities and debits follow in the separate admission stage.

For the serial comparison imagine retaining a version for each owner. At assignment the owner's version is at most its pin. While the job is active, no other writer can change that version. If an owner returns and is assigned again at E, its new pin is E, which already covers that return. The Lean lemma `owner_bound` proves this invariant is preserved for each owner, so the owner version check is redundant. All source writes precede the batch. All remaining writes have distinct owners and are disjoint from every other ticket's reads. In the general resolver these tickets have no permanent keys, alternatives or lane charges. Under these conditions `guard_equivalent` proves the same verdict list as the general fixed point, from any starting guesses of matching length, for arbitrary batch sizes. Only guarded source revisions need to persist in this stage.

The [finite model](spec/Guard.cfg) explores four closes, three owners, two slots, arbitrary demand, partial returns and a representative source guard. It checks owner exclusion, the version bound, exact pairing and agreement with serial validation. Mutations admit a held owner, truncate the prefix, use opening revisions or reuse an old pin. Each violates its named invariant. The Lean proof assumes ordered input lists and a valid independent batch. The slot protocol and input projections must guarantee these assumptions. Two concurrent writers for one owner are outside this model and require arbitration.

Graph evidence still controls live output and provider authority. The guard proof does not replace the checks for overlapping final pages, negative output reads, resource admission or provisional holdings.

## General resolver

[SQL](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/prefix.sql) · [Lean](lean/Resolver.lean) · [TLC](spec/Model.tla) · [Materialize tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_prefix.py)

Sort closed tickets by `(epoch, ticket)`. Each ordinary key has a version bound. Reads and replacements use the snapshot pin, initial bindings use zero and a pending replacement uses the admission epoch. A ticket is fresh when each bound is nonnegative and strictly precedes its epoch and no earlier surviving write to that key exceeds the bound. Each lane sums signed live units and fixed holds. A charge fits if the resulting units times the quoted price plus the resulting holds fit the ceiling on every checked lane.

- A stale ticket has no footprint. A fresh provider reservation that cannot fit also writes nothing.
- A fresh shortage publishes only the subset of ordinary writes with alternate values. The runtime supplies the resource, reservation and refusal for an action, or just the fallback binding for a final allocation. It changes no lane. This decision advances the ordinary conflict keys and can invalidate a later reader.
- A fresh request that fits writes all keys and adjusts every lane atomically.

For example, three proposals read the same initial state. A writes x, B writes x and y, C writes y. In that order A wins, B loses on x, and C wins. B's stale proposal leaves no footprint on y.

`sweep` evaluates all decisions against a candidate set of winners. Each decision depends only on earlier tickets, so each round fixes at least one more position. `unique` characterizes the fixed point. `converges` reaches it within the list length from any same-length vector of guesses. `serial` equates the full winner history with a serial fold over key versions and lane totals. [`equivalent`](lean/Model.lean) combines these results for any closed suffix. `finality` preserves every old verdict under extension. The round bound is for this mathematical iteration. Materialize can use a different execution schedule.

TLC compares the recursive result and its checkpoint image against an independent serial oracle. It explores four tickets, a timestamp tie, two ordinary keys, two permanent keys, two lanes, signed changes, local refusals, stale and invalid pins, and optional checkpoints between closes. The oracle retains all input tickets. The recursive calculation only consults the image and the tail. Mutations exercise a missing read, a losing predecessor that still writes or spends, a missing denial, a denial that advances every proposed key, a missing hold, an ignored tie, a non-strict pin, a missing quota check, rebinding a permanent key and a forgotten checkpoint.

## Permanent outputs

[Resolver](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/prefix.sql) · [TLC](spec/Finalize.tla) · [Tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_finalize.py)

A final workflow returns one value per driver key or a positional vector over a bounded ordered page. The pinned driver alone supplies the distinct business identities. Each identity is scoped by workflow. The runtime verifies a single pure root, its entire fetched read set, exact cardinality and typed encoding. A blocked read may record a suspended proof. Only a completed final return can propose permanent rows. No intermediate value is public.

The driver and each direct view read, including absence and source readiness, participate in the same native frontier as the ticket. Every surviving revision after the pin invalidates the entire group, including withdrawal or a change back to the same value. An initial final write has a version bound of zero. An earlier positive version conflicts even if visible at the pin. This applies equally to the checkpoint and the suffix. A conditional result advances that same key once from pending to terminal. The trusted projection supplies the pending epoch. Lean's `stale_resolution` excludes every subsequent candidate for that version. A final workflow can read a different final result by guarding its decision key directly. Admission and terminal publication both invalidate an earlier read of absence. Lean's `no_rebind` and `complete_group` check rejection and atomic publication. The resolver oracle includes overlapping groups.

The scheduling key can serve successive pages. Any overlap with an existing decision blocks the entire input until the application supplies a disjoint page. A losing attempt changes the dispatch token. The bounded progress check assumes eventual stability, fair dispatch and a source advancing from one eligible page to the next. Independent external inputs must be ordered by the feed. A projection over mutable resolver state needs its underlying conflict keys to participate directly before it can safely authorize a competing debit.

## Graph

[Nodes](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/nodes.sql) · [Repair](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/graph.sql) · [Lean](lean/Graph.lean) · [Materialize tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_native_graph.py)

A node records its explicit input, positioned witnesses, exact child identities, local declarations and result. A root selects a winning batch. Every edge from that batch must reference another member or a retained winner. Under this premise, `append_closed` and `no_losing_descendant` establish that reachable nodes belong to winning batches.

A current proof agrees with all its live witnesses. The indexed `workflow_outputs` materialized view exposes only current, unambiguous returns. A retained old result can remain available for diagnostics. Equal child output allows a pure caller to reuse its value while adopting the replacement evidence and declarations. A passive suffix stays available for repair without demanding work.

- [Pin](spec/Pin.tla) checks correlated reads, publication and propagation through one output dependency. [Read tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_read_path.py) exercise the pinned runtime path.
- [Node](spec/Node.tla) checks retained roots, authorized withdrawal and equal results with different declarations.
- [NativeGraph](spec/NativeGraph.tla) checks competing batches, invalidation, repair and suspension.
- [SealReplay](spec/SealReplay.tla) suppresses only the sealed occurrence. An earlier call of the same helper or a changed guard can still invalidate the prefix.

## Loops

[Lean](lean/Loops.lean) · [Replay](spec/Replay.tla) · [Span](spec/Span.tla) · [Materialize tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_loops.py)

A leaf is reusable at its position with the same incoming state and matching witnesses, including absent rows and nested dependencies. For a deterministic transition and honestly recorded leaves, `incr_eq_cold` proves equality of the entire bounded trace with cold execution, including reads and stopping. The bounded replay model also compares declaration targets across all pairs of its small input worlds.

A span composes two adjacent ranges. Only a completed continuation supplies the next position and state. A stop uses its actual end. A blocked left half leaves the right passive. Once the complete boundary matches, an unchanged valid suffix can be reused. Equal visible answers alone do not establish equality of the boundary. These are semantic checks. [Cost tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_span_cost.py) measure how much work repair actually does.

## Effects

[Requests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/requests.sql) · [Operations](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/cycle.sql) · [Lean](lean/Effects.lean) · [Materialize tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_lifecycle.py)

1. [Admission](spec/Admission.tla) restricts an ordinary waiting proof to explicitly awaited actions. A group resumes once all replies are terminal. [Waits](spec/Waits.tla) checks that a partial group discloses nothing and records only missing dependencies. Settlement or expiry between assignment and finish cannot change that selection. The Lean wait lemmas cover arbitrary group lengths. A return, confirmed withdrawal or future sleep establishes a full decision. A stale or ambiguous proof cannot release an existing hold.
2. [Cycle](spec/Cycle.tla) separates reservation, dispatch, reply, settlement and publication. Only closed reservations may dispatch. A fresh check can skip delivery. Once sent, an answer stays bound to the operation even if the owner becomes stale. Settlement must preserve that answer without another provider call. The bounded progress property `Drains` is local to this cycle.
3. [Freshness](spec/Freshness.tla) checks a successful observation with a finite TTL. It expires at equality. Only a demanded observation with valid earlier guards may refresh. An equal payload can restore the witness. A local seal copies an authorized answer at delivery.
4. [Life](spec/Life.tla) covers refusal memory, continuous ownership, promotion and compensation. A maintained resource can be released on a current decision omitting it. Promotion requires the same owner and target, elapsed delay and a fresh authorization. It preserves the receipt as permanent. A [saga](../src/mz_workflows/saga.py) compensates only its own successful operations, in reverse order. Reused foreign receipts add nothing to its stack.

## Quota

[Lean](lean/Quota.lean) · [TLC](spec/Quota.tla) · [Materialize tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_quota.py)

At the pin, the ceiling is cumulative admitted units plus remaining active capacity. Each successful reservation charges every lane atomically. Skips, lower actual costs and expiry can reduce active usage. Cumulative debits never decrease. This keeps outstanding quotes conservative after refunds and compaction. `safe` states the bound for one lane. The resolver applies it across the whole proposal. TLC interleaves three requests with overlapping lanes, refunds and compaction.

## History

[SQL](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/history.sql) · [Lean](lean/History.lean) · [TLC](spec/History.tla) · [Materialize tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_history.py)

Maintenance installs an image of a complete closed prefix before deleting superseded facts. Ordinary conflict keys keep their original last write epochs. Replacing them with the cut would reject valid old pins. Quota lanes keep both signed totals. The resolver proof permits pins older than the image. The history model checks arbitrary cuts behind a live tail.

The [resolver model](spec/Model.tla) can physically retire any complete losing ticket or a ticket covered by the checkpoint. Removing a live winner early breaks serial equivalence. Each group is immutable and has one maintenance consumer. Given multiplicity one for every selected physical row, [`retract_once`](lean/Model.lean) equates adding a negative copy with deletion. A repeated retraction violates that premise. [Engine tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_maintenance.py) check the full-row and ID-based paths, including rollback of a multi-statement batch.

Payload retention is a separate obligation. Keep the selected roots and their descendants, including passive edges, open operations, current receipts and refusals, and active charges. Given a retained set closed under child edges, `reachable` proves pruning preserves exactly the reachable graph. The SQL tests exercise which roots and operations the engine actually retains.

## Local allocations

[Admission SQL](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/requests.sql) · [Accounting](lean/Capacity.lean) · [Lifecycle](spec/Hold.tla) · [Engine tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_local_actions.py)

A maintained or committed allocation action supplies positive unit counts. A partition without a configured price values each unit at 1. A configured price must be a positive integer and revalues existing positions. The confirmed target supplies the previous contributions. Per partition adjustment equals target minus previous. A failed replacement changes no contribution. An exact promotion spends zero, and withdrawing a hold applies the negative of the confirmed target. An authorized inverse has a unique commitment identity and a single access to the resource that owns the inverse. The signed prefix counts these contributions alongside final allocations. A later decrease in supply can produce negative availability without revoking any earlier decision.

The combined input feed covers direct views, driver absence, readiness and supply changes. Each closed timestamp installs a synthetic revision before same-time proposals. A version read fences an in-flight decision against an intervening change. Reads of final outputs guard the corresponding decision keys. Receipts and observation fingerprints use resource versions. Inputs that can expire independently or depend on transitive producer authority require additional coverage. The [protocol](../docs/protocol.md#allocation-actions) states the registration restrictions and trust boundary.

The resolver theorem uses separate outcomes for skip, deny and accept. A denied transaction enters the survivor history with an empty lane set. Only its selected alternative writes remain visible. The signed checkpoint lemma and the replacement identity apply independently per key. [Hold](spec/Hold.tla) checks two clients, dynamic supply, replacement, promotion, denial and withdrawal. Its usage equals the sum of confirmed contributions. A continuously feasible waiter leaves the feasible waiting state under weak fairness. The overtaking test demonstrates why this gives no guarantee against starvation under churn.

### Final allocation and conditional publication

[Allocation terms](../src/mz_workflows/sdk/app.py) · [Credit backing](../src/mz_workflows/runtime/ddp/program/admission.ddp) · [TLC accounting](spec/Capacity.tla) · [TLC resolution](spec/Resolution.tla) · [Lean](lean/Model.lean) · [Engine tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_resolution.py)

The policy operates on the authoritative driver of a single final workflow. It groups consumed units N and credited units C by partition. A capacity may credit no more units than it consumes in total. Each partition applies its own price. The registered policy authorizes the transfer. Gross prerequisites exclude the proposal's own credits. Missing supply or an invalid configured price cannot justify a rejection.

For each partition let U be the signed live units, H the fixed value held for pending decisions, P the current price and L the supply. Usage is `U × P + H`. The resolver evaluates a quote `[ΔU, ceiling, ΔH, P]` against earlier surviving contributions. Missing trailing fields default to zero fixed change and unit price one. A null ceiling permits an unconditional signed adjustment.

| Proposal | ΔU | ΔH | Ceiling when N > 0 |
| --- | ---: | ---: | ---: |
| Direct decision | N − C | 0 | L − C × P |
| Admission at price P₀ | 0 | N × P₀ | L |
| Accept pending decision | N − C | −N × P₀ | None |
| Release pending decision | 0 | −N × P₀ | None |

For direct decisions the test `(U + N − C) × P + H ≤ L − C × P` is equivalent to `(U + N) × P + H ≤ L`. Credit-only legs have no ceiling. A fresh shortage retains only the typed fallback and spends nothing. Price or supply changes advance the limit version. An intervening conversion or release changes the signed totals tested by the next proposal, including at the same timestamp. The checkpoint stores both sums and the latest decision record.

A conditional admission binds the request, proposed result, authorized view name, acceptance label and typed release alternatives. The [input projection](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/requests.sql) joins pending admissions to unique, ready view rows by admission ID and recognizes only configured text outcomes. For each positive candidate the [relay](../src/mz_workflows/runtime/prefix.py) assigns a separate ticket at the input timestamp. The first winner replaces the pending record and applies the adjustments together. The new record preserves the admission identity, request, projected row and selected answer. Retractions and later candidates leave it unchanged. Only a terminal record appears in final outputs.

The application determines which row is eligible at each timestamp. For example, the [trading projection](../examples/workflows/trading/inputs.sql) admits authorized votes strictly before the deadline and emits expiry at equality. The first eligible vote precedes every timeout even if the relay lags. The hold remains charged until a winner closes. Acceptance honors the original admission and can exceed current room after revaluation. Lean checks valuation in all three states and the ordering inequality. TLC varies unknown labels, ties, replacements, repricing and compaction. [The delayed relay test](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_trading_desk.py) exercises the actual temporal filters.

### Fresh remaining quantities

[SQL](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/requests.sql) · [Lean](lean/Reconciliation.lean) · [TLC](spec/Sample.tla) · [Materialize tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_stock_only.py)

An applied allocation commits a charge. A matching provider may begin after the exact acquisition. Success means every subsequent quantity read reflects the whole purchase. A refusal means no debit. Skips never discharge the charge. Each accepted refresh advances its local start pin from L to P. It publishes the observed quantity and subtracts the sum of matched terminal units in (L, P]. Limit and sample head are ordinary conflict keys, so two proposals prepared against the same version cannot both clear those units. Checkpoint replacement preserves both keys and the remaining signed total.

A read starts without an open application. If an application with reservation epoch at or before publication has not settled by P, it might already be reflected. SQL suppresses both positive admission and shortage until the ambiguity clears. A later reservation cannot have reached the provider before publication. The source must expose completed debits to subsequent reads. Other external writers may still change stock after sampling.

Lean checks interval addition, the overlap error bound and equality for clean reads. TLC interleaves two unit purchases, their physical changes and definitive outcomes with two sampling attempts. The accounting invariant checks duplicate releases. The clean-read invariant checks the visible balance against the covered purchases. Both mutations violate their intended invariant. The generic resolver model also includes a signed release with an ordinary key write. The tests cover overlap, partial visibility across partitions, receipt replay, refused delivery, and checkpoint replacement. Permanent identities still require storage.

## Running the checks

Use Python 3, Java, [Elan](https://github.com/leanprover/elan) with the [pinned Lean toolchain](lean/lean-toolchain), and TLC 1.7.4. [CI](../.github/workflows/ci.yml) pins and verifies the TLC download. From the repository root run the following commands.

```sh
mkdir -p formal/.tools
curl -fL https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar -o formal/.tools/tla2tools.jar
formal/lean/check.sh
formal/spec/check.sh
```

Set `TLA2TOOLS` to an existing jar's absolute path, `JAVA` to a Java executable, or `JOBS` to limit concurrent configurations. For a focused run use `formal/spec/check.sh Model Mut_LoserFootprint`. Each module has one ordinary TLC configuration. Its `\* TEST name rule property` comments name the negative cases. The runner turns off one rule in a temporary copy of the configuration and requires the named violation. A dash selects a deliberately false witness property. TLC logs and traces go to `formal/spec/out/`. Terminal states are allowed. A tool error, unexpected pass or wrong counterexample fails the run.

Lean compiles each imported proof module with warnings treated as errors. [Audit](lean/Audit.lean) checks elaborated declarations and rejects added axioms or theorem dependencies beyond `propext`, `Classical.choice` and `Quot.sound`.

The [single-transaction freeze experiment](../docs/plans/2026-12-14-freezes.md) has a separate suite. Its [witness](spec/Freeze.tla) demonstrates why checking before closure can disagree with a later delivery check. Run `formal/spec/check.sh --research` and `formal/lean/check.sh --research` to check the freeze experiment.

### Shared balances

[Design](../docs/plans/2026-12-22-ledger-admission.md) · [Rule](../src/mz_workflows/runtime/ddp/functions/decide.ddp) · [Lean rule](lean/Ledger.lean) · [Lean waiting](lean/Line.lean) · [TLC rule](spec/Ledger.tla) · [TLC waiting](spec/Line.tla) · [TLC passes](spec/Passes.tla) · [TLC workers](spec/Slots.tla) · [TLC keys and prices](spec/Book.tla) · [Tests](../tests/ddir/functions/test_ledger.py)

Provider calls use this rule. Final decisions and local allocations still follow the capacity rules.

A condition is a signed sum of facts and balances that must be at most zero. A positive multiplier reads the high side of a balance and a negative one reads the low side.

| Claim | Checked by |
| --- | --- |
| A condition that passes stays true if each hold then settles for all, part or none of its amount | Lean `promise` |
| A request that fails with every possible relief can sit out the rounds | Lean `idle` |
| A cut with n requests settles within n rounds from any first guess, and its answers are unique | Lean `converges`, `unique` |
| Dropping everyone behind a request leaves its grant time alone | Lean `no_delay`, TLC `NoDelay` |
| A request too large for its pool delays nobody | TLC `Harmless` |
| When all use ends, everything that can fit is granted | TLC `Served` |
| Only the rule that failed adds its penalty, and the first settlement wins | TLC `Blame`, `Accounting` |
| A hold with a timeout ends even if its reply is lost | TLC `Drains` |
| Deciding in passes grants every request at the same cut as one queue | TLC `Same`, Lean `carried` |
| One decision binds a business key, and a later proposal for it leaves no trace | TLC `OneAnswer`, `Quiet` |
| A missing price decides nothing, and a hold keeps the price it was granted at | TLC `Known`, `Accounting` |
| A call that is cleared but finds no worker holds nothing and stays cleared, even if a worker takes a later call first | TLC `StaysClear` |
| A resize that moves only the difference leaves the whole target within the limit | Lean `resize` |

`no_delay` holds for any number of requests and pools. It numbers requests by their place in line and compares two complete schedules, one of which stops after request m. The key lemma, `beside`, looks at the last request behind a waiting one that still uses the pool. The waiting request already had its reservation when that one was granted, so the two fit together. The theorem assumes the following.

- Places follow arrival times. A deferred request can be passed by anyone who arrives in that time.
- Every request only takes, waits when short and reserves at once. Additions, other conditions and penalties are outside the theorem.
- Limits stay fixed, and each request tests the limit of every pool it takes from.
- What a request uses never rises after its grant. A report cannot exceed the estimate.
- The time from a grant to its settlement does not depend on other requests.

A cut decides in passes, because a provider call can depend on a final decision from the same cut. [Passes](spec/Passes.tla) numbers requests by arrival, then pass, and compares the staged engine with a single queue in that order. They agree if each pass counts the places held by waiting requests of the later passes. Those places must be tested again when the cut opens. Using the test from the last cut blocks a new request behind one that can no longer fit. TLC checks three requests over two passes. The [dataflow test](../tests/ddir/functions/ddp/passes.ddp) runs three passes with changing limits. A price move can still put an approved position over its limit, which the witness `NeverOver` shows.

TLC runs the waiting rule for every mix of five bundles, three durations and three arrival times for three requests over two pools. The rule fails if nobody reserves, if a request reserves only the pool that is short, if an impossible request reserves, if a reservation binds requests ahead of it, or if finished work keeps its units. Neither tool reads the DDIR program. The tests compare it with a serial interpreter.

### DDIR provider assignments

A resource reservation holds a worker slot and what the call takes from
each pool until its exact (slot, assignment epoch) completes. A fresh cut
checks authority before delivery. A skip releases the reservation. Once sent, the actual reply
settles even if the owner has left. The resulting hold can then need undo.
[Dispatch](spec/Dispatch.tla) checks that delayed duplicates cannot free
a newer assignment. The transport admits one definitive reply per exchange.

### DDIR admission order

At each closed cut, guarded source changes precede proposals. Eligible
outcomes convert or release prior holds. Fresh final proposals follow in
ticket order. A page binds all its keys together. A permanent denial
binds its fallback without charging a lane. A missing report parks the
request. Local changes follow these decisions. Overlapping local requests
defer to the first resource key on each partition. Disjoint winners
commute. Their receipts join any source changes at the next millisecond.

For sampled stock the start pin must cover every retiring settlement on
that lane. A busy purchase or a later settlement invalidates the whole
sample. A usable sample retires each covered charge once. Permanent
acquisition identity remains separate from the transient charge.
