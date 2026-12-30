# Materialized workflow model

On this branch [DDIR](../packages/runtime/src/mz_workflows_runtime/ddp/program/resolver.ddp) uses Materialize milliseconds as its scalar root timestamps. A closed timestamp is called an epoch. A subscription frontier F permits sealing all DDIR inputs to F, which closes exactly the times t < F. An idle advance can close many times in one step. No worker starts until the initial snapshot is complete.

[Assignments](../packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp) pin the closing state at their own time t. The SDK sees the same t as `ctx.read_at`. Each lookup stays at t while later writes continue. The runtime drains all outputs in timestamp order, registers every assignment, then trims lookup history through the oldest active pin. Mirror publication is atomic per timestamp and asynchronous with respect to application inputs.

## Worker facts

[Stream](spec/Stream.tla) models a helper and its root arriving in one or more batches for successive assignments on one slot. Staging alone cannot change the last decision. At finish the [intake](../packages/runtime/src/mz_workflows_runtime/ddp/program/intake.ddp) combines earlier and current facts, recovers the assigned owner and pin, and [checks the graph](../packages/runtime/src/mz_workflows_runtime/ddp/program/validation.ddp). Only complete, valid tickets reach the resolver. A late finish has no effect on a successor. Aborting a session discards its private dataflow. The TLC mutations exercise foreign finishes, partial decisions and retained staging. [Lean](lean/Model.lean) checks the sequence gate under a split batch, stale identity and incomplete evidence. Neither model assumes that arbitrary worker code implements the user's intended function.

[Waits](spec/Waits.tla) separates the positions selected at the assignment pin from later changes. A complete group selects every answer, including refusals. A partial group selects only missing positions and discloses nothing. The complement consists of withheld positions. They carry no operation, observation, cost or grant and count only toward coverage. [Lean](lean/Model.lean) checks that selected and withheld members account for the original group size.

A service assignment is also the permission to send. It takes the offer as it stands in the cut that assigns it, and that cut covers the fence of every reply it counts. A withdrawal in that cut or before it prevents the call. A later one does not, and a hold is then undone. DDIR emits one send or ownership transfer. Only send contacts a provider. Both occupy the slot until a later fenced settlement.

## Native source time

[Runtime](../packages/runtime/src/mz_workflows_runtime/engine.py) · [TLC](spec/Timeline.tla) · [Lean](lean/Model.lean) · [Tests](../tests/ddir/test_timeline.py)

- The bridge relays each complete set of signed source edits at its own time. It also relays the last closed millisecond of a progress message. Duplicate closure cannot reopen a timestamp. A worker slot joins at the next new cut.
- After a reply or drain request arrives, read a strict-serializable Materialize timestamp B. With U the first open time, use the first subsequent cut t ≥ max(U, B). Edits at t participate before guarded replies. A later request does not move an earlier request's bound. For example, with U = 101 and B = 105, a stream closed only through 104 still lacks information needed to validate a proposal. If the next cut closes through 120, the reply settles at 120. Its original read pin stays fixed.
- Delaying both signed changes of a timer active on [a,b) to deadline d gives [max(a,d), max(b,d)). Withdrawal at d cancels the wake. Sleep and promotion start at equality. Observations, sampled counts and rolling charges expire at equality. DDIR preserves each transition time even when one frontier passes several deadlines.
- Root feedback carries a local settlement at t into t + 1. The balance and history change at t. The graph reads the receipt alongside edits at t + 1. A restock then can immediately invalidate a refusal and permit a new attempt. A drain waits until the last such receipt is visible and there are no active jobs. Future timers can still create work.

Tickets start at 1 in each cut. At 10 and 11 the same owner can answer as ticket 1 on two successive assignments. [Intake](../packages/runtime/src/mz_workflows_runtime/ddp/program/intake.ddp) dates the positive completion by (slot, pin) before projecting to the ticket. Differencing the projected pair would lose the second answer. A bid includes the epoch and ticket, and a review has its own identity. Each can finish only once.

Some times belong to the entire cut. For example, a departure can free a reserved process for ordinary work. [The cut clock](../packages/runtime/src/mz_workflows_runtime/ddp/program/inputs.ddp) observes both insertions and retractions. It reduces the evidence to presence per bucket and then per time. Each bucket receives the same time. A hash selects a copy, and the full identity still determines the match. The same rule applies to copies of live configuration. A change at t is the lifted trace less its copy delayed by one millisecond. Feedback retains the facts needed beyond that pulse.

The timeline model checks closure, guarded replies, cancellation and simultaneous receipt and source visibility. The resolver model admits jumps across multiple ticket times. Lean proves the interval identity, preservation of event times under splitting an advance, and that an intervening edit through the fence is visible to the guarded reply. These results assume continued subscription progress for eventual execution. A stalled source can delay work indefinitely.

The remaining sections describe the SQL reference and the obligations for each feature as it moves to DDIR. A worker proposes immutable facts. Materialize orders proposals, derives which survive, and decides which surviving facts are current enough to use. **Winning a write and having authority to act are separate conditions.** A winning proof can go stale while an operation waits for delivery.

Start with the [resolver theorem](lean/Model.lean) and the [bounded resolver](spec/Model.tla). The remaining models isolate the obligations of the graph, loops, effects, capacity and history. Each section links to the implementation and to tests of the actual SQL. Lean checks mathematical statements about the definitions here. TLC explores finite instances and interleavings. The correspondence to the implementation is reviewed by hand.

## Assumptions

- One live runtime relays complete native timestamps from `SUBSCRIBE`. Progress strictly past a timestamp closes it. Every ticket at that timestamp becomes visible together. Ticket order breaks ties. No earlier ticket can arrive after closure.
- Trusted writers use distinct tickets within a cut, one snapshot per evaluation, one atomic insert per proposal, one access per key and at least one write. A pin is nonnegative. Provider charges are nonnegative with an absolute ceiling. Local allocations have one signed adjustment per key. Only the verified lifecycle or a backed credit from a registered policy can reduce usage. Application views are trusted to project authorized outcomes for the immutable admission.
- The worker is trusted to send the [rules](../docs/protocol.md#rules) that the registered policy yields for the exact request, and the same ones in every invocation. The runtime checks their names, bounds and shape, and takes limits, prices and windows from the application. It cannot tell a wrong key or amount from the intended one. The claims below hold for the rules as sent. A release or compensation follows the forward rules of the same invocation, so it cannot name other balances.
- Worker code is deterministic given explicit inputs, recorded reads and children. A read includes absence. Calls with effects are represented by declarations and receipts. The runtime checks provider authorization at delivery. A local allocation validates its covered evidence during resolution.
- A provider's actual charge is bounded by its quote. An unresolved call can stay unresolved. The finite `Cycle` progress check assumes fair execution and eventual replies. The `Hold` check assumes weak fairness for continuously enabled holds.
- Resuming subscriptions and provider internals are outside the model. The [earlier models](https://github.com/sjwiesman/mz-agents/tree/78c90ebb25b1fda406d5b9c1105fc1f590215cb7/formal) are available in Git history.

## DDIR assignment and guarded publication

[Lean](lean/Model.lean) · [TLC](spec/Guard.tla) · [Matching](spec/Match.tla) · [Blame](spec/Blame.tla) · [Exact replies](spec/Dispatch.tla)

Start with a closed epoch E. A free slot is either idle or has received its exact completion in this batch. An owner is the pair of workflow and row key, or the separate service identity of a provider job. No two active slots may serve the same owner. Only a completion matching the active slot, pin and owner can supply a proposal. A second completion for the same assignment has no authority. A driver edit or withdrawal leaves the busy slot intact until its worker returns.

**Matching.** Remove held owners from demand. Preserve arrival epochs for continuous waiters. Newly ready owners start at E, including a returning owner that needs to run again. Ordinary jobs sort by arrival epoch, then services before evaluations, then the low 15 bits of the job hash, then the full job. Isolated jobs sort by arrival epoch and full job. These tie breaks fix the assignments a replay sees. Reserve processes in order of load and process number. Only idle reservations start isolated work. Order the remaining free slots by their place in their process and then by slot number. Place counts jobs already running and free slots ahead of this one in that process. Load, process number, place and slot number remain separate ordering fields.

The two lines in a match request equal prefixes, bounded by the shorter line or the reservation allowance. Within a parent range, a child starts after the sum of its preceding siblings' sizes. Intersect its interval with the requested prefix. For sizes 2, 1, 4 and prefix length 3, the first child supplies ranks 0 and 1, the second rank 2 and the third none. Pairing equal ranks gives each slot the job with exactly as many predecessors. The Lean theorem `located` shows that this finds the same owner as a scan of the whole line, however the line is cut. It therefore holds on every level. `ranked` shows that the result equals recursively pairing and removing the two heads. Neither needs a bound on the number of slots, and both take the slots in any order.

**Jobs that run alone.** A job that loses two processes without answering runs alone on its next attempt. The scheduler reserves the emptiest processes for eligible isolated jobs. Suspended jobs retain their history without reserving capacity. The [Lean proof](lean/Isolation.lean) shows that the count accumulates every process death across any sequence of cuts without an answer or retirement, independently of changes in demand. It also proves that an answer or retirement clears the count.

The [blame model](spec/Blame.tla) has one or two processes with two workers each. Up to two of three jobs kill every process they enter. Healthy work continues, a row can change once, and one job can lose demand even while it runs. A paused job eventually resumes or retires. TLC checks the death count against an independent history capped at the isolation threshold, exclusive occupancy after two losses, safety of innocent jobs and eventual parking of poisonous jobs that remain live. The [mutations](spec/Blame.cfg) forget new or prior deaths during suspension, retain a retired count, reset on edit, share an isolated process, park too early or reserve no process. The model omits spontaneous process deaths, timeouts and provider calls. The [simulator](../tests/simulation/line.py) exercises those cases.

**Publication.** Apply every source revision first, including withdrawals, readiness changes and changes in E itself. A revision records E even when a later edit restores the earlier value. A returning workflow at pin P writes exactly its owner. It may guard source reads. The guard passes exactly when every source revision it read is at most P. An empty read set passes. A failed guard suppresses the entire ticket. Selections for business identities and debits follow in the separate admission stage.

For the serial comparison imagine retaining a version for each owner. At assignment the owner's version is at most its pin. While the job is active, no other writer can change that version. If an owner returns and is assigned again at E, its new pin is E, which already covers that return. The Lean lemma `owner_bound` proves this invariant is preserved for each owner, so the owner version check is redundant. All source writes precede the batch. All remaining writes have distinct owners and are disjoint from every other ticket's reads. In the general resolver these tickets have no permanent keys, alternatives or lane charges. Under these conditions `guard_equivalent` proves the same verdict list as the general fixed point, from any starting guesses of matching length, for arbitrary batch sizes. Only guarded source revisions need to persist in this stage.

The [finite model](spec/Guard.cfg) explores four closes, three owners, two slots, arbitrary demand, partial returns and a representative source guard. It checks owner exclusion, the version bound and agreement with serial validation. Mutations admit a held owner, use opening revisions or reuse an old pin. A [second one](spec/Match.cfg) compares the pairing with the serial matcher, for every line of up to three owners and every way in which four slots of two processes can be busy, free or gone. Its mutations forget the owners in the blocks that a slot passed, the jobs that a process runs already, or the free slots before this one. Each violates its named invariant. The Lean proof assumes ordered input lists and a valid independent batch. The slot protocol and input projections must guarantee these assumptions. Two concurrent writers for one owner are outside this model and require arbitration.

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
- [Node](spec/Node.tla) checks retained roots, authorized withdrawal and equal results with different declarations. A compute that changes its hold while its answer stays the same is this case. The [compute tests](../tests/ddir/test_compute.py) run it on the engine.
- [NativeGraph](spec/NativeGraph.tla) checks competing batches, invalidation, repair and suspension.
- [Required](spec/Required.tla) checks a workflow that cannot do without a row. A miss is saved like any other read and decides nothing. The hold keeps exactly its target, no seal contains an absence, and the arrival of the row wakes the workflow (`Keeps`, `Something`, `Drains`). `missing_rows` names a row only while it is missing and the current driver asks for it (`Named`). A saved call of an earlier driver can agree with its input too, so validity alone is not enough. The same goes for a later call that sleeps. It cannot let go of a hold that an earlier call no longer reaches. The [simulator](../tests/simulation/needs.py) checks the same on the engine.
- [SealReplay](spec/SealReplay.tla) suppresses only the sealed occurrence. An earlier call of the same helper or a changed guard can still invalidate the prefix. Without this a caller waits for the missing row of a helper whose answer it has already frozen. The caller can have asked for the seal before the helper had an answer, while another caller got it. The [simulator](../tests/simulation/needs.py) deletes rows right after a seal, for both kinds of caller.
- [Path](spec/Path.tla) checks who may act for a workflow whose saved graph is partly out of date. Only the call at which the workflow stands now can sleep, freeze or make requests. A freeze below a closed account seals nothing, although the call itself is valid (`Seals`). A sleep asks for what the workflow declared before it, and not for what an earlier run declared after it (`Sends`). The [simulator](../tests/simulation/needs.py) compares every seal and every berth with the rows at its own moment.

## Loops

[Lean](lean/Loops.lean) · [Replay](spec/Replay.tla) · [Split](spec/Split.tla) · [Random edits](../tests/ddir/test_loop_edits.py) · [Materialize tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_loops.py)

A saved step is reusable at its position with the same incoming state and matching witnesses, including absent rows and nested dependencies. For a deterministic transition and honestly recorded steps, `incr_eq_cold` proves equality of the entire bounded trace with cold execution, including reads and stopping. The bounded replay model also compares declaration targets across all pairs of its small input worlds.

The engine has no notion of a loop. The [SDK](../src/mz_workflows/sdk/loops.py) builds one from calls, so its correctness is a property of library code. In Lean, `range_eq` and `drive_eq` prove that halving ranges and doubling widths run the plain loop, with the same state, position and stop. Split models the call that runs two halves while rows change. A stop or a stale left answer never runs the right half. A run that exhausts its budget leaves a gap, publishes nothing and is resumed. Equal answers of the left half keep the right one.

The runtime does not check that a loop splits its work correctly, because it trusts application code to be deterministic. The random edits compare answers and executed steps with a plain Python loop.

## Effects

[Requests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/requests.sql) · [Operations](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/cycle.sql) · [Lean](lean/Effects.lean) · [Materialize tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_lifecycle.py)

1. [Admission](spec/Admission.tla) restricts an ordinary waiting proof to explicitly awaited actions. A group resumes once all replies are terminal. [Waits](spec/Waits.tla) checks that a partial group discloses nothing and records only missing dependencies. Settlement or expiry between assignment and finish cannot change that selection. The Lean wait lemmas cover arbitrary group lengths. A return, confirmed withdrawal or future sleep establishes a full decision. A stale or ambiguous proof cannot release an existing hold.
2. [Cycle](spec/Cycle.tla) separates admission, reply, settlement and publication. Admission and permission to send are one step, and it takes only an operation that is still wanted. Once sent, an answer stays bound to the operation even if the owner becomes stale. Settlement must preserve that answer without another provider call. The bounded progress property `Drains` is local to this cycle.
3. [Freshness](spec/Freshness.tla) checks a successful observation with a finite TTL. It expires at equality. Only a demanded observation with valid earlier guards may refresh. An equal payload can restore the witness. A local seal copies an authorized answer at delivery.
4. [Life](spec/Life.tla) covers refusal memory, continuous ownership, promotion and compensation. A maintained resource can be released on a current decision omitting it. Promotion requires the same owner and target, elapsed delay and a fresh authorization. It preserves the receipt as permanent. A [saga](../src/mz_workflows/saga.py) compensates only its own successful operations, in reverse order. Reused foreign receipts add nothing to its stack.

## History

[SQL](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/history.sql) · [Lean](lean/History.lean) · [TLC](spec/History.tla) · [Materialize tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_history.py)

Maintenance installs an image of a complete closed prefix before deleting superseded facts. Ordinary conflict keys keep their original last write epochs. Replacing them with the cut would reject valid old pins. Quota lanes keep both signed totals. The resolver proof permits pins older than the image. The history model checks arbitrary cuts behind a live tail.

The [resolver model](spec/Model.tla) can physically retire any complete losing ticket or a ticket covered by the checkpoint. Removing a live winner early breaks serial equivalence. Each group is immutable and has one maintenance consumer. Given multiplicity one for every selected physical row, [`retract_once`](lean/Model.lean) equates adding a negative copy with deletion. A repeated retraction violates that premise. [Engine tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_maintenance.py) check the full-row and ID-based paths, including rollback of a multi-statement batch.

Payload retention is a separate obligation. Keep the selected roots and their descendants, including passive edges, open operations, current receipts and refusals, and active charges. Given a retained set closed under child edges, `reachable` proves pruning preserves exactly the reachable graph. The SQL tests exercise which roots and operations the engine actually retains.

## Allocations and decisions

[Rules](../packages/runtime/src/mz_workflows_runtime/rules.py) · [Decisions](../packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp) · [Allocations](../packages/runtime/src/mz_workflows_runtime/ddp/program/allocations.ddp) · [TLC lifecycle](spec/Hold.tla) · [TLC resolution](spec/Resolution.tla) · [TLC waiting](spec/Waiting.tla) · [Lean](lean/Model.lean) · [Tests](../tests/ddir/test_ledger.py)

Both follow the rule in [Shared balances](#shared-balances). This section covers what differs.

An allocation exists for as long as its workflow asks for it. A new target is tested as if the old one had first been given back, so a resize moves only the difference. A smaller amount always fits, even after the limit has fallen. A failed resize leaves the old target in place. Making a hold permanent moves nothing, and an undo returns everything. A refused hold is tested again at each cut and keeps no place in line. [Hold](spec/Hold.tla) checks replacement, promotion, refusal and withdrawal for two clients and a changing limit. A waiter that stays feasible is served under weak fairness. That is no promise under churn. An allocation that waits instead of failing keeps its place, which gives the stronger claims below.

A decision runs once for a business key. Its rules read only the pinned driver. If its rules make it wait, the engine keeps the proposal and tests it again at each cut. An edit to anything the worker read drops the proposal and runs the worker again, and the workflow keeps its place in line. It gives up the place once its row is confirmed gone. At its deadline it gets the fallback value and adds no penalty. [Waiting](spec/Waiting.tla) checks two workflows that compete for one seat while their rows change, disappear and return.

With a review, a decision's takes are held at the price of the grant and its additions give nobody room. The accepting label replaces them with the units at today's price. Any other label drops them. Lean `resolve_hold` checks both outcomes for every price. Acceptance honors the grant and can exceed the limit after a price move. The first eligible label wins. Retractions and later labels leave it unchanged. [Resolution](spec/Resolution.tla) varies unknown labels, ties, replacements, prices and timeouts. A timeout wins over a label at the same time.

The application can also decide when a review expires. For example, the [trading projection](../examples/workflows/trading/inputs.sql) admits authorized votes strictly before the deadline and emits expiry at equality, so the first eligible vote precedes every timeout.

### Fresh remaining quantities

[SQL](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/src/mz_workflows/runtime/sql/requests.sql) · [Lean](lean/Reconciliation.lean) · [TLC](spec/Sample.tla) · [Materialize tests](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/tests/engine/test_stock_only.py)

An applied allocation commits a charge. A matching provider may begin after the exact acquisition. Success means every subsequent quantity read reflects the whole purchase. A refusal means no debit. Skips never discharge the charge. Each accepted refresh advances its local start pin from L to P. It publishes the observed quantity and subtracts the sum of matched terminal units in (L, P]. Limit and sample head are ordinary conflict keys, so two proposals prepared against the same version cannot both clear those units. Checkpoint replacement preserves both keys and the remaining signed total.

A read starts without an open application. If an application with reservation epoch at or before publication has not settled by P, it might already be reflected. SQL suppresses both positive admission and shortage until the ambiguity clears. A later reservation cannot have reached the provider before publication. The source must expose completed debits to subsequent reads. Other external writers may still change stock after sampling.

Lean checks interval addition, the overlap error bound and equality for clean reads. TLC interleaves two unit purchases, their physical changes and definitive outcomes with two sampling attempts. The accounting invariant checks duplicate releases. The clean-read invariant checks the visible balance against the covered purchases. Both mutations violate their intended invariant. The generic resolver model also includes a signed release with an ordinary key write. The tests cover overlap, partial visibility across partitions, receipt replay, refused delivery, and checkpoint replacement. Permanent identities still require storage.

## Lost workers and upgrades

[Lease](spec/Lease.tla) describes [what the engine does](../docs/protocol.md#when-a-worker-or-its-code-fails) when a worker is lost, and [Upgrade](spec/Upgrade.tla) [what it does](../docs/protocol.md#builds) when another build takes over.

[Lease](spec/Lease.tla) follows one job across workers that crash, or lose their connection and keep running. An evaluation publishes nothing before its finish, so it runs again on another worker and parks after repeated losses. A call that was lost before its request was written goes to another worker. After that the outcome is in doubt, and only an answer from outside settles it. A provider therefore acts at most once, and every job ends as an answer or as a visible failure. That assumes that the answer from outside says no only when the request can no longer arrive. The mutations resend after a loss, accept a late finish, doubt a request that was never written, never park, keep the slot of a lost session or keep its job. Two witnesses show that a request can go to a session that is already dead, and that a provider can act for a worker that the engine has given up on.

In the same model a session can ask to leave at any time, also while a job is on its way to it. The engine gives it no other job once it has read that. The job that it holds goes on, including a request that has not been written yet, which a third witness shows. The engine ends the connection only when the session holds nothing. So leaving never causes a loss or a doubt, and a session that asks gets to go. The mutations end the connection during a job, keep the slot, or never end the connection.

The model lets sessions end one by one and lets the engine hear of them in any order. A worker process that dies takes all of its sessions along, which is one of these orders. The engine hears of that as one entry, so that no job goes to a sibling that is gone already. This only saves time, and the simulator checks it.

[Link](spec/Link.tla) describes the connection that the workers of a process share. Two workers send frames in pieces, some of them longer than the limit, and then they end. Each direction holds one message, so whoever writes can have to wait for the other side. A ready worker gets every second piece, the runtime never keeps more than the limit and one frame for each of them, and a worker is over only after everything that it said. Both come to their end, and the second one also if the engine never takes what the first one sends. The mutations stop a worker within a frame, forget its credit, ignore the limit, send frames in one piece, serve the first worker first, let an end overtake a frame, stop the reader at one full queue, or read only while there is nothing to write. The last two block both workers, and only once a buffer is full. A witness shows that the credit of a worker can become negative.

[Upgrade](spec/Upgrade.tla) activates a second build while work is under way, and can roll it back. The active build is a row that every evaluation reads. A live answer that cites the other build is stale. The guard rejects a permanent decision if the row changed after its pin, and the workflow runs again. The whole reply is dropped then, because an evaluation that ended without its decision would leave the row without an answer. A provider call belongs to its operation and settles under any build. The mutations ignore the evidence, give work to the wrong build, skip the guard, repeat a call or keep the slot of a retired build.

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

[Design](../docs/plans/2026-12-22-ledger-admission.md) · [Rule](../packages/runtime/src/mz_workflows_runtime/ddp/functions/decide.ddp) · [Lean rule](lean/Ledger.lean) · [Lean waiting](lean/Line.lean) · [TLC rule](spec/Ledger.tla) · [TLC waiting](spec/Line.tla) · [TLC workers](spec/Slots.tla) · [TLC keys and prices](spec/Book.tla) · [TLC rival owners](spec/Contest.tla) · [Tests](../tests/ddir/functions/test_ledger.py)

Final decisions, allocations and provider calls all follow this rule.

A condition is a signed sum of facts and balances that must be at most zero. A positive multiplier reads the high side of a balance and a negative one reads the low side.

| Claim | Checked by |
| --- | --- |
| A condition that passes stays true if each hold then settles for all, part or none of its amount | Lean `promise` |
| A cut with n requests settles within n rounds from any first guess, and its answers are unique | Lean `converges`, `unique` |
| Dropping everyone behind a request leaves its grant time alone | Lean `no_delay`, TLC `NoDelay` |
| A request too large for its pool delays nobody | TLC `Harmless` |
| When all use ends, everything that can fit is granted | TLC `Served` |
| Only the rule that failed adds its penalty, and the first settlement wins | TLC `Blame`, `Accounting` |
| A hold with a timeout ends even if its reply is lost | TLC `Drains` |
| One decision binds a business key, and a later proposal for it leaves no trace | TLC `OneAnswer`, `Quiet` |
| One owner wins a resource, and a refusal leaves it to the others | TLC `OneWinner`, `Drains` |
| A final refusal rests on units that somebody has, or on the place of a request that is still in line | TLC `Fair` |
| A missing or negative price decides nothing, and a hold keeps the price it was granted at | TLC `Known`, `Accounting` |
| A call that is cleared but finds no worker holds nothing and stays cleared, even if a worker takes a later call first | TLC `StaysClear` |
| A resize that moves only the difference leaves the whole target within the limit | Lean `resize` |

`no_delay` holds for any number of requests and pools. It numbers requests by their place in line and compares two complete schedules, one of which stops after request m. The key lemma, `beside`, looks at the last request behind a waiting one that still uses the pool. The waiting request already had its reservation when that one was granted, so the two fit together. The theorem assumes the following.

- Places follow arrival times. A deferred request can be passed by anyone who arrives in that time.
- Every request only takes, waits when short and reserves at once. Additions, other conditions and penalties are outside the theorem.
- Limits stay fixed, and each request tests the limit of every pool it takes from.
- What a request uses never rises after its grant. A report cannot exceed the estimate.
- The time from a grant to its settlement does not depend on other requests.

Every cut goes through the line once, whatever the kind of request. Units that an allocation gives back count before anyone is tested. A call needs a worker as well. If it goes ahead and finds none, it takes nothing, but requests behind it have already been tested as if it did. A call that holds no place yet cannot cause a refusal that way. The request behind it has no answer and is tested again at the next cut. A workflow that reads a final decision learns of it at the next cut, so its own requests join a later line. Rival provider calls compete for a resource as rival allocations do. The first that may start wins it, even if no worker is free yet.

A waiting request leaves the line as soon as a later one takes the resource or key it needs. It held its place until then, so a request between the two can still be refused because of it. One behind both cannot.

The [mixed comparison](../tests/ddir/test_mixed.py) drives the whole program with rival owners of allocations and calls, windows, estimates, shared keys, live amounts, missing numbers, reviews and too few workers. A model that knows only the contract predicts every verdict, reason and balance, and the mirror must accept every row. A price move can still put an approved position over its limit.

TLC runs the waiting rule for every mix of five bundles, three durations and three arrival times for three requests over two pools. The rule fails if nobody reserves, if a request reserves only the pool that is short, if an impossible request reserves, if a reservation binds requests ahead of it, or if finished work keeps its units. Neither tool reads the DDIR program. The tests compare it with a serial interpreter.

The view `mw.waiting_requests` reports these answers and takes no part in them. [waiting.ddp](../packages/runtime/src/mz_workflows_runtime/ddp/program/waiting.ddp) reads the verdicts after they are made, and nothing in a decision reads it back.

### DDIR provider assignments

A resource reservation holds a worker slot and what the call takes from
each pool until its exact (slot, assignment epoch) completes. The cut that
assigns the slot grants permission to send. The actual reply
settles even if the owner has left. The resulting hold can then need undo.
[Dispatch](spec/Dispatch.tla) checks that delayed duplicates cannot free
a newer assignment. The transport admits one reply per exchange, and the
outcome of an action can be unknown.

[Repeat](spec/Repeat.tla) sends an idempotent operation again while an earlier
request can still arrive. The operation takes effect at most once, and a refusal
means that it never will. That assumes a service that decides each operation once
and repeats its answer, and a person who says no only when no lost request can
arrive. The mutations do the work twice, forget a refusal, or believe a person
while a repeat is under way.

[Unknown](spec/Unknown.tla) lets a request arrive after its caller gave up. Two
carriers compete for one load, and either request can time out.

| Claim | Checked by |
| --- | --- |
| A load never gets two bookings, whenever a lost request arrives | TLC `OneBooking` |
| The balance counts an outcome in doubt as done, and settling it corrects that | TLC `Accounting`, Lean `correct` |
| An undo is sent only for something that exists | TLC `UndoKnown` |
| Settling an outcome reaches the workflow that stopped for it | TLC `Drains` |

The rules fail if a request in doubt is sent again, if it is not counted, if a
lookup says no while the request can still arrive, if a failure is not
corrected, if a hold in doubt is undone, or if a settled operation is cited the
way it was in doubt. Lean `correct` holds for any postings and any later time.

### DDIR admission order

At each closed cut, guarded source changes precede proposals. Eligible
labels convert or drop prior holds. Requests then go in order of their
place in line, both new ones and those that already wait. A page binds all its
keys together. A refusal binds its fallback and posts only the moves of the
rule that failed. A missing price or limit makes the request wait. Allocations
and calls stand in the same line. If several
owners ask for one resource, all of them are tested and the first in line that
fits wins. The rest start over and hold nothing. A refusal belongs to the owner whose rules failed, and a resource
settles at most once per cut. An amount that is negative at the moment of the
decision makes the request wait, like a missing price. So does reading a
pool whose price is negative, even an empty one. An amount with several live terms is held as
their sum. Receipts and
final results reach other workflows with the source changes of the next
millisecond.

For sampled stock the start pin must cover every retiring settlement on
that lane. A busy purchase or a later settlement invalidates the whole
sample. A usable sample retires each covered charge once, at the amount that was
booked. Permanent
acquisition identity remains separate from the transient charge.

### Publication keys

[Publication](spec/Publication.tla) models grants, replacements and releases on independent keys. Zero denotes an absent head. Rejecting NUL before admission and publishing accepted keys unchanged preserves the ledger at every cut. The two mutants admit a NUL or rewrite a legal key. [Ledger](lean/Ledger.lean) proves that two accepted keys with the same public spelling coincide, for arbitrary sequences of code points.
