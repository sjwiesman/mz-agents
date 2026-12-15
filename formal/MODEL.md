# Materialized workflow model

A worker proposes immutable facts. Materialize orders proposals, derives which survive, and decides which surviving facts are current enough to use. **Winning a write and having authority to act are separate conditions.** A winning proof can go stale while an operation waits for delivery.

Start with the [resolver theorem](lean/Model.lean) and the [bounded resolver](spec/Model.tla). The remaining models isolate the obligations of the graph, loops, effects, quota, history and journal. Each section links to the implementation and to tests of the actual SQL. Lean checks mathematical statements about the definitions here. TLC explores finite instances and interleavings. The correspondence to the implementation is reviewed by hand.

## Assumptions

- One live runtime relays complete native timestamps from `SUBSCRIBE`. Progress strictly past a timestamp closes it. Every ticket at that timestamp becomes visible together. Ticket order breaks ties. No earlier ticket can arrive after closure.
- Trusted writers use fresh tickets, one snapshot per evaluation, one atomic insert per proposal, one access per key and at least one write. A pin is nonnegative. Each quota lane has one nonnegative charge and one absolute ceiling.
- Worker code is deterministic given explicit inputs, recorded reads and children. A read includes absence. Calls with effects are represented by declarations and receipts. The runtime checks authorization at delivery.
- A provider's actual charge is bounded by its quote. An unresolved call can stay unresolved. Only the finite `Cycle` progress check assumes fair execution and eventual replies.
- Failure recovery, resuming subscriptions, mixed code versions and provider internals are outside the model. The [earlier models](https://github.com/sjwiesman/mz-agents/tree/78c90ebb25b1fda406d5b9c1105fc1f590215cb7/formal) are available in Git history.

## Resolver

[SQL](../src/mz_workflows/runtime/sql/prefix.sql) · [Lean](lean/Resolver.lean) · [TLC](spec/Model.tla) · [Materialize tests](../tests/engine/test_prefix.py)

Sort closed tickets by `(epoch, ticket)`. A ticket survives exactly when all three conditions hold.

1. The pin precedes the ticket's epoch.
2. For every ordinary key read or written, every earlier surviving write to that key has epoch at most the pin.
3. For every quota lane, the sum of earlier surviving debits plus this charge fits its ceiling.

Only winners advance versions and debit lanes. For example, three proposals read the same initial state. A writes x, B writes x and y, C writes y. In that order A wins, B loses on x, and C wins. B leaves no footprint on y. The same rule applies if B loses on a quota lane.

`sweep` evaluates all decisions against a candidate set of winners. Each decision depends only on earlier tickets, so each round fixes at least one more position. `unique` characterizes the fixed point. `converges` reaches it within the list length from any same-length vector of guesses. `serial` equates the full winner history with a serial fold over key versions and lane totals. [`equivalent`](lean/Model.lean) combines these results for any closed suffix. `finality` preserves every old verdict under extension. The round bound is for this mathematical iteration. Materialize can use a different execution schedule.

TLC compares the recursive result and its checkpoint image against an independent serial oracle. It explores four tickets, a timestamp tie, two keys, two lanes, stale and invalid pins, and optional checkpoints between closes. The oracle retains all input tickets. The recursive calculation only consults the image and the tail. Mutations exercise a missing read, a losing predecessor that still writes or spends, an ignored tie, a non-strict pin, a missing quota check and a forgotten checkpoint.

## Graph

[Nodes](../src/mz_workflows/runtime/sql/nodes.sql) · [Repair](../src/mz_workflows/runtime/sql/graph.sql) · [Lean](lean/Graph.lean) · [Materialize tests](../tests/engine/test_native_graph.py)

A node records its explicit input, positioned witnesses, exact child identities, local declarations and result. A root selects a winning batch. Every edge from that batch must reference another member or a retained winner. Under this premise, `append_closed` and `no_losing_descendant` establish that reachable nodes belong to winning batches.

A current proof agrees with all its live witnesses. The indexed `workflow_outputs` materialized view exposes only current, unambiguous returns. A retained old result can remain available for diagnostics. Equal child output allows a pure caller to reuse its value while adopting the replacement evidence and declarations. A passive suffix stays available for repair without demanding work.

- [Pin](spec/Pin.tla) checks correlated reads, publication and propagation through one output dependency. [Read tests](../tests/engine/test_read_path.py) exercise the pinned runtime path.
- [Node](spec/Node.tla) checks retained roots, authorized withdrawal and equal results with different declarations.
- [NativeGraph](spec/NativeGraph.tla) checks competing batches, invalidation, repair and suspension.
- [SealReplay](spec/SealReplay.tla) suppresses only the sealed occurrence. An earlier call of the same helper or a changed guard can still invalidate the prefix.

## Loops

[Lean](lean/Loops.lean) · [Replay](spec/Replay.tla) · [Span](spec/Span.tla) · [Materialize tests](../tests/engine/test_loops.py)

A leaf is reusable at its position with the same incoming state and matching witnesses, including absent rows and nested dependencies. For a deterministic transition and honestly recorded leaves, `incr_eq_cold` proves equality of the entire bounded trace with cold execution, including reads and stopping. The bounded replay model also compares declaration targets across all pairs of its small input worlds.

A span composes two adjacent ranges. Only a completed continuation supplies the next position and state. A stop uses its actual end. A blocked left half leaves the right passive. Once the complete boundary matches, an unchanged valid suffix can be reused. Equal visible answers alone do not establish equality of the boundary. These are semantic checks. [Cost tests](../tests/engine/test_span_cost.py) measure how much work repair actually does.

## Effects

[Requests](../src/mz_workflows/runtime/sql/requests.sql) · [Operations](../src/mz_workflows/runtime/sql/cycle.sql) · [Lean](lean/Effects.lean) · [Materialize tests](../tests/engine/test_lifecycle.py)

1. [Admission](spec/Admission.tla) restricts an ordinary waiting proof to explicitly awaited actions. A group resumes once all replies are terminal. A return, confirmed withdrawal or future sleep establishes a full decision. A stale or ambiguous proof cannot release an existing hold.
2. [Cycle](spec/Cycle.tla) separates reservation, dispatch, reply, settlement and publication. Only closed reservations may dispatch. A fresh check can skip delivery. Once sent, an answer stays bound to the operation even if the owner becomes stale. Settlement must preserve that answer without another provider call. The bounded progress property `Drains` is local to this cycle.
3. [Freshness](spec/Freshness.tla) checks a successful observation with a finite TTL. It expires at equality. Only a demanded observation with valid earlier guards may refresh. An equal payload can restore the witness. A local seal copies an authorized answer at delivery.
4. [Life](spec/Life.tla) covers refusal memory, continuous ownership, promotion and compensation. A maintained resource can be released on a current decision omitting it. Promotion requires the same owner and target, elapsed delay and a fresh authorization. It preserves the receipt as permanent. A [saga](../src/mz_workflows/saga.py) compensates only its own successful operations, in reverse order. Reused foreign receipts add nothing to its stack.

## Quota

[Lean](lean/Quota.lean) · [TLC](spec/Quota.tla) · [Materialize tests](../tests/engine/test_quota.py)

At the pin, the ceiling is cumulative admitted units plus remaining active capacity. Each successful reservation charges every lane atomically. Skips, lower actual costs and expiry can reduce active usage. Cumulative debits never decrease. This keeps outstanding quotes conservative after refunds and compaction. `safe` states the bound for one lane. The resolver applies it across the whole proposal. TLC interleaves three requests with overlapping lanes, refunds and compaction.

## History

[SQL](../src/mz_workflows/runtime/sql/history.sql) · [Lean](lean/History.lean) · [TLC](spec/History.tla) · [Materialize tests](../tests/engine/test_history.py)

Maintenance installs an image of a complete closed prefix before deleting superseded facts. Ordinary conflict keys keep their original last write epochs. Replacing them with the cut would reject valid old pins. Quota lanes keep their cumulative totals. The resolver proof permits pins older than the image. The history model checks arbitrary cuts behind a live tail.

The [resolver model](spec/Model.tla) can physically retire any complete losing ticket or a ticket covered by the checkpoint. Removing a live winner early breaks serial equivalence. Each group is immutable and has one maintenance consumer. Given multiplicity one for every selected physical row, [`retract_once`](lean/Model.lean) equates adding a negative copy with deletion. A repeated retraction violates that premise. [Engine tests](../tests/engine/test_maintenance.py) check the full-row and ID-based paths, including rollback of a multi-statement batch.

Payload retention is a separate obligation. Keep the selected roots and their descendants, including passive edges, open operations, current receipts and refusals, and active charges. Given a retained set closed under child edges, `reachable` proves pruning preserves exactly the reachable graph. The SQL tests exercise which roots and operations the engine actually retains.

## Journal

[SQL](../src/mz_workflows/runtime/journal.sql) · [Lean](lean/Journal.lean) · [TLC](spec/Journal.tla) · [Materialize tests](../tests/engine/test_journal.py)

A journal append is a blind write at pin zero to a key scoped by stream and request ID. The first surviving body wins. Ranking those bindings by native epoch and ticket gives a dense, one-based ordinal per stream. Lean proves uniqueness and preservation of prior positions under arbitrary subsequent appends. TLC checks two streams, duplicate requests, ties and stable published entries.

## Research on signed capacity

The [reference resolver](../tests/reference/capacity_resolver.sql) uses a separate experimental contract. Gross requirements are checked against room before any changes from the same allocation. A stale ticket binds nothing. A shortage can bind an explicit fallback with zero consumption. A provider reservation has no fallback and can wait. For an unchanged mark and limit, the difference of signed totals since the pin must equal the change to active load. The existing rolling provider rule uses the weaker one-sided bound in [Quota](lean/Quota.lean).

[Capacity in Lean](lean/Capacity.lean) proves the threshold transformation, the conditional live-load equivalence, a bound on checked increases and signed checkpoint arithmetic. [Capacity in TLC](spec/Capacity.tla) interleaves pins and closes of four requests on two resources with a capacity revision. It compares verdicts and totals against an independent count of accepted requests. Mutations allow a stale choice, let a credit fund its own prerequisite, partially apply a loser or drop a credit. These checks cover the [experimental accounting](../docs/plans/2026-12-15-capacity.md). The installed resolver theorem covers nonnegative charges. Full refinement of the signed SQL, input coverage and lifecycle authorization remain open.

The [local action experiment](../docs/plans/2026-12-15-local-actions.md) settles a fixed inventory action locally. The replacement identity and transition bound in [Capacity](lean/Capacity.lean) apply to one item. [Hold](spec/Hold.tla) models two clients, dynamic supply, replacement, promotion, denial and withdrawal. Its usage equals the sum of confirmed contributions. An increase must fit. An exact promotion or release remains valid after supply falls. A continuously feasible waiter leaves the feasible waiting state under weak fairness. The [engine tests](../tests/engine/test_local_actions.py) cover the ordering feed, guards and receipts, including an overtaking schedule when feasibility is intermittent. The conditional model gives no guarantee against starvation under churn.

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

The [single-transaction freeze experiment](../docs/plans/2026-12-14-freezes.md) has a separate suite. Its [witness](spec/Freeze.tla) demonstrates why checking before closure can disagree with a later delivery check. Run `formal/spec/check.sh --research` and `formal/lean/check.sh --research` to check the freeze, signed capacity and local hold experiments.
