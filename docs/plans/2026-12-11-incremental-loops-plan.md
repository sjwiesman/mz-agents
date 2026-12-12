# Incremental loops: review and implementation plan

Review of the [incremental loops design](2026-12-11-incremental-loops.md) against `6cd281e`, and
the order in which to build it.

The semantics in the design are right. The cold oracle, the separation of reuse from sealing, the
rule that a transition proposes and the caller declares, and the fail-closed protocol checks should
all stay. The review finds three problems with how the work is cut. The design bundles four
independent changes under one release gate. It keeps every existing fingerprint, format and API, which
beta software does not need. It also commits to engine-side invalidation before measuring whether a much cheaper form of
reuse meets the goal. The plan below keeps the design's semantics and test oracle, reorders the
work so each phase ships on its own, and makes the most expensive part conditional on
measurement.

## What was checked

These claims in the design match the code:

- `Loop._close` and `Each._close` in `sdk/_loops.py` put the whole state into `ScopeDone.output`.
  `Invoker._record` (`runtime/invoker.py:549`) writes it by value, and `runtime/sealer.py` writes
  it again into `seals.output`.
- `03_current.sql:208` builds `events:` with `jsonb_agg(payload ORDER BY at)` and no tie-breaker.
  `Client.send` (`client.py:502`) inserts with its own `at`. So two events with equal `at`, or a
  delayed insert, can reorder a prefix that `Each._resume_from_checkpoint` has already consumed
  by count through `events_since:`. This is a correctness bug today, independent of replay.
- `run_agent` (`agents/_loop.py`) re-runs every turn on every attempt. It rebuilds each request
  and hashes it in `call_fingerprint`, so one resume hashes O(H) requests of O(H) size. Answers
  are not asked again, but the hashing and `withdraw` over the full transcript are paid every time.
- `open_calls` (`06_operations.sql:80`) refreshes a result because a live run *reads* its
  `result:` key, not because the run emits a `Call`. Answered calls are not emitted
  (`_pending.py`, `_Call._resolve`).
- The proposed protobuf field numbers are free: Hello 6, Welcome 6, Invoke 13, Values 5,
  RoundResult 17, Call 7.
- `examples/agents/supervisor/app.py:237` mutates a captured `found` set that a later check reads.
  The design is right that skipping that tool would change authorization.

## Findings

### 1. Four independent changes share one release gate

The design has four changes that each stand alone:

| | Change | Design sections | Depends on |
| --- | --- | --- | --- |
| A | Narrow reads on the sealed path | 7, first table | nothing |
| B | Stable event order and paged event reads | 7, "Stable event order" and "Reading events" | nothing |
| C | Immutable objects, `History`, prompt descriptors, scope values by reference | 4 (objects), 5 | nothing |
| D | Reactive transitions and reuse | 2, 3, 6 | C for compact state |

A and B fix costs and a bug that exist today, and they change no SDK surface. C fixes the
quadratic payload growth in the baseline table (rows 2 to 4), which is caused by copying values,
not by re-execution. Only the last row of the table (fingerprints per resume) needs D. Section 9
already lists these as separate changes, but section 11 ships nothing until all of them pass.
**Recommendation:** give each its own exit criteria and land each one when it passes.

### 2. Backward compatibility is not required, and most of the design's complexity serves it

mz-workflows is beta software. Upgrading resets the engine (`mz-workflows reset`), and workers
and runtime are upgraded together. The design keeps every existing fingerprint, format and API,
and that drives much of its complexity:

| Design keeps | Cost in the design | Without it |
| --- | --- | --- |
| Shadow, canary and GA stages, `loop_storage = legacy \| shared`, dual readers, downgrade export (section 8) | A third of the rollout and test surface | One engine format record. Deploy, run, maintain and export refuse a database in another format. Keep only `loop_replay = off \| on`, the cold oracle |
| `features` negotiation in Hello and Welcome, and inline JSON rendered for old workers (section 4) | Build manifests that require the feature, lease refusal, and two output renderings | Additive protobuf fields that both sides always use |
| Call fingerprints stay the JCS hash of the full request (section 5) | A table that binds descriptors to fingerprints. The runtime expands and verifies every new binding, and a new request is still hashed over the full prompt. The worker keeps a pinned hash cache, and speculative bindings are dropped on unhold | The fingerprint is defined over the descriptor: the envelope plus the content ID of the selected history. A `History`'s shape depends only on its contents, so the same messages always give the same root. A new request then costs only its new messages. The runtime verifies the request against the ID and never needs a separate binding. Hashing a window that is not one subtree still costs O(window) |
| Three encodings: object IDs, comparison values and the JCS identity hash (section 4) | Different numeric ranges. `_safe` in `agents/_loop.py` turns large integers into text because JCS cannot hash them | One typed, exact encoding for object IDs and public identity, including `call_fingerprint`, `step_args_hash` and approval names. `_safe` goes. Regenerate `vectors.json` and the blender fixtures |
| Internal `@loop/` key families routed through Fetch and Values, null placeholders at typed paths, a field mask in a JSON `replay` envelope (section 4) | A second key parser and placeholder plumbing, plus collision checks between inline and referenced outputs | Typed references in the wire value encoding itself. `Entry` holds a JSON value or an object reference. Fetch asks for objects by ID. `RoundResult` has protobuf `objects` and `loops` fields, and `ScopeDone` carries `output_oid` with no inline output |
| Inline outputs in case seals, timer seals and reserved seals. `seals.output` written for old iterations. A by-value adapter for reading old checkpoints (section 5) | Two representations wherever a seal is compared | Every scope output stored by reference. Seals compare compact identity values only |
| Old timer path: "older workers still receive all timers" (section 7) | Two timer paths | Timers are fetched lazily, and only those already used are sent as hints |
| `events:` and `events_since:` arms. Old streams pinned to legacy mode. Synchronous visibility kept where required. Migration with replay against seal chains (section 7) | Two stream formats and a cutover procedure | One format: inbox, positions, head and pages. The `jsonb_agg` arms are removed |
| A list in `AgentResult.messages`, list input, a legacy state decoder for sealed chat iterations (section 6) | Compatibility tests for list mutation, and lazy materialization | `AgentResult.history` only. `input` is text, a value or a `History`. The examples use `History` directly |
| `Function` entries and other unverifiable tool callbacks run through a conservative path with skipping disabled (section 6) | A second execution path for the agent, with fallback reasons, nested disabling, and arbitrary `Ctx` behavior inside a transition | Tools take only the replayable form `(ReplayCtx, bound, tool_state, args) -> (result, tool_state)`. There is one execution path, and `ReplayCtx`'s restrictions always apply. See decision 3 |
| `run_agent` keeps its signature, so a slot is derived from source order (section 6) | A hidden slot. A conditional call shifts later seeds, so every transition after it runs cold | `name=` is required, as it is for `ctx.loop` and `ctx.each`. See decision 3 |
| `CREATE TABLE IF NOT EXISTS` cannot add columns, so new side tables (section 8) | Extra joins | Change tables in place. Use the format record to refuse an old database |
| The ddir WAL dual decoder (section 8) | Two decoders | A format marker. Refuse an old WAL |

Two items stay because they protect correctness, not old data. The first is the case
incarnation, because archived case IDs are reused. The second is the cold execution path, because
it is the test oracle. Phase 1's old views also stay until both engines pass, as test oracles.

### 3. Engine-side invalidation is chosen before a cheaper design is measured

In the design a reused transition's reads are left out of the run's `reads`, and the engine
watches them through `replay_deps`, `bad_leaf`, `bad_block` and owner-scoped mismatch views. Every
view that consumes reads then needs a second input: `rollback`, `due`, `sealable`, held-peek
movement, `open_calls`, `why` and the ddir equivalents. Points 1 to 5 of "Preserving dependency
semantics" (cached premise promotion, multi-owner keys, held movement against cached deps,
passive versus active watches, restart with reuse disabled on peek overlap) exist only because
reads are omitted.

A cheaper design reuses work in the worker, where the runtime can check it, and keeps reporting
all reads:

- The runtime stores, per reactive loop, the completed transitions of the latest run: seed,
  index, input and output object IDs, stop and force bits, and each transition's direct reads as
  (key, presence, value). The worker receives this record through `loop_context`.
- The snapshot already carries every key the previous run read, at the pinned instant. The
  worker reuses transition *i* when its seed and input match, and every recorded direct read has
  the same presence and value in the snapshot. It then moves to *i+1* with the recorded output
  and never calls the callback.
- The run still reports every premise of every used transition as an ordinary `Read`, in the
  scope a cold run would give it. Nothing changes in `rollback`, `due`, `sealable`, held peeks,
  `open_calls` or the gate, and the result key of a skipped model call is still read, so expiry
  refresh still works.
- The runtime verifies the envelope (seed recomputation, state continuity, recorded reads a
  subset of the reported reads with matching witnessed values) and rejects a forged one, as the
  design's protocol section requires.

Take a 13-transition decision where only transition 5's read changes. With worker reuse, the
worker compares 13 recorded read sets with the snapshot and runs callback 5 only. Equal output
splices 6 to 12. The run reports the same ~13 read keys a cold run would. Nothing is
re-fingerprinted and no prompt is rebuilt. With the full design, the worker also skips the
comparison and the run reports only the reads of 5. The difference is O(H) small read rows and
comparisons per resume. `max_turns` defaults to 8, and the design's own benchmark stops at H = 64.

This misses the cost contract's row "Resume a clean reactive prefix: no work proportional to H",
because the read set is O(H). It meets every other row, including zero callbacks and zero
fingerprints for a clean prefix. The completed-transition list is itself an append-only sequence,
so it can be stored with C's `History` and needs no separate forest. **Recommendation:** build
worker reuse first and measure the agent series at H = 16, 32 and 64. Build the forest and
engine invalidation only if the read-set rows or invocation bytes then fail the 2.2× gate.

### 4. An overload of `ctx.loop` makes one primitive behave two ways

`ctx.loop(name, init=)` seals every iteration, owns the effects declared in it, and can stop.
`ctx.loop(name, init=, inputs=, transition=)` never seals, forbids declarations, stays reactive,
and is awaited rather than iterated. CLAUDE.md says a primitive behaves the same wherever it is
used. These are two primitives sharing a name, and a reader cannot tell from `ctx.loop("x", ...)`
whether a later change can rewrite its result. **Recommendation:** give the reactive form its own
name. For example `ctx.fold(name, init=, inputs=, step=)` says that it folds a pure step function
over its state and returns a value. `Continue` and `Stop` remain. The decision is in the list
below.

### 5. Parts of section 5 are features, not cost fixes

`RecentTurns`, the pure selection interface, recorded summaries and their provenance are new
agent capabilities. They are not required by any gate except the "four-turn window" benchmark row.
The grant-tag index for `withdraw` over a `History` *is* required: without it, `withdraw` is
O(N) per decision, so a conversation pays O(N²) in total. **Recommendation:** build the grant
index with the agent harness, and defer context selection and summaries to a follow-up.

### 6. Smaller points

- Make `why` report a seed change as the reason a loop ran cold.
- The benchmark matrix has 3 engines × 2 modes × 5 sizes × 3 repetitions, plus arrangement
  memory measured through the catalog. For the POC, gate on local and Materialize. Use the ddir
  scenarios for parity, and report memory without making it a gate.
- Section 9's formal work is mostly about engine invalidation. With worker reuse, a recorded
  run is identical to a cold run's, so only events and object maintenance change engine
  semantics. The engine model needs no replay properties (see "Formal model by phase").

## Formal model by phase

The engine model (`formal/MODEL.md`, `Model.tla`, `Model.lean`) treats a run as its reads,
values, scopes and declarations, and identities as opaque hashes. It does not model loops,
checkpoints, nested scopes or tool calls (section 10). A change needs the model only when it
changes what a run records, what the engine derives, or what maintenance deletes.

| Phase | Model change | Why |
| --- | --- | --- |
| 0 | None | Tests and benchmarks only |
| 1 | Refinement map text only | The same relations, computed through indexes. Update the K1 and K7 statement lists if `Invoker` and `Sealer` queries change |
| 2 | **Yes** | H6 assumes that one runtime writes every row a view orders by `at`. `Client.send` writes events itself, so H6 does not hold for events today, which is the ordering bug. Publication by the runtime restores H6 for events. Add the inbox and positions to the state, add publication as a runtime loop, and add `PrefixStable` with a mutation that orders by submit time. The `publishing_cases` gate only withholds steps the model already allows, so the safety properties are unchanged. Liveness gains an obligation: publication is a fair loop under H8, or L1 (Converges) fails while a case waits on publication. The rule that an event first visible after a timeout's finalization is late needs a statement next to DD38 |
| 3 | None | A cold fold is body code under H3. It adds no scope, seal or declaration |
| 4 | **Small** | A run's outputs live in objects, so object deletion is part of run deletion. Extend the maintenance rule: delete only objects that no kept run reaches. M1 and SealFinal then cover the change, and a `Mut_` config that deletes an object a sealing run names must violate SealFinal (the analogue of `Mut_M2`). Changing the fingerprint encoding changes nothing: the model needs only that an identity is a deterministic function of its fields |
| 5 | **None in the engine model.** Add an SDK lemma in Lean | With worker reuse, a recorded run has the same reads, values, scopes and declarations as a cold run, and the runtime rejects an envelope that claims otherwise. The obligation is a property of the worker: under H3, a fold with recorded steps returns the same state and the same emission as a cold fold. Prove it in Lean as a separate lemma covering the empty prefix, one-step reuse, concatenation, nested folds and equal-state cutoff. Restate H3 to name step functions. No TLA+ config is needed |
| 6 | None | Agents run on the fold. Policy withdrawal is SDK behavior and is not modelled |
| 7 | **Yes, large** | Reads leave the run, so a run's premises become its reads plus `replay_deps`. This is the design's section 9 work: `Expand`, `Valid`, `NoStaleGate` over cached premises, promotion, held movement, `Replay.cfg` and the `Mut_Replay*` mutations |

## Decisions

Decided on 11 December 2026:

1. **Worker reuse first (finding 3).** Engine invalidation (Phase 7) is built only if Phase 5
   misses its gates.
2. **The reactive primitive is `ctx.fold` (finding 4).** `ctx.loop` stays the sealed iterator.
3. **Breaking agent API changes (finding 2).** Tools take the replayable form, and `Function`
   entries over `Ctx` go. `run_agent` requires `name=`. `AgentResult` returns a `History` and no
   `messages` list.
4. **Asynchronous event visibility (Phase 2).** `Client.send` returns once the event is durably
   queued, and workflows see it once the runtime publishes it. Simulation settlement waits for
   publication.

## Plan

Each phase is one reviewable change with its own exit. Commit and push when a phase finishes.
Paths are under `src/mz_workflows/` unless they start with `tests/`, `scripts/`, `formal/` or
`docs/`.

### Phase 0: Oracle and baseline

- `scripts/loop_bench.py` with `--engine materialize|ddir`, `--mode cold|incremental`, `--sizes`,
  `--repeat` and `--output`. Include the cursor, events, conversation, agent and fanout series
  from section 10. Leave lifecycle (maintenance) for later.
- Capture baseline JSONL at `6cd281e` and keep it with the plan.
- `tests/sdk/test_replay.py`: a cold reference runner that clones the snapshot, timers, held
  values and recorded answers, runs a body, and returns a normalized trace (status, reads with
  scopes, calls, approvals, effects, scopes done, logs). Every later phase compares against it.

Exit: the baseline reproduces the shape of the design's regression table.

### Phase 1: Narrow reads on the sealed path (A)

- `runtime/invoker.py`: load the previous run from a narrow per-case view. `_record` does
  deduplicated, indexed `IN` lookups narrowed by workflow, case, kind and refs. `run` enumerates
  only candidate premise scopes and their ancestors.
- `runtime/sealer.py`: look up the requested scope and its predecessor chain only.
- `ddir/store.py` and `testing_local.py`: per-case newest run, (run, scope) output map, per-loop
  heads.
- SQL: deduplicate owning checkpoint keys before joining iterations, and use explicit ancestor
  edges instead of prefix self-joins. Keep the old views as test oracles until both engines pass.

No SDK, protocol or semantic change, so no formal change.
Exit: equivalence tests against the old queries pass. In the fanout series, adding 1,000 unrelated
cases does not change the rows fetched per turn.

### Phase 2: Stable event order and paged reads (B)

- Formal: make H6 hold for events through runtime publication (DD42 in `MODEL.md`). The
  separate module `formal/spec/Publication.tla` checks `PrefixStable`, `RaceFinal`, per-sender
  order and liveness, with configs `Publication`, `Mut_PubOrder` (visible at submission, ordered
  by stamp) and `Mut_PubStamp` (the sender's stamp kept). The Lean statements are
  `publish_prefix` and `late_publish_loses`. `check.sh` runs a config on the module that a
  `\* MODULE` line names.
- Tables `event_inbox` and `event_positions`, the view `unpublished_events`, and the runtime's
  `EventPublisher` (`runtime/events.py`). The publisher assigns positions in one atomic
  `INSERT ... SELECT`, so several runtimes are safe too. `Client.send` and `testing.py` write
  `(producer, seq)`. Done as part 2a, with `events:` keys reading position order.
- Replace `events:` and `events_since:` with a `stream_head` count witness and page keys. Remove
  both `jsonb_agg` arms. `Each` fetches bounded pages of 32. `ctx.events` loads the whole stream
  only when a body indexes it, slices it or takes its length.
- Add the engine format record in this phase, so that later phases can bump it.
- ddir: assign ordinals in the event WAL entry, and replace `_tail_values` with direct slicing.

Exit: the design's "Events" and "Undo" acceptance rows pass on both engines. In the events series,
bytes and interned text grow at most 2.2× per doubling.

### Phase 3: The reactive primitive, cold (D, part 1)

- The public API under the name chosen in decision 2, with `Continue`, `Stop` and `ReplayCtx`.
  Enforce the restrictions in `sdk/_round.py` (a replay stack independent of the scope stack), so
  the outer `Ctx` cannot bypass them. Add a `Pending` subclass in `sdk/_pending.py` that drives
  each transition with `drive`.
- Callback identity: module-level functions only. Reject lambdas, closures and bound methods.
  Include the callback in the manifest build. The build digest already covers the app's
  top-level package. Phase 5 refuses reuse for a callback outside it, because only reuse
  depends on it.
- Every transition runs on every attempt. Reads are recorded exactly as a cold body records them.
  No storage or protocol change.
- `testing_local.py` support, `UsageError` tests, nesting inside a body, step, sealed iteration
  and another transition, and a debug double-execution check.

This phase adds no engine semantics: a cold transition is code in its owner's scope.
Exit: hand-written loops and transition loops produce identical traces under the Phase 0 oracle.

### Phase 4: Immutable objects and History (C)

- `protocol/objects.py`: one typed, exact encoding and SHA-256 IDs. It replaces JCS in
  `protocol/canonical.py` for all public identity hashes too. Remove `_safe` from
  `agents/_loop.py`. Regenerate `docs/conformance/vectors.json` and `tests/protocol/blender/`.
- `sdk/history.py`: a persistent stack of peaks, with `append`, `extend`, `tail`, `materialize`
  and `len`. Its shape depends only on its contents, so its root ID is a content ID.
- Tables `case_instances`, `objects` and `object_edges`. Every `ScopeDone` and every seal holds
  an `output_oid`. Drop `seals.output` and the inline formats. Seal comparison uses compact
  identity values.
- Model calls: the fingerprint covers the envelope plus the content ID of the selected history.
  `request_parts` stores the parts. The runtime rebuilds the full request only to send it to the
  observable, and checks its size then.
- Protocol: `Entry` holds a JSON value or an object reference. Add an object fetch and protobuf
  `objects` on `RoundResult`. Use no internal key families, placeholders or negotiation.
- Maintenance: eligibility views for objects reachable from no retained root, and a ddir mark and
  sweep.
- Formal: maintenance deletes only objects that no kept run reaches. Add a `Mut_` config that
  deletes an object a sealing run names, and that must violate SealFinal.

Exit: the "Exact history" and "GC and restart" acceptance rows pass. In the conversation series,
live bytes and the bytes hashed per new request grow at most 2.2× per doubling. Two histories with
the same messages give the same fingerprint, however they were built.

### Phase 5: Worker reuse (D, part 2)

- Leaf records (seed, index, input and output IDs, stop, force, direct reads with presence and
  value, child loop records) stored as a `History` per loop instance, referenced from the run.
  Seed covers loop instance, build, callback identity, state schema, init and inputs. Add case
  incarnation.
- Worker (`sdk/invoke.py` and the new Pending): reuse leaf *i* when its seed and input match and
  its recorded reads equal the snapshot. Run the callback otherwise. After a recomputed leaf,
  reuse again once the state matches. A peek, an approval or a per-run emission forces the leaf.
  Report every read of every used leaf as an ordinary read in its cold scope.
- Runtime `runtime/replay.py`: verify the envelope against the sent-value ledger, recompute
  seeds, check continuity and the read subset, and record leaves in the run's transaction.
- Formal: no engine model change, because the recorded run equals the cold run. Add a Lean
  lemma that a fold with recorded steps equals the cold fold under H3: empty prefix, one-step
  reuse, concatenation, nested folds and equal-state cutoff. Restate H3 to name step functions.
- Tests: the 13-transition fixture with exact callback sets (the design's first milestone),
  race before record, unfinished recomputation, nested reads, changed inputs, forged envelopes,
  and Hypothesis differential runs of cold against incremental with 200 examples. Run them on
  both engines through `tests/scenarios/test_incremental_loops.py`.

Exit: the acceptance rows above pass. A clean stopped loop runs zero callbacks. At H = 16, 32 and
64, callback entries and fingerprints grow at most 2.2× per doubling. Record the read-set and
invocation byte growth for decision 1.

### Phase 6: The native agent on the primitive

- `agents/_loop.py`: `run_agent` becomes `ask` and `tools` transitions over `AgentState`,
  followed by a `finalize` in the caller. `name=` is required. Keep the behavior of limits,
  `on_limit`, final-result validation and mixed calls.
- `agents/_entries.py` and `agents/_toolbox.py`: proposal and refusal state as persistent maps,
  and binding descriptions. `Function` becomes the replayable form
  `(ReplayCtx, bound, tool_state, args) -> (result, tool_state)`. There is no conservative path.
- `agents/_policy.py`: a grant-tag index over the history, so withdrawal is paid per new tag.
- `AgentResult.history` replaces `messages`, and `input` accepts a `History`. Update the
  assistant, HR, S5 and every other agent example, the LangChain, OpenAI Agents and MCP
  integrations where they build `Function` entries, and the guide. Give the supervisor's findings
  explicit tool state, with the negative refund test.

Exit: the "Agent limits", "Policy" and "Effects" acceptance rows pass, and the agent demos and
`tests/agent` pass.

### Phase 7 (conditional): Engine invalidation

Build this only if Phase 5 fails the gates on read rows or invocation bytes at H = 64. Its scope
is section 3 as designed: the block forest, `replay_deps`, `bad_leaf` and `bad_block`, omitted
reads, cached premise promotion, and passive candidate watches. Each needs the matching formal
additions.

### Not planned

- Anything that exists only for compatibility (finding 2): rollout stages, `loop_storage`,
  feature negotiation, legacy readers, decoders and inline formats, and the
  descriptor-to-fingerprint binding.
- `RecentTurns`, the selection interface and summaries (finding 5).
- Incremental claims for the LangChain and OpenAI Agents adapters.
- Memory arrangement gates and ddir benchmark gates (finding 6). Report these numbers, but do not
  gate on them.

## As built

What each phase built where it differs from the plan above. Measurements are in `docs/plans/data/`.

- **Phases 2 and 3** were committed together.
- **Phase 4.**
  - Objects are fetched through an `object:<oid>` key family that a worker reads without recording a
    read, not through a separate fetch message.
  - Outputs, seals and scope outputs stay inline JSON that may hold `{"$ref": oid}` references to
    objects. There is no `output_oid` on every seal, and `request_parts` is not built: a `History` in
    a call's arguments is already a reference, so the fingerprint covers the history's content ID,
    and the runtime expands it into a list only to send it to the observable.
  - `case_instances` is not built. ddir keeps every object, as it keeps every run: it has no
    maintenance.
- **Phase 5.**
  - A transition record holds its step, code version, incoming state ID, inputs ID, returned state,
    stop flag, forced flag, every key it read with scope and value ID, and the records of folds nested
    in it. The seed is these fields compared one by one, not a single hash.
  - Records are a `History` per fold, named in a run's `folds` and stored in `run_folds`. A run
    that reuses a prefix shares it with the previous run's history (`History.take`), so it stores and
    sends only the records it built.
  - The runtime sends the record histories' objects in the warm snapshot. A `History` loads its root
    lazily, so a reused state that is a `History` costs nothing to carry forward.
  - Record verification lives in `protocol/verify.py` (`verify_records`), not `runtime/replay.py`, so
    the runtime, ddir, rollout and `testing_local` all check it. Continuity between records needs no
    check: a worker reuses a record only when its incoming state ID is the state it holds.
  - Case incarnation is not part of the seed: a record is valid whenever its reads, inputs and
    incoming state hold, whatever run of the case built it.
  - A fold that waits keeps the records of the transitions before the one that waits, so the run
    after the answer reuses them. A record also holds what its transition logged, which reuse logs
    again, so a run's logs are a cold run's.
- **Phase 6.**
  - `run_agent` is `ctx.fold(name)` over `AgentState` (history, toolbox state, usage, turns, answer).
    The toolbox's requests, refusals and function-entry states are JSON in that state, so a reused
    turn brings them. Declaring, the limit and final validation happen after the fold, in the caller.
  - The seed describes every entry by its settings, with each function's code digest and captured
    values (`agents/_describe.py`). A setting it cannot describe gives a fresh seed, so every turn
    runs: correct, not incremental. This is the one conservative path, kept because closures over
    case values (`Policy.check(lambda ...)`) are the documented style.
  - `Function(fn, bind=, state=)` is `fn(r, bound, state, **args) -> (result, state)`. A `check=` with
    three parameters is given every function entry's state; the supervisor's refund rule uses it.
  - The grant-tag index is a fold per tree of the input history, named by the tree's ID: unchanged
    trees reuse their tags, and each message is scanned again only when its tree merges.
  - Inside a transition, `Commit`'s "already sent" shortcut is not taken (`ctx.outcome` is not on
    `ReplayCtx`), so a model asking again for a sent commit with approval asks the person again.
