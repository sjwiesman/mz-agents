# mz-agents paper: formal methods review

Scope: `docs/papers/mz-agents.md` sections 3 and 6, the engine SQL in `src/mz_agents/runtime/sql/`, the runtime loops (`effects.py`, `sealer.py`, `invoker.py`, `watch.py`, `runtime.py`), the earlier review `docs/reviews/2026-11-09-kernel-and-api/reconciled.md`, and the tests. Nothing in the paper, code or tests was edited. Nothing touched the emulator.

Evidence labels:

- **[lean]** proved in Lean 4.31.0, core only, file compiles with no `sorry`.
- **[bfs]** found or confirmed by an exhaustive breadth-first search I wrote in Python that mirrors the TLA+ spec action for action. It is not TLC.
- **[tla, unrun]** written as TLA+ but not parsed or checked, because no TLA+ tooling is installed.
- **[code]** read in the code, with file and line or view name.
- **[reasoned]** argued from the code, not executed and not modelled.

## 1. Summary

1. A checker ran. Lean 4 is installed and checked twelve theorems. TLC is not installed (`tla2tools.jar` is absent, though a JDK exists at `/opt/homebrew/opt/openjdk`), so the TLA+ spec is unrun and a Python mirror did the state exploration.
2. The model re-finds two historical bugs when their fix is switched off: the I6 double admission (recheck without `key_holders`) [bfs], and T6 (a pending run recalls committed work under the old `latest_run` rule) [lean].
3. The model finds one new violation of a claim the paper makes today. With two live runtimes, `recover()` or `sweep()` in one releases the other's reservation in the other's name, and a `NotIdempotent` effect is sent twice. Nine steps [bfs]. The paper's sentence "Several runtimes running at once against one schema keep effects and seals correct" (6.1, assumption 2) is false as written. It holds only for the steady-state reserve and recheck path.
4. Lean shows that "a `sealed` row is final" (3.5) holds for the seal's state but not for its result. `seal_state` orders sealed rows newest first, so a second `sealed` row with a later stamp replaces the output [lean]. Whether a second, different `sealed` row is reachable is a protocol question. I argue it is reachable with two runtimes and not with one [reasoned].
5. Most of section 6.2 is cheap to formalize. The expensive parts are the recursive `cases` view, whose recursion goes through negation, and anything that says the SQL text itself computes the modelled relation.

## 2. Formalizable claims

S is safety, L is liveness. Effort assumes one person who knows the tool. "Days" means a bounded model with small constants. "Research" means no known shortcut.

### 2.1 Runs, reads, validation

| # | Claim (paper) | Precise statement | Kind | Tool | Effort |
|---|---|---|---|---|---|
| R1 | Determinism of a round (6.2) | `invoke` is a function: equal requests give equal responses. A `needs` response writes no row. | S | Hypothesis, already in `tests/sdk/test_properties.py`. Lean adds nothing without a semantics of Python. | done as a test |
| R2 | Recorded reads are exact (K1) | For every `intents` row of kind `read` of run r: `val = current(key)` evaluated at `r.read_at`. | S | TLA+ invariant over a history variable holding `current` per timestamp. | 1 day |
| R3 | No lost invalidation (K1, K2, 6.2) | If key k changes at commit time t with `read_at < t`, and run r read k outside a sealed scope, then from the later of t and r's record time, `r ∈ rollback` until a newer run of the case exists or the scope seals. | S | TLA+. The interleaving is read txn, environment write, record txn. The content is that validation is a view, so there is no window. | 1 to 2 days |
| R4 | Reactivity (6.2) | `[](changed(k) ∧ live_read(c, k) ⇒ <>(new run of c ∨ finished(c)))`, and a change to a key no live run reads enables no `due` row. | L, plus S for the second half | TLA+ with weak fairness on the Invoker. The S half is an invariant on `due`. | 2 days |
| R5 | Waiting is reading (3.3) | A pending run is in `rollback` iff some awaited key went from absent to present or another live read changed. | S | Follows from R3 once absence is a value. No separate proof. | free |
| R6 | Discovery converges (I4, T4) | Under a frozen world, the round loop records a run after at most `max_keys` learned keys. | L | TLA+ or a direct termination argument: the learned set grows strictly each transaction and is bounded. Lean, small. | 1 day |

### 2.2 Seals

| # | Claim | Precise statement | Kind | Tool | Effort |
|---|---|---|---|---|---|
| S1 | Seals are validated (K7, 6.2) | If a `sealed` row for (c, '') with run r is written at t, there is a recheck time t' with `reserved_at < t' ≤ t` at which r was the latest run of c, done, finishing, not in `rollback`, and c not in `unsettled`. Same for a scope with its own reads. | S | TLA+: Sealer, Invoker and environment. | 2 days |
| S2 | A sealed scope stays sealed (3.5) | If `seal_state(rows).state = sealed` then `seal_state(rows ++ more).state = sealed` for every `more`. | S | Lean. **Proved**, `sealed_is_final` [lean]. | done |
| S3 | A sealed result never changes (3.5, 3.10) | If `seal_state(rows) = s` and s is sealed then `seal_state(rows ++ more).output = s.output`. | S | Lean for the algebra, TLA+ for reachability. **False for the view as written**, `sealed_output_is_not_final` [lean]. True if all sealed rows of one (case, scope) agree, which is a protocol invariant, or if the ordering is first-wins, `first_sealed_is_final` [lean]. | Lean done. Protocol side 2 days |
| S4 | Each case is sealed once (6.1) | At most one run_id appears in the `sealed` rows of (c, ''). | S | TLA+, same model as S1 with two runtimes and `Sealer.recover`. | with S1 |
| S5 | A seal never rolls back the run that read the checkpoint (3.5) | The seal of iteration i+1 and the removal of the checkpoint read from `live_intents` happen at one timestamp. | S | By view definition. Lean over a two-view model, or an engine test. | 1 day |
| S6 | Iterations seal in order | `sealed(each:n:i+1) ⇒ sealed(each:n:i)`. | S | TLA+ invariant, or Lean over `_chain`. | 1 day |
| S7 | A reserved case seal is resolved (5.7) | `reserved ~> sealed ∨ released`, given the runtime restarts. | L | TLA+ with fairness on `recover`. | with S1 |

### 2.3 Ownership and hold

| # | Claim | Precise statement | Kind | Tool | Effort |
|---|---|---|---|---|---|
| O1 | A completed run withdraws what it omits (K3) | If the newest run r is done, `owned(e, r :: rs) = names(r, e)`. | S | Lean. **Proved**, `withdraw` [lean]. | done |
| O2 | A suspended or failed run holds (K3) | If r is not done, `owned(e, r :: rs) = names(r, e) ∨ owned(e, rs)`. So no sequence of non-done runs orphans an owned effect. | S | Lean. **Proved**, `hold`, `hold_keeps` [lean]. | done |
| O3 | Orphan detection is sound and complete, one case | `owned(e, rs) ⇔ ¬decidedAgainst(e, rs)`, where `decidedAgainst` walks back from the newest run and requires no run to name e up to and including the newest done run. | S | Lean. **Proved**, `orphan_iff` [lean]. | done |
| O4 | Orphan detection, all cases (6.2, "exact") | e is in `orphaned` iff no case in the least model of `found` owns e, reached sealed scopes and held declarations included. | S | Lean or Isabelle over a Datalog-with-negation semantics. The recursion `sourced → found → orphaned → sourced` passes through `NOT EXISTS`, so there is no least fixpoint for free. See 5.3. | research, 2 to 4 weeks for a bounded result |
| O5 | Hold (K4, 6.2 "Ownership") | No `admitted`, no approval queue row, no `sealed` row and no undo admission is written for a declaration that is held or whose case is in `unsettled` at the recheck instant. | S | TLA+ with a parent, a child and one effect. The `unsettled` recursion is small at that size. | 3 days |
| O6 | Voiding | A scope is in `voided` iff an automatic undo confirmed for an effect it or a nested sealed scope declared. A voided scope is never in `reached`. | S | Lean over the view algebra. | 2 days |
| O7 | Case ancestry terminates (I16) | The `ancestors` recursion stops. | L | Already bounded by `depth < 64` [code]. Nothing to prove beyond that. | free |

### 2.4 The gate

| # | Claim | Precise statement | Kind | Tool | Effort |
|---|---|---|---|---|---|
| G1 | At most one admission per effect ID (K5, 6.2) | For a `NotIdempotent` effect e, at most one `/act` request is sent. For any e, at most one runtime passes the recheck per reservation epoch. | S | TLA+. **Holds** with one runtime at a time and with two runtimes without adoption. **Violated** with two runtimes and adoption [bfs]. | done as a prototype |
| G2 | One holder per key, no last-writer-wins (6.2) | Of the effects on one (action, key), at most one has an `attempting` row, until it is compensated. | S | TLA+. Same result as G1 [bfs]. | done as a prototype |
| G3 | Admission is validated | If `/act` is sent for e, then at the recheck instant e was in `admissible` and `key_holders` held nothing else for its key. | S | TLA+, by construction of the model. Worth stating as an invariant with a history variable. | with G1 |
| G4 | An admitted effect reaches a final state (6.2, I8) | `passed_recheck(e) ~> state(e) ∈ {confirmed, failed, unknown}`, given a runtime eventually runs and the sweep is fair. | L | TLA+, `ReachesFinal` in `Gate.tla` [tla, unrun]. | 1 day once TLC runs |
| G5 | Idempotency window (I7) | No `/act` for e is sent at logical time t with `t - first_attempting_at(e) ≥ ttl` once an outcome is uncertain. Attempts ≤ `max_attempts`, counted over all runtimes. | S | TLA+ with an integer clock. | 1 to 2 days |
| G6 | Deduplication across cases | Equal (action, key, args, issue) gives equal effect IDs, and G1 then gives one commit. | S | The ID is a hash, so this is injectivity up to collisions. Property test, already in `tests/sdk/test_properties.py` for agreement with `verify`. | done as a test |
| G7 | Failed effects keep their claim | `state(e) = failed ⇒ claims(key(e))` until a `reissue` declaration, which has a different ID. | S | Follows from the `claims` definition. Lean one-liner. | hours |
| G8 | Budget, pause, `hold_while` | No admission while a `blocked_commits` row exists at the recheck instant. Budgets: admissions per window ≤ `rate_count`. | S | TLA+. The budget case needs two effects of one action and the in-process lock (`effects.py:155`), which two runtimes do not share. | 2 days |
| G9 | Settle window | An effect is admitted only after being declared by valid runs continuously for `settle`. | S | TLA+ with a clock. The paper already calls this a heuristic. | 1 day |

### 2.5 Compensation

| # | Claim | Precise statement | Kind | Tool | Effort |
|---|---|---|---|---|---|
| U1 | No undo while any owner names the target | If the undo of e passes its recheck at t, then at t no declaration of a found case names e, held ones included. | S | TLA+: the gate model with `adm(undo)` driven by O3. The Hypothesis test `tests/sim/test_undo_property.py` checks this with 8 examples of at most 6 operations. | 2 days |
| U2 | Undone at most once | At most one effect with `compensates = e` reaches `confirmed`. | S | G1 plus the undo's identity. TLA+. | with U1 |
| U3 | Newest first (6.2) | Among related orphans with a declared undo, at most one has an undo case, and no related orphan was confirmed later than it. | S | Lean. **Proved**, `undo_one_at_a_time`, `undo_is_newest` [lean]. The temporal part, that the sequence of `compensated` rows is in decreasing confirmation order, needs TLA+. | Lean done. Temporal 1 day |
| U4 | Withdrawn if re-owned before admission | If a case owns e again before the undo's recheck, the undo is released. | S | TLA+, the `Flip` then `Recheck` path of `Gate.tla`. | with U1 |
| U5 | `compensated` releases the claim atomically | The undo's `confirmed` row and the target's `compensated` row share one transaction. | S | [code] `effects.py:_confirm`. Note the target is read outside that transaction. Model it. | hours |
| U6 | A failed undo leaves the original confirmed | `state(undo) ∈ {failed, unknown} ⇒ state(e) = confirmed ∧ claims(key(e))`. | S | By the view. Covered by `test_failed_undo_keeps_original`. | free |

### 2.6 Time, approvals, recovery

| # | Claim | Precise statement | Kind | Tool | Effort |
|---|---|---|---|---|---|
| T1 | Deadlines are monotone (6.2, T3) | The `fire_at` passed to run n+1 for timer key k equals the `fire_at` of the first `timer:k` seal, for named timers. | S | Lean, same shape as `first_sealed_is_final`. | hours |
| T2 | A late answer never replaces a timeout | `race(k)` is a function of (`since(k)`, `fire_at`) only, and both are immutable once set. | S | Lean. | hours |
| T3 | Logical time only (K8) | No view or maintenance statement compares a wall clock to `mz_now()`. | S | A syntactic lint. Already `tests/runtime/test_logical_time.py`. | done as a test |
| T4 | Stamp order equals commit order where a view depends on it | For rows of one (effect, owner) and of one (case, scope), `at` order equals commit order. | S | TLA+. `at` is read before the insert (`effects.py:_outbox`, `sealer.py:_seal_all`), so this is an obligation, not a given. It breaks when one runtime writes a row in another's name. | 1 to 2 days |
| A1 | Approvals bind to material | The fingerprint is a function of (workflow, case, name, material). | S | Property test. | done as a test |
| A2 | A request leaves the queue when held | `approvals` has no row for a run in `rollback` or a case in `unsettled`. | S | By the view. With O5. | with O5 |
| V1 | Recovery loses nothing and repeats nothing (6.2) | After a crash at any step and a restart, G1, G2, S4 hold and G4, S7 hold. | S and L | TLA+. The prototype covers the effects half [bfs]. | 2 days for both halves |
| M1 | Maintenance changes no outcome (5.8) | For every maintenance statement m and state σ: every view the runtime or a body reads is equal on σ and m(σ). | S | Lean per statement, or a differential test that runs each view before and after. The differential test is cheaper. | test: 2 days. Proof: weeks |
| I1 | The views compute what the model says | Each SQL view denotes the relation its model definition does. | S | A mechanized SQL semantics. No Lean one exists that I could find. | research |
| I2 | Incremental maintenance equals re-evaluation | The dataflow's output equals the view evaluated from scratch at every timestamp. | S | Assumption on Materialize. Cite DBSP and its Lean development rather than prove it. | cite |

## 3. Tools: what each buys and costs

**TLA+ with TLC (or Apalache).** Right for G1 to G5, S1, S4, S7, O5, U1, U4, V1, T4, R3, R4. Each runtime statement is its own Materialize transaction and reads are strictly serializable, so "one statement, one atomic step" is an exact abstraction, and the views become TLA+ definitions over append-only sequences. The translation from SQL is nearly mechanical: `DISTINCT ON ... ORDER BY at DESC` is `Max` over indices, `NOT EXISTS` is `~\E`. Cost: a few hundred lines per protocol, and state spaces of 10^4 to 10^6 at two runtimes and two effects, which TLC handles in seconds. What it does not buy: any link to the SQL text or the Python. That gap is closed by trace validation (section 4.10) or by keeping the spec next to the code under review.

**P.** A fit for the runtime loops as communicating machines, and P has good tooling for liveness under fair schedules and for checking logs against specs (PObserve). The cost is that the engine's logic is relational, and P has no natural way to write a view. I would not start with P. It becomes attractive only if the project wants to check production logs continuously.

**Lean 4.** Right for the algebra of single views: O1 to O3, O6, S2, S3, U3, T1, T2, G7. These are short inductions over lists. The twelve theorems in the prototype took about 200 lines with no library. Cost rises sharply for O4 and I1, because Lean has no SQL or Datalog-with-negation semantics to reuse off the shelf. Without Mathlib there are no finite sets or order lemmas, so anything beyond lists should add Mathlib.

**Hypothesis stateful testing.** Already in the repo. It is the right tool for R1, G6, A1 and for M1 as a differential test. Its weakness here is cost per example: `test_no_compensation_while_owned` runs 8 examples of at most 6 operations because each takes seconds on the emulator. The nine-step adoption trace in section 5.1 is out of its reach by construction: it needs two runtimes and one specific pause.

**Alloy or Z3.** Useful for one thing: bounded search for a world in which the `cases` recursion has no fixpoint or more than one (O4). Z3 is installed.

**Ivy, Dafny, Coq or Rocq, Isabelle.** No advantage over the above for this system, with one exception: the Isabelle isolation framework VerIso and the Isabelle and Coq Datalog developments exist, so a proof of O4 or of an isolation refinement might be cheaper there than in Lean.

## 4. Prior formal work

URLs were found by web search. Each either returned HTTP 200 or appeared in search results. Items marked "not found" were searched for and did not turn up.

### 4.1 Durable execution engines
- Temporal and Cadence: **no TLA+ spec found** in the `temporalio` or `cadence-workflow` GitHub organizations, and no published formal verification. The brief's premise that Temporal published some could not be confirmed.
- Tornow, "Getting started with small-step operational semantics", Temporal blog, 2023. A toy saga language, not Temporal. https://temporal.io/blog/getting-started-with-small-step-operational-semantics
- Restate, DBOS, Inngest, Step Functions, Durable Task: **no TLA+ or Quint spec found**.
- Resonate publishes a Lean 4 abstract machine with a trace checker for real servers. This is the closest analogue to what mz-agents would need. https://github.com/resonatehq/resonate-specification and https://docs.resonatehq.io/evaluate/how-resonate-is-tested

### 4.2 Durable Functions
- Burckhardt, Gillum, Justo, Kallas, McMahon, Meiklejohn, "Durable Functions: Semantics for Stateful Serverless", OOPSLA 2021. Already reference [8]. https://doi.org/10.1145/3485510. Version with proofs: https://microsoft.com/en-us/research/uploads/prod/2021/10/DF-Semantics-With-Proofs.pdf
- Burckhardt et al., "Netherite", PVLDB 15(8), 2022. https://doi.org/10.14778/3529337.3529344
- "Serverless Workflows with Durable Functions and Netherite", 2021. https://arxiv.org/abs/2103.00033

### 4.3 Sagas, compensation, idempotence
- Bruni, Melgratti, Montanari, "Theoretical foundations for compensations in flow composition languages", POPL 2005. The standard saga calculus. The paper's "newest first" is its sequential compensation rule. https://doi.org/10.1145/1040305.1040323
- Butler, Hoare, Ferreira, "A Trace Semantics for Long-Running Transactions", 2005 (compensating CSP). https://eprints.soton.ac.uk/260080
- Ramalingam, Vaswani, "Fault Tolerance via Idempotence", POPL 2013. The closest formal precedent for G1 and G5. https://doi.org/10.1145/2429069.2429100
- Jangda et al., "Formal Foundations of Serverless Computing", OOPSLA 2019. https://doi.org/10.1145/3360575
- Zhang et al., "Beldi", OSDI 2020. Exactly-once workflows over logs. https://www.usenix.org/conference/osdi20/presentation/zhang-haoran
- Jia, Witchel, "Boki", SOSP 2021. https://par.nsf.gov/servlets/purl/10357172
- Kløvedal et al., "Accompanist", arXiv 2026. Choreographic sagas with a correctness proof. https://arxiv.org/abs/2603.20942
- A Coq, Isabelle or TLA+ mechanization of sagas: **not found**.

### 4.4 Isolation and OCC
- Crooks, Pu, Alvisi, Clement, "Seeing is Believing", PODC 2017. Client-centric isolation, the natural way to state "a run's commit is valid against the snapshot it read". https://doi.org/10.1145/3087801.3087802
- Soethout, van der Storm, Vinju, SEFM 2020: a TLA+ mechanization of Crooks et al. https://doi.org/10.1007/978-3-030-67220-1_4, specs at https://github.com/TimSoethout/tla-ci
- Ghasemirad, Liu, Sprenger, Multazzu, Basin, "VerIso", PVLDB 18(5), 2025. Isabelle/HOL framework for isolation proofs. https://arxiv.org/abs/2503.06284
- Cerone, Bernardi, Gotsman, "A Framework for Transactional Consistency Models with Atomic Visibility", CONCUR 2015. https://doi.org/10.4230/LIPIcs.CONCUR.2015.58
- Kingsbury, Alvaro, "Elle", PVLDB 14(3). https://doi.org/10.14778/3430915.3430918
- TLA+ snapshot isolation specs: https://github.com/tlaplus/Examples/tree/master/specifications/SnapshotIsolation, https://github.com/will62794/snapshot-isolation-spec, https://github.com/lorin/snapshot-isolation-tla
- A TLA+ spec of Kung and Robinson OCC: **not found**.

### 4.5 Incremental view maintenance, dataflow, SQL and Datalog
- Budiu, Chajed, McSherry, Ryzhyk, Tannen, "DBSP", PVLDB 16(7), 2023. https://doi.org/10.14778/3587136.3587137. Lean formalization: https://github.com/tchajed/database-stream-processing-theory
- Brun, Decova, Lattuada, Traytel, "Verified Progress Tracking for Timely Dataflow", ITP 2021 (Isabelle). Supports assumption 1's "exact SUBSCRIBE progress". https://doi.org/10.4230/LIPIcs.ITP.2021.10
- Abadi, McSherry, Murray, Rodeheffer, "Formal Analysis of a Distributed Algorithm for Tracking Progress", FORTE 2013 (TLA+). https://doi.org/10.1007/978-3-642-38592-6_2
- Abadi, McSherry, Plotkin, "Foundations of Differential Dataflow", FoSSaCS 2015. https://doi.org/10.1007/978-3-662-46678-0_5
- Chu et al., "HoTTSQL", PLDI 2017. https://arxiv.org/abs/1607.04822
- Benzaken, Contejean, "A Coq mechanised formal semantics for realistic SQL queries", CPP 2019. https://doi.org/10.1145/3293880.3294107
- Benzaken, Contejean, Dumbrava, Coq stratified Datalog, ITP 2017. Relevant to O4. https://link.springer.com/doi/10.1007/978-3-319-66107-0_12
- Schlichtkrull, Hansen, Nielson, "Stratified Datalog", Isabelle AFP. https://isa-afp.org/entries/Stratified_Datalog.html
- Tantow, Gerlach, Mennicke, Krötzsch, "Verifying Datalog Reasoning with Lean", ITP 2025. https://doi.org/10.4230/LIPIcs.ITP.2025.36
- A Lean 4 SQL or relational algebra semantics library: **not found**.

### 4.6 Materialize
- Isolation levels, strict serializable by default. https://www.materialize.com/docs/sql/isolation-level
- McSherry, "Virtual Time for Scalable Performance". https://materialize.com/blog/virtual-time-consistency-scalability/ and https://materialize.com/blog/operational-consistency/
- A Jepsen analysis of Materialize: **not found**. TLA+ in the Materialize repository: **not found**. So assumption 1 rests on Materialize's documentation and testing, not on an external audit or a proof. The paper should say so.

### 4.7 Industrial practice
- Newcombe et al., "How Amazon Web Services Uses Formal Methods", CACM 2015. https://doi.org/10.1145/2699417
- Brooker, Desai, "Systems Correctness Practices at AWS", CACM 68(6), 2025. P, deterministic simulation, PObserve. https://doi.org/10.1145/3729175
- P: https://github.com/p-org/P
- Kafka transactions in TLA+ (Vanlightly). https://github.com/Vanlightly/kafka-tlaplus
- TLA+ in the wild: https://github.com/cockroachdb/cockroach/tree/master/docs/tla-plus, https://github.com/mongodb/mongo/tree/master/src/mongo/tla_plus, https://github.com/Azure/azure-cosmos-tla
- Veresov, Spenger, Carbone, Haller, "Failure Transparency in Stateful Dataflow Systems", ECOOP 2024 (Coq). https://arxiv.org/abs/2407.06738

### 4.8 Jepsen-style testing of durable execution
- Restate maintains its own Jepsen suite. No report on jepsen.io. https://github.com/restatedev/jepsen
- DBOS on chaos testing. https://www.dbos.dev/blog/how-to-test-durable-execution
- Jepsen or Antithesis reports for Temporal or DBOS: **not found**.

### 4.9 Idempotency keys and the outbox
- Pobiega, Masternak, a TLA+ model of the outbox pattern. https://exactly-once.github.io/posts/improving-outbox
- A TLA+ spec of Stripe-style idempotency keys: **not found**. `Gate.tla` would be a small contribution here.

### 4.10 Linking a spec to an implementation
- Cirstea, Kuppe, Loillier, Merz, "Validating Traces of Distributed Programs Against TLA+ Specifications", SEFM 2024. The insert-only `outbox` and `seals` tables are already a trace. https://arxiv.org/abs/2404.16075
- Davis, Hirschhorn, Schvimer, "eXtreme Modelling in Practice", PVLDB 13(9), 2020. An honest account of what trace checking costs. https://doi.org/10.14778/3397230.3397233
- Apalache: https://github.com/apalache-mc/apalache. Quint: https://github.com/informalsystems/quint
- Khan, arXiv 2026: TLA+ and Verus for concurrency anomalies in multi-agent LLM runtimes. Likely the nearest related paper on the agent side. https://arxiv.org/abs/2606.17182

## 5. What I prototyped

All files are in `/private/tmp/claude-501/-Users-sjwiesman-mz-agents/250b8728-8cfd-4879-9e6e-7e0260082384/scratchpad/formal/`.

| File | What | Status |
|---|---|---|
| `Gate.tla` | The effects gate: `outbox_heads`, `effect_state`, `claims`, `key_holders`, and every statement of `effects.py` as one action, with crashes, restart, and `recover`/`sweep` adoption | [tla, unrun]. Not parsed by SANY |
| `Gate_solo.cfg`, `Gate_multi.cfg`, `Gate_nofix.cfg`, `Gate_adopt.cfg` | Four TLC configurations | unrun |
| `gate_check.py` | The same transition system in Python, exhaustive BFS, shortest counterexample | ran |
| `Kernel.lean` | K3, K4, K6 order, K7 finality | ran, exit 0, no `sorry` |

Tools found: `lean` 4.31.0 (elan has no default toolchain, so call the binary directly), `z3`, a JDK at `/opt/homebrew/opt/openjdk/bin/java` (the `/usr/bin/java` stub has no runtime). Not found: `tla2tools.jar`, `tlc`, `apalache-mc`, `p`, `dafny`, `coqc`, `ivy_check`. I installed nothing.

### 5.1 The gate

Model: two runtimes A and B, two effects e1 and e2 on one (action, key), e1 `NotIdempotent`, e2 `Idempotent`. The environment flips `admissible` membership up to twice. Up to two crashes. Invariants: `ActOnce` (a `NotIdempotent` effect is sent at most once), `OneEffectPerKey`, `ActsAreRecorded`.

Abstractions that matter: the row index stands for `at`, so stamp order equals commit order (T4 is assumed, not checked). A runtime has one task. There is no compensation.

Command and results:

```
cd /private/tmp/claude-501/-Users-sjwiesman-mz-agents/250b8728-8cfd-4879-9e6e-7e0260082384/scratchpad/formal
python3 gate_check.py
```

| Config | Recheck reads `key_holders` | Adoption | Runtimes up | Result | States |
|---|---|---|---|---|---|
| `solo` | yes | yes | one at a time | all invariants hold | 8,740 |
| `multi` | yes | no | both | all invariants hold | 212,884 |
| `nofix` | **no** | no | both | **`ActOnce` violated** in 8 steps | 9,228 explored |
| `adopt` | yes | **yes** | both | **`ActOnce` violated** in 9 steps | 34,924 explored |

`solo` is the paper's assumption 2. `multi` is the paper's claim about several runtimes, restricted to the handler path. Both hold in the model.

**`nofix` re-finds I6.** With the fix off, the recheck reads only `admissible`, which ignores claims by design:

```
1. Pick(A,e1)        2. Pick(B,e1)
3. Reserve(A)        4. Recheck(A) passes     5. Attempt(A): POST /act e1
6. Reserve(B)        7. Recheck(B) passes     8. Attempt(B): POST /act e1
```

This is the interleaving `reconciled.md` item 12 lists as "[reasoned], not run". It is now run, in a model.

**`adopt` is new.**

```
1. Pick(A,e1)
2. Reserve(A)                                  admitted, owner A
3. Recheck(A) passes
4. AdoptRead(B,e1)                             B reads effect_state: admitted, owner A
5. Attempt(A): POST /act e1                    attempting, owner A
6. AdoptWrite(B): released in the name of A    released, owner A
7. Reserve(B)                                  admitted, owner B
8. Recheck(B) passes                           A's head is now `released`, so key_holders is empty
9. Attempt(B): POST /act e1
```

Why the views allow it [code]: `_recover_one` (`effects.py`) writes `released` with the adopted row's owner. `outbox_heads` takes the newest row per (effect, owner), so that `released` row hides A's later-committed-but-earlier-read `attempting` row, or, as in this trace, simply follows it. B's recheck then sees no other holder.

When it can happen [reasoned]: `recover()` has no age bound and adopts every `admitted` or `attempting` row "whichever runtime wrote it", so a second runtime that starts while the first is between its reservation and its `attempting` row is enough. That is a rolling deploy. `sweep()` needs the row to be five minutes old, so it needs a stalled runtime. With one runtime the in-process `_live` set prevents it, which `solo` confirms.

What this is and is not. It is a counterexample to a sentence in the paper, found in a model, and the trace matches the code as I read it. It was not reproduced on the engine. It does not contradict assumption 2 read strictly ("recovery assumes the runtimes before it have stopped"). It does contradict the next two sentences of the same assumption, and `reconciled.md` decision 11 ("the owner token ... makes rolling deploys safe now").

A fix should be designed in the model first. I tried one on paper, a second read of `key_holders` after writing `attempting`, and it fails: B's stale `released`-in-A's-name can still land after A's second read. A fix that works on paper is for adoption never to write in another owner's name, and for the recheck to treat any other owner's `admitted` or `attempting` head as a holder until that owner's row is older than a lease. That is a lease, and it needs T4 and a clock bound. I did not model it.

To run the real checker, with no install beyond one jar: download `tla2tools.jar` from the tlaplus releases page, then

```
/opt/homebrew/opt/openjdk/bin/java -cp tla2tools.jar tlc2.TLC -config Gate_solo.cfg  Gate.tla
/opt/homebrew/opt/openjdk/bin/java -cp tla2tools.jar tlc2.TLC -config Gate_multi.cfg Gate.tla
/opt/homebrew/opt/openjdk/bin/java -cp tla2tools.jar tlc2.TLC -config Gate_nofix.cfg Gate.tla
/opt/homebrew/opt/openjdk/bin/java -cp tla2tools.jar tlc2.TLC -config Gate_adopt.cfg Gate.tla
```

Expect the same four outcomes. Expect to fix syntax first, since the spec has never been parsed. For G4 add `PROPERTY ReachesFinal` and use `SPECIFICATION LiveSpec`.

### 5.2 Ownership, seals and undo order in Lean

```
~/.elan/toolchains/leanprover--lean4---v4.31.0/bin/lean \
  /private/tmp/claude-501/-Users-sjwiesman-mz-agents/250b8728-8cfd-4879-9e6e-7e0260082384/scratchpad/formal/Kernel.lean
```

Silent, exit 0. `#print axioms` on the main theorems shows only `propext` and `Quot.sound`.

| Theorem | Says | Claim |
|---|---|---|
| `withdraw` | A done newest run owns exactly what it names | O1 |
| `hold`, `hold_keeps` | A non-done run adds to ownership and never removes | O2 |
| `orphan_iff` | `owning_runs` calls e unowned iff the case decided against it | O3 |
| `t6_old_rule_withdraws_on_pending` | Under the old `latest_run` rule, history `[done {7}]` then `pending {}` orphans effect 7 | **T6 re-found** |
| `sealed_is_final` | Appending any rows to a sealed scope leaves it sealed | S2 |
| `sealed_output_is_not_final` | Rows `sealed@10 output 1` then `sealed@11 output 2` change the result from 1 to 2 | S3, negative |
| `first_sealed_is_final` | Under first-sealed-wins the whole row is final | S3, alternative |
| `undo_one_at_a_time`, `undo_is_newest` | At most one related orphan has an undo case, and none was confirmed later | U3 |

Each definition transcribes one view for one case or one scope: `owning` is `owning_runs` with runs newest first, `Seal.before` is the `ORDER BY` of `seal_state`, `undoable` is the `NOT EXISTS` of the undo arm of `cases`. The transcription is by hand. Nothing ties it to the SQL.

**On S3.** `seal_state` orders by `state = 'sealed' DESC, at DESC` [code: `02_cases.sql`, `seal_state`]. Among sealed rows the newest wins. The paper says "two runtimes that seal one scope write the same output and input" (3.5). That is the invariant S3 needs, and I think it does not hold with two runtimes [reasoned]: scope seals take no reservation, A's recheck can pass for run r1 with output o1, a read then changes, r2 ends the scope with o2, B's recheck passes and B seals o2, a later run reads `sealed:` as o2, and A's delayed write then seals o1 with a later stamp. The key's value changes after it was read. With one runtime the seal queue is keyed by (workflow, case, scope) [code: `runtime.py:133`], so one handler is in flight per scope and I see no such trace. For the case seal the same shape needs a zombie runtime plus `Sealer.recover` in a second one. Ordering sealed rows by `at ASC` would make the first seal win and close both, at the cost of T4 mattering more. This belongs in the Sealer model, item 2 of the plan.

### 5.3 Not prototyped, flagged

**The `cases` recursion is not monotone** [code, reasoned]. `sourced` reads `orphaned`, `orphaned` is `NOT EXISTS` over `declarations ⋈ found`, and `found` reads `sourced`. `WITH MUTUALLY RECURSIVE` iterates to a fixpoint but does not promise one exists or is unique when the recursion passes through negation. In practice an undo case declares a different effect ID (the undo, with `compensates`), so it does not un-orphan its target, and the loop is harmless. A revisit handler body is user code. If it declares the orphan's own effect ID again, the effect is owned, the handler case vanishes, the effect is an orphan again. Whether that oscillates inside one timestamp or is broken by the run having to be recorded first depends on details I did not trace. The paper's phrase "the recursion is needed because ..." should be joined by a sentence on why it converges. A bounded Z3 or Alloy search over small instances is the cheap way to look.

## 6. What the paper should say now

### 6.1 Sentences to change

| Where | Now | Change |
|---|---|---|
| 6.1, assumption 2 | "Several runtimes running at once against one schema keep effects and seals correct ... each effect is admitted once and each case sealed once." | Restrict it: true for concurrent `handle` paths. False once any runtime runs `recover()` or `sweep()` while another has an effect in flight (5.1). Either state "a runtime must not start, and the sweep must not adopt, while another runtime is live", or fix adoption and then keep the sentence. |
| 3.5 | "A `sealed` row is final: no later row of any runtime reopens the case." | True, and proved for the state. Add that the result is fixed only because every `sealed` row of a scope carries the same output, and say what guarantees that. With two runtimes and scope seals, nothing does today. |
| 3.5 | "two runtimes that seal one scope write the same output and input" | Remove or qualify. They write the same values only if no read of the scope changed between the two rechecks. |
| 6.2, "Effects: at most one admission per effect ID" | unconditional | Add "under assumption 2". |
| 6.2, "Compensation is exact and ordered" | "An effect is an orphan exactly when no declaration of any live case names it" | Per case this is now a theorem about the model. Across cases it depends on the `cases` recursion having a unique fixpoint, which is not argued. Say "is defined as", not "exactly when", until it is. |
| 6.2, "Recovery loses nothing and repeats nothing" | | Add "given the previous runtime has stopped". The model confirms it under that condition. |
| 6.1, assumption 1 | "Materialize provides strict serializability ..., and exact SUBSCRIBE progress" | Keep as an assumption, cite the isolation docs and the progress-tracking proofs (Abadi et al. 2013, Brun et al. 2021), and say no independent audit such as Jepsen exists. |
| 3.9, K8 | "stamped with `mz_now()` read in the writing transaction or just before it" | Add the obligation this creates: where a view orders rows by `at`, stamp order must equal commit order. It holds while one writer owns each (effect, owner) and each (case, scope). |
| 5.4 | "a read issued strictly after a reservation sees every invalidation and every competing reservation committed before it" | Correct, and it is the whole proof of G1 in the `multi` configuration. Worth promoting to a named lemma in 6. |

### 6.2 A verification subsection

Add a short 6.4, "Evidence". A table with one row per guarantee of 6.2 and four columns: tested (which test), model-checked (which configuration), proved (which theorem), assumed. As of today, honestly filled in:

- **Proved in Lean, for a one-case or one-scope model of the view:** withdraw and hold (K3), per-case orphan soundness and completeness, seal-state finality, undo one at a time and newest first.
- **Exhaustively checked in a bounded model (2 runtimes, 2 effects, 2 crashes), not yet in TLC:** at most one send of a non-idempotent effect and one effect per key, under one runtime at a time with crash recovery, and under two runtimes without adoption.
- **Tested on the emulator:** T1 to T7 as regression tests, no compensation while owned (8 random examples), the logical-time lint, round determinism, identity hashing.
- **Assumed:** strict serializability and progress exactness of Materialize, correctness of incremental maintenance, convergence of the recursive views, honest failure classification, target-side deduplication.
- **Known not to hold:** multi-runtime safety with adoption.

The paper should not use the words "verified" or "proved" for the system. "Model-checked at small bounds" and "proved for a hand-written model of the view" are the accurate phrases.

### 6.3 Related work to add

Ramalingam and Vaswani (idempotence), Bruni et al. (saga calculi), Crooks et al. (client-centric isolation, for the transaction claim), DBSP with its Lean development (for I2), and Resonate's Lean specification as the nearest comparable effort in durable execution. Note that no public TLA+ spec of Temporal, Restate or DBOS was found, so a checked gate spec would be a point of difference.

## 7. Ranked plan

1. **Run `Gate.tla` in TLC and fix adoption in the model before the code.** One to two days. It already pays: one new counterexample, one historical one. Add the stamp-then-write split (T4), the idempotency window (G5) and `ReachesFinal` (G4). Then decide between "one runtime, enforced" and a lease, with the model as the judge.
2. **A Sealer model.** Two days. Case seal with reserve and recheck, scope seal without reservation, two runtimes, `Sealer.recover`, an Invoker that can record a run at any time. Invariants S1, S3, S4. I expect it to produce the scope-seal trace of 5.2. Then either order sealed rows first-wins or add a reservation to scope seals.
3. **Move `Kernel.lean` into the repo with a CI job, and extend it.** A week. Add children and `unsettled` (O5), voiding (O6), deadlines (T1, T2). Add Mathlib when sets are needed. These proofs are cheap and they pin the ownership rule the whole API rests on.
4. **Trace validation against the spec.** One to two weeks. The outbox and seals tables are insert-only, so every simulation test already leaves a trace. Export it and check it is a behavior of `Gate.tla` and the Sealer spec (Cirstea et al.). This is the only item that connects the models to the SQL and Python, and it turns the existing 8-example Hypothesis test into a much stronger oracle.
5. **Ownership against undo admission, end to end (U1, U4, O5).** Three days in TLA+. One parent, one child, one effect with an undo. This is the property the paper leads with, and today it rests on a test with 8 examples.
6. **Convergence of the `cases` recursion (O4).** Start with a bounded Z3 or Alloy search for a non-converging instance, days. A proof is two to four weeks and should reuse the stratified Datalog developments in Coq or Isabelle.
7. **Maintenance as a differential test (M1).** Two days. Not a proof, but the claim "may run at any moment without changing any outcome" is strong and currently has no systematic check.
8. **Do not attempt:** a mechanized semantics of the SQL views (I1), a proof of incremental maintenance (I2), or a refinement proof from the Python runtime to the spec. Each is a research project. Cite, assume, and validate traces instead.
