# Clarity review: `docs/papers/mz-agents.md`

Angle: a reader who has never seen the system. Two readers were modelled. The paper was read in order. Every code listing and every signature in Sections 4.1 to 4.6 was checked against `src/mz_agents/sdk/`, `src/mz_agents/client.py` and `src/mz_agents/testing_local.py`. Nothing was run. Text about clocks (Section 3.9 and nearby) was skipped because it is being edited.

## Verdict

**The Temporal engineer (knows durable execution, not Materialize).** This reader understands the problem and the pitch by the end of the introduction, and can say what the system is. Two things are missing for them at that point. The introduction never says that re-execution starts from the top of the body and that every answered call is served from a recorded result, so "re-executed" reads as "the model is called again". It also never says why views are the right substrate, only that the logic lives there. The reader gets through 3.1 to 3.3 well, because "waiting is reading" is a clear idea. They stop at K7 in Section 3.5 and give up on the long `owning_runs` sentence in 3.6. By then "owner", "held", "settled", "reaches", "scope" and "version" each carry two or three meanings, and three runtime components (Invoker, Sealer, gate) have acted without being introduced. The worked trace in 4.4 would rescue this reader, but it sits 130 lines after the point where they stop. The paper also never maps its vocabulary onto theirs (case, run, action, tool, step against workflow execution, workflow task, activity).

**The database person (knows incremental view maintenance, not workflow engines).** This reader follows the OCC framing and Section 2 easily, and likes 3.3. They cannot say, after the abstract and introduction, what a "durable workflow engine" does for its user or what "declares what the case needs" means physically. "Declare" is the central verb of the paper and is never defined. They stop at the key table in Section 3.4, which is a catalogue of fifteen SDK features (races, checkpoints, undoable lists, event tails) presented before the reader has seen one line of workflow code. They would enjoy 5.3 and 5.4, which answer their real question, "why is this a view and not a table plus a scheduler", but the paper holds that answer until line 532.

**Overall.** The ideas are sound and the prose is tight sentence by sentence. The problem is load order and vocabulary. Section 3 defines the model in terms of names (views, runtime loops, SDK calls, the running example) that Sections 4 and 5 introduce, and about ten core words drift in meaning. One code example does not show the mechanism the text states. All other listings match the SDK.

## API check summary

Checked and correct: `view(relation, key=, row=)`, `Workflow(name, cases=)`, `@tool(name, version=, retry=)`, `Retry(max_attempts=, backoff=)`, `@action(name, key=, settle=, idempotency=, retry=, undo=, changes=)`, `Idempotent(ttl=)`, `NotIdempotent()`, `Changes(view, key_arg, field)`, action body `(args, idempotency_key)`, `@wf.step`, `@wf.run`, `@wf.revisit`, `@action.hold_while`, `ctx.read`, `ctx.get`, `ctx.until`, `ctx.model`, `ctx.tool`, `ctx.approval`, `ctx.act`, `ctx.step`, `ctx.child`, `ctx.each`, `ctx.loop`, `ctx.first`, `ctx.all` (accepts `None` items), `ctx.sleep`, `ctx.sleep_until`, `ctx.signal`, `ctx.events`, `ctx.undo`, `ctx.keep_open`, `ctx.now`, `ctx.key`, `ctx.log`, the error class hierarchy, `Client.start`, `CaseHandle.result/send/cancel/describe`, `Client.approvals`, `Client.respond`, `Client.pause/resume/resolve_conflict`, `Client.rollout(wf, to, plan=True)`, `run_step(fn, *args, rows=, answers=, now=)`, `check_stable(wf, input, world, answers, apply)`, and the `RuntimeConfig` defaults quoted (`eager_calls=4`, `eager_time=30 s`, `error_retry=5 min`, `sweep=60 s`, `maintenance_every=5 min`).

Defects are findings 1 and 17 below.

## Findings, ranked by how much each blocks understanding

### 1. The revisit example does not name what it compensates (severe: example)

Section 4.5:

> ```python
> @shipping.revisit
> async def recall(ctx: Ctx, change: Revisit) -> None:
>     for e in change.effects:
>         if e.action == ship.name:
>             ctx.act(recall_shipment, Recall(order_id=e.args.order_id))
> ```

**Problem.** K6 in Section 3.8 says "A compensation names what it compensates. When it confirms, the original becomes `compensated`, its claim is released". The example does not pass `compensates=`. The SDK docstring for `Workflow.revisit` (`src/mz_agents/sdk/declarations.py`) and every revisit handler in `tests/sim/` pass `compensates=e.effect_id`. As written, the listing type-checks, but by the paper's own rule the shipment never becomes `compensated`, stays an orphan and keeps its claim. I did not run it. The reader sees a handler that contradicts the rule it illustrates. The context table in 4.3 has the same gap: `ctx.act(action, args, timeout=, reissue=)` omits `compensates=`, which is a real keyword of `Ctx.act` and which 3.8 uses in prose.

**Rewrite.**

```python
@shipping.revisit
async def recall(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        if e.action == ship.name:
            ctx.act(recall_shipment, Recall(order_id=e.args.order_id), compensates=e.effect_id)
```

Add after the listing: "`compensates=` names the orphan. When the recall confirms, the shipment is `compensated`, leaves the next `Revisit` and frees its key." In the 4.3 table, change the row to `await ctx.act(action, args, timeout=, reissue=, compensates=)`.

### 2. The introduction does not say how a body gets back to where it was, or why views

Introduction, paragraph 4:

> "When a read no longer holds, the run is not aborted. It is re-executed, and its declarations replace the old ones."

Introduction, paragraph 7:

> "The second idea is where this logic lives. Every decision the engine makes [...] is a SQL view over a handful of insert-only tables"

**Problem.** The Temporal reader's first question is "what replaces the history". The answer, that the body runs again from its first line and each model call, tool call, approval and effect outcome is a keyed read answered from a stored result, first appears in 3.4 ("memoization is what a keyed read is") and is stated plainly only in Section 7. Without it, "re-executed" sounds like "pays for the model again and asks the reviewer again". The database reader's first question is "why views". The introduction says where the logic lives, not why that is the right place. The reasons are in 5.4. "Declares what the case needs" is also unexplained at this point, and "temporal filter" is used one section before it is defined.

**Rewrite.** Replace paragraph 4 with:

> mz-agents rests on a different mechanism. A run of a workflow body is a transaction. The body is an ordinary function, and every run executes it from its first line. Everything the body obtains from outside, a row, a model answer, a tool result, a person's approval, a timer, the outcome of its own effect, is a read of a named key. A key that has no value yet is read as absent, and the run stops there. The engine records every key the run read together with the value seen, and records what the run declared: the calls it needs answered, the questions it puts to people, and the external writes it wants made. The engine then validates the recorded read set the way optimistic concurrency control [1] does, with one change: validation never stops. When a recorded read stops matching the key's current value, because a row changed or an awaited answer arrived, the body is executed again from the top. Answers already recorded are read back by key, so a re-execution repeats no model call and asks no reviewer twice. The declarations of the new run replace those of the old.

Replace paragraph 7 with:

> The second idea is where this logic lives. "Which runs read a value that has since changed" is a join between recorded reads and current values. A system that polls for it scans every run, and a system that pushes it maintains its own index from keys to readers. An incrementally maintained view is that index: Materialize [5], a streaming database built on Differential Dataflow [3, 4], updates the join's result at the cost of each change. The same holds for every other decision the engine makes: which cases are due to run, which scopes may seal, which effects may commit and why the others wait, and which committed effects nothing wants any more. Each is a SQL view over a handful of insert-only tables. Deadlines are predicates on the database's logical clock inside those views, so a timer is a row that appears at its instant, with no scheduler process. The runtime decides nothing. It reads the views and moves rows.

### 3. Section 3 depends on Sections 4 and 5

Examples, all in Section 3:

> "so the recorded value is byte-identical to what the engine's `current` view held at `read_at`" (3.2)
>
> "its reads leave `live_intents`, so `rollback`, timers, races, `open_calls` and `approvals` ignore them" (3.5)
>
> "The Sealer writes a `reserved` row" (3.5), "The invoker writes `timer:<key>` seals" (3.5), "the Sealer" as a writer in the 3.4 key table
>
> "`ctx.until` is therefore not a race but a read of the row plus a named timer" (3.4)
>
> "under `ctx.keep_open`, stays reactive" (3.1 status table)
>
> "The next run reads the flag and returns `\"chargeback\"`" (3.6)

**Problem.** The execution model is stated in terms of three things the reader has not met. The views `current`, `live_intents`, `sealable`, `sealing`, `open_calls`, `approvals`, `owning_runs`, `reached`, `unsettled`, `held_effects` and `candidates` are defined in 5.3. The Invoker, Caller, Effects loop and Sealer are defined in 5.5. The SDK calls `ctx.until`, `ctx.first`, `ctx.loop`, `ctx.each`, `ctx.undo` and `ctx.keep_open` and the refund workflow are shown in 4.2 and 4.3. `ctx.keep_open` is used in 3.1, used again in "Deadlines" in 3.5, and defined one paragraph after that. `ctx.until` is used in 3.4 with no hint of what it does. The example fragments in Section 3 do not match the listing they anticipate: 3.6 returns `"chargeback"` where the body in 4.2 returns `Remedy(kind="reply_only", ...)`. The worked trace in 4.4 is the clearest explanation in the paper and comes last.

**Rewrite.** Three moves, in order of value.

(a) Open Section 3 with a short map of the moving parts, before 3.1:

> Three kinds of process appear below. Materialize holds every table and view. Endpoints are stateless HTTP servers that host workflow code. The runtime is the one process that talks to both, and it has four loops, each fed by one view. The Invoker runs the body of each case in `due` and records the run. The Caller answers the model and tool calls in `open_calls`. The Sealer writes seals for the runs in `sealing`. The gate is the loop that commits the effects in `eligible`. Other views named in this section are engine internals. Section 5.3 defines each. Here a view name stands for the condition it computes.

(b) Move the 4.2 listing, or a 15-line cut of it (chargeback check, `triage`, `choose`, refund, reply), to the end of Section 1, and move the 4.4 trace to follow it as "one case from start to end", with the sentence "Section 3 states the rules behind each numbered event". Section 3 can then cite events of the trace instead of inventing fragments.

(c) In 3.4, drop `ctx.until` to one clause that says what it is: "`ctx.until(view, key, predicate, timeout=)`, which waits for a row to satisfy a predicate, is a read of the row plus a named timer, not a race."

### 4. "Held" and "hold" carry three meanings

> "A run that suspends or fails is still deciding, so what it omits is held: kept, but not allowed to commit, ask a person, seal, or be undone." (Section 1)
>
> "Under the default `on_conflict=\"hold\"` neither commits until an operator chooses one" (3.7)
>
> "Not held by a re-deciding owner | `held_effects`" (3.7 admission table)
>
> "`held` explains, for every wanted key not yet claimed, the first reason it is not admitted: no candidate left, a re-deciding owner, a conflict, a pause, `hold_while`, a budget, or the settle window." (5.3)
>
> "The outbox claim on its (action, key) is held from reservation" (6.2)
>
> "Run 5 is pending, so the notice mail it omits is held, not withdrawn." (4.4, about an email already sent)

**Problem.** "Held" is (1) the ownership state of K3 and K4, (2) any reason an effect waits at the gate, as in the `held` view, `hold_while` and `on_conflict="hold"`, and (3) plain English for a lock or a claim. A reader who learned K4 ("a held declaration may not commit") reads the 4.4 trace and finds a confirmed email "held", which cannot mean "may not commit". The `owning_runs.held` column, the `held_effects` view and the `held` view are three objects with one root.

**Rewrite.** Reserve "held" for K3 and K4, and say what it means for a committed effect. Use "waits at the gate" for meaning 2 and "keeps its claim" for meaning 3. Replace the intro sentence with:

> A run that suspends or fails is still deciding, so what it omits is held. A held declaration stays owned and frozen: if it has not committed it may not commit, and if it has committed it may not be undone. A held case may not ask a person or seal.

In 5.3 write: "`held` (the operator's view, not K4's state) lists every wanted key that waits at the gate with the first reason it waits". In 4.4 step 6 write: "Run 5 is pending, so the notice mail it omits is held: it stays owned and is not an orphan."

### 5. "Owner" means both the case that owns a declaration and the runtime that wrote a reservation

> "an effect that no owner declares any longer is compensated" (Abstract)
>
> "with a reserve-then-recheck admission under an owner token" (Section 1, contribution 3)
>
> "**K5 Gate.** Reserve with an owner token" (3.7)
>
> "The runtime writes an `admitted` row to the outbox, stamped with its `owner`" (3.7)
>
> "Not held by a re-deciding owner" (3.7)
>
> "A step, iteration or choice seal owns its declarations while a live owner reaches it." (K7, 3.5)

**Problem.** Ownership (K3) is the paper's second main idea, and an owner there is a case, through its owning runs. In K5, in the `outbox.owner` and `seals.owner` columns and in "owner token", an owner is a runtime process. The two appear within three lines of each other in 3.7. The reader who meets "owner token" in the contributions list, before ownership is defined, takes it to be the K3 notion.

**Rewrite.** Keep "owner" for K3. Call the other one the runtime's reservation token.

> **K5 Gate.** A runtime reserves an effect's key with a token that names the runtime, then rechecks in a strictly later transaction. The recheck passes when the effect is still admissible and no other effect, and no other runtime's reservation, is on its key.

Contribution 3: "with a reserve-then-recheck admission in which each reservation names the runtime that made it". In 3.7: "stamped with the runtime's token (column `owner`)".

### 6. "Settle", "settled" and "producer"

> "after a settle window and whatever checks and budgets the action declares" (Section 1)
>
> "**K7 Seal.** A scope is sealed by a strictly later recheck that its run is still valid and its case is settled." (3.5)
>
> "**K4 Hold.** A held declaration, and any cell whose producer is not settled, may run but may not commit" (3.6)
>
> "Root cases and case-sealed cases are settled, and a child is settled by a declaration that is not held, of a run that is not rolled back, of a settled case." (3.6)
>
> "A case sealed more than `retention` ago whose effects are settled moves to the `archive_` tables" (5.8)

**Problem.** A settle window is a delay at the gate. A settled case is one whose existence rests on firm declarations all the way up to a root. Settled effects, in 5.8, are effects with a final state and no pending undo. K7 uses "settled" one section before it is defined. "Producer" appears once, in K4, and is never defined. The reader cannot apply K4 without reading the `unsettled` view.

**Rewrite.** Keep "settle window" for the gate. Rename the case property, for example to "grounded", and define it where K7 first needs it:

> A case is **grounded** when its existence does not depend on a decision still in flight. A case started by a row, by `Client.start`, or already sealed is grounded. A child case is grounded when some grounded parent declares it in a run that is valid and not held. A derived undo or handler case follows the same rule through the case that produced its orphan.
>
> **K4 Hold.** A held declaration, and every case that is not grounded, may run but may not commit: no admission, no request to a person, no seal, and no undo.

In 5.8 replace "whose effects are settled" with "whose effects are all final".

### 7. "Version" and "key" are overloaded, and the SQL listing depends on one of the meanings

> "Runs are numbered per cell." (3.1) and `runs`: "(workflow, case, version, status, ...)" (5.2) and `ORDER BY workflow, case_id, version DESC` (5.3)
>
> "Each distinct (effect ID, action, key, args) declared by a valid run is a *version* of its (action, key)." (3.7)
>
> "its code version | `version:<wf>/<case>`" (3.4), "model alias and version", "tool name, version" (3.4), "The protocol version is 1" (5.6)
>
> "two runtimes can invoke one case at once and record the same version twice" (6.1)
>
> "**Keys** are the first primitive." (3.4), "the hash of its action, business key, arguments" (3.7), "The key is a lock" (3.7), "A call made with `key=`" (3.4), `ctx.key` "the case ID" (4.3), `view(..., key="order_id")` (4.1), "idempotency key" (3.7)

**Problem.** "Version" names the run number, a variant of an effect, the code version, the tool version, the model version and the protocol version. The `owning_runs` listing in 5.3 cannot be read without knowing that `runs.version` is the run number, which the paper never says. "The same version twice" in 6.1 is ambiguous between run number and code version. "Key" names a read key (the unit of validation), a business key (the unit of locking), a view's key column, a case ID and a memo key. "Two versions of one key are a conflict" uses the second sense of both words in a section that just used the first sense of both.

**Rewrite.** Use "run number" for `runs.version` and say so in 3.1 and 5.2: "Runs are numbered per case. The number is the `version` column of `runs`." Use "variant" for effects: "Each distinct (action, business key, arguments, issue) declared by a valid run is a *variant* of its (action, business key). Two variants of one business key are a *conflict*." Always qualify "key" outside 3.4: "read key", "business key", "case ID", "idempotency key". In 6.1 write "record two runs with the same run number".

### 8. K7 and the definition of a seal

> "A seal is the second kind of fact the engine knows, beside a read value: a scope whose run is accepted." (3.5)
>
> "**K7 Seal.** A scope is sealed by a strictly later recheck that its run is still valid and its case is settled. The case seal is permanent and ignores retraction of the case's source. A step, iteration or choice seal owns its declarations while a live owner reaches it. A deadline seals when it is first recorded."
>
> "`timer:<read key>` | a run first recorded the timed read | the deadline" (3.5 table)

**Problem.** Four issues. (1) K7 appears between K2 and K3, and its third sentence uses "owns", "live owner" and "reaches", which 3.6 defines. (2) "Strictly later" has no stated reference point. Later than the record of the run, or than the reservation? (3) The abstract and the first sentence of K7 define a seal as something validated by a recheck, and the last sentence of K7 gives deadlines a seal with no recheck. A deadline is not a scope of the body either. The reader has one word for "validated and fixed" and "fixed on first sight". (4) "Choice" is used in K7, the contributions and 3.10, and is tied to `ctx.first` only by a later aside ("a `ctx.first` choice").

**Rewrite.**

> A **scope** is a part of a case that can be fixed on its own: the whole case, one step, one iteration of a loop, or one *choice*, the first to resolve of several waits (`ctx.first`). A **seal** is the engine's record that a scope is fixed.
>
> **K7 Seal.** A scope may be sealed when its run recorded the scope as ended, every read made in it still matches, and its case is grounded (Section 3.6). The Sealer checks that condition again in a transaction strictly later than the one that recorded the run, or for a case seal the one that wrote the reservation, and writes the seal only if it still holds. A sealed scope's reads stop counting and its result does not change. The case seal is permanent, and the case exists from then on whatever becomes of the row or parent that started it.
>
> A **deadline** is fixed differently: the first run that records a timed read fixes its `fire_at`, with no recheck. The engine stores it in the same table as the seals.

Move "A step, iteration or choice seal owns its declarations while a live owner reaches it" to 3.6, after K3, where "owns" and "reaches" are defined.

### 9. The `owning_runs` paragraph cannot be parsed

Section 3.6:

> "The `owning_runs` view implements K3 directly: a case's newest run, and while that one is not done, every run since its newest done run, that one included. Every one of them but a newest run that did not fail is marked `held`. `declarations` is the effects and children those runs declare outside sealed scopes, plus, through the recursive `reached` view, the effects and children declared inside the sealed scopes the case still reaches: a scope whose `sealed:` key an owning run read, a scope under a reached scope, an iteration whose loop's checkpoint an owning run read, and the iteration before a reached iteration. A declaration only held runs make is held."

**Problem.** This is the definition of the paper's central rule, and it takes several readings. "That one included" has two candidate antecedents. "Every one of them but a newest run that did not fail" is a double exception. A question the reader must answer to follow the trace, "can the refund declared by a pending run commit", is answerable only by working through this sentence. The answer is yes, and step 8 of 4.4 relies on it. The introduction's summary ("a run that suspends holds") points the other way for a reader who skims.

**Rewrite.**

> The runs that own a case's declarations depend on the status of its latest run.
>
> | Latest run | Owning runs | Which are held |
> |---|---|---|
> | `done` | the latest run alone | none |
> | `pending` | the latest run, and every earlier run back to and including the latest `done` run | all but the latest |
> | `failed` | the same set | all, the latest included |
>
> A declaration is held when only held runs make it. So what a pending run declares itself may commit, and what it omits but an earlier owning run declared is frozen. What a failed run declares is frozen too.
>
> A sealed scope's declarations are owned while the case still **reaches** the scope: an owning run read the scope's `sealed:` key, or read the checkpoint of the loop the iteration belongs to, or reaches a scope that contains it or an iteration that follows it.

### 10. Eight rules, six primitives, and Section 3.10

> "The kernel has six primitives: keys, cells and runs, requests, effects, ownership, and seals. Eight rules, K1 to K8, govern them." (Section 3 opening)
>
> "**Keys** are the first primitive." (3.4, the fourth subsection)
>
> "### 3.10 The model in five sentences"

**Problem.** The rules appear in the order K1, K2, K7, K3, K4, K5, K6, K8 and are never listed together. The six primitives do not match the nine subsections. "Requests" has no subsection and is defined only in passing ("go into a ledger"). The "ledger" is then used in 5.9 and Section 7 ("ledger hits") without the paper saying that it is the `requests` and `results` tables. Keys are "the first primitive" but come after cells and runs. "Kernel" is itself undefined next to "engine", "runtime" and "model".

On 3.10 specifically: it does summarize the three mechanisms, and each sentence is true. It is not a summary of the model, for four reasons. (1) It omits the idea that makes the rest work: everything the body waits for is a read of a key, absence is a value, and so waiting, timers and retries are all validation. (2) It omits K4's consequence that held work does not commit, saying only "nothing is reversed". (3) It uses "suspended" where the status is `pending`, and "valid" where K7 says valid and settled. (4) It is the third near-verbatim statement of the same paragraph, after the abstract and the introduction, and the conclusion is the fourth. Placed at the end of Section 3 it restates. Placed at the start it would orient.

**Rewrite.** Renumber the rules in order of appearance (K3 Seal, K4 Own, K5 Hold, K6 Gate, K7 Compensate, K8 Time) or move 3.5 after 3.6. Replace the opening of Section 3 with:

> The model has five kinds of object. A **key** names one readable value. A **case** is one instance of a workflow, and a **run** is one execution of its body. A **request** is a question a run needs answered by a model, a tool or a person. An **effect** is a write to an external system. A **seal** records that part of a case is fixed. Eight rules govern them.
>
> | Rule | Statement |
> |---|---|
> | K1 Record | A run is recorded after its read, with the exact values it read. |
> | K2 Validate | A run is valid while every read it made outside a sealed scope matches the key's current value. An invalid run is replaced by a new run. |
> | K3 Seal | A scope is sealed after a strictly later check that its run is still valid. A sealed scope's result is fixed. |
> | K4 Own | A case owns what its latest `done` run declared, plus what later runs declare. A `done` run withdraws what it omits. A `pending` or `failed` run holds it. |
> | K5 Hold | Held work is frozen: it does not commit and is not undone. |
> | K6 Gate | An effect commits once per business key, by a reservation and a later recheck. |
> | K7 Compensate | A committed effect that no case owns is undone by its declared undo, or handed to a handler or an operator. |
> | K8 Time | Every timestamp a view compares comes from Materialize's logical clock. |

Replace 3.10 with a version that carries the missing idea, and move it to the start of Section 3:

> Everything a body obtains from outside is a read of a key, and a key with no value yet is read as absent. A run executes the body from the top against one snapshot, and the engine records what it read and what it declared. A run stays valid while its recorded reads match current values. When one stops matching, because data changed or an awaited answer arrived, the body runs again. A step, an iteration, a choice and the case itself are sealed once a later check finds their run still valid, and a sealed scope's reads stop counting. A `done` run withdraws what it omits, and a `pending` or `failed` run holds it, so nothing commits and nothing is undone while the case is still deciding. Effects commit one at a time through a gate, once per business key, and a committed effect that no case owns any longer is undone by its declared undo.

### 11. Run and case outcomes have too many names

> "a run that completes withdraws what it omits, and a run that suspends or fails holds it" (Abstract)
>
> "`done` | The body returned." and "`pending`" and "`failed`" (3.1)
>
> "A completed run" (K3), "a suspended run" (3.10, Conclusion), "a run that waits" (4.6), "park in a long wait" (Section 7)
>
> "minus reads once the case is finished" (5.3), `finished` as a `runs` column (5.2), "unfinished case" (3.5), "case-sealed cases" (3.6), "asks to end the case" (3.1)
>
> "A run with any mismatch is rolled back." (3.3), "recorded invalid" (K1), "Validation says when a run is stale." (3.6)

**Problem.** Runs: "completed", "done" and "returns" are one state, and "suspended", "pending", "waiting" and "parked" are another. Cases: "finished", "ended", "sealed" and "case-sealed" are one state, while `finished` is also a column of a run meaning "this run asked to end the case". Validity: "invalid", "rolled back" and "stale" are one state. "Rolled back" misleads the database reader in particular, because nothing is undone when a run is rolled back. Its declarations stay until a new run replaces them.

**Rewrite.** Fix one word per state in 3.1 and use it everywhere: a run is `done`, `pending` or `failed`, a run is valid or invalid, and a case is open or sealed. Add to 3.3: "The view that lists invalid runs is named `rollback`. The name is historical in the OCC sense only: an invalid run's writes are not undone. They stand until a later run replaces them." Abstract: "a run that returns withdraws what it omits, and a run that is waiting or has failed holds it".

### 12. "Declare" is never defined

> "the run declares what the case needs (calls, questions for people, timers, child cases, external effects)" (Abstract)
>
> "**What the run declares is its write set.** Intents hold its effects, the children it starts and the scopes that ended in it. Requests it needs answered [...] go into a ledger." (3.2)
>
> "Awaiting a `Pending` is what records its emission" (4.3), "Several emitters of one version share it." (3.7)

**Problem.** The abstract's list of declared things includes timers and calls. K3 and `declarations` in 3.6 cover only effects and children. Approvals and calls are "requests". "Intents", "declarations", "emissions" and "the write set" overlap without a stated relation. The database reader wants to know what row a declaration is.

**Rewrite.** Add to 3.2:

> To **declare** is to state, during a run, something the case wants to exist. A run declares three kinds of thing. An **effect** is an external write it wants made. A **child** is another case it wants to exist. A **request** is a question it wants answered by a model, a tool or a person. Nothing happens at the point of declaration. Each declaration is recorded with the run as a row, and views over those rows decide what is asked, started and committed. Effects and children are subject to ownership (Section 3.6). A request needs no ownership rule, because it is wanted exactly while a valid run of an unheld case reads its answer.

Use "declare" for all three and drop "emission" and "emitters".

### 13. "Cell" and "case" are one thing with two names

> "A **case** is one instance of a workflow, identified by a case ID, and the pair (workflow, case ID) is a **cell**, the unit the engine schedules." (3.1)
>
> "**K3 Own.** A cell owns what its latest completed run declared" and "any cell whose producer is not settled" (K4) and "it gets a derived compensation cell" (K6) and "**Children** are declared cells." (3.4)
>
> "Spreadsheet-style recomputation, in which a cell is a function of the cells it read" (Section 8)

**Problem.** The definition gives no difference between a case and a cell, and the text uses "cell" about ten times and "case" several hundred, with K3, K4 and K6 using the rarer word. Section 8 then uses "cell" for a spreadsheet cell. If "cell" exists to carry the spreadsheet analogy, the paper should say so in 3.1. If not, it should go.

**Rewrite.** "A **case** is one instance of a workflow, identified by the pair (workflow, case ID). It is the unit the engine schedules, and nothing in the engine is finer." Replace "cell" with "case" in K3, K4, K6 and 3.4.

### 14. Undefined columns and terms that the argument needs: `since`, "identity input", "wanted", "issue", "world", "warm"

> "the answer if its `since` precedes `fire_at`" and "Only keys with a `since` can win a race" (3.4)
>
> "its output and the input its identity was checked against" (3.5 table), "with its output and identity input" (3.5)
>
> "A wanted effect may commit when all of the following hold." (3.7)
>
> "the hash of its action, business key, arguments and issue number" (3.7)
>
> "`current_base` unions the world's live keys" (5.3), "The runtime warms the snapshot" (4.4 step 1)

**Problem.** `since` is the third column of `current` (the time the value appeared), which the paper never states. The 5.3 listing shows the column unnamed. What a step's identity is, and what happens when a step is reached again with different arguments, is not stated for steps. It is stated only for calls with `key=`. "Wanted", "issue", "the world" and "warm" each appear before or without a definition.

**Rewrite.** In 3.4, before the table: "`current` gives each key a value and, for keys whose value arrives at an instant, a `since` time." For steps, add to 3.5: "A step's scope name hashes its arguments, so a step reached with different arguments is a different scope. With `key=` the scope is named by the key instead, the seal stores the arguments, and reaching it with other arguments raises `StepInputChangedError`." In 3.7: "An effect is *wanted* while a valid run of some case declares it." and "The issue number starts at 0 and counts reissues (see `reissue=` below)." Define "the world" once in 3.4 as "the relations the workflows read".

### 15. `admitted` is the name of the reservation, and one window has three names

> "The runtime writes an `admitted` row to the outbox [...] If the effect is no longer admissible [...] it writes `released`" (3.7)
>
> "at most one admission per effect ID, at least one attempt per admitted effect [...] Once admitted and past the recheck" (6.2)
>
> "The attempt window is measured from the first durable `attempting` row." (K5), "opens its idempotency window" (3.7), "while the action's `ttl`, measured from that row, is open" (3.7)

**Problem.** The state named `admitted` is a reservation that may be released, while "admission" in prose means the commit. The seal protocol calls the same step `reserved`. "Attempt window", "idempotency window" and `ttl` are one interval.

**Rewrite.** In 3.7: "The runtime writes the reservation, a row in state `admitted`". In 6.2: "at most one effect per key passes the recheck, and each effect that passes is attempted at least once". Use "idempotency window" throughout and define it once: "the action's `ttl`, measured from the effect's first `attempting` row".

### 16. The paper has no vocabulary bridge for either reader

> "**Durable execution by replay.** A workflow is a deterministic function of an event history. Each command and each result is appended to the history, and on recovery the code runs again with each command matched to the next history event [6, 7, 8]." (Section 2)

**Problem.** The Temporal reader has to infer that a case is a workflow execution, that a run is closest to a workflow task, that actions and tools are the two halves of an activity, and that a step is not an activity at all. That last one is a trap. In Temporal a "step" suggests a unit of work that runs once. Here it is a region of the body whose result gets fixed. The database reader gets two sentences on what a workflow engine is.

**Rewrite.** Extend the Section 2 paragraph:

> **Durable execution by replay.** A durable workflow engine runs application functions that may wait for hours and must survive process failure. The function calls *activities*, units of work with side effects, and waits for timers and for *signals*, messages from outside. The engine makes a workflow a deterministic function of an event history. Each command and each result is appended to the history, and on recovery the code runs again with each command matched to the next history event [6, 7, 8].
>
> | This paper | Closest term in Temporal | Difference |
> |---|---|---|
> | case | workflow execution | exists while a row, a start or a parent declares it |
> | run | workflow task | executes the body from the top against one snapshot |
> | tool | activity that only reads | its recorded answer may expire and be fetched again |
> | action, effect | activity that writes | keyed by a business key and shared across cases |
> | step | none | a region of the body whose result is fixed once it returns |
> | event | signal | read like any other key |

### 17. Section 4.2 text describes things the listing does not contain

> "Four things to notice. The code is straight-line Python with ordinary control flow. It may branch on anything it read and may change between versions. Nothing says [...]. `choose` reads the policy [...]. And the body may read `refunded_cents` inside a step, because a sealed step is not re-decided by the refund it chose."

**Problem.** The listing never reads `refunded_cents`. It appears only in `changes=` on the action in 4.1. The reader looks for the read and does not find it. The paragraph makes five points under "four". `guard` takes `(remedy, ev)` and is not defined or described. In `examples/refunds/app.py` it enforces invariants the model is not trusted with. `ctx.child(..., timeout=timedelta(hours=1))` can raise `ChildTimeoutError`, which the listing does not catch, so a slow fraud review fails the run. A reader who has just learned that a failed run holds everything will ask whether that is intended. Related: the 4.3 table lists `ctx.step(..., timeout=)` without saying that its timeout raises `ChildTimeoutError` (it does, in `_Step._resolve`), and omits `ctx.reason`.

**Rewrite.** Either add the read to `choose`, for example `paid = ctx.get(payments, ev.order_id, fields=("refunded_cents",))` with a guard that uses it, or replace the last sentence with: "A step is also the place to read a field the body's own effect changes. `refund` declares that it changes `refunded_cents`. A body that read that field outside a step would be invalidated by its own refund, and the `changes=` lint rejects it." Change "Four things" to "Points to notice". Add one clause for `guard`: "`guard` applies invariants the model is not trusted with". Catch `ChildTimeoutError` in `choose` and return an `escalate` remedy, or drop the `timeout=`.

### 18. Section 4 never shows an `Endpoint`, a row model, or how the pieces start

> "An `Endpoint` collects the declarations into a manifest and serves them over HTTP." (Section 4)
>
> "A **view** binds a relation for point reads by key, with a pydantic model as its row. Only the model's fields can be read" (4.1)

**Problem.** No listing constructs an `Endpoint`, so the reader cannot see how the views, actions, tools and workflows are registered or what a code version is at the point 5.9 needs it. No row model is shown, so "only the model's fields can be read, and each field read is one key" has no anchor. `Ticket`, `Payment`, `Refund` and `Remedy` are used but not defined.

**Rewrite.** Add to 4.1:

```python
class Payment(BaseModel):
    open_chargeback: bool
    refunded_cents: int

ENDPOINT = Endpoint([wf, fraud_review], actions=[refund, reverse, send_email], tools=[track],
                    views=[tickets, orders, payments, policy], code_version="v1")
```

And one sentence: "`mz-agents deploy` creates the engine's views from the endpoint's manifest, `mz-agents serve` serves the endpoint, and `mz-agents run` starts the runtime."

### 19. Section 3.2's protocol paragraph and Section 3.4's opening state slogans

> "The endpoint is a pure function of its request, so retrying an invocation is always safe. The runtime owns every value. The runtime owns time. The endpoint owns identity" (3.2)
>
> "Every key has a writer, and the writer's behavior is the policy for when a recorded observation is replaced by a newer one." (3.4)
>
> "Everything the SDK offers falls out of this table, the seals and the gate." (3.4)

**Problem.** "Owns" here is a third sense of ownership, two sections before K3. "Owns every value" and "owns time" are slogans whose content the reader has to reconstruct. The 3.4 sentence about writers is correct and important but abstract. The reader needs it said as a consequence. The last sentence refers to seals and the gate before either section.

**Rewrite.**

> Four contracts between the runtime and the endpoint follow. The endpoint's response depends only on its request, so the runtime may retry any invocation. The endpoint reports which keys it read, and the runtime supplies and records their values. The endpoint reads no clock: the request carries `read_at` and the deadlines. The endpoint computes the IDs of calls, effects and scopes, because only user code sees their full content, and the runtime recomputes each ID from the response and rejects a mismatch.

> Each kind of key changes on its own schedule, and that schedule decides when a run that read the key is invalidated. A model answer never changes, so reading it never causes a re-run. A row changes whenever its source does.

### 20. Section 7 uses labels and comparisons the paper never introduces

> "S6, 200 pages of a paginated tool through `ctx.loop` | 99 s, 202 runs, 1,856 intent rows"
>
> "S6 at 200 pages takes 95 to 100 s, against a replaying framework's seconds. Getting under 30 s would mean recording fewer runs or answering from a previous snapshot"
>
> "with the methods recorded in `docs/reviews/2026-11-09-kernel-and-api/baseline-phase17-3.json`"

**Problem.** "S6" is a scenario name from `comparisons/` and is not introduced. "A replaying framework's seconds" names no framework and gives no number. "Under 30 s" is a target with no stated origin. The file path carries a project phase number, which is chronology and means nothing to a reader of the paper.

**Rewrite.** "A loop that fetches 200 pages from a paginated tool, one page per iteration of `ctx.loop`, takes 95 to 100 s, 202 runs and 1,856 intent rows. The same loop under a replay-based engine takes [measured figure] on the same machine [or drop the comparison]. Each page costs about 0.5 s because it is a run, a result and a fresh read. Lowering that cost means recording fewer runs or answering from an earlier snapshot, and either gives up the run history or the single `read_at` per run." Cite the method file as "the benchmark script in the repository" or by a stable name.

### 21. Smaller term collisions

- **"Fact".** "its result is a fact" (Section 1) and "the second kind of fact the engine knows" (3.5) against the `facts` table, which holds client writes (`start`, `event`, `cancel`), and "A `cancel` fact" (3.6). Use "fixed result" in the first two.
- **"Intent".** The `intents` table against `Intent`, the classifier output type in 4.2 (`intent, tracking = await ctx.all(...)`, `ev.intent`). Rename the example type to `Classification` or note the clash.
- **"Scope".** A sealable part of a case (3.5) against "Identity scopes are another thing to learn: effects are global, calls are per case" (Section 7). Write "Identity has three ranges".
- **"Request".** A model, tool or person request (3.2), the HTTP request ("a pure function of its request"), and an approval request. Qualify the HTTP one as "invocation request".
- **"Live".** Live case, live run, live read, live owner, live code version, `live_intents`. Defined only for `live_intents` in 5.3. Define "live read" in 3.3 as "a read by the latest run of an open case, outside any sealed scope".
- **"Reaches" and "unreached".** Used in K7 and the Voiding paragraph before the `reached` view is explained. Covered by the rewrite in finding 9.
- **"Orphan".** Used in the introduction ("which effects are orphaned") and 3.6 before its definition in 3.8. Add a gloss at first use: "orphaned, meaning committed and no longer owned by any case".
- **"Kernel".** Used in the abstract and Section 3's opening without definition next to "engine", "runtime" and "model". State once: "the kernel is the execution model of Section 3, the engine is its SQL, and the runtime is the process that drives it".

### 22. The abstract is one 330-word paragraph that defines three mechanisms with undefined words

> "A *seal* fixes a scope once a strictly later recheck finds its run still valid: the case when the body returns, a step when it returns, a loop iteration when it ends, the first of several waits when one resolves."

**Problem.** "Scope", "strictly later recheck", "owner", "business key" and "the case" all appear before any definition. The seal sentence in particular is hard to parse because the colon list reads as examples of "valid".

**Rewrite.** Split the abstract into two paragraphs at "Three mechanisms bound what re-execution may change", and state each mechanism by its effect:

> Three mechanisms bound what re-execution may change. A *seal* fixes a finished part of the workflow, a step, a loop iteration, the first of several waits to resolve, or the whole case, after a second check finds that the run that finished it is still valid. From then on its reads are ignored and its result stands. An *ownership* rule decides what an omission means: a run that returns withdraws whatever it no longer declares, and a run that is waiting or has failed leaves earlier declarations frozen. A *gate* commits each external effect once per business key, and a committed effect that no case declares any longer is undone by the undo its author declared.

### 23. Style rule violations (minor)

- **Section citations.** 22 uses of "(Section N.N)" or "Section N". The project rule bans §-citations. If the rule applies to the paper, most can go once the order in finding 3 is fixed. Those in the contributions list are conventional for a paper and could stay as an exception.
- **Chronology.** `baseline-phase17-3.json` in Section 7 names a project phase. "whatever the step's reads now say" (3.5), "as of now" (5.7) and "any longer" are statements about state, not history, and are fine.
- **Narration.** "Consider a support workflow" (Section 1), "Three cases show why the split by run status is the right one." (3.6), "Four things to notice." (4.2), "Three properties make this a transaction in the database sense." (3.2), "Three consequences follow, and the engine depends on each." (3.3), "We describe the kernel, ..." (Abstract). These announce what follows instead of stating it. Each can be deleted or replaced by the first item.
- **Sentence fragment.** "Not of an event history and not of a previous run." (3.2).
- **Slogan sentences.** "OCC validates once. The engine keeps the check and drops the 'once'." (3.3), "That is what 'fixed once it returns' means." (3.5), "The view is that index." (5.4). These read well but state no contract. Keep at most one.
- **Em-dashes and semicolons.** None found in prose.

## Where each reader stops

| Reader | First stumble | Stops | Why |
|---|---|---|---|
| Temporal engineer | Section 1, "It is re-executed": assumes calls repeat | K7 in 3.5, then the `owning_runs` sentence in 3.6 | owner, held, settled, reaches used before or against their definitions, and Sealer and Invoker not introduced |
| Database person | Abstract, "declares what the case needs" | The key table in 3.4 | fifteen SDK features before any workflow code, and "why views" deferred to 5.4 |

Both readers resume at 4.4 if they skip ahead. That trace should come first.
