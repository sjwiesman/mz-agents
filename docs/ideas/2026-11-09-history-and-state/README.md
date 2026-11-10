# Making work stay as it was: suggestions

Status: ideas for discussion, none designed in detail or implemented.

Five independent proposals, each from a different angle, answer one question. What would it take for mz-agents to be the best framework in the four-way comparison (`comparisons/COMPARISON.md`, and the blind review), keeping its reactive strengths while making "work should stay as it was when it happened" cheap and natural? The brief they shared is `BRIEF.md`. Their full proposals are next to this file:

| File | Angle |
|---|---|
| `data-model.md` | History versus state: facts, premises, a case ledger |
| `programming-model.md` | How an author says what stays fixed: read modes, phases, primitives |
| `engine.md` | Making the costly parts cheap underneath: deltas, scans, lifetimes |
| `synthesis.md` | A product that wins every row: procedures, entities, edges |
| `theory.md` | What "happened" means when validation never stops |

This document combines them into ranked suggestions.

## 1. The diagnosis they share

Every proposal reached the same diagnosis independently, in different words.

The engine has two kinds of key but treats every read the same way:
- **Premises** are keys whose writer keeps writing: view rows, events, step outputs. They should be validated for as long as a decision depends on them.
- **History** is keys written once and fixed once recorded: model and tool answers, effect outcomes, timers, child results.

Today an author cannot move a read from one class to the other, and a step cannot record history of its own. A step's reads are therefore premises until the whole case finishes. In database terms the whole case is one Datalog stratum, and the only boundaries that make anything "happened" are a finished case, which is too coarse, and a committed effect, which fixes the effect but not the reads behind it.

The scenario failures are this one gap in different forms:

| Scenario | Symptom | Same gap |
|---|---|---|
| S2 | A policy change during the 120-day chargeback watch re-asks approval for a refund already paid | The decision's reads never become history |
| S5 | Each chat message needs its own child case, and history is carried in child input, which is quadratic | An answered turn cannot become history |
| S6 | 202 runs and 20,705 intent rows, every page replayed every run | A page's contribution cannot become history |
| S7 | The booking references are recovered by replaying through a tool | Action results are not recorded at all |

The engine angle added a second, independent half. Much of the S6 cost is not the model at all. It is how the engine stores read sets, ships snapshots, walks chains of dependent calls and never forgets. Its baseline for S6 at 200 pages, with 1.3 KB pages: three separate flows of about 26 MB each (pages copied into intents, re-fetched from `current` every run, and shipped again in snapshots). With 20 KB pages, each flow is about 400 MB.

## 2. Where they converge

| | Data model | Programming model | Theory | Synthesis | Engine |
|---|---|---|---|---|---|
| Main construct | `ctx.decide` / `ctx.state` (facts) | `ctx.phase` / `ctx.loop` / `ctx.each` | `ctx.once` / `ctx.fold` | `@wf.procedure` (journaled step) | `wf.scan` (engine-maintained fold) |
| Grain | block in a step | block in a step | block in a step | whole step | one declared chain |
| How it commits | finish-style acceptance | finish-style recheck | internal `$seal` effect through the gate | journal | n/a |
| Records action results | yes | yes | yes | yes | yes |
| Declared undo or compensation | ledger + `undo=` + `ctx.unwind` | `Undo` + `ctx.saga` | `undo=` + `ctx.group` | `compensate=` + `ctx.unwind` | n/a |
| Pinned reads | sugar | a one-read phase | sugar | `ctx.pin` | one of three read grades |
| Identity expiry | | identity windows | | `dedupe_for` | `retain=`, epochs |
| Deadlines from every earlier run | yes | yes | yes | yes | `deadlines` table |
| Default read mode | live | live | live, with a written argument for why | live in steps, pinned in procedures | live |

So: four of five recommend a construct that lets an author mark work as settled, all five want action results recorded, four want a declared undo, and none want reads pinned by default.

## 3. Suggestions, ranked by leverage

### 1. Settled blocks: a sub-transaction that becomes history

**The core idea, recommended in some form by four of five.** A named region of a step that is live while it runs and becomes history once it completes:

```python
result = await ctx.phase(name, fn, *args)    # or ctx.once / ctx.decide

loop = ctx.loop(name, init=State())          # each iteration is a phase, carrying state
async for it in loop:
    ...
    it.state = ...
    if done:
        it.stop()

each = ctx.each(name, items, init=State())   # one phase per item of a live list
```

**Semantics,** in the programming-model angle's precise form. When a phase completes, it **seals**: a strictly later recheck confirms the run that completed it is still valid, the same protocol as validated finish and effect admission. From then on:

1. Every read the phase made is pinned at the value the sealing run saw. Pins are per phase, so the same key read in two phases has two pins.
2. Every declaration the phase made (effects, children, approvals, calls) is owned by the seal, not by the latest run. A later run that does not reach the phase does not withdraw them. Only cancelling the case does.
3. The phase's result is recorded. A later run that reaches it receives the result and skips the body.

Code outside a phase is unchanged: live reads, provisional declarations, re-run from the top. The rule an author reads: **inside a phase, the world is as it was when the phase sealed. Outside, the world is live.**

**What the SDK can check,** which is what makes this better than documented rules:
- Phase names are unique and phases do not nest.
- Carried state has a canonical JSON form.
- A phase's arguments are hashed into the seal. Reaching a sealed phase with different arguments fails the run with `PhaseInputChanged`, which catches a live fact leaking into a sealed computation.
- A replayed sealed phase that declares something it did not seal fails with `NondeterminismError`. This is the one determinism rule, and the engine checks it.

**Scenarios.** From the angles' rewrites:
- **S2:** one boundary. The remedy choice, policy read, model call and approval are in the phase. The chargeback read and the refund are deliberately outside it, so a chargeback can still withdraw or reverse the refund. A later policy change no longer re-asks approval.
- **S5:** one workflow, one step, no child case. Each turn is a phase over `ctx.events("message")`. About 105 lines become about 45, with constant work per message and linear storage. An order change no longer re-derives answered turns.
- **S6:** the DBOS loop plus one line. Intent rows fall from 20,705 to about 1,000, with a constant-size snapshot per page.
- **S7:** not addressed by phases alone. See suggestion 2.

**Engine.**
- A `phase` column on `intents`, and a `seals` table.
- `sealed_reads` and `sealed_intents` views. `live_intents` becomes a union with the sealed declarations.
- One more arm in the effective-value `CASE`, for sealed reads.
- The commit mechanism, which is one of two options:
  - the theory angle's internal `$seal` effect through the existing gate, which shares one mechanism with "finish as an internal effect" in the simplification plan;
  - a Sealer loop like the planned Finisher.
- A resume hint so accepting a seal does not need an extra run.

**Costs and risks.**
- **A sixth concept.** The model gains the sentence "except reads consumed by a sealed phase".
- **One recheck round per seal** for phases whose reads include live premises. Phases that read only history can seal at recording.
- **A seal outlives the path that reached it.** If a later run takes a branch that would not have entered the phase, the phase's declarations stay owned until cancellation.
- **Authors may seal too much and rebuild Temporal.** That is mitigated by the boundary being one visible line rather than a mode.
- **Rollouts split cases in two.** Cases still waiting get the new rules, and cases already sealed do not. That is arguably correct, but it is new.

**Open choices within the idea.**
- **Grain.** A block inside a step, which three angles chose, or a separate kind of step: the synthesis angle's `@wf.procedure`, with `ctx.watch` for live reads. Block-level keeps the reactive path untouched outside the boundary and makes the boundary visible in the code. Procedure-level is closer to what Temporal and DBOS users expect.
- **Trigger.** An explicit marker, as above, is what everyone chose. The theory angle analyzed the alternatives and rejected sealing on a downstream consumer and sealing by time. It also rejected sealing automatically when a revocable effect is admitted, except as the own-writes freeze. Sealing when an irrevocable effect is admitted is right in principle but fragile in program order.
- **Relationship to own-writes option C.** The own-writes freeze is an automatic pin triggered by admission. Under phases, "decide, then act" can be written as a phase followed by an act outside it, which makes the freeze a special case. Decide whether option C is still built, or replaced.

### 2. Record action results, and make compensation declared and ordered

**Unanimous.** Ship first, independent of everything else.

- **Results.** Add an `outbox.result` column and expose it through `outcome:<effect_id>`, so `(await ctx.confirmed(handle)).result` returns what the action body returned. This fixes a real bug: the `@action` docstring promises the result is recorded (`src/mz_agents/sdk/declarations.py:318`), but the outbox (`src/mz_agents/runtime/sql/tables.sql:66-76`) has no result column. S3 gets its tracking number and S7 its booking references without the replay-through-a-tool workaround.
- **Declared undo.** `@action(..., undo=cancel_flight, undo_args=lambda args, result: ...)`. When an admitted state-changing effect is orphaned, the engine runs its undo itself rather than handing it to a revisit handler. Most revisit handlers disappear, including S2's.
- **Ordered unwind.** A per-case ledger of committed effects, in the order they were admitted (the data-model angle), or newest-first ordering taken from outbox timestamps (the theory angle). `ctx.unwind()` or `ctx.saga(...)` compensates in reverse. S7 becomes the textbook saga, at about 60 lines with no workaround.
- **State versus event effects** (theory angle). An action declares whether it can be undone. Orphaned state effects are undone automatically. Orphaned event effects, such as an email already sent, go to an `irrevocable_orphans` operator view, because reversing them is a bug, not a feature.
- **Fixes the S2 flip-back bug.** A chargeback that clears after the reversal currently reports `refunded`. With an `EffectUndoneError`, or the ledger, the step can see that its refund was undone.

### 3. Scans: chains and folds walked and maintained by the engine

**From the engine angle, which ranks it first.** It is the only proposal that removes the per-page engine round trip.

```python
pages = wf.scan(list_page, next="next_cursor", fold=Sum(over="invoices", value="total_cents", by="currency"))

@wf.step
async def build(ctx: Ctx, req: StatementRequest) -> Statement:
    totals = await ctx.scan(pages, req.customer_id)   # one key, absent until the chain ends
```

The runtime's Caller walks the cursor chain. An `open_pages` view feeds it the next page to fetch, and `scan_pages` is append-only. The fold is a data-driven view, with `jsonb_typeof` guards so no cast can error the view. The step reads one key.

**S6** goes from 202 runs to 3, about 12 intent rows and about 3 KB shipped, with no folding in the endpoint and roughly half the wall time.

**Limit:** about 0.6 MB of Materialize arrangement per in-flight scan, so 600 MB at 1,000 concurrent scans. A fallback folds in Python in the runtime.

**Relationship to suggestion 1.** Complementary, not competing. Phases make any loop linear in user code. Scans make declared chains constant in runs. Build phases first, because they are general, and add scans when page-walking workloads matter.

**The S5 variant.** History becomes declared events (`ctx.emit`), so the transcript is the fold of the `events:` key.

### 4. Lifetimes: identities, deadlines and retention

**From the engine and synthesis angles.** These are bug fixes as much as features.

- **Effect identity expiry.** `@action(retain=timedelta(days=30))` or `dedupe_for=`. An `epoch:` key is hashed into effect IDs, and a claim lapses only when no live run on that key still declares it, so a declaring run's epoch cannot move. This fixes the blind review's open question: a legitimate repeat refund of the same amount next year no longer collapses into this year's.
- **Child retention.** The same for `ctx.child`, so S4's per-customer fraud review can expire instead of being reused forever.
- **Deadlines keyed by (case, step, name), carried from every earlier run.** Today they carry only from the previous run. This fixes the flapping-flag bug that restarts S2's approval clock. It needs a `deadlines` table, or a scan of all runs.
- **Garbage collection** via tombstones once a case is finished. The engine angle measured the leak today: at 10,000 cases a day, about 12.8 GB a year stays resident. With retention the steady state is under 1 GB.

### 5. Read grades: pinned and predicate reads

**From the programming-model, engine and data-model angles.** Cheap, but on its own it fixes only S2.

- `ctx.read(..., pin=True)` fixes the value at first read.
- `pin=<action>` keeps the read live until this step's effect of that action is admitted. That is the own-writes freeze, with the key set chosen by the author.
- `ctx.where(view, key, field, op, value)` is a predicate read: validated only on the comparison's result, so a balance that moves from 500 to 480 does not re-run a step that checked `> 100`. This is a closed family of comparators, not arbitrary code.

Mechanically, pins are rows in the `frozen` relation the own-writes plan needs anyway. All angles agree a pin is sugar for a one-read phase, and that it does not fix S5 or S6. It belongs after suggestion 1, as convenience.

### 6. Read sets and snapshots as deltas

**From the engine angle.** No user-facing change.
- Intents become one row per (case, step, key) with tombstones, and sha256 digests for large values.
- One `warm` view, the read set joined to the effective value, serves `rollback`, `due`'s reason and the snapshot delta. That also removes the effective-value `CASE` duplicated in `03_current.sql` and `04_agenda.sql`.
- The endpoint keeps a content-addressed cache, never authoritative.

**S6:** 20,705 rows become about 410, and 26 MB written becomes about 50 KB, with 0.3 MB shipped. Wall time is unchanged, because the 0.7 s per page is two subscription cycles, not bytes. Build it when profiles show snapshot or intent volume. It stacks with suggestion 1.

### 7. Entities: keyed durable folds

**From the synthesis angle,** after the Restate comparison. `Entity(name, key, state)` compiles to a case per key, with a generated loop that folds incoming events into checkpointed state. That state is exposed as `row:entity.<name>/<key>/<field>`, so steps read it live like any view, with no CDC. `ask` handlers are durable promises with `timeout=` and `Reject`, like Temporal's update validator. `expire=` and a release event give S4 its "open tickets of this customer" scope.

**S5** becomes Restate's shape line for line, with at-most-once replies kept. **S4's** fraud review becomes an entity with an expiry.

It depends on suggestion 1, because an entity's fold is a loop of phases. Treat it as a library over phases plus one `world` arm, not a new engine concept.

### 8. Missing primitives

All small and independent:
- `ctx.first(*pendings)`, a first-of-several wait that generalizes the race key;
- `ctx.child(..., timeout=)`;
- deadlines carried from every run (in suggestion 4);
- an `events` tail key, so a loop over events reads only the unsealed suffix rather than the whole list every run.

### 9. Product edges

**From the synthesis angle.**
- **An embedded runtime.** `mz_agents.serve` runs the runtime and endpoint in one process. It shrinks the footprint the blind review called the cost of the reactive strengths: Materialize, CDC per table, a runtime and an endpoint.
- **Eager tool calls.** Answer tool calls inside the invoke loop rather than through `open_calls`, cutting one subscription cycle per call. This is what takes S6 from 2 to 1 under phases.
- **An operator CLI** over the existing views: `ps`, `why`, `effects`, `entity`.
- **A new scenario, S8:** a rule change while 1,000 cases wait. mz-agents already wins it, and no current scenario measures it.

## 4. Rejected across the proposals

| Idea | Why |
|---|---|
| Journal every step (become Temporal) | Loses the one row nobody else wins, and brings determinism rules and versioning |
| Pinned by default | The two defaults fail differently: pinned-by-default fails silently, while live-by-default fails loudly as extra re-runs |
| Read-once only, as a tool or pin | Leaves S5 to S7 quadratic or hand-written |
| Re-running only the suffix after the first changed read | Coroutine state cannot be serialized. The sound form is to let Materialize resolve the chain, which is suggestion 3. |
| Keeping coroutines resident as a semantic | A second engine. As a pure optimization (resume a parked coroutine when its reads are verified unchanged) it is fine. |
| Sealing a whole step | The wrong grain. Shown on S2, where the chargeback read must stay live while the decision is sealed. |
| Sealing triggered by a downstream consumer, or by time | Wrong for a reactive engine. Time is only a tuning knob. |
| A Postgres-only deployment mode | A second engine. The embedded runtime addresses footprint instead. |
| Entities without phases or procedures | Needs journaled semantics anyway |
| `RETAIN HISTORY` | Rejected by the user |

## 5. What it would do to the comparison

The synthesis angle's projection, for its procedure-based design. The phase-based design reaches the same rows, except that S6 stays at 2 without scans or eager calls. Today's scores in parentheses are the blind review's, where it differed.

| Scenario | Temporal | Restate | DBOS | mz-agents today | Target | What moves it |
|---|---|---|---|---|---|---|
| S1 refund with approval | 2 | 2 | 1 | 2 | 1 | settled decision removes the own-writes reasoning, result returned |
| S2 chargeback | 4 | 4 (5) | 4 | 2 | 1 | one boundary, declared undo, carried deadlines |
| S3 data wait | 3 (2) | 3 | 3 (3) | 2 | 1 | action result gives the tracking number |
| S4 shared work, dedupe | 4 | 2 | 2 (3) | 2 | 1 | entity with expiry, child timeout, identity retention |
| S5 agent loop | 2 (3) | 1 | 2 | 3 | 1 | one step, a phase per turn, linear storage |
| S6 200 pages | 2 | 1 | 1 | 3 | 1 to 2 | phases make it linear, scans or eager calls make it 1 |
| S7 saga | 2 (1) | 2 (1) | 1 | 3 | 1 | results, declared undo, ordered unwind |
| S8 rule change, 1,000 waiting (proposed) | 4 | 4 | 3 | 1 | 1 | already won |

**Where it would still lose, by the synthesis angle's own account:**
- infrastructure footprint, since Materialize is required;
- request-path latency of seconds per effect;
- horizontal scale of the single admitter;
- maturity and language coverage;
- memory per live premise;
- more concepts to learn than DBOS.

## 6. Decisions to make

1. **Grain of the settled construct.** A block in a step (`ctx.phase` and friends), or a separate procedure step. Recommendation: block, with `@wf.step(sealed=True)` as the whole-step shorthand.
2. **How a seal commits.** An internal `$seal` effect through the gate, or a Sealer loop. Recommendation: the internal effect, together with "finish as an internal effect" from the simplification plan, so finishing, sealing and admitting share one protocol.
3. **What happens to own-writes option C.** Build it as planned, or replace it with "decide in a phase, act outside it" plus `pin=<action>`.
4. **Undo semantics.** Automatic undo of orphaned state effects, replacing most revisit handlers, or keep revisit as the only path with an undo helper.
5. **Whether scans and entities are core or library.** Both can be built on phases plus small engine additions.

## 7. Suggested order

1. **Record action results.** A bug fix, small, unanimous.
2. **Deadlines from every earlier run, `ctx.first`, `ctx.child(timeout=)`.** Small and independent.
3. **Settled blocks:** `ctx.phase`, `ctx.loop`, `ctx.each`, with the events tail key. Decide 1 to 3 above first. Re-run S2, S5 and S6 against it and measure.
4. **Declared undo and ordered unwind.** Re-run S7.
5. **Identity retention and garbage collection.** Re-run S4 with a repeat refund a year apart.
6. **Read grades** (`pin=`, `where`) as sugar.
7. **Scans and eager tool calls,** when page-walking workloads matter.
8. **Deltas** for read sets and snapshots, when profiles show volume.
9. **Entities, embedded runtime, CLI.** Then add S8 to the comparison and rerun all four frameworks.
