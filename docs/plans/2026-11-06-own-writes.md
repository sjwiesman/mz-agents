# A step never sees its own writes

Status: proposed, not implemented.

## The problem

A step keeps no memory between runs. Each run replays from the top against the current snapshot. Answered calls (model, tool, approval, effect outcome) return their recorded answer, and the first unanswered one suspends the step. A step that awaits its own effect therefore always runs again after that effect has happened, and from then on its reads show the world with the effect applied.

If a step's decision depends on a fact its own effect changes, the re-run takes a different branch and stops declaring the effect. The engine treats an admitted effect that the latest run no longer declares as unwanted and compensates it.

The refunds example hit this. Its guard was `remedy.amount_cents > ev.total_cents - payment.refunded_cents`. With an order total of $400 and a proposed refund of $300:

| Run | `refunded_cents` read | Guard | Result |
|---|---|---|---|
| 1 | 0 | 300 ≤ 400 − 0, passes | Declares the refund, suspends on `ctx.confirmed` |
| (between) | | | Refund admitted and executed. The overlay shows 30000 |
| 2 | 30000 | 300 > 400 − 300, fails | Escalates, no longer declares the refund |

The revisit handler then reversed the refund. The case ended as an escalation with the customer's refund undone.

The current fix (commit 54c5636) is a documented rule in `docs/protocol.md` §5.4, the `Ctx.act` docstring and the `Writes` docstring: a decision must rest on facts its own effects leave unchanged. The refunds guard now checks only the chargeback and the order total, and the payment provider refuses over-refunds. This works but is hard to reason about. Every natural "do X unless X is already done" guard violates it.

## The mechanisms

Four mechanisms combine.

**(a) The re-run after one's own effect is mandatory.** `ctx.confirmed` reads `outcome:<eid>`. While that key is absent the run suspends as `pending` (`src/mz_agents/sdk/ctx.py:283-284`). When the outbox reaches a final state, `current_base` gains the key (`runtime/sql/views/03_current.sql:112-115`), the recorded absent read no longer matches, `rollback` includes the run (`03_current.sql:193-202`) and `due` re-issues it with reason `read outcome:…` (`04_agenda.sql:53-62`). Replay-from-top code has no other way to receive the outcome.

**(b) The re-run sees the effect's consequences.** With `Writes`, immediately: admission copies the prediction into `admitted_writes` (`runtime/effects.py:80, 89-102`) and `overlay` replaces the world value in `current_base` (`03_current.sql:44-52, 92-97`). Without `Writes`, eventually: the source row catches up and `current` shows it. The overlay changes when the step sees the consequence, not whether.

**(c) The overlay alone does not make the declaring step due.** `own_admitted` (`03_current.sql:166`) exempts the declaring run's read of its own write key from `rollback` and `due` while `current` equals the prediction (`03_current.sql:198-201`, `04_agenda.sql:60-62`). `tests/engine/test_gate.py:83-100` pins this: the emitter re-runs only for the outcome, not for its own write. The hazard therefore needs another trigger: the awaited outcome (the common case), a timer, or an unrelated premise change. A fire-and-forget effect with a declared write and no other premise change does not reverse itself today. An undeclared world change (for example "ship unless a shipment row exists" without `Writes`) rolls the run back on its own and reverses itself even when fire-and-forget. `own_admitted` closes one entry point to the hazard and leaves the others open.

**(d) Absence means withdrawal, and withdrawal past the gate means compensation.** A run's effects are the full statement of what the (case, step) wants (`docs/protocol.md:341`). Admitted or later effects the latest run does not declare are `orphans` (`06_operations.sql:5-9`). Once the latest run is done they open a `revisit:<wf>:<step>` case (`02_cases.sql:27-43`) whose handler compensates (`sdk/declarations.py:577-593`). `stale_runs` keeps the old run alive so they can be found (`06_operations.sql:69-74`).

**(e) The re-run's snapshot ignores the mask from (c).** Warm start collects only the previous run's read keys (`runtime/invoker.py:131-137`), and `_fetch` takes every value from `current` and `visible` (`invoker.py:79-99`). Recorded read values are used to detect drift, never replayed. So the engine decides that a change to the step's own write is no reason to re-decide, then hands that change to the step when it re-runs for some other reason.

Together, the engine computes `effects(world)` and then requires `effects(world + consequences(effects(world))) = effects(world)`. The §5.4 rule asks authors to write decisions that are fixed points under their own consequences. Each run is still deterministic. It reads the wrong snapshot.

## Inputs are recorded observations

Every input a step has is a recorded observation: read intents (`tables.sql:28-39`), call results, effect outcomes, timers and upstream outputs. Tool answers already work this way. The answer lands in `results` (`runtime/caller.py:94-102`), `current_base` serves it as `result:<fp>` (`03_current.sql:98-99`), and the engine fetches again only when the author set `fresh_for`: `open_calls` reopens a call once `expires_at` has passed and a live run still reads it (`06_operations.sql:28-34`). A recorded tool answer is the step's memory of an observation, not a cache of the world, since nothing but the author's clock invalidates it. `fresh_for` means "keep observing this and re-decide if it changes", which is what a view read says implicitly.

The design question is therefore when a newer observation may replace a recorded one. Today the policy is per key prefix:

| Key | Replaced when |
|---|---|
| `row:`, `events:`, `output:`, `input:` | the source changes |
| `result:` of a tool with `fresh_for` | the answer expires and the refetch differs |
| `result:` of a tool without `fresh_for`, or a model | never |
| `outcome:`, timers, `result:case:` | once, when it appears |

The line that matters is self-caused versus other-caused change. Re-deciding on a change one's own action caused asks the wrong question ("would I refund given the balance after my refund?"). Re-deciding on a change someone else caused (a chargeback, a reviewer flipping `decisions.ship`) is what the framework is for. The engine cannot observe causality: a balance drop after our refund looks the same as one after a chargeback. Heuristics do not help. "Freeze while `current` equals the prediction" is timing-dependent, and "reads before `ctx.act` are premises, reads after are reactions" breaks on `decide` in `tests/sim/test_lifecycle.py:136-145`, which reads `decisions.ship` before shipping and must compensate when it flips. A declaration is needed, and `writes=` already is one.

A side effect of (b): a re-run re-derives the prediction from the overlaid value (`ctx.py:717-721`), so run 2 records `refunded_cents = 60000` for a $300 refund. It is harmless today because the first conjunct of `rollback` masks it.

## Options considered

### A. Memoize effects

- **Memoize `ctx.act` so the effect is not executed twice.** Already true. The effect id is content-derived (protocol §7.3), re-declaring is a no-op (`ctx.py:727`), the gate admits an id once and the target sees one idempotency key. The bug is not a second execution. The re-run never reaches `ctx.act`, and a call that is not made cannot be memoized.
- **Carry an admitted effect forward into every later run of the step**, keyed by (workflow, case, step, effect_id), invalidated only by cancellation or an explicit `ctx.withdraw(handle)`. This stops the automatic reversal, but the step's output still says `escalate` while money went out, and the reply emails the wrong thing. `test_revisit_compensates_an_effect_the_step_no_longer_wants` (`tests/sim/test_lifecycle.py:136-145`) would pass only if the no-ship branch withdrew explicitly. The author's burden moves from "guards must be fixed points" to "every branch that does not want X must say so". Rejected.
- **Memoize the reads the decision was made on.** This is option C.

### B. Freeze the step once it has acted

Once any effect a run declares is admitted, premise changes no longer roll the step back. It re-runs only to consume awaited keys, replaying against its recorded read values plus the new key. Mental model: a step re-decides freely until it acts, and once it has acted it finishes on the facts it acted on. This removes the hazard completely, including undeclared changes. It is cheap: `_fetch` reads known keys from the previous run's intents, and `rollback` skips runs with an admitted effect. It gives up reacting after acting, which is the framework's differentiator. A step that refunds and should then react to a chargeback cannot. Rejected unless we decide to become Temporal.

### C. A step never sees its own writes (recommended)

Use `Writes` in both directions. Others see the prediction, as today. The declaring step keeps reading the value it decided on. When a (case, step) becomes bound to an admitted effect, for every `Writes` key of the effect, record the value that step's run read. For the life of the case, that (case, step) reads the recorded value, and validation compares its reads against the recorded value too. The overlay for every other reader is unchanged.

The engine invariant: for every key, the value a re-run sees and the value validation compares the recorded read against are one value, the **effective value** of that key for that (case, step). The effective value is the frozen value if the step has one, else the nearest ancestor's tentative write, else `current`. One definition feeds `_fetch`, `rollback`, `due` and `depends`. Today `_fetch` and `rollback` disagree, which is the inconsistency in (e). A frozen key is never exempt from comparison. Exempting it would bless a run that read a different value: a re-run that read the live value during the moment between admission's recheck and the freeze record would stand, having withdrawn the effect on a value its next re-run can never see again. Comparing against the effective value rolls that run back and the re-run reads the frozen value.

`writes=` also names tools: `Writes(tool=get_balance)` says the action changes what that tool reports. Without it, a step that reads a balance through a tool with `fresh_for` and then refunds still reverses itself once the answer expires and the refetch shows the lower balance. Balances and inventory are often reached through an API rather than a CDC view, so this case is common. A tool write has no prediction, since bystanders refetch on expiry anyway. For the declaring step, the recorded answers of that tool are frozen like a view field, and the call stops reopening on that step's behalf. Only an answered call is frozen. A pending run that declared the effect and awaits the tool has read `result:<fp>` as absent, and freezing that absence would hide the answer forever. The frozen value lives in `own_reads`, not `results`, because maintenance deletes superseded results (`maintenance.sql:10`).

The freeze attaches per declarer, not per admission. An effect is global, so a second case can declare an already-admitted effect, or a slower invocation can record the same effect after admission ran. Each such (case, step) decided on what its own run read, and each needs its own freeze at the moment it becomes bound to the admitted effect. Admission freezes the declarers it finds, and recording a run that declares an effect already past the gate freezes that run's reads.

Mental model, as an SDK user reads it: your step re-decides whenever something it read changes, unless the change is one your own action declared it would make. For a field or tool named in an action's `writes=`, the step that acted keeps reading what it decided on, and everyone else sees the new value.

- Removes the hazard for every declared field and tool, whatever triggers the re-run. Fields and tools an action changes but does not declare behave as today, and the fix is a one-line declaration on the action rather than reasoning in every step.
- Refund trace: run 2 reads `refunded_cents = 0`, the guard passes, the same effect id is re-declared, `confirmed` returns, the output is `refund`. It stays stable when the source catches up to 30000 or another case refunds later. Today's `own_admitted` would re-run it on such a change and reverse.
- Keeps: `test_revisit_compensates_an_effect_the_step_no_longer_wants` (`decisions.ship` is not a written field, so the flip rolls back and compensates as now); conflict, supersede, cancel, budgets, hold and confirm checks; the `test_gate.py:83-100` assertions (the emitter is due only for the outcome, a bystander re-decides on the new balance). The re-derived prediction becomes stable (0 + 30000), fixing the double count.
- Costs the author: a step cannot read the post-state of its own action from the world, since it sees the pre-state. It derives the post-state from its args. Two effects on the same field in one step predict from the same base. Bystanders see the later prediction and `unobserved` flags any drift. Both need documenting.
- Engine cost: a small table joined by key into `rollback`, `due` and `depends`, the same shape as today's `own_admitted` join.

A runtime-only variant substitutes the previous run's recorded read in `_fetch` for keys in `own_admitted` while `current` equals the prediction. It needs no SQL, but its guarantee holds only while nobody else touches the field and reverts the moment the world moves past the prediction. Harder to state than C and timing-dependent.

### D. Absence is not withdrawal

Orphans no longer trigger revisit. The step gets `ctx.committed()` to see its history and decides what to compensate. This fixes the reversal but not the wrong output (run 2 still returns `escalate`), every branch then needs "if I already refunded, or the guard passes", and cancellation-driven compensation (`02_cases.sql:24-26`) needs a new path. Rejected.

### E. Split decide and act into separate steps

Does not help. `decide` re-runs on the overlaid value, its output changes, `apply` re-runs with a new input and stops declaring. The hazard moves one hop.

### F. Keep the rule, add tooling

The SDK raises `UsageError` when a step reads key K before an `act` whose `Writes` names K (both pass through `_reads`, `ctx.py:410-418, 719`). A `self_reversals` view (orphans whose latest run's reason is `read outcome:<that effect>`) holds them for an operator instead of compensating. Cheap, but it enforces the hard rule rather than replacing it. Under C the lint is unnecessary and the view stays useful for undeclared fields and tools.

### G. Commit after acting, with `reconsider`

Once a (case, step) has an admitted effect, nothing replaces its recorded observations except awaited keys and reads marked `reconsider=True`. One rule for views, tools and timers, and no declarations. Engine cost is about the same as C. It freezes other-caused change along with self-caused change and sells reactivity back per read. That is B with an escape hatch, and B's objection applies to the default:

| Case | Today | C | G |
|---|---|---|---|
| Refund guard "at most what remains refundable" | reverses itself | stable | stable |
| Same guard through a `fresh_for` balance tool | reverses itself | stable | stable |
| `decisions.ship` flips after shipping | recall | recall | silent without `reconsider` |
| Package found after reship (tracking tool flips) | recall | recall | silent without `reconsider` |
| Chargeback after refund | revisit handler decides | same | silent without `reconsider` |

Rejected.

### Tool gap alternatives

Before extending `writes=` to tools, two cheaper ways to close the tool gap were considered. Documenting "do not base an act on a `fresh_for` tool your act changes" keeps the hard rule on a narrower surface. Stopping all `fresh_for` refreshes once the step has acted loses legitimate reactivity: a step that reships after tracking shows the parcel lost should recall the reship if tracking later shows it delivered.

## Plan for C

### The effective value

Every place that answers "what does this (case, step) see of key K" uses one precedence, and every selection within it uses one total order, so two views never pick different rows for one key.

1. `frozen`: the step's own frozen value, if a row exists. Row presence decides, not `val IS NOT NULL`, because a frozen absence (SQL NULL) must override a present current value. The earliest record wins, ties on `at` broken by `effect_id`.
2. The nearest ancestor's tentative write, ordered by `(depth, effect_id)`. `depth` alone leaves a tie between two steps of one ancestor that predict different values for one key, and `prior` and `visible` could then pick different writers.
3. `current`.

`_fetch`, `rollback`, `due` and `depends` all read this precedence. `rollback` cannot join `visible` because its ancestor-write arm lives inside the recursion, so it carries the same order in `prior`.

### Table

`runtime/sql/tables.sql`:

```sql
CREATE TABLE IF NOT EXISTS own_reads (
    workflow  text,
    case_id   text,
    step      text,
    effect_id text,
    key       text,
    val       jsonb,        -- the value the step read, SQL NULL for absent
    at        mz_timestamp
);

CREATE INDEX IF NOT EXISTS own_reads_step ON own_reads (workflow, case_id, step);
```

A separate table keeps the overlay's 1-day delete (`maintenance.sql:36`) untouched.

### Views (`03_current.sql`)

Replace `own_admitted` with:

```sql
CREATE VIEW frozen AS
SELECT DISTINCT ON (workflow, case_id, step, key) workflow, case_id, step, key, val
FROM own_reads JOIN cases USING (workflow, case_id)
ORDER BY workflow, case_id, step, key, at, effect_id;

CREATE INDEX frozen_step ON frozen (workflow, case_id, step);
```

`rollback` compares against the effective value. `uncommitted` carries the effect id so `prior` can order by it:

```sql
CREATE VIEW rollback AS
WITH MUTUALLY RECURSIVE
    uncommitted (run_id text, workflow text, case_id text, key text, val jsonb, effect text) AS (
        SELECT i.run_id, i.workflow, i.case_id, i.key, i.val, i.ref
        FROM live_intents i
        WHERE i.kind = 'write'
          AND NOT EXISTS (SELECT FROM rolled_back r WHERE r.run_id = i.run_id)
          AND NOT EXISTS (SELECT FROM admitted_writes a WHERE a.effect_id = i.ref)
    ),
    prior (run_id text, key text, val jsonb) AS (
        SELECT DISTINCT ON (rd.run_id, rd.key) rd.run_id, rd.key, t.val
        FROM live_intents rd
        JOIN ancestors a ON a.workflow = rd.workflow AND a.case_id = rd.case_id
        JOIN uncommitted t ON t.key = rd.key AND t.workflow = a.anc_workflow AND t.case_id = a.anc_case
        WHERE rd.kind = 'read'
        OPTIONS (DISTINCT ON INPUT GROUP SIZE = 16)
        ORDER BY rd.run_id, rd.key, a.depth, t.effect
    ),
    rolled_back (run_id text) AS (
        SELECT DISTINCT rd.run_id
        FROM live_intents rd
        LEFT JOIN frozen f ON f.workflow = rd.workflow AND f.case_id = rd.case_id AND f.step = rd.step AND f.key = rd.key
        LEFT JOIN prior p ON p.run_id = rd.run_id AND p.key = rd.key
        LEFT JOIN current cur ON cur.key = rd.key
        WHERE rd.kind = 'read'
          AND (CASE WHEN f.key IS NOT NULL THEN f.val
                    WHEN p.run_id IS NOT NULL THEN p.val
                    ELSE cur.val END) IS DISTINCT FROM rd.val
    )
SELECT run_id FROM rolled_back;
```

`visible` exposes the writer and uses the same order:

```sql
CREATE VIEW visible AS
SELECT DISTINCT ON (a.workflow, a.case_id, t.key) a.workflow, a.case_id, t.key, t.val, t.effect
FROM ancestors a
JOIN tentative t ON t.workflow = a.anc_workflow AND t.case_id = a.anc_case
ORDER BY a.workflow, a.case_id, t.key, a.depth, t.effect;
```

`depends` follows the provenance of the winning value. A read depends on the effect behind the tentative write it consumed, which is `visible`'s writer, and on nothing when the step's frozen value shadows every ancestor write. Today it joins every ancestor's write of the key, so a read also waits on writers that a nearer ancestor shadows:

```sql
CREATE VIEW depends AS
SELECT DISTINCT rd.run_id, v.effect AS on_effect
FROM valid_intents rd
JOIN visible v ON v.workflow = rd.workflow AND v.case_id = rd.case_id AND v.key = rd.key
WHERE rd.kind = 'read'
  AND NOT EXISTS (SELECT FROM frozen f
                  WHERE f.workflow = rd.workflow AND f.case_id = rd.case_id AND f.step = rd.step AND f.key = rd.key);
```

The `due` rollback arm (`04_agenda.sql:53-62`) uses the same `CASE` over `frozen`, `visible`, `current`, with the `own_admitted` join and its conjunct removed.

`overlay` orders ties on `admitted_at` by `effect_id`, for the same reason.

`open_calls` (`06_operations.sql:28-34`) reopens an expired call only while some live run reads it and is not frozen on that key:

```sql
AND EXISTS (SELECT FROM live_intents i
            WHERE i.kind = 'read' AND i.key = 'result:' || c.fingerprint
              AND NOT EXISTS (SELECT FROM frozen f
                              WHERE f.workflow = i.workflow AND f.case_id = i.case_id
                                AND f.step = i.step AND f.key = i.key))
```

### Freshness is part of a call's identity

Two steps of one case that ask the same tool the same question share one answer, because `call_fingerprint` drops `fresh_for_ms` (`identity.py:16-24`). An answered call emits no call row (`ctx.py:228-234`), so the second reader's `fresh_for` is never recorded anywhere, `results.expires_at` stays as the first reader set it, and `open_calls` never reopens on the second reader's behalf. A step that asks with `fresh_for=1s` after another step asked without it observes once and never again. That breaks the claim that bystanders of a frozen step keep observing live, and it is wrong on its own.

Fix: `fresh_for_ms` is part of the fingerprint. A one-shot observation and a polled one are different reads, with different keys and their own `expires_at`. Two steps that want the same policy still share an answer. Tools are safe to repeat, so the extra call when policies differ costs nothing in correctness. `docs/protocol.md` §7.1, the conformance vectors and `tests/protocol/fixtures.py` change with it.

### Freeze attachment

A (case, step) becomes bound to an admitted effect by one of two events, and each attaches its freeze.

**At admission.** After the recheck passes, `Effects._record_writes` (`effects.py:89-102`) records the predicted writes and the freezes for every declarer it can see. The source is the newest run of each (workflow, case, step) that declares the effect, found through `intents` by `ref`, whatever its status. That run is the one the recheck validated, or a run rolled back since the recheck whose decision is still the one being executed. For each such run: its reads of the effect's write keys, and, for each tool the action names, its present `result:` reads whose call is to that tool.

```python
async def _record_writes(self, conn, effect_id, action_decl):
    cur = await conn.execute(
        "SELECT DISTINCT i.key, i.val::text, w.val::text FROM intents i LEFT JOIN world w USING (key) "
        "WHERE i.kind = 'write' AND i.ref = %s", [effect_id])
    writes = await cur.fetchall()
    write_keys = [k for k, _, _ in writes]
    tools = [w.tool for w in action_decl.writes if w.tool is not None]
    cur = await conn.execute(
        "SELECT DISTINCT ON (r.workflow, r.case_id, r.step, rd.key) "
        "       r.workflow, r.case_id, r.step, rd.key, rd.val::text "
        "FROM intents e JOIN runs r USING (run_id) "
        "JOIN intents rd ON rd.run_id = r.run_id AND rd.kind = 'read' "
        "WHERE e.kind = 'effect' AND e.ref = %s "
        "  AND (rd.key = ANY(%s::text[]) "
        "       OR (rd.val IS NOT NULL AND EXISTS (SELECT FROM calls c "
        "           WHERE 'result:' || c.fingerprint = rd.key AND c.request ->> 'tool' = ANY(%s::text[])))) "
        "ORDER BY r.workflow, r.case_id, r.step, rd.key, r.version DESC",
        [effect_id, write_keys, tools])
    freezes = await cur.fetchall()
    async with conn.transaction():
        for key, val, snapshot in writes:
            await conn.execute("INSERT INTO admitted_writes ...")
        for workflow, case_id, step, key, val in freezes:
            await conn.execute(
                "INSERT INTO own_reads (workflow, case_id, step, effect_id, key, val, at) "
                "VALUES (%s, %s, %s, %s, %s, %s::jsonb, now())", [workflow, case_id, step, effect_id, key, val])
```

Reading `intents` rather than `valid_intents` also fixes a gap in the current code: a run rolled back between the recheck and `_record_writes` has no valid write intents, so the effect runs with no overlay. Past the recheck the decision is being executed whether or not its run still stands, and its prediction belongs in the overlay.

**At recording.** `Invoker` already reads `calls` in its read transaction to find answered calls. It also reads `effect_state` for the effects the response declares. For each effect past the gate (`admitted`, `attempting`, `executed`, `confirmed`, `unknown`), for each of its write keys and present answered-tool reads that this step has no `frozen` row for (the snapshot fetch returned the frozen rows, so the invoker knows), `_record` inserts `own_reads` from the snapshot in the run's write transaction. After that transaction commits, the invoker reads `effect_state` once more for the declared effects that were not past the gate at `read_at`. Any that is now past it gets the same insert in a further write.

Why both paths, and why the second read: admission reads the declaring runs at some time T1, and a late run is recorded at T2. If T2 < T1 admission sees it. If T2 > T1, the invoker's post-commit read happens at T3 > T2 > T1 and sees the admission. Either way every declarer is frozen exactly once per key, and `frozen` takes the earliest record if both paths insert.

The value frozen is what that run read, which is the value it decided on. A late declarer that read the overlay value and still declared the effect decided on the overlay value, and that is what it keeps.

**Only completed observations.** Row keys freeze as read, absent included, since a missing row is a value a decision can rest on. `result:` keys freeze only when present. A step that declares `Writes(tool=balance)` and then awaits the balance in the same run has not observed it, and its later re-run with the answer attaches the freeze through the recording path.

### `_fetch`

`Invoker._fetch` (`invoker.py:79-99`) gains a `step` parameter and a third query, `SELECT key, val::text FROM frozen WHERE workflow = %s AND case_id = %s AND step = %s AND key = ANY(%s::text[])`, applied last so it overrides `current` and `visible`. A frozen row with SQL NULL marks the key absent even if `current` has it. The invoker keeps the set of frozen keys for the recording path.

### SDK

`Writes` gains a tool form, `Writes(tool=get_balance)`, with no `view`, `key_arg`, `field` or `value`. `WriteDecl` in the manifest gains `tool`. `verify_invoke` expects a predicted write for each field form only.

### Maintenance

`DELETE FROM own_reads WHERE (workflow, case_id) NOT IN (SELECT workflow, case_id FROM cases)`.

### Protocol (`docs/protocol.md`)

- §5.1: the snapshot is the effective value of every key for this (case, step): `current`, the nearest ancestor's tentative write over it, the step's own frozen reads over that. State the invariant: for every key, a re-run sees the value validation compares its recorded read against.
- §7.1: `fresh_for_ms` is part of the fingerprint. A recorded tool answer is the step's observation, and `fresh_for` asks to keep observing, which makes the call a live read like a view read.
- §7.4: the freeze, when it attaches, and that only answered tool reads freeze.
- §5.4: replace the self-effects paragraph with:

  > A step never sees its own effects through the world. For each field or tool an action declares in `writes`, a step that declared an admitted effect keeps reading the value it decided on, for the life of the case. Other readers see the prediction, or the tool's next answer, as usual. A decision may therefore rest on something its own effect changes, provided the action declares the write. A field or tool the action changes but does not declare reaches the step like any other input, and a decision resting on it reverses itself once the effect lands.

### SDK docs

- `Ctx.act` (`ctx.py:695-701`) and `Writes` (`declarations.py:183-191`) drop the warnings about depending on the written field, state the freeze, and say that the post-state of your own action comes from your args, not the world.
- `Ctx.tool` says that `fresh_for` makes the call a live read and part of its identity, and that an action changing what the tool reports should declare `Writes(tool=...)`.
- The revisit handler docs say that the handler, not the engine, decides what a no-longer-wanted effect means. "A chargeback after a refund reverses the refund" holds only if the handler does so.

### Refunds example (`examples/refunds/app.py`)

- `Payment` reads `refunded_cents` again. Drop the comment explaining its absence.
- `guard` checks `remedy.amount_cents > ev.total_cents - pay.refunded_cents` with the rationale "exceeds what remains refundable", and loses the paragraph explaining the rule.
- The refund action's `writes=` declaration is now what the guard depends on. Say so in one line.
- The provider-refusal escalation stays, since a refusal is still possible.

### Tests

- Sim: order $400, remedy $300. Settle, assert exactly one refund applied and no `revisit` case. Advance past the observe window and assert the same.
- Sim: the same refund guarded on a `fresh_for` balance tool, with the refund declaring `Writes(tool=balance)`. Advance past expiry and assert one refund, no `revisit` case, and that the call is not refetched for the frozen step.
- Sim: two cases declare one refund. The second records after admission. Assert both have `own_reads` rows and neither withdraws the refund when the overlay lands.
- Sim: a step declares `Writes(tool=balance)` and awaits the balance in the same run. Assert the answer reaches the step, and that the value frozen is the answer, not absence.
- Engine: a run recorded with a read that differs from the step's frozen value is in `rollback` and `due` names that key. Its re-run's snapshot holds the frozen value. A frozen SQL NULL overrides a present `current` value in all three.
- Engine: a child with a frozen key and a parent with a tentative write of that key has no `depends` row for it. A read served by the nearest of two ancestor writers depends on that writer only.
- Engine: two tentative writes of one key at one depth. Assert `prior`, `visible` and `_fetch` agree on the winner, by `effect_id`.
- Engine: step A reads a tool without `fresh_for`, step B of the same case with `fresh_for`. Assert two fingerprints, and that B's reopens on expiry.
- `tests/engine/test_gate.py:83-100` stays as is.
- `tests/sdk/blender_app.py` can read `refunded_cents` in its guard again. Regenerate the conformance fixtures, including the fingerprint vectors.
