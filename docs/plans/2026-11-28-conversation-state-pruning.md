# Linear conversation state: pruning with insert-only tables

Status: proposed. Nothing is implemented, prototyped or measured. The design was checked by reading the SQL views, the invoker, the Sealer and `sdk/_loops.py`. [Unverified](#unverified) lists what still needs a test.

This replaces `2026-11-28-variables.md`, which four reviews rejected.

## Summary

A long conversation stores its transcript once per turn, in several tables, so storage grows with the square of the conversation length. This plan makes it linear without a new user primitive and without ever updating a row.

1. **Write large values into rows that hold nothing else.** A scope's output moves from the seal row and the scope intent into a side table, `scope_outputs`, written with the run.
2. **Describe each deletion as a view.** Three views list exactly the rows that nothing can read any more. Maintenance deletes what each view lists.
3. **Summarise in the body.** Compacting a transcript is a recorded call inside one turn. It needs no engine change, and it is what bounds the size of each turn.

Agent memory and the `compact` helper are built on loop state and are specified separately. [Follow-ups](#follow-ups) names them.

## Problem

The chat pattern runs one sealed iteration per message:

```python
turns = ctx.each("turns", ctx.events("message"), init=Chat())
async for turn in turns:
    result = await run_agent(ctx, claude, [*turn.state.messages, user(turn.item["text"])], tools=[...])
    ctx.commit(send_mail, reply(ctx, turn.index, result.output))
    turn.state = turn.state.with_messages(result.messages)
```

`turn.state` holds the transcript. After N turns it is stored about N times in each of these places:

| Where | What is stored | Kept until |
|---|---|---|
| `seals.output` | The loop state of every sealed iteration | The case is archived, then in `archive_seals` |
| `intents`, kind `scope` | The same output again, on the run that sealed the iteration | The same, in `archive_intents` |
| `intents`, kind `read`, key `checkpoint:` | The checkpoint as each kept run read it, by value | The run is stale. A run a seal names is never stale |
| `requests` | The whole message list, once per model call | The case ends, plus `retention` |

A fifth copy depends on the author. A body that returns the transcript as its outcome stores it in `runs.output` of every run a seal names. See [Limits](#limits).

The estimate for a live case with N turns, T tokens added per turn and k model calls per turn is about (k+3)·T·N²/2 tokens kept. For N=200, T=1000 and k=4 that is about 140 million. These figures come from the formula, not from a measurement.

## Goals

- Storage kept for a conversation grows linearly with its length.
- No row is ever updated. New values are inserted, and old rows are deleted.
- Pruning never runs a case again, never re-decides a sealed iteration and never asks a model again.
- Each deletion is a view whose rows are the rows to delete.
- No change to the SDK surface, the protocol keys or what a body sees.

## Non-goals

- **Keeping old prompts.** Once pruned, the engine cannot say what a model was shown in an old turn. An audit trail belongs in a table of the author's own.
- **Fewer bytes written.** Each turn still writes its whole state. Only what is kept becomes linear. Summarising is what bounds the size of a turn.
- **Loops over a plain list.** Their items can shrink, and the loop then reads an older iteration's state. They are not pruned.
- **Variables, a log primitive, or content-addressed storage.** See [Alternatives considered](#alternatives-considered).

## The rules this relies on

All four are how the engine works today.

- **Only live reads count.** A case runs again when a read of its latest run no longer matches `current`. Reads made in a sealed scope are not live (`live_intents`, `rollback`).
- **The checkpoint read belongs to the next iteration.** A run reads `checkpoint:<loop>` as a read of the iteration after the newest sealed one (`Each._resume_from_checkpoint`, `Loop._start`). Once that iteration seals, the read is not live.
- **A request is a memo key.** A model is asked only when no answer is recorded for the request's fingerprint. A sealed scope answers from its seal and makes no call.
- **One write transaction per run.** The invoker already inserts into `runs`, `intents`, `seals` and `requests` in one transaction, so one more table in it needs nothing new.

## Design

### 1. A side table for scope outputs

```sql
CREATE TABLE scope_outputs (
    run_id text,
    scope  text,
    output jsonb,
    digest text           -- hash of the canonical JSON of `output` (protocol §3.4)
);
```

- **Written by the invoker**, one row for each scope that ended in the run, in the run's write transaction.
- **The `scope` intent** holds `{"input": ..., "digest": ...}` and no output.
- **The seal row** holds no output for a step, an iteration or a choice. It already names `run_id` and `scope`, which is the key into `scope_outputs`. A case seal (scope `''`) is unchanged.
- **The Sealer** compares digests where it compares outputs today, when it seals a newer run that ended a scope "with the same output and input".

This also removes one copy. Today the same output is stored in the scope intent and again in the seal.

### 2. A marker on loops whose items only grow

`Each._close` adds `"grows": true` to the seal input when its items are `ctx.events`. Events are append-only, so such a loop never reads the state of an older iteration unless an undo voids a newer one. A `ctx.loop` needs no marker.

### 3. Views read the output through a join

Four places read a scope's output, and each joins `scope_outputs` on `(run_id, scope)`:

| Reader | Today | After |
|---|---|---|
| `loop_seals` | `seal_state.output` | Drops the column. It keeps `idx`, `input`, `at` |
| `checkpoint:` key in `current` | `loop_seals.output` | Picks the newest iteration per loop, then joins for its output |
| `sealed:` key in `current` | `seal_state.output` | Joins for the output |
| `sealable`, `sealing` | The scope intent's `output` | The scope intent's `digest` |

A sealed scope with no output row reads as `{"status": "pruned", ...}`. The SDK fails a run that reaches one with an engine error. So a wrong pruning rule fails a run. It never gives a body an empty state.

### 4. Each deletion is a view

All the reasoning about what may go is in a view. The statement decides nothing:

```sql
DELETE FROM scope_outputs o USING prunable_scope_outputs p
WHERE o.run_id = p.run_id AND o.scope = p.scope;

DELETE FROM intents i USING prunable_checkpoint_reads p
WHERE i.run_id = p.run_id AND i.kind = 'read' AND i.key = p.key;

DELETE FROM requests r USING prunable_requests p
WHERE r.fingerprint = p.fingerprint;
```

The existing statement that deletes results with no request then removes the answers. The existing stale-run statements gain one line, which deletes the `scope_outputs` rows of stale runs.

#### `prunable_scope_outputs`

An iteration's output is listed when all of these hold:

- **It is a sealed iteration of a loop that only grows:** a `ctx.loop`, or a `ctx.each` whose seal input has `grows`.
- **A newer iteration of the same loop is sealed.**
- **That newer iteration is permanent**, for a `ctx.each`. See below.
- **That newer seal is older than the grace period.**

```sql
CREATE VIEW prunable_scope_outputs AS
SELECT s.run_id, s.scope
FROM loop_seals s
WHERE (s.scope LIKE 'loop:%' OR (s.input ->> 'grows')::bool)
  AND EXISTS (
      SELECT FROM loop_seals n
      WHERE n.workflow = s.workflow AND n.case_id = s.case_id AND n.loop = s.loop
        AND n.idx > s.idx
        AND mz_now() >= n.at::timestamptz + /*@PRUNE_GRACE@*/
        AND (s.scope LIKE 'loop:%'
             OR EXISTS (SELECT FROM permanent_iterations p
                        WHERE p.workflow = n.workflow AND p.case_id = n.case_id AND p.scope = n.scope)));
```

**Why "permanent".** When an automatic undo voids an iteration of a `ctx.each`, the loop stops using its checkpoint. It reads seals from the last item down and resumes from the newest iteration that is sealed and not voided (`Each._start`). If the newest iteration is voided, that is the one before it. So the engine must keep the output of the newest iteration that can never be voided, and of every iteration after it.

`permanent_iterations` lists a sealed iteration when the run that sealed it declared, in that scope or under it, no effect that an undo case could still compensate: every such effect's action has no `undo=`, or the effect is in `committed`. In the chat pattern each turn commits a reply, so each turn is permanent as soon as the reply is sent.

**Why a `ctx.loop` needs no such rule.** An undo that voids any iteration of a `ctx.loop` voids its whole generation, and the next generation starts from `init` (`Loop._start`). Only the newest output of a generation is ever read.

#### `prunable_checkpoint_reads`

A read is listed when its key is a `checkpoint:` key and its run is not an owning run of its case.

```sql
CREATE VIEW prunable_checkpoint_reads AS
SELECT i.run_id, i.key
FROM intents i
JOIN runs r ON r.run_id = i.run_id
WHERE i.kind = 'read' AND i.key LIKE 'checkpoint:%'
  AND NOT EXISTS (SELECT FROM owning_runs o WHERE o.run_id = i.run_id);
```

The run that sealed turn i+1 is kept for as long as its seal stands, and it holds its read of checkpoint i by value. Three things read `checkpoint:` intents today:

- `reached` follows them from owning runs only.
- `live_intents` and `sealable` look at the latest run only, which is an owning run.
- `stale_runs` uses them to keep a run newer than the base run. Such a run is an owning run, and so is every newer run it is compared with.

`sealed:` reads are not touched. `reached` follows their keys from the runs that sealed a scope.

#### `prunable_requests`

A request is listed when all of these hold:

- **It is an observation** (`kind = 'observe'`). Approval requests stay: they record what a reviewer was shown.
- **It was made in a scope that is sealed**, or under one, in the case the request names.
- **That seal is older than the grace period.**
- **No live read waits on its answer**, in any case: no read of `result:<fingerprint>` in `live_intents`, and no race that names it.

### 5. The grace period

A run in flight read its snapshot before it is recorded. Pruning must not delete what such a run still relies on.

- `prunable_scope_outputs` and `prunable_requests` list a row only once the seal that supersedes it is older than `RuntimeConfig.prune_grace`.
- The invoker refuses to record a run whose `read_at` is older than `prune_grace`, and runs the case again.

So any run that could have read the old value has been recorded before the row is deleted. A proposed default is five minutes. The read transaction of a run is bounded by `max_hold`, five seconds by default.

## Why nothing runs again

**Deleting an output row.** The `sealed:` key of that old iteration changes from `done` to `pruned`. Every read of it was made in that iteration's own scope, which is sealed, so no read of it is live. The `checkpoint:` key names the newest sealed iteration, which is never listed.

**Deleting a checkpoint read.** The row belongs to a run that is not an owning run. No view compares its value or follows its key.

**Deleting a request.** Its scope is sealed, so later runs answer from the seal and do not make the call. No live read waits on the answer.

**A check that must stay empty.** `pruned_live_reads` lists any live read of a `sealed:` or `checkpoint:` key whose value is `pruned`. The test suite asserts it is empty after every maintenance pass, and the runtime logs an error for any row.

### Trace

Turn 40 of a chat, with a summary made in this turn.

1. Run R1 reads `checkpoint:each:turns`, which names iteration 38, as a read of iteration 39. The transcript is over budget.
2. R1 calls the summariser. The request is recorded, and R1 is pending.
3. The answer arrives. R2 replays: the same checkpoint, the same summariser request, the recorded answer. The state is now the summary and the last six messages.
4. R2 asks the model with the short history, in several calls, and commits the reply. R3 ends iteration 39 with the short state.
5. The Sealer seals iteration 39, naming R3. `scope_outputs` holds R3's row for it.
6. The reply is sent and committed. Iteration 39 is permanent.
7. After the grace period, the views list the output of iteration 38, R3's read of checkpoint 38, and the requests made in iteration 39. Maintenance deletes them.
8. Turn 41 reads the checkpoint, which names iteration 39. Nothing it reads has changed.

## Summarising in the body

Pruning bounds how many copies are kept. Summarising bounds how large each one is. It is written in the body with what exists today:

```python
s = turn.state
if tokens(s.messages) > BUDGET:
    old, recent = s.messages[:-6], s.messages[-6:]
    text = await ctx.observe(summarizer, {"prior": s.summary, "turns": old})
    s = s.model_copy(update={"summary": text, "messages": recent})
```

It causes no run and no repeated call for three reasons:

- **The decision is a function of sealed state.** Every run of the turn decides the same way. A condition that read the clock or a changing row could decide differently on a replay and send another request.
- **The summary is a recorded answer.** A replay sends the same request and reads the answer back.
- **Earlier turns are sealed.** Their requests were built from the long history and are never built again. The summary only changes requests that have not been asked.

## What it saves

For a live case after N turns, with T tokens added per turn and k model calls per turn:

| Store | Kept today | Kept after |
|---|---|---|
| Scope outputs (seal and scope intent today) | T·N² | N·T, the newest state |
| Checkpoint reads | T·N²/2 | N·T, on owning runs |
| Requests | k·T·N²/2 | k·N·T, the open turn |
| Total | about (k+3)·T·N²/2 | about (k+2)·N·T |

With summarising at a cap of C tokens, the kept total is about (k+2)·C, plus one small row per turn. The archive tables shrink the same way, because pruned rows are gone before a case is archived.

`loop_seals` is indexed today and holds every iteration's output. Without that column the index should be smaller. That was not measured.

## Migration

- **Rows written before the change are not updated.** A seal with an inline output keeps it. The views read `coalesce(seals.output, scope_outputs.output)`, and the scope intent's digest is computed in the view when it is missing.
- **Old cases are not pruned.** Their inline outputs go when the case is archived.
- **No protocol change.** The invoke response is the same. The runtime computes the digest and writes the side table.

## Operations

- **See what a pass will delete:** `SELECT * FROM prunable_scope_outputs`, and the same for the other two views.
- **Turn it off:** `RuntimeConfig.prune_grace = None` skips the three statements. The views stay.
- **`mz-agents why`** shows `pruned` for an iteration whose output is gone.
- **`mz-agents export`** exports `scope_outputs`. A pruned output is not in a later export, as with superseded results today. The maintenance guide gains a section saying so.

## Testing

- **The check view is empty** after every maintenance pass in the existing engine tests.
- **A conversation test:** 50 turns with pruning on. Assert that no model call is repeated, that no run has a reason naming a pruned key, and that each of the four stores holds a number of rows that does not grow with the turn count.
- **Undo:** void the newest turn after older outputs were pruned, and assert the loop resumes from the newest permanent turn.
- **A run in flight:** hold a run past the grace period and assert the invoker refuses to record it.
- **Two runtimes:** seal one iteration from both, prune, and assert the surviving seal's output is present.
- **The property test** gains pruning as a step that may happen at any point, and asserts that no value in `current` that a live run read changes.
- **The formal model** adds the invariant: a pruned output is never read by a live read.

## Limits

- **A body that returns the transcript.** `runs.output` of every run a seal names holds the body's return value. A chat body should return something small, such as a count, as `patterns/agent-loop.md` does. The guide says so. A side table for run outputs, pruned the same way, is a possible follow-up.
- **A turn with an effect that can still be undone** is not permanent, so it does not let older outputs go. A later permanent turn does.
- **A later stay asks again.** An answer is shared by every stay of a row. Once a request is pruned, a later stay that sends the same request calls the model again.
- **Old prompts are gone.** See [Non-goals](#non-goals).
- **Each model call still sends the transcript** since the last summary. This plan does not change what is sent.

## Alternatives considered

- **Update the row to clear the value.** The first version of this plan. Rejected: the tables are insert-only, and that rule is not negotiable.
- **Insert a slim copy of the seal, then delete the full one**, as the outbox does with `retired`. It is insert-only, but for a while two rows claim to be one seal, and `seal_state` already has to choose between competing rows.
- **Record reads by digest.** It removes the copy in `checkpoint:` reads, but it needs two forms of one key, one to compare and one to fetch. Deleting the read rows nothing uses is simpler.
- **Content-addressed values.** Every stored value may hold a reference to a blob stored once by hash. It keeps history and makes writes linear too. It needs a new hash for every fingerprint, which asks every live case's model again once, and a garbage collector over JSON columns. Held in reserve for when old prompts must be kept.
- **Entries on the iteration.** `it.append(...)` and a log reference that the runtime expands when it calls a model. It adds to the SDK surface, and its retention is tied to what can still be undone.
- **Rows in the author's own tables.** It works today with no engine change and is the right place for memory shared between cases. It leaves the engine's own copies in place.
- **A variable store, `ctx.vars()`.** Rejected: its writes were to land when a run is accepted, and the engine records no acceptance for a run that returns.

## Follow-ups

Each is separate work, built on loop state and existing toolbox entries.

- **`compact(ctx, model, state, keep=)`** in `mz_agents.agent`: the code under [Summarising in the body](#summarising-in-the-body), which also records on the summary the permits of what it covered, so `withdraw` can hide it.
- **`Memory`**: notes as a field of loop state, with `remember` and `forget` as two function entries, and each note tagged with the permits seen in its turn.
- **Memory between cases**: documented as a `Commit` action that inserts rows and a view that reads them.
- **A side table for run outputs**, if bodies that return large values turn out to be common.

## Open questions

1. **The grace period's default.** Five minutes is a guess. It should exceed the longest time between a run's `read_at` and its record.
2. **Steps.** A step's output is read by every later run, so it is never listed. Should all scopes use `scope_outputs`, as proposed, or only iterations?
3. **Voided generations of a `ctx.loop`.** Their newest output is never read again. Listing it is safe and was left out to keep the first rule small.
4. **Requests made in the body**, outside any scope, are kept until the case ends. Is that acceptable for long-lived cases that call a model in the body?

## Unverified

- **`DELETE ... USING`** is written from memory of Materialize's syntax. The existing file uses `WHERE key IN (SELECT key FROM view)`, which does the same.
- **The cost of the three views** in Materialize, and of the temporal filter on the grace period.
- **`permanent_iterations`.** The rule was derived from the `voided` view. Whether `committed` lists a commit early enough, and whether an effect in a nested step is covered, needs a test.
- **That nothing else reads `checkpoint:` intents of runs that are not owning runs.** A search of the views and the runtime found `reached`, `stale_runs`, `live_intents`, `sealable` and `rollout.py` only.
- **Two runtimes.** When two seals of one scope name different runs, `seal_state` picks one. The design assumes the other run's output row may be deleted with its stale run and the picked one is kept.
- **Every storage figure in this document.**

## Rollout

1. `scope_outputs`, the digest, the view joins and the `pruned` status, with pruning off. Behaviour is unchanged, and one copy of each output is already gone.
2. `prunable_checkpoint_reads` and its delete. It depends on nothing else.
3. The `grows` marker, `permanent_iterations`, `prunable_scope_outputs`, the grace period in the invoker, and the check view.
4. `prunable_requests` and its delete.
5. The guide: maintenance, the agent-loop pattern, and loops.
