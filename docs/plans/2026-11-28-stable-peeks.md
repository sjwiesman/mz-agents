# A peek holds until a premise of its scope changes

## 1. Summary

`Rows.peek` (item 2.8, DD39) reads a row without making it a premise. A change to the row does not run the case again. But a peek is fetched again in every run, at that run's `read_at`, and a case also runs again when something it waited on arrives: a model answer, a tool answer, an approval, a timer. Such a run is a continuation of the same decision, not a new one, and today it sees peeked rows as they are now.

That breaks the one promise a peek makes. A peeked value changes what the body computes before the wait, so the requests of the calls it already made change, their recorded answers no longer match, and the model is asked again from the first changed request. A row the author marked "do not follow" re-decides the work the case already paid for.

The change: a run after a waiting run gets the values that run peeked, in each step or iteration whose own premises did not change. A run whose premises changed in a peek's scope peeks it afresh. Premises are untouched: every premise is still read at the run's one `read_at` and validated as today.

## 2. Why it is needed

### 2.1 What happens today

A case runs its body from the top every time it runs. A turn of an agent with three model hops is at least four runs:

1. Run 1, at `read_at = t1`, builds the request of hop 1 and awaits it. The answer is absent, the run ends pending.
2. The answer is recorded. The invoker answers it inline (`runtime/invoker.py:190`) or the Caller does, and the case runs again "at a fresh `read_at`" (`runtime/invoker.py:10`).
3. Run 2, at `t2`, rebuilds the request of hop 1. If it is the same request, the recorded answer is returned, and the body goes on to hop 2.

Step 3 relies on the body rebuilding the same requests. For premises that is guaranteed in the only case that matters: if a premise changed between `t1` and `t2`, run 1 is invalid anyway and the case is re-deciding, which is what a premise is for. For a peek it is not. `Round.peek` (`sdk/_round.py:81`) returns the value in the snapshot, and the warm snapshot fetches the previous run's peeked keys at the new `read_at` (`runtime/invoker.py:254`). Item 2.8 says so: "A peeked value that changed between two attempts can change the request of a model call, which is then a new call."

### 2.2 Four failures that follow

**Wasted calls.** A support turn shows the model the customer's memory, peeked as the guide recommends for a row the case itself writes (5.8):

```python
mem = ctx.rows(notes.view, fields=("text",)).peek(customer_id)
result = await run_agent(ctx, claude, msgs, instructions=f"{SYSTEM}\nKnown: {mem}", tools=[...])
```

| Run | Peeked memory | What happens |
|---|---|---|
| 1 at t1 | `prefers email` | Builds request R1 for hop 1, asks it. The model calls `lookup_order`. |
| | | Another case of the same customer remembers `prefers sms`. |
| 2 at t2 | `prefers sms` | Rebuilds hop 1 as R1', which has no recorded answer. Hop 1 is asked again. |
| 3 at t3 | `prefers sms` | Hop 1 is answered again, perhaps differently. The turn goes on from there. |

Every hop before the change is paid for twice, and the turn's latency is the sum of both passes. With 5.4 raising `eager_calls` to 32, a long turn has more hops to lose.

**A turn that never finishes.** The guide's second recommended use of peek is "a noisy field of context such as `last_seen` or `updated_at`". A noisy field is one that changes often, by definition. If it changes faster than a model answers, every continuation sees a new value, rebuilds hop 1 with it, and asks hop 1 again. The turn never reaches hop 2. Nothing in the engine stops it: no premise changed, so nothing re-decides, and every answer that arrives triggers the next re-ask. A budget (3.4) bounds the spend but not the stall.

**An approval asked twice.** A body peeks a setting, asks a model for a refund amount, and awaits a reviewer's approval of that amount. The reviewer takes a day. The approval arrives, the case continues, the setting has changed, the model is asked again and proposes another amount. The approval's fingerprint covers its material, so the decision the reviewer made does not apply to the new amount, and the reviewer is asked again. Their answer was voided by a row the author explicitly marked as not a reason to re-decide.

**The model's own statement is not what the engine does.** `formal/MODEL.md` section 11 says: "The effects of a case follow its decision on current data for what its latest run read, and on that run's data for what it peeked, for as long as no premise changes." Today a peeked value changes on runs that no premise change caused. The model's hazard sentence describes the behaviour this design implements.

### 2.3 Why authors cannot work around it

- `get` makes the row a premise: the case then re-decides on every change, which is what the author peeked to avoid.
- Copying the peeked value into loop state works only at iteration boundaries and costs a sealed iteration per value. It does not help a body without a loop, or the hops inside one iteration.
- `Read(result=)` buckets a field the model reads through a tool. It does nothing for a value in the instructions or in the body's own logic, and does not apply to a field that is noisy at every resolution.
- Leaving peeked values out of requests defeats the purpose: the model is what the value was for.

The fix has to be in the primitive, which is where `CLAUDE.md` puts it: "If a higher-level abstraction is awkward to build, fix the primitive underneath."

## 3. Why not resume at the original instant

The broader alternative is to run a continuation at the `read_at` of the run it continues, for every read. It is rejected:

- The awaited key did not exist at `t1`: the answer was written after it. A continuation must read that key later, so it is never one snapshot at one instant.
- For premises it changes nothing useful. If no premise changed, `t1` and `t2` give the same values. If one did, run 1 is invalid, and a continuation at `t1` finishes a decision that is then rolled back, which costs one more pass than reading at `t2`.
- Reading `AS OF t1` needs Materialize to keep history back to `t1` on every index the engine reads. Waits are unbounded (an approval may take days), so compaction would be held back by the oldest waiting case.
- Open question 8 of the review-response plan already declines pinning the turn's snapshot for premises, and its reasons stand.

Peeks are the only reads where resuming at `t1` helps. They are also the only reads that need no history to resume: the value seen is already recorded with the run (K1). So the change carries recorded values forward instead of going back in time.

## 4. Design

### 4.1 The rule

Let `p` be the latest recorded run of a case, pending. A premise of `p` has **moved** when its value at the next run's `read_at` differs from the value `p` recorded, and it is none of:

- a key `p` was suspended on (`suspended_on`: an answer, an approval, a timer, an event, a row it awaited),
- the `sealed:` or `checkpoint:` key of a scope `p` itself ended, which changes when the Sealer seals that scope (B1),
- a premise made in a scope that has been sealed since, which is no longer live.

A peek `p` made of a key in scope `S` **holds** when no moved premise was made in `S` or in a scope inside it. The next run's peek of that key in `S` gets the value `p` recorded there. A key the next run peeks where `p` did not is read at its own `read_at`, as today, so the first peek of a key in a new step or iteration is always fresh. When `p` was done, or there is no `p`, every peek is read at the run's `read_at`.

So a peek in the body holds only while no premise moved at all: the next run continues `p`. A peek in an iteration holds while the iteration's own premises did not move. The case for the second clause is the conversation: a message that arrives for the next turn while this turn waits on a model changes the body's read of the events (`events_since:`, a premise made in the body). Under a whole-run rule that would refresh the open turn's peeks and ask its model again, which is the failure this design removes, now caused by the user typing ahead. A scenario test first found it as a timing-dependent failure.

Holding is transitive: if the run after `p` holds `p`'s value and also waits, the run after it holds the same value. A peeked value is replaced only when a premise of its scope moves.

In words for the guide: **a peek holds until a premise of its scope changes.** Answers arriving do not refresh it.

A key read both in an iteration and in the body is recorded once, in the body (`Round._note` records a read in the innermost scope that contains all its reads), so its change does not count against the iteration's peeks. The iteration then runs again with the key's new value beside the held peek: the requests it builds from that key change, and those it builds from the peek do not.

### 4.2 Where it is decided

In the runtime, in the invocation, before the first round. The invoker already loads the previous run's intents with their values and fetches the current values of its keys for the warm snapshot. With both in hand, and the case's sealed scopes from `seal_state`, finding the moved premises is a comparison of two maps against `p.suspended_on` and the scopes `p` ended (its `scope` intents). `protocol/held.py` holds the rule (`moved`, `holds`), and both runtimes and the in-memory engine call it. No view changes and no new table.

The snapshot holds one value per key, but a carried value belongs to a scope, so it cannot go in the snapshot. The invoker sends the peeks of `p` that hold in a new field of the invoke request, `held: [{key, scope, value, absent}]`. `Round.look` returns the held value for a peek of `key` made in exactly `scope`, and the snapshot's value otherwise. The body stays a function of its request (H3).

A key that `r` both reads and peeks is a premise. If the body peeked a held value and later reads the same key as a premise, and the snapshot's value differs, the SDK runs the body again without holding that key (`Unhold`), so one run never decides on two values of one premise.

The inline path (`Invoker.invoke`) runs `run` again after each answer. It applies the same rule: the keys it answered never move, and another premise that changed meanwhile moves, exactly as for a run started from `due`.

### 4.3 What is recorded

A carried peek is recorded as a peek, in `intents`, with the value carried, so `peeked`, `Client.peeked` and `mz-agents why` compare what the run used with what is current, as they do now. The intent's `ref` holds the `run_id` of the run that first read the value. `peeked` gains the columns `scope` and `since_run`, and `Client.peeked` returns both. `why` is unchanged.

### 4.4 Scopes

A peek belongs to the scope it was made in (DD39), and the carry is keyed by `(scope, key)`. A sealed scope's output is fixed with what it peeked, and a run that reads the seal reads no peek of that scope.

Each iteration peeks fresh. A run that ends iteration `i` and starts `i + 1` in one continuation, because the next message was already queued, does not carry iteration `i`'s peeks into `i + 1`. A conversation therefore sees memory that other cases wrote from its next message on, whether that message arrived later or was waiting.

A peek in the body, outside the loop, is no way to hold a value across iterations. A message that arrives later changes the case's `events:` key, a premise, so that run peeks everything afresh. Only a message already queued would see the body's peek carried. To hold one value for the life of the case, peek it in a step called in the body with `key=`, before the loop: `tone = await ctx.step(pinned_tone, key="tone")`. A sealed step's output is fixed whatever its reads now say, so every later run and every iteration gets the value the sealed execution peeked. A step called inside an iteration is an instance of that iteration's scope, so it pins per turn, not per case. Alternatively, store it in the loop's state: the first iteration peeks it and sets it in `it.state`, and later iterations read it from the state, which a seal fixes. Do not pass a peeked value as `init=`: a changed `init` fails the loop's identity check with `StepInputChangedError`.

A peek is reported once per scope it was made in, with that scope, where it used to be merged into the common scope of all of a run's peeks of the key: the values of one key in two scopes may now differ. The protocol allows several peeks of one key in different scopes, and still refuses a key that is both read and peeked.

### 4.5 With other items

- **2.7, timed waits.** A timer key is a key the run waits on, so a run woken by its timer continues the waiting run and carries its peeks. That matches DD38: the accepted wait was the case's decision, and the timer firing is that decision going on. O8 compares the snapshot outside the waited keys, peeks included. Carrying makes the peeked part equal, so O8 holds in more runs, never fewer.
- **5.4, unrecorded attempts.** The attempts of one invocation that are not recorded are continuations of each other by construction. The first attempt's peeks are carried through every attempt, and the recorded attempt records them. This replaces the sentence of 5.4 "A skipped attempt's peeks are not stored, and the recorded attempt peeks at its own `read_at`."
- **5.8, memory.** A case that peeks the memory it writes keeps one value of it for a whole turn. Its own entry, confirmed mid-turn, does not change the turn's requests.
- **ddir.** The ddir runtime's invoker applies the same rule over its store. `engine.ddp` is unchanged: no rule reads a peek.
- **In memory.** `run_step` and `check_stable` apply the same rule, so a test sees the engine's behaviour. Within one `run_step` nothing changes between runs, so the rule shows only across the passes of `check_stable`.

### 4.6 What a body sees, all cases

| Why the case runs again | Premises | Peeks |
|---|---|---|
| Something it awaited arrived (answer, approval, timer, event, awaited row) | at the new `read_at` | the previous run's values |
| A scope it ended was sealed | at the new `read_at` | the previous run's values |
| A premise it did not wait on changed | at the new `read_at` | at the new `read_at` |
| A rollout assigned another version (`version:` is a premise) | at the new `read_at` | at the new `read_at` |
| Its previous run was done | at the new `read_at` | at the new `read_at` |
| First run | at `read_at` | at `read_at` |

## 5. What this gives up

- **A run's reads are no longer at one instant.** K1 says an invocation reads every key at its `read_at`. A carried peek is from an earlier instant. A peek and a premise derived from the same source row can disagree within one run. This is the lag DD39 already accepts, between a run and the present, seen inside the run. The guide says: if two values must agree, read both as premises.
- **Lag across long waits.** A body that peeks a setting and then sleeps 30 days wakes with the 30-day-old value. That is what "a peek holds until a premise changes" means, and it is the lag section 11 already describes. An author who wants the current value after a wait reads it with `get` after the wait.

Neither touches safety: no rule reads a peek, so every validity, acceptance, ownership and gate rule is as before.

## 6. Model

New decision DD41 (DD40 is reserved by 5.3): **a peek holds while its run continues.**

- `formal/MODEL.md` section 2, Reads: a peek is recorded with its scope, and the next run peeks, in a scope whose premises did not move, the value the pending latest run saw there.
- K1 gains the exception: an invocation reads every key at `read_at` except a peek it holds, whose value is the continued run's. The refinement map's K1 entry names `protocol/held.py`.
- DD41 states the rule, why resuming every read at the earlier instant was rejected, and what it gives up.
- Section 11, "A peeked value lags", adds that a held value is as old as the wait.
- TLC: `Model.tla` defines `WaitedOn`, `Continues` (ChangedIn without the waited reads), `MovedInS` (the read inside S moved), `PeekHolds` and `HeldPk`, and `Begin` peeks `HeldPk`. Rule flags `PH` (a peek holds) and `PS` (a peek in S holds by S's own reads). New configs `PeekAwait` (P peeks in the body and awaits `f`, q flips while it waits) and `PeekStepAwait` (P peeks inside S and awaits `f` after it, x, y and q flip). Each checks all 58 properties and the new action property `PeekHoldsOnContinue`. `Mut_PH` turns the rule off and `Mut_PS` holds a peek in S by the body's rule, and each must violate it. `Peek`, `PeekStep` and `Peek_Lag` are unchanged: in them P never waits, so no peek is held.
- Lean: `ReadRow` gains a scope path, and `holdsOf` and `peekOf` model the rule. `holdsOf_outside`: a key whose premises were all made outside scope `sc`, or that the run only peeked, does not decide whether the peeks of `sc` hold. `continue_holds_peeks`: when they hold, such a key may change and the next run still peeks in `sc` the value the run saw.

## 7. Tests

- `tests/scenarios/test_held_peeks.py`, both engines (ddir skips without a `ddir_server`):
  - A turn peeks a note and makes two model calls. The note changes while hop 1 is answered. The turn finishes in two calls with the old note, and `peeked` reports the change.
  - A change to the case's own row afterwards peeks afresh and asks again.
  - Two queued messages: turn 0 holds its peek while its call is answered, and turn 1 peeks the note as it is now.
  - A message for turn 1 arrives, and the note changes, while turn 0's call is answered: turn 0 is asked once.
  - The approval case of 2.2: the note changes while the reviewer decides. The approved offer is the decided one, the model is not asked again, and no second approval is asked.
- `tests/protocol/test_held.py`: `moved` and `holds`: answers and seals of ended scopes do not move, a premise change moves its scope, an iteration's peeks hold while only the body's premises moved, a premise in a sealed scope does not move, only a pending run holds anything.
- `tests/protocol/test_models.py`: a key peeked once per scope, refused when both read and peeked, and the validation of `Held`.
- `tests/sdk/test_ctx.py`: a held value is returned only for a peek in its own scope and needs no snapshot value, and a key read as a premise after a held peek of it is read now (`Unhold`).
- Each new scenario test fails with the rule switched off (checked by hand for the first three: hop 1 and turn 0 are asked again).

Not written: a run woken by a timer, and the noisy-field turn whose row changes before every answer. Both follow from `moved` treating every waited key alike, which `tests/protocol/test_held.py` covers.

## 8. Files

`protocol/held.py` (new: `moved`, `holds`), `protocol/models.py` (`Held`, `InvokeRequest.held`, peeks per scope), `protocol/verify.py`, `protocol/rounds.py`, `sdk/_round.py`, `sdk/errors.py` (`Unhold`), `sdk/invoke.py`, `sdk/ctx.py` (the `Rows.peek` docstring), `runtime/invoker.py`, `ddir/runtime.py`, `ddir/store.py` (`Run.suspended_on`), `testing_local.py`, `views/06_operations.sql` (`peeked.scope`, `peeked.since_run`), `client.py` (`Peeked`), `docs/protocol.schema.json`, `docs/guide/concepts/runs-and-reads.md`, `docs/guide/reference/ctx.md`, `docs/guide/programming/agents.md`, `formal/MODEL.md`, `formal/spec/Model.tla`, `formal/spec/mk.sh` and its configs, `formal/lean/Model.lean`, and items 2.8 and 5.4 of `docs/plans/2026-11-27-review-response.md`.

## 9. Open questions

1. **Waits on people and time.** 4.1 carries across every wait. The narrower choice carries only across observation answers and refreshes after an approval or a timer. It bounds the lag by the length of a model call, and gives back the approval failure of 2.2. Not recommended.
2. **Visibility of a long carry.** Whether `why` should warn when a carried value is older than some age, or leave the lag to `Client.peeked`.
