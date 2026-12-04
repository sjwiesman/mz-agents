# Runs and reads

This page defines cases, runs, snapshots and keys, says what the engine records for each run, and explains the run statuses you see when you inspect a case. Read it after [How it works](how-it-works.md).

## Cases

A **workflow** is one body: the function you decorate with `@wf.run`. A **case** is one instance of a workflow, named by the pair (workflow, case ID). For the support workflow, a case is one ticket.

A case comes from one of three places:

- **A row of a view.** `Workflow("order_exception", cases=tickets)` runs one case for each stay of a row in the `tickets` view, keyed by the view's key. The row's fields are the case input.
- **Your application.** `client.start(wf, "t-17", input)` starts a case directly. It lives until its body returns `ctx.end(value)` or `client.stop` stops it.
- **A parent case.** `await ctx.child(fraud_review, customer_id, ...)` declares a **child** case. See [Parents and children](parents-and-children.md).

### Stays

A case of a view is one **stay** of its row. It starts when the row enters the view, and ends when the row leaves, when `client.stop` stops it, or when its body returns `ctx.end(value)`.

- A row that leaves and comes back within the workflow's `grace=` resumes the same case, and nothing is undone.
- A row that comes back later starts a new case, with no memory of the last one: no approvals, sealed steps or timers. Its case ID is `key~1`, then `key~2`, and so on. The first stay's case ID is the row key itself.

In a body, `ctx.key` is the row key, `ctx.stay` is the stay number (0 for the first), and `ctx.case_id` is the case ID. `client.stays(wf, key)` lists the case IDs of a row's stays. Observable answers are shared by every stay of a row, so a new stay that sends the same prompt reuses the answer. Approvals belong to one stay.

A case that does not come from a parent is a **root**. The engine also starts some cases itself, such as the undo case that reverses an orphaned refund. See [Undo](undo.md).

The case is the unit the engine schedules. Two tickets run independently, and nothing in the engine is finer than a case.

## Runs

A **run** is one execution of the body for one case, from the first line. Runs of a case are numbered 1, 2, 3 and so on. A case usually has many runs: one per wait, plus one for each change to data it read.

```mermaid
flowchart LR
    R1["run 1<br/>pending on the model"] --> R2["run 2<br/>pending on the reviewer"]
    R2 --> R3["run 3<br/>pending on the refund"]
    R3 --> R4["run 4<br/>done"]
```

### The snapshot

At the start of a run the engine takes one instant, `read_at`, and gives the body a **snapshot**: the value of every key the body reads, all at that one instant. Every `ctx` read looks a key up in the snapshot. So within one run you never see half of an update. If the order's total and its refunded amount change together, a run sees both old values or both new ones.

`ctx.now` is `read_at`. It is the only clock your body should read. See [Time](time.md).

### Keys and reads

A **key** names one value the body can read. A **read** is the body looking up one key. Everything a body obtains from outside is a read of a key, including things that look like calls:

| The body waits for | With | Key changes when |
|---|---|---|
| a row field | `ctx.rows` | the source row changes. Each field is its own key, so a change to a field you did not read re-runs nothing |
| the case input | the body's parameter | never, while the case exists |
| an observable, including a model behind one | `ctx.observe` | never, unless `expire_after=` lets the answer expire and the new answer differs. Other arguments are a different key |
| a person | `ctx.approval` | when the reviewer answers |
| a timer | `ctx.sleep`, `timeout=` | once, at its deadline |
| its own effect | `await ctx.maintain`, `await ctx.commit` | when the effect reaches a final state, and once more if it is undone |
| a child case | `await ctx.child` | when the child ends with `ctx.end` or fails |
| a sealed step or choice | `ctx.step`, `ctx.first` | once, when it is sealed |
| events | `ctx.signal`, `ctx.events` | on each `send` |

Every read is a **premise** of the run, except a peek. `ctx.rows(view).peek(key)` reads a row at the run's instant, as `get` does, but a change to it does not run the case again and does not keep the run from being accepted. A peeked value takes effect on whatever change next runs the case. A refund body peeks the policy limit. Finance lowers it and nothing happens. A week later an address edit runs the case again and the refund flips to needing approval. The rule: peek what the decision may lag on, never what it must follow. Good uses are a row the case itself writes, which would otherwise run it again without end, a noisy field of context such as `last_seen` or `updated_at`, and a setting that should apply from a case's next natural run on. `Client.peeked` and `mz-workflows why` list the peeks that changed since the run, so the lag is visible.

A peek **holds until a premise of its scope changes**. A case runs again for two kinds of reason: something a premise read changed, or something the waiting run asked for arrived (an observation's answer, an approval, a timer). Arrivals change nothing the decision was based on, so each peek the next run makes again in the same step or iteration returns the value the waiting run saw. Without that, a row that changed while a model was answering would change the request the body builds for that model, and the recorded answer would no longer match: the model would be asked again, and a row that changes faster than a model answers would keep the turn from ever finishing.

A changed premise refreshes the peeks of the scope it was read in and of every scope inside it. A peek in the body is refreshed by any premise change. A peek in an iteration is refreshed only by a premise read in that iteration: a message that arrives for the next turn changes what the body reads of the events, so the turn that is waiting on a model keeps its peeks and is not asked again. The first peek of a key in a new step or iteration reads the row as it is now, so each turn of a conversation sees the row as it is when the turn starts.

| Why the case runs again | Premises | A peek in the scope |
|---|---|---|
| An answer, approval or timer it waited on arrived | read now | the waiting run's value |
| A premise read in the peek's scope, or a scope inside it, changed | read now | read now |
| A premise read only outside the peek's scope changed | read now | the waiting run's value |
| Its last run was done, or it never ran | read now | read now |

A key read both in an iteration and in the body is recorded once, in the body, so its change does not refresh the iteration's peeks: the iteration runs again with the key's new value beside the held peek. A peek made in a sealed step is fixed for the life of the case, since a sealed step is never run again. To peek a setting once and keep it, peek it in a step called in the body with `key=`. To keep it for a conversation, peek it in the first iteration and carry it in the loop's state.

A declaration reads no outcome. `ctx.maintain` and `ctx.commit` read only whether the engine released an earlier issue of the effect (an undo, an update, or an operator's `reissue`), so an effect reaching its final state runs the case again only when the body reads it: an `await`, `confirmed`, `settled`, `outcome`, or `ctx.outcome`.

A key that has no value yet reads as **absent**. Absence is a value like any other. An observable answer that has not arrived is an absent key, and so is a timer that has not fired.

### What awaiting does

When the body awaits something, the SDK looks its key up in the snapshot:

- **Present:** the await returns the value.
- **Absent:** the run stops there and ends `pending`. The run records which keys it waits on.
- **Not yet in the snapshot:** the engine fetches the key at the same `read_at` and runs the body again from the top. You do not see this. It is how a run gathers its snapshot.

`ctx.all(...)` looks up every item before it stops, so independent waits cost one run together:

```python
category, tracking = await ctx.all(
    ctx.observe(classify, classify_prompt(ticket)),
    ctx.observe(track, order.tracking_no),
)
```

### Observable answers are recorded once

An observation's key is a fingerprint of the observable, its version, its arguments and the case. The first run that asks records a request. The runtime calls the observable once and records the answer under that key. Every later run reads the answer back. A model is called through an observable, so **a prompt is a memo key**: put in it only what the answer should depend on. A prompt that includes the current time or a counter is a new key on every run, and calls the model every run. Bump the observable's `version` when the model behind it changes, so the recorded answers are asked again.

With `expire_after=timedelta(minutes=10)`, a recorded answer expires and the observable is called again while a run still reads it. A new answer equal to the old one re-runs nothing.

An approval's key hashes the **material** fields of what the reviewer sees, named by `material=`. A re-run that rewords the request keeps the answer already given. A re-run that changes the amount opens a new request.

### What the body must not do

A run must be a function of its snapshot, `ctx.now` and your code. Do not read the wall clock, do not do I/O outside `ctx`, and do not use randomness. A body that breaks this rule can decide differently on two runs with the same inputs, and the engine reads that as a change of mind: it may withdraw an effect the earlier run declared.

## Declarations

To **declare** is to state, during a run, something the case wants. Nothing happens at the point of declaration. The run records the declaration, and the engine decides what to do with it.

| Declaration | With | What the engine does with it |
|---|---|---|
| a **maintained effect** | `ctx.maintain(action, args)` | sends it through the [gate](effects.md), and undoes it when an accepted run stops declaring it |
| a **committed effect** | `ctx.commit(action, args)` | sends it through the gate once. Once sent, it stays |
| a **child** | `ctx.child(workflow, key, input)` | makes the child case exist. See [Parents and children](parents-and-children.md) |
| a **request** | `ctx.observe`, `ctx.approval` | asks the observable or person, once |

A declaration from an earlier run is not withdrawn just because a later run omits it. What an omission means is the subject of [Ownership](ownership.md).

## What a run records

For each run the engine stores:

- its **status**: `done`, `pending` or `failed`
- its **output**, for a done run, or its error, for a failed run, and whether the run returned `ctx.end`
- every key it **read**, with the value it saw
- every **declaration**: effects, children and requests
- every step, iteration or choice that **ended** in the run, with its output.

The recorded values are what make validation possible. The engine does not need your code to say what changed. It compares what each run saw with what is there now.

## Run statuses

| Status | Meaning | What happens next |
|---|---|---|
| `done` | The body returned. | The engine checks the run again and **accepts** it. If the body returned `ctx.end(value)`, the case ends. Otherwise its return value is the case's current outcome, and the case stays live. See [Acceptance and seals](acceptance-and-seals.md). |
| `pending` | The body awaited a key that is absent. | The case runs again when that key, or any other key the run read, changes. A pending run that waits only on timers not yet due is a *timed wait*: the engine accepts it as the case's decision until its deadline, so what it has not reached is withdrawn. Any other pending run holds what earlier runs declared. |
| `failed` | Your code raised an exception that it did not catch. | The case runs again when any key the run read changes. A ticket whose body raises because the order row is missing re-runs when the row appears. |

A second property sits beside the status:

| Property | Meaning |
|---|---|
| **valid** | Every value the run read still matches the current value. |
| **rolled back** | Some value it read has changed. The name comes from optimistic concurrency control. Nothing is reversed: the run is simply out of date, and the case runs again. |

A case is **due** when it exists, has not ended, and has no run yet or its latest run is rolled back. The engine runs each due case.

### What you observe

`mz-workflows why <workflow> <case>` prints where a case stands: its latest run and status, what it waits on, the steps and children under it, the effects waiting at the gate with the reason each one waits, and what it holds. `client.describe(wf, case_id)` returns the same information to your code. Its status is one of `absent`, `new`, `waiting`, `live` (the newest run returned without ending the case), `sealing` (it returned `ctx.end` and is about to be sealed), `done` (it ended with `ctx.end`), `ended` (its row left), `failed` or `stopped`. `client.outcome(wf, key)` reads a live case's current outcome, and `client.result(wf, key)` how it ended. See [Operations](../operations/index.md) and the [Reference](../reference/index.md).

A failed run is not the end of a case. While the case is live, the engine keeps watching what the failed run read. A failed run also freezes the case's effects: nothing new is admitted and nothing is undone until a later run succeeds. See [Ownership](ownership.md).

## Next

Read [Reacting to change](reacting-to-change.md) for what triggers a re-run and what a re-run repeats.
