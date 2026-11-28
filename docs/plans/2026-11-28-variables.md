# Variables: `ctx.vars()`

Status: rejected, and replaced by [2026-11-28-conversation-state-pruning.md](2026-11-28-conversation-state-pruning.md). Four reviews found that a body write has no acceptance to land on, since the engine records none for a run that returns, and that two runtimes sealing one case can lose an update. The text below is kept as the record of what was proposed.

## Summary

A case gets a durable, dict-like store of named values:

```python
v = ctx.vars()
v["quoted_cents"] = 4200
quoted = v.get("quoted_cents")
```

A write is a **declaration**. It lands when the run, step or iteration that made it is accepted, and it stays until it is overwritten or deleted. Maintenance deletes the values a newer one replaced.

Three follow-ups build on it:

1. **Loop state in a variable**, so a growing state such as a transcript is stored once, not once per iteration.
2. **Pruning of model requests made in a sealed scope**, which is the largest copy of a transcript and needs no variable.
3. **`Memory`**, a toolbox entry that gives a model notes it can write and read back within one case.

## Problem

A body runs from the top on every run, so a Python local is already durable when it comes from something recorded. Three things act as variables today:

| What | Kind of variable | Limit |
|---|---|---|
| A local assigned from `await ctx.step(..., key=)` | Written once | Never changes after its seal |
| `it.state` in `ctx.loop` and `ctx.each` | Changes once per sealed iteration | Only inside a loop |
| `ctx.standing().output` | One slot, written by returning | It is the case's public outcome, and reading it costs a run |

None of them is a named value that is rewritten many times outside a loop, kept out of the outcome, and visible to an operator. Examples: the amount first quoted, the highest total seen, how many distinct statuses an order passed through, an agent's notes.

Two costs of the current mechanisms also motivate this:

- **Transcripts are stored many times.** In the chat pattern (`ctx.each("turns", ctx.events("message"))` around `run_agent`), each sealed turn keeps the whole transcript as its state, each run that reads the checkpoint records it again, and each model request carries it. Storage grows with the square of the conversation length.
- **Agents have no memory.** The toolbox plan lists memory as a non-goal because there was nothing to build it on.

## Goals

- A dict surface an author can guess: get, set, delete, membership.
- A failed, pending or rolled-back run writes nothing.
- A read-then-write such as a counter has one place where it is correct, and fails loudly elsewhere.
- Old values are deleted by maintenance.
- An operator can see a case's variables.
- No new table, and the acceptance row stays the one durable write.

## Non-goals

- **Variables shared between cases.** `patterns/shared-capacity.md` rules them out, and this keeps to it. See [Memory across cases](#memory-across-cases).
- **Memory across stays.** A row that comes back after its grace starts with no variables, as it starts with no seals.
- **Writes from outside the case.** `Client.send` and `ctx.events` already cover that.
- **A history of values.** Only the current value is kept.
- **Requests by reference.** A model request inside a live turn still carries the whole transcript.

## Prior art

Described from memory. None of these was re-checked against current documentation.

| System | Shape | What this takes from it |
|---|---|---|
| Restate | `ctx.get`, `ctx.set`, `ctx.clear` per object or workflow key, with a single writer | The dict surface, and state readable from outside |
| Temporal | Instance fields survive by replay. Queries, search attributes and memo expose them | Visibility to operators matters as much as storage |
| DBOS | `set_event` and `get_event` | Values a case publishes for clients to read |
| Step Functions, Camunda, Conductor | Named variables with scopes | Scope is the hard part, not storage |
| LangGraph | State channels, landed at each checkpoint | A write lands at a checkpoint, not in the middle of a run |
| React | `useState` re-renders, `useRef` does not | The closest analogy: a body run again from the top, and a "set during render" loop |

## Design

### The surface

```python
v = ctx.vars()
v.get("quoted", None)    # a read, and a premise like any other
v["quoted"]              # KeyError when absent
"quoted" in v            # a read
v.peek("quoted")         # a read that is no premise, as Rows.peek
v["quoted"] = 4200       # declares a write. The value is JSON-able
del v["quoted"]          # declares a delete
```

- **Scope.** One case. Every step and iteration of the case sees the same variables.
- **Read your own writes.** Within a run, a read after a write returns the written value.
- **Persistence.** A write stays until it is overwritten or deleted. A later run that omits it changes nothing, as with a commit that was sent.
- **No iteration and no `len`.** Each name is its own key, so a run depends only on the names it reads. Iterating raises `TypeError`, as `Rows` does.
- **In a check.** Reads are allowed. A write raises `UsageError`.

### When a write lands

| Written in | Lands when | So |
|---|---|---|
| The body | The run is accepted, a timed wait included | A failed, pending or rolled-back run writes nothing |
| A step or an iteration | The scope is sealed | The write lands exactly once, because a sealed scope never runs again |

When two runs execute one step before its seal lands, the seal names one of them, and only that run's writes land.

### Reading and then writing

Reads made in a sealed scope stop counting. So a step or iteration may read a variable and write another value to it, and nothing runs again:

```python
@wf.step
async def note_status(ctx: Ctx, status: str) -> None:
    v = ctx.vars()
    v["changes"] = v.get("changes", 0) + 1


await ctx.step(note_status, order.status)   # one instance per distinct status
```

If two scopes read `changes` as 0 and both write 1, the second seal finds its read out of date, and that step runs again and writes 2.

In the body, a run that reads a name as a premise and writes another value rolls itself back once its write lands, and the case runs once more. That is the cost `ctx.standing()` already has. It is correct when the next run writes the same value:

```python
if "first_total" not in v:
    v["first_total"] = order.total_cents     # one extra run, then settled
```

`v["n"] += 1` in the body never settles. Each stored value carries a **chain depth**: a body write to a name the run read as a premise, with another value, stores the depth it read plus one, and any other write stores zero. The SDK fails the run with `UsageError` when the depth passes a small limit, and the message points to a step or to `peek`.

A body write after a `peek` causes no extra run. It suits a value that folds what the run saw and gives the same result when the body runs again:

```python
v["max_total"] = max(v.peek("max_total") or 0, order.total_cents)
```

**One trap to document.** Do not gate an effect on a variable the same body run writes. The extra run sees the new value and omits the commit, and a commit that was not sent yet is withdrawn. Put the transition in a step.

### Engine

- **Key.** `var:<wf>/<case>/<name>`, added to `docs/keys.abnf` and served from `current`. It is absent when no write has landed or the newest landed write is a delete.
- **Protocol.** The invoke response gains `writes`: a list of `{name, value, deleted, scope, seq}`. The runtime records each as an `intents` row of kind `write`. `seq` is the write's position in the run.
- **Value.** A view gives, for each case and name, the newest landed write. A body write has landed when its run is in `accepted`. A scope's write has landed when `seals` names that run for that scope. Writes are ordered by the time they landed, then by `seq`.
- **No new table.** The acceptance or seal row is the one durable write, so a value lands in the same write that accepts it.
- **Reads record a version.** A read of a variable records the run and `seq` of the write it saw, not the value. A variable changes only when a write lands, so validation is unchanged. This keeps a large value from being copied into every run that reads it.
- **Voided scopes.** A scope voided by an automatic undo keeps the writes it landed. The value it replaced may already be deleted.

### Maintenance

Maintenance gains three rules. None changes what a view says about a live case.

- **Superseded writes are deleted.** A landed write is deleted once a newer write to the same name has landed. An acceptance is never undone, so the older value cannot come back.
- **A run that holds a current value is not stale.** `stale_runs` gains one condition. At worst this keeps one run per variable.
- **A delete is dropped a pass later.** A landed delete first supersedes every older write. The next pass deletes it once nothing older remains.

Writes that never landed go with their stale run, under the existing rule. At archive, the write intents of a case move to `archive_intents` with its other intents, so `Client.vars` answers for `retention` after a case ends.

Old values are deleted, not archived. `mz-agents export` holds only the values present when it runs, as with superseded results.

### Client and CLI

- `Client.vars(wf, case_id)` returns the case's current variables.
- A relation `case_vars(workflow, case_id, name, value)` lists them for SQL.
- `mz-agents why` prints them.

## Follow-up: loop state in a variable

Today an iteration's seal holds `{"state", "stop"}`, and maintenance keeps every run a seal names. A state that grows, such as a transcript, is stored once per iteration for the life of the case.

With the state in a variable written in the iteration, the seal holds no state and maintenance keeps one copy.

| Loop | Fits | Why |
|---|---|---|
| `ctx.loop` | Yes | A run reads only the newest checkpoint |
| `ctx.each` over `ctx.events` | Yes | The same |
| `ctx.each` over a plain sequence | No | When the items shrink, the loop reads the state of an older iteration, which maintenance would have deleted. It keeps its state in the seal |

This removes no engine rule. Which iterations a case reaches, and how an iteration is voided, stay as they are. It does let an author write a loop by hand from keyed steps and a variable.

## Follow-up: pruning requests of sealed scopes

`run_agent` puts the whole message list in every model request, and a request is kept until its case ends and `retention` passes. This is the largest copy of a transcript, and variables do not touch it.

Once a turn is sealed, later runs answer from the seal and do not make its calls again. Maintenance can then delete the requests and results of calls made only inside sealed scopes.

After this and the loop change, storage is linear in the length of the conversation once turns seal. Inside a live turn each model call still carries the transcript, bounded by `max_turns`.

## Follow-up: `Memory`

A toolbox entry over `ctx.vars()`:

```python
result = await run_agent(ctx, clerk, it.item["text"], tools=[
    Read(orders, description="The customer's orders."),
    Memory("notes", description="What you have learned about this conversation."),
])
```

- **Tools.** The model gets `remember(key, value)`, `forget(key)` and `recall()`.
- **One variable.** The whole memory is one dict under one name, so the model can list what it holds and the "no iteration" rule stays.
- **Writes are declared when the loop ends**, as the effects of `Maintain` and `Commit` entries are. A later run replays the recorded tool calls and declares the same write.
- **Only in a step or an iteration.** A prompt is a memo key. An agent in the body that reads its memory and then writes it sends another request on the next run, asks the model again, and may decide differently because of its own note. In a sealed scope the read is fixed at the seal and the write lands with it, so the next turn sees it. `Memory` raises `UsageError` in the body.
- **Forgetting.** A note that is deleted or overwritten is gone after the next maintenance pass, apart from the copies in requests not pruned yet.

### Memory across cases

Memory about a customer, shared by every conversation with them, is a variable many cases write. This plan does not add one. Two routes:

- **A table of the author's own, today.** A `Commit` action writes notes to it and a view reads them back through `Read`. It needs nothing new. The author owns the table, and the write goes through the gate.
- **Key-scoped variables, later.** `ctx.vars(scope="key")` would be advisory only. The engine runs a case again when a variable it read changes, but nothing makes an effect and a variable one operation, so it must not be used to share capacity.

## Alternatives considered

- **A dict that writes at once.** Rejected: most runs are tentative, and a failed or rolled-back run would leave its writes behind.
- **Writes only in steps and iterations.** Smaller and safer, and the fallback if body writes cause trouble. Not chosen because a fold such as a high-water mark is a fair use of the body.
- **A write that an omission clears, as `ctx.maintain`.** Rejected: a body that sets a value once and then reads it would clear it on the next run and never settle.
- **A `vars` table the Sealer writes.** Rejected: it adds a second durable write beside the acceptance row, and the two would have to land together.
- **Stashing state in the case's output.** Works today through `ctx.standing().output`. It makes the state part of the public outcome and holds one value.
- **Timer deadlines and step seals as variables.** A deadline is fixed when its run is recorded, not when it is accepted. A seal is also an identity, an input check and the basis of ownership. Neither moves.

## Open questions

1. **Body writes.** Allow them with the chain-depth limit, as proposed, or only in steps and iterations for the first version?
2. **`v["k"]` on an absent name.** `KeyError` is what a dict does, but `Rows[key]` waits. Proposed: `KeyError`, because nothing outside the case can make the name appear.
3. **Typed access.** `ctx.vars()` returns JSON values. Should a model or dataclass be validated back, as loop state is validated into the type of `init`?
4. **The chain-depth limit.** Which number, and is it fixed or set on the workflow?
5. **Variable history for audit.** Deleted values are not archived. Is that acceptable for every deployment?
6. **`scope="row"`.** Memory across the stays of one row, named after `once_per=`. Left out until someone needs it.

## Unverified

- **Pruning requests of sealed scopes** assumes nothing asks a sealed scope's calls again. The path where an automatic undo voids a scope was not checked.
- **A landed write in one write.** The design assumes the Sealer accepts a run, or seals a scope, with one row per case at a time, so two seals of one case cannot both pass a check on the same variable.
- **The view's cost.** "Newest landed write per case and name" is a top-1 per group over `intents`. Its memory in Materialize was not estimated.
- **Transcript storage.** The three copies were found by reading the code and the maintenance rules. No table was measured.
- **The formal model.** `formal/MODEL.md` has no write path. The invariant to add: every value of a variable was written by an accepted run or a sealed scope.

## Rollout

1. `ctx.vars()`: the protocol field, the key, the view, the maintenance rules, `Client.vars`, the guide and reference pages, and the testing harness.
2. Pruning requests of sealed scopes. It does not depend on step 1.
3. Loop state in a variable, for `ctx.loop` and `ctx.each` over events.
4. `Memory`.
