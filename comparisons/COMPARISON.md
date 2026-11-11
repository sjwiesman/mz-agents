# Temporal, Restate, DBOS and mz-agents, side by side

Seven scenarios from one support-system domain (`README.md`), implemented in each framework against the same service stubs (`common/services.py`). Each implementation was written by a separate agent told to write idiomatic production code and to score itself honestly. Each framework's `NOTES.md` has the detail behind every number here.

**Verification differs by framework.**

| Framework | Version | Verified |
|---|---|---|
| Temporal | `temporalio` 1.35.0 | All seven scenarios ran against stubbed services, on the local dev server and the time-skipping test server |
| mz-agents | this repo | All seven ran in `Simulation` against a local Materialize with the real engine and runtime, including a 200-page S6 run with a restart and an S1 run with a lost `/act` response |
| mz-agents, one body | this repo | S1 to S8 run in `Simulation` as `tests/examples/test_comparisons.py`, which asserts each scenario's outcome |
| Restate | `restate-sdk` 1.5.0 | Import-checked and lint-clean, and the registration manifest builds. Not run against a server. |
| DBOS | `dbos` 3.4.0 | Import-checked and lint-clean. Not run against Postgres. |

## Scores

Difficulty runs from 1 (trivial) to 5 (needs infrastructure the framework does not provide). The last column is mz-agents after its one-body API (`@wf.run`, settled steps, `ctx.keep_open`, `ctx.until`, `ctx.each`, `ctx.loop`, `undo=` and `ctx.undo()`). `mz_agents/NOTES.md` has the detail behind it, and the sections below describe the first mz-agents column.

| Scenario | Temporal | Restate | DBOS | mz-agents | mz-agents, one body |
|---|---|---|---|---|---|
| S1 refund with approval | 2 | 2 | **1** | 2 | **1** |
| S2 react to a chargeback | 4 | 4 | 4 | **2** | **2** |
| S3 wait for a data condition | 3 | 3 | 3 | 2 | **1** |
| S4 shared review, deduplicated refund | 4 | 2 | 2 | 2 | 2 |
| S5 agent loop with tools | 2 | **1** | 2 | 3 | 2 |
| S6 200-page accumulation | 2 | **1** | **1** | 3 | 2 |
| S7 saga across three bookings | 2 | 2 | **1** | 3 | **1** |
| S8 code change, 1,000 waiting | 4† | 4† | 3† | not scored | **1** |

† Estimated from each framework's documentation by the API review (`docs/reviews/2026-11-09-kernel-and-api/api-review.md`). No S8 implementation exists for these frameworks yet.

mz-agents scores S8 at 1: `rollout plan` dry-runs the new code against every waiting case and writes nothing, `rollout apply` refuses a rollout that would undo or revisit committed work unless forced, and every run reads its assigned version, so cases started on a single endpoint move too.

Lines of code, excluding imports and blank lines:

| Scenario | Temporal* | Restate | DBOS | mz-agents | mz-agents, one body |
|---|---|---|---|---|---|
| S1 | 96 | 82 | 74 | 96 | 82 |
| S2 | 165 | 144 | 127 | 64 | **23** |
| S3 | 58 | 36 | 39 | 40 | **25** |
| S4 | 126 | 72 | 56 | 48 | **29** |
| S5 | 92 | **34** | 42 | 53 | 38 |
| S6 | 58 | 32 | **20** | 32 | 36 |
| S7 | 65 | 47 | **34** | 73 | 39 |
| S8 | | | | | 19 |

\* Temporal's counts include comments and docstrings. The others exclude them. Shared wiring is not included: Temporal 92, DBOS 30, mz-agents 28 (one body: 31), and Restate's `app.py`. The one-body S1 holds the views, actions, mail templates and helpers that S2, S4 and S8 reuse.

## The shape of the result

The scores split cleanly into two groups.

**Reacting to data written by someone else (S2, S3).** Every established framework scored 4 and 3, and for the same reason. None of them can see a change to a table it does not own. Each one polled:
- **Temporal:** a heartbeating watcher activity per open case, polling every 10 s.
- **Restate:** a self-rescheduling watcher object per ticket, polling every 30 s and hourly after the refund.
- **DBOS:** one scheduled poller every 15 s that messages the workflows whose value changed.

Each one noted that the low-latency alternative is a CDC pipeline the user must build and run: Debezium and Kafka, then signals, ingress or `kafka_consumer`. DBOS shares Postgres with the source tables, but that does not help. Its notifications fire only on writes to its own `dbos` schema.

In mz-agents a read *is* the subscription. The chargeback reaches the step through CDC and the engine's views, with latency of roughly one second. That figure is estimated, because the agent did not measure it against a real Postgres source. Withdrawing the pending approval or the not-yet-admitted refund needs no code, because the re-run stops asking for them. Reversal after the refund is a revisit handler. S2 is less than half the code of any other implementation.

**Sequential programs with local state (S5, S6, S7).** Here mz-agents is the outlier, and these are its only 3s. The others treat a durable workflow as ordinary code whose steps are checkpointed. Loops, local lists and `try/except` survive crashes. S6 is 20 lines in DBOS and S7 is plain `try/except` everywhere else. mz-agents has no memory across waits except recorded reads, so:
- **S6 is quadratic.** Each page's arrival re-runs the step, which replays every earlier page from the ledger and re-folds the totals. 200 pages took 202 runs, 20,705 intent rows and 149 s locally. With large pages, the snapshot shipped to the endpoint would reach megabytes by the end.
- **S7 gets no help from the compensation hooks.** A revisit handler fires when a step stops declaring an effect, but a later failure does not withdraw earlier bookings. So the saga is hand-written step code, plus a workaround for the next finding.
- **S5 needed a child case per message.** One looping step, as in `examples/assistant`, became unsafe once a tool read a live view. A changed order would re-derive turns already answered and declare different replies.

**S4 (shared work and deduplicated effects)** separates the frameworks with keyed single-writer state from the one without:
- **Restate** (virtual objects) and **DBOS** (queue deduplication IDs and workflow IDs) do it in a few lines.
- **mz-agents** gets both halves from identity. A child case is named by (workflow, key), and an effect's ID is its content, not scoped to a case, so two tickets declaring the same refund produce one effect. It is the shortest implementation.
- **Temporal scored 4.** A child workflow cannot attach to a running ID, so the get-or-create runs from an activity holding a `Client`. Refund deduplication across tickets is not a Temporal guarantee. It rests on the provider's 24-hour idempotency window.

## Cross-cutting differences

### What a waiting case costs

| | Approval wait (S1) | Data wait (S3) |
|---|---|---|
| Temporal | one timer and history events | about 670 activity retries over 7 days, none written to history |
| Restate | one suspended invocation | about 2,000 journal entries over 7 days, and each wake-up replays the journal, so cost grows quadratically with the wait. A constant-size variant costs about 30 more lines. |
| DBOS | one `recv` checkpoint | one checkpoint, plus one point read per poller tick |
| mz-agents | a pending run and a few intent rows | the same. No process, poll or timer wheel, because the deadline is a temporal filter in a view. |

### Changing code while 1,000 cases wait (S1)

| | What the author does | Do waiting cases get the new rule? |
|---|---|---|
| Temporal | wrap the change in `workflow.patched`, replay-test, later deprecate the patch | No. Needs an extra signal or update, or a bulk reset. |
| Restate | deploy a new immutable version and keep the old one running until its cases drain | No. Needs a script that pokes the cases' promises, or a hand-written replay-compatible change. |
| DBOS | pin `application_version`, then use `DBOS.patch` or `fork_workflow`. A fork gets a new ID, so keys must avoid workflow IDs. | No. Needs `fork_workflow` or a script. |
| mz-agents | if the limit is data, update the row. If it is logic, deploy and `Client.rollout`. | **Yes.** Every waiting case re-runs on the new code. No replay constraints, because calls are memoized by content, not position. |

The mz-agents cost is the flip side. A reworded prompt re-asks the model for all 1,000 cases, and any that return a new amount open new approval requests.

### "Email exactly once"

Temporal, Restate and DBOS each send at least once. A crash after `mail.send` returns but before the result is recorded sends the mail again, and no framework feature closes that window.

mz-agents sends at most once and surfaces doubt to an operator. The email action is `NotIdempotent`, so an attempt whose outcome is unclear becomes `unknown` and is never retried automatically. Neither behavior is wrong, but they are different contracts.

### Determinism rules the author carries

| | Rule |
|---|---|
| Temporal | Workflow code must replay identically: a sandbox, pass-through imports, patches. |
| Restate | Same steps in the same order. `try/finally` around awaits is unsafe. |
| DBOS | Same checkpoints in the same order. Pickle serialization means renaming a dataclass breaks replay. |
| mz-agents | Be a function of what you read. In exchange: every read stays a live premise until the case finishes, and a decision must not rest on a field its own effect changes. Nothing checks either rule. |

## What the exercise found in mz-agents

These are concrete problems the mz-agents implementation hit. Most are already on a plan, and a few are new.

1. **Action return values are discarded.** This is a bug. The `@action` docstring says the return value "is recorded" (`src/mz_agents/sdk/declarations.py:318`), but `outbox` has no result column (`src/mz_agents/runtime/sql/tables.sql:66-76`). S3 needs the reship's tracking number and S7 needs booking references. Both recover them with a `@tool` that repeats the call under the same idempotency key, which is only safe if the provider returns the original result for a duplicate key. **New. Not on any plan.**
2. **No way to read a fact once.** S2 keeps the case open 120 days to catch late chargebacks. During that time every premise stays live, so lowering `refund_policy` re-asks a reviewer to approve a refund already made, and a decline reverses it. The only workaround is reading the policy through a tool rather than a view. **New.** It is related to the own-writes freeze but not covered by it.
3. **The own-writes hazard shaped two scenarios.** In S1 the model is never shown `refunded_cents`. In S5 a child case per message was needed. Option C in `docs/plans/2026-11-06-own-writes.md` would fix S1. It would not fix S5, which is the read-once problem in item 2.
4. **A flapping flag restarts the approval clock.** Deadlines carry only from the immediately previous run, and a run that returned early never read the race key. Confirmed from the code, not in the simulation. **New.**
5. **A chargeback that clears after the reversal** leaves the case reporting `refunded`. Detecting it would mean reading `refunded_cents`, which is item 3 again.
6. **Missing primitives.** There is no timeout on `ctx.child` and no first-of-several wait. Saga compensation gets no help from `revisit` or `on_effect_failed`. **New.**
7. **Step outputs lose dict key order,** because jsonb sorts keys. Minor, but surprising.

## Summary

| Framework | Strengths in these scenarios | Pains in these scenarios |
|---|---|---|
| Temporal | Ordinary code is the durable state. Rich messaging: signals, updates with validators, search attributes. First-class timers and retry policies. | Blind to data. Determinism and patching are the author's burden. Cross-workflow get-or-create and effect deduplication are not built in. |
| Restate | Virtual objects make keyed coordination trivial. Durable promises race cleanly with timers. Cheap journaled steps. | Blind to data, and S2 is its longest file. Versioning is operational rather than in code. Rough Python SDK edges. |
| DBOS | Deduplication everywhere: workflow IDs, queue deduplication, partitioned queues. Queryable workflow state in Postgres. Plain Python. | Blind to data, even in the same Postgres. Versioning is coarse. One mailbox topic per wait. |
| mz-agents | Reacting to other teams' data is native, with no polling, signals or CDC consumers. Effects identified by content, with deduplication, conflicts, settle windows and crash safety. New code and policy reach waiting cases with no replay constraints. | Every read is a premise until finish, and the fixed-point rules are unchecked. Action results are discarded. Long sequential flows are awkward: S6 is quadratic and S7's saga is hand-written. |

The established frameworks are durable *programs*: easy when the work is a sequence the code drives, hard when the trigger is a change in someone else's data. mz-agents is a durable *reaction to data*: easy exactly where they need polling or a CDC pipeline, and awkward where they are easiest. The gaps worth closing in mz-agents are the ones that make it worse than necessary at its weak end:
- recording action results;
- a read-once or pinned read;
- timeouts and first-of waits;
- a cheaper accumulator than replaying every page.

Being a programming language with local state across waits is not its goal.
