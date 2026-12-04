# Temporal, Restate, DBOS and mz-workflows, side by side

Eight scenarios from one support-system domain (`README.md`), implemented in each framework against the same service stubs (`common/services.py`). Each framework's `NOTES.md` has the detail behind every number here, and cites the documentation its S8 was checked against.

## Limits of this comparison

Two reviews of the paper found this comparison tilted toward mz-workflows. Read the scores with these in mind.

- **The scenario set favours mz-workflows.** S2, S3 and S8 test what mz-workflows was built for. This document gives no totals: a sum over scenarios weights them by how many favour one framework, and the S2 and S3 scores were given under the rule below.
- **S2 and S3 give mz-workflows a change-data-capture pipeline and forbid the others one.** mz-workflows needs logical replication and a publication on the other team's database (https://materialize.com/docs/sql/create-source/postgres/), the same grant Debezium needs. `REACTIVITY.md` repeats S2 and S3 with every framework's best documented route (S2c, S3c), adds two reactive scenarios (S9, S10), and counts infrastructure the same way for all. With a feed allowed, S3 is a tie on lines and S2 is not.
- **The mz-workflows API was revised against these scenarios** (its scores before and after are in `mz_workflows/NOTES.md`). The other implementations were written once.
- **Scores are one author's judgment**, on a scale where only 1 and 5 are defined.
- **Verification is uneven**, as the next table says.
- **Inngest is the closest neighbour on reacting to data** and appears only in `REACTIVITY.md`, unrun. Convex, Flink and Camunda are not compared.
- **Flow control is not used.** No implementation here uses its framework's throttling, debouncing or concurrency limits. Inngest functions take `debounce=`, `throttle=`, `rate_limit=` and `concurrency=` (`create_function` in `inngest` 0.5.20). DBOS has `Debouncer`, and queues with `concurrency`, `worker_concurrency` and a rate `limiter` (`dbos` 3.4.0). Both were read from the installed package signatures and not run. mz-workflows' settle windows play this part in its programs (`REACTIVITY.md`, I6).
- **A competitor fact marked "unverified"** was read from documentation and not checked by a run or against the installed package in this repository.

**Verification differs by framework.**

| Framework | Version | Verified |
|---|---|---|
| Temporal | `temporalio` 1.35.0 | S1 to S7 ran against stubbed services, on the local dev server and the time-skipping test server. S8 was checked against the current documentation and not run. |
| Restate | `restate-sdk` 1.5.0 | Not run. S1 to S7 import-checked and lint-clean, and the registration manifest builds. No server was started. S8 was checked against the current documentation and not run. |
| DBOS | `dbos` 3.4.0 | S1 to S7 import-checked and lint-clean. Not run against Postgres. S8 was checked against the current documentation and not run. |
| mz-workflows | this repo | S1 to S8 run in `Simulation`, the real engine and runtime on a local Materialize, as `tests/examples/test_comparisons.py`, which asserts each scenario's outcome. Source rows are written into Materialize tables. No Postgres source is created, so change data capture itself is not exercised. |

The reactive scenarios of `REACTIVITY.md` (S2c, S3c, S9, S10) were run for mz-workflows, for Temporal on its time-skipping test server, and for DBOS on Postgres with real triggers. Restate and Inngest were not run.

## Scores

Difficulty runs from 1 (trivial) to 5 (needs infrastructure the framework does not provide). Restate's scores are for programs that were not run.

| Scenario | Temporal | Restate (not run) | DBOS | mz-workflows |
|---|---|---|---|---|
| S1 refund with approval | 2 | 2 | **1** | **1** |
| S2 react to a chargeback, scored with no change feed for the others | 4 | 4 | 4 | **2** |
| S3 wait for a data condition, scored with no change feed for the others | 3 | 3 | 3 | **1** |
| S4 shared review, deduplicated refund | 3 | 2 | 2 | **1** |
| S5 agent loop with tools | 2 | **1** | 2 | 2 |
| S6 200-page accumulation | 2 | **1** | **1** | 2 |
| S7 saga across three bookings | 2 | 2 | **1** | **1** |
| S8 code change under waiting cases (specified for 1,000, verified for 20) | 3 | 3 | 3 | **1** |

S2 and S3 were not re-scored with a change feed. `REACTIVITY.md` compares S2c and S3c by lines, mechanisms and interleavings instead. The scores are not summed (see "Limits of this comparison").

The scenarios score how hard each behavior is to write. They do not score running the system, where mz-workflows loses on availability, footprint and latency (below).

Lines of code, counted one way for every file: no imports, blank lines, comments or docstrings. They show how much code each program in this repository needs per scenario, written by one author in what that author takes to be each framework's idiom. They do not show difficulty, what a program does not handle, or how long it takes to get right, and they are not summed: the S2 and S3 polling rows measure a route the S2c and S3c rows replace.

| Scenario | Temporal | Restate (not run) | DBOS | mz-workflows |
|---|---|---|---|---|
| S1 | 78 | 84 | 74 | 110 |
| S2, polling | 145 | 155 | 127 | 23 |
| S2c, change feed allowed | 117, and a 75-line bridge shared with S3c and S10 | 168 | 120 | 23 |
| S3, polling | 47 | 36 | 37 | 32 |
| S3c, change feed allowed | 25 | 31 | 36 | 32 |
| S4 | 100 | 76 | 56 | 36 |
| S5 | 68 | 36 | 42 | 49 |
| S6 | 47 | 32 | 20 | 44 |
| S7 | 56 | 45 | 34 | 67 |
| S8 | 83 | 50 | 55 | 23 |
| S9 | 47 | not written | 36 | 38 |
| S10 | 36 | not written | 40 | 33 |

Shared wiring is not included: Temporal 81 (`activities.py`, `worker.py`), Restate 22, DBOS 43, mz-workflows 39. mz-workflows' S1 holds the views, actions, mail templates and helpers that S2, S4 and S8 reuse, which is why it is the longest S1 and why its S2 is the shortest. Ten of S1's lines, the reversal action and `undo=`, exist for S2. Temporal's S8 restates S1's whole workflow class, Restate's and DBOS's restate the workflow but reuse S1's helpers. Inngest's S2c is 98 lines and its S3c 22, neither run.

The S2 and S2c programs do not implement one contract. Temporal's hold a case for at most 7 days while a chargeback is open and reverse a refund for 60 days after it (`temporal/s2c_chargeback_signal.py`, `CHARGEBACK_HOLD` and `REVERSAL_WINDOW`). mz-workflows keeps the refund reversible for 120 days, then commits it, and holds the case while the chargeback is open with no limit (`mz_workflows/s2_chargeback.py`, `WINDOW`). DBOS and Restate watch for 120 days after the refund. Inngest's reversal function has no time limit.

## The shape of the result

**Reacting to data written by someone else (S2, S3).** Temporal, Restate and DBOS scored 4 and 3 under a rule that forbade them a change feed. None of the three ingests another team's table by itself, so each one polled:
- **Temporal:** a heartbeating watcher activity per open case, polling every 10 s.
- **Restate:** a self-rescheduling watcher object per ticket, polling every 30 s and hourly after the refund.
- **DBOS:** one scheduled poller every 15 s that messages the workflows whose value changed.

Each has a documented push route, implemented as S2c and S3c in `REACTIVITY.md`: a consumer that sends Temporal signals, a Restate Kafka subscription (https://docs.restate.dev/services/invocation/kafka, not run), and for DBOS a trigger on the source table that calls `dbos.send_message` (https://docs.dbos.dev/explanations/system-tables), which is DDL on the other team's table. Inngest turns row changes of a Neon database into events with no pipeline the user runs (https://www.inngest.com/docs/features/events-triggers/neon, unverified). mz-workflows is a change-data-capture consumer too: it needs a Materialize Postgres source and logical replication on the other team's database.

In mz-workflows a read is the subscription, and no code routes a row change to a case. The chargeback reaches the body through CDC and the engine's views, on the order of a second, not measured against a real Postgres source. A body that reads the flag and returns `"chargeback"` withdraws the pending approval and a refund still in its settle window, and a refund already made is reversed by the undo its action declares, with no handler. `rows.until` makes S3 a read plus a deadline.

**Sequential programs with local state (S5, S6, S7).** The others treat a durable workflow as ordinary code whose steps are checkpointed, so loops, local lists and `try/except` survive crashes. mz-workflows gets the same shapes from seals: `ctx.each` and `ctx.loop` iterations are sealed scopes whose state is a checkpoint, and `ctx.undo()` turns S7 into `try` plus one call. The code is as short. The cost is not:
- **S6 is linear but slow.** 200 pages took 99 s, 202 runs and 1,856 intent rows. Each page costs a run, a result and a fresh read, about 0.3 to 0.5 s on the emulator, even with the page's tool call answered inside the invocation. A replaying framework takes seconds.
- **S5 pays a dataflow pass per hop.** Each model or tool turn is at least one engine cycle, about half a second, which is slow for interactive chat.

**S4 (shared work and deduplicated effects)** separates the frameworks with keyed single-writer state from the one without:
- **Restate** (virtual objects) and **DBOS** (queue deduplication IDs and workflow IDs) do it in a few lines.
- **mz-workflows** gets both halves from identity. A child case is named by (workflow, key), and an effect's ID is its content, not scoped to a case, so two tickets declaring the same refund produce one effect. `retain=` expires the shared verdict after 30 days.
- **Temporal scored 3.** A child workflow cannot attach to a running ID, so the get-or-create runs from an activity holding a `Client`. Refund deduplication across tickets rests on the provider's 24-hour idempotency window. Temporal does not claim deduplication of effects across workflows, so the score does not count it.

**S8 (a rule change under 1,000 waiting cases)** is where replay and re-execution differ most. A waiting case has already passed the line that decides whether to ask a person, so replay alone never applies the new rule to it:
- **Temporal:** `workflow.patched` for new cases, plus a new signal that wakes the waiting cases to re-check, sent in one batch with `temporal workflow signal --query` after every worker runs the new code. A signal that reaches an old worker first fails replay later. Temporal also documents Worker Versioning, which assigns workflows to worker deployment versions. The S8 here was written with patching, not with Worker Versioning, and whether Worker Versioning removes the patch, the signal or the ordering hazard was not checked (unverified).
- **Restate (not run):** a new immutable deployment for new cases, plus a shared handler only the new deployment has, which a script calls per waiting case to resolve its approval promise. The old deployment serves the waiting invocations until they drain.
- **DBOS:** `DBOS.patch` for new cases, plus a `recheck` message on the approval topic after a rolling restart recovers the waiting cases onto the new code. The second wait has no recorded deadline to resume from, so it counts from the workflow's start. `fork_workflow` would restart the four-hour wait.
- **mz-workflows:** change the rule in `choose`, serve the new version beside the old, `rollout plan` to see what changes for every waiting case, and `rollout apply`. Each case re-runs on the new code against what it recorded, with no signal and no script. The rule the author keeps is stable identities: a step, effect, timer or approval the new code means to keep must have the identity the old code gave it, and `rollout plan` checks it by reporting what each waiting case would withdraw, re-ask or declare.

All three established frameworks meet the scenario, at 3, with the same structure: a patch or new deployment for new cases, and a hand-written path to push the rule into waiting ones, whose ordering against the rollout the operator must get right. None previews the effect on the waiting cases.

## Cross-cutting differences

### What a waiting case costs

| | Approval wait (S1) | Data wait (S3) |
|---|---|---|
| Temporal | one timer and history events | about 670 activity retries over 7 days, none written to history |
| Restate | one suspended invocation | about 2,000 journal entries over 7 days, and each wake-up replays the journal, so cost grows quadratically with the wait. A constant-size variant costs about 30 more lines. |
| DBOS | one `recv` checkpoint | one checkpoint, plus one point read per poller tick |
| mz-workflows | a pending run and its intent rows, about 4 KB of table text measured over 1,000 waiting cases | the same. No process, poll or timer wheel, because the deadline is a temporal filter in a view. |

### Changing code while 1,000 cases wait (S8)

| | What the author writes beyond the rule | What the operator runs | Preview |
|---|---|---|---|
| Temporal | a patch, a signal handler and a deadline loop (Worker Versioning not tried) | rolling worker restart, then a batch signal | replay tests check determinism, not decisions |
| Restate | a shared handler and a poke script | register the deployment, run the script, drain the old deployment | none |
| DBOS | a patch, a recheck loop with a reconstructed deadline, and a poke function | rolling restart, then the poke | none |
| mz-workflows | nothing, if the change keeps the identities of steps, effects, timers and approvals | `rollout plan`, then `rollout apply`, which refuses to undo committed work | `rollout plan` dry-runs every waiting case and writes nothing |

The mz-workflows cost is the flip side. A reworded prompt re-asks the model for every moved case, and any that return a new amount open new approval requests. The plan shows that before it happens. A single endpoint redeployed with a new code version moves its cases without a plan or the guard.

### "Email exactly once"

Temporal, Restate and DBOS each send at least once as these scenarios configure them. A crash after `mail.send` returns but before the result is recorded sends the mail again. Temporal can be set to one attempt per activity: "Setting the value to 1 means a single execution attempt and no retries" (https://docs.temporal.io/encyclopedia/retry-policies), which is the at-most-once contract with the doubt surfaced to workflow code. The Temporal S1 here does not use it. Whether a Restate `ctx.run` or a DBOS step with retries off re-executes after a process crash was not run.

mz-workflows sends at most once and surfaces doubt to an operator. The email action is `NotIdempotent`, so an attempt whose outcome is unclear becomes `unknown` and is never retried automatically. Neither behavior is wrong, but they are different contracts. mz-workflows makes the choice a declared class of the action. A mail that was sent is not withdrawn when the decision behind it is revised (`REACTIVITY.md`, section 3).

### Determinism rules the author carries

| | Rule |
|---|---|
| Temporal | Workflow code must replay identically: a sandbox, pass-through imports, patches. |
| Restate | Same steps in the same order. `try/finally` around awaits is unsafe. |
| DBOS | Same checkpoints in the same order. Pickle serialization means renaming a dataclass breaks replay. |
| mz-workflows | Be a function of what you read, and keep the identities of steps, effects, timers and approvals stable across versions (`rollout plan` reports what a change moves). Returning withdraws what a run omits and waiting holds it, so a body that changed its mind should return. A decision that reads a field its own effect changes belongs in a step. `check_stable` and the `changes=` lint check the last rule. |

### Running it

These rows are scored apart from the scenarios. Each is scored on the same scale, for what a production deployment needs.

| | Temporal | Restate | DBOS | mz-workflows |
|---|---|---|---|---|
| Availability | 1. A replicated server cluster or Temporal Cloud, and any number of workers that pick up each other's tasks. | 2. A cluster with a replicated log and metadata store tolerates node failures, configured by the operator. | 2. Any number of executors on one Postgres. Another executor recovers a dead one's workflows automatically with DBOS Conductor, otherwise by restarting under its executor ID. | 5. One runtime per engine schema, with no failover. A restart recovers in-flight work. Several runtimes keep effects and seals correct but can invoke one case twice and call one model twice. |
| Footprint | a server cluster with a database, and workers | one binary, and the services | a library on Postgres | a Materialize cluster, CDC per source, a runtime and endpoints |
| Latency per awaited answer | a server round trip | a server round trip | a Postgres write and read | a pass through the dataflow, about 0.5 s on the emulator |
| Maturity, ecosystem, UI | broad: many SDKs, a web UI, Cloud | growing | growing | Python SDK, CLI and SQL views |

Sources for the availability row: the [Restate cluster documentation](https://docs.restate.dev/server/clusters) and [DBOS workflow recovery](https://docs.dbos.dev/production/workflow-recovery). The competitor cells of this table are unverified: none was run here.

## Summary

| Framework | Strengths in these scenarios | Pains in these scenarios |
|---|---|---|
| Temporal | Ordinary code is the durable state. Rich messaging: signals, updates with validators, search attributes. First-class timers and retry policies. | No ingestion of other systems' data: a consumer and a routing workflow are the user's. Determinism and patching are the author's burden, and S8 as written with patching needs three mechanisms. Cross-workflow get-or-create needs an activity holding a `Client`. |
| Restate (not run) | Virtual objects make keyed coordination trivial. Durable promises race cleanly with timers. Cheap journaled steps. | No ingestion of other systems' data: a change reaches a handler over HTTP ingress or a Kafka subscription, and S2c uses Kafka behind Debezium. S2 is its longest file with or without a feed. Versioning is operational, and moving waiting cases means a script. Rough Python SDK edges. |
| DBOS | Deduplication everywhere: workflow IDs, queue deduplication, partitioned queues. Queryable workflow state in Postgres. Plain Python. | In S2c other teams' tables reach a workflow through a trigger on them, which can miss a change that commits around a workflow's start (`REACTIVITY.md`, I8). `@DBOS.kafka_consumer` behind Debezium is the other route, not written here. Versioning is coarse, and S8 needs a hand-reconstructed deadline. One mailbox topic per wait. |
| mz-workflows | A read of another team's row is a subscription, with no polling, signal or routing code, given a Materialize source on that database. Effects identified by content, with deduplication, conflicts, settle windows, results and declared undo. New code reaches waiting cases with a preview. The rule is stable identities, and `rollout plan` checks it. | One runtime with no failover. Every awaited answer is a pass through the dataflow, so S6 takes about 100 s and chat is slow. A Materialize cluster and CDC are a large footprint. A revised decision does not recall a mail already sent. An effect the engine undid runs again under its next issue when a case declares it again (`REACTIVITY.md`, F7 and E3). A failed or undone effect the case asks to send again needs `reissue=` on `ctx.maintain`, and an `unknown` one is sent again only on an operator's `Client.decide(..., "reissue")`. |

The established frameworks are durable *programs*: easy when the work is a sequence the code drives, hard when the trigger is a change in someone else's data, and careful work when the code changes under waiting cases. mz-workflows is a durable *reaction to data*. `REACTIVITY.md` measures where that matters. It removes most of the program for a decision that must be revised in flight (S2). For waits, changing membership and tracked entitlements it removes a registration race and little code, once the others are allowed a change feed. For loops, sagas and agent turns it removes nothing, and it is slower per step, heavier to run, and without high availability.
