# Temporal, Restate, DBOS, Camunda 8 and mz-agents, side by side

Eight scenarios from one support-system domain (`README.md`), implemented in each framework against the same service stubs (`common/services.py`). Each framework's `NOTES.md` has the detail behind every number here, and cites the documentation its S8 was checked against.

## Limits of this comparison

Two reviews of the paper found this comparison tilted toward mz-agents. Read the scores with these in mind.

- **The scenario set favours mz-agents.** S2, S3 and S8 test what mz-agents was built for. Without them the difficulty sums are Temporal 8, Restate 6, DBOS 5, Camunda 8, mz-agents 6.
- **S2 and S3 give mz-agents a change-data-capture pipeline and forbid the others one.** mz-agents needs logical replication and a publication on the other team's database (https://materialize.com/docs/sql/create-source/postgres/), the same grant Debezium needs. `REACTIVITY.md` repeats S2 and S3 with every framework's best documented route (S2c, S3c), adds two reactive scenarios (S9, S10), and counts infrastructure the same way for all. With a feed allowed, S3 is a tie on lines and S2 is not.
- **The mz-agents API was revised against these scenarios** (20 before, 11 after, `mz_agents/NOTES.md`). The other implementations were written once.
- **Scores are one author's judgment**, on a scale where only 1 and 5 are defined.
- **Verification is uneven**, as the next table says.
- **Inngest, Convex, Pathway and Flink Agents appear only in `REACTIVITY.md`**, on the reactive scenarios. Camunda 8 was added after the others. Its BPMN models were written by one author, and S9 and S10 were not written for it.

**Verification differs by framework.**

| Framework | Version | Verified |
|---|---|---|
| Temporal | `temporalio` 1.35.0 | S1 to S7 ran against stubbed services, on the local dev server and the time-skipping test server. S8 was checked against the current documentation and not run. |
| Restate | `restate-sdk` 1.5.0 | S1 to S7 import-checked and lint-clean, and the registration manifest builds. Not run against a server. S8 was checked against the current documentation and not run. |
| DBOS | `dbos` 3.4.0 | S1 to S7 import-checked and lint-clean. Not run against Postgres. S8 was checked against the current documentation and not run. |
| Camunda 8 | `camunda/camunda` 8.10.11, `camunda-orchestration-sdk` 10.2.2 | S1 to S8, S2c and S3c ran against stubbed services on one local container, with the engine clock moved to skip long waits, as `races/test_camunda.py`. S8 was run with three waiting cases. The Kafka connector, Kafka and Debezium were not run. |
| mz-agents | this repo | S1 to S8 run in `Simulation`, the real engine and runtime on a local Materialize, as `tests/examples/test_comparisons.py`, which asserts each scenario's outcome. Source rows are written into Materialize tables. No Postgres source is created, so change data capture itself is not exercised. |

The reactive scenarios of `REACTIVITY.md` (S2c, S3c, S9, S10) were run for mz-agents, for Temporal on its time-skipping test server, and for DBOS on Postgres with real triggers. Restate and Inngest were not run.

## Scores

Difficulty runs from 1 (trivial) to 5 (needs infrastructure the framework does not provide).

| Scenario | Temporal | Restate | DBOS | Camunda 8 | mz-agents |
|---|---|---|---|---|---|
| S1 refund with approval | 2 | 2 | **1** | **1** | **1** |
| S2 react to a chargeback | 4 | 4 | 4 | 3 | **2** |
| S3 wait for a data condition | 3 | 3 | 3 | 2 | **1** |
| S4 shared review, deduplicated refund | 4 | 2 | 2 | 3 | **1** |
| S5 agent loop with tools | 2 | **1** | 2 | 2 | 2 |
| S6 200-page accumulation | 2 | **1** | **1** | **1** | 2 |
| S7 saga across three bookings | 2 | 2 | **1** | **1** | **1** |
| S8 code change under waiting cases (specified for 1,000, verified for 20; Camunda for 3) | 3 | 3 | 3 | 2 | **1** |
| Sum | 22 | 18 | 17 | 15 | 11 |
| Sum without S2, S3, S8 | 8 | 6 | 5 | 8 | 6 |

The scenarios score how hard each behavior is to write. They do not score running the system, where mz-agents loses on availability, footprint and latency (below).

Lines of code, counted one way for every file: no imports, blank lines, comments or docstrings.

| Scenario | Temporal | Restate | DBOS | Camunda 8 (Python + BPMN) | mz-agents |
|---|---|---|---|---|---|
| S1 | 78 | 84 | 74 | 21 + 86 | 110 |
| S2, polling | 145 | 155 | 127 | 14 + 203 | 23 |
| S2c, change feed allowed | 117, and a 75-line bridge shared with S3c and S10 | 168 | 120 | 9 + 220 | 23 |
| S3, polling | 47 | 36 | 37 | 19 + 61 | 32 |
| S3c, change feed allowed | 25 | 31 | 36 | 15 + 67 | 32 |
| S4 | 100 | 76 | 56 | 31 + 179 | 36 |
| S5 | 68 | 36 | 42 | 30 + 72 | 49 |
| S6 | 47 | 32 | 20 | 19 + 29 | 44 |
| S7 | 56 | 45 | 34 | 15 + 82 | 67 |
| S8 | 83 | 50 | 55 | 32 + 108 | 23 |
| S9 | 47 | not written | 36 | not written | 38 |
| S10 | 36 | not written | 40 | not written | 33 |

Shared wiring is not included: Temporal 81 (`activities.py`, `worker.py`), Restate 22, DBOS 43, Camunda 61 (`jobs.py`, `worker.py`), mz-agents 39. Camunda's BPMN is counted without comments or diagram data; a file saved by the Modeler is about twice as long, and a Modeler user draws it rather than typing it. `camunda/NOTES.md` gives flow-node counts. mz-agents' S1 holds the views, actions, mail templates and helpers that S2, S4 and S8 reuse, which is why it is the longest S1 and why its S2 is the shortest. Ten of S1's lines, the reversal action and `undo=`, exist for S2. Temporal's S8 restates S1's whole workflow class, Restate's and DBOS's restate the workflow but reuse S1's helpers. Inngest's S2c is 98 lines and its S3c 22.

## The shape of the result

**Reacting to data written by someone else (S2, S3).** Temporal, Restate and DBOS scored 4 and 3 under a rule that forbade them a change feed. None of the three ingests another team's table by itself, so each one polled:
- **Temporal:** a heartbeating watcher activity per open case, polling every 10 s.
- **Restate:** a self-rescheduling watcher object per ticket, polling every 30 s and hourly after the refund.
- **DBOS:** one scheduled poller every 15 s that messages the workflows whose value changed.

Each has a documented push route, implemented as S2c and S3c in `REACTIVITY.md`: a consumer that sends Temporal signals, a Restate Kafka subscription (https://docs.restate.dev/services/invocation/kafka), and for DBOS a trigger on the source table that calls `dbos.send_message` (https://docs.dbos.dev/explanations/system-tables), which is DDL on the other team's table. Inngest turns row changes of a Neon database into events with no pipeline the user runs (https://www.inngest.com/docs/features/events-triggers/neon). mz-agents is a change-data-capture consumer too: it needs a Materialize Postgres source and logical replication on the other team's database.

In mz-agents a read is the subscription, and no code routes a row change to a case. The chargeback reaches the body through CDC and the engine's views, on the order of a second, not measured against a real Postgres source. A body that reads the flag and returns `"chargeback"` withdraws the pending approval and a refund still in its settle window, and a refund already made is reversed by the undo its action declares, with no handler. `ctx.until` makes S3 a read plus a deadline.

**Sequential programs with local state (S5, S6, S7).** The others treat a durable workflow as ordinary code whose steps are checkpointed, so loops, local lists and `try/except` survive crashes. mz-agents gets the same shapes from seals: `ctx.each` and `ctx.loop` iterations are sealed scopes whose state is a checkpoint, and `ctx.undo()` turns S7 into `try` plus one call. The code is as short. The cost is not:
- **S6 is linear but slow.** 200 pages took 99 s, 202 runs and 1,856 intent rows. Each page costs a run, a result and a fresh read, about 0.3 to 0.5 s on the emulator, even with the page's tool call answered inside the invocation. A replaying framework takes seconds.
- **S5 pays a dataflow pass per hop.** Each model or tool turn is at least one engine cycle, about half a second, which is slow for interactive chat.

**S4 (shared work and deduplicated effects)** separates the frameworks with keyed single-writer state from the one without:
- **Restate** (virtual objects) and **DBOS** (queue deduplication IDs and workflow IDs) do it in a few lines.
- **mz-agents** gets both halves from identity. A child case is named by (workflow, key), and an effect's ID is its content, not scoped to a case, so two tickets declaring the same refund produce one effect. `retain=` expires the shared verdict after 30 days.
- **Temporal scored 4.** A child workflow cannot attach to a running ID, so the get-or-create runs from an activity holding a `Client`. Refund deduplication across tickets is not a Temporal guarantee. It rests on the provider's 24-hour idempotency window.

**S8 (a rule change under 1,000 waiting cases)** is where replay and re-execution differ most. A waiting case has already passed the line that decides whether to ask a person, so replay alone never applies the new rule to it:
- **Temporal:** `workflow.patched` for new cases, plus a new signal that wakes the waiting cases to re-check, sent in one batch with `temporal workflow signal --query` after every worker runs the new code. A signal that reaches an old worker first fails replay later.
- **Restate:** a new immutable deployment for new cases, plus a shared handler only the new deployment has, which a script calls per waiting case to resolve its approval promise. The old deployment serves the waiting invocations until they drain.
- **DBOS:** `DBOS.patch` for new cases, plus a `recheck` message on the approval topic after a rolling restart recovers the waiting cases onto the new code. The second wait has no recorded deadline to resume from, so it counts from the workflow's start. `fork_workflow` would restart the four-hour wait.
- **Camunda 8:** deploy version 2 of the BPMN with the new rule at the gateway. For the waiting cases, a signal-triggered subprocess that loads the tier and a conditional event that withdraws the approval, so the rule is written twice. The operator batch-migrates every version 1 instance with each element mapped to itself, then broadcasts the signal once the batch completes. The approval's timer must be in the mapping or the four hours restart, and a signal sent before the batch completes misses the cases still on version 1. There are no determinism rules: migration keeps tasks, timers and variables (https://docs.camunda.io/docs/components/concepts/process-instance-migration/). Run with three waiting cases.
- **mz-agents:** change the rule in `choose`, serve the new version beside the old, `rollout plan` to see what changes for every waiting case, and `rollout apply`. Each case re-runs on the new code against what it recorded, with no replay rule, no signal and no script.

Temporal, Restate and DBOS meet the scenario, at 3, with the same structure: a patch or new deployment for new cases, and a hand-written path to push the rule into waiting ones, whose ordering against the rollout the operator must get right. None previews the effect on the waiting cases. Camunda scores 2: it still needs a new version and a push, but migration carries a case's state and deadline across with no replay rule, so it sits between them and mz-agents. Operate previews the mapping and the instance count, not what any case will decide.

## Cross-cutting differences

### What a waiting case costs

| | Approval wait (S1) | Data wait (S3) |
|---|---|---|
| Temporal | one timer and history events | about 670 activity retries over 7 days, none written to history |
| Restate | one suspended invocation | about 2,000 journal entries over 7 days, and each wake-up replays the journal, so cost grows quadratically with the wait. A constant-size variant costs about 30 more lines. |
| DBOS | one `recv` checkpoint | one checkpoint, plus one point read per poller tick |
| Camunda 8 | a user task and a timer | polling: about 670 jobs over 7 days. With the Kafka connector: one message subscription and one timer |
| mz-agents | a pending run and its intent rows, about 4 KB of table text measured over 1,000 waiting cases | the same. No process, poll or timer wheel, because the deadline is a temporal filter in a view. |

### Changing code while 1,000 cases wait (S8)

| | What the author writes beyond the rule | What the operator runs | Preview |
|---|---|---|---|
| Temporal | a patch, a signal handler and a deadline loop | rolling worker restart, then a batch signal | replay tests check determinism, not decisions |
| Restate | a shared handler and a poke script | register the deployment, run the script, drain the old deployment | none |
| DBOS | a patch, a recheck loop with a reconstructed deadline, and a poke function | rolling restart, then the poke | none |
| Camunda 8 | version 2 of the model, a signal subprocess and a conditional withdrawal that restate the rule, and a migration mapping that includes the timer | deploy, batch migration, then a signal broadcast after the batch completes | the mapping and the count in Operate, not decisions |
| mz-agents | nothing | `rollout plan`, then `rollout apply`, which refuses to undo committed work | `rollout plan` dry-runs every waiting case and writes nothing |

The mz-agents cost is the flip side. A reworded prompt re-asks the model for every moved case, and any that return a new amount open new approval requests. The plan shows that before it happens. A single endpoint redeployed with a new code version moves its cases without a plan or the guard.

### "Email exactly once"

Temporal, Restate and DBOS each send at least once as these scenarios configure them. A crash after `mail.send` returns but before the result is recorded sends the mail again. Temporal can be set to one attempt per activity: "Setting the value to 1 means a single execution attempt and no retries" (https://docs.temporal.io/encyclopedia/retry-policies), which is the at-most-once contract with the doubt surfaced to workflow code. The Temporal S1 here does not use it. Whether a Restate `ctx.run` or a DBOS step with retries off re-executes after a process crash was not run.

mz-agents sends at most once and surfaces doubt to an operator. The email action is `NotIdempotent`, so an attempt whose outcome is unclear becomes `unknown` and is never retried automatically. Neither behavior is wrong, but they are different contracts. mz-agents makes the choice a declared class of the action. A mail that was sent is not withdrawn when the decision behind it is revised (`REACTIVITY.md`, section 3).

### Determinism rules the author carries

| | Rule |
|---|---|
| Temporal | Workflow code must replay identically: a sandbox, pass-through imports, patches. |
| Restate | Same steps in the same order. `try/finally` around awaits is unsafe. |
| DBOS | Same checkpoints in the same order. Pickle serialization means renaming a dataclass breaks replay. |
| Camunda 8 | None. The engine executes the model, not replayed code. A variable set in a BPMN error stays local to the catching event unless mapped out, which looped one S2 version at engine speed until a test found it. |
| mz-agents | Be a function of what you read. Returning withdraws what a run omits and waiting holds it, so a body that changed its mind should return. A decision that reads a field its own effect changes belongs in a step. `check_stable` and the `changes=` lint check the last rule. |

### Running it

These rows are not in the scenario sum. Each is scored on the same scale, for what a production deployment needs.

| | Temporal | Restate | DBOS | Camunda 8 | mz-agents |
|---|---|---|---|---|---|
| Availability | 1. A replicated server cluster or Temporal Cloud, and any number of workers that pick up each other's tasks. | 2. A cluster with a replicated log and metadata store tolerates node failures, configured by the operator. | 2. Any number of executors on one Postgres. Another executor recovers a dead one's workflows automatically with DBOS Conductor, otherwise by restarting under its executor ID. | 1. Zeebe partitions replicated with Raft across brokers, stateless gateways, and any number of workers. Self-managed production needs an Enterprise licence. | 5. One runtime per engine schema, with no failover. A restart recovers in-flight work. Several runtimes keep effects and seals correct but can invoke one case twice and call one model twice. |
| Footprint | a server cluster with a database, and workers | one binary, and the services | a library on Postgres | brokers and gateways, secondary storage (Elasticsearch, OpenSearch or an RDBMS), a connectors runtime, and workers. 870 MiB resident for the single local container | a Materialize cluster, CDC per source, a runtime and endpoints |
| Latency per awaited answer | a server round trip | a server round trip | a Postgres write and read | 15 ms per sequential job measured over REST. About 1 s with the Python SDK's worker, which sleeps between polls, so S6 took 203 s | a pass through the dataflow, about 0.5 s on the emulator |
| Maturity, ecosystem, UI | broad: many SDKs, a web UI, Cloud | growing | growing | broad: BPMN and DMN standards, Modeler, Operate, Tasklist, SaaS. The Python SDK is new | Python SDK, CLI and SQL views |

Sources for the availability row: the [Restate cluster documentation](https://docs.restate.dev/server/clusters), [DBOS workflow recovery](https://docs.dbos.dev/production/workflow-recovery), [Zeebe clustering](https://docs.camunda.io/docs/components/zeebe/technical-concepts/clustering/) and [Camunda licences](https://docs.camunda.io/docs/reference/licenses/).

## Summary

| Framework | Strengths in these scenarios | Pains in these scenarios |
|---|---|---|
| Temporal | Ordinary code is the durable state. Rich messaging: signals, updates with validators, search attributes. First-class timers and retry policies. | No ingestion of other systems' data: a consumer and a routing workflow are the user's. Determinism and patching are the author's burden, and S8 needs three mechanisms. Cross-workflow get-or-create and effect deduplication are not built in. |
| Restate | Virtual objects make keyed coordination trivial. Durable promises race cleanly with timers. Cheap journaled steps. | Other systems' data arrives only through Kafka, and S2 is its longest file with or without it. Versioning is operational, and moving waiting cases means a script. Rough Python SDK edges. |
| DBOS | Deduplication everywhere: workflow IDs, queue deduplication, partitioned queues. Queryable workflow state in Postgres. Plain Python. | Other teams' tables reach a workflow only through a trigger on them, which can miss a change that commits around a workflow's start (`REACTIVITY.md`, I8). Versioning is coarse, and S8 needs a hand-reconstructed deadline. One mailbox topic per wait. |
| Camunda 8 | Waits and reactions are model elements: user tasks, timers, message buffering, conditional events. No determinism burden, and migration keeps timers, tasks and variables. Tasklist, Operate and BPMN compensation built in. | A message correlates to one instance of a process per key, so one change cannot reach two tickets on the same order. Two languages, verbose BPMN XML and a young Python SDK. No reading of other teams' data, and a heavy stack for the push route. |
| mz-agents | A read of another team's row is a subscription, with no polling, signal or routing code, given a Materialize source on that database. Effects identified by content, with deduplication, conflicts, settle windows, results and declared undo. New code reaches waiting cases with a preview and no replay rules. | One runtime with no failover. Every awaited answer is a pass through the dataflow, so S6 takes about 100 s and chat is slow. A Materialize cluster and CDC are a large footprint. On today's engine an undone effect needs `reissue=` to run again (`REACTIVITY.md`, F7 and S10). The model runs it again when a case declares it again (`formal/MODEL.md`, DD30), which is not yet implemented or run, and a revised decision does not recall a mail already sent. |

The established frameworks are durable *programs*: easy when the work is a sequence the code drives, hard when the trigger is a change in someone else's data, and careful work when the code changes under waiting cases. mz-agents is a durable *reaction to data*. `REACTIVITY.md` measures where that matters. It removes most of the program for a decision that must be revised in flight (S2). Camunda 8 is a process engine, not a replay engine, and sits between: its waits and migrations carry state without replay rules, but a revised decision is still modelled by hand. For waits, changing membership and tracked entitlements it removes a registration race and little code, once the others are allowed a change feed. For loops, sagas and agent turns it removes nothing, and it is slower per step, heavier to run, and without high availability.

## Beyond durable execution

`REACTIVITY.md` section 8 compares three systems that react to data without being durable-execution engines, on S2c, S3c, S9 and S10:
- **Convex**, a reactive database with a workflow component.
- **Pathway**, an incremental dataflow engine in Python.
- **Flink Agents**, event-driven agents on Flink streams. `flink_agents/NOTES.md` also covers Confluent Streaming Agents from its documentation.

They match mz-agents on waits, changing membership and tracked entitlements, and close the registration races. None shortens a decision revised in flight: their S2c is 93 to 147 lines against 29. Pathway separates the two halves of mz-agents' claim:
- **Incremental views:** live reads, flaps that cancel inside a batch, deadlines as filters. Pathway has these too.
- **The action layer:** effect identity, settle windows, declared undo, rollouts with a preview. Pathway has none of it, and the user writes it.
