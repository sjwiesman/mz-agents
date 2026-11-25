# Apache Flink Agents (and Confluent Streaming Agents)

Written against `flink-agents` 0.4.0 (released 2026-10-29) on PyFlink `apache-flink` 2.2.0, JDK 21 and Python 3.12. `flink-agents` requires Python `<3.13`, so it runs beside this repository's 3.13 project with `uv run --no-project --python 3.12`. The CDC route was run with `flink-sql-connector-postgres-cdc` 3.7.0-2.2 against Postgres 16.

Only the reactive scenarios are implemented: S2c, S9 and S10. S3c is reasoned below.

## The model, as it bears on these scenarios

Read from the package source (`flink_agents/api`, `runtime`, the 0.4.0 jars) and the 0.4 docs.

- **An agent is a set of actions triggered by events.** Each input record becomes an `InputEvent`. Actions send events to other actions, and an `OutputEvent` goes downstream. A *workflow agent* is one the author writes this way. The built-in `ReActAgent` is a model-and-tools loop over chat events. The scenarios here are workflow agents. ([actions](https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/development/create-agent/actions/), [ReAct agent](https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/development/react_agent/))
- **Keyed, one input at a time per key.** The input `DataStream` must be keyed. Runs for one key are serialized: a second input for the key waits until the first input's run, including every event it triggered, has finished. Different keys interleave, also across `await`. This was observed, not found in the docs (smoke test in the scratch run, and the S2c tests depend on it).
- **Memory.** Sensory memory is cleared after each run. Short-term memory is Flink keyed state, "shared across all actions within an agent run, and multiple agent runs with the same input key", with an optional TTL. Values must be plain JSON-like data (dicts, lists, scalars): `MemoryObject.set` rejects a Pydantic model. Long-term memory is a vector store (mem0). ([memory](https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/development/memory/sensory_and_short_term_memory/))
- **Durable calls.** `ctx.durable_execute(fn, *args)` and `durable_execute_async` record a call's outcome in an *action state store* (Kafka or Fluss) and replay it on recovery, optionally with a `reconciler` for a call that was in flight. Without a store, "Actions and external calls may repeat". With one, "The Action State Store cannot commit an external operation and its saved outcome as a single transaction. If the operation finishes but the job fails before its outcome is saved, recovery may execute it again." So tool calls and side effects are at least once at the crash boundary, and exactly once for Flink state and output. ([consistency](https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/operations/consistency/), `RunnerContext.durable_execute` docstring)
- **No timers and no waiting for outside input.** An action cannot sleep, schedule itself or wait for a message. Nothing in `api/` or the operator exposes a timer. A wait of hours is a record in memory that a later input advances, and the clock is a `KeyedProcessFunction` outside the agent.
- **Changelogs do not reach an agent as such.** "The input `Table` must be **insert-only** ... Both `from_table()` and `fromTable()` reject Tables that produce updates or deletes" ([integrate with Flink](https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/development/integrate_with_flink/)). Run: `from_table` on a changelog table fails with `TableException: ... doesn't support consuming update and delete changes`, because it calls `to_data_stream`. The route is `t_env.to_changelog_stream(...)`, which yields `Row`s whose `get_row_kind()` is INSERT, UPDATE_BEFORE, UPDATE_AFTER or DELETE, mapped to plain messages and fed through `from_datastream`. The retraction reaches the agent as data. Nothing relates it to an effect the agent made.

## The route

| | Route from another team's row to an agent | On the other team's database | Between the database and the agent | Code the user owns for routing |
|---|---|---|---|---|
| Flink Agents | The Flink CDC Postgres connector as a Flink SQL table (Debezium and Kafka work too), turned into append messages that name the row kind, fed to an agent keyed by the entity | Logical replication, a publication, a replication slot per table, a replication user | A Flink cluster (JobManager, TaskManagers, checkpoint storage), and Kafka or Fluss for the action state store. Kafka topics for tickets, decisions and approval requests in S2c | `app.py`: 42 lines shared (environment, CDC DDL, Kafka DDL, changelog conversion). S2c adds a 12-line timer function |

`REPLICA IDENTITY FULL` was set in the run so deletes carry whole rows. None of these agents needs more than the key and the row kind from a delete.

Latency, CDC commit to service call: about 0.7 s in the run (one sample per change, timed from before a `docker exec psql` on the same host, so it includes that command's start-up), with 5 s checkpoints. Calls are not gated on checkpoints.

## S2c. React to a chargeback (`s2c_chargeback.py`)

- **LOC:** 147: the agent and its helpers 96, the deadline timer 12, `build` 15, the production job (`main`, Kafka and CDC tables, the upsert sink for requests) 24. Plus `app.py`.
- **Difficulty:** 4. Flink provides every piece, but Flink Agents provides almost none of the scenario: the case is a hand-written state machine in memory, the clock lives outside the agent, and every withdrawal and undo is a branch the author writes.
- **How it works:** One agent keyed by `order_id` receives tickets, reviewer decisions, deadlines and `payment_state` changes in one queue. Short-term memory holds the order's last known `open_chargeback` and one case record per ticket (`new`, `asked`, `held`, `refunded`, `done`, `reversed`). Every message re-runs `advance` for the order's open cases: with a chargeback open, an open request is withdrawn (an output row with `open=False` to an upsert topic keyed by ticket) and the customer is told once. With it clear, the model is asked once (durable), a request is posted again if one is needed, and the refund re-reads the flag before paying out. A chargeback on a refunded case reverses it. The model call, refund, reversal and mails are `durable_execute_async` calls.
- **Concepts (9):** changelog-to-message conversion, a union of four inputs keyed by order, short-term memory as the case record and as the order's flag, a `KeyedProcessFunction` timer, durable calls, the re-read before the refund, the reversal branch, the request as an upsert row withdrawn by a later row, memory TTL as the reversal window.
- **Gaps:**
  - The deadline counts from the ticket's arrival, not from the request: the timer function sits upstream of the agent and cannot see its output without a feedback topic. A topic from the agent back into the timer would fix it, at the cost of a cycle through Kafka.
  - The reversal window is the memory TTL, 120 days after the last write. A case held for a chargeback that never clears is kept until then.
  - Mail is at least once on a crash between the send and the save of its outcome.
  - In I1 a case waits without a model answer until the flag clears. A case that does not need approval has no deadline while held.

## S9. Fan-out whose membership changes (`s9_recall_hold.py`)

- **LOC:** 27. **Difficulty:** 2.
- **How it works:** The changelog of `recalled_orders` feeds an agent keyed by `order_id`. An insert holds the order and mails the customer, a delete releases it. Memory holds `held` and a recall counter that numbers the idempotency keys, so a second recall is held under a new key.
- **Concepts (4):** the changelog conversion, the keyed agent, memory, durable calls. The release is the author's reading of `-D`.
- **Gaps:** No model call is involved, so the agent adds durable calls and nothing else. A Flink user would write the same as a `KeyedProcessFunction`, or as a sink whose upsert is a hold and whose delete is a release.

## S10. An entitlement that tracks a policy (`s10_gold_perk.py`)

- **LOC:** 22. **Difficulty:** 2.
- **How it works:** The changelog of `customers` feeds an agent keyed by customer. Each change compares "gold" with "granted" in memory and grants or revokes once per change of standing.
- **Gap:** The membership year does not end: it would need a timer function like S2c's.

## S3c. Wait for a data condition (not written, reasoned)

The wait is keyed by a tracking number that exists only after the reship, inside the agent. Either a Flink SQL join of `shipments` with the order that holds the tracking number re-keys the status by order, or the agent writes the mapping to a topic that a join reads. The seven-day deadline is a timer function again. A regular join keeps both sides in state, so a delivery that lands before the mapping arrives is emitted when it does: W3 cannot occur. That is about as long as S2c's skeleton and was left out.

## Interleavings

Run means `races/test_flink_agents.py` asserted it on a local mini-cluster. "Run e2e" means it was also observed through a real Postgres replication slot and the CDC connector (scratch job, not in the repository).

| | Flink Agents |
|---|---|
| I1. Opens before the decision | Right. The model is not asked. **Run** |
| I2. Opens while a person is asked, then clears | Right. The request is withdrawn and posted again under the same ticket. The model is asked once. The four hours do not restart. The customer gets "chargeback in progress" and then "refunded". **Run** |
| I3. Opens after the decision, before the refund | Right, by the hand-written re-read. **Run** |
| I4. Opens during the provider call | Refunded, then reversed once. **Run** |
| I5. Opens after the refund | Reversed once. **Run** |
| I6. Opens after the refund and clears at once | Reversed. The agent acts on every transition. **Run** |
| I7. Open, clear, open after the refund | Reversed once. The case closes on the reversal. **Run** |
| I8. Written before the case starts, committed after the refund | Right, late by the pipeline's lag. The commit is a change on the order's queue, and the order's flag is kept whether or not a case exists, so there is no registration to miss. Reasoned, with I5 as the run evidence |
| Decline, and no answer in time | The request is withdrawn and the customer told. **Run**, with a 3 s deadline |
| F1. Members join | One hold each. **Run**, **run e2e** |
| F2. Leaves after its hold | Released once. **Run**, **run e2e** |
| F3. Leaves before its hold is sent | Hold, then release: the delete waits in the key's queue. **Run** |
| F4. Leaves during the hold call | Hold, then release. The same input sequence as F3. Reasoned from F3 and the per-key serialization |
| F5, F7. Recalled again, with an equal row | Held again under a new key, mailed again. **Run**, **run e2e** |
| F6. Deleted and inserted with no time between | Hold, release, hold, and a second mail. **Run**, and **run e2e** with both in one Postgres transaction |
| E1 to E3, E6. Grant, revoke, grant again; three gold periods | Right. **Run**, **run e2e** |
| E4. Gold, standard, gold with no time between | Revoke, then grant. **Run**, and **run e2e** with both updates in one transaction |
| E5. Downgraded during the grant call | Granted, then revoked. The same input sequence as E4. Reasoned |

No crash was injected, and no action state store was configured in the tests, so durable-call replay was not exercised.

## Verification

| What | Status |
|---|---|
| S2c, S9, S10 | **Run**: `races/test_flink_agents.py`, 16 tests, on a PyFlink 2.2.0 mini-cluster. Service stubs are replaced by SQLite recorders through a generated `sitecustomize.py`, because Python actions run in an interpreter the JVM embeds. S9 and S10 go through `changes()` from a changelog table. S2c's inputs are one ordered stream of already-converted messages |
| CDC route | **Run e2e** once, by hand: Postgres 16 with `wal_level=logical`, `cdc_table` + `changes` + the S9 and S10 agents in one job. Not in the test suite |
| `from_table` on a changelog | **Run**: rejected |
| Per-key serialization of runs | **Run** (scratch smoke test) |
| `main()` of each scenario (Kafka tables, upsert sink, action state store) | Import-checked, not run: no Kafka |
| Crash recovery, the action state store, reconcilers | Not run. From the docs |

```
uv run --no-project --python 3.12 --with flink-agents==0.4.0 --with apache-flink==2.2.0 \
    --with pytest pytest comparisons/races/test_flink_agents.py
```

On JDK 21 the job needs `--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED` (for the coroutine scheduler), and the `python` on `PATH` must be the one with `pemja` and `flink-agents`, because the embedded interpreter is started from it. The test sets both.

## Running it

| | Flink Agents |
|---|---|
| Availability | 2. A Flink job with checkpoints and JobManager high availability. A failed TaskManager restarts the job, or its failover region, from the last checkpoint. A keyed job is usually one region, so every key pauses until the restart completes. |
| Footprint | A Flink cluster with checkpoint storage, Kafka or Fluss for the action state store, Flink CDC on a replication slot per table, and Kafka topics for the inputs and outputs that are not tables. |
| Latency per awaited answer | A message through a topic into the key's queue: milliseconds plus the topic. About 0.7 s from a Postgres commit to the call, measured once. A key is blocked while its run makes a slow call. |
| Maturity, ecosystem, UI | Flink is mature, with SQL, connectors and a web UI. Flink Agents is 0.4.0, eight releases in seventeen months, Python 3.10 to 3.12 only, and the 0.x API still moves (`durable_execute`, reconcilers and the required `StreamExecutionEnvironment` are recent). |

## Strengths

1. **The keyed stream is the subscription.** The feed and the case share one ordered queue and one keyed state, so a change cannot fall between a read and a registration (I8, W3): the agent holds the order's flag whether or not a case exists. Retractions are visible, as row kinds.
2. **Durable calls inside a stream.** `durable_execute` with an action state store replays a recorded model call or refund on recovery, and a reconciler can recover one that was in flight. Flink state and output are exactly once.
3. **All of Flink beside the agent.** CDC connectors, joins, SQL, timers in `KeyedProcessFunction` and scale-out by key are a few lines away, and they are what the agent cannot do itself.

## Pains

1. **A changelog is not an agent input, and the undo is the author's.** `from_table` rejects updates. The author converts the changelog to messages, keeps the case state machine in memory, and writes every withdrawal, release and reversal. S2c is 147 lines, about as long as the polling Temporal S2 (145).
2. **No timers and no waiting.** An approval and its deadline are a cross-run state machine. The deadline is a separate operator that cannot see the agent's request without a feedback topic.
3. **Young and fiddly.** Python 3.13 is unsupported, JDK 21 needs a flag, the embedded interpreter is whatever `python` is on `PATH`, memory takes only plain data, and service stubs cannot be patched from the driver process. Side effects are at least once at the crash boundary even with a state store.

## Confluent Streaming Agents

Reasoned from the documentation. Nothing was run: it needs a Confluent Cloud account.

- **What it is.** `CREATE MODEL`, `CREATE TOOL` (a Flink UDF, or an MCP or A2A server through a connection) and `CREATE AGENT ... USING MODEL ... USING PROMPT ... USING TOOLS ... WITH ('max_iterations' = ...)`, or a reflection agent over two sub-agents ([CREATE AGENT](https://docs.confluent.io/cloud/current/flink/reference/statements/create-agent.html), [CREATE TOOL](https://docs.confluent.io/cloud/current/flink/reference/statements/create-tool.html)). It runs per row as `LATERAL TABLE(AI_RUN_AGENT(agent_name, prompt [, request_id] [, system_table] [, invocation_config]))`, returning `ROW<status, response>` ([AI_RUN_AGENT](https://docs.confluent.io/cloud/current/flink/reference/functions/model-inference-functions.html)).
- **Guarantees.** The runtime retries per tool and model, resumes "from the last successful checkpoint", and keeps a session store. The docs ask the user to "Make tools idempotent when possible" and state no exactly-once guarantee for tool calls ([runtime guide](https://docs.confluent.io/cloud/current/ai/streaming-agents/agent-runtime-guide.html)). They do not say what `AI_RUN_AGENT` does with an updating input. `TO_CHANGELOG` turns an updating table into an append-only stream of change events ([changelog conversion](https://docs.confluent.io/cloud/current/flink/reference/functions/changelog-conversion.html)), the same conversion as `changes()` here.
- **S2c and S9.** `AI_RUN_AGENT` is the model decision of one row. It has no case, no approval and no deadline. The revision (hold, withdraw, reverse) would be SQL over its outputs joined with `payment_state`, emitting reversals to a topic a service executes, or a process table function with state and timers, which Flink 2.x offers in Java and which accepts updating input only when opted in ([PTFs](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/table/functions/ptfs/)). Whether Confluent Cloud accepts user-defined PTFs was not checked. A tool called from inside the agent loop is an effect no SQL retraction reaches. S9 needs no agent: `TO_CHANGELOG(recalled_orders)` into a topic of holds and releases.
- **Take.** Confluent Streaming Agents is the model call placed in a SQL pipeline. Reacting to a revised decision is the pipeline's job, written in SQL or Java, and the agent is not told.

## Verdict against mz-agents

Where they match: S9 and S10 end the same in every interleaving run, at similar length (27 and 22 lines against 36 and 25). A keyed stream closes the registration races that a trigger or a wait-for-event leaves open, as mz-agents' read does. Latency from commit to call is under a second in both.

Where they do not: in S2c every revision is a branch the author writes, and the framework does not relate an effect to the data that justified it. Flink delivers the retraction, the author interprets it, and nothing withdraws a refund still in a settle window. The agent acts on every transition (I6, F6, E4) where mz-agents acts on the value that survives the settle window. Waits are memory records plus an operator outside the agent, because an action cannot wait. A stream agent is a durable reaction per event, not a durable decision per case: it matches mz-agents when the effect is a function of the current row, and it costs a hand-built state machine when the effect depends on a multi-step decision that a later change revises.

## Doc URLs

- Flink Agents 0.4: [integrate with Flink](https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/development/integrate_with_flink/), [actions](https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/development/create-agent/actions/), [short-term memory](https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/development/memory/sensory_and_short_term_memory/), [consistency](https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/operations/consistency/), [setup](https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/get-started/setup/), [ReAct agent](https://nightlies.apache.org/flink/flink-agents-docs-release-0.4/docs/development/react_agent/)
- [Flink CDC Postgres connector](https://nightlies.apache.org/flink/flink-cdc-docs-stable/docs/connectors/flink-sources/postgres-cdc/), [Flink process table functions](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/table/functions/ptfs/)
- Confluent: [CREATE AGENT](https://docs.confluent.io/cloud/current/flink/reference/statements/create-agent.html), [CREATE TOOL](https://docs.confluent.io/cloud/current/flink/reference/statements/create-tool.html), [AI_RUN_AGENT](https://docs.confluent.io/cloud/current/flink/reference/functions/model-inference-functions.html), [runtime guide](https://docs.confluent.io/cloud/current/ai/streaming-agents/agent-runtime-guide.html), [changelog conversion](https://docs.confluent.io/cloud/current/flink/reference/functions/changelog-conversion.html)
