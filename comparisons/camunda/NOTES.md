# Camunda 8 (Zeebe) notes

Built against Camunda 8.10.11 (the `camunda/camunda` orchestration cluster image: Zeebe broker and gateway, Operate, Tasklist and the REST API in one process) and the official Python SDK `camunda-orchestration-sdk` 10.2.2.

## Which client, and why

`camunda-orchestration-sdk` is Camunda's own Python client for the Orchestration Cluster REST API (https://pypi.org/project/camunda-orchestration-sdk/). Its major version tracks the server minor, so 10.x is the type surface of 8.10. It has typed models for every endpoint and async job workers. `pyzeebe` 4.7.0 is a community gRPC client (https://github.com/camunda-community-hub/pyzeebe). It is more terse, but it is not Camunda's, and it lacks the 8.8+ REST surface used here: user task search and completion, batch migration and clock control. The SDK is chatty (`ProcessCreationById(..., variables=ProcessInstanceCreationInstructionBaseVariables.from_dict(...))`). Its first stable release was 8.9, so it is months old.

## What the code is

The process is BPMN, not Python. Each scenario has a `.bpmn` file, the process, and a `.py` file with the job handlers its service tasks need and the calls the surrounding application makes. `jobs.py` holds the handlers several scenarios share and the `job(...)` registry. `worker.py` deploys the BPMN files and opens one job worker per job type. The registry is 8 lines of convenience. The SDK registers one handler per `create_job_worker` call, and `pyzeebe` has the same thing as a decorator.

A job runs at least once. If a worker dies after the effect and before the completion, the job times out and runs again. A job that outlives its timeout runs twice, and moving the test clock past a running job's timeout caused exactly that (`test_s1_approved_and_timed_out`). Every effect is therefore a read or takes an idempotency key that the BPMN computes in an input mapping. Email is at least once, as in Temporal, Restate and DBOS.

**How lines are counted.**
- **Python:** imports, blank lines, comments and docstrings excluded, as for the other frameworks (an AST and tokenizer count). Shared wiring: `jobs.py` 41, `worker.py` 20.
- **BPMN:** non-blank lines of the XML, excluding the XML declaration and comments. The files are hand-written without diagram interchange (BPMNDI), so the counts would be roughly double for a Modeler file, where the diagram coordinates are written for you. A Modeler user does not type this XML, so element counts are also given, as flow nodes (tasks, subprocesses, events, gateways) and sequence flows. Without BPMNDI the files deploy and run, but Operate and the Modeler show no diagram.

Setup outside the code:
- **Running here:** the orchestration cluster (one container) and a secondary store, with H2 in memory for the runs.
- **In production:** Elasticsearch, OpenSearch or a supported RDBMS, or Camunda SaaS.
- **S2c and S3c additionally:** the connectors runtime (a separate service), Kafka, Debezium, and logical replication on the source database.

## S1. Refund with approval

- **LOC:** Python 21 (start, reviewer queue, decide). BPMN 86 lines: 14 flow nodes (8 tasks, 3 events, 3 gateways) and 16 flows.
- **Difficulty:** 1. Every requirement is a modelling element. The approval is a Camunda user task with a candidate group and a due date, and a 4-hour interrupting timer boundary turns no answer into a decline.
- **How it works:** One instance per ticket, with the ticket ID as business ID. Service tasks load, ask the model, read the limit, refund and email. Each result is a process variable when the job completes, so nothing completed runs again. The refund key is the input mapping `"refund:" + ticket.ticket_id`. The reviewer's queue is the user task search (or Tasklist). The answer is `complete_user_task` with `approved`.
- **Gaps and workarounds:**
  - The task search reads secondary storage, which the exporter fills shortly after the broker commits, so the queue lags slightly.
  - Completing a task that the timer has withdrawn is rejected by the broker.
  - Business-ID uniqueness (one active instance per ticket) must be switched on in the cluster configuration (https://docs.camunda.io/docs/components/concepts/process-instance-creation/).
- **Mid-flight change cost:** Low for code and new cases, operational for waiting ones.
  - Job handlers can change freely: Zeebe does not replay them, so there are no determinism rules.
  - A changed BPMN is a new version. New instances take it, and running instances stay on their version (https://docs.camunda.io/docs/components/best-practices/operations/versioning-process-definitions/).
  - Moving the waiting cases is migration, which is S8.

## S2. React to a chargeback (polling)

- **LOC:** Python 14. BPMN 203 lines: 40 flow nodes (12 tasks, 4 subprocesses, 17 events, 7 gateways) and 40 flows.
- **Difficulty:** 3. The reaction is in the model, using conditional events (https://docs.camunda.io/docs/components/modeler/bpmn/conditional-events/), which re-evaluate when a variable they reference changes:
  - An interrupting conditional boundary on the approval subprocess withdraws the user task when `chargeback_open` becomes true.
  - A conditional catch ends the hold when the flag becomes false.
  - A conditional catch in a 60-day watch after the refund starts the reversal.

  The author still writes, as model elements, the six things the other frameworks write as code: the reaction, the re-read before paying, the withdrawal, the hold and resume bookkeeping, the watch after the refund, and the reversal.
- **How the change arrives:** A non-interrupting timer-cycle event subprocess (`R/PT15S`) runs `read-chargeback` and writes the variable. Latency is up to 15 s plus a job round trip.
- **Gaps and workarounds:**
  - Zeebe cannot read another team's table, so it polls. Each tick is a timer, an event subprocess, a job and a variable update, all written to the log and exported to history. That is about 5,760 jobs a day for every open case, 60 days of watching included.
  - The refund task sits outside the interruptible subprocess, because an interrupting boundary cancels a running job but not the provider call it already made. The refund would be issued while the process believed it was not.
  - The refund job re-reads the flag and throws the BPMN error `CHARGEBACK_OPEN`. The error boundary sets `chargeback_open = true` with an output mapping. The first version passed the value as error variables, which stay local to the boundary event. With a lagging feed the hold's catch then saw `false` and fired at once, and the case looped refund, hold, resume at engine speed until cancelled. `test_i3` found it. Nothing in the modelling warns of such a loop.
  - A chargeback that opens during the refund call is seen when the watch's conditional catch is entered, because conditional events are evaluated on entry.
  - A flag that opens and clears between two polls is never seen.

## S2c. React to a chargeback (change data capture)

- **LOC:** Python 9, the refund job of `s2_chargeback.py`. Nothing else is new. BPMN 220 lines: the S2 model with the poller replaced by a message event subprocess, 27 lines added and 10 removed. 14 of the added lines are the Kafka connector's properties.
- **Route:** Debezium writes `payment_state` changes to Kafka. The Kafka inbound connector, set on the event subprocess's message start event through the element template `io.camunda.connectors.inbound.KafkaMessageStart.v1`, consumes the topic and correlates each change, with the order as correlation key and `{chargeback_open: ...}` as the result expression (https://docs.camunda.io/docs/components/connectors/out-of-the-box-connectors/kafka/, https://docs.camunda.io/docs/components/connectors/use-connectors/inbound/). The connector is configuration in the BPMN, so there is no routing code. Its property names are taken from the template file in `camunda/connectors`. The connectors runtime, Kafka and Debezium were not run: the tests publish the message the connector would.
- **TTL 0, on purpose:**
  - The subscription opens when the instance starts, before `load` reads the flag, so a change after the read is always correlated, and nothing needs buffering.
  - A buffered change of the order from before the ticket would otherwise leak into the new case.
- **Gap: message cardinality.** "A message is correlated only once to a process (based on the BPMN process ID), across all versions of this process" (https://docs.camunda.io/docs/components/concepts/messages/#message-cardinality).
  - With two open tickets on one order, a chargeback reaches one of them, and the other keeps waiting. Run: `test_two_tickets_on_one_order_hear_one_change`.
  - The connector publishes one message per change, so the fix is a hand-written consumer that finds the order's open cases (a search over eventually consistent secondary storage) and publishes once per ticket key, or a different process ID per ticket.
  - Temporal's `RowWatch` exists for the same fan-out. Here it is a gap Zeebe adds, because the obvious key, the order, is wrong.
- **Interleavings:** see the table under "Verification".

## S3. Wait for a data condition (polling)

- **LOC:** Python 19 (the `reship` and `check-delivered` jobs and the start call, shared with S3c). BPMN 61 lines: 13 flow nodes (4 tasks, 1 subprocess, 6 events, 2 gateways) and 12 flows.
- **Difficulty:** 2. A read, a gateway and a 15-minute timer loop inside a subprocess, whose 7-day timer boundary is the deadline.
- **Cost per waiting case:** one timer, and every 15 minutes one job and one read, about 670 over 7 days. Zeebe keeps only the current state of an instance, so the loop does not grow the broker's state, but each iteration is about ten log records, exported to history. Latency is up to 15 minutes.

## S3c. Wait for a data condition (change data capture)

- **LOC:** Python 15 (the `reship` job and the start call). BPMN 67 lines: 8 flow nodes (3 tasks, 4 events, 1 gateway) and 8 flows, of which 13 lines are connector properties.
- **Difficulty:** 1. An event-based gateway races the delivery message against a 7-day timer.
- **How it works:** The Kafka connector, through template `KafkaIntermediate.v1`, publishes `shipment_delivered` for rows whose status is `delivered`. The tracking number is the correlation key and the message ID, and the TTL is 7 days.
  - A subscription polls the buffer when it opens (https://docs.camunda.io/docs/components/concepts/messages/#message-buffering), so a delivery recorded before the gateway is reached is still seen, with no read of the table and no registration race.
  - A waiting case costs one message subscription and one timer.

## S4. Shared child work and deduplicated effects

- **LOC:** Python 31. BPMN 179 lines, two processes: 31 flow nodes (10 tasks, 1 subprocess, 14 events, 6 gateways) and 33 flows.
- **Difficulty:** 3. Sharing comes from documented message semantics, but three of them must be combined, and the author must know a fourth to avoid a trap.
- **How it works:**
  - A ticket over $200 publishes `fraud_review_requested`, with the customer as correlation key and the ticket ID as message ID.
  - The review process starts on that message. "A message is not correlated to a message start subscription if an instance of the process is active and was created by a message with the same correlation key" (messages page), so while a review of that customer runs, a second request goes to the review's non-interrupting event subprocess instead.
  - That subprocess waits on a conditional catch `fraud_verdict != null`, which fires at once if the verdict is known, and answers.
  - Every requester gets its own `fraud_verdict` message keyed by its ticket. One message keyed by customer would reach only one ticket, because of the cardinality rule above.
  - The review stays active for 24 hours to serve later tickets, as in DBOS. Run: `test_s4_...`, three tickets of one customer, one review.
- **Gaps and workarounds:**
  - Zeebe deduplicates no effect across instances. The refund key `refund:{order}:{amount}` relies on the provider's 24-hour window, as in Temporal.
  - Business-ID uniqueness guards only active instances, and a refund instance would complete in milliseconds, so it guards nothing here.
  - A verdict that does not arrive in an hour fails closed.

## S5. An agent loop with tools

- **LOC:** Python 30. BPMN 72 lines: 13 flow nodes (6 tasks, 4 events, 3 gateways) and 14 flows.
- **Difficulty:** 2.
- **How it works:**
  - One instance per conversation. The first message starts it, and while it is active the start event ignores messages with that key.
  - The loop ends at an event-based gateway that waits for the next `user_message` (keyed by conversation) or 7 days idle.
  - A message that arrives while the instance is busy waits in the buffer (TTL one day), and the catch takes it first published first when it opens. Messages of one conversation therefore run one at a time and in order, with no queue code.
  - A redelivered message with the same ID is rejected as `ALREADY_EXISTS` (409) while the first is buffered. `on_user_message` treats that as success.
  - The 8-turn bound is a counter in FEEL. Each model call and tool call is a job, so completed ones are not repeated.
  - Run: `test_s5_...`, with a tool turn, a message queued while busy, and a redelivery.
- **Gaps and workarounds:**
  - The history is one variable, updated each turn. Zeebe has no history replay, so it needs no continue-as-new, but the variable is bounded by the broker's maximum message size (4 MB by default) and every update is exported to history.
  - A long conversation needs external storage.
  - Camunda 8.8+ also offers agentic orchestration (the AI Agent connector with an ad-hoc subprocess of tools, https://docs.camunda.io/docs/components/modeler/bpmn/ad-hoc-subprocesses/). It is not used, because the scenario calls the shared `llm.chat` stub.

## S6. Paginated accumulation

- **LOC:** Python 19. BPMN 29 lines: 5 flow nodes (2 tasks, 2 events, 2 gateways) and 6 flows.
- **Difficulty:** 1.
- **How it works:** A loop of one job per page. The job returns the next cursor and the running per-currency totals. A crash on page 150 resumes with page 150's job. The statement body is a FEEL expression over the totals.
- **Measured:** With the SDK's job worker, 200 pages took 203 s, about 1 s per page. That is the SDK, not the engine: its poll loop sleeps a fixed second after every poll, even one that returned jobs (`poll_loop` in `camunda_orchestration_sdk/runtime/job_worker.py`, 10.2.2), so every sequential step waits for the next poll. The same process driven by a tight activate-and-complete loop over REST took 3.1 s, 15 ms per page, on the local container. Each page is about ten records in the log and in history.
- **Gaps:** A business ID with uniqueness enabled stops a duplicate request while one runs, not after.

## S7. Saga across three bookings

- **LOC:** Python 15. BPMN 82 lines: 19 flow nodes (8 tasks, 1 subprocess, 10 events) and 10 flows, plus 3 associations.
- **Difficulty:** 1. Compensation is BPMN's own mechanism: a compensation boundary on each booking with a cancel task as handler, and an error event subprocess on `BOOKING_FAILED`.
- **The one subtlety:** A plain compensation throw runs all handlers "at once without any specific order" (https://docs.camunda.io/docs/components/modeler/bpmn/compensation-events/). Reverse order therefore needs three throws, each naming one activity with `activityRef`, newest first. A throw for an activity that never completed does nothing. Run: `test_s7_...`, which cancels hotel and then flight, and mails once.
- **Gaps:** A booking whose outcome is unknown has no reference to cancel, as in every framework.

## S8. The code changes while 1,000 cases wait

- **LOC:** Python 32 (the tier job and the operator's `roll_out`). BPMN 108 lines, the full version 2 of `s1_refund`, which is 25 lines added to S1 and 3 changed. Elements added:
  - one service task (`tier`) and a changed gateway condition, for new cases;
  - one interrupting conditional boundary on the approval (`now_under_limit`), one signal event subprocess (`recheck`, a signal start and a service task), and one signal definition, for waiting cases.
- **Difficulty:** 2.
- **What the author writes beyond the rule:** the signal event subprocess that loads the tier, and the conditional boundary that restates the rule, so the rule appears twice, at the gateway and at the boundary. No patch, no replay guard and no reconstructed deadline.
- **What the operator runs:** three steps, in this order.
  1. Deploy version 2.
  2. Migrate every active instance of version 1 with a mapping plan that maps each element to itself, the approval's timer boundary included (`migrate_process_instances_batch_operation`, or Operate's Migrate dialog). Then wait until the batch operation completes.
     - A mapped timer keeps its due date. A task migrated without its boundary gets a new timer of the full four hours (https://docs.camunda.io/docs/components/concepts/process-instance-migration/).
     - Migration keeps variables, the user task and its key, and opens the subscriptions the target adds: the signal subprocess and the conditional boundary.
     - It does not re-evaluate expressions or recreate jobs, so the model is not asked again.
  3. Broadcast the signal `tier_rule_changed`.
     - Each case loads its customer's tier.
     - In a gold case now under the limit, the conditional boundary withdraws the user task (the reviewer's later answer is rejected) and goes to the refund.
     - Every other case keeps waiting on the same task, and its deadline does not restart.
     - A signal sent before step 2 completes misses the cases still on version 1, which have no subscription.
- **Run:** `test_s8_rule_change_reaches_waiting_cases`, three waiting cases, rolled out three hours into their wait. The batch migrated 3 with 0 failures.
  - The gold case under the new limit refunded once.
  - The other two kept the same user task key and declined at the original four-hour mark (the clock was moved one more hour).
  - Each case asked the model once.
- **Preview:** Operate's migration dialog shows the mapping and how many instances will move (https://docs.camunda.io/docs/components/operate/userguide/process-instance-migration/). It does not show what they will decide on version 2. The documentation recommends rehearsing on a non-production cluster or with Camunda Process Test. Migration validates the plan and is atomic per instance, but there is no dry run.
- **Alternatives:**
  - Process instance modification (https://docs.camunda.io/docs/components/concepts/process-instance-modification/) can move one case's token from the approval to the refund. But the operator would compute the rule outside the process for each case, and the docs reserve modification for repairs.
  - Leaving version 1 cases to drain does not meet the scenario.
- **Found while testing:** Batch operations are scheduled on the engine clock. Under a pinned clock they stay `CREATED` until the clock moves, and after the clock was moved back they never started.

## Strengths

1. **Waiting and reacting are model elements.** User tasks with due dates, timer boundaries, event-based gateways, message buffering with TTL, and conditional events that re-evaluate on variable changes and can interrupt what they guard. S2's whole reaction and S3c's wait involve no Python.
2. **Code changes carry no determinism burden, and migration is real.** Workers are stateless and not replayed. A running instance can be moved to new BPMN with a mapping that keeps its timers, tasks and variables, in one batch.
3. **Built-in human work and operations.** Tasklist, Operate (incidents, retries, migration and modification in a UI), and compensation and error events. S1 and S7 are a picture of the requirement.

## Pains

1. **Messages correlate once per process ID.** One change cannot reach two waiting cases of the same process with the same key. That broke the obvious S2c design (key by order) and forced per-ticket verdict messages in S4. Messages are also fire-and-forget: a TTL-0 message with no subscription is dropped silently.
2. **Two languages, a lot of XML, and a young Python SDK.** The behavior lives in BPMN and FEEL, with job handlers in Python, so a reader holds both. Hand-written BPMN is 3 to 15 times the Python here, and without the Modeler it has sharp edges: event-based gateways need explicit `<outgoing>` children, IDs are global across processes in a file, and associations must come last. The official Python SDK is new and verbose. Its worker sleeps a second between polls (S6: 1 s per sequential job against the engine's 15 ms), and a stopped worker's open long polls take the next jobs, which then wait out their job timeout.
3. **No reading other teams' data, and a heavy stack for it.** Polling is a timer loop that writes history every tick. The documented push route is Debezium, Kafka and the connectors runtime, a separate service beside a cluster that already needs secondary storage. Production self-managed use needs an Enterprise license from 8.6 on (https://docs.camunda.io/docs/reference/licenses/).

## Verification

| | |
|---|---|
| Server | `camunda/camunda:8.10.11`, one container, H2 in memory as secondary storage, API unprotected, engine clock control on. Up in about 20 s, 870 MiB resident, image 1.24 GB. |
| Client | `camunda-orchestration-sdk` 10.2.2 (Python 3.13) |
| Run | `comparisons/races/test_camunda.py`: 19 tests, all passing on a fresh container (about 5 minutes, 200 s of it S6). S1 to S8 against stubbed services, and S2c and S3c interleavings, with job workers in the test process. Long waits skipped by pinning and moving the engine clock. |
| Not run | The connectors runtime, Kafka and Debezium: the tests publish the message the Kafka connector would (same name, key, TTL and variables). Crashes of workers or brokers. |
| Reasoned | I8, W3 and W5 (below). The Kafka element-template property names (from the template files, not deployed to a connectors runtime). Production HA. |

How to run: start the container as the test's docstring says, then `CAMUNDA_REST_ADDRESS=http://localhost:26080/v2 uv run --with camunda-orchestration-sdk==10.2.2 --with pytest pytest comparisons/races/test_camunda.py`. Use a fresh container per session: the test leaves the engine clock pinned in the future.

### Interleavings (REACTIVITY.md)

| | Camunda (S2c / S3c) |
|---|---|
| I1. Opens before the decision | Right. The model is not asked. **Run** |
| I2. Opens while a person is asked, then clears | Right. The task is withdrawn, so the reviewer's answer is rejected. On clear, a new task with a new four hours (as Temporal). The model is not asked again. **Run** |
| I3. Opens after the decision, before the refund, feed lagging | Right, by the hand-written re-read in the refund job. **Run** |
| I4. Opens during the provider call | Refunded, then reversed once: the watch's conditional catch sees the flag when entered. **Run** |
| I5. Opens after the refund | Reversed once. **Run** |
| I6. Opens and clears at once after the refund | Reversed, as Temporal. Each message is processed in turn, and the first sets the flag, which fires the catch before the second arrives. **Run** |
| I7. Open, clear, open after the refund | Reversed once. **Run** |
| I8. Written before the case starts, committed after the refund | Right, late by the pipeline's lag: the event follows the commit, and the watch is open for 60 days. Reasoned, with I5 as the run evidence |
| Two tickets on one order | **Only one hears the change.** The other keeps its approval open with a chargeback open. **Run** |
| W1. Delivered before the wait starts | Right, from the message buffer. **Run** |
| W2. Delivered during the wait | Right. **Run** |
| W3. Delivered between check and registration | Cannot occur. There is no check, and the TTL buffer covers the time before the subscription. Reasoned, with W1 as evidence |
| W4. Never delivered | Apology at 7 days. **Run** |
| W5. Delivered, then corrected before the mail | Survey sent (stale). Reasoned |
| W6. Delivered then lost, back to back | Survey sent, as Temporal. The connector's activation condition publishes only `delivered`. **Run** |

### Infrastructure (REACTIVITY.md section 2)

| | On the other team's database | Between the database and the workflows | Code the user owns for routing |
|---|---|---|---|
| Camunda | Logical replication, a replication user | Debezium on Kafka Connect, a Kafka topic per table, and the Camunda connectors runtime with the Kafka inbound connector | None in Python. About 14 lines of connector properties per subscribing event in the BPMN, set through an element template. A fan-out to several cases with one key would be a hand-written consumer. |

### Running it (COMPARISON.md scale)

| | Camunda |
|---|---|
| Availability | 1. Zeebe partitions are replicated with Raft across brokers, gateways are stateless, and any number of workers take any job (https://docs.camunda.io/docs/components/zeebe/technical-concepts/clustering/). SaaS is available. Self-managed production needs an Enterprise license. |
| Footprint | an orchestration cluster (brokers and gateways, with Operate and Tasklist), secondary storage (Elasticsearch, OpenSearch or an RDBMS), a connectors runtime for inbound connectors, and workers |
| Latency per awaited answer | a gateway and broker round trip plus job activation. Measured locally: 15 ms per sequential job over REST, about 1 s with the Python SDK's worker, which sleeps a second between polls (S6). The reviewer's queue reads exported data, slightly behind. |
| Maturity, ecosystem, UI | broad: BPMN and DMN standards, Modeler, Operate, Tasklist, Optimize, SaaS, and official Java, Node and Python SDKs (the Python one new) |

## Contradictions with COMPARISON.md and REACTIVITY.md

- REACTIVITY section 8 cites Camunda 8 conditional events as "re-evaluate on variable changes and can cancel the attached activity". Confirmed in 8.10 and run here (S2, S2c). They react to process variables, not to another team's table, so a feed must still set the variable.
- COMPARISON says "None previews the effect on the waiting cases" of the established frameworks. That holds for Camunda: Operate previews the migration mapping and count, not decisions.
- COMPARISON says the three established frameworks need "a patch or new deployment for new cases, and a hand-written path to push the rule into waiting ones". Camunda needs a new version and a push too (migration and a signal), but no determinism rules, and migration keeps the deadline when the timer is mapped. It belongs between the replay frameworks and mz-agents' `rollout plan/apply`.
