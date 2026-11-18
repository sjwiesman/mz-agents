# Which workloads does reacting to data simplify, and by how much?

mz-agents re-runs a workflow body when data it read changes. The paper claims this as the system's distinguishing property. This document tests the claim on program simplicity and on correctness under races. It does not measure latency, throughput, storage or footprint.

The short answer is at the end, under "Summary".

## How to read this

- **Run** means a test executed and asserted the outcome. **Reasoned** means the outcome was derived from the code and the linked documentation, and nothing executed.
- Every framework may use its best documented route from another team's table to a workflow. The infrastructure that route needs is listed for every framework, mz-agents included.
- Lines of code are counted one way for every file: no imports, blank lines, comments or docstrings. SQL in a string constant counts. The counts therefore differ from the older table in `COMPARISON.md`.
- "Concepts" are the framework mechanisms a correct implementation uses. They are listed by name, so a reader can disagree with the count.

| Framework | Version | Reactive scenarios | Status |
|---|---|---|---|
| mz-agents | this repository | S2, S3, S9, S10 | Run: `tests/examples/test_reactivity*.py` and `test_comparisons.py`, on the engine and runtime against a local Materialize. Source rows are written with `INSERT` and `UPDATE` into Materialize tables. No Postgres source was created, so the change-data-capture hop itself is not run. |
| Temporal | `temporalio` 1.36.0 | S2c, S3c, S9, S10 | Run: `races/test_temporal.py`, on the time-skipping test server. The test calls the consumer's function where Kafka would. Debezium and Kafka are not run. |
| DBOS | `dbos` 3.5.0 | S2c, S3c, S9, S10 | Run: `races/test_dbos.py`, on Postgres 16 with the real triggers, `dbos.send_message` and `dbos.enqueue_workflow`. |
| Restate | `restate-sdk` 1.5.1 | S2c, S3c | Reasoned. Import-checked, and the service set builds. No server or Kafka was run. |
| Inngest | `inngest` 0.5.20 | S2c, S3c | Reasoned. Import-checked. No dev server was run, and the shape of the Neon event payload is assumed. |

Service calls are stubs or recorders in every run. A crash of a worker or of the runtime is not part of any interleaving here.

## 1. Taxonomy: how a workload depends on changing data

| Class | Example | What a reactive engine removes | What a non-reactive engine hand-writes | Scenario |
|---|---|---|---|---|
| A. A decision revised mid-flight | A refund that must stop, or be reversed, when a chargeback opens | The change feed's routing, the handler, the re-check before acting, the cancellation of pending requests, the compensation branch and the watch after the effect | All six. See section 3 | S2, S2c |
| B. A wait on a data condition | Mail a survey when a shipment is delivered | The registration of the wait and the race between registering and the change | A feed route, a wake-up, and a read before or after the wait to close the registration race | S3, S3c |
| C. Shared work, deduplicated across cases | One fraud review per customer, one refund per order | Nothing reactive. This is identity, not reaction | Keyed state (Restate, DBOS) or a get-or-create activity (Temporal) | S4 |
| D. Fan-out whose membership changes | Hold every order while it is on a recall list | The start of a case per member, the stop when a member leaves, and the undo of what the member did | A feed route that starts and signals one workflow per member, and a reconcile loop in it | S9 |
| E. A long-lived entitlement that tracks a policy | A perk granted while a customer is gold | The feed route and the reconcile loop | An entity workflow that reconciles "granted" with "entitled" | S10 |
| F. An agent loop with fast tool turns | A chat assistant | Nothing. Reads of other teams' data are incidental | Nothing extra | S5 |
| G. A pipeline with no external reads | Pagination, a saga | Nothing | Nothing extra | S6, S7 |
| H. A decision that must not be revised | A quote honoured at the price first read | Nothing. Reaction is the hazard here | Nothing. A recorded step result is the default | discussed in section 6 |

What each competitor documents for classes A, B, D and E:

| Framework | Route from another team's row to a workflow | Source |
|---|---|---|
| Temporal | None built in. A consumer sends Signals. Signal-With-Start reaches a workflow whether or not it runs. "The typically approach is to have a Kafka consumer that dispatches signals to workflows" is a forum answer, not documentation. No official sample was found. | https://docs.temporal.io/sending-messages , https://community.temporal.io/t/listening-to-event-streams-in-a-workflow/10677/2 |
| Restate | A Kafka subscription invokes a handler per record. For a Virtual Object the record key is the object key, and events arrive "in the order in which they arrived on the topic partition". The page states no exactly-once guarantee. | https://docs.restate.dev/services/invocation/kafka |
| DBOS | `dbos.send_message` and `dbos.enqueue_workflow` are PL/pgSQL functions "that you can call from stored procedures or triggers", only "from code running in the same database". Python also has `@DBOS.kafka_consumer`. No Python change-data-capture receiver is documented. | https://docs.dbos.dev/explanations/system-tables , https://docs.dbos.dev/python/tutorials/kafka-integration |
| Inngest | The Neon integration turns row changes into events (`db/<table>.<operation>` in the Neon guide). It needs logical replication, supports one database connection per account, and only the production environment. No equivalent for other Postgres hosts was found. `cancel=` cancels a run on a matching event, between steps. `wait_for_event` waits for one. | https://www.inngest.com/docs/features/events-triggers/neon , https://neon.com/docs/guides/logical-replication-inngest , https://www.inngest.com/docs/features/inngest-functions/cancellation/cancel-on-events , https://www.inngest.com/docs/reference/python/steps/wait-for-event |
| mz-agents | A Materialize Postgres source. "Before creating a PostgreSQL source, you must set up logical replication in the upstream database", with a publication. | https://materialize.com/docs/sql/create-source/postgres/ |

## 2. Infrastructure, counted the same way

What must exist before the first reactive workflow runs, beyond the framework's own server and workers.

| | On the other team's database | Between the database and the workflows | Code the user owns for routing |
|---|---|---|---|
| mz-agents | Logical replication, a publication, a replication user | A Materialize cluster with a Postgres source per database | None. A `view(...)` declaration per relation |
| Temporal | Logical replication, a replication user | Debezium on Kafka Connect, a Kafka topic per table, a consumer process | `temporal/cdc_bridge.py`: 75 lines, written once and shared by S2c, S3c and S10. S9 adds 9 |
| Restate | Logical replication, a replication user | Debezium on Kafka Connect, a Kafka topic per table, one subscription per topic | A feed object per table: 14 to 17 lines each |
| DBOS | A trigger per table, and the DBOS system tables in the same database | Nothing | The trigger: 11 to 18 lines of SQL per table |
| Inngest | Logical replication. The database must be hosted on Neon | Nothing the user runs | None for delivery. An application table to correlate runs (S2c) |

Three points a reviewer should hold on to:

1. mz-agents is not free of infrastructure. It asks the other team for the same grant Debezium does, and it runs a cluster where the others run a connector and a topic.
2. The DBOS trigger runs inside the other team's write transaction. `dbos.send_message` raises when its destination does not exist (read from the function's source in `dbos` 3.5.0, `_migration.py`). An error in the trigger aborts the payments team's write. The triggers here select only existing workflows.
3. Inngest's route has the least to run and the narrowest reach: one hosting provider, one connection, production only.

## 3. Class A: a decision revised mid-flight (S2, S2c)

### Size

| | Lines | Mechanisms the author uses |
|---|---|---|
| mz-agents | 23, plus 10 in `s1_refund.py` for the reversal action and `undo=` | 6: a view read is a premise. `keep_open`. Returning withdraws what the run omits, waiting holds it. A step is fixed once it returns. `undo=` with `EffectUndoneError`. The settle window |
| Temporal | 117, plus the 75-line bridge | 8: a signal handler. `wait_condition` over approval and flag. The `RowWatch` workflow with Signal-With-Start. A subscribe activity that holds a client. A re-read of the flag in the refund activity. A watch window after the refund with a reversal branch. A search attribute and an update validator to withdraw the request. Continue-as-new for the watch |
| DBOS | 120: the 89-line workflow of S2, and 31 for the trigger and wiring | 7: the trigger. A workflow ID that carries the order, for routing. One mailbox topic for approvals and changes. A recorded clock to rebuild the deadline. The re-read before the refund. A watch loop after the refund with its own re-read. Attributes that hide the request |
| Restate | 168 | 8: the subscription. A feed object. A watch object per ticket. Numbered promises, because a promise resolves once and the flag flips more than once. `select` over promise and timer. The re-read. A reversal owned by the watch. Subscribe and unsubscribe |
| Inngest | 98, in four functions | 8: the Neon events. A `cancel=` expression. A cleanup function on `inngest/function.cancelled`. A restart function. An application table for correlation. The re-read before and after the refund. An idempotency key per attempt. `wait_for_event` |

For reference, the polling versions of S2 are 145 (Temporal), 127 (DBOS) and 155 (Restate). A change feed shortens Temporal's by 28 lines and lengthens Restate's by 13. The bulk of S2 in every other framework is not the feed. It is the six things the reactive body does not write: the handler, the re-check, the withdrawal of the approval, the compensation branch, the watch after the refund, and the bookkeeping to resume after the flag clears.

### Interleavings

`open` is `payment_state.open_chargeback`. "Right" is the outcome S2 asks for.

| | mz-agents | Temporal | DBOS | Restate | Inngest |
|---|---|---|---|---|---|
| I1. Opens before the decision | Right. The model is not asked. **Run** | Right. **Run** | Right. **Run** | Right. Reasoned | Right, by a read in the first step. Reasoned |
| I2. Opens while a person is asked, then clears | Right. The request leaves the queue and returns with the same identity. The model is not asked again. An answer given in between is kept. **Run** | Right. **Run** | Right. **Run** | Right. Reasoned | Restarts. The cancelled run is gone, so the model and the reviewer are asked again and the four hours restart. Reasoned |
| I3. Opens after the decision, before the refund is sent | Right. A change that commits inside the refund's settle window withdraws it and the provider is never called. One that commits after the window is I4. **Run** | Right, by the hand-written re-read, with the change event delayed. **Run** | Right, by the hand-written re-read. **Run** | Right, by the re-read. Reasoned | Right, by the re-read. Reasoned |
| I4. Opens during the provider call | Refunded, then reversed once. **Run** | Refunded, then reversed once. **Run** | Refunded, then reversed once. **Run** | Refunded, then reversed. Reasoned | Refunded, then reversed inside the same step by a second re-read. Reasoned |
| I5. Opens after the refund | Reversed once. **Run** | Reversed once. **Run** | Reversed once. **Run** | Reversed. Reasoned | Reversed by the third function. Reasoned |
| I6. Opens after the refund and clears at once | Not reversed. A flap shorter than the reversal's 30 second settle window sends nothing. **Run** | Reversed, in every run. The workflow acts on the first signal. **Run** | Not reversed, by a hand-written re-read before the reversal. **Run** | Reversed. Reasoned | Reversed. Reasoned |
| I7. Several changes with no time between | After the refund, open, clear, open: reversed once. During the approval, open, clear: one request, one refund, one mail. **Run** | Not run | Not run | Not run | Not run |
| I8. The payments transaction writes the flag before the workflow starts and commits after the refund | Cannot occur as a miss: the body reads committed data, and the commit is a change that re-runs it. Reasoned, with I5 as the run evidence | Right, late by the pipeline's lag. The event follows the commit. Reasoned | **Missed.** The trigger found no workflow, the workflow read the old value twice, and the refund stands with a chargeback open. **Run** | Right, late by the pipeline's lag. Reasoned | Not analysed |

Findings:

- With a careful author, every framework reaches the right outcome in I1 to I5. The difference is who supplies the correctness. In mz-agents the engine does. In the others it is the re-read before the refund, written by hand in all four, and the watch after the refund.
- **I8 is the one stale effect found by running S2c.** It is a property of the trigger route, not of DBOS workflows: a trigger sees workflows that exist when it fires, and a workflow sees rows committed when it reads. A transaction that spans both is seen by neither. It needs a payments transaction that stays open across the model call. One more read after the refund closes it, and nothing in the framework prompts the author to add it.
- **I6 splits the frameworks, and the scenario does not say who is right.** S2 says a chargeback that opens after the refund reverses it. Read literally, Temporal, Restate and Inngest comply and mz-agents does not. mz-agents acts on the value that survives the settle window. A design that must act on every transition should not use it.
- **Inngest's `cancel=` does not meet "carry on as in S1".** Cancellation "takes effect between steps" and "does not undo a call that already completed" (https://www.inngest.com/docs/features/inngest-functions/cancellation). A cancelled run cannot resume. This is reasoned from the documentation and the code, not run.
- Temporal's and Restate's feed objects replay the row's last known value to a new subscriber. When the pipeline lags, that value can be older than the one the workflow just read, and the workflow briefly holds a case for a chargeback that has cleared. It recovers when the newer event arrives. Reasoned.

### What mz-agents gets wrong or makes the author learn

- **Mail cannot be withdrawn after it is sent.** In I2 the customer receives "a chargeback is in progress" and later "we refunded" (stated in `mz_agents/NOTES.md`, not asserted by a test). After a reversal that later clears, three mails (asserted by `test_s2_chargeback_after_the_refund_reverses_it`). Only a flap shorter than the mail's 10 second window sends nothing. The other frameworks send the first mail once, by a flag in the code.
- **Returning withdraws and waiting holds.** A body that parks after it changes its mind keeps the refund. Nothing checks this rule.

## 4. Class B: a wait on a data condition (S3, S3c)

### Size

| | Lines | Mechanisms |
|---|---|---|
| mz-agents | 32, of which the body is 9 | 1: `ctx.until` |
| Temporal | 25, plus the bridge | 3: the signal, `wait_condition` with a timeout, the subscription |
| DBOS | 36, of which the trigger is 11 | 4: the trigger, a registration attribute, `recv` with a timeout, a read after registering and another at the deadline |
| Restate | 31 | 4: the subscription, the feed object, an awakeable, `select` |
| Inngest | 22 | 2: `wait_for_event`, a read before and after it |

With a change feed, S3 is a tie on lines. Polling versions are 47 (Temporal), 37 (DBOS) and 36 (Restate).

### Interleavings

| | mz-agents | Temporal | DBOS | Restate | Inngest |
|---|---|---|---|---|---|
| W1. Delivered before the wait starts | Right. **Run** | Right. The watch replays the last value. **Run** | Right, by the read after registering. **Run** | Right. The feed object serializes both. Reasoned | Right, by the read before the wait. Reasoned |
| W2. Delivered during the wait | Right. **Run** | Right. **Run** | Right. **Run** | Right. Reasoned | Right. Reasoned |
| W3. The delivery lands between "check" and "wait is registered" | Cannot occur. The read and the wait are one read at one timestamp. Reasoned | Cannot occur. The watch workflow orders subscribers and changes. Reasoned | **Seen only at the deadline.** Survey sent seven days late. Without the second read, an apology for a delivered parcel. **Run** | Cannot occur. Reasoned | **Seen only at the deadline.** The documentation states the cause: "A matching event sent earlier will not resume this wait." Reasoned |
| W4. Never delivered | Apology at the deadline. **Run** | Apology. **Run**, with time skipped | Apology. Reasoned | Apology. Reasoned | Apology. Reasoned |
| W5. Delivered, then corrected before the mail goes out | Either. The body returns on `delivered` without `keep_open`. A correction after the engine seals the case, a fraction of a second later, is not seen and the survey is sent. A correction before the seal withdraws the survey and the wait resumes. Both observed. **Run** | Stale. Reasoned | Stale. Reasoned | Stale. Reasoned | Stale. Reasoned |
| W6. Delivered, then `lost`, with no time between | No survey. The wait reads values and sees `lost`. **Run** | Survey sent, in every run. **Run** | Survey. The trigger fires on `delivered`. Reasoned | Survey. Reasoned | Survey. Reasoned |

Findings:

- The registration race (W3) is the classic bug of event-driven waits, and it is where a read-as-subscription helps most. It is real in the two routes where the event source and the wait registration are not ordered by one component: the DBOS trigger and Inngest's `wait_for_event` (https://www.inngest.com/docs/features/inngest-functions/steps-workflows/wait-for-event). Temporal and Restate close it with a small single-writer object, which the author must think to write.
- W5 shows that mz-agents is reactive only for as long as the body says. Once the S3 case seals, its survey is as stale as the others'. Which of the two outcomes occurs is decided by a race the author does not control. A body that must honour corrections calls `keep_open`.
- W6 is the mirror of I6. mz-agents sees states, the others see transitions. A terminal state that is later overwritten is invisible to mz-agents and visible to them.

## 5. Classes D and E: changing membership and tracked entitlements (S9, S10)

Restate and Inngest were not implemented for these. Restate's shape is the feed object of S2c with a reconcile handler. Inngest's is a function per insert with `cancel=` on the delete and a cleanup function, with the limits section 3 lists.

### Size

| | S9 lines | S10 lines | Mechanisms |
|---|---|---|---|
| mz-agents | 38 | 33 | S9: `cases=` on a relation, `keep_open`, `undo=`. S10: `keep_open`, `undo=`, and `reissue=` in a loop |
| Temporal | 47 | 36, plus the bridge | An entity workflow with a reconcile loop, Signal-With-Start, an idempotency key per transition, continue-as-new |
| DBOS | 36 | 40 | A trigger with `dbos.enqueue_workflow` and `dbos.send_message`, a workflow ID that carries the transaction, `recv` in a loop, a recorded clock |

These are ties. An entity that reconciles one boolean against one row is a dozen lines in any of the three.

### Interleavings

| | mz-agents | Temporal | DBOS |
|---|---|---|---|
| F1. Members join | One hold each. **Run** | One hold each. **Run** | One hold each. **Run** |
| F2. A member leaves after its hold | Released once. **Run** | Released once. **Run** | Released once. **Run** |
| F3. A member leaves before its hold is sent | Nothing is sent. **Run** | Hold, then release. **Run** (as F4) | Hold, then release, also when the insert and the delete share a transaction. **Run** |
| F4. A member leaves during the hold call | Hold, then release. **Run** | Hold, then release. **Run** | Hold, then release. **Run** |
| F7. A member leaves, is released, and returns with a row equal to the first | Model: held again. The case did not ask for the release, so its declaration reads the hold's next issue (`formal/MODEL.md`, DD30). Today's engine: **not held**. The hold is the released effect, the run fails with `EffectUndoneError` and waits for an operator. **Run**, on today's engine | Not run. A new run under the same workflow ID, as in F5 | Not run. A new workflow, because its ID carries the inserting transaction |
| F5. A member leaves and is recalled again | Held again. The second hold differs from the first by `since`. **Run** | Held again. **Run** | Held again. **Run** |
| F6. A row is deleted and inserted again with no time between | The hold stays. Nothing is sent. **Run** | Hold, release, hold. **Run** | Hold, release, hold. **Run** |
| E1 to E3. Grant, revoke, grant again | Model: right, with no `reissue=`, by the rule of DD30. Today's engine: right with `reissue=`. Without it the third run fails with `EffectUndoneError` and a gold customer has no perk until an operator acts. **Run**, both ways, on today's engine | Right. **Run** | Right. **Run** |
| E4. Gold, standard, gold with no time between | No call. **Run** | Revoke, then grant. **Run** | Revoke, then grant. **Run** |
| E5. Downgraded during the grant call | Granted, then revoked. **Run** | Granted, then revoked. **Run** | Granted, then revoked. **Run** |
| E6. Three gold periods | Three grants, two revokes. **Run** | Covered by E1 to E3 | Covered by E1 to E3 |

Findings:

- **The one stale end state in these runs is mz-agents' (F7), on today's engine.** An order that is recalled, released and recalled again with identical row content is not held. S9 as written avoids it only because the quality team's row carries `since`. The model resolves it: a declaration of an effect the engine undid, by a case that did not ask for the undo, declares the effect's next issue, which runs again (`formal/MODEL.md`, DD30). The tests ran against today's engine, which predates DD30, so F7 is reported as run. The trigger race of I8 applies to the DBOS versions in principle and was not run for them.
- mz-agents sends fewer calls under flapping (F3, F6, E4), because an effect waits out its settle window and a flap inside it cancels out.
- **Today's engine has a trap here, and the model removes it.** On today's engine an effect that was undone never runs again under its ID. A cyclic effect needs either a field that distinguishes the periods (`since` in S9) or `reissue=` (S10). Without one the effect is not repeated (F7). The first S10 written for this document left `reissue=` out and failed, and the body walks every earlier period on every run, so its work grows with the number of flips. Under the model, every `ctx.act` reads which issue of the effect its case uses, and after an undo the case did not ask for, that is the next issue. A cyclic effect then needs neither a distinguishing field nor `reissue=`, and S10's body reduces to declaring the grant while the customer is gold. A case that asked for the undo with `ctx.undo()` keeps the undone issue, and an action declared with `redo_after_undo=False` never runs again without `reissue=`. The scenario code keeps its `reissue=` loop and `since` field until DD30 is implemented, and the results above stay those of today's engine.

## 6. Where reacting does not help, or hurts

- **Class F, fast agent loops.** Each model or tool turn is at least one pass through the engine, where a replay engine does a local write. Reads of other teams' data are incidental to a chat turn, so reaction buys nothing. mz-agents is the wrong tool.
- **Class G, pipelines.** S6 and S7 read nothing that changes. The mz-agents versions are of comparable length (44 lines against 20 to 47 for S6, 67 against 34 to 56 for S7, by the uniform count) and gain nothing from reaction. Each loop iteration is an engine pass.
- **Class H, decisions that must not be revised.** In a replay engine a value read in a step stays read. In mz-agents the author must put it in a `@wf.step`, and a read left outside one is revised silently. The default is the opposite of what this class needs.
- **Uptime targets.** One runtime with no failover. Temporal, Restate and DBOS run several workers that take over each other's work.
- **Irreversible effects.** A mail that has been sent stays sent when the decision behind it is revised (section 3).
- **Transitions.** A state that is overwritten before the body runs was never seen (I6, W6). An audit trail of every chargeback, or a reaction to each one, needs an event log, not a current-value read.
- **Sources without a change feed.** A SaaS API has no replication slot. Every framework polls it, mz-agents included.
- **Rules that fail silently.** "Return to withdraw" is not checked: a body that waits instead of returning holds a refund without an error. On today's engine "re-issue what was undone" is a second such rule, which drops a perk with a failed run. Under the model it is not a rule the author keeps (DD30).

## 7. What depends on the model in `formal/MODEL.md`

Every mz-agents result is a test on the engine as it is. None was checked rule by rule against `formal/MODEL.md`. That file lists as not modelled: cancellation, approvals and tool calls (a model's among them), loops, and revisit handlers. So these results rest on engine behaviour the model does not state:

- I2: an approval request that leaves the queue and returns with its answer.
- F2, F3, F4 and F6: a case that ends because its row left the case relation, and one that returns when the row does.

These rest on rules the model does state, and should survive it: withdrawal by a completed run that omits an effect (I3), the undo of a confirmed orphan (I4, I5, E2), an undo that is not sent once a case owns its target again (I6), and a new issue after `EffectUndoneError` (E3). Under DD30 E3 needs no `reissue=`, and F7 changes from not held to held. Neither change has been run.

## 8. Summary

**Where reacting to data makes the program simpler.** One class: a multi-step decision that must be revised while it is in flight, with effects to withdraw or undo (class A). There mz-agents is 33 lines against 98 to 192, and six mechanisms the author never writes. The saving is not the change feed. With a feed allowed, the other frameworks' S2 barely shrinks, because the bulk is the handler, the re-check before acting, the withdrawal, the compensation branch and the watch after the effect.

**Where it makes the program safer, not shorter.** Waits on data (class B) and anything fed by a trigger or a wait-for-event. Two races were found: a change that commits around a workflow's start (I8, run, DBOS trigger) and a change that lands between a check and the registration of a wait (W3, run for DBOS, documented by Inngest). Both come from a read and a subscription being two operations. In mz-agents they are one. Temporal and Restate avoid both with a single-writer object, at the cost of writing it.

**Where it makes no difference to the program.** Waits, changing membership and tracked entitlements, once a change feed exists (classes B, D, E): 22 to 47 lines in every framework. Shared work (class C), which is identity. Agent loops and pipelines (classes F, G).

**Where it hurts.** On today's engine, cyclic effects need `reissue=` or a distinguishing field. The first attempt at S10 got it wrong, and S9 leaves a recalled order unheld when the source row repeats (F7), the only stale end state any run produced for D and E. The model resolves both (DD30): an effect the engine undid runs again when a case declares it again, unless its action sets `redo_after_undo=False`. That is untested until the engine implements it. Irreversible effects are sent for decisions that are later revised. Transitions shorter than a settle window are invisible. Decisions that must stand need an explicit step.

**What is not shown.** Restate and Inngest were not run. The mz-agents tests write source rows directly and do not exercise a Postgres source. Debezium and Kafka were not run for Temporal. No crash was injected in any interleaving. Each scenario was written by one author, who knows mz-agents best, and the S2 body is the product of an API revised against this scenario. Lines of code are a weak proxy for difficulty.

**On the paper's claim.** No shipping durable-execution engine was found that re-runs a workflow body when a row it read changes. That part stands. Two things narrow it:

1. The observable behaviour is reachable elsewhere. Every interleaving of S3c, S9 and S10 has the same end state in Temporal and DBOS with a documented feed. What is new is that the read is the subscription and the decision is re-derived, not that others cannot react.
2. Outside durable execution, re-evaluation on change with retraction of outputs is established: Pathway emits retractions to its sinks (https://pathway.com/developers/user-guide/introduction/concepts), Crossplane reconciles external resources against declared state and deletes them with their declaration (https://docs.crossplane.io/latest/managed-resources/managed-resources/), Camunda 8 conditional events re-evaluate on variable changes and can cancel the attached activity (https://docs.camunda.io/docs/components/modeler/bpmn/conditional-events/), and Dagster re-materializes an asset when a dependency updates (https://dagster.io/docs/guides/automate/declarative-automation). None of these is an imperative workflow body with at-most-once external effects and declared compensation.

A claim this evidence supports: mz-agents is, to our knowledge, the first durable-execution system in which a read is a subscription and a completed run's omissions withdraw or undo its earlier effects. For decisions revised in flight this removes most of the program. For waits and tracked state it removes a class of registration races and little code.
